//! Redis stream listpack macro-node encoding and RDB stream metadata.
use super::{bad, count, io, string, take};
use rr_keyspace::{ConsumerGroup, ConsumerState, Data, Pending, StreamData, StreamId};
use std::collections::BTreeMap;

struct Listpack {
    out: Vec<u8>,
    count: u16,
}
impl Listpack {
    fn new() -> Self {
        Self {
            out: vec![0, 0, 0, 0, 0, 0],
            count: 0,
        }
    }
    fn backlen(&mut self, len: usize) {
        let l = len;
        if l <= 127 {
            self.out.push(l as u8);
        } else if l < 16383 {
            self.out.push((l >> 7) as u8);
            self.out.push(((l & 127) | 128) as u8);
        } else if l < 2097151 {
            self.out.push((l >> 14) as u8);
            self.out.push((((l >> 7) & 127) | 128) as u8);
            self.out.push(((l & 127) | 128) as u8);
        } else {
            self.out.push((l >> 21) as u8);
            self.out.push((((l >> 14) & 127) | 128) as u8);
            self.out.push((((l >> 7) & 127) | 128) as u8);
            self.out.push(((l & 127) | 128) as u8);
        }
    }
    fn append_raw(&mut self, enc: &[u8]) {
        self.out.extend_from_slice(enc);
        self.backlen(enc.len());
        self.count = self.count.saturating_add(1);
    }
    fn append_int(&mut self, v: i64) {
        let mut enc = Vec::new();
        if (0..=127).contains(&v) {
            enc.push(v as u8);
        } else if (-4096..=4095).contains(&v) {
            let x = if v < 0 { v + 8192 } else { v };
            enc.push(0xC0 | ((x >> 8) as u8 & 0x1f));
            enc.push((x & 0xff) as u8);
        } else if (i16::MIN as i64..=i16::MAX as i64).contains(&v) {
            enc.push(0xF1);
            enc.extend((v as i16).to_le_bytes());
        } else if (-8_388_608..=8_388_607).contains(&v) {
            enc.push(0xF2);
            let b = (v as i32).to_le_bytes();
            enc.extend_from_slice(&b[..3]);
        } else if (i32::MIN as i64..=i32::MAX as i64).contains(&v) {
            enc.push(0xF3);
            enc.extend((v as i32).to_le_bytes());
        } else {
            enc.push(0xF4);
            enc.extend(v.to_le_bytes());
        }
        self.append_raw(&enc);
    }
    fn append_str(&mut self, s: &[u8]) {
        let mut enc = Vec::new();
        if s.len() < 64 {
            enc.push(0x80 | s.len() as u8);
        } else if s.len() < 4096 {
            enc.push(0xE0 | ((s.len() >> 8) as u8));
            enc.push((s.len() & 0xff) as u8);
        } else {
            enc.push(0xF0);
            enc.extend((s.len() as u32).to_le_bytes());
        }
        enc.extend_from_slice(s);
        self.append_raw(&enc);
    }
    fn finish(mut self) -> Vec<u8> {
        self.out.push(0xff);
        let total = self.out.len() as u32;
        self.out[0..4].copy_from_slice(&total.to_le_bytes());
        self.out[4..6].copy_from_slice(&self.count.to_le_bytes());
        self.out
    }
}

fn encode_id(id: StreamId) -> [u8; 16] {
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&id.ms.to_be_bytes());
    b[8..].copy_from_slice(&id.seq.to_be_bytes());
    b
}
fn decode_id(b: &[u8]) -> io::Result<StreamId> {
    if b.len() != 16 {
        return Err(bad());
    }
    Ok(StreamId {
        ms: u64::from_be_bytes(b[..8].try_into().unwrap()),
        seq: u64::from_be_bytes(b[8..].try_into().unwrap()),
    })
}

fn parse_int(v: &[u8]) -> io::Result<i64> {
    std::str::from_utf8(v)
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or_else(bad)
}

type StreamEntries = BTreeMap<StreamId, Vec<(Vec<u8>, Vec<u8>)>>;
fn decode_listpack(
    master: StreamId,
    blob: &[u8],
    entries: &mut StreamEntries,
) -> io::Result<usize> {
    let items = super::packed::unpack(blob)?;
    if items.len() < 5 {
        return Err(bad());
    }
    let mut i = 0usize;
    let next_int = |i: &mut usize| -> io::Result<i64> {
        let v = items.get(*i).ok_or_else(bad)?;
        *i += 1;
        parse_int(v)
    };
    let _live = next_int(&mut i)?;
    let _deleted = next_int(&mut i)?;
    let nfields = next_int(&mut i)?;
    if !(0..=1_000_000).contains(&nfields) {
        return Err(bad());
    }
    let nfields = nfields as usize;
    let mut master_fields = Vec::with_capacity(nfields);
    for _ in 0..nfields {
        master_fields.push(items.get(i).ok_or_else(bad)?.clone());
        i += 1;
    }
    if next_int(&mut i)? != 0 {
        return Err(bad());
    }
    let mut live = 0usize;
    while i < items.len() {
        let flags = next_int(&mut i)?;
        if !(0..=3).contains(&flags) {
            return Err(bad());
        }
        let ms_delta = next_int(&mut i)?;
        let seq_delta = next_int(&mut i)?;
        let fields = if flags & 2 != 0 {
            let mut fields = Vec::with_capacity(master_fields.len());
            for f in &master_fields {
                let v = items.get(i).ok_or_else(bad)?.clone();
                i += 1;
                fields.push((f.clone(), v));
            }
            fields
        } else {
            let nf = next_int(&mut i)?;
            if !(0..=1_000_000).contains(&nf) {
                return Err(bad());
            }
            let mut fields = Vec::with_capacity(nf as usize);
            for _ in 0..nf {
                let f = items.get(i).ok_or_else(bad)?.clone();
                let v = items.get(i + 1).ok_or_else(bad)?.clone();
                i += 2;
                fields.push((f, v));
            }
            fields
        };
        let _lp_count = next_int(&mut i)?;
        if flags & 1 != 0 {
            continue;
        }
        let id = StreamId {
            ms: master.ms.wrapping_add(ms_delta as u64),
            seq: master.seq.wrapping_add(seq_delta as u64),
        };
        if entries.insert(id, fields).is_some() {
            return Err(bad());
        }
        live += 1;
    }
    Ok(live)
}

pub(crate) fn decode(tag: u8, r: &mut &[u8]) -> io::Result<Data> {
    let listpacks = count(r)?;
    if listpacks > r.len() {
        return Err(bad());
    }
    let mut entries = BTreeMap::new();
    let mut live = 0usize;
    for _ in 0..listpacks {
        let key = string(r)?;
        let master = decode_id(&key)?;
        let blob = string(r)?;
        live += decode_listpack(master, &blob, &mut entries)?;
    }
    let length = count(r)?;
    if length != live {
        return Err(bad());
    }
    let last_id = StreamId {
        ms: count(r)? as u64,
        seq: count(r)? as u64,
    };
    let (max_deleted_id, entries_added) = if tag >= 19 {
        let _first_id = StreamId {
            ms: count(r)? as u64,
            seq: count(r)? as u64,
        };
        let max_deleted_id = StreamId {
            ms: count(r)? as u64,
            seq: count(r)? as u64,
        };
        let added = count(r)? as u64;
        if added < length as u64 {
            return Err(bad());
        }
        (max_deleted_id, added)
    } else {
        (StreamId::default(), length as u64)
    };
    let groups_n = count(r)?;
    if groups_n > r.len() {
        return Err(bad());
    }
    let mut groups = BTreeMap::new();
    for _ in 0..groups_n {
        let name = string(r)?;
        let last_id = StreamId {
            ms: count(r)? as u64,
            seq: count(r)? as u64,
        };
        let entries_read = if tag >= 19 { count(r)? as u64 } else { 0 };
        let pel_n = count(r)?;
        if pel_n > r.len() {
            return Err(bad());
        }
        let mut pending = BTreeMap::new();
        let mut ids = Vec::with_capacity(pel_n.min(1024));
        for _ in 0..pel_n {
            let raw = take::<16>(r)?;
            let id = decode_id(&raw)?;
            let delivery_time = i64::from_le_bytes(take(r)?);
            if delivery_time < 0 {
                return Err(bad());
            }
            let delivery_count = count(r)? as u64;
            if pending
                .insert(
                    id,
                    Pending {
                        consumer: Vec::new(),
                        delivery_time,
                        delivery_count,
                    },
                )
                .is_some()
            {
                return Err(bad());
            }
            ids.push(id);
        }
        let consumers_n = count(r)?;
        if consumers_n > r.len() {
            return Err(bad());
        }
        let mut consumers = BTreeMap::new();
        for _ in 0..consumers_n {
            let cname = string(r)?;
            let seen_time = i64::from_le_bytes(take(r)?);
            if seen_time < 0 {
                return Err(bad());
            }
            let active_time = if tag >= 21 {
                let t = i64::from_le_bytes(take(r)?);
                if t < -1 {
                    return Err(bad());
                }
                t
            } else {
                seen_time
            };
            let cpel_n = count(r)?;
            if cpel_n > r.len() {
                return Err(bad());
            }
            for _ in 0..cpel_n {
                let raw = take::<16>(r)?;
                let id = decode_id(&raw)?;
                let Some(p) = pending.get_mut(&id) else {
                    return Err(bad());
                };
                if !p.consumer.is_empty() {
                    return Err(bad());
                }
                p.consumer = cname.clone();
            }
            if consumers
                .insert(
                    cname,
                    ConsumerState {
                        seen_time,
                        active_time,
                    },
                )
                .is_some()
            {
                return Err(bad());
            }
        }
        if tag >= 27 {
            let nacked = count(r)?;
            if nacked > r.len() {
                return Err(bad());
            }
            for _ in 0..nacked {
                let raw = take::<16>(r)?;
                let id = decode_id(&raw)?;
                if !pending.contains_key(&id) {
                    return Err(bad());
                }
            }
        }
        if groups
            .insert(
                name,
                ConsumerGroup {
                    last_id,
                    entries_read,
                    pending,
                    consumers,
                },
            )
            .is_some()
        {
            return Err(bad());
        }
    }
    if tag >= 26 {
        let _duration = count(r)?;
        let _max_entries = count(r)?;
        let producers = count(r)?;
        if producers > r.len() {
            return Err(bad());
        }
        for _ in 0..producers {
            let _pid = string(r)?;
            let n = count(r)?;
            if n > r.len() {
                return Err(bad());
            }
            for _ in 0..n {
                let _iid = string(r)?;
                let _ms = count(r)?;
                let _seq = count(r)?;
            }
        }
        let _added = count(r)?;
        let _dups = count(r)?;
    }
    Ok(Data::Stream(Box::new(StreamData {
        entries,
        last_id,
        max_deleted_id,
        entries_added,
        groups,
        ..StreamData::default()
    })))
}

pub(crate) fn encode(st: &StreamData, v: &mut Vec<u8>) {
    super::size(v, st.entries.len());
    for (id, fields) in &st.entries {
        let key = encode_id(*id);
        super::bytes(v, &key);
        let mut lp = Listpack::new();
        lp.append_int(1);
        lp.append_int(0);
        lp.append_int(fields.len() as i64);
        for (f, _) in fields {
            lp.append_str(f);
        }
        lp.append_int(0);
        lp.append_int(2);
        lp.append_int(0);
        lp.append_int(0);
        for (_, val) in fields {
            lp.append_str(val);
        }
        lp.append_int(fields.len() as i64 + 3);
        let blob = lp.finish();
        super::bytes(v, &blob);
    }
    super::size(v, st.entries.len());
    let last = st.last_id;
    super::size(v, last.ms as usize);
    super::size(v, last.seq as usize);
    let first = st.entries.keys().next().copied().unwrap_or_default();
    super::size(v, first.ms as usize);
    super::size(v, first.seq as usize);
    super::size(v, st.max_deleted_id.ms as usize);
    super::size(v, st.max_deleted_id.seq as usize);
    super::size(v, st.entries_added.max(st.entries.len() as u64) as usize);
    super::size(v, st.groups.len());
    for (name, g) in &st.groups {
        super::bytes(v, name);
        super::size(v, g.last_id.ms as usize);
        super::size(v, g.last_id.seq as usize);
        super::size(v, g.entries_read as usize);
        let mut consumer_names: Vec<&Vec<u8>> = g.consumers.keys().collect();
        for p in g.pending.values() {
            if !p.consumer.is_empty() && !consumer_names.iter().any(|x| **x == p.consumer) {
                consumer_names.push(&p.consumer);
            }
        }
        consumer_names.sort();
        consumer_names.dedup();
        super::size(v, g.pending.len());
        for (id, p) in &g.pending {
            v.extend_from_slice(&encode_id(*id));
            v.extend_from_slice(&p.delivery_time.to_le_bytes());
            super::size(v, p.delivery_count as usize);
        }
        super::size(v, consumer_names.len());
        for cname in consumer_names {
            super::bytes(v, cname);
            let c = g.consumers.get(cname);
            let seen = c.map_or(0, |x| x.seen_time);
            let active = c.map_or(seen, |x| x.active_time);
            v.extend_from_slice(&seen.to_le_bytes());
            v.extend_from_slice(&active.to_le_bytes());
            let count = g.pending.values().filter(|p| &p.consumer == cname).count();
            super::size(v, count);
            for (id, p) in &g.pending {
                if &p.consumer == cname {
                    v.extend_from_slice(&encode_id(*id));
                }
            }
        }
    }
}
