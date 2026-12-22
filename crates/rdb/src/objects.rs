//! RDB object decoding and encoding for all supported data types.
use super::{bad, bytes, count, io, size, string, take};
use rr_keyspace::{ArrayData, ArrayValue, Data, StreamData};
use std::collections::BTreeMap;

pub(crate) struct DecodedObject {
    pub data: Data,
    pub field_ttls: BTreeMap<Vec<u8>, i64>,
}
impl DecodedObject {
    fn plain(data: Data) -> Self {
        Self {
            data,
            field_ttls: BTreeMap::new(),
        }
    }
}

fn listpack_i64(v: &[u8]) -> io::Result<i64> {
    std::str::from_utf8(v)
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or_else(bad)
}

pub(crate) fn decode(tag: u8, r: &mut &[u8]) -> io::Result<DecodedObject> {
    match tag {
        15 | 19 | 21 | 26 | 27 => Ok(DecodedObject::plain(super::stream::decode(tag, r)?)),
        22 | 24 => {
            let min_expire = if tag == 24 {
                Some(i64::from_le_bytes(take(r)?))
            } else {
                None
            };
            let n = count(r)?;
            if n == 0 || n > r.len() {
                return Err(bad());
            }
            let mut hash = BTreeMap::new();
            let mut ttls = BTreeMap::new();
            for _ in 0..n {
                let ttl = count(r)?;
                let field = string(r)?;
                let value = string(r)?;
                let expire = if ttl == 0 {
                    None
                } else if let Some(min) = min_expire {
                    Some(min.checked_add(ttl as i64 - 1).ok_or_else(bad)?)
                } else {
                    Some(i64::try_from(ttl).map_err(|_| bad())?)
                };
                if hash.insert(field.clone(), value).is_some() {
                    return Err(bad());
                }
                if let Some(e) = expire {
                    ttls.insert(field, e);
                }
            }
            Ok(DecodedObject {
                data: Data::Hash(hash),
                field_ttls: ttls,
            })
        }
        23 | 25 => {
            if tag == 25 {
                let _min_expire = i64::from_le_bytes(take(r)?);
            }
            let blob = string(r)?;
            let items = super::packed::unpack(&blob)?;
            if items.len() % 3 != 0 {
                return Err(bad());
            }
            let mut hash = BTreeMap::new();
            let mut ttls = BTreeMap::new();
            for pair in items.chunks_exact(3) {
                let field = pair[0].clone();
                if hash.insert(field.clone(), pair[1].clone()).is_some() {
                    return Err(bad());
                }
                let ttl = listpack_i64(&pair[2])?;
                if ttl != 0 {
                    ttls.insert(field, ttl);
                }
            }
            Ok(DecodedObject {
                data: Data::Hash(hash),
                field_ttls: ttls,
            })
        }
        28 => decode_array(r),
        33 => {
            let byte_len = count(r)? as u64;
            let payload = string(r)?;
            Ok(DecodedObject::plain(Data::Bitmap { byte_len, payload }))
        }
        34 | 35 => decode_set_ttl(tag, r),
        36 => {
            let t = count(r)? as u64;
            if t > i64::MAX as u64 {
                return Err(bad());
            }
            Ok(DecodedObject::plain(Data::Gcra(t)))
        }
        6 | 7 => {
            let id = count(r)? as u64;
            let body = super::extras::read_module_body(r, tag == 7)?;
            Ok(DecodedObject::plain(Data::Module { id, body }))
        }
        9 | 10 | 12 | 13 | 14 => decode_compact(tag, r),
        11 | 16 | 17 | 18 | 20 => Ok(DecodedObject::plain(super::packed::read(tag, r)?)),
        0..=5 => decode_plain(tag, r),
        _ => Err(bad()),
    }
}

fn decode_compact(tag: u8, r: &mut &[u8]) -> io::Result<DecodedObject> {
    if tag == 9 {
        let blob = string(r)?;
        let pairs = super::packed::zipmap(&blob)?;
        let mut m = BTreeMap::new();
        for (k, v) in pairs {
            if m.insert(k, v).is_some() {
                return Err(bad());
            }
        }
        return Ok(DecodedObject::plain(Data::Hash(m)));
    }
    if tag == 10 {
        let blob = string(r)?;
        let items = super::packed::ziplist(&blob)?;
        return Ok(DecodedObject::plain(Data::List(
            items.into_iter().collect(),
        )));
    }
    if tag == 14 {
        let nodes = count(r)?;
        let mut list = std::collections::VecDeque::new();
        for _ in 0..nodes {
            let blob = string(r)?;
            list.extend(super::packed::ziplist(&blob)?);
        }
        if list.is_empty() {
            return Err(bad());
        }
        return Ok(DecodedObject::plain(Data::List(list)));
    }
    let blob = string(r)?;
    let items = super::packed::ziplist(&blob)?;
    if !items.len().is_multiple_of(2) {
        return Err(bad());
    }
    let mut it = items.into_iter();
    let mut hash = BTreeMap::new();
    let mut zset = BTreeMap::new();
    while let (Some(k), Some(v)) = (it.next(), it.next()) {
        if tag == 13 {
            if hash.insert(k, v).is_some() {
                return Err(bad());
            }
        } else {
            let score = std::str::from_utf8(&v)
                .ok()
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|x| !x.is_nan())
                .ok_or_else(bad)?;
            zset.insert(k, score);
        }
    }
    Ok(DecodedObject::plain(if tag == 13 {
        Data::Hash(hash)
    } else {
        Data::Zset(zset)
    }))
}
fn decode_plain(tag: u8, r: &mut &[u8]) -> io::Result<DecodedObject> {
    let n = if tag == 0 {
        0
    } else {
        let n = count(r)?;
        if n == 0 || n > r.len() {
            return Err(bad());
        }
        n
    };
    let data = match tag {
        0 => Data::String(string(r)?.into()),
        1 => Data::List((0..n).map(|_| string(r)).collect::<io::Result<_>>()?),
        2 => Data::Set((0..n).map(|_| string(r)).collect::<io::Result<_>>()?),
        4 => Data::Hash(
            (0..n)
                .map(|_| Ok((string(r)?, string(r)?)))
                .collect::<io::Result<_>>()?,
        ),
        3 => {
            let mut z = BTreeMap::new();
            for _ in 0..n {
                let member = string(r)?;
                let [lb] = take(r)?;
                let score = match lb {
                    253 => return Err(bad()),
                    254 => f64::INFINITY,
                    255 => f64::NEG_INFINITY,
                    len => {
                        let (head, tail) = r.split_at_checked(len as usize).ok_or_else(bad)?;
                        *r = tail;
                        std::str::from_utf8(head)
                            .ok()
                            .and_then(|x| x.parse::<f64>().ok())
                            .filter(|x| !x.is_nan())
                            .ok_or_else(bad)?
                    }
                };
                z.insert(member, score);
            }
            Data::Zset(z)
        }
        5 => {
            let mut z = BTreeMap::new();
            for _ in 0..n {
                let member = string(r)?;
                let score = f64::from_le_bytes(take(r)?);
                if score.is_nan() {
                    return Err(bad());
                }
                z.insert(member, score);
            }
            Data::Zset(z)
        }
        _ => return Err(bad()),
    };
    Ok(DecodedObject::plain(data))
}

fn decode_array(r: &mut &[u8]) -> io::Result<DecodedObject> {
    let n = count(r)?;
    if n == 0 {
        return Err(bad());
    }
    let insert_flag = count(r)?;
    if insert_flag > 1 {
        return Err(bad());
    }
    let insert_idx = if insert_flag == 1 {
        Some(count(r)? as u64)
    } else {
        None
    };
    let mut elements = Vec::with_capacity(n.min(1024));
    for _ in 0..n {
        let idx = count(r)? as u64;
        if idx == u64::MAX {
            return Err(bad());
        }
        let tag = count(r)?;
        let value = match tag {
            0 => ArrayValue::Str(string(r)?),
            1 => ArrayValue::Int(i64::from_le_bytes(take(r)?)),
            2 => ArrayValue::Float(f64::from_le_bytes(take(r)?)),
            3 => {
                let s = string(r)?;
                if s.len() > 7 {
                    return Err(bad());
                }
                ArrayValue::SmallStr(s)
            }
            _ => return Err(bad()),
        };
        if elements.last().is_some_and(|(i, _)| *i >= idx) {
            return Err(bad());
        }
        elements.push((idx, value));
    }
    Ok(DecodedObject::plain(Data::Array(ArrayData {
        count: n as u64,
        insert_idx,
        elements,
    })))
}

fn decode_set_ttl(tag: u8, r: &mut &[u8]) -> io::Result<DecodedObject> {
    const MAX: i64 = (1 << 48) - 1;
    let min = i64::from_le_bytes(take(r)?);
    if !(0..=MAX).contains(&min) {
        return Err(bad());
    }
    let mut set = std::collections::BTreeSet::new();
    let mut ttls = BTreeMap::new();
    let mut add = |m: Vec<u8>, t: i64| -> io::Result<()> {
        if !(0..=MAX).contains(&t) {
            return Err(bad());
        }
        if t > 0 {
            ttls.insert(m.clone(), t);
        }
        if !set.insert(m) {
            return Err(bad());
        }
        Ok(())
    };
    if tag == 35 {
        let n = count(r)?;
        for _ in 0..n {
            let delta = i64::try_from(count(r)?).map_err(|_| bad())?;
            let ttl = if delta == 0 {
                0
            } else {
                min.checked_add(delta - 1).ok_or_else(bad)?
            };
            add(string(r)?, ttl)?;
        }
    } else {
        let items = super::packed::unpack(&string(r)?)?;
        if !items.len().is_multiple_of(2) {
            return Err(bad());
        }
        for pair in items.chunks_exact(2) {
            add(pair[0].clone(), listpack_i64(&pair[1])?)?;
        }
    }
    if set.is_empty() {
        return Err(bad());
    }
    Ok(DecodedObject {
        data: Data::Set(set),
        field_ttls: ttls,
    })
}

pub(crate) fn encode(data: &Data, ttls: &BTreeMap<Vec<u8>, i64>, v: &mut Vec<u8>) {
    match data {
        Data::String(b) => bytes(v, b.as_slice()),
        Data::List(l) => {
            size(v, l.len());
            for x in l {
                bytes(v, x);
            }
        }
        Data::Set(s) => {
            let min = ttls.values().min().copied();
            if let Some(base) = min {
                v.extend_from_slice(&base.to_le_bytes());
            }
            size(v, s.len());
            for x in s {
                if let Some(base) = min {
                    size(v, ttls.get(x).map_or(0, |d| (*d - base + 1) as usize));
                }
                bytes(v, x);
            }
        }
        Data::Hash(h) => {
            if ttls.is_empty() {
                size(v, h.len());
                for (k, val) in h {
                    bytes(v, k);
                    bytes(v, val);
                }
            } else {
                let min = *ttls.values().min().unwrap_or(&0);
                v.extend_from_slice(&min.to_le_bytes());
                size(v, h.len());
                for (k, val) in h {
                    let ttl = match ttls.get(k) {
                        Some(e) => (*e - min + 1).max(1) as u64,
                        None => 0,
                    };
                    size(v, ttl as usize);
                    bytes(v, k);
                    bytes(v, val);
                }
            }
        }
        Data::Zset(z) => {
            size(v, z.len());
            for (k, x) in z {
                bytes(v, k);
                v.extend_from_slice(&x.to_le_bytes());
            }
        }
        Data::Stream(st) => super::stream::encode(st, v),
        Data::Array(a) => {
            size(v, a.count as usize);
            match a.insert_idx {
                None => size(v, 0),
                Some(i) => {
                    size(v, 1);
                    size(v, i as usize);
                }
            }
            for (idx, val) in &a.elements {
                size(v, *idx as usize);
                match val {
                    ArrayValue::Str(s) => {
                        size(v, 0);
                        bytes(v, s);
                    }
                    ArrayValue::Int(i) => {
                        size(v, 1);
                        v.extend_from_slice(&i.to_le_bytes());
                    }
                    ArrayValue::Float(f) => {
                        size(v, 2);
                        v.extend_from_slice(&f.to_le_bytes());
                    }
                    ArrayValue::SmallStr(s) => {
                        size(v, 3);
                        bytes(v, s);
                    }
                }
            }
        }
        Data::Gcra(t) => size(v, *t as usize),
        Data::Bitmap { byte_len, payload } => {
            size(v, *byte_len as usize);
            bytes(v, payload);
        }
        Data::Module { id, body } => {
            size(v, *id as usize);
            v.extend_from_slice(body);
            size(v, 0);
        }
    }
}

pub(crate) fn object_type(data: &Data, ttls: &BTreeMap<Vec<u8>, i64>) -> u8 {
    match data {
        Data::String(_) => 0,
        Data::List(_) => 1,
        Data::Set(_) if !ttls.is_empty() => 35,
        Data::Set(_) => 2,
        Data::Hash(_) => {
            if ttls.is_empty() {
                4
            } else {
                24
            }
        }
        Data::Zset(_) => 5,
        Data::Stream(_) => 21,
        Data::Array(_) => 28,
        Data::Gcra(_) => 36,
        Data::Bitmap { .. } => 33,
        Data::Module { .. } => 7,
    }
}

#[allow(dead_code)]
fn _unused(_: StreamData) {}
