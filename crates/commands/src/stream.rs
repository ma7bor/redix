use crate::operation::*;
use rr_kernel::{Args, OK, Reply as R};
use rr_keyspace::{ConsumerGroup, ConsumerState, Data, Entry, Pending, StreamData, StreamId};
use std::ops::Bound;
fn invalid_id() -> R {
    R::err("ERR Invalid stream ID specified as stream command argument")
}
fn parse_u64(b: &[u8]) -> Option<u64> {
    std::str::from_utf8(b).ok()?.parse::<u64>().ok()
}
fn parse_strict_id(b: &[u8], default_seq: u64) -> Result<StreamId, R> {
    let s = std::str::from_utf8(b).map_err(|_| invalid_id())?;
    if let Some((a, c)) = s.split_once('-') {
        let ms = a.parse::<u64>().map_err(|_| invalid_id())?;
        let seq = c.parse::<u64>().map_err(|_| invalid_id())?;
        Ok(StreamId { ms, seq })
    } else {
        let ms = s.parse::<u64>().map_err(|_| invalid_id())?;
        Ok(StreamId {
            ms,
            seq: default_seq,
        })
    }
}
fn parse_id_range(b: &[u8], is_end: bool) -> Result<(StreamId, bool), R> {
    if b == b"-" {
        return Ok((StreamId { ms: 0, seq: 0 }, false));
    }
    if b == b"+" {
        return Ok((
            StreamId {
                ms: u64::MAX,
                seq: u64::MAX,
            },
            false,
        ));
    }
    let (raw, excl) = if let Some(rest) = b.strip_prefix(b"(") {
        (rest, true)
    } else {
        (b, false)
    };
    let id = parse_strict_id(raw, if is_end { u64::MAX } else { 0 })?;
    Ok((id, excl))
}
fn fmt_id(id: StreamId) -> Vec<u8> {
    format!("{}-{}", id.ms, id.seq).into_bytes()
}
fn load(s: &mut (impl Dataset + ?Sized), k: &[u8]) -> Result<(StreamData, Option<i64>, bool), R> {
    match s.get(k) {
        None => Ok((StreamData::default(), None, false)),
        Some(Entry {
            data: Data::Stream(st),
            deadline,
            ..
        }) => Ok((*st, deadline, true)),
        _ => Err(R::err(WRONG)),
    }
}
/// Borrow a stream for reading.
fn view<'a>(s: &'a (impl Dataset + ?Sized), k: &[u8]) -> Result<Option<&'a StreamData>, R> {
    match s.view(k).map(|e| &e.data) {
        None => Ok(None),
        Some(Data::Stream(st)) => Ok(Some(st)),
        Some(_) => Err(R::err(WRONG)),
    }
}
/// Change an existing stream, in place when the dataset allows it.
fn update<T>(
    s: &mut (impl Dataset + ?Sized),
    k: &[u8],
    change: impl FnOnce(&mut StreamData) -> T,
) -> Result<T, R> {
    if view(s, k)?.is_some()
        && let Some(Data::Stream(st)) = s.edit(k)
    {
        return Ok(change(st));
    }
    let (mut st, deadline, _) = load(s, k)?;
    let out = change(&mut st);
    save(s, k, st, deadline);
    Ok(out)
}
fn save(s: &mut (impl Dataset + ?Sized), k: &[u8], st: StreamData, deadline: Option<i64>) {
    s.put(
        k,
        Some(Entry::with_deadline(Data::Stream(Box::new(st)), deadline)),
    )
}
fn entry_reply(id: StreamId, fields: &[(Vec<u8>, Vec<u8>)]) -> R {
    let mut arr = vec![R::Bulk(fmt_id(id))];
    let mut fv = vec![];
    for (f, v) in fields {
        fv.push(R::Bulk(f.clone()));
        fv.push(R::Bulk(v.clone()));
    }
    arr.push(R::Array(fv));
    R::Array(arr)
}
fn parse_count(a: &[u8]) -> Result<usize, R> {
    let c = num(a)?;
    usize::try_from(c).map_err(|_| R::err("ERR value is out of range, must be positive"))
}
pub fn run(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    match name {
        "XADD" => xadd(a, s, t),
        "XLEN" => Ok(R::number(view(s, &a[0])?.map_or(0, |st| st.entries.len()))),
        "XRANGE" | "XREVRANGE" => xrange(name == "XREVRANGE", a, s),
        "XDEL" => {
            let mut ids = vec![];
            for raw in &a[1..] {
                ids.push(parse_strict_id(raw, 0)?);
            }
            let Some(st) = view(s, &a[0])? else {
                return Ok(R::Int(0));
            };
            if !ids.iter().any(|id| st.entries.contains_key(id)) {
                return Ok(R::Int(0));
            }
            let removed = update(s, &a[0], |st| {
                let mut removed = 0;
                for id in ids {
                    if st.entries.remove(&id).is_some() {
                        removed += 1;
                        st.max_deleted_id = st.max_deleted_id.max(id);
                    }
                }
                removed
            })?;
            Ok(R::number(removed))
        }
        "XTRIM" => {
            let st = view(s, &a[0])?;
            let trim = Trim::parse(a, 1)?;
            if !st.is_some_and(|st| trim.applies(st)) {
                return Ok(R::Int(0));
            }
            Ok(R::number(update(s, &a[0], |st| trim.apply(st))?))
        }
        "XREAD" => xread(a, s, false, None),
        "XGROUP" => xgroup(a, s, t),
        "XREADGROUP" => xreadgroup(a, s, t),
        "XACK" => xack(a, s, t),
        "XACKDEL" => xackdel(a, s, t),
        "XDELEX" => xdelex(a, s, t),
        "XNACK" => xnack(a, s, t),
        "XCFGSET" => xcfgset(a, s, t),
        "XPENDING" => xpending(a, s, t),
        "XCLAIM" => xclaim(a, s, t),
        "XAUTOCLAIM" => xautoclaim(a, s, t),
        "XINFO" => xinfo(a, s),
        "XSETID" => xsetid(a, s),
        _ => Err(R::err(SYNTAX)),
    }
}
fn xadd(a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    let k = &a[0];
    let mut i = 1;
    let mut nomkstream = false;
    let mut trim = Trim::default();
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"NOMKSTREAM" => {
                nomkstream = true;
                i += 1;
            }
            b"MAXLEN" | b"MINID" => {
                let mut j = i + 1;
                if j < a.len() && (a[j] == b"=" || a[j] == b"~") {
                    j += 1;
                }
                let threshold = a.get(j).ok_or_else(|| R::err(SYNTAX))?;
                j += 1;
                if opt == b"MAXLEN" {
                    let n = num(threshold)?;
                    trim.maxlen = Some(
                        usize::try_from(n)
                            .map_err(|_| R::err("ERR value is out of range, must be positive"))?,
                    );
                } else {
                    let (id, _) = parse_id_range(threshold, false)?;
                    trim.minid = Some(id);
                }
                if a.get(j).is_some_and(|x| x.eq_ignore_ascii_case(b"LIMIT")) {
                    let _ = num(a.get(j + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                    j += 2;
                }
                i = j;
            }
            _ => break,
        }
    }
    let id_tok = a.get(i).ok_or_else(|| R::err(SYNTAX))?;
    i += 1;
    let fields_args = &a[i..];
    if fields_args.is_empty() || !fields_args.len().is_multiple_of(2) {
        return Err(R::err("ERR wrong number of arguments for 'xadd' command"));
    }
    let old = view(s, k)?;
    if nomkstream && old.is_none() {
        return Ok(R::Null);
    }
    let last_id = old.map_or_else(StreamId::default, |st| st.last_id);
    let latest = s.time_bounds().map_or(t, |b| b.latest_ms);
    let id = if id_tok == b"*" {
        let ms = (latest.max(0) as u64).max(last_id.ms);
        let seq = if ms == last_id.ms {
            last_id.seq.checked_add(1).ok_or_else(invalid_id)?
        } else {
            0
        };
        StreamId { ms, seq }
    } else if let Some(prefix) = id_tok.strip_suffix(b"-*") {
        let ms = parse_u64(prefix).ok_or_else(invalid_id)?;
        let seq = if ms == last_id.ms {
            last_id.seq.checked_add(1).ok_or_else(invalid_id)?
        } else if ms > last_id.ms {
            0
        } else {
            return Err(R::err(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item",
            ));
        };
        StreamId { ms, seq }
    } else {
        let id = parse_strict_id(id_tok, 0)?;
        if id.ms == 0 && id.seq == 0 {
            return Err(R::err(
                "ERR The ID specified in XADD must be greater than 0-0",
            ));
        }
        if id <= last_id {
            return Err(R::err(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item",
            ));
        }
        id
    };
    let mut fields = vec![];
    for p in fields_args.chunks_exact(2) {
        fields.push((p[0].clone(), p[1].clone()));
    }
    update(s, k, |st| {
        st.entries.insert(id, fields);
        st.last_id = id;
        st.entries_added += 1;
        trim.apply(st);
    })?;
    Ok(R::Bulk(fmt_id(id)))
}
/// `MAXLEN` and `MINID` limits, as given to `XADD` and `XTRIM`.
#[derive(Default)]
struct Trim {
    maxlen: Option<usize>,
    minid: Option<StreamId>,
}
impl Trim {
    /// Parse the limit that must fill the rest of an `XTRIM` command.
    fn parse(a: &Args, start: usize) -> Result<Self, R> {
        let opt = a
            .get(start)
            .ok_or_else(|| R::err(SYNTAX))?
            .to_ascii_uppercase();
        let mut j = start + 1;
        if j < a.len() && (a[j] == b"=" || a[j] == b"~") {
            j += 1;
        }
        let threshold = a.get(j).ok_or_else(|| R::err(SYNTAX))?;
        j += 1;
        let mut trim = Self::default();
        match opt.as_slice() {
            b"MAXLEN" => {
                let n = num(threshold)?;
                trim.maxlen = Some(
                    usize::try_from(n)
                        .map_err(|_| R::err("ERR value is out of range, must be positive"))?,
                );
            }
            b"MINID" => {
                let (id, _) = parse_id_range(threshold, false)?;
                trim.minid = Some(id);
            }
            _ => return Err(R::err(SYNTAX)),
        }
        if a.get(j).is_some_and(|x| x.eq_ignore_ascii_case(b"LIMIT")) {
            let _ = num(a.get(j + 1).ok_or_else(|| R::err(SYNTAX))?)?;
            j += 2;
        }
        if j != a.len() {
            return Err(R::err(SYNTAX));
        }
        Ok(trim)
    }
    /// Whether the oldest entry is outside the limits.
    fn applies(&self, st: &StreamData) -> bool {
        self.maxlen.is_some_and(|n| st.entries.len() > n)
            || st
                .entries
                .first_key_value()
                .is_some_and(|(first, _)| self.minid.is_some_and(|minid| *first < minid))
    }
    /// Drop the oldest entries until the limits hold, and count them.
    fn apply(&self, st: &mut StreamData) -> usize {
        let before = st.entries.len();
        while self.applies(st) {
            let Some((first, _)) = st.entries.pop_first() else {
                break;
            };
            st.max_deleted_id = st.max_deleted_id.max(first);
        }
        before - st.entries.len()
    }
}
fn xrange(rev: bool, a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let (from_arg, to_arg) = if rev { (&a[2], &a[1]) } else { (&a[1], &a[2]) };
    let (start_id, start_excl) = parse_id_range(from_arg, false)?;
    let (end_id, end_excl) = parse_id_range(to_arg, true)?;
    let mut i = 3;
    let mut count = None;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        if opt == b"COUNT" {
            count = Some(parse_count(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?);
            i += 2;
        } else {
            return Err(R::err(SYNTAX));
        }
    }
    let empty = StreamData::default();
    let st = view(s, &a[0])?.unwrap_or(&empty);
    let above = |id: &StreamId| *id > start_id || (!start_excl && *id == start_id);
    let below = |id: &StreamId| *id < end_id || (!end_excl && *id == end_id);
    let limit = count.unwrap_or(usize::MAX);
    let row = |(id, f): (&StreamId, &Vec<_>)| entry_reply(*id, f);
    let rows = if rev {
        st.entries
            .range(..=end_id)
            .rev()
            .skip_while(|(id, _)| !below(id))
            .take_while(|(id, _)| above(id))
            .take(limit)
            .map(row)
            .collect()
    } else {
        st.entries
            .range(start_id..)
            .skip_while(|(id, _)| !above(id))
            .take_while(|(id, _)| below(id))
            .take(limit)
            .map(row)
            .collect()
    };
    Ok(R::Array(rows))
}
fn xread(a: &Args, s: &mut (impl Dataset + ?Sized), _group: bool, _g: Option<()>) -> Result<R, R> {
    let mut i = 0;
    let mut count = None;
    let mut streams_at = None;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"COUNT" => {
                count = Some(parse_count(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?);
                i += 2;
            }
            b"BLOCK" => {
                let _ = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                i += 2;
            }
            b"STREAMS" => {
                streams_at = Some(i + 1);
                break;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    let start = streams_at.ok_or_else(|| R::err(SYNTAX))?;
    let rest = &a[start..];
    if rest.is_empty() || !rest.len().is_multiple_of(2) {
        return Err(R::err(
            "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified.",
        ));
    }
    let n = rest.len() / 2;
    let keys = &rest[..n];
    let ids = &rest[n..];
    let mut parsed_ids = vec![];
    for raw in ids {
        if raw == b"$" {
            parsed_ids.push(None);
        } else {
            let id = parse_strict_id(raw, 0)?;
            parsed_ids.push(Some(id));
        }
    }
    let mut result = vec![];
    for (key, spec) in keys.iter().zip(parsed_ids) {
        let Some(st) = view(s, key)? else {
            continue;
        };
        let after = match spec {
            None => st.last_id,
            Some(id) => id,
        };
        let rows: Vec<_> = st
            .entries
            .range((Bound::Excluded(after), Bound::Unbounded))
            .take(count.unwrap_or(usize::MAX))
            .map(|(id, f)| entry_reply(*id, f))
            .collect();
        if !rows.is_empty() {
            result.push(R::Array(vec![R::Bulk(key.clone()), R::Array(rows)]));
        }
    }
    if result.is_empty() {
        Ok(R::Null)
    } else {
        Ok(R::Array(result))
    }
}
fn nogroup() -> R {
    R::err("NOGROUP No such key or consumer group")
}
fn parse_group_id(raw: &[u8], st: &StreamData) -> Result<StreamId, R> {
    if raw == b"$" {
        Ok(st.last_id)
    } else {
        parse_strict_id(raw, 0)
    }
}
mod ext;
mod groups;
use ext::*;
use groups::*;
