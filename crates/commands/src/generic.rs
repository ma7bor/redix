use crate::operation::*;
use rr_kernel::{Args, OK, Reply as R};
use rr_keyspace::{Data, Entry};
use std::collections::VecDeque;
pub fn scan_keys(s: &mut (impl Dataset + ?Sized), a: &Args) -> Result<R, R> {
    let cursor = parse_cursor(&a[0])?;
    let refs: Vec<&[u8]> = a.iter().map(Vec::as_slice).collect();
    let opts = scan_options(&refs, 1, true, false)?;
    let (pattern, count, ty) = (opts.pattern, opts.count, opts.ty);
    let mut keys = s.keys(false);
    keys.sort();
    let db = s.db();
    let mut out = vec![];
    for (d, k) in keys {
        if d != db {
            continue;
        }
        if let Some(p) = &pattern
            && !glob(p, &k)
        {
            continue;
        }
        if let Some(t) = &ty {
            let actual = s.get_db(d, &k).map(|e| match e.data {
                Data::String(_) => "string",
                Data::List(_) => "list",
                Data::Set(_) => "set",
                Data::Hash(_) => "hash",
                Data::Zset(_) => "zset",
                Data::Stream(_) => "stream",
                Data::Array(_) => "array",
                Data::Gcra(_) => "gcra",
                Data::Bitmap { .. } => "bitmap",
                Data::Module { .. } => "module",
            });
            let matches = actual.is_some_and(|a| a.as_bytes() == t.as_slice());
            if !matches {
                continue;
            }
        }
        out.push(k);
    }
    let (next, page) = scan_page(out, cursor, count);
    Ok(R::Array(vec![
        R::Bulk(next),
        R::Array(page.into_iter().map(R::Bulk).collect()),
    ]))
}
pub fn copy(s: &mut (impl Dataset + ?Sized), a: &Args) -> Result<R, R> {
    let src = &a[0];
    let dst = &a[1];
    let mut db = s.db();
    let mut replace = false;
    let mut i = 2;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"DB" => {
                let n = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                if !(0..16).contains(&n) {
                    return Err(R::err("ERR DB index is out of range"));
                }
                db = n as u8;
                i += 2;
            }
            b"REPLACE" => {
                replace = true;
                i += 1;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    let sdb = s.db();
    if sdb == db && src == dst {
        return Err(R::err("ERR source and destination objects are the same"));
    }
    let Some(v) = s.get_db(sdb, src) else {
        return Ok(R::Int(0));
    };
    if !replace && s.get_db(db, dst).is_some() {
        return Ok(R::Int(0));
    }
    s.put_db(db, dst, Some(v));
    Ok(R::Int(1))
}
pub fn mv(s: &mut (impl Dataset + ?Sized), a: &Args) -> Result<R, R> {
    let db = num(&a[1])?;
    if !(0..16).contains(&db) {
        return Err(R::err("ERR DB index is out of range"));
    }
    let target = db as u8;
    let sdb = s.db();
    if sdb == target {
        return Err(R::err("ERR source and destination objects are the same"));
    }
    let Some(v) = s.get_db(sdb, &a[0]) else {
        return Ok(R::Int(0));
    };
    if s.get_db(target, &a[0]).is_some() {
        return Ok(R::Int(0));
    }
    s.put_db(sdb, &a[0], None);
    s.put_db(target, &a[0], Some(v));
    Ok(R::Int(1))
}
pub fn swapdb(s: &mut (impl Dataset + ?Sized), a: &Args) -> Result<R, R> {
    let d1 = num(&a[0])?;
    let d2 = num(&a[1])?;
    if !(0..16).contains(&d1) || !(0..16).contains(&d2) {
        return Err(R::err("ERR DB index is out of range"));
    }
    let d1 = d1 as u8;
    let d2 = d2 as u8;
    if d1 == d2 {
        return Ok(OK);
    }
    let keys = s.keys(true);
    let mut moved = vec![];
    for (d, k) in keys {
        if (d == d1 || d == d2)
            && let Some(v) = s.get_db(d, &k)
        {
            moved.push((d, k, v));
        }
    }
    for (d, k, _) in &moved {
        s.put_db(*d, k, None);
    }
    for (d, k, v) in moved {
        let to = if d == d1 { d2 } else { d1 };
        s.put_db(to, &k, Some(v));
    }
    Ok(OK)
}
pub fn object(s: &mut (impl Dataset + ?Sized), a: &Args) -> Result<R, R> {
    let sub = a[0].to_ascii_uppercase();
    let key = &a[1];
    let Some(entry) = s.get(key) else {
        return Ok(R::Null);
    };
    match sub.as_slice() {
        b"ENCODING" => {
            let enc = match &entry.data {
                Data::String(b) => {
                    if b.len() <= 44 {
                        "embstr"
                    } else {
                        "raw"
                    }
                }
                Data::List(_) => "quicklist",
                Data::Hash(m) => {
                    if m.len() <= 512 {
                        "listpack"
                    } else {
                        "hashtable"
                    }
                }
                Data::Set(m) => {
                    if m.iter().all(|x| num(x).is_ok()) && m.len() <= 512 {
                        "intset"
                    } else if m.len() <= 128 {
                        "listpack"
                    } else {
                        "hashtable"
                    }
                }
                Data::Zset(m) => {
                    if m.len() <= 128 {
                        "listpack"
                    } else {
                        "skiplist"
                    }
                }
                Data::Stream(_) => "stream",
                Data::Array(_) => "array",
                Data::Gcra(_) => "gcra",
                Data::Bitmap { .. } => "raw",
                Data::Module { .. } => "module",
            };
            Ok(R::Status(enc))
        }
        b"REFCOUNT" => Ok(R::Int(1)),
        b"FREQ" => Ok(R::Int(0)),
        b"IDLETIME" => Ok(R::Int(0)),
        _ => Err(R::err("ERR unknown subcommand")),
    }
}
pub fn memory(s: &mut (impl Dataset + ?Sized), a: &Args) -> Result<R, R> {
    let sub = a[0].to_ascii_uppercase();
    match sub.as_slice() {
        b"USAGE" => {
            if a.len() < 2 {
                return Err(R::err(
                    "ERR wrong number of arguments for 'memory|usage' command",
                ));
            }
            let key = &a[1];
            let mut i = 2;
            while i < a.len() {
                if a[i].eq_ignore_ascii_case(b"SAMPLES") {
                    let _ = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                    i += 2;
                } else {
                    return Err(R::err(SYNTAX));
                }
            }
            match s.get(key) {
                Some(e) => Ok(R::Int(rr_keyspace::entry_bytes(key, &e) as i64)),
                None => Ok(R::Null),
            }
        }
        b"PURGE" => Ok(OK),
        b"DOCTOR" => Ok(R::Bulk(b"0".to_vec())),
        b"MALLOC-STATS" => Ok(R::Bulk(Vec::new())),
        _ => Err(R::err("ERR unknown subcommand")),
    }
}
fn replace_star(pattern: &[u8], elem: &[u8]) -> Vec<u8> {
    let mut out = vec![];
    for &b in pattern {
        if b == b'*' {
            out.extend_from_slice(elem);
        } else {
            out.push(b);
        }
    }
    out
}
fn lookup_pattern(s: &mut (impl Dataset + ?Sized), pattern: &[u8], elem: &[u8]) -> Option<Vec<u8>> {
    if let Some(pos) = pattern.windows(2).position(|w| w == b"->") {
        if pos + 2 == pattern.len() {
            let entry = s.view(&replace_star(pattern, elem))?;
            return if let Data::String(b) = &entry.data {
                Some(b.to_vec())
            } else {
                None
            };
        }
        let keypat = &pattern[..pos];
        let fieldpat = &pattern[pos + 2..];
        let key = replace_star(keypat, elem);
        let field = replace_star(fieldpat, elem);
        match s.get(&key) {
            Some(Entry {
                data: Data::Hash(m),
                ..
            }) => m.get(&field).cloned(),
            _ => None,
        }
    } else {
        let key = replace_star(pattern, elem);
        match s.get(&key) {
            Some(Entry {
                data: Data::String(b),
                ..
            }) => Some(b.to_vec()),
            _ => None,
        }
    }
}
pub fn sort(s: &mut (impl Dataset + ?Sized), a: &Args, _t: i64, readonly: bool) -> Result<R, R> {
    let key = &a[0];
    let mut by: Option<Vec<u8>> = None;
    let mut limit: Option<(i64, i64)> = None;
    let mut gets: Vec<Vec<u8>> = vec![];
    let mut desc = false;
    let mut alpha = false;
    let mut store: Option<Vec<u8>> = None;
    let mut i = 1;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"BY" => {
                by = Some(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?.clone());
                i += 2;
            }
            b"LIMIT" => {
                let off = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                let cnt = num(a.get(i + 2).ok_or_else(|| R::err(SYNTAX))?)?;
                limit = Some((off, cnt));
                i += 3;
            }
            b"GET" => {
                gets.push(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?.clone());
                i += 2;
            }
            b"ASC" => {
                desc = false;
                i += 1;
            }
            b"DESC" => {
                desc = true;
                i += 1;
            }
            b"ALPHA" => {
                alpha = true;
                i += 1;
            }
            b"STORE" => {
                if readonly {
                    return Err(R::err(SYNTAX));
                }
                store = Some(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?.clone());
                i += 2;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    let nosort = by.as_ref().is_some_and(|b| !b.contains(&b'*'));
    let mut elems: Vec<Vec<u8>> = match s.get(key) {
        None => vec![],
        Some(Entry {
            data: Data::List(l),
            ..
        }) => l.into_iter().collect(),
        Some(Entry {
            data: Data::Set(m), ..
        }) => m.into_iter().collect(),
        Some(Entry {
            data: Data::Zset(m),
            ..
        }) => {
            if !nosort {
                m.into_keys().collect()
            } else {
                let mut scored: Vec<_> = m.into_iter().collect();
                scored.sort_by(|a, b| a.1.total_cmp(&b.1));
                scored.into_iter().map(|(k, _)| k).collect()
            }
        }
        _ => return Err(R::err(WRONG)),
    };
    if !nosort {
        let mut keyed: Vec<(Vec<u8>, Vec<u8>)> = elems
            .into_iter()
            .map(|e| {
                let weight = match &by {
                    Some(pat) => lookup_pattern(s, pat, &e)
                        .unwrap_or_else(|| if alpha { Vec::new() } else { vec![b'0'] }),
                    None => e.clone(),
                };
                (e, weight)
            })
            .collect();
        if alpha {
            keyed.sort_by(|(_, x), (_, y)| x.cmp(y));
        } else {
            let mut numeric = vec![];
            for (e, w) in keyed {
                let n = std::str::from_utf8(&w)
                    .ok()
                    .and_then(|x| x.parse::<f64>().ok())
                    .filter(|x| !x.is_nan())
                    .ok_or_else(|| {
                        R::err("ERR One or more scores can't be converted into double")
                    })?;
                numeric.push((e, n));
            }
            numeric.sort_by(|(a, x), (b, y)| {
                x.partial_cmp(y)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| a.cmp(b))
            });
            keyed = numeric.into_iter().map(|(e, _)| (e, Vec::new())).collect();
        }
        if desc {
            keyed.reverse();
        }
        elems = keyed.into_iter().map(|(e, _)| e).collect();
    } else if desc {
        elems.reverse();
    }
    if let Some((off, cnt)) = limit {
        elems = elems
            .into_iter()
            .skip(off.max(0) as usize)
            .take(if cnt < 0 { usize::MAX } else { cnt as usize })
            .collect();
    }
    let mut output: Vec<Option<Vec<u8>>> = vec![];
    if gets.is_empty() {
        for e in elems {
            output.push(Some(e));
        }
    } else {
        for e in &elems {
            for pat in &gets {
                if pat == b"#" {
                    output.push(Some(e.clone()));
                } else {
                    output.push(lookup_pattern(s, pat, e));
                }
            }
        }
    }
    if let Some(dest) = store {
        let list: VecDeque<Vec<u8>> = output
            .iter()
            .map(|x| x.clone().unwrap_or_default())
            .collect();
        let len = list.len();
        if list.is_empty() {
            s.put(&dest, None);
        } else {
            s.put(&dest, Some(Entry::with_deadline(Data::List(list), None)));
        }
        Ok(R::number(len))
    } else {
        Ok(R::Array(
            output
                .into_iter()
                .map(|x| x.map_or(R::Null, R::Bulk))
                .collect(),
        ))
    }
}
pub fn dump(s: &mut (impl Dataset + ?Sized), a: &Args) -> Result<R, R> {
    let Some(entry) = s.get(&a[0]) else {
        return Ok(R::Null);
    };
    Ok(R::Bulk(rr_rdb::encode_dump(&entry.data, &entry.field_ttls)))
}
pub fn restore(s: &mut (impl Dataset + ?Sized), a: &Args, t: i64) -> Result<R, R> {
    let key = &a[0];
    let ttl = num(&a[1])?;
    if ttl < 0 {
        return Err(R::err("ERR Invalid TTL value, must be >= 0"));
    }
    let payload = &a[2];
    let mut replace = false;
    let mut absttl = false;
    let mut i = 3;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"REPLACE" => {
                replace = true;
                i += 1;
            }
            b"ABSTTL" => {
                absttl = true;
                i += 1;
            }
            b"IDLETIME" | b"FREQ" => {
                let _ = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                i += 2;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    let bad = || R::err("ERR DUMP payload version or checksum are wrong");
    let (data, field_ttls) = rr_rdb::decode_dump(payload).map_err(|_| bad())?;
    if !replace && s.get(key).is_some() {
        return Err(R::err("BUSYKEY Target key name already exists."));
    }
    let tb = s.time_bounds();
    let (now, latest) = tb.map_or((t, t), |b| (b.earliest_ms, b.latest_ms));
    let deadline = if ttl == 0 {
        None
    } else if absttl {
        Some(ttl)
    } else {
        Some(
            latest
                .checked_add(ttl)
                .ok_or_else(|| R::err("ERR Invalid TTL value, must be >= 0"))?,
        )
    };
    let entry = Entry {
        data,
        deadline,
        field_ttls,
        attrs: vec![],
    };
    let alive = entry.alive(now);
    s.put(key, alive.then_some(entry));
    Ok(OK)
}
