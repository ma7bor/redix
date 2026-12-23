use crate::operation::*;
use rr_kernel::{Args, Reply as R};
use rr_keyspace::{Data, Entry};
use std::collections::BTreeMap;
type Z = BTreeMap<Vec<u8>, f64>;
fn load(s: &mut (impl Dataset + ?Sized), k: &[u8]) -> Result<(Z, Option<i64>, bool), R> {
    match s.get(k) {
        None => Ok((BTreeMap::new(), None, false)),
        Some(Entry {
            data: Data::Zset(m),
            deadline,
            ..
        }) => Ok((m, deadline, true)),
        _ => Err(R::err(WRONG)),
    }
}
fn save(s: &mut (impl Dataset + ?Sized), k: &[u8], m: Z, deadline: Option<i64>) {
    if m.is_empty() {
        s.put(k, None)
    } else {
        s.put(k, Some(Entry::with_deadline(Data::Zset(m), deadline)))
    }
}
/// Borrow a sorted set for reading.
fn view<'a>(s: &'a (impl Dataset + ?Sized), k: &[u8]) -> Result<Option<&'a Z>, R> {
    match s.view(k).map(|e| &e.data) {
        None => Ok(None),
        Some(Data::Zset(m)) => Ok(Some(m)),
        Some(_) => Err(R::err(WRONG)),
    }
}
/// Store new or changed scores, in place when the dataset allows it.
fn upsert(s: &mut (impl Dataset + ?Sized), k: &[u8], scores: Z) -> Result<(), R> {
    if view(s, k)?.is_some()
        && let Some(Data::Zset(m)) = s.edit(k)
    {
        m.extend(scores);
        return Ok(());
    }
    let (mut m, deadline, _) = load(s, k)?;
    m.extend(scores);
    save(s, k, m, deadline);
    Ok(())
}
/// Remove members known to be present, in place when some members remain.
fn remove(s: &mut (impl Dataset + ?Sized), k: &[u8], members: &[&[u8]]) -> Result<(), R> {
    if view(s, k)?.is_some_and(|m| m.len() > members.len())
        && let Some(Data::Zset(m)) = s.edit(k)
    {
        for member in members {
            m.remove(*member);
        }
        return Ok(());
    }
    let (mut m, deadline, _) = load(s, k)?;
    for member in members {
        m.remove(*member);
    }
    save(s, k, m, deadline);
    Ok(())
}
type Scored<'a> = (&'a [u8], f64);
fn by_score(a: &Scored<'_>, b: &Scored<'_>) -> std::cmp::Ordering {
    a.1.partial_cmp(&b.1)
        .unwrap_or(std::cmp::Ordering::Equal)
        .then_with(|| a.0.cmp(b.0))
}
fn owned(list: &[Scored<'_>]) -> Vec<(Vec<u8>, f64)> {
    list.iter().map(|(k, v)| (k.to_vec(), *v)).collect()
}
/// The members at `range` in score order. Only that part is fully sorted.
fn ranked(m: &Z, rev: bool, range: std::ops::Range<usize>) -> Vec<(Vec<u8>, f64)> {
    if range.is_empty() {
        return vec![];
    }
    let order = |a: &Scored<'_>, b: &Scored<'_>| {
        if rev { by_score(b, a) } else { by_score(a, b) }
    };
    let mut list: Vec<Scored<'_>> = m.iter().map(|(k, v)| (k.as_slice(), *v)).collect();
    if range.end < list.len() {
        list.select_nth_unstable_by(range.end, order);
        list.truncate(range.end);
    }
    if range.start > 0 {
        list.select_nth_unstable_by(range.start, order);
    }
    let list = &mut list[range.start..];
    list.sort_unstable_by(order);
    owned(list)
}
fn sorted(m: &Z, rev: bool) -> Vec<(Vec<u8>, f64)> {
    ranked(m, rev, 0..m.len())
}
fn score_bound(b: &[u8]) -> Result<(f64, bool), R> {
    let (raw, excl) = if let Some(rest) = b.strip_prefix(b"(") {
        (rest, true)
    } else {
        (b, false)
    };
    let x = float(raw).map_err(|_| R::err("ERR min or max is not a float"))?;
    Ok((x, excl))
}
fn score_ok_min(score: f64, bound: (f64, bool)) -> bool {
    if bound.1 {
        score > bound.0
    } else {
        score >= bound.0
    }
}
fn score_ok_max(score: f64, bound: (f64, bool)) -> bool {
    if bound.1 {
        score < bound.0
    } else {
        score <= bound.0
    }
}
#[derive(Clone)]
enum Lex {
    NegInf,
    PosInf,
    Incl(Vec<u8>),
    Excl(Vec<u8>),
}
fn lex_bound(b: &[u8]) -> Result<Lex, R> {
    let bad = || R::err("ERR min or max not valid string range item");
    match b.first() {
        Some(b'-') if b.len() == 1 => Ok(Lex::NegInf),
        Some(b'+') if b.len() == 1 => Ok(Lex::PosInf),
        Some(b'[') => Ok(Lex::Incl(b[1..].to_vec())),
        Some(b'(') => Ok(Lex::Excl(b[1..].to_vec())),
        _ => Err(bad()),
    }
}
fn lex_ok_min(member: &[u8], bound: &Lex) -> bool {
    match bound {
        Lex::NegInf => true,
        Lex::PosInf => false,
        Lex::Incl(x) => member >= x.as_slice(),
        Lex::Excl(x) => member > x.as_slice(),
    }
}
fn lex_ok_max(member: &[u8], bound: &Lex) -> bool {
    match bound {
        Lex::NegInf => false,
        Lex::PosInf => true,
        Lex::Incl(x) => member <= x.as_slice(),
        Lex::Excl(x) => member < x.as_slice(),
    }
}
/// Sort the members a filter kept, then copy out only those within the limit.
fn limited(mut list: Vec<Scored<'_>>, rev: bool, limit: Option<(i64, i64)>) -> Vec<(Vec<u8>, f64)> {
    list.sort_unstable_by(by_score);
    if rev {
        list.reverse();
    }
    let (skip, take) = match limit {
        None => (0, usize::MAX),
        Some((offset, _)) if offset < 0 => (0, 0),
        Some((offset, count)) => (
            offset as usize,
            usize::try_from(count).unwrap_or(usize::MAX),
        ),
    };
    let start = skip.min(list.len());
    let end = start.saturating_add(take).min(list.len());
    owned(&list[start..end])
}
enum RangeMode {
    Index,
    Score,
    Lex,
}
fn select_range(
    m: &Z,
    start: &[u8],
    stop: &[u8],
    mode: &RangeMode,
    rev: bool,
    limit: Option<(i64, i64)>,
) -> Result<Vec<(Vec<u8>, f64)>, R> {
    match mode {
        RangeMode::Index => {
            let i = num(start)?;
            let j = num(stop)?;
            Ok(ranked(m, rev, span(m.len(), i, j)))
        }
        RangeMode::Score => {
            let (min_b, max_b) = if rev { (stop, start) } else { (start, stop) };
            let min = score_bound(min_b)?;
            let max = score_bound(max_b)?;
            let list = m
                .iter()
                .filter(|(_, score)| score_ok_min(**score, min) && score_ok_max(**score, max))
                .map(|(k, v)| (k.as_slice(), *v))
                .collect();
            Ok(limited(list, rev, limit))
        }
        RangeMode::Lex => {
            let (min_b, max_b) = if rev { (stop, start) } else { (start, stop) };
            let min = lex_bound(min_b)?;
            let max = lex_bound(max_b)?;
            let list = m
                .iter()
                .filter(|(member, _)| lex_ok_min(member, &min) && lex_ok_max(member, &max))
                .map(|(k, v)| (k.as_slice(), *v))
                .collect();
            Ok(limited(list, rev, limit))
        }
    }
}
fn double(x: f64) -> String {
    format_float(x)
}
pub fn run(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    match name {
        "ZADD" => {
            let k = &a[0];
            let mut nx = false;
            let mut xx = false;
            let mut gt = false;
            let mut lt = false;
            let mut ch = false;
            let mut incr = false;
            let mut i = 1;
            while i < a.len() {
                let opt = a[i].to_ascii_uppercase();
                match opt.as_slice() {
                    b"NX" => nx = true,
                    b"XX" => xx = true,
                    b"GT" => gt = true,
                    b"LT" => lt = true,
                    b"CH" => ch = true,
                    b"INCR" => incr = true,
                    _ => break,
                }
                i += 1;
            }
            if nx && xx {
                return Err(R::err(
                    "ERR XX and NX options at the same time are not compatible",
                ));
            }
            if (gt && lt) || (nx && (gt || lt)) {
                return Err(R::err(
                    "ERR GT, LT, and/or NX options at the same time are not compatible",
                ));
            }
            let pairs = &a[i..];
            if pairs.is_empty() || !pairs.len().is_multiple_of(2) {
                return Err(R::err(SYNTAX));
            }
            if incr && pairs.len() > 2 {
                return Err(R::err(
                    "ERR INCR option supports a single increment-element pair",
                ));
            }
            let mut parsed = vec![];
            for kv in pairs.chunks_exact(2) {
                let score = float(&kv[0])?;
                parsed.push((score, kv[1].clone()));
            }
            let empty = Z::new();
            let m = view(s, k)?.unwrap_or(&empty);
            if incr {
                let (delta, member) = (&parsed[0].0, &parsed[0].1);
                let exist = m.get(member).copied();
                if nx && exist.is_some() {
                    return Ok(R::Null);
                }
                if xx && exist.is_none() {
                    return Ok(R::Null);
                }
                let current = exist.unwrap_or(0.0);
                let new = current + delta;
                if new.is_nan() {
                    return Err(R::err("ERR resulting score is not a number (NaN)"));
                }
                if exist.is_some() && gt && new <= current {
                    return Ok(R::Null);
                }
                if exist.is_some() && lt && new >= current {
                    return Ok(R::Null);
                }
                upsert(s, k, Z::from([(member.clone(), new)]))?;
                return Ok(R::Double(new));
            }
            let mut added = 0usize;
            let mut changed = 0usize;
            // Later pairs in one command see the scores set by earlier ones.
            let mut scores = Z::new();
            for (score, member) in parsed {
                let exist = scores.get(&member).or_else(|| m.get(&member)).copied();
                if nx && exist.is_some() {
                    continue;
                }
                if xx && exist.is_none() {
                    continue;
                }
                if let Some(old) = exist {
                    if gt && score <= old {
                        continue;
                    }
                    if lt && score >= old {
                        continue;
                    }
                    if score != old {
                        changed += 1;
                        scores.insert(member, score);
                    }
                } else {
                    added += 1;
                    changed += 1;
                    scores.insert(member, score);
                }
            }
            if changed > 0 {
                upsert(s, k, scores)?;
            }
            Ok(R::Int(if ch { changed } else { added } as i64))
        }
        "ZINCRBY" => {
            let inc = float(&a[1])?;
            let member = &a[2];
            let old = view(s, &a[0])?.and_then(|m| m.get(member)).copied();
            let new = old.unwrap_or(0.0) + inc;
            if new.is_nan() {
                return Err(R::err("ERR resulting score is not a number (NaN)"));
            }
            upsert(s, &a[0], Z::from([(member.clone(), new)]))?;
            Ok(R::Double(new))
        }
        "ZREM" => {
            let mut present = match view(s, &a[0])? {
                Some(m) => a[1..]
                    .iter()
                    .filter(|k| m.contains_key(*k))
                    .map(Vec::as_slice)
                    .collect(),
                None => vec![],
            };
            present.sort_unstable();
            present.dedup();
            if !present.is_empty() {
                remove(s, &a[0], &present)?;
            }
            Ok(R::number(present.len()))
        }
        "ZCARD" | "ZSCORE" | "ZMSCORE" => read(name, a, s),
        "ZCOUNT" => {
            let min = score_bound(&a[1])?;
            let max = score_bound(&a[2])?;
            let empty = Z::new();
            let m = view(s, &a[0])?.unwrap_or(&empty);
            Ok(R::number(
                m.values()
                    .filter(|x| score_ok_min(**x, min) && score_ok_max(**x, max))
                    .count(),
            ))
        }
        "ZLEXCOUNT" => {
            let min = lex_bound(&a[1])?;
            let max = lex_bound(&a[2])?;
            let empty = Z::new();
            let m = view(s, &a[0])?.unwrap_or(&empty);
            Ok(R::number(
                m.keys()
                    .filter(|k| lex_ok_min(k, &min) && lex_ok_max(k, &max))
                    .count(),
            ))
        }
        "ZRANK" | "ZREVRANK" => {
            let mut withscore = false;
            if a.len() == 3 {
                if !a[2].eq_ignore_ascii_case(b"WITHSCORE") {
                    return Err(R::err(SYNTAX));
                }
                withscore = true;
            }
            let Some((m, score)) = view(s, &a[0])?.and_then(|m| Some((m, *m.get(&a[1])?))) else {
                return Ok(R::Null);
            };
            let target = (a[1].as_slice(), score);
            let below = m
                .iter()
                .filter(|(k, v)| by_score(&(k.as_slice(), **v), &target).is_lt())
                .count();
            let pos = if name == "ZREVRANK" {
                m.len() - 1 - below
            } else {
                below
            };
            if withscore {
                Ok(R::Array(vec![R::Int(pos as i64), R::Double(score)]))
            } else {
                Ok(R::Int(pos as i64))
            }
        }
        "ZPOPMIN" | "ZPOPMAX" => {
            let count = if a.len() == 2 {
                let c = num(&a[1])?;
                usize::try_from(c)
                    .map_err(|_| R::err("ERR value is out of range, must be positive"))?
            } else {
                1
            };
            let Some(m) = view(s, &a[0])?.filter(|m| count > 0 && !m.is_empty()) else {
                return Ok(R::Scored(vec![]));
            };
            let picked = ranked(m, name == "ZPOPMAX", 0..count.min(m.len()));
            let members: Vec<_> = picked.iter().map(|(k, _)| k.as_slice()).collect();
            remove(s, &a[0], &members)?;
            let mut out = vec![];
            for (k, v) in picked {
                out.push(R::Bulk(k));
                out.push(R::Double(v));
            }
            Ok(R::Scored(out))
        }
        "ZREMRANGEBYRANK" => {
            let (mut m, deadline, _) = load(s, &a[0])?;
            let list = sorted(&m, false);
            let range = span(list.len(), num(&a[1])?, num(&a[2])?);
            let mut removed = 0;
            for (k, _) in &list[range] {
                if m.remove(k).is_some() {
                    removed += 1;
                }
            }
            if removed > 0 {
                save(s, &a[0], m, deadline);
            }
            Ok(R::number(removed))
        }
        "ZREMRANGEBYSCORE" => {
            let min = score_bound(&a[1])?;
            let max = score_bound(&a[2])?;
            let (mut m, deadline, _) = load(s, &a[0])?;
            let before = m.len();
            m.retain(|_, x| !(score_ok_min(*x, min) && score_ok_max(*x, max)));
            let removed = before - m.len();
            if removed > 0 {
                save(s, &a[0], m, deadline);
            }
            Ok(R::number(removed))
        }
        "ZREMRANGEBYLEX" => {
            let min = lex_bound(&a[1])?;
            let max = lex_bound(&a[2])?;
            let (mut m, deadline, _) = load(s, &a[0])?;
            let before = m.len();
            m.retain(|k, _| !(lex_ok_min(k, &min) && lex_ok_max(k, &max)));
            let removed = before - m.len();
            if removed > 0 {
                save(s, &a[0], m, deadline);
            }
            Ok(R::number(removed))
        }
        "ZRANGE" | "ZREVRANGE" | "ZRANGEBYSCORE" | "ZREVRANGEBYSCORE" | "ZRANGEBYLEX"
        | "ZREVRANGEBYLEX" => range_cmd(name, a, s),
        "ZRANGESTORE" => zrange_store(a, s),
        "ZUNION" | "ZINTER" | "ZDIFF" | "ZUNIONSTORE" | "ZINTERSTORE" | "ZDIFFSTORE" => {
            zset_ops(name, a, s)
        }
        "ZINTERCARD" => zintercard(a, s),
        "ZRANDMEMBER" => zrandmember(a, s, t),
        "ZSCAN" => zscan(a, s),
        _ => Err(R::err(SYNTAX)),
    }
}
fn range_reply(list: Vec<(Vec<u8>, f64)>, withscores: bool) -> R {
    let mut out = vec![];
    for (k, v) in list {
        out.push(R::Bulk(k));
        if withscores {
            out.push(R::Double(v));
        }
    }
    if withscores {
        R::Scored(out)
    } else {
        R::Array(out)
    }
}
fn range_cmd(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let key = &a[0];
    let start = &a[1];
    let stop = &a[2];
    let mut mode = if name.contains("BYSCORE") {
        RangeMode::Score
    } else if name.contains("BYLEX") {
        RangeMode::Lex
    } else {
        RangeMode::Index
    };
    let mut rev = name.starts_with("ZREV");
    let mut withscores = false;
    let mut limit = None;
    let legacy_score = matches!(name, "ZRANGEBYSCORE" | "ZREVRANGEBYSCORE");
    let legacy_lex = matches!(name, "ZRANGEBYLEX" | "ZREVRANGEBYLEX");
    let mut i = 3;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"WITHSCORES" if !legacy_lex => {
                withscores = true;
                i += 1;
            }
            b"BYSCORE" if !legacy_score && !legacy_lex => {
                mode = RangeMode::Score;
                i += 1;
            }
            b"BYLEX" if !legacy_score && !legacy_lex => {
                mode = RangeMode::Lex;
                i += 1;
            }
            b"REV" if !legacy_score && !legacy_lex => {
                rev = !rev;
                i += 1;
            }
            b"LIMIT" if !legacy_lex || true => {
                let off = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                let cnt = num(a.get(i + 2).ok_or_else(|| R::err(SYNTAX))?)?;
                limit = Some((off, cnt));
                i += 3;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    if matches!(mode, RangeMode::Index) && limit.is_some() {
        return Err(R::err(
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
        ));
    }
    if matches!(mode, RangeMode::Lex) && withscores {
        return Err(R::err(
            "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
        ));
    }
    if (legacy_score || legacy_lex)
        && matches!(
            name,
            "ZRANGEBYSCORE" | "ZREVRANGEBYSCORE" | "ZRANGEBYLEX" | "ZREVRANGEBYLEX"
        )
    {
        // legacy commands already fixed the mode above
    }
    let empty = Z::new();
    let m = view(s, key)?.unwrap_or(&empty);
    let list = select_range(m, start, stop, &mode, rev, limit)?;
    Ok(range_reply(list, withscores))
}
fn zrange_store(a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let dest = &a[0];
    let key = &a[1];
    let start = &a[2];
    let stop = &a[3];
    let mut mode = RangeMode::Index;
    let mut rev = false;
    let mut limit = None;
    let mut i = 4;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"BYSCORE" => {
                mode = RangeMode::Score;
                i += 1;
            }
            b"BYLEX" => {
                mode = RangeMode::Lex;
                i += 1;
            }
            b"REV" => {
                rev = !rev;
                i += 1;
            }
            b"LIMIT" => {
                let off = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                let cnt = num(a.get(i + 2).ok_or_else(|| R::err(SYNTAX))?)?;
                limit = Some((off, cnt));
                i += 3;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    if matches!(mode, RangeMode::Index) && limit.is_some() {
        return Err(R::err(
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
        ));
    }
    let empty = Z::new();
    let m = view(s, key)?.unwrap_or(&empty);
    let list = select_range(m, start, stop, &mode, rev, limit)?;
    let result: Z = list.into_iter().collect();
    let len = result.len();
    save(s, dest, result, None);
    Ok(R::number(len))
}
fn load_any_z(s: &mut (impl Dataset + ?Sized), k: &[u8]) -> Result<Z, R> {
    match s.get(k) {
        None => Ok(BTreeMap::new()),
        Some(Entry {
            data: Data::Zset(m),
            ..
        }) => Ok(m),
        Some(Entry {
            data: Data::Set(m), ..
        }) => Ok(m.into_iter().map(|x| (x, 1.0)).collect()),
        _ => Err(R::err(WRONG)),
    }
}
mod extra;
use extra::*;
fn read(name: &str, a: &Args, s: &(impl Dataset + ?Sized)) -> Result<R, R> {
    let empty = Z::new();
    let m = match s.view(&a[0]).map(|e| &e.data) {
        None => &empty,
        Some(Data::Zset(m)) => m,
        _ => return Err(R::err(WRONG)),
    };
    match name {
        "ZCARD" => Ok(R::number(m.len())),
        "ZSCORE" => Ok(m.get(&a[1]).copied().map_or(R::Null, R::Double)),
        "ZMSCORE" => Ok(R::Array(
            a[1..]
                .iter()
                .map(|x| m.get(x).copied().map_or(R::Null, R::Double))
                .collect(),
        )),

        _ => Err(R::err(SYNTAX)),
    }
}

pub(super) fn move_members(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let mut condition = None;
    let mut members = None;
    let mut bounds = None;
    let mut rev = false;
    let mut count = 1;
    if name == "ZMOVEMEMBER" {
        let mut i = 2;
        while i < a.len() {
            match a[i].to_ascii_uppercase().as_slice() {
                b"NX" | b"XX" if condition.is_none() => {
                    condition = Some(a[i].eq_ignore_ascii_case(b"XX"));
                    i += 1;
                }
                b"MEMBERS" if members.is_none() => {
                    let n = a
                        .get(i + 1)
                        .and_then(|v| rr_kernel::integer(v))
                        .filter(|n| *n > 0)
                        .ok_or_else(|| R::err("ERR numMembers should be greater than 0"))?
                        as usize;
                    i += 2;
                    members = Some(a.get(i..i + n).ok_or_else(|| R::err(SYNTAX))?);
                    i += n;
                }
                _ => return Err(R::err(SYNTAX)),
            }
        }
        if members.is_none() {
            return Err(R::err(SYNTAX));
        }
    } else {
        let mut i = 3;
        match a[2].to_ascii_uppercase().as_slice() {
            b"MIN" => {}
            b"MAX" => rev = true,
            b"BYSCORE" if name == "ZMOVE" && a.len() >= 5 => {
                bounds = Some((score_bound(&a[3])?, score_bound(&a[4])?));
                count = usize::MAX;
                i = 5;
            }
            _ => return Err(R::err(SYNTAX)),
        }
        if name == "BZMOVE" {
            super::blocking::parse_timeout(&a[3])?;
            i += 1;
        }
        match &a[i..] {
            [] => {}
            [k, n] if k.eq_ignore_ascii_case(b"COUNT") => {
                let n = rr_kernel::integer(n).unwrap_or(0);
                if n <= 0 {
                    return Err(R::err("ERR count should be greater than 0"));
                }
                count = n as usize;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    let (mut source, ttl, _) = load(s, &a[0])?;
    if source.is_empty() || a[0] == a[1] {
        return Ok(R::Abort);
    }
    let (mut dest, deadline, _) = load(s, &a[1])?;
    let mut dest_changed = false;
    let mut out = vec![];
    if let Some(keys) = members {
        for key in keys {
            if condition.is_some_and(|xx| dest.contains_key(key) != xx) {
                continue;
            }
            if let Some(score) = source.remove(key) {
                dest_changed |= dest.insert(key.clone(), score) != Some(score);
                out.push(R::Array(vec![R::Bulk(key.clone()), R::Double(score)]));
            }
        }
    } else {
        for (k, score) in sorted(&source, rev)
            .into_iter()
            .filter(|(_, v)| {
                bounds.is_none_or(|(lo, hi)| score_ok_min(*v, lo) && score_ok_max(*v, hi))
            })
            .take(count)
        {
            source.remove(&k);
            dest_changed |= dest.insert(k.clone(), score) != Some(score);
            out.push(R::Array(vec![R::Bulk(k), R::Double(score)]));
        }
    }
    if out.is_empty() {
        return Ok(R::Abort);
    }
    save(s, &a[0], source, ttl);
    if dest_changed {
        save(s, &a[1], dest, deadline);
    }
    Ok(R::Array(out))
}
