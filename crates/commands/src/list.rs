use crate::operation::*;
use rr_kernel::{Args, OK, Reply as R};
use rr_keyspace::{Data, Entry};
use std::collections::VecDeque;
type List = VecDeque<Vec<u8>>;
fn load(s: &mut (impl Dataset + ?Sized), k: &[u8]) -> Result<(List, Option<i64>, bool), R> {
    match s.get(k) {
        None => Ok((VecDeque::new(), None, false)),
        Some(Entry {
            data: Data::List(m),
            deadline,
            ..
        }) => Ok((m, deadline, true)),
        _ => Err(R::err(WRONG)),
    }
}
fn save(s: &mut (impl Dataset + ?Sized), k: &[u8], m: List, deadline: Option<i64>) {
    if m.is_empty() {
        s.put(k, None)
    } else {
        s.put(k, Some(Entry::with_deadline(Data::List(m), deadline)))
    }
}
fn parse_side(b: &[u8]) -> Result<bool, R> {
    if b.eq_ignore_ascii_case(b"LEFT") {
        Ok(true)
    } else if b.eq_ignore_ascii_case(b"RIGHT") {
        Ok(false)
    } else {
        Err(R::err(SYNTAX))
    }
}
pub fn run(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let k = &a[0];
    match name {
        "LMOVE" | "RPOPLPUSH" => {
            let (src, dst, from_left, to_left) = if name == "LMOVE" {
                (k, &a[1], parse_side(&a[2])?, parse_side(&a[3])?)
            } else {
                (k, &a[1], false, true)
            };
            let (mut sm, sdeadline, sexists) = load(s, src)?;
            if !sexists {
                return Ok(R::Null);
            }
            if src == dst {
                let x = if from_left {
                    sm.pop_front()
                } else {
                    sm.pop_back()
                }
                .unwrap();
                if to_left {
                    sm.push_front(x.clone())
                } else {
                    sm.push_back(x.clone())
                }
                save(s, src, sm, sdeadline);
                return Ok(R::Bulk(x));
            }
            let (mut dm, ddeadline, dexists) = load(s, dst)?;
            let x = if from_left {
                sm.pop_front()
            } else {
                sm.pop_back()
            }
            .unwrap();
            save(s, src, sm, sdeadline);
            if to_left {
                dm.push_front(x.clone())
            } else {
                dm.push_back(x.clone())
            }
            save(s, dst, dm, ddeadline);
            let _ = dexists;
            Ok(R::Bulk(x))
        }
        "LMPOP" => {
            let numkeys = num(&a[0])?;
            if numkeys <= 0 {
                return Err(R::err("ERR numkeys should be greater than 0"));
            }
            let n = usize::try_from(numkeys).map_err(|_| R::err(INT))?;
            if 1 + n >= a.len() {
                return Err(R::err(SYNTAX));
            }
            let left = parse_side(&a[1 + n])?;
            let rest = &a[2 + n..];
            let count = if rest.is_empty() {
                1usize
            } else if rest.len() == 2 && rest[0].eq_ignore_ascii_case(b"COUNT") {
                let c = num(&rest[1])?;
                if c <= 0 {
                    return Err(R::err("ERR count should be greater than 0"));
                }
                usize::try_from(c).map_err(|_| R::err(INT))?
            } else {
                return Err(R::err(SYNTAX));
            };
            for key in &a[1..1 + n] {
                let (mut m, deadline, exists) = load(s, key)?;
                if exists && !m.is_empty() {
                    let mut out = vec![];
                    for _ in 0..count.min(m.len()) {
                        let x = if left { m.pop_front() } else { m.pop_back() }.unwrap();
                        out.push(R::Bulk(x));
                    }
                    save(s, key, m, deadline);
                    return Ok(R::Array(vec![R::Bulk(key.clone()), R::Array(out)]));
                }
            }
            Ok(R::Null)
        }
        _ => run_single(name, k, a, s),
    }
}
fn parse_where(b: &[u8]) -> Result<bool, R> {
    if b.eq_ignore_ascii_case(b"BEFORE") {
        Ok(true)
    } else if b.eq_ignore_ascii_case(b"AFTER") {
        Ok(false)
    } else {
        Err(R::err(SYNTAX))
    }
}
/// List writes that can change the stored value directly. `None` leaves the
/// command to the copying path, which also handles every error reply.
fn in_place(name: &str, k: &[u8], a: &Args, s: &mut (impl Dataset + ?Sized)) -> Option<R> {
    let Data::List(old) = &s.view(k)?.data else {
        return None;
    };
    let len = old.len();
    let left = name.starts_with('L');
    match name {
        "LPUSH" | "RPUSH" | "LPUSHX" | "RPUSHX" => {
            let Data::List(m) = s.edit(k)? else {
                return None;
            };
            for x in &a[1..] {
                if left {
                    m.push_front(x.clone())
                } else {
                    m.push_back(x.clone())
                }
            }
            Some(R::number(m.len()))
        }
        "LPOP" | "RPOP" => {
            let count = match a.get(1) {
                Some(raw) => usize::try_from(num(raw).ok()?).ok()?,
                None => 1,
            };
            if count == 0 || count >= len {
                return None;
            }
            let Data::List(m) = s.edit(k)? else {
                return None;
            };
            let mut items = (0..count)
                .filter_map(|_| if left { m.pop_front() } else { m.pop_back() })
                .map(R::Bulk);
            if a.len() == 2 {
                Some(R::Array(items.collect()))
            } else {
                items.next()
            }
        }
        "LSET" => {
            let i = num(&a[1]).ok()?;
            let i = usize::try_from(if i < 0 { i + len as i64 } else { i }).ok()?;
            if i >= len {
                return None;
            }
            let Data::List(m) = s.edit(k)? else {
                return None;
            };
            m[i] = a[2].clone();
            Some(OK)
        }
        "LTRIM" => {
            let range = span(len, num(&a[1]).ok()?, num(&a[2]).ok()?);
            if range.is_empty() {
                return None;
            }
            let Data::List(m) = s.edit(k)? else {
                return None;
            };
            m.truncate(range.end);
            m.drain(..range.start);
            Some(OK)
        }
        _ => None,
    }
}
fn run_single(name: &str, k: &[u8], a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    if matches!(name, "LLEN" | "LRANGE" | "LINDEX") {
        return read(name, a, s);
    }
    if let Some(reply) = in_place(name, k, a, s) {
        return Ok(reply);
    }
    // Redis rejects a bad LINSERT position before it looks up the key.
    let before = if name == "LINSERT" {
        parse_where(&a[1])?
    } else {
        false
    };
    let (mut m, deadline, exists) = load(s, k)?;
    match name {
        "LPOP" | "RPOP" => {
            let count = if a.len() == 2 {
                let c = num(&a[1])?;
                Some(
                    usize::try_from(c)
                        .map_err(|_| R::err("ERR value is out of range, must be positive"))?,
                )
            } else {
                None
            };
            if !exists {
                return Ok(R::Null);
            }
            if let Some(c) = count {
                if c == 0 {
                    return Ok(R::Array(vec![]));
                }
                let mut items = vec![];
                for _ in 0..c.min(m.len()) {
                    let x = if name == "LPOP" {
                        m.pop_front()
                    } else {
                        m.pop_back()
                    }
                    .unwrap();
                    items.push(R::Bulk(x));
                }
                save(s, k, m, deadline);
                Ok(R::Array(items))
            } else {
                let x = if name == "LPOP" {
                    m.pop_front()
                } else {
                    m.pop_back()
                }
                .unwrap();
                save(s, k, m, deadline);
                Ok(R::Bulk(x))
            }
        }
        "LPUSH" | "RPUSH" | "LPUSHX" | "RPUSHX" => {
            if name.ends_with('X') && !exists {
                return Ok(R::Int(0));
            }
            for x in &a[1..] {
                if name.starts_with('L') {
                    m.push_front(x.clone())
                } else {
                    m.push_back(x.clone())
                }
            }
            let len = m.len();
            save(s, k, m, deadline);
            Ok(R::number(len))
        }
        "LTRIM" => {
            if !exists {
                return Ok(OK);
            }
            let range = span(m.len(), num(&a[1])?, num(&a[2])?);
            let out: VecDeque<_> = m.range(range).cloned().collect();
            save(s, k, out, deadline);
            Ok(OK)
        }
        "LSET" => {
            let mut i = num(&a[1])?;
            if i < 0 {
                i += m.len() as i64
            }
            if !exists {
                return Err(R::err("ERR no such key"));
            }
            *m.get_mut(i as usize)
                .ok_or_else(|| R::err("ERR index out of range"))? = a[2].clone();
            save(s, k, m, deadline);
            Ok(OK)
        }
        "LINSERT" => {
            if !exists {
                return Ok(R::Int(0));
            }
            let Some(pos) = m.iter().position(|x| x == &a[2]) else {
                return Ok(R::Int(-1));
            };
            let at = if before { pos } else { pos + 1 };
            m.insert(at, a[3].clone());
            let len = m.len();
            save(s, k, m, deadline);
            Ok(R::number(len))
        }
        "LREM" => {
            if !exists {
                return Ok(R::Int(0));
            }
            let count = num(&a[1])?;
            let target = &a[2];
            let mut out = VecDeque::new();
            let mut removed = 0i64;
            if count >= 0 {
                for x in m {
                    if &x == target && (count == 0 || removed < count) {
                        removed += 1;
                    } else {
                        out.push_back(x);
                    }
                }
            } else {
                let limit = count.unsigned_abs();
                for x in m.into_iter().rev() {
                    if &x == target && (removed as u64) < limit {
                        removed += 1;
                    } else {
                        out.push_front(x);
                    }
                }
            }
            if removed > 0 {
                save(s, k, out, deadline);
            }
            Ok(R::Int(removed))
        }
        "LPOS" => {
            let target = &a[1];
            let mut rank = 1i64;
            let mut count: Option<usize> = None;
            let mut maxlen = 0usize;
            let mut i = 2;
            while i < a.len() {
                let opt = a[i].to_ascii_uppercase();
                match opt.as_slice() {
                    b"RANK" => {
                        rank = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                        if rank == 0 {
                            return Err(R::err(
                                "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list",
                            ));
                        }
                        i += 2;
                    }
                    b"COUNT" => {
                        let c = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                        if c < 0 {
                            return Err(R::err("ERR COUNT can't be negative"));
                        }
                        count = Some(usize::try_from(c).map_err(|_| R::err(INT))?);
                        i += 2;
                    }
                    b"MAXLEN" => {
                        let c = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                        if c < 0 {
                            return Err(R::err("ERR MAXLEN can't be negative"));
                        }
                        maxlen = usize::try_from(c).map_err(|_| R::err(INT))?;
                        i += 2;
                    }
                    _ => return Err(R::err(SYNTAX)),
                }
            }
            if !exists {
                return Ok(if count.is_some() {
                    R::Array(vec![])
                } else {
                    R::Null
                });
            }
            let mut outcome = vec![];
            let mut skipped = 0u64;
            let need_skip = rank.unsigned_abs() - 1;
            let indices: Box<dyn Iterator<Item = usize>> = if rank > 0 {
                Box::new(0..m.len())
            } else {
                Box::new((0..m.len()).rev())
            };
            let limit = if maxlen > 0 { maxlen } else { usize::MAX };
            for idx in indices.take(limit) {
                if &m[idx] == target {
                    if skipped < need_skip {
                        skipped += 1;
                        continue;
                    }
                    outcome.push(idx);
                    if let Some(c) = count {
                        if c > 0 && outcome.len() >= c {
                            break;
                        }
                    } else {
                        break;
                    }
                }
            }
            if count.is_some() {
                Ok(R::Array(
                    outcome.into_iter().map(|x| R::Int(x as i64)).collect(),
                ))
            } else {
                Ok(outcome.first().map_or(R::Null, |x| R::Int(*x as i64)))
            }
        }
        _ => Err(R::err(SYNTAX)),
    }
}
fn read(name: &str, a: &Args, s: &(impl Dataset + ?Sized)) -> Result<R, R> {
    let empty = List::new();
    let m = match s.view(&a[0]).map(|e| &e.data) {
        None => &empty,
        Some(Data::List(m)) => m,
        _ => return Err(R::err(WRONG)),
    };
    match name {
        "LLEN" => Ok(R::number(m.len())),
        "LRANGE" => {
            let range = span(m.len(), num(&a[1])?, num(&a[2])?);
            Ok(R::Array(m.range(range).cloned().map(R::Bulk).collect()))
        }
        "LINDEX" => {
            let mut i = num(&a[1])?;
            if i < 0 {
                i += m.len() as i64
            }

            Ok(if i < 0 {
                R::Null
            } else {
                m.get(i as usize).cloned().map_or(R::Null, R::Bulk)
            })
        }

        _ => Err(R::err(SYNTAX)),
    }
}

pub(super) fn move_many(a: &Args, blocking: bool, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let left = parse_side(&a[2])?;
    let dest_left = parse_side(&a[3])?;
    if blocking {
        super::blocking::parse_timeout(&a[4])?;
    }
    let (n, exact, bulk) = match &a[4 + usize::from(blocking)..] {
        [] => (1, false, false),
        [mode, n, order]
            if (mode.eq_ignore_ascii_case(b"COUNT") || mode.eq_ignore_ascii_case(b"EXACTLY"))
                && (order.eq_ignore_ascii_case(b"OBO") || order.eq_ignore_ascii_case(b"BULK")) =>
        {
            let n = rr_kernel::integer(n)
                .filter(|n| *n > 0)
                .ok_or_else(|| R::err("ERR count should be greater than 0"))?;
            (
                n as usize,
                mode.eq_ignore_ascii_case(b"EXACTLY"),
                order.eq_ignore_ascii_case(b"BULK"),
            )
        }
        _ => return Err(R::err(SYNTAX)),
    };
    let (mut src, ttl, _) = load(s, &a[0])?;
    if src.is_empty() || exact && src.len() < n {
        return Ok(R::Abort);
    }
    let n = n.min(src.len());
    let start = if left { 0 } else { src.len() - n };
    let mut block: Vec<_> = src.drain(start..start + n).collect();
    if !bulk && left == dest_left {
        block.reverse();
    }
    let (mut dest, deadline) = if a[0] == a[1] {
        (src, ttl)
    } else {
        let (dest, d, _) = load(s, &a[1])?;
        save(s, &a[0], src, ttl);
        (dest, d)
    };
    if dest_left {
        for item in block.iter().rev() {
            dest.push_front(item.clone());
        }
    } else {
        dest.extend(block.iter().cloned());
    }
    save(s, &a[1], dest, deadline);
    Ok(R::Array(block.into_iter().map(R::Bulk).collect()))
}
