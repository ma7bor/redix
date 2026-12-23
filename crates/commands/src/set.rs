use crate::operation::*;
use rr_kernel::{Args, Reply as R};
use rr_keyspace::{Data, Entry};
use std::collections::BTreeSet;
type Set = BTreeSet<Vec<u8>>;
fn load(s: &mut (impl Dataset + ?Sized), k: &[u8]) -> Result<(Set, Option<i64>, bool, Ttls), R> {
    match s.get(k) {
        None => Ok((BTreeSet::new(), None, false, Ttls::new())),
        Some(mut entry) => {
            let ttls = entry.take_field_ttls();
            let Data::Set(m) = entry.data else {
                return Err(R::err(WRONG));
            };
            Ok((m, entry.deadline, true, ttls))
        }
    }
}
type Ttls = std::collections::BTreeMap<Vec<u8>, i64>;
fn save(s: &mut (impl Dataset + ?Sized), k: &[u8], m: Set, deadline: Option<i64>, mut ttls: Ttls) {
    if m.is_empty() {
        s.put(k, None)
    } else {
        ttls.retain(|x, _| m.contains(x));
        let mut e = Entry::with_deadline(Data::Set(m), deadline);
        e.set_field_ttls(ttls);
        s.put(k, Some(e))
    }
}
fn load_set(s: &mut (impl Dataset + ?Sized), k: &[u8]) -> Result<Set, R> {
    Ok(load(s, k)?.0)
}
pub fn run(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    let k = &a[0];
    match name {
        "SDIFF" | "SINTER" | "SUNION" | "SDIFFSTORE" | "SINTERSTORE" | "SUNIONSTORE" => {
            let is_store = name.ends_with("STORE");
            let (start, dest) = if is_store {
                (1, Some(&a[0]))
            } else {
                (0, None)
            };
            let mut iter = a[start..].iter();
            let first = load_set(s, iter.next().ok_or_else(|| R::err(SYNTAX))?)?;
            let mut result = first;
            for key in iter {
                let other = load_set(s, key)?;
                match name {
                    "SDIFF" | "SDIFFSTORE" => {
                        result.retain(|x| !other.contains(x));
                    }
                    "SINTER" | "SINTERSTORE" => {
                        result.retain(|x| other.contains(x));
                    }
                    _ => {
                        result.extend(other);
                    }
                }
            }
            if let Some(dest) = dest {
                let len = result.len();
                save(s, dest, result, None, Ttls::new());
                Ok(R::number(len))
            } else {
                Ok(R::Set(result.into_iter().map(R::Bulk).collect()))
            }
        }
        "SINTERCARD" | "SUNIONCARD" | "SDIFFCARD" => {
            let numkeys = num(&a[0])?;
            if numkeys <= 0 {
                return Err(R::err("ERR numkeys should be greater than 0"));
            }
            let n = usize::try_from(numkeys).map_err(|_| R::err(INT))?;
            if 1 + n > a.len() {
                return Err(R::err(SYNTAX));
            }
            let mut limit = 0usize;
            let rest = &a[1 + n..];
            if !rest.is_empty() {
                if rest.len() != 2 || !rest[0].eq_ignore_ascii_case(b"LIMIT") {
                    return Err(R::err(SYNTAX));
                }
                let l = num(&rest[1])?;
                if l < 0 {
                    return Err(R::err("ERR LIMIT can't be negative"));
                }
                limit = usize::try_from(l).map_err(|_| R::err(INT))?;
            }
            let mut result = load_set(s, &a[1])?;
            for key in &a[2..1 + n] {
                let other = load_set(s, key)?;
                match name {
                    "SUNIONCARD" => result.extend(other),
                    "SDIFFCARD" => result.retain(|x| !other.contains(x)),
                    _ => result.retain(|x| other.contains(x)),
                }
            }
            let len = if limit > 0 {
                result.len().min(limit)
            } else {
                result.len()
            };
            Ok(R::number(len))
        }
        "SSCAN" => {
            let cursor = parse_cursor(&a[1])?;
            let refs: Vec<&[u8]> = a.iter().map(Vec::as_slice).collect();
            let opts = scan_options(&refs, 2, false, false)?;
            let (pattern, count) = (opts.pattern, opts.count);
            let (m, _, _, _) = load(s, k)?;
            let items: Vec<Vec<u8>> = m
                .into_iter()
                .filter(|x| pattern.as_ref().is_none_or(|p| glob(p, x)))
                .collect();
            let (next, page) = scan_page(items, cursor, count);
            Ok(R::Array(vec![
                R::Bulk(next),
                R::Array(page.into_iter().map(R::Bulk).collect()),
            ]))
        }
        _ => run_mut(name, k, a, s, t),
    }
}
fn random_members(m: &Set, a: &Args, t: i64) -> Result<R, R> {
    if a.len() == 2 {
        let count = num(&a[1])?;
        if m.is_empty() || count == 0 {
            return Ok(R::Array(vec![]));
        }
        let items: Vec<_> = m.iter().collect();
        let len = items.len();
        let start = (t.unsigned_abs() as usize) % len;
        if count > 0 {
            let take = (count as usize).min(len);
            return Ok(R::Array(
                (0..take)
                    .map(|i| R::Bulk(items[(start + i) % len].clone()))
                    .collect(),
            ));
        }
        let total = usize::try_from(count.unsigned_abs()).map_err(|_| R::err(INT))?;
        if total > 16 << 20 {
            return Err(R::err("ERR count is out of range"));
        }
        return Ok(R::Array(
            (0..total)
                .map(|i| R::Bulk(items[(start + i) % len].clone()))
                .collect(),
        ));
    }
    if m.is_empty() {
        return Ok(R::Null);
    }
    let items: Vec<_> = m.iter().collect();
    Ok(R::Bulk(
        items[(t.unsigned_abs() as usize) % items.len()].clone(),
    ))
}
/// Set writes that can change the stored value directly. `None` leaves the
/// command to the copying path. Sets with member deadlines always take it.
fn in_place(name: &str, k: &[u8], a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Option<R> {
    let entry = s.view(k).filter(|e| !e.has_extras())?;
    let Data::Set(old) = &entry.data else {
        return None;
    };
    let members = &a[1..];
    match name {
        "SADD" => {
            if members.iter().all(|x| old.contains(x)) {
                return Some(R::Int(0));
            }
            let Data::Set(m) = s.edit(k)? else {
                return None;
            };
            let count = members.iter().filter(|x| m.insert(x.to_vec())).count();
            Some(R::number(count))
        }
        "SREM" => {
            if !members.iter().any(|x| old.contains(x)) {
                return Some(R::Int(0));
            }
            if old.len() <= members.len() {
                return None;
            }
            let Data::Set(m) = s.edit(k)? else {
                return None;
            };
            Some(R::number(members.iter().filter(|x| m.remove(*x)).count()))
        }
        "SPOP" => {
            let count = match a.get(1) {
                Some(raw) => usize::try_from(num(raw).ok()?).ok()?,
                None => 1,
            };
            if count == 0 || count >= old.len() {
                return None;
            }
            let start = (t.unsigned_abs() as usize) % old.len();
            let picked: Vec<_> = old
                .iter()
                .skip(start)
                .chain(old)
                .take(count)
                .cloned()
                .collect();
            let Data::Set(m) = s.edit(k)? else {
                return None;
            };
            for x in &picked {
                m.remove(x);
            }
            let mut picked = picked.into_iter().map(R::Bulk);
            if a.len() == 2 {
                Some(R::Array(picked.collect()))
            } else {
                picked.next()
            }
        }
        _ => None,
    }
}
fn run_mut(
    name: &str,
    k: &[u8],
    a: &Args,
    s: &mut (impl Dataset + ?Sized),
    t: i64,
) -> Result<R, R> {
    if matches!(name, "SCARD" | "SISMEMBER" | "SMISMEMBER" | "SMEMBERS") {
        return read(name, a, s, t);
    }
    if name == "SRANDMEMBER"
        && let Some(Entry {
            data: Data::Set(m), ..
        }) = s.view(k).filter(|e| !e.has_extras())
    {
        return random_members(m, a, t);
    }
    if let Some(reply) = in_place(name, k, a, s, t) {
        return Ok(reply);
    }
    let (mut m, deadline, exists, mut ttls) = load(s, k)?;
    match name {
        "SADD" | "SREM" => {
            let count = a[1..]
                .iter()
                .filter(|x| {
                    if name == "SADD" {
                        m.insert(x.to_vec())
                    } else {
                        m.remove(*x)
                    }
                })
                .count();
            if count == 0 {
                return Ok(R::Int(0));
            }
            save(s, k, m, deadline, ttls);
            Ok(R::number(count))
        }
        "SPOP" => {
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
                return Ok(if count.is_some() {
                    R::Array(vec![])
                } else {
                    R::Null
                });
            }
            let mut items: Vec<_> = m.iter().cloned().collect();
            let start = (t.unsigned_abs() as usize) % items.len().max(1);
            items.rotate_left(start);
            match count {
                Some(c) => {
                    if c == 0 {
                        return Ok(R::Array(vec![]));
                    }
                    let take = c.min(items.len());
                    let picked: Vec<_> = items.drain(..take).collect();
                    for x in &picked {
                        m.remove(x);
                    }
                    save(s, k, m, deadline, ttls);
                    Ok(R::Array(picked.into_iter().map(R::Bulk).collect()))
                }
                None => {
                    let x = items.remove(0);
                    m.remove(&x);
                    save(s, k, m, deadline, ttls);
                    Ok(R::Bulk(x))
                }
            }
        }
        "SRANDMEMBER" => random_members(&m, a, t),
        "SMOVE" => {
            let source = &a[0];
            let dest = &a[1];
            let member = &a[2];
            if !exists {
                return Ok(R::Int(0));
            }
            if !m.remove(member) {
                return Ok(R::Int(0));
            }
            if source == dest {
                m.insert(member.clone());
                return Ok(R::Int(1));
            }
            let (mut dm, ddeadline, _, mut dest_ttls) = load(s, dest)?;
            if let Some(d) = ttls.remove(member) {
                dest_ttls.insert(member.clone(), d);
            } else {
                dest_ttls.remove(member);
            }
            dm.insert(member.clone());
            save(s, source, m, deadline, ttls);
            save(s, dest, dm, ddeadline, dest_ttls);
            Ok(R::Int(1))
        }
        _ => Err(R::err(SYNTAX)),
    }
}
fn read(name: &str, a: &Args, s: &(impl Dataset + ?Sized), now: i64) -> Result<R, R> {
    let empty = Set::new();
    let e = s.view(&a[0]);
    let m = match e.map(|e| &e.data) {
        None => &empty,
        Some(Data::Set(m)) => m,
        _ => return Err(R::err(WRONG)),
    };
    let ttls = e.map(Entry::field_ttls).filter(|v| !v.is_empty());
    let alive = |x: &Vec<u8>| ttls.and_then(|d| d.get(x)).is_none_or(|t| *t >= now);
    match name {
        "SCARD" => Ok(R::number(
            m.len() - ttls.map_or(0, |d| d.values().filter(|t| **t < now).count()),
        )),
        "SISMEMBER" => Ok(R::Int((m.contains(&a[1]) && alive(&a[1])) as i64)),
        "SMISMEMBER" => Ok(R::Array(
            a[1..]
                .iter()
                .map(|x| R::Int((m.contains(x) && alive(x)) as i64))
                .collect(),
        )),
        "SMEMBERS" => Ok(R::Set(
            m.iter()
                .filter(|x| alive(x))
                .cloned()
                .map(R::Bulk)
                .collect(),
        )),

        _ => Err(R::err(SYNTAX)),
    }
}
