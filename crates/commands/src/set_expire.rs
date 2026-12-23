//! Per-member deadlines. Relative writes use the latest bound, reads and
//! removals use the earliest bound.
use crate::operation::*;
use rr_kernel::{Args, Reply as R, integer};
use rr_keyspace::{Data, Entry};
use std::collections::BTreeSet;

fn deadline(name: &str, mode: &[u8], value: &[u8], latest: i64) -> Result<i64, R> {
    let n = num(value)?;
    if n < 0 {
        return Err(R::err("ERR invalid expire time, must be >= 0"));
    }
    let base = if mode.ends_with(b"AT") { 0 } else { latest };
    n.checked_mul(if mode.starts_with(b"P") { 1 } else { 1000 })
        .and_then(|x| x.checked_add(base))
        .filter(|ms| *ms < 1 << 48)
        .ok_or_else(|| {
            R::Error(format!(
                "ERR invalid expire time in '{}' command",
                name.to_ascii_lowercase()
            ))
        })
}

fn members(a: &Args) -> Result<&[Vec<u8>], R> {
    if !a[1].eq_ignore_ascii_case(b"MEMBERS") {
        return Err(R::err(
            "ERR Mandatory argument MEMBERS is missing or not at the right position",
        ));
    }
    let Some(n) = integer(&a[2]).filter(|n| *n > 0) else {
        return Err(R::err("ERR Number of members must be a positive integer"));
    };
    if n as usize != a.len() - 3 {
        return Err(R::err(
            "ERR The `nummembers` parameter must match the number of arguments",
        ));
    }
    Ok(&a[3..])
}

pub(super) fn read(name: &str, a: &Args, s: &(impl Dataset + ?Sized), now: i64) -> Result<R, R> {
    let keys = members(a)?;
    let Some(entry) = s.view(&a[0]) else {
        return Ok(R::Array(vec![R::Int(-2); keys.len()]));
    };
    let Data::Set(set) = &entry.data else {
        return Err(R::err(WRONG));
    };
    let base = if name.ends_with("TTL") { now } else { 0 };
    let seconds = matches!(name, "STTL" | "SEXPIRETIME");
    Ok(R::Array(
        keys.iter()
            .map(|m| {
                if !set.contains(m) {
                    return R::Int(-2);
                }
                match entry.field_ttls().get(m) {
                    None => R::Int(-1),
                    Some(t) if *t < now => R::Int(-2),
                    Some(t) if seconds => R::Int((*t - base + 999) / 1000),
                    Some(t) => R::Int(*t - base),
                }
            })
            .collect(),
    ))
}

#[derive(Default)]
struct Options<'a> {
    members: &'a [Vec<u8>],
    when: Option<Vec<u8>>,
    expires: Option<i64>,
    keep: bool,
}
fn options<'a>(name: &str, a: &'a Args, latest: i64) -> Result<Options<'a>, R> {
    let add = name == "SADDEX";
    let mut opt = Options::default();
    if name == "SPERSIST" {
        opt.members = members(a)?;
        return Ok(opt);
    }
    let mut i = 1;
    if !add {
        opt.expires = Some(deadline(name, &name.as_bytes()[1..], &a[1], latest)?);
        i += 1;
    }
    while i < a.len() {
        let arg = &a[i];
        let mode = arg.to_ascii_uppercase();
        i += 1;
        match mode.as_slice() {
            b"MEMBERS" => {
                if !opt.members.is_empty() {
                    return Err(R::err("ERR MEMBERS keyword specified multiple times"));
                }
                let Some(n) = a.get(i).and_then(|b| integer(b)).filter(|n| *n > 0) else {
                    return Err(R::err(if add {
                        "ERR invalid number of members"
                    } else {
                        "ERR Parameter `numMembers` should be greater than 0"
                    }));
                };
                i += 1;
                opt.members = a
                    .get(i..i + n as usize)
                    .ok_or_else(|| R::err("ERR wrong number of arguments"))?;
                i += n as usize;
            }
            b"MXX" | b"MNX" if add => {
                if opt.when.is_some() {
                    return Err(R::err(
                        "ERR Only one of MXX or MNX arguments can be specified",
                    ));
                }
                opt.when = Some(mode);
            }
            b"EX" | b"PX" | b"EXAT" | b"PXAT" | b"KEEPTTL" if add => {
                if opt.keep || opt.expires.is_some() {
                    return Err(R::err(
                        "ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified",
                    ));
                }
                if mode == b"KEEPTTL" {
                    opt.keep = true;
                } else {
                    let raw = a.get(i).ok_or_else(|| R::err("ERR missing expire time"))?;
                    i += 1;
                    opt.expires = Some(deadline(name, &mode, raw, latest)?);
                }
            }
            b"NX" | b"XX" | b"LT" | b"GT" if !add => {
                if let Some(old) = &opt.when
                    && *old != mode
                {
                    return Err(R::err("ERR Multiple condition flags specified"));
                }
                opt.when = Some(mode);
            }
            _ => {
                return Err(R::Error(format!(
                    "ERR unknown argument: {}",
                    String::from_utf8_lossy(arg).replace(['\r', '\n'], " ")
                )));
            }
        }
    }
    if opt.members.is_empty() {
        return Err(R::err("ERR missing MEMBERS argument"));
    }
    Ok(opt)
}

pub(super) fn update(
    name: &str,
    a: &Args,
    s: &mut (impl Dataset + ?Sized),
    t: i64,
) -> Result<R, R> {
    let (now, latest) = s
        .time_bounds()
        .map_or((t, t), |b| (b.earliest_ms, b.latest_ms));
    let opt = options(name, a, latest)?;
    let mut entry = s
        .get(&a[0])
        .unwrap_or_else(|| Entry::new(Data::Set(BTreeSet::new())));
    let mut ttls = entry.take_field_ttls();
    let Data::Set(set) = &mut entry.data else {
        return Err(R::err(WRONG));
    };
    let mut changed = false;
    let reply = if name == "SADDEX" {
        if let Some(mode) = opt.when
            && opt
                .members
                .iter()
                .any(|m| set.contains(m) != (mode == b"MXX"))
        {
            return Ok(R::Int(0));
        }
        for m in opt.members {
            if opt.expires.is_some_and(|x| x < now) {
                changed |= set.remove(m);
                ttls.remove(m);
            } else {
                changed |= set.insert(m.clone());
                if let Some(exp) = opt.expires {
                    changed |= ttls.insert(m.clone(), exp) != Some(exp);
                } else if !opt.keep {
                    changed |= ttls.remove(m).is_some();
                }
            }
        }
        R::Int(i64::from(changed))
    } else {
        let mut out = Vec::with_capacity(opt.members.len());
        for m in opt.members {
            let old = ttls.get(m).copied();
            let code = if !set.contains(m) {
                -2
            } else if let Some(exp) = opt.expires {
                let allowed = match opt.when.as_deref() {
                    Some(b"NX") => old.is_none(),
                    Some(b"XX") => old.is_some(),
                    Some(b"GT") => old.is_some_and(|t| exp > t),
                    Some(b"LT") => old.is_none_or(|t| exp < t),
                    _ => true,
                };
                if !allowed {
                    0
                } else if exp < now {
                    set.remove(m);
                    ttls.remove(m);
                    2
                } else {
                    ttls.insert(m.clone(), exp);
                    1
                }
            } else if ttls.remove(m).is_some() {
                1
            } else {
                -1
            };
            changed |= code > 0;
            out.push(R::Int(code));
        }
        R::Array(out)
    };
    if changed {
        let keep = !set.is_empty();
        entry.set_field_ttls(ttls);
        s.put(&a[0], keep.then_some(entry));
    }
    Ok(reply)
}
