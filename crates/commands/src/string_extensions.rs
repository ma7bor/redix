//! String commands for Redis 8.12, evaluated through the normal effect overlay.
use crate::operation::*;
use rr_kernel::{Args, Reply as R, integer};
use rr_keyspace::{Data, Entry};

fn syntax() -> R {
    R::err(SYNTAX)
}
fn expiry(mode: &[u8], raw: &[u8], latest: i64, cmd: &str) -> Result<i64, R> {
    let invalid = || R::Error(format!("ERR invalid expire time in '{cmd}' command"));
    let scale = if mode[0] == b'P' { 1 } else { 1000 };
    let base = if mode.ends_with(b"AT") { 0 } else { latest };
    let value = num(raw)?;
    if value <= 0 {
        return Err(invalid());
    }
    value
        .checked_mul(scale)
        .and_then(|ms| ms.checked_add(base))
        .ok_or_else(invalid)
}

pub(super) fn msetex(a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    let n = integer(&a[0])
        .filter(|v| (1..=i32::MAX as i64).contains(v))
        .ok_or_else(|| R::err("ERR invalid numkeys value"))? as usize;
    if n > (a.len() - 1) / 2 {
        return Err(R::err("ERR wrong number of key-value pairs"));
    }
    let (pairs, opts) = a[1..].split_at(2 * n);
    let mut args = opts.iter();
    let mut when = None;
    let mut keep = false;
    let mut deadline = None;
    let mut unit = None;
    while let Some(k) = args.next() {
        let mode = k.to_ascii_uppercase();
        match mode.as_slice() {
            b"NX" if when != Some(true) => when = Some(false),
            b"XX" if when != Some(false) => when = Some(true),
            b"KEEPTTL" if deadline.is_none() => keep = true,
            b"EX" | b"PX" | b"EXAT" | b"PXAT"
                if !keep && unit.as_ref().is_none_or(|u| u == &mode) =>
            {
                let latest = s.time_bounds().map_or(t, |v| v.latest_ms);
                deadline = Some(expiry(
                    &mode,
                    args.next().ok_or_else(syntax)?,
                    latest,
                    "msetex",
                )?);
                unit = Some(mode);
            }
            _ => return Err(syntax()),
        }
    }
    if let Some(required) = when
        && pairs
            .chunks_exact(2)
            .any(|pair| s.view(&pair[0]).is_some() != required)
    {
        return Ok(R::Int(0));
    }
    for pair in pairs.chunks_exact(2) {
        let ttl = if keep {
            s.view(&pair[0]).and_then(|v| v.deadline)
        } else {
            deadline
        };
        s.put(
            &pair[0],
            Some(Entry::with_deadline(
                Data::String(pair[1].clone().into()),
                ttl,
            )),
        );
    }
    Ok(R::Int(1))
}

fn bytes<'a>(s: &'a (impl Dataset + ?Sized), k: &[u8]) -> Result<Option<&'a [u8]>, R> {
    match s.view(k).map(|e| &e.data) {
        None => Ok(None),
        Some(Data::String(v)) => Ok(Some(v.as_slice())),
        _ => Err(R::err(WRONG)),
    }
}

pub(super) fn bits(a: &Args, s: &(impl Dataset + ?Sized)) -> Result<R, R> {
    let (start, end) = (num(&a[1])?, num(&a[2])?);
    let mut unit = 8;
    let mut clear = false;
    let mut limit = usize::MAX;
    let mut tail = a[3..].iter().peekable();
    if let Some(mode) = tail.peek() {
        if mode.eq_ignore_ascii_case(b"BIT") {
            unit = 1;
            tail.next();
        } else if mode.eq_ignore_ascii_case(b"BYTE") {
            tail.next();
        }
    }
    while let Some(opt) = tail.next() {
        if opt.eq_ignore_ascii_case(b"ZEROS") {
            clear = true;
        } else if opt.eq_ignore_ascii_case(b"LIMIT") {
            limit = usize::try_from(num(tail.next().ok_or_else(syntax)?)?)
                .map_err(|_| R::err("ERR LIMIT can't be negative"))?;
        } else {
            return Err(syntax());
        }
    }
    let b = bytes(s, &a[0])?.unwrap_or_default();
    let range = span(b.len() * 8 / unit, start, end);
    let mut out = vec![];
    if range.is_empty() || limit == 0 {
        return Ok(R::Array(out));
    }
    let (lo, hi) = (range.start * unit, range.end * unit);
    for (i, &byte) in b.iter().enumerate().take(hi.div_ceil(8)).skip(lo / 8) {
        let mut mask = if clear { !byte } else { byte };
        while mask != 0 {
            let bit = mask.leading_zeros() as usize;
            let index = i * 8 + bit;
            mask &= !(128 >> bit);
            if (lo..hi).contains(&index) {
                out.push(R::number(index));
                if unit == 1 && out.len() >= limit {
                    break;
                }
            }
        }
        if out.len() >= limit {
            break;
        }
    }
    Ok(R::Array(out))
}

pub(super) fn increx(a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    let (mut step, mut low, mut high) = (None, None, None);
    let (mut saturate, mut floats, mut persist, mut enx) = (false, false, false, false);
    let mut expiration = None;
    let mut tail = a[1..].iter().map(Vec::as_slice);
    while let Some(opt) = tail.next() {
        let mode = opt.to_ascii_uppercase();
        match mode.as_slice() {
            b"BYFLOAT" | b"BYINT" if step.is_none() => {
                step = Some(tail.next().ok_or_else(syntax)?);
                floats = mode == b"BYFLOAT";
            }
            b"SATURATE" if !saturate => saturate = true,
            b"LBOUND" if low.is_none() => low = Some(tail.next().ok_or_else(syntax)?),
            b"UBOUND" if high.is_none() => high = Some(tail.next().ok_or_else(syntax)?),
            b"ENX" if !enx && !persist => enx = true,
            b"PERSIST" if !persist && expiration.is_none() && !enx => persist = true,
            b"EX" | b"PX" | b"EXAT" | b"PXAT" if expiration.is_none() && !persist => {
                let latest = s.time_bounds().map_or(t, |v| v.latest_ms);
                expiration = Some(expiry(
                    &mode,
                    tail.next().ok_or_else(syntax)?,
                    latest,
                    "increx",
                )?);
            }
            _ => return Err(syntax()),
        }
    }
    if enx && expiration.is_none() {
        return Err(R::err("ERR ENX flag requires an expiration"));
    }
    let prev = bytes(s, &a[0])?.unwrap_or(b"0");
    let bounds = || R::err("ERR LBOUND can't be greater than UBOUND");
    let (value, reply) = if floats {
        let incr =
            float(step.unwrap()).map_err(|_| R::err("ERR Increment is not a valid float"))?;
        if !incr.is_finite() {
            return Err(R::err("ERR BYFLOAT increment cannot be Infinity"));
        }
        let lo = low.map(float).transpose()?.unwrap_or(f64::MIN);
        let hi = high.map(float).transpose()?.unwrap_or(f64::MAX);
        if lo > hi {
            return Err(bounds());
        }
        let old = float(prev)?;
        if !old.is_finite() {
            return Err(R::err("ERR value cannot be Infinity"));
        }
        let sum = old + incr;
        if !saturate && !(lo..=hi).contains(&sum) {
            return Ok(R::Array(vec![R::Double(old), R::Double(0.)]));
        }
        let result = sum.clamp(lo, hi);
        let delta = result - old;
        if !delta.is_finite() {
            return Err(R::err("ERR applied increment would be Infinity"));
        }
        (
            format_float(result),
            vec![R::Double(result), R::Double(delta)],
        )
    } else {
        let incr = integer(step.unwrap_or(b"1"))
            .ok_or_else(|| R::err("ERR Increment is not an integer"))?;
        let lo = low.map(num).transpose()?.unwrap_or(i64::MIN);
        let hi = high.map(num).transpose()?.unwrap_or(i64::MAX);
        if lo > hi {
            return Err(bounds());
        }
        let old = num(prev)?;
        let sum = i128::from(old) + i128::from(incr);
        if !saturate && !(i128::from(lo)..=i128::from(hi)).contains(&sum) {
            return Ok(R::Array(vec![R::Int(old), R::Int(0)]));
        }
        let result = sum.clamp(i128::from(lo), i128::from(hi)) as i64;
        let delta = result
            .checked_sub(old)
            .ok_or_else(|| R::err("ERR applied increment would overflow"))?;
        (result.to_string(), vec![R::Int(result), R::Int(delta)])
    };
    let ttl = s.view(&a[0]).and_then(|e| e.deadline);
    let ttl = if persist {
        None
    } else if enx {
        ttl.or(expiration)
    } else {
        expiration.or(ttl)
    };
    s.put(
        &a[0],
        Some(Entry::with_deadline(
            Data::String(value.into_bytes().into()),
            ttl,
        )),
    );
    Ok(R::Array(reply))
}
