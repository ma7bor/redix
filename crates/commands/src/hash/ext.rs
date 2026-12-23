use super::*;
use rr_kernel::{Args, Reply as R, integer};

const HFE_EX: u8 = 1 << 0;
const HFE_PX: u8 = 1 << 1;
const HFE_EXAT: u8 = 1 << 2;
const HFE_PXAT: u8 = 1 << 3;
const HFE_PERSIST: u8 = 1 << 4;
const HFE_KEEPTTL: u8 = 1 << 5;
const HFE_FXX: u8 = 1 << 6;
const HFE_FNX: u8 = 1 << 7;
struct SetExArgs {
    flags: u8,
    expire_at: Option<i64>,
    numfields: usize,
    start: usize,
}
fn hash_arity(name: &str) -> R {
    R::Error(format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_ascii_lowercase()
    ))
}
fn parse_setex(name: &str, a: &Args, now: i64) -> Result<SetExArgs, R> {
    let hgetex = name == "HGETEX";
    let minimum = if hgetex { 4 } else { 5 };
    if a.len() < minimum {
        return Err(hash_arity(name));
    }
    let mut flags = 0u8;
    let mut expire_at = None;
    let mut fields: Option<(usize, usize)> = None;
    let step = if hgetex { 1 } else { 2 };
    let mut i = 1;
    while i < a.len() {
        let token = a[i].to_ascii_uppercase();
        match token.as_slice() {
            b"FIELDS" => {
                if fields.is_some() {
                    return Err(R::err("ERR FIELDS keyword specified multiple times"));
                }
                if i + 1 >= a.len() {
                    return Err(hash_arity(name));
                }
                let n = integer(&a[i + 1])
                    .filter(|n| *n > 0 && *n <= i32::MAX as i64)
                    .ok_or_else(|| R::err("ERR invalid number of fields"))?
                    as usize;
                let start = i + 2;
                let required = start.saturating_add(n.saturating_mul(step));
                if required > a.len() {
                    return Err(R::err("ERR wrong number of arguments"));
                }
                fields = Some((n, start));
                i = required;
            }
            b"EX" | b"PX" | b"EXAT" | b"PXAT" => {
                if flags & (HFE_EX | HFE_PX | HFE_EXAT | HFE_PXAT | HFE_PERSIST | HFE_KEEPTTL) != 0
                {
                    return Err(R::Error(if hgetex {
                        "ERR Only one of EX, PX, EXAT, PXAT or PERSIST arguments can be specified"
                            .into()
                    } else {
                        "ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified"
                            .into()
                    }));
                }
                if i + 1 >= a.len() {
                    return Err(R::err("ERR missing expire time"));
                }
                let flag = match token.as_slice() {
                    b"EX" => HFE_EX,
                    b"PX" => HFE_PX,
                    b"EXAT" => HFE_EXAT,
                    _ => HFE_PXAT,
                };
                flags |= flag;
                let seconds = matches!(token.as_slice(), b"EX" | b"EXAT");
                let base = if matches!(token.as_slice(), b"EX" | b"PX") {
                    now
                } else {
                    0
                };
                expire_at = Some(expire_value(name, &a[i + 1], seconds, base, now)?);
                i += 2;
            }
            b"PERSIST" if hgetex => {
                if flags & (HFE_EX | HFE_PX | HFE_EXAT | HFE_PXAT | HFE_PERSIST) != 0 {
                    return Err(R::err(
                        "ERR Only one of EX, PX, EXAT, PXAT or PERSIST arguments can be specified",
                    ));
                }
                flags |= HFE_PERSIST;
                i += 1;
            }
            b"KEEPTTL" if !hgetex => {
                if flags & (HFE_EX | HFE_PX | HFE_EXAT | HFE_PXAT | HFE_KEEPTTL) != 0 {
                    return Err(R::err(
                        "ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified",
                    ));
                }
                flags |= HFE_KEEPTTL;
                i += 1;
            }
            b"FXX" | b"FNX" if !hgetex => {
                if flags & (HFE_FXX | HFE_FNX) != 0 {
                    return Err(R::err(
                        "ERR Only one of FXX or FNX arguments can be specified",
                    ));
                }
                flags |= if token == b"FXX" { HFE_FXX } else { HFE_FNX };
                i += 1;
            }
            _ => {
                return Err(R::Error(format!(
                    "ERR unknown argument: {}",
                    String::from_utf8_lossy(&a[i])
                )));
            }
        }
    }
    let Some((numfields, start)) = fields else {
        return Err(R::err("ERR missing FIELDS argument"));
    };
    Ok(SetExArgs {
        flags,
        expire_at,
        numfields,
        start,
    })
}
pub(super) fn hsetex_command(a: &Args, s: &mut (impl Dataset + ?Sized), now: i64) -> Result<R, R> {
    let spec = parse_setex("HSETEX", a, now)?;
    let (mut entry, exists) = load(s, &a[0])?;
    let mut field_ttls = entry.take_field_ttls();
    let Data::Hash(m) = &mut entry.data else {
        unreachable!()
    };
    let purged = purge_expired(m, &mut field_ttls, now);
    let fields = &a[spec.start..spec.start + spec.numfields * 2];
    if spec.flags & (HFE_FNX | HFE_FXX) != 0 {
        let all_exist = fields.chunks_exact(2).all(|p| m.contains_key(&p[0]));
        let none_exist = fields.chunks_exact(2).all(|p| !m.contains_key(&p[0]));
        let allowed = if spec.flags & HFE_FXX != 0 {
            all_exist
        } else {
            none_exist
        };
        if !allowed || (spec.flags & HFE_FXX != 0 && !exists) {
            if purged {
                save(s, &a[0], entry, field_ttls);
            }
            return Ok(R::Int(0));
        }
    }
    for pair in fields.chunks_exact(2) {
        let field = &pair[0];
        m.insert(field.clone(), pair[1].clone());
        if spec.flags & HFE_KEEPTTL == 0 {
            field_ttls.remove(field);
        }
        if let Some(expire) = spec.expire_at {
            if expire <= now {
                m.remove(field);
                field_ttls.remove(field);
            } else {
                field_ttls.insert(field.clone(), expire);
            }
        }
    }
    save(s, &a[0], entry, field_ttls);
    Ok(R::Int(1))
}
pub(super) fn hgetex_command(a: &Args, s: &mut (impl Dataset + ?Sized), now: i64) -> Result<R, R> {
    if a.len() < 4 {
        return Err(hash_arity("HGETEX"));
    }
    let (mut entry, exists) = load(s, &a[0])?;
    let spec = parse_setex("HGETEX", a, now)?;
    if !exists {
        return Ok(R::Array((0..spec.numfields).map(|_| R::Null).collect()));
    }
    let mut field_ttls = entry.take_field_ttls();
    let Data::Hash(m) = &mut entry.data else {
        unreachable!()
    };
    let mut changed = purge_expired(m, &mut field_ttls, now);
    let mut out = Vec::with_capacity(spec.numfields);
    for field in &a[spec.start..spec.start + spec.numfields] {
        let Some(value) = m.get(field).cloned() else {
            out.push(R::Null);
            continue;
        };
        out.push(R::Bulk(value));
        if spec.flags & HFE_PERSIST != 0 {
            changed |= field_ttls.remove(field).is_some();
        } else if let Some(expire) = spec.expire_at {
            if expire <= now {
                m.remove(field);
                field_ttls.remove(field);
            } else {
                field_ttls.insert(field.clone(), expire);
            }
            changed = true;
        }
    }
    if changed {
        save(s, &a[0], entry, field_ttls);
    }
    Ok(R::Array(out))
}
pub(super) fn hgetdel_command(a: &Args, s: &mut (impl Dataset + ?Sized), now: i64) -> Result<R, R> {
    if a.len() < 4 {
        return Err(hash_arity("HGETDEL"));
    }
    let (mut entry, exists) = load(s, &a[0])?;
    let (numfields, start) = parse_fields(a)?;
    if !exists {
        return Ok(R::Array((0..numfields).map(|_| R::Null).collect()));
    }
    let mut field_ttls = entry.take_field_ttls();
    let Data::Hash(m) = &mut entry.data else {
        unreachable!()
    };
    let mut changed = purge_expired(m, &mut field_ttls, now);
    let mut out = Vec::with_capacity(numfields);
    for field in &a[start..] {
        if let Some(value) = m.remove(field) {
            field_ttls.remove(field);
            out.push(R::Bulk(value));
            changed = true;
        } else {
            out.push(R::Null);
        }
    }
    if changed {
        save(s, &a[0], entry, field_ttls);
    }
    Ok(R::Array(out))
}
