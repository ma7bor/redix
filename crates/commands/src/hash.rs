use crate::operation::*;
use rr_kernel::{Args, OK, Reply as R, integer};
use rr_keyspace::{Data, Entry};
use std::collections::BTreeMap;
type Hash = BTreeMap<Vec<u8>, Vec<u8>>;
const HFE_MAX_ABS_TIME_MSEC: i64 = 0x0000_3FFF_FFFF_FFFF;
#[derive(Clone, Copy)]
enum ExpireCond {
    None,
    Nx,
    Xx,
    Gt,
    Lt,
}
struct ExpireArgs {
    expire: i64,
    cond: ExpireCond,
    numfields: usize,
    start: usize,
}
fn load(s: &mut (impl Dataset + ?Sized), k: &[u8]) -> Result<(Entry, bool), R> {
    match s.get(k) {
        None => Ok((Entry::new(Data::Hash(Hash::new())), false)),
        Some(
            entry @ Entry {
                data: Data::Hash(_),
                ..
            },
        ) => Ok((entry, true)),
        _ => Err(R::err(WRONG)),
    }
}
fn save(
    s: &mut (impl Dataset + ?Sized),
    k: &[u8],
    mut entry: Entry,
    field_ttls: BTreeMap<Vec<u8>, i64>,
) {
    let empty = matches!(&entry.data, Data::Hash(m) if m.is_empty());
    if empty {
        s.put(k, None)
    } else {
        entry.set_field_ttls(field_ttls);
        s.put(k, Some(entry))
    }
}
fn purge_expired(m: &mut Hash, field_ttls: &mut BTreeMap<Vec<u8>, i64>, now: i64) -> bool {
    let before = field_ttls.len();
    field_ttls.retain(|field, ttl| {
        if *ttl < now {
            m.remove(field);
            false
        } else {
            true
        }
    });
    field_ttls.len() != before
}
fn parse_fields(a: &Args) -> Result<(usize, usize), R> {
    if !a.get(1).is_some_and(|x| x.eq_ignore_ascii_case(b"FIELDS")) {
        return Err(R::err(
            "ERR Mandatory argument FIELDS is missing or not at the right position",
        ));
    }
    let numfields = match a.get(2).and_then(|x| integer(x)) {
        Some(n) if n > 0 => n as usize,
        _ => return Err(R::err("ERR Number of fields must be a positive integer")),
    };
    if numfields != a.len().saturating_sub(3) {
        return Err(R::err(
            "ERR The `numfields` parameter must match the number of arguments",
        ));
    }
    Ok((numfields, 3))
}
fn expire_value(name: &str, raw: &[u8], seconds: bool, base: i64, _now: i64) -> Result<i64, R> {
    let raw = integer(raw).ok_or_else(|| R::err("ERR value is not an integer or out of range"))?;
    if raw < 0 {
        return Err(R::err("ERR invalid expire time, must be >= 0"));
    }
    let seconds_value = if seconds {
        if raw > HFE_MAX_ABS_TIME_MSEC / 1000 {
            return Err(R::Error(format!(
                "ERR invalid expire time in '{}' command",
                name.to_ascii_lowercase()
            )));
        }
        raw.checked_mul(1000)
            .ok_or_else(|| R::err("ERR invalid expire time"))?
    } else {
        raw
    };
    let limit = HFE_MAX_ABS_TIME_MSEC.checked_sub(base).unwrap_or(-1);
    if seconds_value > limit {
        return Err(R::Error(format!(
            "ERR invalid expire time in '{}' command",
            name.to_ascii_lowercase()
        )));
    }
    seconds_value
        .checked_add(base)
        .ok_or_else(|| R::err("ERR invalid expire time"))
}
fn parse_expire(name: &str, a: &Args, now: i64) -> Result<ExpireArgs, R> {
    let seconds = matches!(name, "HEXPIRE" | "HEXPIREAT");
    let base = match name {
        "HEXPIRE" | "HPEXPIRE" => now,
        _ => 0,
    };
    let expire = expire_value(name, &a[1], seconds, base, now)?;
    let mut idx = 2;
    let cond = match a.get(idx).map(|x| x.to_ascii_uppercase()).as_deref() {
        Some(b"NX") => {
            idx += 1;
            ExpireCond::Nx
        }
        Some(b"XX") => {
            idx += 1;
            ExpireCond::Xx
        }
        Some(b"GT") => {
            idx += 1;
            ExpireCond::Gt
        }
        Some(b"LT") => {
            idx += 1;
            ExpireCond::Lt
        }
        _ => ExpireCond::None,
    };
    if !a
        .get(idx)
        .is_some_and(|x| x.eq_ignore_ascii_case(b"FIELDS"))
    {
        return Err(R::err(
            "ERR Mandatory argument FIELDS is missing or not at the right position",
        ));
    }
    idx += 1;
    let numfields = match a.get(idx).and_then(|x| integer(x)) {
        Some(n) if n > 0 => n as usize,
        _ => {
            return Err(R::err("ERR Parameter `numFields` should be greater than 0"));
        }
    };
    let start = idx + 1;
    if numfields != a.len().saturating_sub(start) {
        return Err(R::err(
            "ERR The `numfields` parameter must match the number of arguments",
        ));
    }
    Ok(ExpireArgs {
        expire,
        cond,
        numfields,
        start,
    })
}
fn field_missing_array(n: usize) -> R {
    R::Array((0..n).map(|_| R::Int(-2)).collect())
}
fn expire_command(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized), now: i64) -> Result<R, R> {
    let (mut entry, exists) = load(s, &a[0])?;
    let spec = parse_expire(name, a, now)?;
    if !exists {
        return Ok(field_missing_array(spec.numfields));
    }
    let mut field_ttls = entry.take_field_ttls();
    let Data::Hash(m) = &mut entry.data else {
        unreachable!()
    };
    let mut changed = purge_expired(m, &mut field_ttls, now);
    let mut out = Vec::with_capacity(spec.numfields);
    for field in &a[spec.start..] {
        if !m.contains_key(field) {
            out.push(R::Int(-2));
            continue;
        }
        let old = field_ttls.get(field).copied();
        let cond_ok = match spec.cond {
            ExpireCond::None => true,
            ExpireCond::Nx => old.is_none(),
            ExpireCond::Xx => old.is_some(),
            ExpireCond::Gt => old.is_some_and(|ttl| spec.expire > ttl),
            ExpireCond::Lt => old.is_none_or(|ttl| spec.expire < ttl),
        };
        if !cond_ok {
            out.push(R::Int(0));
            continue;
        }
        if spec.expire <= now {
            m.remove(field);
            field_ttls.remove(field);
            out.push(R::Int(2));
        } else {
            field_ttls.insert(field.clone(), spec.expire);
            out.push(R::Int(1));
        }
        changed = true;
    }
    if changed {
        save(s, &a[0], entry, field_ttls);
    }
    Ok(R::Array(out))
}
fn persist_command(a: &Args, s: &mut (impl Dataset + ?Sized), now: i64) -> Result<R, R> {
    let (mut entry, exists) = load(s, &a[0])?;
    let (numfields, start) = parse_fields(a)?;
    if !exists {
        return Ok(field_missing_array(numfields));
    }
    let mut field_ttls = entry.take_field_ttls();
    let Data::Hash(m) = &mut entry.data else {
        unreachable!()
    };
    let mut changed = purge_expired(m, &mut field_ttls, now);
    let mut out = Vec::with_capacity(numfields);
    for field in &a[start..] {
        if !m.contains_key(field) {
            out.push(R::Int(-2));
        } else if field_ttls.remove(field).is_some() {
            out.push(R::Int(1));
            changed = true;
        } else {
            out.push(R::Int(-1));
        }
    }
    if changed {
        save(s, &a[0], entry, field_ttls);
    }
    Ok(R::Array(out))
}
/// Hash writes that can change the stored value directly. `None` leaves the
/// command to the copying path. Hashes with field deadlines always take it.
fn in_place(
    name: &str,
    k: &[u8],
    a: &Args,
    s: &mut (impl Dataset + ?Sized),
) -> Result<Option<R>, R> {
    let Some(Entry {
        data: Data::Hash(old),
        ..
    }) = s.view(k).filter(|e| !e.has_extras())
    else {
        return Ok(None);
    };
    let (updates, reply) = match name {
        "HDEL" => {
            let fields = &a[1..];
            if !fields.iter().any(|f| old.contains_key(f)) {
                return Ok(Some(R::Int(0)));
            }
            if old.len() <= fields.len() {
                return Ok(None);
            }
            let Some(Data::Hash(m)) = s.edit(k) else {
                return Ok(None);
            };
            let count = fields.iter().filter(|f| m.remove(*f).is_some()).count();
            return Ok(Some(R::number(count)));
        }
        "HINCRBY" | "HINCRBYFLOAT" => {
            let (value, reply) = increment(name, old, a)?;
            (vec![(a[1].clone(), value)], Some(reply))
        }
        "HSETNX" if old.contains_key(&a[1]) => return Ok(Some(R::Int(0))),
        "HSET" | "HMSET" | "HSETNX" => (
            a[1..]
                .chunks_exact(2)
                .map(|p| (p[0].clone(), p[1].clone()))
                .collect(),
            (name == "HMSET").then_some(OK),
        ),
        _ => return Ok(None),
    };
    let Some(Data::Hash(m)) = s.edit(k) else {
        return Ok(None);
    };
    let before = m.len();
    m.extend(updates);
    Ok(Some(reply.unwrap_or_else(|| R::number(m.len() - before))))
}
/// The stored form and the reply for `HINCRBY` and `HINCRBYFLOAT`.
fn increment(name: &str, m: &Hash, a: &Args) -> Result<(Vec<u8>, R), R> {
    if name == "HINCRBY" {
        let x = m.get(&a[1]).map_or(Ok(0), |b| {
            num(b).map_err(|_| R::err("ERR hash value is not an integer"))
        })?;
        let y = x
            .checked_add(num(&a[2])?)
            .ok_or_else(|| R::err("ERR increment or decrement would overflow"))?;
        return Ok((y.to_string().into_bytes(), R::Int(y)));
    }
    let x = m.get(&a[1]).map_or(Ok(0.0), |b| {
        float(b).map_err(|_| R::err("ERR hash value is not a float"))
    })?;
    if !x.is_finite() {
        return Err(R::err("ERR hash value is not a float"));
    }
    let delta = float(&a[2])?;
    if !delta.is_finite() {
        return Err(R::err("ERR value is not a finite float"));
    }
    let y = x + delta;
    if !y.is_finite() {
        return Err(R::err("ERR increment would produce NaN or Infinity"));
    }
    let out = format_float(y).into_bytes();
    Ok((out.clone(), R::Bulk(out)))
}
mod ext;

pub fn run(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    if name == "HSETEX" {
        return ext::hsetex_command(a, s, t);
    }
    if name == "HGETEX" {
        return ext::hgetex_command(a, s, t);
    }
    if name == "HGETDEL" {
        return ext::hgetdel_command(a, s, t);
    }
    if matches!(
        name,
        "HLEN"
            | "HGET"
            | "HSTRLEN"
            | "HEXISTS"
            | "HKEYS"
            | "HVALS"
            | "HGETALL"
            | "HMGET"
            | "HRANDFIELD"
            | "HSCAN"
            | "HTTL"
            | "HPTTL"
            | "HEXPIRETIME"
            | "HPEXPIRETIME"
    ) {
        return read(name, a, s, t);
    }
    let k = &a[0];
    if matches!(name, "HEXPIRE" | "HPEXPIRE" | "HEXPIREAT" | "HPEXPIREAT") {
        return expire_command(name, a, s, t);
    }
    if name == "HPERSIST" {
        return persist_command(a, s, t);
    }
    if let Some(reply) = in_place(name, k, a, s)? {
        return Ok(reply);
    }
    let (mut entry, _) = load(s, k)?;
    let mut field_ttls = entry.take_field_ttls();
    let Data::Hash(m) = &mut entry.data else {
        unreachable!()
    };
    let purged = purge_expired(m, &mut field_ttls, t);
    let reply = match name {
        "HDEL" => {
            let mut count = 0;
            for f in &a[1..] {
                if m.remove(f).is_some() {
                    field_ttls.remove(f);
                    count += 1;
                }
            }
            if count == 0 {
                if purged {
                    save(s, k, entry, field_ttls);
                }
                return Ok(R::Int(0));
            }
            R::number(count)
        }
        "HINCRBY" | "HINCRBYFLOAT" => {
            let (value, reply) = increment(name, m, a)?;
            m.insert(a[1].clone(), value);
            reply
        }
        "HSET" | "HMSET" | "HSETNX" => {
            if name == "HSETNX" && m.contains_key(&a[1]) {
                return Ok(R::Int(0));
            }
            let old = m.len();
            for p in a[1..].chunks_exact(2) {
                m.insert(p[0].clone(), p[1].clone());
                field_ttls.remove(&p[0]);
            }
            let added = m.len() - old;
            if name == "HMSET" {
                OK
            } else {
                R::number(added)
            }
        }
        _ => return Err(R::err(SYNTAX)),
    };
    save(s, k, entry, field_ttls);
    Ok(reply)
}
fn read_field_ttl(name: &str, a: &Args, s: &(impl Dataset + ?Sized), now: i64) -> Result<R, R> {
    let entry = s.view(&a[0]);
    if let Some(entry) = entry
        && !matches!(entry.data, Data::Hash(_))
    {
        return Err(R::err(WRONG));
    }
    let (numfields, start) = parse_fields(a)?;
    let Some(entry) = entry else {
        return Ok(field_missing_array(numfields));
    };
    let field_ttls = entry.field_ttls();
    let Data::Hash(m) = &entry.data else {
        unreachable!()
    };
    let seconds = matches!(name, "HTTL" | "HEXPIRETIME");
    let relative = matches!(name, "HTTL" | "HPTTL");
    let mut out = Vec::with_capacity(numfields);
    for field in &a[start..] {
        let value = if !m.contains_key(field) {
            -2
        } else {
            match field_ttls.get(field) {
                None => -1,
                Some(&ttl) if ttl < now => -2,
                Some(&ttl) if !relative && seconds => (ttl + 999) / 1000,
                Some(&ttl) if !relative => ttl,
                Some(&ttl) if seconds => (ttl - now + 999) / 1000,
                Some(&ttl) => ttl - now,
            }
        };
        out.push(R::Int(value));
    }
    Ok(R::Array(out))
}
fn read(name: &str, a: &Args, s: &(impl Dataset + ?Sized), now: i64) -> Result<R, R> {
    if matches!(name, "HTTL" | "HPTTL" | "HEXPIRETIME" | "HPEXPIRETIME") {
        return read_field_ttl(name, a, s, now);
    }
    let empty = Hash::new();
    let (m, field_ttls) = match s.view(&a[0]) {
        None => (&empty, None),
        Some(
            e @ Entry {
                data: Data::Hash(m),
                ..
            },
        ) => (m, Some(e.field_ttls())),
        _ => return Err(R::err(WRONG)),
    };
    let alive =
        |field: &[u8]| field_ttls.is_none_or(|ttls| ttls.get(field).is_none_or(|ttl| *ttl >= now));
    match name {
        "HLEN" => Ok(R::number(m.keys().filter(|f| alive(f)).count())),
        "HGET" => Ok(m
            .get(&a[1])
            .filter(|_| alive(&a[1]))
            .cloned()
            .map_or(R::Null, R::Bulk)),
        "HSTRLEN" => Ok(R::number(
            m.get(&a[1]).filter(|_| alive(&a[1])).map_or(0, Vec::len),
        )),
        "HEXISTS" => Ok(R::Int((m.contains_key(&a[1]) && alive(&a[1])) as i64)),
        "HKEYS" => Ok(R::Array(
            m.keys()
                .filter(|f| alive(f))
                .cloned()
                .map(R::Bulk)
                .collect(),
        )),
        "HVALS" => Ok(R::Array(
            m.iter()
                .filter(|(f, _)| alive(f))
                .map(|(_, v)| R::Bulk(v.clone()))
                .collect(),
        )),
        "HGETALL" => Ok(R::Map(
            m.iter()
                .filter(|(f, _)| alive(f))
                .flat_map(|(k, b)| [R::Bulk(k.clone()), R::Bulk(b.clone())])
                .collect(),
        )),
        "HMGET" => Ok(R::Array(
            a[1..]
                .iter()
                .map(|k| {
                    m.get(k)
                        .filter(|_| alive(k))
                        .cloned()
                        .map_or(R::Null, R::Bulk)
                })
                .collect(),
        )),
        "HRANDFIELD" => hrandfield(a, m, field_ttls, now),
        "HSCAN" => hscan(a, m, field_ttls, now),
        _ => Err(R::err(SYNTAX)),
    }
}
fn hrandfield(
    a: &Args,
    m: &Hash,
    field_ttls: Option<&BTreeMap<Vec<u8>, i64>>,
    now: i64,
) -> Result<R, R> {
    let fields: Vec<_> = m
        .iter()
        .filter(|(f, _)| field_ttls.is_none_or(|ttls| ttls.get(*f).is_none_or(|ttl| *ttl >= now)))
        .collect();
    if a.len() >= 2 {
        let count = num(&a[1])?;
        let withvalues = if a.len() == 3 {
            if !a[2].eq_ignore_ascii_case(b"WITHVALUES") {
                return Err(R::err(SYNTAX));
            }
            true
        } else {
            false
        };
        if count == 0 || fields.is_empty() {
            return Ok(R::Array(vec![]));
        }
        let len = fields.len();
        let mut out = vec![];
        if count > 0 {
            let take = (count as usize).min(len);
            let start = (now.unsigned_abs() as usize) % len;
            for i in 0..take {
                let (f, v) = fields[(start + i) % len];
                out.push(R::Bulk(f.to_vec()));
                if withvalues {
                    out.push(R::Bulk(v.to_vec()));
                }
            }
        } else {
            let total = usize::try_from(count.unsigned_abs()).map_err(|_| R::err(INT))?;
            if total > 16 << 20 {
                return Err(R::err("ERR count is out of range"));
            }
            let start = (now.unsigned_abs() as usize) % len;
            for i in 0..total {
                let (f, v) = fields[(start + i) % len];
                out.push(R::Bulk(f.to_vec()));
                if withvalues {
                    out.push(R::Bulk(v.to_vec()));
                }
            }
        }
        return Ok(R::Pairs(out));
    }
    Ok(match fields.first() {
        Some((f, v)) => {
            if now.unsigned_abs().is_multiple_of(2) {
                R::Bulk(f.to_vec())
            } else {
                R::Bulk(v.to_vec())
            }
        }
        None => R::Null,
    })
}
fn hscan(
    a: &Args,
    m: &Hash,
    field_ttls: Option<&BTreeMap<Vec<u8>, i64>>,
    now: i64,
) -> Result<R, R> {
    let cursor = parse_cursor(&a[1])?;
    let refs: Vec<&[u8]> = a.iter().map(Vec::as_slice).collect();
    let opts = scan_options(&refs, 2, false, true)?;
    let (pattern, count, novalues) = (opts.pattern, opts.count, opts.novalues);
    let mut items: Vec<(Vec<u8>, Vec<u8>)> = m
        .iter()
        .filter(|(f, _)| {
            field_ttls.is_none_or(|ttls| ttls.get(*f).is_none_or(|ttl| *ttl >= now))
                && pattern.as_ref().is_none_or(|p| glob(p, f))
        })
        .map(|(f, v)| (f.clone(), v.clone()))
        .collect();
    items.sort();
    let (next, page) = scan_page(items, cursor, count);
    let mut out = vec![];
    for (f, v) in page {
        out.push(R::Bulk(f));
        if !novalues {
            out.push(R::Bulk(v));
        }
    }
    Ok(R::Array(vec![R::Bulk(next), R::Array(out)]))
}
