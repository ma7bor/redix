//! Redis 8.12 stream acknowledgement, deletion, NACK and configuration commands.
use super::*;
use rr_kernel::integer;

#[derive(Clone, Copy)]
enum Strategy {
    KeepRef,
    DelRef,
    Acked,
}
struct AckDelArgs {
    strategy: Strategy,
    numids: usize,
    start: usize,
}
fn parse_ackdel_args(a: &Args, start_pos: usize) -> Result<AckDelArgs, R> {
    let mut strategy = None;
    let mut numids = None;
    let mut start = 0usize;
    let mut j = start_pos;
    while j < a.len() {
        let token = a[j].to_ascii_uppercase();
        match token.as_slice() {
            b"KEEPREF" if strategy.is_none() => {
                strategy = Some(Strategy::KeepRef);
                j += 1;
            }
            b"DELREF" if strategy.is_none() => {
                strategy = Some(Strategy::DelRef);
                j += 1;
            }
            b"ACKED" if strategy.is_none() => {
                strategy = Some(Strategy::Acked);
                j += 1;
            }
            b"IDS" if j + 1 < a.len() => {
                let n = integer(&a[j + 1])
                    .filter(|n| *n > 0)
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| R::err("ERR Number of IDs must be a positive integer"))?;
                if n > a.len() - j - 2 {
                    return Err(R::err(
                        "ERR The `numids` parameter must match the number of arguments",
                    ));
                }
                numids = Some(n);
                start = j + 2;
                j = start + n;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    let Some(numids) = numids else {
        return Err(R::err("ERR IDS option is required"));
    };
    Ok(AckDelArgs {
        strategy: strategy.unwrap_or(Strategy::KeepRef),
        numids,
        start,
    })
}
fn delete_entry(st: &mut StreamData, id: StreamId) -> bool {
    if st.entries.remove(&id).is_some() {
        if id > st.max_deleted_id {
            st.max_deleted_id = id;
        }
        true
    } else {
        false
    }
}
fn entry_is_referenced(st: &StreamData, id: StreamId) -> bool {
    if st.groups.is_empty() {
        return false;
    }
    let min_last = st
        .groups
        .values()
        .map(|g| g.last_id)
        .min()
        .unwrap_or_default();
    min_last < id || st.groups.values().any(|g| g.pending.contains_key(&id))
}
pub(super) fn xackdel(a: &Args, s: &mut (impl Dataset + ?Sized), _t: i64) -> Result<R, R> {
    if a.len() < 5 {
        return Err(R::err(
            "ERR wrong number of arguments for 'xackdel' command",
        ));
    }
    let (mut st, deadline, exists) = load(s, &a[0])?;
    let args = parse_ackdel_args(a, 2)?;
    if !exists || !st.groups.contains_key(&a[1]) {
        return Ok(R::Array((0..args.numids).map(|_| R::Int(-1)).collect()));
    }
    let mut ids = Vec::with_capacity(args.numids);
    for raw in &a[args.start..args.start + args.numids] {
        ids.push(parse_strict_id(raw, 0)?);
    }
    let group_name = a[1].clone();
    let mut out = Vec::with_capacity(args.numids);
    let mut removed = false;
    for id in ids {
        if !st
            .groups
            .get(&group_name)
            .is_some_and(|g| g.pending.contains_key(&id))
        {
            out.push(R::Int(-1));
            continue;
        }
        st.groups.get_mut(&group_name).unwrap().pending.remove(&id);
        removed = true;
        let res = match args.strategy {
            Strategy::KeepRef => {
                delete_entry(&mut st, id);
                1
            }
            Strategy::Acked => {
                if entry_is_referenced(&st, id) {
                    2
                } else {
                    delete_entry(&mut st, id);
                    1
                }
            }
            Strategy::DelRef => {
                for g in st.groups.values_mut() {
                    g.pending.remove(&id);
                }
                delete_entry(&mut st, id);
                1
            }
        };
        out.push(R::Int(res));
    }
    if removed {
        save(s, &a[0], st, deadline);
    }
    Ok(R::Array(out))
}
pub(super) fn xdelex(a: &Args, s: &mut (impl Dataset + ?Sized), _t: i64) -> Result<R, R> {
    if a.len() < 4 {
        return Err(R::err("ERR wrong number of arguments for 'xdelex' command"));
    }
    let (mut st, deadline, exists) = load(s, &a[0])?;
    let args = parse_ackdel_args(a, 1)?;
    if !exists {
        return Ok(R::Array((0..args.numids).map(|_| R::Int(-1)).collect()));
    }
    let mut ids = Vec::with_capacity(args.numids);
    for raw in &a[args.start..args.start + args.numids] {
        ids.push(parse_strict_id(raw, 0)?);
    }
    let mut out = Vec::with_capacity(args.numids);
    let mut modified = false;
    for id in ids {
        let res = match args.strategy {
            Strategy::KeepRef => {
                if delete_entry(&mut st, id) {
                    modified = true;
                    1
                } else {
                    -1
                }
            }
            Strategy::Acked => {
                if entry_is_referenced(&st, id) {
                    2
                } else if delete_entry(&mut st, id) {
                    modified = true;
                    1
                } else {
                    -1
                }
            }
            Strategy::DelRef => {
                let mut cleaned = false;
                for g in st.groups.values_mut() {
                    if g.pending.remove(&id).is_some() {
                        cleaned = true;
                    }
                }
                let deleted = delete_entry(&mut st, id);
                if cleaned || deleted {
                    modified = true;
                }
                if deleted { 1 } else { -1 }
            }
        };
        out.push(R::Int(res));
    }
    if modified {
        save(s, &a[0], st, deadline);
    }
    Ok(R::Array(out))
}
pub(super) fn xnack(a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    if a.len() < 6 {
        return Err(R::err("ERR wrong number of arguments for 'xnack' command"));
    }
    let (mut st, deadline, exists) = load(s, &a[0])?;
    if !exists || !st.groups.contains_key(&a[1]) {
        return Err(R::Error(format!(
            "NOGROUP No such key '{}' or consumer group '{}'",
            String::from_utf8_lossy(&a[0]),
            String::from_utf8_lossy(&a[1])
        )));
    }
    let mode = match a[2].to_ascii_uppercase().as_slice() {
        b"SILENT" => 0,
        b"FAIL" => 1,
        b"FATAL" => 2,
        _ => return Err(R::err("ERR mode must be SILENT, FAIL, or FATAL")),
    };
    let mut numids = None;
    let mut start = 0usize;
    let mut force = false;
    let mut retry: Option<u64> = None;
    let mut i = 3;
    while i < a.len() {
        let token = a[i].to_ascii_uppercase();
        match token.as_slice() {
            b"IDS" if i + 1 < a.len() => {
                let n = integer(&a[i + 1])
                    .filter(|n| *n > 0 && *n <= i32::MAX as i64)
                    .map(|n| n as usize)
                    .ok_or_else(|| R::err("ERR numids must be a positive integer"))?;
                if n > a.len() - i - 2 {
                    return Err(R::err("ERR number of IDs doesn't match numids"));
                }
                numids = Some(n);
                start = i + 2;
                i = start + n;
            }
            b"FORCE" => {
                force = true;
                i += 1;
            }
            b"RETRYCOUNT" if i + 1 < a.len() => {
                let r = integer(&a[i + 1]).ok_or_else(|| R::err(INT))?;
                if r < 0 {
                    return Err(R::err("ERR Invalid RETRYCOUNT value, must be >= 0"));
                }
                retry = Some(r as u64);
                i += 2;
            }
            _ => {
                return Err(R::Error(format!(
                    "ERR Unrecognized XNACK option '{}'",
                    String::from_utf8_lossy(&a[i])
                )));
            }
        }
    }
    let Some(numids) = numids else {
        return Err(R::err("ERR syntax error, expected IDS keyword"));
    };
    let mut ids = Vec::with_capacity(numids);
    for raw in &a[start..start + numids] {
        ids.push(parse_strict_id(raw, 0)?);
    }
    let consumer_clear = |base: u64| -> u64 {
        if let Some(r) = retry {
            r
        } else {
            match mode {
                0 => base.saturating_sub(1),
                1 => base,
                _ => i64::MAX as u64,
            }
        }
    };
    let StreamData {
        entries, groups, ..
    } = &mut st;
    let g = groups.get_mut(&a[1]).unwrap();
    let mut nacked = 0i64;
    for id in ids {
        if let Some(p) = g.pending.get_mut(&id) {
            p.delivery_count = consumer_clear(p.delivery_count);
            p.consumer.clear();
            nacked += 1;
        } else if force && entries.contains_key(&id) {
            g.pending.insert(
                id,
                Pending {
                    consumer: Vec::new(),
                    delivery_time: t,
                    delivery_count: consumer_clear(0),
                },
            );
            nacked += 1;
        }
    }
    if nacked > 0 {
        save(s, &a[0], st, deadline);
    }
    Ok(R::Int(nacked))
}
pub(super) fn xcfgset(a: &Args, s: &mut (impl Dataset + ?Sized), _t: i64) -> Result<R, R> {
    let (mut st, deadline, exists) = load(s, &a[0])?;
    if !exists {
        return Err(R::err("ERR no such key"));
    }
    let mut duration: Option<u64> = None;
    let mut maxsize: Option<u64> = None;
    let mut i = 1;
    while i < a.len() {
        let token = a[i].to_ascii_uppercase();
        match token.as_slice() {
            b"IDMP-DURATION" if i + 1 < a.len() => {
                if duration.is_some() {
                    return Err(R::err("ERR IDMP-DURATION specified multiple times"));
                }
                let value = num(&a[i + 1])?;
                if !(1..=86400).contains(&value) {
                    return Err(R::err(
                        "ERR IDMP-DURATION must be between 1 and 86400 seconds",
                    ));
                }
                duration = Some(value as u64);
                i += 2;
            }
            b"IDMP-MAXSIZE" if i + 1 < a.len() => {
                if maxsize.is_some() {
                    return Err(R::err("ERR IDMP-MAXSIZE specified multiple times"));
                }
                let value = num(&a[i + 1])?;
                if !(1..=10000).contains(&value) {
                    return Err(R::err(
                        "ERR IDMP-MAXSIZE must be between 1 and 10000 entries",
                    ));
                }
                maxsize = Some(value as u64);
                i += 2;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    if duration.is_none() && maxsize.is_none() {
        return Err(R::err("ERR At least one parameter must be specified"));
    }
    let mut changed = false;
    if let Some(value) = duration
        && st.idmp_duration != value
    {
        st.idmp_duration = value;
        changed = true;
    }
    if let Some(value) = maxsize
        && st.idmp_max_entries != value
    {
        st.idmp_max_entries = value;
        changed = true;
    }
    if changed {
        save(s, &a[0], st, deadline);
    }
    Ok(OK)
}
