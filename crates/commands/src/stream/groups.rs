//! Stream consumer groups, PEL and introspection commands.
use super::*;

pub(super) fn xgroup(a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    let _ = t;
    let sub = a[0].to_ascii_uppercase();
    match sub.as_slice() {
        b"CREATE" => {
            if a.len() < 4 {
                return Err(R::err(SYNTAX));
            }
            let k = &a[1];
            let group = &a[2];
            let id_raw = &a[3];
            let mut mkstream = false;
            let mut entries_read: Option<u64> = None;
            let mut i = 4;
            while i < a.len() {
                let opt = a[i].to_ascii_uppercase();
                match opt.as_slice() {
                    b"MKSTREAM" => {
                        mkstream = true;
                        i += 1;
                    }
                    b"ENTRIESREAD" => {
                        let n = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                        if n < 0 {
                            return Err(R::err(INT));
                        }
                        entries_read = Some(n as u64);
                        i += 2;
                    }
                    _ => return Err(R::err(SYNTAX)),
                }
            }
            let (mut st, deadline, exists) = load(s, k)?;
            if !exists && !mkstream {
                return Err(R::err(
                    "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.",
                ));
            }
            if st.groups.contains_key(group) {
                return Err(R::err("BUSYGROUP Consumer Group name already exists"));
            }
            let last_id = parse_group_id(id_raw, &st)?;
            st.groups.insert(
                group.clone(),
                ConsumerGroup {
                    last_id,
                    entries_read: entries_read.unwrap_or(0),
                    pending: Default::default(),
                    consumers: Default::default(),
                },
            );
            save(s, k, st, deadline);
            Ok(OK)
        }
        b"SETID" => {
            if a.len() < 4 {
                return Err(R::err(SYNTAX));
            }
            let k = &a[1];
            let group = &a[2];
            let (mut st, deadline, _) = load(s, k)?;
            let last_id = parse_group_id(&a[3], &st)?;
            let mut entries_read = None;
            let mut i = 4;
            while i < a.len() {
                if a[i].eq_ignore_ascii_case(b"ENTRIESREAD") {
                    let n = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                    if n < 0 {
                        return Err(R::err(INT));
                    }
                    entries_read = Some(n as u64);
                    i += 2;
                } else {
                    return Err(R::err(SYNTAX));
                }
            }
            let Some(g) = st.groups.get_mut(group) else {
                return Err(nogroup());
            };
            g.last_id = last_id;
            if let Some(e) = entries_read {
                g.entries_read = e;
            }
            save(s, k, st, deadline);
            Ok(OK)
        }
        b"DESTROY" => {
            if a.len() != 3 {
                return Err(R::err(SYNTAX));
            }
            let k = &a[1];
            let group = &a[2];
            let (mut st, deadline, exists) = load(s, k)?;
            if !exists {
                return Ok(R::Int(0));
            }
            let removed = st.groups.remove(group).is_some();
            if removed {
                save(s, k, st, deadline);
            }
            Ok(R::Int(removed as i64))
        }
        b"CREATECONSUMER" => {
            if a.len() != 4 {
                return Err(R::err(SYNTAX));
            }
            let k = &a[1];
            let group = &a[2];
            let consumer = &a[3];
            let (mut st, deadline, _) = load(s, k)?;
            let Some(g) = st.groups.get_mut(group) else {
                return Err(nogroup());
            };
            let created = if let Some(c) = g.consumers.get_mut(consumer) {
                c.seen_time = 0;
                false
            } else {
                g.consumers.insert(
                    consumer.clone(),
                    ConsumerState {
                        seen_time: 0,
                        active_time: 0,
                    },
                );
                true
            };
            if created {
                save(s, k, st, deadline);
            }
            Ok(R::Int(created as i64))
        }
        b"DELCONSUMER" => {
            if a.len() != 4 {
                return Err(R::err(SYNTAX));
            }
            let k = &a[1];
            let group = &a[2];
            let consumer = &a[3];
            let (mut st, deadline, _) = load(s, k)?;
            let Some(g) = st.groups.get_mut(group) else {
                return Err(nogroup());
            };
            let pending_count = g
                .pending
                .values()
                .filter(|p| &p.consumer == consumer)
                .count();
            g.pending.retain(|_, p| &p.consumer != consumer);
            g.consumers.remove(consumer);
            save(s, k, st, deadline);
            Ok(R::number(pending_count))
        }
        _ => Err(R::err("ERR unknown subcommand")),
    }
}
pub(super) fn xreadgroup(a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    if a.len() < 6 || !a[0].eq_ignore_ascii_case(b"GROUP") {
        return Err(R::err(SYNTAX));
    }
    let group_name = &a[1];
    let consumer_name = &a[2];
    let mut i = 3;
    let mut count = None;
    let mut noack = false;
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
            b"NOACK" => {
                noack = true;
                i += 1;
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
            "ERR Unbalanced XREADGROUP list of streams: for each stream key an ID or '>' must be specified.",
        ));
    }
    let n = rest.len() / 2;
    let keys = &rest[..n];
    let ids = &rest[n..];
    let mut result = vec![];
    let mut any_history = false;
    for (key, raw) in keys.iter().zip(ids) {
        let (mut st, deadline, exists) = load(s, key)?;
        if !exists || !st.groups.contains_key(group_name) {
            return Err(nogroup());
        }
        let is_new = raw == b">";
        if !is_new {
            any_history = true;
        }
        let snapshot = st.entries.clone();
        let added_total = st.entries_added;
        let row = {
            let now = t;
            let g = st.groups.get_mut(group_name).unwrap();
            g.consumers
                .entry(consumer_name.clone())
                .or_insert(ConsumerState {
                    seen_time: now,
                    active_time: now,
                });
            if let Some(c) = g.consumers.get_mut(consumer_name) {
                c.seen_time = now;
                c.active_time = now;
            }
            if is_new {
                let last = g.last_id;
                let mut rows: Vec<_> = snapshot
                    .iter()
                    .filter(|(id, _)| **id > last)
                    .map(|(id, f)| (*id, f.clone()))
                    .collect();
                if let Some(c) = count {
                    rows.truncate(c);
                }
                for (id, _) in &rows {
                    if *id > g.last_id {
                        g.last_id = *id;
                        g.entries_read = added_total;
                    }
                    if !noack {
                        g.pending.insert(
                            *id,
                            Pending {
                                consumer: consumer_name.clone(),
                                delivery_time: now,
                                delivery_count: 1,
                            },
                        );
                    }
                }
                rows.into_iter()
                    .map(|(id, f)| entry_reply(id, &f))
                    .collect::<Vec<_>>()
            } else {
                let start_id = parse_strict_id(raw, 0)?;
                let mut out = vec![];
                let ids: Vec<StreamId> = g
                    .pending
                    .iter()
                    .filter(|(id, p)| p.consumer == *consumer_name && **id > start_id)
                    .map(|(id, _)| *id)
                    .collect();
                for id in ids {
                    if let Some(f) = snapshot.get(&id) {
                        out.push(entry_reply(id, f));
                    }
                }
                out
            }
        };
        if !row.is_empty() || any_history {
            result.push(R::Array(vec![R::Bulk(key.clone()), R::Array(row)]));
        }
        save(s, key, st, deadline);
    }
    if result.is_empty() {
        Ok(R::Null)
    } else {
        Ok(R::Array(result))
    }
}
pub(super) fn xack(a: &Args, s: &mut (impl Dataset + ?Sized), _t: i64) -> Result<R, R> {
    let (mut st, deadline, exists) = load(s, &a[0])?;
    if !exists || !st.groups.contains_key(&a[1]) {
        return Ok(R::Int(0));
    }
    let mut ids = vec![];
    for raw in &a[2..] {
        ids.push(parse_strict_id(raw, 0)?);
    }
    let g = st.groups.get_mut(&a[1]).unwrap();
    let mut removed = 0;
    for id in ids {
        if g.pending.remove(&id).is_some() {
            removed += 1;
        }
    }
    if removed > 0 {
        save(s, &a[0], st, deadline);
    }
    Ok(R::number(removed))
}
pub(super) fn xpending(a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    let (st, _, exists) = load(s, &a[0])?;
    if !exists || !st.groups.contains_key(&a[1]) {
        return Err(nogroup());
    }
    let g = &st.groups[&a[1]];
    if a.len() == 2 {
        let mut consumers: Vec<(Vec<u8>, usize)> = vec![];
        for p in g.pending.values() {
            if p.consumer.is_empty() {
                continue;
            }
            if let Some(e) = consumers.iter_mut().find(|(n, _)| n == &p.consumer) {
                e.1 += 1;
            } else {
                consumers.push((p.consumer.clone(), 1));
            }
        }
        consumers.sort();
        let min = g.pending.keys().next().copied();
        let max = g.pending.keys().next_back().copied();
        return Ok(R::Array(vec![
            R::number(g.pending.len()),
            min.map_or(R::Null, |id| R::Bulk(fmt_id(id))),
            max.map_or(R::Null, |id| R::Bulk(fmt_id(id))),
            if consumers.is_empty() {
                R::Null
            } else {
                R::Array(
                    consumers
                        .into_iter()
                        .map(|(name, c)| {
                            R::Array(vec![R::Bulk(name), R::Bulk(c.to_string().into_bytes())])
                        })
                        .collect(),
                )
            },
        ]));
    }
    let mut i = 2;
    let mut min_idle = 0i64;
    if a[i].eq_ignore_ascii_case(b"IDLE") {
        min_idle = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
        i += 2;
    }
    if a.len() < i + 3 {
        return Err(R::err(SYNTAX));
    }
    let (start, start_excl) = parse_id_range(&a[i], false)?;
    let (end, end_excl) = parse_id_range(&a[i + 1], true)?;
    let count = parse_count(&a[i + 2])?;
    let consumer_filter = a.get(i + 3);
    if a.len() > i + 4 {
        return Err(R::err(SYNTAX));
    }
    let mut rows = vec![];
    for (id, p) in &g.pending {
        if *id < start || (start_excl && *id == start) {
            continue;
        }
        if *id > end || (end_excl && *id == end) {
            continue;
        }
        if !p.consumer.is_empty() && t.saturating_sub(p.delivery_time) < min_idle {
            continue;
        }
        if let Some(c) = consumer_filter
            && &p.consumer != c
        {
            continue;
        }
        rows.push((*id, p));
    }
    rows.truncate(count);
    Ok(R::Array(
        rows.into_iter()
            .map(|(id, p)| {
                R::Array(vec![
                    R::Bulk(fmt_id(id)),
                    R::Bulk(p.consumer.clone()),
                    R::Int(if p.consumer.is_empty() {
                        -1
                    } else {
                        t.saturating_sub(p.delivery_time).max(0)
                    }),
                    R::Int(p.delivery_count as i64),
                ])
            })
            .collect(),
    ))
}
pub(super) fn xclaim(a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    if a.len() < 5 {
        return Err(R::err(SYNTAX));
    }
    let min_idle = num(&a[3])?;
    if min_idle < 0 {
        return Err(R::err(INT));
    }
    let mut i = 4;
    let mut ids = vec![];
    while i < a.len() {
        let ok = if a[i] == b"-" || a[i] == b"+" {
            true
        } else {
            parse_strict_id(&a[i], 0).is_ok()
        };
        if ok {
            ids.push(parse_strict_id(&a[i], 0)?);
            i += 1;
        } else {
            break;
        }
    }
    if ids.is_empty() {
        return Err(invalid_id());
    }
    let mut idle: Option<i64> = None;
    let mut time: Option<i64> = None;
    let mut retry: Option<u64> = None;
    let mut force = false;
    let mut justid = false;
    let mut lastid: Option<StreamId> = None;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"IDLE" => {
                idle = Some(num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?);
                i += 2;
            }
            b"TIME" => {
                time = Some(num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?);
                i += 2;
            }
            b"RETRYCOUNT" => {
                let n = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                retry = Some(u64::try_from(n).map_err(|_| R::err(INT))?);
                i += 2;
            }
            b"FORCE" => {
                force = true;
                i += 1;
            }
            b"JUSTID" => {
                justid = true;
                i += 1;
            }
            b"LASTID" => {
                lastid = Some(parse_strict_id(
                    a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?,
                    0,
                )?);
                i += 2;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    let (mut st, deadline, exists) = load(s, &a[0])?;
    if !exists || !st.groups.contains_key(&a[1]) {
        return Err(nogroup());
    }
    let consumer = &a[2];
    let g = st.groups.get_mut(&a[1]).unwrap();
    g.consumers
        .entry(consumer.clone())
        .or_insert(ConsumerState {
            seen_time: t,
            active_time: t,
        });
    if let Some(c) = g.consumers.get_mut(consumer) {
        c.seen_time = t;
        c.active_time = t;
    }
    let mut out = vec![];
    for id in ids {
        let has_entry = st.entries.contains_key(&id);
        if let Some(p) = g.pending.get(&id).cloned() {
            if !p.consumer.is_empty() && t.saturating_sub(p.delivery_time) < min_idle {
                continue;
            }
            let mut np = p;
            np.consumer = consumer.clone();
            np.delivery_time = time.unwrap_or_else(|| t.saturating_sub(idle.unwrap_or(0)));
            if !justid {
                np.delivery_count = np.delivery_count.saturating_add(1);
            }
            if let Some(r) = retry {
                np.delivery_count = r;
            }
            g.pending.insert(id, np);
            if has_entry {
                if justid {
                    out.push(R::Bulk(fmt_id(id)));
                } else {
                    out.push(entry_reply(id, &st.entries[&id]));
                }
            }
        } else if force && has_entry {
            g.pending.insert(
                id,
                Pending {
                    consumer: consumer.clone(),
                    delivery_time: time.unwrap_or_else(|| t.saturating_sub(idle.unwrap_or(0))),
                    delivery_count: retry.unwrap_or(1),
                },
            );
            if justid {
                out.push(R::Bulk(fmt_id(id)));
            } else {
                out.push(entry_reply(id, &st.entries[&id]));
            }
        }
    }
    if let Some(id) = lastid
        && id > g.last_id
    {
        g.last_id = id;
    }
    save(s, &a[0], st, deadline);
    Ok(R::Array(out))
}
pub(super) fn xautoclaim(a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    if a.len() < 5 {
        return Err(R::err(SYNTAX));
    }
    let min_idle = num(&a[3])?;
    if min_idle < 0 {
        return Err(R::err(INT));
    }
    let start_id = parse_strict_id(&a[4], 0)?;
    let mut count = 100usize;
    let mut justid = false;
    let mut i = 5;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"COUNT" => {
                count = parse_count(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                i += 2;
            }
            b"JUSTID" => {
                justid = true;
                i += 1;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    let (mut st, deadline, exists) = load(s, &a[0])?;
    if !exists || !st.groups.contains_key(&a[1]) {
        return Err(nogroup());
    }
    let consumer = &a[2];
    let StreamData {
        entries, groups, ..
    } = &mut st;
    let g = groups.get_mut(&a[1]).unwrap();
    g.consumers
        .entry(consumer.clone())
        .or_insert(ConsumerState {
            seen_time: t,
            active_time: t,
        });
    let ids: Vec<StreamId> = g.pending.range(start_id..).map(|(id, _)| *id).collect();
    let mut out = vec![];
    let mut deleted = vec![];
    let mut changed = false;
    let mut used = 0usize;
    let mut cursor = StreamId::default();
    for (idx, id) in ids.iter().copied().enumerate() {
        if used >= count {
            cursor = id;
            break;
        }
        let Some(pending) = g.pending.get(&id) else {
            continue;
        };
        if !entries.contains_key(&id) {
            g.pending.remove(&id);
            deleted.push(R::Bulk(fmt_id(id)));
            changed = true;
            used += 1;
            continue;
        }
        let eligible =
            pending.consumer.is_empty() || t.saturating_sub(pending.delivery_time) >= min_idle;
        if !eligible {
            continue;
        }
        let p = g.pending.get_mut(&id).unwrap();
        p.consumer = consumer.clone();
        p.delivery_time = t;
        if !justid {
            p.delivery_count = p.delivery_count.saturating_add(1);
        }
        changed = true;
        used += 1;
        if let Some(f) = entries.get(&id) {
            if justid {
                out.push(R::Bulk(fmt_id(id)));
            } else {
                out.push(entry_reply(id, f));
            }
        }
        if used >= count
            && let Some(next) = ids.get(idx + 1)
        {
            cursor = *next;
            break;
        }
    }
    if changed {
        save(s, &a[0], st, deadline);
    }
    Ok(R::Array(vec![
        R::Bulk(fmt_id(cursor)),
        R::Array(out),
        R::Array(deleted),
    ]))
}
pub(super) fn xinfo(a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let sub = a[0].to_ascii_uppercase();
    match sub.as_slice() {
        b"STREAM" => {
            if a.len() < 2 {
                return Err(R::err(SYNTAX));
            }
            let (st, _, exists) = load(s, &a[1])?;
            if !exists {
                return Err(R::err("ERR no such key"));
            }
            let first = st.entries.iter().next();
            let last = st.entries.iter().next_back();
            Ok(R::Map(vec![
                R::Bulk(b"length".to_vec()),
                R::number(st.entries.len()),
                R::Bulk(b"radix-tree-keys".to_vec()),
                R::number(st.entries.len()),
                R::Bulk(b"radix-tree-nodes".to_vec()),
                R::Int(1),
                R::Bulk(b"last-generated-id".to_vec()),
                R::Bulk(fmt_id(st.last_id)),
                R::Bulk(b"max-deleted-entry-id".to_vec()),
                R::Bulk(fmt_id(st.max_deleted_id)),
                R::Bulk(b"entries-added".to_vec()),
                R::Int(st.entries_added as i64),
                R::Bulk(b"recorded-first-entry-id".to_vec()),
                R::Bulk(first.map_or_else(|| b"0-0".to_vec(), |(id, _)| fmt_id(*id))),
                R::Bulk(b"groups".to_vec()),
                R::number(st.groups.len()),
                R::Bulk(b"first-entry".to_vec()),
                first.map_or(R::Null, |(id, f)| entry_reply(*id, f)),
                R::Bulk(b"last-entry".to_vec()),
                last.map_or(R::Null, |(id, f)| entry_reply(*id, f)),
            ]))
        }
        b"GROUPS" => {
            if a.len() < 2 {
                return Err(R::err(SYNTAX));
            }
            let (st, _, exists) = load(s, &a[1])?;
            if !exists {
                return Err(R::err("ERR no such key"));
            }
            Ok(R::Array(
                st.groups
                    .iter()
                    .map(|(name, g)| {
                        R::Map(vec![
                            R::Bulk(b"name".to_vec()),
                            R::Bulk(name.clone()),
                            R::Bulk(b"consumers".to_vec()),
                            R::number(g.consumers.len()),
                            R::Bulk(b"pending".to_vec()),
                            R::number(g.pending.len()),
                            R::Bulk(b"last-delivered-id".to_vec()),
                            R::Bulk(fmt_id(g.last_id)),
                            R::Bulk(b"entries-read".to_vec()),
                            if g.entries_read == 0 {
                                R::Null
                            } else {
                                R::Int(g.entries_read as i64)
                            },
                            R::Bulk(b"lag".to_vec()),
                            R::Int(st.entries.keys().filter(|id| **id > g.last_id).count() as i64),
                        ])
                    })
                    .collect(),
            ))
        }
        b"CONSUMERS" => {
            if a.len() < 3 {
                return Err(R::err(SYNTAX));
            }
            let (st, _, exists) = load(s, &a[1])?;
            if !exists || !st.groups.contains_key(&a[2]) {
                return Err(nogroup());
            }
            let g = &st.groups[&a[2]];
            Ok(R::Array(
                g.consumers
                    .iter()
                    .map(|(name, c)| {
                        R::Map(vec![
                            R::Bulk(b"name".to_vec()),
                            R::Bulk(name.clone()),
                            R::Bulk(b"pending".to_vec()),
                            R::number(g.pending.values().filter(|p| &p.consumer == name).count()),
                            R::Bulk(b"idle".to_vec()),
                            R::Int(0),
                            R::Bulk(b"inactive".to_vec()),
                            R::Int(0),
                            R::Bulk(b"seen-time".to_vec()),
                            R::Int(c.seen_time),
                            R::Bulk(b"active-time".to_vec()),
                            R::Int(c.active_time),
                        ])
                    })
                    .collect(),
            ))
        }
        _ => Err(R::err("ERR unknown subcommand")),
    }
}
pub(super) fn xsetid(a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let (mut st, deadline, exists) = load(s, &a[0])?;
    if !exists {
        return Err(R::err("ERR The XSETID command requires the key to exist"));
    }
    let id = parse_strict_id(&a[1], 0)?;
    if let Some((max, _)) = st.entries.iter().next_back()
        && id < *max
    {
        return Err(R::err(
            "ERR The ID specified in XSETID is smaller than the target stream top item",
        ));
    }
    st.last_id = id;
    let mut i = 2;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"ENTRIESADDED" => {
                let n = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                st.entries_added = u64::try_from(n).map_err(|_| R::err(INT))?;
                i += 2;
            }
            b"MAXDELETEDID" => {
                st.max_deleted_id =
                    parse_strict_id(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?, 0)?;
                i += 2;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    save(s, &a[0], st, deadline);
    Ok(OK)
}
