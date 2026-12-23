//! Explicit lease authority with monotonic fencing tokens, bounded handoff,
//! and durability/replication across journal, AOF, RDB, and replica streams.
use super::*;
use rr_kernel::{ClockError, Reply};
use std::collections::BTreeMap;

const LEASE_EXTRA_TAG: &[u8] = b"redix-locks-v1:";
pub(crate) const LEASE_DB: u8 = 255;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Lease {
    pub token: u64,
    pub deadline_ms: i64,
    pub ttl_ms: u64,
}

#[derive(Default)]
pub(crate) struct LockTable {
    leases: BTreeMap<Vec<u8>, Lease>,
    max_token: u64,
}

fn encode_lease(lease: &Lease) -> Vec<u8> {
    let mut out = Vec::with_capacity(24);
    out.extend_from_slice(&lease.token.to_le_bytes());
    out.extend_from_slice(&lease.deadline_ms.to_le_bytes());
    out.extend_from_slice(&lease.ttl_ms.to_le_bytes());
    out
}

fn decode_lease(bytes: &[u8]) -> Option<Lease> {
    if bytes.len() != 24 {
        return None;
    }
    let token = u64::from_le_bytes(bytes[0..8].try_into().ok()?);
    let deadline_ms = i64::from_le_bytes(bytes[8..16].try_into().ok()?);
    let ttl_ms = u64::from_le_bytes(bytes[16..24].try_into().ok()?);
    Some(Lease {
        token,
        deadline_ms,
        ttl_ms,
    })
}

fn write_rdb_len(out: &mut Vec<u8>, n: usize) {
    if n < 64 {
        out.push(n as u8);
    } else if n < 16384 {
        out.extend_from_slice(&(((n as u16) | 0x4000).to_be_bytes()));
    } else if n <= u32::MAX as usize {
        out.push(128);
        out.extend_from_slice(&(n as u32).to_be_bytes());
    } else {
        out.push(129);
        out.extend_from_slice(&(n as u64).to_be_bytes());
    }
}

fn read_rdb_len(r: &mut &[u8]) -> Option<usize> {
    let (&b, rest) = r.split_first()?;
    *r = rest;
    match b {
        0..=63 => Some(b as usize),
        64..=127 => {
            let (&b1, rest) = r.split_first()?;
            *r = rest;
            Some((((b & 63) as usize) << 8) | b1 as usize)
        }
        128 => {
            if r.len() < 4 {
                return None;
            }
            let v = u32::from_be_bytes(r[..4].try_into().ok()?) as usize;
            *r = &r[4..];
            Some(v)
        }
        129 => {
            if r.len() < 8 {
                return None;
            }
            let v = usize::try_from(u64::from_be_bytes(r[..8].try_into().ok()?)).ok()?;
            *r = &r[8..];
            Some(v)
        }
        _ => None,
    }
}

fn is_lease_extra(raw: &[u8]) -> bool {
    let Some((&250, mut r)) = raw.split_first() else {
        return false;
    };
    let Some(klen) = read_rdb_len(&mut r) else {
        return false;
    };
    r.len() >= klen && &r[..klen] == b"redix-locks-v1"
}

fn encode_extra_table(table: &LockTable) -> Vec<u8> {
    let mut payload = Vec::with_capacity(LEASE_EXTRA_TAG.len() + 16);
    payload.extend_from_slice(LEASE_EXTRA_TAG);
    payload.extend_from_slice(&table.max_token.to_le_bytes());
    payload.extend_from_slice(&(table.leases.len() as u64).to_le_bytes());
    for (resource, lease) in &table.leases {
        payload.extend_from_slice(&(resource.len() as u32).to_le_bytes());
        payload.extend_from_slice(resource);
        payload.extend_from_slice(&encode_lease(lease));
    }
    let key = b"redix-locks-v1";
    let mut out = Vec::with_capacity(1 + 1 + key.len() + 5 + payload.len());
    out.push(250);
    write_rdb_len(&mut out, key.len());
    out.extend_from_slice(key);
    write_rdb_len(&mut out, payload.len());
    out.extend_from_slice(&payload);
    out
}

fn decode_extra_table(bytes: &[u8]) -> Option<LockTable> {
    let (&250, mut r) = bytes.split_first()? else {
        return None;
    };
    let klen = read_rdb_len(&mut r)?;
    if r.len() < klen || &r[..klen] != b"redix-locks-v1" {
        return None;
    }
    r = &r[klen..];
    let vlen = read_rdb_len(&mut r)?;
    if r.len() != vlen {
        return None;
    }
    let mut rest = r.strip_prefix(LEASE_EXTRA_TAG)?;
    if rest.len() < 16 {
        return None;
    }
    let max_token = u64::from_le_bytes(rest[0..8].try_into().ok()?);
    let count = u64::from_le_bytes(rest[8..16].try_into().ok()?) as usize;
    rest = &rest[16..];
    let mut leases = BTreeMap::new();
    for _ in 0..count {
        if rest.len() < 4 {
            return None;
        }
        let rlen = u32::from_le_bytes(rest[0..4].try_into().ok()?) as usize;
        rest = &rest[4..];
        if rest.len() < rlen + 24 {
            return None;
        }
        let resource = rest[..rlen].to_vec();
        let lease = decode_lease(&rest[rlen..rlen + 24])?;
        rest = &rest[rlen + 24..];
        leases.insert(resource, lease);
    }
    if !rest.is_empty() {
        return None;
    }
    Some(LockTable { leases, max_token })
}

fn parse_u64(b: &[u8]) -> Option<u64> {
    std::str::from_utf8(b).ok()?.parse::<u64>().ok()
}
fn parse_i64(b: &[u8]) -> Option<i64> {
    rr_kernel::integer(b)
}

fn lease_reply(lease: &Lease, valid: Option<bool>, state: &str) -> Reply {
    let mut out = vec![
        Reply::bulk("token"),
        Reply::Bulk(lease.token.to_string().into_bytes()),
        Reply::bulk("deadline_ms"),
        Reply::Int(lease.deadline_ms),
        Reply::bulk("ttl_ms"),
        Reply::Int(lease.ttl_ms as i64),
        Reply::bulk("state"),
        Reply::bulk(state),
    ];
    if let Some(valid) = valid {
        out.push(Reply::bulk("valid"));
        out.push(Reply::Int(i64::from(valid)));
    }
    Reply::Map(out)
}

impl Engine {
    pub(crate) fn extras_with_locks_locked(&self, table: &LockTable) -> Vec<Vec<u8>> {
        let mut extras: Vec<Vec<u8>> = self
            .extras
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|e| !is_lease_extra(e))
            .cloned()
            .collect();
        if !table.leases.is_empty() || table.max_token > 0 {
            extras.push(encode_extra_table(table));
        }
        extras
    }

    pub(crate) fn restore_extras(&self, raw: &[Vec<u8>]) {
        let mut user_extras = Vec::new();
        let mut restored_locks = None;
        for item in raw {
            if is_lease_extra(item) {
                if let Some(table) = decode_extra_table(item) {
                    restored_locks = Some(table);
                }
            } else {
                user_extras.push(item.clone());
            }
        }
        *self.extras.lock().unwrap_or_else(|e| e.into_inner()) = user_extras;
        if let Some(table) = restored_locks {
            self.clock.raise_fencing_token(table.max_token);
            *self.locks.lock().unwrap_or_else(|e| e.into_inner()) = table;
        }
    }

    /// Reconstruct active leases and the monotonic fencing-token floor from
    /// reserved DB 255 entries replayed by journal/AOF recovery or replication.
    pub(crate) fn sync_locks_from_store(&self) {
        // Global lock order: `self.locks` before `self.shards[0..n]`.
        let mut table = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        let mut leases = BTreeMap::new();
        let mut max_token = 0u64;
        for shard in &self.shards {
            let guard = shard.read_guard();
            for ((db, key), entry) in guard.iter() {
                if *db != LEASE_DB {
                    continue;
                }
                if let rr_keyspace::Data::String(bytes) = &entry.data
                    && let Some(lease) = decode_lease(bytes.as_slice())
                {
                    max_token = max_token.max(lease.token);
                    leases.insert(key.clone(), lease);
                }
            }
        }
        if !leases.is_empty() || max_token > 0 || !table.leases.is_empty() {
            max_token = max_token.max(table.max_token);
            table.leases = leases;
            table.max_token = max_token;
            self.clock.raise_fencing_token(max_token);
        }
    }

    fn persist_lease_change(&self, resource: &[u8], lease: Option<&Lease>) -> io::Result<()> {
        let mut changes = Changes::new();
        let entry = lease.map(|l| Entry::new(rr_keyspace::Data::String(encode_lease(l).into())));
        changes.insert((LEASE_DB, resource.to_vec()), entry);
        let frame: Option<Arc<[u8]>> = if self.feed.active() || self.aof_enabled() {
            Some(Arc::from(rr_persistence::aof::encode(&changes)))
        } else {
            None
        };
        let submission = if let Some(j) = self.journal.get() {
            let s = if self.aof_enabled() {
                j.submit_raw(frame.clone().expect("AOF frame"))?
            } else {
                j.submit(&changes)?
            };
            Some(s)
        } else {
            None
        };
        // Mirror into the shard store so journal/AOF snapshots and replicas
        // carry the lease table atomically without affecting user DBs.
        let id = (LEASE_DB, resource.to_vec());
        let s = owner(&id, self.shards.len());
        self.shards[s]
            .write_guard()
            .replace(id, changes.into_values().next().flatten());
        if let Some(sub) = submission {
            sub.ack
                .recv()
                .map_err(|_| io::Error::other("journal worker stopped"))?;
        }
        if self.feed.active() {
            self.feed.publish(frame.expect("replication frame"));
        }
        Ok(())
    }

    pub fn clear_locks(&self) {
        // Hold `self.locks` across store updates to preserve `locks -> shards` order atomically.
        let mut table = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        let keys: Vec<Vec<u8>> = table.leases.keys().cloned().collect();
        table.leases.clear();
        for key in keys {
            let _ = self.persist_lease_change(&key, None);
        }
    }
    pub fn locks_command(&self, a: &[Vec<u8>]) -> Reply {
        let sub = a.get(1).map(|x| x.to_ascii_uppercase()).unwrap_or_default();
        match sub.as_slice() {
            b"ACQUIRE" if a.len() == 4 => {
                let Some(ttl) = parse_i64(&a[3]).filter(|v| *v > 0) else {
                    return Reply::err("ERR invalid ttl");
                };
                let sample = self.clock.sample();
                if !sample.trusted() {
                    return Reply::Error(ClockError::Untrusted(sample.state).to_string());
                }
                let lease = {
                    let mut table = self.locks.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(old) = table.leases.get(&a[2]) {
                        let expired =
                            sample.earliest_ns > old.deadline_ms.saturating_mul(1_000_000);
                        if !expired {
                            return Reply::Error(
                                "LOCK_HELD resource is already held by an active lease".into(),
                            );
                        }
                    }
                    let token = match self.clock.fencing_token() {
                        Ok(t) => t,
                        Err(e) => return Reply::Error(e.to_string()),
                    };
                    let deadline = sample.latest_ms().saturating_add(ttl);
                    let lease = Lease {
                        token,
                        deadline_ms: deadline,
                        ttl_ms: ttl as u64,
                    };
                    if let Err(e) = self.persist_lease_change(&a[2], Some(&lease)) {
                        return Reply::Error(format!("MISCONF lock persistence failed: {e}"));
                    }
                    table.max_token = table.max_token.max(token);
                    table.leases.insert(a[2].clone(), lease.clone());
                    lease
                };
                lease_reply(&lease, None, sample.state.as_str())
            }
            b"RENEW" if a.len() == 5 => {
                let Some(token) = parse_u64(&a[3]) else {
                    return Reply::err("ERR invalid token");
                };
                let Some(ttl) = parse_i64(&a[4]).filter(|v| *v > 0) else {
                    return Reply::err("ERR invalid ttl");
                };
                let sample = self.clock.sample();
                if !sample.trusted() {
                    return Reply::Error(ClockError::Untrusted(sample.state).to_string());
                }
                let out = {
                    let mut table = self.locks.lock().unwrap_or_else(|e| e.into_inner());
                    let Some(lease) = table.leases.get(&a[2]) else {
                        return Reply::err("LOCK_NOT_HELD resource is not locked");
                    };
                    if lease.token != token {
                        return Reply::err("LOCK_TOKEN_MISMATCH token is not the active holder");
                    }
                    if sample.earliest_ns > lease.deadline_ms.saturating_mul(1_000_000) {
                        let _ = self.persist_lease_change(&a[2], None);
                        table.leases.remove(&a[2]);
                        return Reply::err("LOCK_EXPIRED lease has definitely expired");
                    }
                    let updated = Lease {
                        token: lease.token,
                        deadline_ms: sample.latest_ms().saturating_add(ttl),
                        ttl_ms: ttl as u64,
                    };
                    if let Err(e) = self.persist_lease_change(&a[2], Some(&updated)) {
                        return Reply::Error(format!("MISCONF lock persistence failed: {e}"));
                    }
                    table.leases.insert(a[2].clone(), updated.clone());
                    updated
                };
                lease_reply(&out, None, sample.state.as_str())
            }
            b"RELEASE" if a.len() == 4 => {
                let Some(token) = parse_u64(&a[3]) else {
                    return Reply::err("ERR invalid token");
                };
                let mut table = self.locks.lock().unwrap_or_else(|e| e.into_inner());
                match table.leases.get(&a[2]) {
                    None => Reply::Int(0),
                    Some(lease) if lease.token != token => {
                        Reply::err("LOCK_TOKEN_MISMATCH token is not the active holder")
                    }
                    Some(_) => {
                        if let Err(e) = self.persist_lease_change(&a[2], None) {
                            return Reply::Error(format!("MISCONF lock persistence failed: {e}"));
                        }
                        table.leases.remove(&a[2]);
                        Reply::Int(1)
                    }
                }
            }
            b"INSPECT" if a.len() == 3 => {
                let sample = self.clock.sample();
                let table = self.locks.lock().unwrap_or_else(|e| e.into_inner());
                match table.leases.get(&a[2]) {
                    None => Reply::Map(vec![
                        Reply::bulk("held"),
                        Reply::Int(0),
                        Reply::bulk("state"),
                        Reply::bulk(sample.state.as_str()),
                    ]),
                    Some(lease) => {
                        let valid = if !sample.trusted() {
                            None
                        } else {
                            Some(sample.earliest_ns <= lease.deadline_ms.saturating_mul(1_000_000))
                        };
                        let mut out = vec![Reply::bulk("held"), Reply::Int(1)];
                        if let Reply::Map(mut items) =
                            lease_reply(lease, valid, sample.state.as_str())
                        {
                            out.append(&mut items);
                        }
                        Reply::Map(out)
                    }
                }
            }
            b"HELP" => Reply::Array(vec![
                Reply::bulk("ACQUIRE <resource> <ttl_ms>"),
                Reply::bulk("RENEW <resource> <token> <ttl_ms>"),
                Reply::bulk("RELEASE <resource> <token>"),
                Reply::bulk("INSPECT <resource>"),
            ]),
            _ => Reply::err("ERR unknown subcommand or wrong number of arguments for 'redix.lock'"),
        }
    }
}
