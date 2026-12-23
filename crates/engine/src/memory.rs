//! `maxmemory` accounting and deterministic eviction policies.
use super::*;
use rr_keyspace::entry_bytes;
use std::{collections::HashMap, sync::atomic::Ordering};

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryPolicy {
    NoEviction = 0,
    AllKeysLru = 1,
    AllKeysLfu = 2,
    AllKeysRandom = 3,
    VolatileLru = 4,
    VolatileLfu = 5,
    VolatileRandom = 6,
    VolatileTtl = 7,
}

impl MemoryPolicy {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "noeviction" => Some(Self::NoEviction),
            "allkeys-lru" => Some(Self::AllKeysLru),
            "allkeys-lfu" => Some(Self::AllKeysLfu),
            "allkeys-random" => Some(Self::AllKeysRandom),
            "volatile-lru" => Some(Self::VolatileLru),
            "volatile-lfu" => Some(Self::VolatileLfu),
            "volatile-random" => Some(Self::VolatileRandom),
            "volatile-ttl" => Some(Self::VolatileTtl),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoEviction => "noeviction",
            Self::AllKeysLru => "allkeys-lru",
            Self::AllKeysLfu => "allkeys-lfu",
            Self::AllKeysRandom => "allkeys-random",
            Self::VolatileLru => "volatile-lru",
            Self::VolatileLfu => "volatile-lfu",
            Self::VolatileRandom => "volatile-random",
            Self::VolatileTtl => "volatile-ttl",
        }
    }

    fn from_u8(value: u8) -> Option<Self> {
        Some(match value {
            0 => Self::NoEviction,
            1 => Self::AllKeysLru,
            2 => Self::AllKeysLfu,
            3 => Self::AllKeysRandom,
            4 => Self::VolatileLru,
            5 => Self::VolatileLfu,
            6 => Self::VolatileRandom,
            7 => Self::VolatileTtl,
            _ => return None,
        })
    }

    pub(crate) fn uses_access(self) -> bool {
        matches!(
            self,
            Self::AllKeysLru | Self::AllKeysLfu | Self::VolatileLru | Self::VolatileLfu
        )
    }

    fn is_volatile(self) -> bool {
        matches!(
            self,
            Self::VolatileLru | Self::VolatileLfu | Self::VolatileRandom | Self::VolatileTtl
        )
    }
}

/// Parse a Redis memory value (`1024`, `1k`, `1kb`, `1m`, `1mb`, `1g`, `1gb`).
pub fn parse_memory_bytes(value: &[u8]) -> Option<u64> {
    let s = std::str::from_utf8(value).ok()?.trim();
    if s.is_empty() {
        return None;
    }
    let digits = s.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 {
        return None;
    }
    let (number, suffix) = s.split_at(digits);
    if !suffix.bytes().all(|b| b.is_ascii_alphabetic()) {
        return None;
    }
    let n: u64 = number.parse().ok()?;
    let scale = match suffix.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" => 1_000,
        "kb" => 1_024,
        "m" => 1_000_000,
        "mb" => 1_048_576,
        "g" => 1_000_000_000,
        "gb" => 1_073_741_824,
        _ => return None,
    };
    n.checked_mul(scale)
}

pub fn human_bytes(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes}B");
    }
    let units = ["K", "M", "G", "T", "P"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < units.len() {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.2}{}", units[unit - 1])
}

#[derive(Default)]
pub(super) struct AccessState {
    tick: u64,
    entries: HashMap<Id, Access>,
}

struct Access {
    tick: u64,
    freq: u32,
}

impl Engine {
    pub fn memory_enabled(&self) -> bool {
        self.maxmemory.load(Ordering::Relaxed) > 0
    }

    pub fn maxmemory(&self) -> u64 {
        self.maxmemory.load(Ordering::Acquire)
    }

    pub fn set_maxmemory(&self, bytes: u64) {
        if bytes == 0 {
            self.maxmemory.store(0, Ordering::Release);
            self.used.store(0, Ordering::Release);
            self.access
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .clear();
            self.refresh_fast_blocked();
            return;
        }
        // Hold all shard read locks while taking the baseline so no commit can
        // race the counter initialization.
        let guards: Vec<_> = self.shards.iter().map(|s| s.read_guard()).collect();
        let mut total = 0u64;
        for guard in &guards {
            for ((db, key), entry) in guard.iter() {
                if db == locks::LEASE_DB {
                    continue;
                }
                total = total.saturating_add(entry_bytes(key, entry) as u64);
            }
        }
        self.used.store(total, Ordering::Release);
        self.maxmemory.store(bytes, Ordering::Release);
        self.refresh_fast_blocked();
        drop(guards);
    }

    pub fn maxmemory_policy(&self) -> MemoryPolicy {
        MemoryPolicy::from_u8(self.maxmemory_policy.load(Ordering::Acquire))
            .unwrap_or(MemoryPolicy::NoEviction)
    }

    pub fn set_maxmemory_policy(&self, policy: MemoryPolicy) {
        self.maxmemory_policy.store(policy as u8, Ordering::Release);
        if !policy.uses_access() {
            self.access
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .clear();
        }
        self.refresh_fast_blocked();
    }

    fn scan_all_used(&self) -> u64 {
        let mut total = 0u64;
        for shard in &self.shards {
            let guard = shard.read_guard();
            for ((db, key), entry) in guard.iter() {
                if db == locks::LEASE_DB {
                    continue;
                }
                total = total.saturating_add(entry_bytes(key, entry) as u64);
            }
        }
        total
    }

    /// Approximate dataset footprint, matching `MEMORY USAGE` accounting.
    pub fn used_memory(&self) -> u64 {
        if self.memory_enabled() {
            self.used.load(Ordering::Relaxed)
        } else {
            self.scan_all_used()
        }
    }

    pub(crate) fn account_replace(&self, id: &Id, old: Option<&Entry>, new: Option<&Entry>) {
        if !self.memory_enabled() {
            return;
        }
        let old_bytes = old.map_or(0, |e| entry_bytes(&id.1, e) as u64);
        let new_bytes = new.map_or(0, |e| entry_bytes(&id.1, e) as u64);
        if new_bytes >= old_bytes {
            self.used
                .fetch_add(new_bytes - old_bytes, Ordering::Relaxed);
        } else {
            self.used
                .fetch_sub(old_bytes - new_bytes, Ordering::Relaxed);
        }
    }

    pub(crate) fn recompute_used(&self) {
        if self.memory_enabled() {
            self.used.store(self.scan_all_used(), Ordering::Release);
        }
    }

    pub(crate) fn account_swept(&self, removed: u64) {
        if removed == 0 || !self.memory_enabled() {
            return;
        }
        let _ = self
            .used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                Some(used.saturating_sub(removed))
            });
    }

    pub(crate) fn clear_access(&self) {
        self.access
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .clear();
    }

    /// Run the eviction gate for commands handled outside the transaction
    /// engine (INFO, CONFIG, CLIENT, ...), matching Redis' global pre-command
    /// eviction pass.
    pub fn evict_if_needed(self: &Arc<Self>) {
        if !self.memory_enabled()
            || self.maxmemory_policy() == MemoryPolicy::NoEviction
            || self.loading.load(Ordering::Acquire)
            || self.used.load(Ordering::Relaxed) <= self.maxmemory()
        {
            return;
        }
        let mut conn = self.connect(0);
        let ping = Op {
            name: "PING".into(),
            args: Vec::new(),
        };
        let _ = conn.execute(0, vec![ping], false);
    }

    fn tracking_access(&self) -> bool {
        self.memory_enabled() && self.maxmemory_policy().uses_access()
    }

    pub(crate) fn touch_access(&self, db: u8, key: &[u8]) {
        if !self.tracking_access() {
            return;
        }
        let mut state = self.access.lock().unwrap_or_else(|e| e.into_inner());
        state.tick = state.tick.wrapping_add(1);
        let tick = state.tick;
        let entry = state
            .entries
            .entry((db, key.to_vec()))
            .or_insert(Access { tick, freq: 0 });
        entry.tick = tick;
        entry.freq = entry.freq.saturating_add(1);
    }

    pub(crate) fn forget_access(&self, id: &Id) {
        if !self.memory_enabled() {
            return;
        }
        self.access
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .remove(id);
    }
}

struct RawCandidate {
    id: Id,
    bytes: usize,
    deadline: Option<i64>,
}

struct Candidate {
    id: Id,
    bytes: usize,
    deadline: Option<i64>,
    expired: bool,
    tick: u64,
    freq: u32,
}

fn collect_store(store: &Store, changes: &Changes, out: &mut Vec<RawCandidate>) {
    for ((db, key), entry) in store.iter() {
        let id = (db, key.to_vec());
        if changes.contains_key(&id) {
            continue;
        }
        out.push(RawCandidate {
            id,
            bytes: entry_bytes(key, entry),
            deadline: entry.deadline,
        });
    }
}

fn oom() -> Reply {
    Reply::err("OOM command not allowed when used memory > 'maxmemory'.")
}

fn shuffle_tail(tail: &mut [Candidate], seed: &mut u64) {
    for i in (1..tail.len()).rev() {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        let j = (*seed as usize) % (i + 1);
        tail.swap(i, j);
    }
}

impl Overlay<'_> {
    /// Enforce `maxmemory` before a `DENYOOM` command executes. Deletions are
    /// staged in the overlay so they commit, journal, and replicate atomically
    /// with the triggering command, and are discarded if nothing happened.
    pub(crate) fn enforce_memory(&mut self, op: &Op) -> Option<Reply> {
        let limit = self.engine.maxmemory();
        if limit == 0 || self.loading {
            return None;
        }
        let policy = self.engine.maxmemory_policy();
        let deny_oom = op.deny_oom();
        if policy == MemoryPolicy::NoEviction && !deny_oom {
            return None;
        }
        if self.changes.is_empty() && self.engine.used.load(Ordering::Relaxed) <= limit {
            return None;
        }
        let now = self.now;
        let judge_expiry = !self.bounded || self.clock_trusted;
        let mut raw = Vec::new();
        match &self.base {
            Base::Local(store) => collect_store(store, &self.changes, &mut raw),
            Base::Exclusive(store, _) => collect_store(store, &self.changes, &mut raw),
            Base::Reserved(guards, _) => {
                for guard in guards.values() {
                    collect_store(guard, &self.changes, &mut raw);
                }
            }
        }
        for (id, value) in &self.changes {
            if let Some(entry) = value {
                raw.push(RawCandidate {
                    id: id.clone(),
                    bytes: entry_bytes(&id.1, entry),
                    deadline: entry.deadline,
                });
            }
        }
        let mut total: u64 = raw.iter().map(|c| c.bytes as u64).sum();
        if total <= limit {
            return None;
        }
        if policy == MemoryPolicy::NoEviction {
            return Some(oom());
        }
        let mut candidates: Vec<Candidate> = {
            let access = self.engine.access.lock().unwrap_or_else(|e| e.into_inner());
            raw.into_iter()
                .map(|raw| {
                    let (tick, freq) = access
                        .entries
                        .get(&raw.id)
                        .map_or((0, 0), |a| (a.tick, a.freq));
                    Candidate {
                        id: raw.id,
                        bytes: raw.bytes,
                        deadline: raw.deadline,
                        expired: judge_expiry && raw.deadline.is_some_and(|d| d < now),
                        tick,
                        freq,
                    }
                })
                .collect()
        };
        if policy.is_volatile() {
            candidates.retain(|c| c.deadline.is_some());
        }
        match policy {
            MemoryPolicy::AllKeysLru | MemoryPolicy::VolatileLru => candidates.sort_by(|a, b| {
                b.expired
                    .cmp(&a.expired)
                    .then_with(|| a.tick.cmp(&b.tick))
                    .then_with(|| a.id.cmp(&b.id))
            }),
            MemoryPolicy::AllKeysLfu | MemoryPolicy::VolatileLfu => {
                candidates.sort_by(|a, b| {
                    b.expired
                        .cmp(&a.expired)
                        .then_with(|| a.freq.cmp(&b.freq))
                        .then_with(|| a.tick.cmp(&b.tick))
                        .then_with(|| a.id.cmp(&b.id))
                });
            }
            MemoryPolicy::VolatileTtl => candidates.sort_by(|a, b| {
                b.expired
                    .cmp(&a.expired)
                    .then_with(|| {
                        a.deadline
                            .unwrap_or(i64::MAX)
                            .cmp(&b.deadline.unwrap_or(i64::MAX))
                    })
                    .then_with(|| a.tick.cmp(&b.tick))
                    .then_with(|| a.id.cmp(&b.id))
            }),
            MemoryPolicy::AllKeysRandom | MemoryPolicy::VolatileRandom => {
                candidates.sort_by(|a, b| b.expired.cmp(&a.expired).then_with(|| a.id.cmp(&b.id)));
                let expired = candidates.iter().take_while(|c| c.expired).count();
                let mut seed = (total ^ ((now as u64) << 1) ^ self.writes.wrapping_add(1)) | 1;
                shuffle_tail(&mut candidates[expired..], &mut seed);
            }
            MemoryPolicy::NoEviction => unreachable!(),
        }
        let mut selected = Vec::new();
        for candidate in candidates {
            if total <= limit {
                break;
            }
            total = total.saturating_sub(candidate.bytes as u64);
            selected.push(candidate.id);
        }
        for id in selected {
            self.engine.forget_access(&id);
            if self.current_prop != 3 {
                self.write_props.insert(id.clone(), self.current_prop);
            } else if !self.write_props.is_empty() {
                self.write_props.remove(&id);
            }
            self.changes.insert(id, None);
        }
        (total > limit && deny_oom).then(oom)
    }
}

impl Connection {
    /// Queue-time memory gate matching Redis' pre-command eviction/OOM check
    /// while a client is inside MULTI.
    pub fn check_queue_oom(&mut self, _db: u8, op: &Op) -> Option<Reply> {
        if !self.engine.memory_enabled() {
            return None;
        }
        if self.engine.maxmemory_policy() != MemoryPolicy::NoEviction {
            self.engine.evict_if_needed();
        }
        (op.deny_oom() && self.engine.used.load(Ordering::Relaxed) > self.engine.maxmemory())
            .then(oom)
    }
}
