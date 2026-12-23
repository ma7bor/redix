//! Borrowed fast paths for plain GET and unconditional SET.
use super::*;

pub type SharedBulk = Entry;
pub enum FastRead<'a> {
    Missing,
    String(&'a [u8]),
    SharedString(Arc<SharedBulk>),
    WrongType,
}
pub enum FastReadCold {
    Missing,
    SharedString(Arc<SharedBulk>),
    WrongType,
}
pub const READ_BLOCK: u8 = 1;
pub const WRITE_BLOCK: u8 = 2;

impl Engine {
    pub(crate) fn refresh_fast_blocked(&self) {
        use std::sync::atomic::Ordering::{AcqRel, Acquire};
        // Recompute on competing state transitions, so a stale refresh cannot
        // re-enable the borrowed write path after the AOF cut.
        let _ = self.hot.fast_blocked.fetch_update(AcqRel, Acquire, |_| {
            let mut bits = 0u8;
            let mem_on = self.memory_enabled();
            if (mem_on && self.maxmemory_policy().uses_access())
                || self.clock.enabled()
                || self.loading.load(std::sync::atomic::Ordering::Acquire)
            {
                bits |= READ_BLOCK;
            }
            if mem_on || self.journal.get().is_some() || self.feed.active() || self.is_replica() {
                bits |= WRITE_BLOCK;
            }
            if self.fast_modules.load(std::sync::atomic::Ordering::Relaxed) {
                bits |= READ_BLOCK | WRITE_BLOCK;
            }
            Some(bits)
        });
    }

    /// Permanently disable borrowed GET/SET handling once a module registers
    /// commands that need the module dispatcher.
    pub fn mark_modules_active(&self) {
        self.fast_modules
            .store(true, std::sync::atomic::Ordering::Release);
        self.hot.fast_blocked.fetch_or(
            READ_BLOCK | WRITE_BLOCK,
            std::sync::atomic::Ordering::Release,
        );
    }

    pub(crate) fn set_loading(&self, value: bool) {
        if value {
            self.hot
                .fast_blocked
                .fetch_or(READ_BLOCK, std::sync::atomic::Ordering::Release);
            self.loading
                .store(true, std::sync::atomic::Ordering::Release);
        } else {
            self.loading
                .store(false, std::sync::atomic::Ordering::Release);
            self.refresh_fast_blocked();
        }
    }

    pub(crate) fn mark_feed_active(&self) {
        self.hot
            .fast_blocked
            .fetch_or(WRITE_BLOCK, std::sync::atomic::Ordering::Release);
    }
}

#[cold]
#[inline(never)]
fn is_expired(engine: &Engine, deadline: i64) -> bool {
    deadline < engine.clock_view().now()
}

#[inline(always)]
fn dispatch_fast_lookup<'a, R>(
    engine: &Engine,
    lookup: rr_keyspace::FastLookup<'a>,
    on_string: impl FnOnce(&'a [u8]) -> R,
    on_cold: impl FnOnce(FastReadCold) -> R,
) -> R {
    match lookup {
        rr_keyspace::FastLookup::Missing => on_cold(FastReadCold::Missing),
        rr_keyspace::FastLookup::PlainInline(entry) => match &entry.data {
            rr_keyspace::Data::String(value) => on_string(value.as_slice()),
            _ => on_cold(FastReadCold::WrongType),
        },
        rr_keyspace::FastLookup::Inline(entry) => {
            if entry
                .deadline
                .is_some_and(|deadline| is_expired(engine, deadline))
            {
                on_cold(FastReadCold::Missing)
            } else {
                match &entry.data {
                    rr_keyspace::Data::String(value) => on_string(value.as_slice()),
                    _ => on_cold(FastReadCold::WrongType),
                }
            }
        }
        rr_keyspace::FastLookup::Shared(entry) => {
            if entry
                .deadline
                .is_some_and(|deadline| is_expired(engine, deadline))
            {
                on_cold(FastReadCold::Missing)
            } else {
                match &entry.data {
                    rr_keyspace::Data::String(value) => {
                        let bytes = value.as_slice();
                        if bytes.len() >= rr_kernel::SHARED_REPLY_MIN {
                            on_cold(FastReadCold::SharedString(entry.clone()))
                        } else {
                            on_string(bytes)
                        }
                    }
                    _ => on_cold(FastReadCold::WrongType),
                }
            }
        }
    }
}

impl Connection {
    #[inline(always)]
    pub fn fast_blocked(&self) -> u8 {
        self.engine
            .hot
            .fast_blocked
            .load(std::sync::atomic::Ordering::Acquire)
    }
    /// Borrowed, allocation-free read path for plain GET on the legacy
    /// in-memory configuration. Returns `None` without invoking `f` when the
    /// full overlay path is required (bounded clocks, loading).
    #[inline(always)]
    pub fn try_fast_get<R>(
        &self,
        db: u8,
        key: &[u8],
        f: impl FnOnce(FastRead<'_>) -> R,
    ) -> Option<R> {
        self.try_fast_get_with_seed(db, key, self.hash_seed, f)
    }
    #[inline(always)]
    pub fn hash_seed(&self) -> u64 {
        self.hash_seed
    }
    #[inline(always)]
    pub fn try_fast_get_with_seed<R>(
        &self,
        db: u8,
        key: &[u8],
        seed: u64,
        f: impl FnOnce(FastRead<'_>) -> R,
    ) -> Option<R> {
        if self.fast_blocked() & READ_BLOCK != 0 {
            return None;
        }
        let hash = rr_kernel::key_hash_with_seed(seed, db, key);
        let shards = &*self.engine.shards;
        let shard = owner_hash(hash, shards.len());
        let guard = shards[shard].read_guard();
        let read = dispatch_fast_lookup(
            &self.engine,
            guard.fast_get_hashed(db, key, hash),
            FastRead::String,
            |cold| match cold {
                FastReadCold::Missing => FastRead::Missing,
                FastReadCold::SharedString(entry) => FastRead::SharedString(entry),
                FastReadCold::WrongType => FastRead::WrongType,
            },
        );
        Some(f(read))
    }
    #[inline(always)]
    pub fn try_fast_get_with_seed_prechecked(
        &self,
        db: u8,
        key: &[u8],
        seed: u64,
        on_string: impl FnOnce(&[u8]),
    ) -> Option<FastReadCold> {
        let hash = rr_kernel::key_hash_with_seed(seed, db, key);
        let shards = &*self.engine.shards;
        let shard = owner_hash(hash, shards.len());
        let guard = shards[shard].read_guard();
        match guard.fast_get_hashed(db, key, hash) {
            rr_keyspace::FastLookup::Missing => Some(FastReadCold::Missing),
            rr_keyspace::FastLookup::PlainInline(entry) => match &entry.data {
                rr_keyspace::Data::String(value) => {
                    on_string(value.as_slice());
                    None
                }
                _ => Some(FastReadCold::WrongType),
            },
            rr_keyspace::FastLookup::Inline(entry) => {
                if entry
                    .deadline
                    .is_some_and(|deadline| is_expired(&self.engine, deadline))
                {
                    Some(FastReadCold::Missing)
                } else {
                    match &entry.data {
                        rr_keyspace::Data::String(value) => {
                            on_string(value.as_slice());
                            None
                        }
                        _ => Some(FastReadCold::WrongType),
                    }
                }
            }
            rr_keyspace::FastLookup::Shared(entry) => {
                if entry
                    .deadline
                    .is_some_and(|deadline| is_expired(&self.engine, deadline))
                {
                    Some(FastReadCold::Missing)
                } else {
                    match &entry.data {
                        rr_keyspace::Data::String(value) => {
                            let bytes = value.as_slice();
                            if bytes.len() >= rr_kernel::SHARED_REPLY_MIN {
                                Some(FastReadCold::SharedString(entry.clone()))
                            } else {
                                on_string(bytes);
                                None
                            }
                        }
                        _ => Some(FastReadCold::WrongType),
                    }
                }
            }
        }
    }
    /// Borrowed single-key overwrite for unconditional plain SET. Returns
    /// `false` without touching state when the full reserved/journal path is
    /// required.
    #[inline(always)]
    pub fn fast_set_string(&mut self, db: u8, key: &[u8], value: &[u8]) -> bool {
        let seed = self.hash_seed;
        self.fast_set_string_with_seed(db, key, value, seed)
    }
    #[inline(always)]
    pub fn fast_set_string_with_seed(
        &mut self,
        db: u8,
        key: &[u8],
        value: &[u8],
        seed: u64,
    ) -> bool {
        let engine = &self.engine;
        if engine
            .hot
            .fast_blocked
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
        {
            return false;
        }
        self.fast_set_string_with_seed_prechecked(db, key, value, seed)
    }
    #[inline(always)]
    pub fn fast_set_string_with_seed_prechecked(
        &mut self,
        db: u8,
        key: &[u8],
        value: &[u8],
        seed: u64,
    ) -> bool {
        let engine = &self.engine;
        let hash = rr_kernel::key_hash_with_seed(seed, db, key);
        let shards = &*engine.shards;
        let shard = owner_hash(hash, shards.len());
        let mut guard = shards[shard].write_guard();
        // Revalidate admission under the shard lock across persistence and feed cuts.
        if engine
            .hot
            .fast_blocked
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
        {
            return false;
        }
        guard.replace_string_hashed(db, key, value, hash);
        drop(guard);
        engine.notify_change_fast();
        true
    }
}
