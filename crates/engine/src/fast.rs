//! Borrowed fast paths for plain GET and unconditional SET.
use super::*;

pub type SharedBulk = Entry;
pub enum FastRead<'a> {
    Missing,
    String(&'a [u8]),
    SharedString(Arc<SharedBulk>),
    WrongType,
}
pub(crate) const READ_BLOCK: u8 = 1;
pub(crate) const WRITE_BLOCK: u8 = 2;

impl Engine {
    pub(crate) fn refresh_fast_blocked(&self) {
        use std::sync::atomic::Ordering::{AcqRel, Acquire};
        // Recompute on competing state transitions, so a stale refresh cannot
        // re-enable the borrowed write path after the AOF cut.
        let _ = self.fast_blocked.fetch_update(AcqRel, Acquire, |_| {
            let mut bits = 0u8;
            if self.memory_enabled()
                || self.clock.enabled()
                || self.loading.load(std::sync::atomic::Ordering::Acquire)
            {
                bits |= READ_BLOCK;
            }
            if self.journal.get().is_some() || self.feed.active() {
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
        self.fast_blocked.fetch_or(
            READ_BLOCK | WRITE_BLOCK,
            std::sync::atomic::Ordering::Release,
        );
    }

    pub(crate) fn set_loading(&self, value: bool) {
        if value {
            self.fast_blocked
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
        self.fast_blocked
            .fetch_or(WRITE_BLOCK, std::sync::atomic::Ordering::Release);
    }
}

impl Connection {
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
        if self
            .engine
            .fast_blocked
            .load(std::sync::atomic::Ordering::Acquire)
            & READ_BLOCK
            != 0
        {
            return None;
        }
        let hash = rr_kernel::key_hash_with_seed(seed, db, key);
        let shard = owner_hash(hash, self.engine.shards.len());
        let guard = self.engine.shards[shard].read_short();
        let result = match guard.lookup_handle_hashed(db, key, hash) {
            None => FastRead::Missing,
            Some(handle) => {
                let entry = handle.entry();
                if entry
                    .deadline
                    .is_some_and(|deadline| deadline < self.engine.clock_view().now())
                {
                    FastRead::Missing
                } else {
                    match &entry.data {
                        rr_keyspace::Data::String(value) => {
                            let bytes = value.as_slice();
                            if bytes.len() >= rr_kernel::SHARED_REPLY_MIN {
                                FastRead::SharedString(handle.into_shared())
                            } else {
                                FastRead::String(bytes)
                            }
                        }
                        _ => FastRead::WrongType,
                    }
                }
            }
        };
        Some(f(result))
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
            .fast_blocked
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
            || engine.is_replica()
        {
            return false;
        }
        let hash = rr_kernel::key_hash_with_seed(seed, db, key);
        let shard = owner_hash(hash, engine.shards.len());
        let mut guard = engine.shards[shard].write_short();
        // Revalidate admission under the shard lock across persistence and feed cuts.
        if engine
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
