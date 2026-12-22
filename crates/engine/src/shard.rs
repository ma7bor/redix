//! Cache-line-isolated shard lock and cache-version counter.
use super::Store;
use std::{
    ops::{Deref, DerefMut},
    sync::{RwLock, RwLockReadGuard, RwLockWriteGuard},
};
#[repr(align(64))]
pub(crate) struct Shard {
    lock: RwLock<Store>,
}
impl Shard {
    // The borrowed operations hold one lock for a short lookup or overwrite.
    // Keep queue management off their uncontended path. Fall back to the
    // ordinary blocking lock (including poison handling) after a bounded retry.
    #[inline(always)]
    pub(crate) fn read_short(&self) -> RwLockReadGuard<'_, Store> {
        self.try_read().unwrap_or_else(|_| self.read_contended())
    }
    #[cold]
    #[inline(never)]
    fn read_contended(&self) -> RwLockReadGuard<'_, Store> {
        for _ in 0..4 {
            std::hint::spin_loop();
            if let Ok(guard) = self.try_read() {
                return guard;
            }
        }
        self.read().unwrap()
    }
    #[inline(always)]
    pub(crate) fn write_short(&self) -> RwLockWriteGuard<'_, Store> {
        self.try_write().unwrap_or_else(|_| self.write_contended())
    }
    #[cold]
    #[inline(never)]
    fn write_contended(&self) -> RwLockWriteGuard<'_, Store> {
        for _ in 0..4 {
            std::hint::spin_loop();
            if let Ok(guard) = self.try_write() {
                return guard;
            }
        }
        self.write().unwrap()
    }
    pub(crate) fn new(store: Store) -> Self {
        Self {
            lock: RwLock::new(store),
        }
    }
}
impl Deref for Shard {
    type Target = RwLock<Store>;
    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.lock
    }
}
impl DerefMut for Shard {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.lock
    }
}
