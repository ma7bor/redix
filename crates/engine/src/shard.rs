//! Cache-line-isolated shard lock and store.
use super::Store;
use std::{
    ops::{Deref, DerefMut},
    sync::{RwLock, RwLockReadGuard, RwLockWriteGuard},
};
#[repr(align(128))]
pub(crate) struct Shard {
    lock: RwLock<Store>,
}
const _: () = assert!(std::mem::align_of::<Shard>() == 128);
const _: () = assert!(std::mem::size_of::<Shard>() == 128);

impl Shard {
    #[inline(always)]
    pub(crate) fn read_guard(&self) -> RwLockReadGuard<'_, Store> {
        self.lock.read().unwrap_or_else(|e| e.into_inner())
    }
    #[inline(always)]
    pub(crate) fn write_guard(&self) -> RwLockWriteGuard<'_, Store> {
        self.lock.write().unwrap_or_else(|e| e.into_inner())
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
