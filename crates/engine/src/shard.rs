//! Cache-line-isolated shard lock and cache-version counter.
use super::Store;
use std::{
    ops::{Deref, DerefMut},
    sync::RwLock,
};
#[repr(align(64))]
pub(crate) struct Shard {
    lock: RwLock<Store>,
}
impl Shard {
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
