//! Visibility and invalidation are distinct from physical reclamation.
use rr_kernel::{Key, UnixMillis};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Observation {
    pub db_generation: u64,
    pub key_generation: u64,
    pub deadline: Option<UnixMillis>,
}
impl Observation {
    // Redis keyIsExpired uses a strict comparison against the command clock.
    pub fn expired(self, t: UnixMillis) -> bool {
        self.deadline.is_some_and(|x| t > x)
    }
    pub fn changed_since(self, prior: Self, registered: UnixMillis, now: UnixMillis) -> bool {
        self.db_generation != prior.db_generation
            || self.key_generation != prior.key_generation
            || (!prior.expired(registered) && prior.expired(now))
    }
}
/// Generations advance on logical changes, including create-delete cycles.
/// Physical removal of an already invisible key must not advance them again.
pub trait View {
    fn observe(&self, key: Key<'_>) -> Observation;
    fn read_string(&self, key: Key<'_>, time: UnixMillis) -> Result<Option<&[u8]>, WrongType>;
}
#[derive(Debug)]
pub struct WrongType;

mod bytes;
mod store;
pub use bytes::SmallBytes;
pub use store::*;
