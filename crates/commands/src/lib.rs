//! Semantic commands use borrowed inputs and explicit access sets.
use rr_kernel::{Key, UnixMillis};
use rr_keyspace::{View, WrongType};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access<'a> {
    Known(&'a [Key<'a>]),
    Global,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Condition {
    Always,
    Absent,
    Present,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expiration {
    Clear,
    Keep,
    At(UnixMillis),
}
pub struct Set<'a> {
    pub key: Key<'a>,
    pub data: &'a [u8],
    pub condition: Condition,
    pub ttl: Expiration,
}
pub enum Command<'a> {
    Get(Key<'a>),
    Set(Set<'a>),
    MultiGet(&'a [Key<'a>]),
}
impl Command<'_> {
    pub fn access(&self) -> Access<'_> {
        match self {
            Self::Get(k) => Access::Known(std::slice::from_ref(k)),
            Self::Set(s) => Access::Known(std::slice::from_ref(&s.key)),
            Self::MultiGet(keys) => Access::Known(keys),
        }
    }
}
pub fn get<'a>(
    store: &'a impl View,
    key: Key<'_>,
    time: UnixMillis,
) -> Result<Option<&'a [u8]>, WrongType> {
    store.read_string(key, time)
}
/// A script receives the active transaction's host, never a socket or raw database.
pub trait ScriptHost {
    type Output;
    type Error;
    fn invoke(&mut self, cmd: Command<'_>) -> Result<Self::Output, Self::Error>;
}
mod array;
mod blocking;
mod compat;
mod generic;
mod geo;
mod hash;
mod hll;
mod lcs;
mod list;
mod operation;
mod set;
mod set_expire;
mod stream;
mod string_extensions;
mod strings;
mod zset;
pub use blocking::{WaitAofSpec, WaitSpec, parse_wait_args, parse_waitaof_args};
pub use compat::requires_8_12;
pub use operation::*;
