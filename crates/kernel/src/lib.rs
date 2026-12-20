//! Only binary identifiers and strongly typed coordinates belong here.
mod compat;
mod truetime;
mod wait;
pub use compat::RedisCompat;
pub use truetime::{
    ClockError, ClockInterval, ClockState, LeapHandling, TimeBounds, TrueTime, TrueTimeConfig,
    monotonic_unix_ms,
};
pub use wait::wait_until;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key<'a> {
    pub db: u32,
    pub bytes: &'a [u8],
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Owner(pub u16);
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxId {
    pub epoch: u64,
    pub home: Owner,
    pub serial: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct UnixMillis(pub u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LogSequence(pub u64);

pub type Args = Vec<Vec<u8>>;
/// Payloads at or above this size are written with vectored I/O directly
/// from the immutable entry instead of copying into the reply buffer.
pub const SHARED_REPLY_MIN: usize = 16 * 1024;
#[derive(Debug, Clone, PartialEq)]
pub enum Reply {
    Simple(String),
    Status(&'static str),
    Error(String),
    Int(i64),
    Bulk(Vec<u8>),
    Null,
    Abort,
    Array(Vec<Self>),
    Map(Vec<Self>),
    Pairs(Vec<Self>),
    Set(Vec<Self>),
    Double(f64),
    Bool(bool),
    BigNumber(String),
    Verbatim(Vec<u8>, Vec<u8>),
    Attribute(Vec<Self>),
    Scored(Vec<Self>),
    Push(Vec<Self>),
    Multi(Vec<Self>),
}
impl Reply {
    pub fn err(msg: &str) -> Self {
        Self::Error(msg.into())
    }
    pub fn bulk(x: impl Into<Vec<u8>>) -> Self {
        Self::Bulk(x.into())
    }
    pub fn number(x: usize) -> Self {
        Self::Int(x as i64)
    }
}
pub const OK: Reply = Reply::Status("OK");
/// Fast, process-seeded key hash used for shard and page placement.
/// Dictionary collision resistance remains with the standard `HashMap` hasher.
#[inline(always)]
pub fn key_hash_seed() -> u64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    use std::sync::OnceLock;
    static SEED: OnceLock<u64> = OnceLock::new();
    *SEED.get_or_init(|| {
        let mut h = RandomState::new().build_hasher();
        h.write_u64(0x9e37_79b9_7f4a_7c15);
        h.finish()
    })
}
#[inline(always)]
pub fn key_hash(db: u8, key: &[u8]) -> u64 {
    key_hash_with_seed(key_hash_seed(), db, key)
}
#[inline(always)]
pub fn key_hash_with_seed(seed: u64, db: u8, key: &[u8]) -> u64 {
    let h = seed ^ (db as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (key.len() as u64);
    if key.len() == 16 {
        let (prefix, suffix) = key.split_at(8);
        let a = u64::from_le_bytes(prefix.try_into().unwrap());
        let b = u64::from_le_bytes(suffix.try_into().unwrap());
        let x = (a ^ h).wrapping_mul(0xa076_1d64_78bd_642f);
        let y = (b ^ h.rotate_left(17) ^ 0xe703_7ed1_a0b4_28db).wrapping_mul(0x8ebc_6af0_9c88_c6e3);
        let mut mix = x ^ y;
        mix ^= mix >> 32;
        let out = mix.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        return out ^ (out >> 29);
    }
    key_hash_generic(h, key)
}
#[inline(never)]
fn key_hash_generic(mut h: u64, key: &[u8]) -> u64 {
    let mut chunks = key.chunks_exact(8);
    for chunk in &mut chunks {
        let v = u64::from_le_bytes(chunk.try_into().unwrap());
        h = (h ^ v).wrapping_mul(0xa076_1d64_78bd_642f);
        h ^= h >> 32;
    }
    let mut t = 0u64;
    for &byte in chunks.remainder() {
        t = (t << 8) | byte as u64;
    }
    h = (h ^ t.wrapping_mul(0xe703_7ed1_a0b4_28db)).wrapping_mul(0x8ebc_6af0_9c88_c6e3);
    h ^= h >> 32;
    h = h.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    h ^ (h >> 29)
}

/// Append a small payload without a generic memcpy call on common 64-byte
/// values; larger payloads retain the optimized slice copy path.
#[inline(always)]
pub fn extend_bytes(dst: &mut Vec<u8>, src: &[u8]) {
    if src.len() == 64 {
        let part: [u8; 64] = match src.try_into() {
            Ok(part) => part,
            Err(_) => unreachable!(),
        };
        dst.extend_from_slice(&part);
    } else if src.len() <= 128 {
        let mut chunks = src.chunks_exact(16);
        for chunk in &mut chunks {
            let part: [u8; 16] = match chunk.try_into() {
                Ok(part) => part,
                Err(_) => unreachable!(),
            };
            dst.extend_from_slice(&part);
        }
        for &byte in chunks.remainder() {
            dst.push(byte);
        }
    } else {
        dst.extend_from_slice(src);
    }
}

pub fn integer(b: &[u8]) -> Option<i64> {
    let (neg, digits) = match b {
        [b'-', rest @ ..] => (true, rest),
        _ => (false, b),
    };
    if digits.is_empty()
        || (digits.len() > 1 && digits[0] == b'0')
        || (neg && digits == b"0")
        || !digits[0].is_ascii_digit()
    {
        return None;
    }
    let mut acc = 0u64;
    for &c in digits {
        if !c.is_ascii_digit() {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add((c - b'0') as u64)?;
    }
    if neg {
        if acc == 1u64 << 63 {
            Some(i64::MIN)
        } else if acc <= i64::MAX as u64 {
            Some(-(acc as i64))
        } else {
            None
        }
    } else if acc <= i64::MAX as u64 {
        Some(acc as i64)
    } else {
        None
    }
}
