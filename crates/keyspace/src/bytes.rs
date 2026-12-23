//! Compact byte string with inline storage for typical Redis values.
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{SeqAccess, Visitor},
};
use std::{
    borrow::Borrow,
    fmt,
    ops::{Deref, DerefMut},
};

const INLINE: usize = 64;

/// A byte string that keeps values up to `INLINE` bytes directly inline and
/// spills larger values to a `Vec<u8>`. Serialization matches `Vec<u8>`.
#[derive(Clone)]
pub enum SmallBytes {
    Inline { len: u8, data: [u8; INLINE] },
    Heap(Vec<u8>),
}

const _: () = assert!(std::mem::size_of::<SmallBytes>() == 72);

/// Copy fewer than `INLINE` bytes in fixed-size pieces, the last overlapping.
///
/// `memcpy` and vectorized loops use vector registers, whose first use after a
/// blocking read traps into the kernel on Intel macOS. See
/// `rr_kernel::extend_bytes`. Kept out of line so the 64-byte path stays small.
#[inline(never)]
fn copy_small(dst: &mut [u8; INLINE], src: &[u8]) {
    #[inline(always)]
    fn piece<const N: usize>(dst: &mut [u8; INLINE], src: &[u8], at: usize) {
        dst[at..at + N].copy_from_slice(&src[at..at + N]);
    }
    let len = src.len();
    if len >= 16 {
        piece::<16>(dst, src, 0);
        if len >= 32 {
            piece::<16>(dst, src, 16);
        }
        if len >= 48 {
            piece::<16>(dst, src, 32);
        }
        piece::<16>(dst, src, len - 16);
    } else if len >= 8 {
        piece::<8>(dst, src, 0);
        piece::<8>(dst, src, len - 8);
    } else {
        for (to, from) in dst.iter_mut().zip(src) {
            *to = *from;
        }
    }
}

impl Default for SmallBytes {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl SmallBytes {
    #[inline]
    pub const fn new() -> Self {
        Self::Inline {
            len: 0,
            data: [0; INLINE],
        }
    }
    #[inline]
    fn from_slice_inline(src: &[u8]) -> Self {
        let mut data = [0u8; INLINE];
        data[..src.len()].copy_from_slice(src);
        Self::Inline {
            len: src.len() as u8,
            data,
        }
    }
    #[inline]
    fn spill(&mut self) -> &mut Vec<u8> {
        if let Self::Inline { len, data } = self {
            let mut v = Vec::with_capacity((*len as usize).max(INLINE * 2));
            v.extend_from_slice(&data[..*len as usize]);
            *self = Self::Heap(v);
        }
        match self {
            Self::Heap(v) => v,
            Self::Inline { .. } => unreachable!(),
        }
    }
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { len, data } => &data[..*len as usize],
            Self::Heap(v) => v.as_slice(),
        }
    }
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        match self {
            Self::Inline { len, data } => &mut data[..*len as usize],
            Self::Heap(v) => v.as_mut_slice(),
        }
    }
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => *len as usize,
            Self::Heap(v) => v.len(),
        }
    }
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    #[inline]
    pub fn to_vec(&self) -> Vec<u8> {
        self.as_slice().to_vec()
    }
    #[inline]
    pub fn into_vec(self) -> Vec<u8> {
        match self {
            Self::Heap(v) => v,
            Self::Inline { len, data } => data[..len as usize].to_vec(),
        }
    }
    #[inline]
    pub fn clear(&mut self) {
        match self {
            Self::Inline { len, .. } => *len = 0,
            Self::Heap(v) => v.clear(),
        }
    }
    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        match self {
            Self::Inline { len, data } => {
                let need = *len as usize + additional;
                if need > INLINE {
                    let mut v = Vec::with_capacity(need);
                    v.extend_from_slice(&data[..*len as usize]);
                    *self = Self::Heap(v);
                }
            }
            Self::Heap(v) => v.reserve(additional),
        }
    }
    #[inline]
    pub fn push(&mut self, byte: u8) {
        match self {
            Self::Inline { len, data } if (*len as usize) < INLINE => {
                data[*len as usize] = byte;
                *len += 1;
            }
            _ => self.spill().push(byte),
        }
    }
    #[inline]
    pub fn pop(&mut self) -> Option<u8> {
        match self {
            Self::Inline { len, data } if *len > 0 => {
                *len -= 1;
                Some(data[*len as usize])
            }
            Self::Inline { .. } => None,
            Self::Heap(v) => v.pop(),
        }
    }
    #[inline]
    pub fn truncate(&mut self, len: usize) {
        match self {
            Self::Inline { len: n, .. } => {
                if len < *n as usize {
                    *n = len as u8;
                }
            }
            Self::Heap(v) => v.truncate(len),
        }
    }
    #[inline]
    pub fn resize(&mut self, new_len: usize, value: u8) {
        match self {
            Self::Inline { len, data } => {
                let old = *len as usize;
                if new_len <= INLINE {
                    if new_len > old {
                        data[old..new_len].fill(value);
                    }
                    *len = new_len as u8;
                } else {
                    let mut v = Vec::with_capacity(new_len);
                    v.extend_from_slice(&data[..old]);
                    v.resize(new_len, value);
                    *self = Self::Heap(v);
                }
            }
            Self::Heap(v) => v.resize(new_len, value),
        }
    }
    #[inline]
    pub fn extend_from_slice(&mut self, other: &[u8]) {
        if other.is_empty() {
            return;
        }
        match self {
            Self::Inline { len, data } => {
                let old = *len as usize;
                if old + other.len() <= INLINE {
                    data[old..old + other.len()].copy_from_slice(other);
                    *len = (old + other.len()) as u8;
                } else {
                    let mut v = Vec::with_capacity(old + other.len());
                    v.extend_from_slice(&data[..old]);
                    v.extend_from_slice(other);
                    *self = Self::Heap(v);
                }
            }
            Self::Heap(v) => v.extend_from_slice(other),
        }
    }
    #[inline(always)]
    pub fn overwrite(&mut self, value: &[u8]) {
        if let Self::Inline { len, data } = self {
            if let Ok(src) = <&[u8; INLINE]>::try_from(value) {
                data[0..16].copy_from_slice(&src[0..16]);
                data[16..32].copy_from_slice(&src[16..32]);
                data[32..48].copy_from_slice(&src[32..48]);
                data[48..64].copy_from_slice(&src[48..64]);
                *len = INLINE as u8;
                return;
            }
            if value.len() < INLINE {
                copy_small(data, value);
                *len = value.len() as u8;
                return;
            }
        }
        self.overwrite_cold(value);
    }
    #[cold]
    #[inline(never)]
    fn overwrite_cold(&mut self, value: &[u8]) {
        // Retain modest spill capacity for values fluctuating around INLINE.
        // Do not let a formerly large value pin its allocation indefinitely.
        if let Self::Heap(v) = self
            && v.capacity() <= value.len().saturating_mul(4).max(4 * INLINE)
        {
            v.clear();
            v.extend_from_slice(value);
        } else {
            *self = Self::from(value);
        }
    }
    #[inline]
    pub fn insert(&mut self, index: usize, value: u8) {
        let len = self.len();
        assert!(index <= len, "insertion index out of bounds");
        if len == INLINE {
            self.spill().insert(index, value);
            return;
        }
        match self {
            Self::Inline { len, data } => {
                data.copy_within(index..*len as usize, index + 1);
                data[index] = value;
                *len += 1;
            }
            Self::Heap(v) => v.insert(index, value),
        }
    }
    #[inline]
    pub fn remove(&mut self, index: usize) -> u8 {
        let len = self.len();
        assert!(index < len, "removal index out of bounds");
        match self {
            Self::Inline { len, data } => {
                let out = data[index];
                data.copy_within(index + 1..*len as usize, index);
                *len -= 1;
                out
            }
            Self::Heap(v) => v.remove(index),
        }
    }
}

impl Deref for SmallBytes {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}
impl DerefMut for SmallBytes {
    #[inline]
    fn deref_mut(&mut self) -> &mut [u8] {
        self.as_mut_slice()
    }
}
impl AsRef<[u8]> for SmallBytes {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}
impl Borrow<[u8]> for SmallBytes {
    #[inline]
    fn borrow(&self) -> &[u8] {
        self.as_slice()
    }
}
impl From<Vec<u8>> for SmallBytes {
    #[inline]
    fn from(value: Vec<u8>) -> Self {
        if value.len() <= INLINE {
            Self::from_slice_inline(&value)
        } else {
            Self::Heap(value)
        }
    }
}
impl From<&[u8]> for SmallBytes {
    #[inline]
    fn from(value: &[u8]) -> Self {
        if value.len() <= INLINE {
            Self::from_slice_inline(value)
        } else {
            Self::Heap(value.to_vec())
        }
    }
}
impl From<String> for SmallBytes {
    #[inline]
    fn from(value: String) -> Self {
        Self::from(value.into_bytes())
    }
}
impl From<&str> for SmallBytes {
    #[inline]
    fn from(value: &str) -> Self {
        Self::from(value.as_bytes())
    }
}
impl Extend<u8> for SmallBytes {
    #[inline]
    fn extend<T: IntoIterator<Item = u8>>(&mut self, iter: T) {
        let iter = iter.into_iter();
        self.reserve(iter.size_hint().0);
        for byte in iter {
            self.push(byte);
        }
    }
}
impl<'a> Extend<&'a u8> for SmallBytes {
    #[inline]
    fn extend<T: IntoIterator<Item = &'a u8>>(&mut self, iter: T) {
        let iter = iter.into_iter();
        self.reserve(iter.size_hint().0);
        for &byte in iter {
            self.push(byte);
        }
    }
}
impl PartialEq for SmallBytes {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}
impl Eq for SmallBytes {}
impl PartialEq<[u8]> for SmallBytes {
    #[inline]
    fn eq(&self, other: &[u8]) -> bool {
        self.as_slice() == other
    }
}
impl PartialEq<&[u8]> for SmallBytes {
    #[inline]
    fn eq(&self, other: &&[u8]) -> bool {
        self.as_slice() == *other
    }
}
impl PartialEq<Vec<u8>> for SmallBytes {
    #[inline]
    fn eq(&self, other: &Vec<u8>) -> bool {
        self.as_slice() == other.as_slice()
    }
}
impl<const N: usize> PartialEq<[u8; N]> for SmallBytes {
    #[inline]
    fn eq(&self, other: &[u8; N]) -> bool {
        self.as_slice() == other
    }
}
impl<const N: usize> PartialEq<&[u8; N]> for SmallBytes {
    #[inline]
    fn eq(&self, other: &&[u8; N]) -> bool {
        self.as_slice() == *other
    }
}
impl fmt::Debug for SmallBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_slice().fmt(f)
    }
}
impl Serialize for SmallBytes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.as_slice())
    }
}
struct SmallBytesVisitor;
impl<'de> Visitor<'de> for SmallBytesVisitor {
    type Value = SmallBytes;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a byte sequence")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut out = SmallBytes::new();
        while let Some(byte) = seq.next_element::<u8>()? {
            out.push(byte);
        }
        Ok(out)
    }
    fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
        Ok(SmallBytes::from(v))
    }
    fn visit_byte_buf<E: serde::de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
        Ok(SmallBytes::from(v))
    }
}
impl<'de> Deserialize<'de> for SmallBytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_bytes(SmallBytesVisitor)
    }
}

#[cfg(test)]
mod copy_tests {
    use super::*;

    #[test]
    fn overwrite_matches_the_source_at_every_inline_length() {
        let src: Vec<u8> = (1..=INLINE as u8).collect();
        for len in 0..=INLINE {
            let mut value = SmallBytes::from(&[0xff; INLINE][..]);
            value.overwrite(&src[..len]);
            assert_eq!(value.as_slice(), &src[..len]);
        }
    }
}
