use crate::SmallBytes;
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
};
pub type Bytes = Vec<u8>;
pub type Id = (u8, Bytes);
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Pending {
    pub consumer: Bytes,
    pub delivery_time: i64,
    pub delivery_count: u64,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConsumerState {
    pub seen_time: i64,
    pub active_time: i64,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConsumerGroup {
    pub last_id: StreamId,
    pub entries_read: u64,
    pub pending: BTreeMap<StreamId, Pending>,
    pub consumers: BTreeMap<Bytes, ConsumerState>,
}
fn default_idmp_duration() -> u64 {
    100
}
fn default_idmp_max_entries() -> u64 {
    100
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamData {
    pub entries: BTreeMap<StreamId, Vec<(Bytes, Bytes)>>,
    pub last_id: StreamId,
    pub max_deleted_id: StreamId,
    pub entries_added: u64,
    pub groups: BTreeMap<Bytes, ConsumerGroup>,
    #[serde(default = "default_idmp_duration")]
    pub idmp_duration: u64,
    #[serde(default = "default_idmp_max_entries")]
    pub idmp_max_entries: u64,
}
impl Default for StreamData {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            last_id: StreamId::default(),
            max_deleted_id: StreamId::default(),
            entries_added: 0,
            groups: BTreeMap::new(),
            idmp_duration: default_idmp_duration(),
            idmp_max_entries: default_idmp_max_entries(),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArrayData {
    pub count: u64,
    pub insert_idx: Option<u64>,
    pub elements: Vec<(u64, ArrayValue)>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ArrayValue {
    Str(Vec<u8>),
    SmallStr(Vec<u8>),
    Int(i64),
    Float(f64),
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Data {
    String(SmallBytes),
    List(VecDeque<Bytes>),
    Hash(BTreeMap<Bytes, Bytes>),
    Set(BTreeSet<Bytes>),
    Zset(BTreeMap<Bytes, f64>),
    Stream(Box<StreamData>),
    Array(ArrayData),
    Gcra(u64),
    Bitmap { byte_len: u64, payload: Vec<u8> },
    Module { id: u64, body: Vec<u8> },
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct EntryExtras {
    field_ttls: BTreeMap<Bytes, i64>,
    attrs: Vec<Vec<u8>>,
}
static EMPTY_TTLS: BTreeMap<Bytes, i64> = BTreeMap::new();
#[derive(Serialize)]
struct EntryWireRef<'a> {
    data: &'a Data,
    deadline: Option<i64>,
    field_ttls: &'a BTreeMap<Bytes, i64>,
    attrs: &'a [Vec<u8>],
}
#[derive(Deserialize)]
struct EntryWire {
    data: Data,
    deadline: Option<i64>,
    #[serde(default)]
    field_ttls: BTreeMap<Bytes, i64>,
    #[serde(default)]
    attrs: Vec<Vec<u8>>,
}
#[derive(Debug, Clone)]
pub struct Entry {
    pub data: Data,
    pub deadline: Option<i64>,
    extras: Option<Box<EntryExtras>>,
}
const _: () = assert!(std::mem::size_of::<Entry>() == 96);
impl Serialize for Entry {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let (field_ttls, attrs) = match self.extras.as_deref() {
            Some(ex) => (&ex.field_ttls, ex.attrs.as_slice()),
            None => (&EMPTY_TTLS, [].as_slice()),
        };
        EntryWireRef {
            data: &self.data,
            deadline: self.deadline,
            field_ttls,
            attrs,
        }
        .serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for Entry {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = EntryWire::deserialize(deserializer)?;
        Ok(Self::with_extras(
            wire.data,
            wire.deadline,
            wire.field_ttls,
            wire.attrs,
        ))
    }
}
impl Entry {
    pub fn new(data: Data) -> Self {
        Self {
            data,
            deadline: None,
            extras: None,
        }
    }
    pub fn with_deadline(data: Data, deadline: Option<i64>) -> Self {
        Self {
            data,
            deadline,
            extras: None,
        }
    }
    pub fn with_extras(
        data: Data,
        deadline: Option<i64>,
        field_ttls: BTreeMap<Bytes, i64>,
        attrs: Vec<Vec<u8>>,
    ) -> Self {
        let extras = if field_ttls.is_empty() && attrs.is_empty() {
            None
        } else {
            Some(Box::new(EntryExtras { field_ttls, attrs }))
        };
        Self {
            data,
            deadline,
            extras,
        }
    }
    fn maybe_free_extras(&mut self) {
        if self
            .extras
            .as_ref()
            .is_some_and(|ex| ex.field_ttls.is_empty() && ex.attrs.is_empty())
        {
            self.extras = None;
        }
    }
    #[inline]
    pub fn field_ttls(&self) -> &BTreeMap<Bytes, i64> {
        self.extras
            .as_ref()
            .map_or(&EMPTY_TTLS, |ex| &ex.field_ttls)
    }
    pub fn field_ttls_mut(&mut self) -> &mut BTreeMap<Bytes, i64> {
        &mut self.extras.get_or_insert_with(Default::default).field_ttls
    }
    #[inline]
    pub fn has_field_ttls(&self) -> bool {
        self.extras
            .as_ref()
            .is_some_and(|ex| !ex.field_ttls.is_empty())
    }
    /// Move the deadlines out while a command edits the collection. A missing
    /// metadata block stays unallocated for ordinary hash and set operations.
    pub fn take_field_ttls(&mut self) -> BTreeMap<Bytes, i64> {
        self.extras
            .as_mut()
            .map(|ex| std::mem::take(&mut ex.field_ttls))
            .unwrap_or_default()
    }
    pub fn set_field_ttls(&mut self, ttls: BTreeMap<Bytes, i64>) {
        if ttls.is_empty() {
            if let Some(ex) = self.extras.as_mut() {
                ex.field_ttls.clear();
            }
            self.maybe_free_extras();
        } else {
            self.extras.get_or_insert_with(Default::default).field_ttls = ttls;
        }
    }
    pub fn retain_field_ttls(&mut self, f: impl FnMut(&Bytes, &mut i64) -> bool) {
        if let Some(ex) = self.extras.as_mut() {
            ex.field_ttls.retain(f);
            self.maybe_free_extras();
        }
    }
    #[inline]
    pub fn attrs(&self) -> &[Vec<u8>] {
        self.extras.as_ref().map_or(&[], |ex| ex.attrs.as_slice())
    }
    pub fn attrs_mut(&mut self) -> &mut Vec<Vec<u8>> {
        &mut self.extras.get_or_insert_with(Default::default).attrs
    }
    #[inline]
    pub fn has_extras(&self) -> bool {
        self.extras
            .as_ref()
            .is_some_and(|ex| !ex.field_ttls.is_empty() || !ex.attrs.is_empty())
    }
    #[inline]
    pub fn clear_extras(&mut self) {
        self.extras = None;
    }
    pub fn alive(&self, now: i64) -> bool {
        self.deadline.is_none_or(|x| x >= now)
            && (!self.has_field_ttls()
                || !matches!(&self.data, Data::Set(m) if m.len() == self.field_ttls().len() && self.field_ttls().values().all(|x| *x < now)))
    }
}
pub struct Watch(Arc<AtomicBool>, Option<i64>);
impl Entry {
    #[inline]
    pub fn bytes(&self) -> &[u8] {
        match &self.data {
            Data::String(value) => value,
            _ => &[],
        }
    }
}
impl AsRef<[u8]> for Entry {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.bytes()
    }
}
impl Watch {
    pub fn dirty(&self, now: i64) -> bool {
        self.0.load(Ordering::Acquire) || self.1.is_some_and(|d| d < now)
    }
}
#[derive(Default)]
struct StoreCold {
    watches: HashMap<Id, Weak<AtomicBool>>,
    deadlines: BTreeSet<(i64, Id)>,
}

// Keep the only per-overwrite counter first so it shares the shard's cache
// line with the RwLock and table header; box cold watch/deadline collections
// so Store fits within 48 bytes and Shard stays exactly 64 bytes.
#[repr(C)]
#[derive(Default)]
pub struct Store {
    changes: u64,
    values: Page,
    cold: Option<Box<StoreCold>>,
}

const _: () = assert!(std::mem::offset_of!(Store, changes) == 0);
const _: () = assert!(std::mem::size_of::<Store>() <= 48);

impl Store {
    fn maybe_free_cold(&mut self) {
        if self
            .cold
            .as_ref()
            .is_some_and(|c| c.watches.is_empty() && c.deadlines.is_empty())
        {
            self.cold = None;
        }
    }
    /// Count committed changes locally under the existing shard write guard.
    #[inline]
    pub fn changes(&self) -> u64 {
        self.changes
    }
    pub fn reset_changes(&mut self) {
        self.changes = 0;
    }
    pub fn image(&self) -> Image {
        Image {
            table: Arc::new(self.values.clone()),
        }
    }
    pub fn iter(&self) -> impl Iterator<Item = ((u8, &[u8]), &Entry)> {
        self.values.iter()
    }
    pub fn watch(&mut self, k: Id, t: i64) -> Watch {
        let deadline = self.get(&k, t).and_then(|x| x.deadline);
        let cold = self.cold.get_or_insert_with(Default::default);
        let slot = cold.watches.entry(k).or_default();
        let flag = slot.upgrade().unwrap_or_else(|| {
            let a = Arc::new(AtomicBool::new(false));
            *slot = Arc::downgrade(&a);
            a
        });
        Watch(flag, deadline)
    }
    /// Remove expired keys and return the approximate bytes reclaimed.
    pub fn sweep(&mut self, t: i64) -> u64 {
        let Some(cold) = self.cold.as_mut() else {
            return 0;
        };
        let mut removed = 0u64;
        while let Some((d, k)) = cold.deadlines.pop_first() {
            if d >= t {
                cold.deadlines.insert((d, k));
                break;
            }
            let hash = rr_kernel::key_hash(k.0, &k.1);
            if let Some(slot) = self.values.remove_owned(&k, hash) {
                self.changes = self.changes.wrapping_add(1);
                removed = removed.saturating_add(entry_bytes(&k.1, slot.entry()) as u64);
            }
        }
        if removed > 0 {
            self.maybe_free_cold();
        }
        removed
    }
    pub fn keys(&self, db: Option<u8>, t: i64) -> Vec<Id> {
        self.values
            .iter()
            .filter(|((d, _), v)| db.is_none_or(|x| x == *d) && v.alive(t))
            .map(|((d, k), _)| (d, k.to_vec()))
            .collect()
    }
    pub fn raw_keys(&self, db: Option<u8>) -> Vec<Id> {
        self.values
            .iter()
            .filter(|((d, _), _)| db.is_none_or(|x| x == *d))
            .map(|((d, k), _)| (d, k.to_vec()))
            .collect()
    }
    pub fn get(&self, k: &Id, t: i64) -> Option<&Entry> {
        let hash = rr_kernel::key_hash(k.0, &k.1);
        self.lookup_hashed(k.0, &k.1, hash).filter(|x| x.alive(t))
    }
    pub fn raw_get(&self, k: &Id) -> Option<&Entry> {
        let hash = rr_kernel::key_hash(k.0, &k.1);
        self.lookup_hashed(k.0, &k.1, hash)
    }
    pub fn lookup(&self, db: u8, key: &[u8]) -> Option<&Entry> {
        let hash = rr_kernel::key_hash(db, key);
        self.lookup_hashed(db, key, hash)
    }
    #[inline(always)]
    pub fn lookup_hashed(&self, db: u8, key: &[u8], hash: u64) -> Option<&Entry> {
        self.values.get_borrowed(db, key, hash)
    }
    pub fn get_hashed(&self, db: u8, key: &[u8], hash: u64, t: i64) -> Option<&Entry> {
        self.lookup_hashed(db, key, hash).filter(|x| x.alive(t))
    }
    #[inline]
    pub fn shared_hashed(&self, db: u8, key: &[u8], hash: u64) -> Option<Arc<Entry>> {
        self.values
            .lookup_handle(db, key, hash)
            .map(EntryLookup::into_shared)
    }
    #[inline(always)]
    pub fn lookup_handle_hashed(&self, db: u8, key: &[u8], hash: u64) -> Option<EntryLookup<'_>> {
        self.values.lookup_handle(db, key, hash)
    }
    #[inline(always)]
    pub fn fast_get_hashed(&self, db: u8, key: &[u8], hash: u64) -> FastLookup<'_> {
        self.values.fast_lookup(db, key, hash)
    }
    pub fn has_deadlines(&self) -> bool {
        self.values
            .iter()
            .any(|(_, e)| e.deadline.is_some() || e.has_field_ttls())
    }
    pub fn needs_sweep(&self) -> bool {
        self.cold.as_ref().is_some_and(|c| !c.deadlines.is_empty())
    }
    fn touch(&mut self, db: u8, key: &[u8]) {
        self.changes = self.changes.wrapping_add(1);
        if let Some(cold) = self.cold.as_mut()
            && !cold.watches.is_empty()
            && let Some(a) = cold
                .watches
                .remove(&(db, key.to_vec()))
                .and_then(|w| w.upgrade())
        {
            a.store(true, Ordering::Release);
        }
    }
    /// Borrow a live value for an in-place change and count that change.
    ///
    /// Returns `None` for small strings, which are cheap to replace, and for
    /// entries with per-field state. A value still shared with a snapshot or an
    /// unsent reply is copied first, so those keep the version they captured.
    pub fn edit(&mut self, db: u8, key: &[u8]) -> Option<&mut Data> {
        let hash = rr_kernel::key_hash(db, key);
        let pos = self.values.find(db, key, hash)?;
        self.values.slot_mut(pos).shared_mut()?;
        self.touch(db, key);
        self.maybe_free_cold();
        let entry = self.values.slot_mut(pos).shared_mut()?;
        Some(&mut Arc::make_mut(entry).data)
    }
    /// Change only the deadline of a live value, under the rules of [`Self::edit`].
    pub fn edit_deadline(&mut self, db: u8, key: &[u8], deadline: Option<i64>) -> bool {
        let hash = rr_kernel::key_hash(db, key);
        let Some(pos) = self.values.find(db, key, hash) else {
            return false;
        };
        let Some(entry) = self.values.slot_mut(pos).shared_mut() else {
            return false;
        };
        let old = std::mem::replace(&mut Arc::make_mut(entry).deadline, deadline);
        self.touch(db, key);
        if old.is_some() || deadline.is_some() {
            let cold = self.cold.get_or_insert_with(Default::default);
            if let Some(d) = old {
                cold.deadlines.remove(&(d, (db, key.to_vec())));
            }
            if let Some(d) = deadline {
                cold.deadlines.insert((d, (db, key.to_vec())));
            }
        }
        self.maybe_free_cold();
        true
    }
    pub fn replace(&mut self, k: Id, v: Option<Entry>) {
        if let Some(cold) = self.cold.as_mut()
            && let Some(a) = cold.watches.remove(&k).and_then(|w| w.upgrade())
        {
            a.store(true, Ordering::Release);
        }
        let hash = rr_kernel::key_hash(k.0, &k.1);
        match v {
            Some(x) => {
                self.changes = self.changes.wrapping_add(1);
                let new_deadline = x.deadline;
                if let Some(pos) = self.values.find(k.0, &k.1, hash) {
                    let slot = self.values.slot_mut(pos);
                    if let Some(d) = slot.entry().deadline
                        && let Some(cold) = self.cold.as_mut()
                    {
                        cold.deadlines.remove(&(d, k.clone()));
                    }
                    slot.replace(x);
                    if let Some(d) = new_deadline {
                        self.cold
                            .get_or_insert_with(Default::default)
                            .deadlines
                            .insert((d, k));
                    }
                } else {
                    if let Some(d) = new_deadline {
                        self.cold
                            .get_or_insert_with(Default::default)
                            .deadlines
                            .insert((d, k.clone()));
                    }
                    self.values.insert_new(k.0, Cow::Owned(k.1), x, hash);
                }
            }
            None => {
                if let Some(old) = self.values.remove_owned(&k, hash) {
                    self.changes = self.changes.wrapping_add(1);
                    if let Some(d) = old.entry().deadline
                        && let Some(cold) = self.cold.as_mut()
                    {
                        cold.deadlines.remove(&(d, k));
                    }
                }
            }
        }
        self.maybe_free_cold();
    }
    #[inline(always)]
    pub fn replace_string_hashed(&mut self, db: u8, key: &[u8], value: &[u8], hash: u64) {
        self.changes = self.changes.wrapping_add(1);
        if self.cold.is_none()
            && value.len() < rr_kernel::SHARED_REPLY_MIN
            && let Some(slot) = self.values.find_slot_mut(db, key, hash)
            && let Some(existing) = slot.plain_string_mut()
        {
            existing.overwrite(value);
            return;
        }
        self.replace_string_hashed_slow(db, key, value, hash);
    }
    #[cold]
    #[inline(never)]
    fn replace_string_hashed_slow(&mut self, db: u8, key: &[u8], value: &[u8], hash: u64) {
        if let Some(cold) = self.cold.as_mut()
            && !cold.watches.is_empty()
        {
            let owned = (db, key.to_vec());
            if let Some(a) = cold.watches.remove(&owned).and_then(|w| w.upgrade()) {
                a.store(true, Ordering::Release);
            }
        }
        if let Some(pos) = self.values.find(db, key, hash) {
            let slot = self.values.slot_mut(pos);
            let old_deadline = slot.entry().deadline;
            if let Some(d) = old_deadline
                && let Some(cold) = self.cold.as_mut()
            {
                cold.deadlines.remove(&(d, (db, key.to_vec())));
            }
            if value.len() < rr_kernel::SHARED_REPLY_MIN && slot.reset_string(value) {
                self.maybe_free_cold();
                return;
            }
            slot.replace(Entry::new(Data::String(SmallBytes::from(value))));
        } else {
            self.values.insert_new(
                db,
                Cow::Borrowed(key),
                Entry::new(Data::String(SmallBytes::from(value))),
                hash,
            );
        }
        self.maybe_free_cold();
    }
    pub fn replace_string_fast(&mut self, db: u8, key: &[u8], value: &[u8]) {
        let hash = rr_kernel::key_hash(db, key);
        self.replace_string_hashed(db, key, value, hash);
    }
    pub fn prune(&mut self, k: &Id) {
        if let Some(cold) = self.cold.as_mut()
            && cold.watches.get(k).is_some_and(|w| w.strong_count() == 0)
        {
            cold.watches.remove(k);
        }
        self.maybe_free_cold();
    }
}

pub enum FastLookup<'a> {
    Missing,
    PlainInline(&'a Entry),
    Inline(&'a Entry),
    Shared(&'a Arc<Entry>),
}

pub enum EntryLookup<'a> {
    Inline(&'a Entry),
    Shared(&'a Arc<Entry>),
}
impl<'a> EntryLookup<'a> {
    #[inline]
    pub fn entry(&self) -> &'a Entry {
        match self {
            Self::Inline(entry) => entry,
            Self::Shared(entry) => entry,
        }
    }
    #[cold]
    #[inline(never)]
    pub fn into_shared(self) -> Arc<Entry> {
        match self {
            Self::Shared(entry) => entry.clone(),
            Self::Inline(entry) => Arc::new(entry.clone()),
        }
    }
}
// Keep two slots per 64 bytes. A single discriminant records key storage
// and value ownership, leaving room for a short key next to the pointer.
const SHORT_KEY: usize = 20;
#[derive(Clone)]
struct ShortKey {
    len: u8,
    bytes: [u8; SHORT_KEY],
}
impl ShortKey {
    fn new(key: &[u8]) -> Self {
        let mut bytes = [0; SHORT_KEY];
        bytes[..key.len()].copy_from_slice(key);
        Self {
            len: key.len() as u8,
            bytes,
        }
    }
    #[inline(always)]
    fn as_slice(&self) -> &[u8] {
        &self.bytes[..self.len as usize]
    }
    #[inline(always)]
    fn matches(&self, key: &[u8]) -> bool {
        key_eq(self.as_slice(), key)
    }
}

/// Compare keys one 64-bit word at a time.
///
/// Array and slice equality compile to SSE instructions or a `memcmp` call.
/// macOS on Intel restores vector state lazily, so the first vector
/// instruction after a blocking read traps into the kernel. That costs about
/// 0.4us per wakeup, more than the rest of a small request batch's lookups.
#[inline(always)]
fn key_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let word = |s: &[u8; 8]| u64::from_ne_bytes(*s);
    if let (Some((a0, a1)), Some((b0, b1))) = (
        a.first_chunk::<8>().zip(a.last_chunk::<8>()),
        b.first_chunk::<8>().zip(b.last_chunk::<8>()),
    ) && a.len() <= 16
    {
        // The two words overlap for lengths 8 through 15.
        return word(a0) == word(b0) && word(a1) == word(b1);
    }
    let mut ac = a.chunks_exact(8);
    let mut bc = b.chunks_exact(8);
    for (x, y) in ac.by_ref().zip(bc.by_ref()) {
        if x.first_chunk().map(word) != y.first_chunk().map(word) {
            return false;
        }
    }
    ac.remainder()
        .iter()
        .zip(bc.remainder())
        .all(|(x, y)| x == y)
}

#[derive(Clone)]
#[repr(u8, align(32))]
enum Slot {
    Empty,
    Deleted,
    Inline {
        db: u8,
        plain: bool,
        key: ShortKey,
        entry: Box<Entry>,
    },
    LongInline {
        db: u8,
        plain: bool,
        key: Box<[u8]>,
        entry: Box<Entry>,
    },
    Shared {
        db: u8,
        key: ShortKey,
        entry: Arc<Entry>,
    },
    LongShared {
        db: u8,
        key: Box<[u8]>,
        entry: Arc<Entry>,
    },
}
const _: () = assert!(std::mem::size_of::<Slot>() == 32);

impl Slot {
    fn new(db: u8, key: Cow<'_, [u8]>, value: Entry) -> Self {
        let plain = value.deadline.is_none() && !value.has_extras();
        let inline = Self::inline(&value);
        if key.len() <= SHORT_KEY {
            let key = ShortKey::new(&key);
            if inline {
                Self::Inline {
                    db,
                    plain,
                    key,
                    entry: Box::new(value),
                }
            } else {
                Self::Shared {
                    db,
                    key,
                    entry: Arc::new(value),
                }
            }
        } else {
            let key = key.into_owned().into_boxed_slice();
            if inline {
                Self::LongInline {
                    db,
                    plain,
                    key,
                    entry: Box::new(value),
                }
            } else {
                Self::LongShared {
                    db,
                    key,
                    entry: Arc::new(value),
                }
            }
        }
    }

    #[inline]
    fn inline(entry: &Entry) -> bool {
        matches!(&entry.data, Data::String(value) if value.len() < rr_kernel::SHARED_REPLY_MIN)
    }

    #[inline(always)]
    fn id(&self) -> Option<(u8, &[u8])> {
        match self {
            Self::Inline { db, key, .. } | Self::Shared { db, key, .. } => {
                Some((*db, key.as_slice()))
            }
            Self::LongInline { db, key, .. } | Self::LongShared { db, key, .. } => Some((*db, key)),
            Self::Empty | Self::Deleted => None,
        }
    }

    #[inline(always)]
    fn entry(&self) -> &Entry {
        match self {
            Self::Inline { entry, .. } | Self::LongInline { entry, .. } => entry,
            Self::Shared { entry, .. } | Self::LongShared { entry, .. } => entry,
            Self::Empty | Self::Deleted => unreachable!(),
        }
    }

    #[inline(always)]
    fn plain_string_mut(&mut self) -> Option<&mut SmallBytes> {
        match self {
            Self::Inline {
                plain: true, entry, ..
            }
            | Self::LongInline {
                plain: true, entry, ..
            } => {
                let Data::String(bytes) = &mut entry.data else {
                    unreachable!()
                };
                Some(bytes)
            }
            _ => None,
        }
    }

    /// The shared entry behind this slot, unless it carries per-field state.
    fn shared_mut(&mut self) -> Option<&mut Arc<Entry>> {
        match self {
            Self::Shared { entry, .. } | Self::LongShared { entry, .. } if !entry.has_extras() => {
                Some(entry)
            }
            _ => None,
        }
    }

    fn reset_string(&mut self, value: &[u8]) -> bool {
        match self {
            Self::Inline { entry, plain, .. } | Self::LongInline { entry, plain, .. } => {
                let Data::String(bytes) = &mut entry.data else {
                    unreachable!()
                };
                bytes.overwrite(value);
                entry.deadline = None;
                entry.clear_extras();
                *plain = true;
                true
            }
            _ => false,
        }
    }

    fn replace(&mut self, value: Entry) {
        let inline = Self::inline(&value);
        let plain = value.deadline.is_none() && !value.has_extras();
        match self {
            Self::Inline {
                entry, plain: flag, ..
            }
            | Self::LongInline {
                entry, plain: flag, ..
            } if inline => {
                *flag = plain;
                **entry = value;
                return;
            }
            Self::Shared { entry, .. } | Self::LongShared { entry, .. } if !inline => {
                if let Some(current) = Arc::get_mut(entry) {
                    *current = value;
                } else {
                    *entry = Arc::new(value);
                }
                return;
            }
            _ => {}
        }
        // Move the key, including any heap allocation, across ownership changes.
        *self = match std::mem::replace(self, Self::Empty) {
            Self::Inline { db, key, .. } => Self::Shared {
                db,
                key,
                entry: Arc::new(value),
            },
            Self::LongInline { db, key, .. } => Self::LongShared {
                db,
                key,
                entry: Arc::new(value),
            },
            Self::Shared { db, key, .. } => Self::Inline {
                db,
                key,
                plain,
                entry: Box::new(value),
            },
            Self::LongShared { db, key, .. } => Self::LongInline {
                db,
                key,
                plain,
                entry: Box::new(value),
            },
            Self::Empty | Self::Deleted => unreachable!(),
        };
    }
}

const PAGE_MIN: usize = 8;
#[derive(Clone, Default)]
pub(crate) struct Page {
    cells: Vec<Slot>,
    len: u32,
    tombstones: u32,
}
impl Page {
    #[inline(always)]
    fn find(&self, db: u8, key: &[u8], hash: u64) -> Option<usize> {
        if self.cells.is_empty() {
            return None;
        }
        let mask = self.cells.len() - 1;
        let mut i = (hash >> 32) as usize & mask;
        loop {
            let slot = &self.cells[i];
            match slot {
                Slot::Empty => return None,
                Slot::Deleted => {}
                Slot::Inline { db: d, key: k, .. } | Slot::Shared { db: d, key: k, .. } => {
                    if *d == db && k.matches(key) {
                        return Some(i);
                    }
                }
                Slot::LongInline { db: d, key: k, .. } | Slot::LongShared { db: d, key: k, .. } => {
                    if *d == db && key_eq(k, key) {
                        return Some(i);
                    }
                }
            }
            i = (i + 1) & mask;
        }
    }
    #[inline(always)]
    fn find_slot_mut(&mut self, db: u8, key: &[u8], hash: u64) -> Option<&mut Slot> {
        let pos = self.find(db, key, hash)?;
        Some(&mut self.cells[pos])
    }
    #[inline]
    fn get_borrowed(&self, db: u8, key: &[u8], hash: u64) -> Option<&Entry> {
        let pos = self.find(db, key, hash)?;
        Some(self.cells[pos].entry())
    }
    #[inline(always)]
    fn fast_lookup(&self, db: u8, key: &[u8], hash: u64) -> FastLookup<'_> {
        let Some(pos) = self.find(db, key, hash) else {
            return FastLookup::Missing;
        };
        match &self.cells[pos] {
            Slot::Inline { plain, entry, .. } | Slot::LongInline { plain, entry, .. } => {
                if *plain {
                    FastLookup::PlainInline(entry)
                } else {
                    FastLookup::Inline(entry)
                }
            }
            Slot::Shared { entry, .. } | Slot::LongShared { entry, .. } => {
                FastLookup::Shared(entry)
            }
            Slot::Empty | Slot::Deleted => unreachable!(),
        }
    }
    #[inline(always)]
    fn lookup_handle(&self, db: u8, key: &[u8], hash: u64) -> Option<EntryLookup<'_>> {
        match self.fast_lookup(db, key, hash) {
            FastLookup::Missing => None,
            FastLookup::PlainInline(e) | FastLookup::Inline(e) => Some(EntryLookup::Inline(e)),
            FastLookup::Shared(e) => Some(EntryLookup::Shared(e)),
        }
    }
    #[inline]
    fn slot_mut(&mut self, pos: usize) -> &mut Slot {
        &mut self.cells[pos]
    }
    fn grow(&mut self, capacity: usize) {
        let capacity = capacity.max(PAGE_MIN).next_power_of_two();
        let old = std::mem::replace(&mut self.cells, vec![Slot::Empty; capacity]);
        self.len = 0;
        self.tombstones = 0;
        for slot in old {
            if let Some((db, key)) = slot.id() {
                let hash = rr_kernel::key_hash(db, key);
                self.insert_no_grow(slot, hash);
            }
        }
    }
    fn insert_no_grow(&mut self, slot: Slot, hash: u64) {
        let mask = self.cells.len() - 1;
        let mut i = (hash >> 32) as usize & mask;
        loop {
            match self.cells[i] {
                Slot::Empty => break,
                Slot::Deleted => {
                    self.tombstones -= 1;
                    break;
                }
                _ => i = (i + 1) & mask,
            }
        }
        self.cells[i] = slot;
        self.len += 1;
    }
    fn ensure_capacity(&mut self) {
        if self.cells.is_empty() {
            self.grow(PAGE_MIN);
            return;
        }
        let used = self.len as usize + self.tombstones as usize + 1;
        if used * 4 >= self.cells.len() * 3 {
            let target = if (self.len as usize) * 2 >= self.cells.len() {
                self.cells.len() * 2
            } else {
                self.cells.len()
            };
            self.grow(target);
        }
    }
    fn insert_new(&mut self, db: u8, key: Cow<'_, [u8]>, value: Entry, hash: u64) {
        self.ensure_capacity();
        self.insert_no_grow(Slot::new(db, key, value), hash);
    }
    fn remove_owned(&mut self, id: &Id, hash: u64) -> Option<Slot> {
        let pos = self.find(id.0, &id.1, hash)?;
        let prev = std::mem::replace(&mut self.cells[pos], Slot::Deleted);
        self.len -= 1;
        self.tombstones += 1;
        // Retire a drained table after a bulk delete or expiry sweep. Keep
        // the minimum page for repeated insert/delete of individual keys.
        if self.len == 0 && self.cells.len() > PAGE_MIN {
            *self = Self::default();
        }
        Some(prev)
    }
    fn iter(&self) -> impl Iterator<Item = ((u8, &[u8]), &Entry)> {
        self.cells
            .iter()
            .filter_map(|slot| Some((slot.id()?, slot.entry())))
    }
}

#[derive(Clone, Default)]
pub struct Image {
    table: Arc<Page>,
}
impl Image {
    pub fn iter(&self) -> impl Iterator<Item = ((u8, &[u8]), &Entry)> {
        self.table.iter()
    }
}

/// Approximate allocator footprint of one value. Shared by `MEMORY USAGE`
/// and `INFO used_memory` so the two figures always agree.
pub fn data_bytes(d: &Data) -> usize {
    match d {
        Data::String(b) => b.len(),
        Data::List(l) => l.iter().map(|x| x.len() + 16).sum(),
        Data::Set(s) => s.iter().map(|x| x.len() + 32).sum(),
        Data::Hash(h) => h.iter().map(|(k, v)| k.len() + v.len() + 48).sum(),
        Data::Zset(z) => z.keys().map(|k| k.len() + 48).sum(),
        Data::Stream(st) => {
            st.entries
                .values()
                .map(|fields| {
                    fields
                        .iter()
                        .map(|(a, b)| a.len() + b.len() + 16)
                        .sum::<usize>()
                        + 32
                })
                .sum::<usize>()
                + 64
        }
        Data::Array(a) => a.elements.len() * 24 + 64,
        Data::Gcra(_) => 32,
        Data::Bitmap { payload, .. } => payload.len() + 32,
        Data::Module { body, .. } => body.len() + 48,
    }
}

/// Account key, entry, and expiry metadata for one stored value.
pub fn entry_bytes(key: &[u8], entry: &Entry) -> usize {
    data_bytes(&entry.data)
        + key.len()
        + 64
        + entry
            .field_ttls()
            .keys()
            .map(|f| f.len() + 24)
            .sum::<usize>()
        + entry.attrs().len() * 24
}

#[cfg(test)]
mod page_tests {
    use super::*;

    #[test]
    fn deleting_a_full_cluster_releases_the_table() {
        let mut page = Page::default();
        page.grow(128);
        // Force collisions and wrap around the end of the page.
        let hash = 127u64 << 32;
        for i in 0..64u8 {
            page.insert_new(
                0,
                Cow::Borrowed(&[i]),
                Entry::new(Data::Gcra(i as u64)),
                hash,
            );
        }
        for i in 0..64u8 {
            assert!(page.remove_owned(&(0, vec![i]), hash).is_some());
            assert!(page.find(0, &[i], hash).is_none());
        }
        assert_eq!(page.cells.capacity(), 0);
        assert_eq!(page.tombstones, 0);
    }

    #[test]
    fn key_eq_matches_slice_equality_at_every_length_and_position() {
        for len in 0..=40usize {
            let a: Vec<u8> = (0..len as u8).collect();
            assert!(key_eq(&a, &a.clone()));
            for i in 0..len {
                let mut b = a.clone();
                b[i] ^= 0x80;
                assert!(!key_eq(&a, &b), "len {len}, byte {i}");
            }
            let mut longer = a.clone();
            longer.push(0);
            assert!(!key_eq(&a, &longer));
        }
    }
}
