use crate::SmallBytes;
use serde::{Deserialize, Serialize};
use std::{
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
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entry {
    pub data: Data,
    pub deadline: Option<i64>,
    #[serde(default)]
    pub field_ttls: BTreeMap<Bytes, i64>,
    #[serde(default)]
    pub attrs: Vec<Vec<u8>>,
}
impl Entry {
    pub fn new(data: Data) -> Self {
        Self {
            data,
            deadline: None,
            field_ttls: BTreeMap::new(),
            attrs: Vec::new(),
        }
    }
    pub fn with_deadline(data: Data, deadline: Option<i64>) -> Self {
        Self {
            data,
            deadline,
            field_ttls: BTreeMap::new(),
            attrs: Vec::new(),
        }
    }
    pub fn alive(&self, now: i64) -> bool {
        self.deadline.is_none_or(|x| x >= now)
            && (self.field_ttls.is_empty()
                || !matches!(&self.data,Data::Set(m) if m.len()==self.field_ttls.len() && self.field_ttls.values().all(|x|*x<now)))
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
// so Store fits in a single 64-byte line and Shard stays exactly 128 bytes.
#[repr(C)]
#[derive(Default)]
pub struct Store {
    changes: u64,
    values: Page,
    cold: Option<Box<StoreCold>>,
}

const _: () = assert!(std::mem::offset_of!(Store, changes) == 0);
const _: () = assert!(std::mem::size_of::<Store>() <= 64);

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
    pub fn iter(&self) -> impl Iterator<Item = (&Id, &Entry)> {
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
            if let Some(entry) = self.values.remove_owned(&k, hash) {
                self.changes = self.changes.wrapping_add(1);
                removed = removed.saturating_add(entry_bytes(&k.1, entry.as_ref()) as u64);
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
            .filter(|(k, v)| db.is_none_or(|d| d == k.0) && v.alive(t))
            .map(|(k, _)| k.clone())
            .collect()
    }
    pub fn raw_keys(&self, db: Option<u8>) -> Vec<Id> {
        self.values
            .iter()
            .filter(|(k, _)| db.is_none_or(|d| d == k.0))
            .map(|(k, _)| k.clone())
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
            .any(|(_, e)| e.deadline.is_some() || !e.field_ttls.is_empty())
    }
    pub fn needs_sweep(&self) -> bool {
        self.cold.as_ref().is_some_and(|c| !c.deadlines.is_empty())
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
                    if let Some(d) = slot.entry.as_ref().deadline
                        && let Some(cold) = self.cold.as_mut()
                    {
                        cold.deadlines.remove(&(d, k.clone()));
                    }
                    slot.entry.replace(x);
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
                    self.values.insert_new_owned(k, EntryRef::new(x), hash);
                }
            }
            None => {
                if let Some(old) = self.values.remove_owned(&k, hash) {
                    self.changes = self.changes.wrapping_add(1);
                    if let Some(d) = old.as_ref().deadline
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
            && let EntryRef::Inline { plain: true, entry } = &mut slot.entry
            && let Data::String(existing) = &mut entry.data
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
            let old_deadline = slot.entry.as_ref().deadline;
            if let Some(d) = old_deadline
                && let Some(cold) = self.cold.as_mut()
            {
                cold.deadlines.remove(&(d, slot.key.clone()));
            }
            if value.len() < rr_kernel::SHARED_REPLY_MIN && slot.entry.reset_string(value) {
                self.maybe_free_cold();
                return;
            }
            slot.entry = EntryRef::new(Entry::new(Data::String(SmallBytes::from(value))));
        } else {
            self.values.insert_new_owned(
                (db, key.to_vec()),
                EntryRef::new(Entry::new(Data::String(SmallBytes::from(value)))),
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
#[derive(Clone)]
#[repr(u8)]
enum EntryRef {
    Empty = 0,
    Deleted = 1,
    // The flag fits beside the discriminant in the existing 16-byte field.
    // Only replace and reset_string can change the boxed entry's metadata.
    Inline { plain: bool, entry: Box<Entry> } = 2,
    Shared(Arc<Entry>) = 3,
}
const _: () = assert!(std::mem::size_of::<EntryRef>() == 16);
impl EntryRef {
    #[inline]
    fn plain(entry: &Entry) -> bool {
        entry.deadline.is_none() && entry.field_ttls.is_empty() && entry.attrs.is_empty()
    }
    #[inline]
    fn inline(entry: &Entry) -> bool {
        matches!(&entry.data, Data::String(value) if value.len() < rr_kernel::SHARED_REPLY_MIN)
    }
    #[inline]
    fn new(entry: Entry) -> Self {
        if Self::inline(&entry) {
            Self::Inline {
                plain: Self::plain(&entry),
                entry: Box::new(entry),
            }
        } else {
            Self::Shared(Arc::new(entry))
        }
    }
    #[inline]
    fn as_ref(&self) -> &Entry {
        match self {
            Self::Inline { entry, .. } => entry,
            Self::Shared(entry) => entry,
            Self::Empty | Self::Deleted => unreachable!(),
        }
    }
    #[inline]
    fn replace(&mut self, value: Entry) {
        // Reclassify on size or type transitions. Large GET replies must
        // share the Arc, and a return to small strings must regain inline SET.
        if Self::inline(&value) {
            if let Self::Inline { plain, entry } = self {
                *plain = Self::plain(&value);
                **entry = value;
                return;
            }
        } else if let Self::Shared(entry) = self
            && let Some(current) = Arc::get_mut(entry)
        {
            *current = value;
            return;
        }
        *self = Self::new(value);
    }
    fn reset_string(&mut self, value: &[u8]) -> bool {
        let Self::Inline { plain, entry } = self else {
            return false;
        };
        let Data::String(existing) = &mut entry.data else {
            return false;
        };
        existing.overwrite(value);
        entry.deadline = None;
        entry.field_ttls.clear();
        entry.attrs.clear();
        *plain = true;
        true
    }
}
#[derive(Clone)]
#[repr(C, align(64))]
struct Slot {
    entry: EntryRef,
    key: Id,
    short_key: [u8; 16],
}
impl Slot {
    #[inline]
    const fn empty() -> Self {
        Self {
            entry: EntryRef::Empty,
            key: (0, Vec::new()),
            short_key: [0; 16],
        }
    }
}
#[inline(always)]
fn slot_key_eq(slot: &Slot, key: &[u8]) -> bool {
    let stored = &slot.key.1;
    if stored.len() != key.len() {
        return false;
    }
    if key.len() == 16 {
        let a = u64::from_ne_bytes(slot.short_key[..8].try_into().unwrap());
        let b = u64::from_ne_bytes(slot.short_key[8..].try_into().unwrap());
        let x = u64::from_ne_bytes(key[..8].try_into().unwrap());
        let y = u64::from_ne_bytes(key[8..].try_into().unwrap());
        return a == x && b == y;
    }
    stored.as_slice() == key
}
type Cell = Slot;
const _: () = assert!(std::mem::size_of::<Slot>() == 64);
const _: () = assert!(std::mem::size_of::<Cell>() == 64);
const _: () = assert!(std::mem::offset_of!(Slot, entry) == 0);
const PAGE_MIN: usize = 8;

#[derive(Clone, Default)]
pub(crate) struct Page {
    cells: Vec<Cell>,
    len: usize,
    tombstones: usize,
}
impl Page {
    #[inline(always)]
    fn find_slot_mut(&mut self, db: u8, key: &[u8], hash: u64) -> Option<&mut Slot> {
        if self.cells.is_empty() {
            return None;
        }
        let mask = self.cells.len() - 1;
        let mut i = (hash >> 32) as usize & mask;
        let pos = loop {
            let slot = &self.cells[i];
            match &slot.entry {
                EntryRef::Empty => return None,
                EntryRef::Deleted => {}
                _ => {
                    if slot.key.0 == db && slot_key_eq(slot, key) {
                        break i;
                    }
                }
            }
            i = (i + 1) & mask;
        };
        Some(&mut self.cells[pos])
    }
    #[inline(always)]
    fn find(&self, db: u8, key: &[u8], hash: u64) -> Option<usize> {
        if self.cells.is_empty() {
            return None;
        }
        let mask = self.cells.len() - 1;
        let mut i = (hash >> 32) as usize & mask;
        loop {
            let slot = &self.cells[i];
            match &slot.entry {
                EntryRef::Empty => return None,
                EntryRef::Deleted => {}
                _ => {
                    if slot.key.0 == db && slot_key_eq(slot, key) {
                        return Some(i);
                    }
                }
            }
            i = (i + 1) & mask;
        }
    }
    #[inline]
    fn get_borrowed(&self, db: u8, key: &[u8], hash: u64) -> Option<&Entry> {
        let pos = self.find(db, key, hash)?;
        Some(self.cells[pos].entry.as_ref())
    }
    #[inline(always)]
    fn find_slot(&self, db: u8, key: &[u8], hash: u64) -> Option<&Slot> {
        if self.cells.is_empty() {
            return None;
        }
        let mask = self.cells.len() - 1;
        let mut i = (hash >> 32) as usize & mask;
        loop {
            let slot = &self.cells[i];
            match &slot.entry {
                EntryRef::Empty => return None,
                EntryRef::Deleted => {}
                _ => {
                    if slot.key.0 == db && slot_key_eq(slot, key) {
                        return Some(slot);
                    }
                }
            }
            i = (i + 1) & mask;
        }
    }
    #[inline(always)]
    fn fast_lookup(&self, db: u8, key: &[u8], hash: u64) -> FastLookup<'_> {
        let Some(slot) = self.find_slot(db, key, hash) else {
            return FastLookup::Missing;
        };
        match &slot.entry {
            EntryRef::Inline { plain: true, entry } => FastLookup::PlainInline(entry),
            EntryRef::Inline { entry, .. } => FastLookup::Inline(entry),
            EntryRef::Shared(entry) => FastLookup::Shared(entry),
            EntryRef::Empty | EntryRef::Deleted => FastLookup::Missing,
        }
    }
    #[inline(always)]
    fn lookup_handle(&self, db: u8, key: &[u8], hash: u64) -> Option<EntryLookup<'_>> {
        let slot = self.find_slot(db, key, hash)?;
        Some(match &slot.entry {
            EntryRef::Inline { entry, .. } => EntryLookup::Inline(entry),
            EntryRef::Shared(entry) => EntryLookup::Shared(entry),
            EntryRef::Empty | EntryRef::Deleted => return None,
        })
    }
    #[inline]
    fn slot_mut(&mut self, pos: usize) -> &mut Slot {
        &mut self.cells[pos]
    }
    fn grow(&mut self, capacity: usize) {
        let capacity = capacity.max(PAGE_MIN).next_power_of_two();
        let old = std::mem::replace(&mut self.cells, vec![Slot::empty(); capacity]);
        self.len = 0;
        self.tombstones = 0;
        for slot in old {
            if matches!(slot.entry, EntryRef::Inline { .. } | EntryRef::Shared(_)) {
                let hash = rr_kernel::key_hash(slot.key.0, &slot.key.1);
                self.insert_no_grow(slot, hash);
            }
        }
    }
    fn insert_no_grow(&mut self, slot: Slot, hash: u64) {
        let mask = self.cells.len() - 1;
        let mut i = (hash >> 32) as usize & mask;
        loop {
            match &self.cells[i].entry {
                EntryRef::Empty => {
                    self.cells[i] = slot;
                    self.len += 1;
                    return;
                }
                EntryRef::Deleted => {
                    self.cells[i] = slot;
                    self.len += 1;
                    self.tombstones = self.tombstones.saturating_sub(1);
                    return;
                }
                EntryRef::Inline { .. } | EntryRef::Shared(_) => i = (i + 1) & mask,
            }
        }
    }
    fn ensure_capacity(&mut self) {
        if self.cells.is_empty() {
            self.grow(PAGE_MIN);
            return;
        }
        if (self.len + self.tombstones + 1) * 4 >= self.cells.len() * 3 {
            let target = if self.len * 2 >= self.cells.len() {
                self.cells.len() * 2
            } else {
                self.cells.len()
            };
            self.grow(target);
        }
    }
    fn insert_new_owned(&mut self, id: Id, entry: EntryRef, hash: u64) {
        self.ensure_capacity();
        let mut short_key = [0u8; 16];
        if id.1.len() == 16 {
            short_key.copy_from_slice(&id.1);
        }
        self.insert_no_grow(
            Slot {
                entry,
                key: id,
                short_key,
            },
            hash,
        );
    }
    fn remove_owned(&mut self, id: &Id, hash: u64) -> Option<EntryRef> {
        let pos = self.find(id.0, &id.1, hash)?;
        let prev = std::mem::replace(&mut self.cells[pos], Slot::empty());
        self.cells[pos].entry = EntryRef::Deleted;
        self.len -= 1;
        self.tombstones += 1;
        Some(prev.entry)
    }
    fn iter(&self) -> impl Iterator<Item = (&Id, &Entry)> {
        self.cells.iter().filter_map(|slot| match &slot.entry {
            EntryRef::Inline { entry, .. } => Some((&slot.key, entry.as_ref())),
            EntryRef::Shared(entry) => Some((&slot.key, entry.as_ref())),
            EntryRef::Empty | EntryRef::Deleted => None,
        })
    }
}

#[derive(Clone, Default)]
pub struct Image {
    table: Arc<Page>,
}
impl Image {
    pub fn iter(&self) -> impl Iterator<Item = (&Id, &Entry)> {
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
        + entry.field_ttls.keys().map(|f| f.len() + 24).sum::<usize>()
        + entry.attrs.len() * 24
}
