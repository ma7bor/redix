use rr_keyspace::{Data, Entry, Store};

fn string_entry(value: &[u8], deadline: Option<i64>) -> Entry {
    Entry::with_deadline(Data::String(value.to_vec().into()), deadline)
}

#[test]
fn replace_updates_in_place_and_preserves_snapshot_isolation() {
    let mut store = Store::default();
    let id = (0u8, b"k".to_vec());
    store.replace(id.clone(), Some(string_entry(b"old", None)));
    let snapshot = store.image();

    store.replace(id.clone(), Some(string_entry(b"new", None)));
    let Some(Entry {
        data: Data::String(value),
        ..
    }) = store.raw_get(&id)
    else {
        panic!("key missing after replace");
    };
    assert_eq!(value, b"new");
    let snapshot_value = snapshot
        .iter()
        .find_map(|((db, key), entry)| {
            (db == id.0 && key == id.1.as_slice()).then(|| match &entry.data {
                Data::String(value) => value.clone(),
                _ => panic!("unexpected type"),
            })
        })
        .expect("snapshot key");
    assert_eq!(snapshot_value, b"old");

    // The page and entry are now unique in the live store, so this overwrite
    // exercises the in-place Arc<Entry> path while the snapshot stays intact.
    store.replace(id.clone(), Some(string_entry(b"newer", None)));
    let Some(Entry {
        data: Data::String(value),
        ..
    }) = store.raw_get(&id)
    else {
        panic!("key missing after in-place replace");
    };
    assert_eq!(value, b"newer");
    let snapshot_value = snapshot
        .iter()
        .find_map(|((db, key), entry)| {
            (db == id.0 && key == id.1.as_slice()).then(|| match &entry.data {
                Data::String(value) => value.clone(),
                _ => panic!("unexpected type"),
            })
        })
        .expect("snapshot key");
    assert_eq!(snapshot_value, b"old");
}

#[test]
fn replace_updates_deadlines_and_removes_keys() {
    let mut store = Store::default();
    let id = (0u8, b"ttl".to_vec());
    store.replace(id.clone(), Some(string_entry(b"a", Some(100))));
    store.replace(id.clone(), Some(string_entry(b"b", Some(50))));
    store.sweep(60);
    assert!(store.raw_get(&id).is_none());

    store.replace(id.clone(), Some(string_entry(b"c", Some(100))));
    store.replace(id.clone(), Some(string_entry(b"d", None)));
    store.sweep(1000);
    assert!(store.raw_get(&id).is_some());

    store.replace(id.clone(), Some(string_entry(b"e", Some(2000))));
    store.replace(id.clone(), None);
    assert!(store.raw_get(&id).is_none());
    store.replace(id.clone(), None);
}

#[test]
fn replace_invalidates_watch_and_new_keys_are_stored() {
    let mut store = Store::default();
    let id = (0u8, b"watched".to_vec());
    let watch = store.watch(id.clone(), 0);
    assert!(!watch.dirty(0));
    store.replace(id.clone(), Some(string_entry(b"value", None)));
    assert!(watch.dirty(0));
}

#[test]
fn borrowed_set_rechecks_metadata_after_general_replacement() {
    let mut store = Store::default();
    let id = (3, b"binary\0key".to_vec());
    store.replace_string_fast(id.0, &id.1, b"plain");
    for n in [0, 1, 63, 64, 65, 1024] {
        let mut entry = string_entry(b"old", Some(100));
        entry.attrs_mut().push(b"metadata".to_vec());
        entry.field_ttls_mut().insert(b"field".to_vec(), 90);
        store.replace(id.clone(), Some(entry));
        let saved = store.image();
        let before = store.changes();
        let payload = vec![0xff; n];
        store.replace_string_fast(id.0, &id.1, &payload);
        assert_eq!(store.changes(), before + 1);
        assert!(!store.needs_sweep());
        store.sweep(101);
        let current = store.raw_get(&id).unwrap();
        assert_eq!(current.bytes(), payload);
        assert!(current.attrs().is_empty() && !current.has_field_ttls());
        assert_eq!(current.deadline, None);
        let old = saved.iter().next().unwrap().1;
        assert_eq!(old.bytes(), b"old");
        assert_eq!(old.deadline, Some(100));
        let watch = store.watch(id.clone(), 101);
        store.replace_string_fast(id.0, &id.1, b"next");
        assert!(watch.dirty(101));
        store.replace_string_fast(id.0, &id.1, b"last");
        assert_eq!(store.raw_get(&id).unwrap().bytes(), b"last");
    }
}

#[test]
fn borrowed_and_shared_strings_follow_size_transitions() {
    use rr_keyspace::EntryLookup;
    let mut store = Store::default();
    let id = (0, b"changing-size".to_vec());
    let hash = rr_kernel::key_hash(id.0, &id.1);
    let large = vec![42; rr_kernel::SHARED_REPLY_MIN];
    for fast in [false, true] {
        store.replace_string_fast(id.0, &id.1, b"small");
        store.replace(id.clone(), Some(string_entry(&large, None)));
        let Some(EntryLookup::Shared(value)) = store.lookup_handle_hashed(id.0, &id.1, hash) else {
            panic!("large reply must share its allocation");
        };
        let held = value.clone();
        if fast {
            store.replace_string_fast(id.0, &id.1, b"new");
        } else {
            store.replace(id.clone(), Some(string_entry(b"new", None)));
        }
        assert_eq!(held.bytes(), large);
        assert!(matches!(
            store.lookup_handle_hashed(id.0, &id.1, hash),
            Some(EntryLookup::Inline(entry)) if entry.bytes() == b"new"
        ));
    }
}

#[test]
fn compact_slots_preserve_binary_keys_ownership_and_probe_chains() {
    use rr_keyspace::EntryLookup;
    let mut store = Store::default();
    let mut ids = vec![(0, Vec::new()), (255, Vec::new())];
    for len in [1, 15, 16, 17, 20, 21, 32, 33, 257] {
        for suffix in 0..32u8 {
            let mut key = vec![0u8; len];
            key[len - 1] = suffix;
            ids.push((0, key.clone()));
            ids.push((1, key));
        }
    }
    for (i, (db, k)) in ids.iter().enumerate() {
        let value = i.to_le_bytes();
        if i % 3 == 0 {
            store.replace((*db, k.clone()), Some(string_entry(&value, None)));
        } else {
            store.replace_string_fast(*db, k, &value);
        }
    }
    let snapshot = store.image();
    for id in ids.iter().step_by(2) {
        store.replace(id.clone(), None);
    }
    for (i, id) in ids.iter().enumerate() {
        if i % 2 == 0 {
            assert!(store.raw_get(id).is_none());
            store.replace_string_fast(id.0, &id.1, &i.to_le_bytes());
        } else {
            assert_eq!(store.raw_get(id).unwrap().bytes(), i.to_le_bytes());
        }
    }
    let large = vec![0xab; rr_kernel::SHARED_REPLY_MIN];
    for id in ids.iter().step_by(31) {
        let hash = rr_kernel::key_hash(id.0, &id.1);
        store.replace_string_fast(id.0, &id.1, &large);
        let held = match store.lookup_handle_hashed(id.0, &id.1, hash).unwrap() {
            EntryLookup::Shared(a) => a.clone(),
            _ => panic!("expected shared entry"),
        };
        store.replace(id.clone(), Some(string_entry(b"old", Some(5))));
        store.replace_string_fast(id.0, &id.1, b"new");
        store.sweep(6);
        assert_eq!(store.raw_get(id).unwrap().bytes(), b"new");
        assert_eq!(held.bytes(), large);
    }
    assert_eq!(store.iter().count(), ids.len());
    assert_eq!(snapshot.iter().count(), ids.len());
    for ((db, key), e) in snapshot.iter() {
        let i = usize::from_le_bytes(e.bytes().try_into().unwrap());
        assert_eq!((db, key), (ids[i].0, ids[i].1.as_slice()));
    }
}

#[test]
fn small_overwrites_retire_outsized_allocations() {
    use rr_keyspace::SmallBytes;
    let mut value = SmallBytes::from(vec![1; 16_383]);
    value.overwrite(&[2; 128]);
    assert!(matches!(&value, SmallBytes::Heap(v) if v.capacity() < 1024));
    value.overwrite(&[3; 4096]);
    value.overwrite(&[4; 64]);
    assert!(matches!(value, SmallBytes::Inline { .. }));
    assert_eq!(value.as_slice(), &[4; 64]);
}

#[test]
fn an_in_place_edit_leaves_an_earlier_snapshot_unchanged() {
    use std::collections::VecDeque;
    let mut store = Store::default();
    let list = VecDeque::from([b"a".to_vec(), b"b".to_vec()]);
    store.replace((0, b"k".to_vec()), Some(Entry::new(Data::List(list))));
    let image = store.image();
    let Some(Data::List(live)) = store.edit(0, b"k") else {
        panic!("a list is editable")
    };
    live.pop_front();
    assert!(store.edit_deadline(0, b"k", Some(5)));
    let len = |entry: &Entry| match &entry.data {
        Data::List(m) => (m.len(), entry.deadline),
        _ => unreachable!(),
    };
    assert_eq!(image.iter().map(|(_, e)| len(e)).next(), Some((2, None)));
    assert_eq!(store.lookup(0, b"k").map(len), Some((1, Some(5))));
    assert!(store.sweep(6) > 0);
    assert!(store.lookup(0, b"k").is_none());
}
