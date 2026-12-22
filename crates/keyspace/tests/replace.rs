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
        .find_map(|(key, entry)| {
            (key == &id).then(|| match &entry.data {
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
        .find_map(|(key, entry)| {
            (key == &id).then(|| match &entry.data {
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
        entry.attrs.push(b"metadata".to_vec());
        entry.field_ttls.insert(b"field".to_vec(), 90);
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
        assert!(current.attrs.is_empty() && current.field_ttls.is_empty());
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
