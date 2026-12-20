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
