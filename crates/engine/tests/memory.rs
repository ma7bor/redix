use rr_commands::Op;
use rr_engine::{Engine, MemoryPolicy, parse_memory_bytes};
use rr_kernel::Reply::{self, *};

fn op(parts: &[&[u8]]) -> Op {
    Op::parse(parts.iter().map(|s| s.to_vec()).collect()).unwrap()
}

fn set(conn: &mut rr_engine::Connection, key: &str, value: &str) -> Reply {
    conn.execute(
        0,
        vec![op(&[b"SET", key.as_bytes(), value.as_bytes()])],
        false,
    )
}

fn set_px(conn: &mut rr_engine::Connection, key: &str, value: &str, ms: &str) -> Reply {
    conn.execute(
        0,
        vec![op(&[
            b"SET",
            key.as_bytes(),
            value.as_bytes(),
            b"PX",
            ms.as_bytes(),
        ])],
        false,
    )
}

fn cmd(conn: &mut rr_engine::Connection, parts: &[&[u8]]) -> Reply {
    conn.execute(0, vec![op(parts)], false)
}

fn exists(conn: &mut rr_engine::Connection, key: &str) -> i64 {
    match cmd(conn, &[b"EXISTS", key.as_bytes()]) {
        Int(n) => n,
        other => panic!("unexpected EXISTS reply: {other:?}"),
    }
}

fn value(conn: &mut rr_engine::Connection, key: &str) -> Option<String> {
    match cmd(conn, &[b"GET", key.as_bytes()]) {
        Bulk(b) => Some(String::from_utf8(b).unwrap()),
        Null => None,
        other => panic!("unexpected GET reply: {other:?}"),
    }
}

const V: &str = "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789";

#[test]
fn memory_units_and_usage_accounting() {
    assert_eq!(parse_memory_bytes(b"1024"), Some(1024));
    assert_eq!(parse_memory_bytes(b"1k"), Some(1_000));
    assert_eq!(parse_memory_bytes(b"1kb"), Some(1_024));
    assert_eq!(parse_memory_bytes(b"2MB"), Some(2 * 1_048_576));
    assert_eq!(parse_memory_bytes(b"bad"), None);
    assert_eq!(parse_memory_bytes(b"-1"), None);
    assert_eq!(
        MemoryPolicy::parse("allkeys-lru"),
        Some(MemoryPolicy::AllKeysLru)
    );
    assert_eq!(MemoryPolicy::parse("nope"), None);

    let engine = Engine::open(4, None).unwrap();
    assert_eq!(engine.used_memory(), 0);
    let mut conn = engine.connect(1);
    assert_eq!(set(&mut conn, "a", V), Status("OK"));
    assert_eq!(engine.used_memory(), (V.len() + 1 + 64) as u64);
    let usage = match cmd(&mut conn, &[b"MEMORY", b"USAGE", b"a"]) {
        Int(n) => n as u64,
        other => panic!("unexpected MEMORY USAGE: {other:?}"),
    };
    assert_eq!(usage, engine.used_memory());
    assert_eq!(cmd(&mut conn, &[b"DEL", b"a"]), Int(1));
    assert_eq!(engine.used_memory(), 0);
}

#[test]
fn noeviction_rejects_denyoom_and_allows_reclaiming_writes() {
    let engine = Engine::open(4, None).unwrap();
    engine.set_maxmemory(340);
    engine.set_maxmemory_policy(MemoryPolicy::NoEviction);
    let mut conn = engine.connect(1);
    assert_eq!(set(&mut conn, "a", V), Status("OK"));
    assert_eq!(set(&mut conn, "b", V), Status("OK"));
    assert_eq!(engine.used_memory(), 330);
    assert_eq!(set(&mut conn, "c", V), Status("OK"));
    assert_eq!(engine.used_memory(), 495);
    assert_eq!(
        set(&mut conn, "d", V),
        Error("OOM command not allowed when used memory > 'maxmemory'.".into())
    );
    assert_eq!(exists(&mut conn, "d"), 0);
    // DEL is not DENYOOM and must be able to bring memory back down.
    assert_eq!(cmd(&mut conn, &[b"DEL", b"c"]), Int(1));
    assert_eq!(engine.used_memory(), 330);
    assert_eq!(set(&mut conn, "d", V), Status("OK"));
    assert_eq!(exists(&mut conn, "d"), 1);
}

#[test]
fn allkeys_lru_evicts_least_recently_used() {
    let engine = Engine::open(4, None).unwrap();
    engine.set_maxmemory(500);
    engine.set_maxmemory_policy(MemoryPolicy::AllKeysLru);
    let mut conn = engine.connect(1);
    assert_eq!(set(&mut conn, "a", V), Status("OK"));
    assert_eq!(set(&mut conn, "b", V), Status("OK"));
    assert_eq!(set(&mut conn, "c", V), Status("OK"));
    assert_eq!(value(&mut conn, "a").as_deref(), Some(V));
    assert_eq!(set(&mut conn, "d", V), Status("OK"));
    assert_eq!(engine.used_memory(), 660);
    assert_eq!(cmd(&mut conn, &[b"PING"]), Status("PONG"));
    assert_eq!(engine.used_memory(), 495);
    assert_eq!(exists(&mut conn, "b"), 0);
    assert_eq!(exists(&mut conn, "a"), 1);
    assert_eq!(exists(&mut conn, "c"), 1);
    assert_eq!(exists(&mut conn, "d"), 1);
}

#[test]
fn allkeys_lfu_prefers_cold_keys() {
    let engine = Engine::open(4, None).unwrap();
    engine.set_maxmemory(500);
    engine.set_maxmemory_policy(MemoryPolicy::AllKeysLfu);
    let mut conn = engine.connect(1);
    assert_eq!(set(&mut conn, "a", V), Status("OK"));
    assert_eq!(set(&mut conn, "b", V), Status("OK"));
    assert_eq!(set(&mut conn, "c", V), Status("OK"));
    for _ in 0..4 {
        assert!(value(&mut conn, "a").is_some());
    }
    assert_eq!(set(&mut conn, "d", V), Status("OK"));
    assert_eq!(cmd(&mut conn, &[b"PING"]), Status("PONG"));
    assert_eq!(exists(&mut conn, "b"), 0);
    assert_eq!(exists(&mut conn, "a"), 1);
    assert_eq!(exists(&mut conn, "c"), 1);
    assert_eq!(exists(&mut conn, "d"), 1);
}

#[test]
fn volatile_policies_never_evict_persistent_keys() {
    let engine = Engine::open(4, None).unwrap();
    engine.set_maxmemory(500);
    engine.set_maxmemory_policy(MemoryPolicy::VolatileLru);
    let mut conn = engine.connect(1);
    assert_eq!(set(&mut conn, "p", V), Status("OK"));
    assert_eq!(set_px(&mut conn, "v", V, "60000"), Status("OK"));
    assert_eq!(set(&mut conn, "c", V), Status("OK"));
    assert!(value(&mut conn, "p").is_some());
    assert_eq!(set(&mut conn, "d", V), Status("OK"));
    assert_eq!(cmd(&mut conn, &[b"PING"]), Status("PONG"));
    assert_eq!(engine.used_memory(), 495);
    assert_eq!(exists(&mut conn, "v"), 0);
    assert_eq!(exists(&mut conn, "p"), 1);
    assert_eq!(exists(&mut conn, "c"), 1);
    assert_eq!(exists(&mut conn, "d"), 1);
    // No volatile keys remain, so the next growth allocation is rejected while
    // the persistent keys stay intact.
    assert_eq!(set(&mut conn, "e", V), Status("OK"));
    assert_eq!(
        set(&mut conn, "f", V),
        Error("OOM command not allowed when used memory > 'maxmemory'.".into())
    );
    assert_eq!(exists(&mut conn, "p"), 1);
    assert_eq!(exists(&mut conn, "c"), 1);
    assert_eq!(exists(&mut conn, "d"), 1);
    assert_eq!(exists(&mut conn, "e"), 1);
}

#[test]
fn volatile_ttl_evicts_soonest_deadline() {
    let engine = Engine::open(4, None).unwrap();
    engine.set_maxmemory(500);
    engine.set_maxmemory_policy(MemoryPolicy::VolatileTtl);
    let mut conn = engine.connect(1);
    assert_eq!(set_px(&mut conn, "late", V, "600000"), Status("OK"));
    assert_eq!(set_px(&mut conn, "soon", V, "300000"), Status("OK"));
    assert_eq!(set(&mut conn, "c", V), Status("OK"));
    assert_eq!(set(&mut conn, "d", V), Status("OK"));
    assert_eq!(cmd(&mut conn, &[b"PING"]), Status("PONG"));
    assert_eq!(exists(&mut conn, "soon"), 0);
    assert_eq!(exists(&mut conn, "late"), 1);
    assert_eq!(exists(&mut conn, "c"), 1);
    assert_eq!(exists(&mut conn, "d"), 1);
}

#[test]
fn allkeys_random_evicts_on_every_growth_cycle() {
    let engine = Engine::open(4, None).unwrap();
    engine.set_maxmemory(500);
    engine.set_maxmemory_policy(MemoryPolicy::AllKeysRandom);
    let mut conn = engine.connect(1);
    assert_eq!(set(&mut conn, "a", V), Status("OK"));
    assert_eq!(set(&mut conn, "b", V), Status("OK"));
    assert_eq!(set(&mut conn, "c", V), Status("OK"));
    for i in 0..6 {
        let key = format!("r{i}");
        assert_eq!(set(&mut conn, &key, V), Status("OK"));
        assert_eq!(cmd(&mut conn, &[b"PING"]), Status("PONG"));
        assert_eq!(cmd(&mut conn, &[b"DBSIZE"]), Int(3));
    }
}

#[test]
fn read_commands_reclaim_over_limit_keys() {
    let engine = Engine::open(4, None).unwrap();
    engine.set_maxmemory(340);
    engine.set_maxmemory_policy(MemoryPolicy::AllKeysLru);
    let mut conn = engine.connect(1);
    assert_eq!(set(&mut conn, "a", V), Status("OK"));
    assert_eq!(set(&mut conn, "b", V), Status("OK"));
    assert_eq!(set(&mut conn, "c", V), Status("OK"));
    assert_eq!(engine.used_memory(), 495);
    assert_eq!(cmd(&mut conn, &[b"PING"]), Status("PONG"));
    assert_eq!(engine.used_memory(), 330);
    assert_eq!(exists(&mut conn, "a"), 0);
    assert_eq!(exists(&mut conn, "b"), 1);
    assert_eq!(exists(&mut conn, "c"), 1);
}

#[test]
fn exec_eviction_is_atomic_across_shards() {
    let engine = Engine::open(4, None).unwrap();
    engine.set_maxmemory(500);
    engine.set_maxmemory_policy(MemoryPolicy::AllKeysLru);
    let mut conn = engine.connect(1);
    assert_eq!(set(&mut conn, "a", V), Status("OK"));
    assert_eq!(set(&mut conn, "b", V), Status("OK"));
    let ops = vec![
        op(&[b"SET", b"c", V.as_bytes()]),
        op(&[b"SET", b"d", V.as_bytes()]),
    ];
    assert_eq!(
        conn.execute(0, ops, true),
        Array(vec![Status("OK"), Status("OK")])
    );
    assert_eq!(cmd(&mut conn, &[b"DBSIZE"]), Int(3));
    assert_eq!(engine.used_memory(), 495);
}
