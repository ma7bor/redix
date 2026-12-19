use rr_commands::Op;
use rr_engine::Engine;
use rr_kernel::Reply::{self, *};
use std::time::Duration;

fn op(parts: &[&str]) -> Op {
    Op::parse(parts.iter().map(|s| s.as_bytes().to_vec()).collect()).unwrap()
}

fn run(conn: &mut rr_engine::Connection, parts: &[&str]) -> Reply {
    conn.execute(0, vec![op(parts)], false)
}

fn ints(reply: &Reply) -> Vec<i64> {
    match reply {
        Array(items) => items
            .iter()
            .map(|x| match x {
                Int(n) => *n,
                other => panic!("expected int, got {other:?}"),
            })
            .collect(),
        other => panic!("expected array, got {other:?}"),
    }
}

fn bulk(reply: &Reply) -> Vec<u8> {
    match reply {
        Bulk(b) => b.clone(),
        other => panic!("expected bulk, got {other:?}"),
    }
}

fn temp_path(name: &str) -> std::path::PathBuf {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("hash-expiry");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{name}-{}.dat", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

#[test]
fn metadata_survives_hash_mutations_and_dump() {
    let engine = Engine::open(8, None).unwrap();
    let mut c = engine.connect(1);
    assert_eq!(run(&mut c, &["HSET", "h", "a", "1", "b", "2"]), Int(2));
    assert_eq!(
        run(
            &mut c,
            &["HPEXPIREAT", "h", "2000000000000", "FIELDS", "1", "a"]
        ),
        Array(vec![Int(1)])
    );
    assert_eq!(run(&mut c, &["HSET", "h", "b", "changed"]), Int(0));
    assert_eq!(
        run(&mut c, &["HPEXPIRETIME", "h", "FIELDS", "2", "a", "b"]),
        Array(vec![Int(2000000000000), Int(-1)])
    );
    assert_eq!(run(&mut c, &["HINCRBY", "h", "a", "2"]), Int(3));
    assert_eq!(
        run(&mut c, &["HINCRBYFLOAT", "h", "a", "0.5"]),
        Bulk(b"3.5".to_vec())
    );
    assert_eq!(run(&mut c, &["HSETNX", "h", "a", "9"]), Int(0));
    assert_eq!(
        run(&mut c, &["HPEXPIRETIME", "h", "FIELDS", "1", "a"]),
        Array(vec![Int(2000000000000)])
    );
    let dump = bulk(&run(&mut c, &["DUMP", "h"]));
    let dump_cmd = rr_kernel::Args::from(vec![
        b"RESTORE".to_vec(),
        b"copy".to_vec(),
        b"0".to_vec(),
        dump,
        b"REPLACE".to_vec(),
    ]);
    assert_eq!(
        c.execute(0, vec![Op::parse(dump_cmd).unwrap()], false),
        Status("OK")
    );
    assert_eq!(run(&mut c, &["HSET", "copy", "b", "other"]), Int(0));
    assert_eq!(
        run(&mut c, &["HPEXPIRETIME", "copy", "FIELDS", "1", "a"]),
        Array(vec![Int(2000000000000)])
    );
    assert_eq!(run(&mut c, &["HSET", "h", "a", "9"]), Int(0));
    assert_eq!(
        run(&mut c, &["HPEXPIRETIME", "h", "FIELDS", "1", "a"]),
        Array(vec![Int(-1)])
    );
    assert_eq!(
        run(
            &mut c,
            &["HPEXPIREAT", "h", "2000000000000", "FIELDS", "1", "a"]
        ),
        Array(vec![Int(1)])
    );
    assert_eq!(run(&mut c, &["HDEL", "h", "a"]), Int(1));
    assert_eq!(
        run(&mut c, &["HPEXPIRETIME", "h", "FIELDS", "1", "a"]),
        Array(vec![Int(-2)])
    );
}

#[test]
fn conditions_missing_fields_and_past_expiry() {
    let engine = Engine::open(4, None).unwrap();
    let mut c = engine.connect(1);
    assert_eq!(
        run(
            &mut c,
            &["HEXPIRE", "missing", "10", "FIELDS", "2", "a", "b"]
        ),
        Array(vec![Int(-2), Int(-2)])
    );
    assert_eq!(
        run(&mut c, &["HSET", "h", "a", "1", "b", "2", "c", "3"]),
        Int(3)
    );
    assert_eq!(
        run(
            &mut c,
            &["HEXPIREAT", "h", "2000000000", "FIELDS", "2", "a", "x"]
        ),
        Array(vec![Int(1), Int(-2)])
    );
    assert_eq!(
        run(
            &mut c,
            &["HEXPIREAT", "h", "2000000000", "NX", "FIELDS", "1", "a"]
        ),
        Array(vec![Int(0)])
    );
    assert_eq!(
        run(
            &mut c,
            &["HEXPIREAT", "h", "2000000010", "GT", "FIELDS", "1", "a"]
        ),
        Array(vec![Int(1)])
    );
    assert_eq!(
        run(
            &mut c,
            &["HEXPIREAT", "h", "2000000009", "GT", "FIELDS", "1", "a"]
        ),
        Array(vec![Int(0)])
    );
    assert_eq!(
        run(
            &mut c,
            &["HEXPIREAT", "h", "2000000009", "LT", "FIELDS", "1", "a"]
        ),
        Array(vec![Int(1)])
    );
    assert_eq!(
        run(
            &mut c,
            &[
                "HEXPIREAT",
                "h",
                "2000000000",
                "XX",
                "FIELDS",
                "2",
                "a",
                "b"
            ]
        ),
        Array(vec![Int(1), Int(0)])
    );
    assert_eq!(
        run(
            &mut c,
            &["HEXPIREAT", "h", "2000000000", "LT", "FIELDS", "1", "b"]
        ),
        Array(vec![Int(1)])
    );
    assert_eq!(
        run(&mut c, &["HEXPIREAT", "h", "0", "FIELDS", "1", "c"]),
        Array(vec![Int(2)])
    );
    assert_eq!(run(&mut c, &["HEXISTS", "h", "c"]), Int(0));
    assert_eq!(
        run(&mut c, &["HPERSIST", "h", "FIELDS", "2", "a", "missing"]),
        Array(vec![Int(1), Int(-2)])
    );
    assert_eq!(
        run(&mut c, &["HPERSIST", "h", "FIELDS", "1", "a"]),
        Array(vec![Int(-1)])
    );
    assert_eq!(
        run(&mut c, &["HEXPIRETIME", "h", "FIELDS", "2", "a", "missing"]),
        Array(vec![Int(-1), Int(-2)])
    );
    assert_eq!(
        run(&mut c, &["HEXPIRE", "h", "-1", "FIELDS", "1", "a"]),
        Error("ERR invalid expire time, must be >= 0".into())
    );
    assert_eq!(
        run(
            &mut c,
            &["HEXPIRE", "h", "9223372036854775807", "FIELDS", "1", "a"]
        ),
        Error("ERR invalid expire time in 'hexpire' command".into())
    );
    assert!(
        Op::parse(
            ["HEXPIRE", "h", "10", "FIELDS", "1"]
                .iter()
                .map(|s| s.as_bytes().to_vec())
                .collect()
        )
        .is_err()
    );
}

#[test]
fn expired_fields_are_hidden_and_cleaned_on_mutation() {
    let engine = Engine::open(8, None).unwrap();
    let mut c = engine.connect(1);
    assert_eq!(run(&mut c, &["HSET", "h", "a", "1", "b", "2"]), Int(2));
    assert_eq!(
        run(&mut c, &["HPEXPIRE", "h", "30", "FIELDS", "1", "a"]),
        Array(vec![Int(1)])
    );
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(run(&mut c, &["HGET", "h", "a"]), Null);
    assert_eq!(
        run(&mut c, &["HMGET", "h", "a", "b"]),
        Array(vec![Null, Bulk(b"2".to_vec())])
    );
    assert_eq!(
        run(&mut c, &["HGETALL", "h"]),
        Map(vec![Bulk(b"b".to_vec()), Bulk(b"2".to_vec())])
    );
    assert_eq!(
        run(&mut c, &["HKEYS", "h"]),
        Array(vec![Bulk(b"b".to_vec())])
    );
    assert_eq!(
        run(&mut c, &["HVALS", "h"]),
        Array(vec![Bulk(b"2".to_vec())])
    );
    assert_eq!(run(&mut c, &["HLEN", "h"]), Int(1));
    assert_eq!(run(&mut c, &["HEXISTS", "h", "a"]), Int(0));
    assert_eq!(run(&mut c, &["HSTRLEN", "h", "a"]), Int(0));
    assert_eq!(
        run(&mut c, &["HSCAN", "h", "0"]),
        Array(vec![
            Bulk(b"0".to_vec()),
            Array(vec![Bulk(b"b".to_vec()), Bulk(b"2".to_vec())])
        ])
    );
    assert_eq!(
        run(&mut c, &["HTTL", "h", "FIELDS", "2", "a", "b"]),
        Array(vec![Int(-2), Int(-1)])
    );
    assert_eq!(run(&mut c, &["HINCRBY", "h", "a", "5"]), Int(5));
    assert_eq!(
        run(&mut c, &["HPEXPIRETIME", "h", "FIELDS", "1", "a"]),
        Array(vec![Int(-1)])
    );
    assert_eq!(
        ints(&run(&mut c, &["HEXPIREAT", "h", "0", "FIELDS", "1", "a"])),
        vec![2]
    );
    assert_eq!(run(&mut c, &["HGET", "h", "a"]), Null);
}

#[test]
fn field_ttls_survive_rdb_and_aof_restarts() {
    let rdb = temp_path("rdb");
    {
        let engine = Engine::open(4, None).unwrap();
        let mut c = engine.connect(1);
        assert_eq!(run(&mut c, &["HSET", "h", "a", "1", "b", "2"]), Int(2));
        assert_eq!(
            run(
                &mut c,
                &["HPEXPIREAT", "h", "2000000000000", "FIELDS", "1", "a"]
            ),
            Array(vec![Int(1)])
        );
        engine.save(&rdb).unwrap();
    }
    {
        let engine = Engine::load(2, None, None, Some(&rdb)).unwrap();
        let mut c = engine.connect(1);
        assert_eq!(
            run(&mut c, &["HPEXPIRETIME", "h", "FIELDS", "2", "a", "b"]),
            Array(vec![Int(2000000000000), Int(-1)])
        );
        assert_eq!(run(&mut c, &["HSET", "h", "b", "x"]), Int(0));
        assert_eq!(
            run(&mut c, &["HPEXPIRETIME", "h", "FIELDS", "1", "a"]),
            Array(vec![Int(2000000000000)])
        );
    }
    let _ = std::fs::remove_file(&rdb);
    let aof = temp_path("aof");
    {
        let engine = Engine::load(4, None, Some(&aof), None).unwrap();
        let mut c = engine.connect(1);
        assert_eq!(run(&mut c, &["HSET", "h", "a", "1", "b", "2"]), Int(2));
        assert_eq!(
            run(
                &mut c,
                &["HPEXPIREAT", "h", "2000000000000", "FIELDS", "1", "a"]
            ),
            Array(vec![Int(1)])
        );
    }
    {
        let engine = Engine::load(2, None, Some(&aof), None).unwrap();
        let mut c = engine.connect(1);
        assert_eq!(
            run(&mut c, &["HPEXPIRETIME", "h", "FIELDS", "2", "a", "b"]),
            Array(vec![Int(2000000000000), Int(-1)])
        );
    }
    let _ = std::fs::remove_file(&aof);
}
