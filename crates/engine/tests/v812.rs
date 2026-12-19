use rr_commands::Op;
use rr_engine::Engine;
use rr_kernel::RedisCompat;
use rr_kernel::Reply::{self, *};

fn op(parts: &[&str]) -> Op {
    Op::parse(parts.iter().map(|s| s.as_bytes().to_vec()).collect()).unwrap()
}
fn run(conn: &mut rr_engine::Connection, parts: &[&str]) -> Reply {
    conn.execute(0, vec![op(parts)], false)
}

#[test]
fn profile_gates_812_commands_and_hash_extensions() {
    let old = Engine::open(2, None).unwrap();
    let mut c = old.connect(1);
    assert_eq!(
        run(&mut c, &["HSETEX", "h", "FIELDS", "1", "a", "1"]),
        Error(
            "ERR unknown command 'HSETEX', with args beginning with: 'h' 'FIELDS' '1' 'a' '1' "
                .into()
        )
    );
    assert_eq!(run(&mut c, &["SET", "s", "v"]), Status("OK"));
    assert!(matches!(
        run(&mut c, &["HGETDEL", "s", "FIELDS", "1", "a"]),
        Error(e) if e.starts_with("ERR unknown command 'HGETDEL'")
    ));

    let engine = Engine::open(4, None).unwrap();
    engine.set_compat(RedisCompat::V8_12_2);
    let mut c = engine.connect(1);
    assert_eq!(
        run(&mut c, &["HSETEX", "h", "FIELDS", "2", "a", "1", "b", "2"]),
        Int(1)
    );
    assert_eq!(
        run(
            &mut c,
            &["HGETEX", "h", "PERSIST", "FIELDS", "2", "a", "missing"]
        ),
        Array(vec![Bulk(b"1".to_vec()), Null])
    );
    assert_eq!(
        run(
            &mut c,
            &["HSETEX", "h", "PX", "60000", "FIELDS", "1", "a", "3"]
        ),
        Int(1)
    );
    assert!(matches!(
        run(&mut c, &["HPEXPIRETIME", "h", "FIELDS", "1", "a"]),
        Array(ref a) if matches!(a[0], Int(ttl) if ttl > 0)
    ));
    assert_eq!(
        run(&mut c, &["HGETDEL", "h", "FIELDS", "2", "a", "b"]),
        Array(vec![Bulk(b"3".to_vec()), Bulk(b"2".to_vec())])
    );
    assert_eq!(run(&mut c, &["EXISTS", "h"]), Int(0));
    assert_eq!(
        run(&mut c, &["HGETDEL", "h", "FIELDS", "0"]),
        Error("ERR wrong number of arguments for 'hgetdel' command".into())
    );
    assert_eq!(run(&mut c, &["SET", "str", "v"]), Status("OK"));
    assert!(matches!(
        run(&mut c, &["HGETEX", "str", "FIELDS", "1", "a"]),
        Error(e) if e.starts_with("WRONGTYPE")
    ));
    assert!(matches!(
        run(&mut c, &["HGETDEL", "str", "FIELDS", "1", "a"]),
        Error(e) if e.starts_with("WRONGTYPE")
    ));
    assert!(matches!(
        run(&mut c, &["HSETEX", "str", "FIELDS", "1", "a", "1"]),
        Error(e) if e.starts_with("WRONGTYPE")
    ));
}

#[test]
fn profile_gates_812_stream_and_config_commands() {
    let old = Engine::open(2, None).unwrap();
    let mut c = old.connect(1);
    assert!(matches!(
        run(&mut c, &["XACKDEL", "s", "g", "IDS", "1", "1-0"]),
        Error(e) if e.starts_with("ERR unknown command 'XACKDEL'")
    ));
    let engine = Engine::open(4, None).unwrap();
    engine.set_compat(RedisCompat::V8_12_2);
    let mut c = engine.connect(1);
    assert_eq!(
        run(&mut c, &["XADD", "s", "1-0", "f", "v1"]),
        Bulk(b"1-0".to_vec())
    );
    assert_eq!(
        run(&mut c, &["XADD", "s", "2-0", "f", "v2"]),
        Bulk(b"2-0".to_vec())
    );
    assert_eq!(
        run(&mut c, &["XGROUP", "CREATE", "s", "g", "0"]),
        Status("OK")
    );
    assert!(matches!(
        run(
            &mut c,
            &["XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">"]
        ),
        Array(_)
    ));
    assert_eq!(
        run(&mut c, &["XACKDEL", "s", "g", "IDS", "2", "1-0", "9-0"]),
        Array(vec![Int(1), Int(-1)])
    );
    assert_eq!(
        run(&mut c, &["XRANGE", "s", "-", "+"]),
        Array(vec![Array(vec![
            Bulk(b"2-0".to_vec()),
            Array(vec![Bulk(b"f".to_vec()), Bulk(b"v2".to_vec())])
        ])])
    );
    assert_eq!(
        run(&mut c, &["XNACK", "s", "g", "SILENT", "IDS", "1", "2-0"]),
        Int(1)
    );
    assert_eq!(
        run(&mut c, &["XPENDING", "s", "g", "-", "+", "10"]),
        Array(vec![Array(vec![
            Bulk(b"2-0".to_vec()),
            Bulk(Vec::new()),
            Int(-1),
            Int(0)
        ])])
    );
    assert_eq!(
        run(&mut c, &["XCFGSET", "s", "IDMP-DURATION", "120"]),
        Status("OK")
    );
    assert_eq!(
        run(&mut c, &["XCFGSET", "s", "IDMP-DURATION", "0"]),
        Error("ERR IDMP-DURATION must be between 1 and 86400 seconds".into())
    );
    assert_eq!(
        run(&mut c, &["XDELEX", "s", "IDS", "1", "2-0"]),
        Array(vec![Int(1)])
    );
    assert_eq!(run(&mut c, &["XRANGE", "s", "-", "+"]), Array(vec![]));
}
