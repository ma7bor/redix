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

#[test]
fn two_key_commands_validate_before_mutation() {
    for profile in RedisCompat::ALL {
        let e = Engine::open(8, None).unwrap();
        e.set_compat(profile);
        let mut c = e.connect(1);
        let mut call = |a: &[&str]| run(&mut c, a);
        assert_eq!(call(&["MSET", "x", "abc", "y", "abb"]), Status("OK"));
        assert_eq!(call(&["LCS", "x", "y"]), Bulk(b"ab".to_vec()));
        assert_eq!(call(&["LCS", "x", "y", "len"]), Int(2));
        assert!(matches!(
            call(&["LCS", "x", "y", "idx", "withmatchlen"]),
            Map(_)
        ));
        call(&["ZADD", "z", "3", "a", "1", "b"]);
        assert_eq!(
            call(&["ZMPOP", "2", "q", "z", "MIN"]),
            Array(vec![
                Reply::bulk("z"),
                Array(vec![Array(vec![Reply::bulk("b"), Double(1.)])])
            ])
        );
        if !profile.supports_8_12() {
            for args in [
                &["ARLEN", "q"][..],
                &["SADDEX", "q", "MEMBERS", "1", "a"],
                &["INCREX", "q"],
                &["ZMOVE", "z", "q", "MIN"],
            ] {
                assert!(matches!(call(args),Error(e) if e.starts_with("ERR unknown command")));
            }
            assert!(matches!(
                call(&["SET", "x", "new", "IFEQ", "abc"]),
                Error(_)
            ));
            continue;
        }
        assert!(matches!(call(&["ZMOVE", "z", "x", "MIN"]), Error(_)));
        assert_eq!(call(&["ZCARD", "z"]), Int(1));
        assert_eq!(
            call(&["ZMOVE", "z", "dst", "MAX"]),
            Array(vec![Array(vec![Reply::bulk("a"), Double(3.)])])
        );
        assert_eq!(call(&["EXISTS", "z"]), Int(0));
        call(&["RPUSH", "l", "a", "b"]);
        assert_eq!(
            call(&["LMOVEM", "l", "d", "LEFT", "LEFT", "EXACTLY", "3", "OBO"]),
            Abort
        );
        assert_eq!(
            call(&["LMOVEM", "l", "d", "LEFT", "LEFT", "COUNT", "3", "OBO"]),
            Array(vec![Reply::bulk("b"), Reply::bulk("a")])
        );
    }
}

#[test]
fn versioned_strings_check_conditions_and_ranges() {
    let e = Engine::open(8, None).unwrap();
    e.set_compat(RedisCompat::V8_12_2);
    let mut c = e.connect(1);
    let mut call = |a: &[&str]| run(&mut c, a);
    assert_eq!(
        call(&["MSETEX", "2", "a", "old", "b", "2", "NX", "PX", "60000"]),
        Int(1)
    );
    assert_eq!(call(&["MSETEX", "2", "a", "bad", "c", "v", "NX"]), Int(0));
    assert_eq!(call(&["GET", "c"]), Null);
    assert_eq!(
        call(&["SET", "a", "new", "IFEQ", "bad", "GET"]),
        Reply::bulk("old")
    );
    assert_eq!(call(&["SET", "a", "new", "IFNE", "old"]), Null);
    assert_eq!(call(&["DELEX", "a", "IFEQ", "old"]), Int(1));
    assert_eq!(
        call(&["INCREX", "b", "BYINT", "10", "UBOUND", "5", "SATURATE"]),
        Array(vec![Int(5), Int(3)])
    );
    assert!(matches!(call(&["PTTL","b"]),Int(n) if n>0));
    call(&["SETBIT", "bits", "2", "1"]);
    call(&["SETBIT", "bits", "5", "1"]);
    assert_eq!(
        call(&["BITRANGEINTARRAY", "bits", "0", "-1", "LIMIT", "1"]),
        Array(vec![Int(2), Int(5)])
    );
    assert_eq!(
        call(&["BITRANGEINTARRAY", "bits", "0", "-1", "BIT", "LIMIT", "1"]),
        Array(vec![Int(2)])
    );
}

#[test]
fn sparse_array_and_member_deadlines_survive_aof_replay() {
    let path = std::env::temp_dir().join(format!("rr-sparse-{}.aof", std::process::id()));
    assert!(!path.exists());
    let open = || {
        let e = Engine::load(4, None, Some(&path), None).unwrap();
        e.set_compat(RedisCompat::V8_12_2);
        e.connect(1)
    };
    {
        let mut c = open();
        let mut call = |a: &[&str]| run(&mut c, a);
        assert_eq!(call(&["ARSET", "ar", "100000000", "tail"]), Int(1));
        assert_eq!(call(&["ARINSERT", "ar", "first", "second"]), Int(1));
        assert_eq!(call(&["ARDEL", "ar", "0"]), Int(1));
        assert!(matches!(
            call(&["ARGETRANGE", "ar", "0", "100000000"]),
            Error(_)
        ));
        assert_eq!(
            call(&[
                "SADDEX",
                "s",
                "PXAT",
                "3000000000000",
                "MEMBERS",
                "2",
                "a",
                "b"
            ]),
            Int(1)
        );
        assert_eq!(call(&["SADD", "s", "c"]), Int(1));
        assert_eq!(call(&["SMOVE", "s", "d", "a"]), Int(1));
        assert_eq!(call(&["SUNIONCARD", "2", "s", "d"]), Int(3));
        assert_eq!(call(&["SDIFFCARD", "2", "s", "d"]), Int(2));
    }
    {
        let mut c = open();
        let mut call = |a: &[&str]| run(&mut c, a);
        assert_eq!(call(&["ARLEN", "ar"]), Int(100000001));
        assert_eq!(call(&["ARNEXT", "ar"]), Int(2));
        assert_eq!(
            call(&["ARMGET", "ar", "0", "1", "100000000"]),
            Array(vec![Null, Reply::bulk("second"), Reply::bulk("tail")])
        );
        assert_eq!(
            call(&["SPEXPIRETIME", "s", "MEMBERS", "3", "a", "b", "c"]),
            Array(vec![Int(-2), Int(3000000000000), Int(-1)])
        );
        assert_eq!(
            call(&["SPEXPIRETIME", "d", "MEMBERS", "1", "a"]),
            Array(vec![Int(3000000000000)])
        );
        assert_eq!(
            call(&["SPERSIST", "d", "MEMBERS", "1", "a"]),
            Array(vec![Int(1)])
        );
        assert_eq!(
            call(&["SEXPIREAT", "s", "1", "MEMBERS", "2", "b", "c"]),
            Array(vec![Int(2), Int(2)])
        );
        assert_eq!(call(&["EXISTS", "s"]), Int(0));
    }
    std::fs::remove_file(path).unwrap();
}
