use rr_commands::Op;
use rr_engine::Engine;
use rr_kernel::Reply::{self, *};

fn op(parts: &[&str]) -> Op {
    Op::parse(parts.iter().map(|s| s.as_bytes().to_vec()).collect()).unwrap()
}

fn run(conn: &mut rr_engine::Connection, parts: &[&str]) -> Reply {
    conn.execute(0, vec![op(parts)], false)
}

#[test]
fn xack_arity_and_missing_targets() {
    assert!(
        Op::parse(
            ["XACK", "s", "g"]
                .iter()
                .map(|s| s.as_bytes().to_vec())
                .collect()
        )
        .is_err()
    );
    assert!(
        Op::parse(
            ["XACK", "s", "g", "1-0"]
                .iter()
                .map(|s| s.as_bytes().to_vec())
                .collect()
        )
        .is_ok()
    );
    let engine = Engine::open(8, None).unwrap();
    let mut c = engine.connect(1);
    assert_eq!(run(&mut c, &["XACK", "absent", "group", "1-0"]), Int(0));
    assert_eq!(
        run(&mut c, &["XADD", "s", "1-0", "f", "v"]),
        Bulk(b"1-0".to_vec())
    );
    assert_eq!(run(&mut c, &["XACK", "s", "group", "1-0"]), Int(0));
    assert_eq!(run(&mut c, &["SET", "str", "v"]), Status("OK"));
    assert!(matches!(
        run(&mut c, &["XACK", "str", "group", "1-0"]),
        Error(e) if e.starts_with("WRONGTYPE")
    ));
}

#[test]
fn xack_parses_before_removing_and_counts_duplicates() {
    let engine = Engine::open(8, None).unwrap();
    let mut c = engine.connect(1);
    assert_eq!(
        run(&mut c, &["XADD", "s", "1-0", "f", "v"]),
        Bulk(b"1-0".to_vec())
    );
    assert_eq!(
        run(&mut c, &["XADD", "s", "2-0", "f", "v"]),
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
        run(&mut c, &["XPENDING", "s", "g"]),
        Array(vec![
            Int(2),
            Bulk(b"1-0".to_vec()),
            Bulk(b"2-0".to_vec()),
            Array(vec![Array(vec![Bulk(b"c".to_vec()), Bulk(b"2".to_vec())])])
        ])
    );
    assert_eq!(
        run(&mut c, &["XACK", "s", "g", "1-0", "bad"]),
        Error("ERR Invalid stream ID specified as stream command argument".into())
    );
    assert_eq!(
        run(&mut c, &["XPENDING", "s", "g"]),
        Array(vec![
            Int(2),
            Bulk(b"1-0".to_vec()),
            Bulk(b"2-0".to_vec()),
            Array(vec![Array(vec![Bulk(b"c".to_vec()), Bulk(b"2".to_vec())])])
        ])
    );
    assert_eq!(
        run(&mut c, &["XACK", "s", "g", "1-0", "9-0", "2-0", "1-0"]),
        Int(2)
    );
    assert_eq!(
        run(&mut c, &["XPENDING", "s", "g"]),
        Array(vec![Int(0), Null, Null, Null])
    );
}
