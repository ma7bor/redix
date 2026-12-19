use rr_commands::Op;
use rr_engine::Engine;
use rr_kernel::Reply::{self, *};
use std::time::{Duration, Instant};

fn op(parts: &[&str]) -> Op {
    Op::parse(parts.iter().map(|s| s.as_bytes().to_vec()).collect()).unwrap()
}

fn run(conn: &mut rr_engine::Connection, parts: &[&str]) -> Reply {
    conn.execute(0, vec![op(parts)], false)
}

fn blocking(conn: &mut rr_engine::Connection, parts: &[&str]) -> Reply {
    conn.blocking_as("default", 0, &op(parts))
}

fn error_contains(reply: &Reply, needle: &str) -> bool {
    matches!(reply, Error(e) if e.contains(needle))
}

#[test]
fn wait_argument_errors_and_nonblocking_contexts() {
    let engine = Engine::open(4, None).unwrap();
    let mut c = engine.connect(1);
    assert_eq!(blocking(&mut c, &["WAIT", "0", "0"]), Int(0));
    assert_eq!(blocking(&mut c, &["WAIT", "-1", "0"]), Int(0));
    assert!(error_contains(
        &blocking(&mut c, &["WAIT", "1", "-1"]),
        "timeout is negative"
    ));
    assert!(error_contains(
        &blocking(&mut c, &["WAIT", "1", "9223372036854775808"]),
        "timeout is not an integer or out of range"
    ));
    assert!(error_contains(
        &blocking(&mut c, &["WAIT", "1", "9223372036854775807"]),
        "timeout is out of range"
    ));
    assert_eq!(
        blocking(&mut c, &["WAITAOF", "0", "0", "0"]),
        Array(vec![Int(0), Int(0)])
    );
    assert!(error_contains(
        &blocking(&mut c, &["WAITAOF", "1", "0", "0"]),
        "WAITAOF cannot be used when numlocal is set but appendonly is disabled"
    ));
    assert_eq!(
        blocking(&mut c, &["WAITAOF", "2", "0", "0"]),
        Error("ERR value is out of range, value must between 0 and 1".into())
    );
    assert_eq!(
        blocking(&mut c, &["WAITAOF", "-1", "0", "0"]),
        Error("ERR value is out of range, value must between 0 and 1".into())
    );
    assert_eq!(
        blocking(&mut c, &["WAITAOF", "0", "-1", "0"]),
        Error("ERR value is out of range, must be positive".into())
    );
    assert_eq!(
        blocking(&mut c, &["WAITAOF", "0", "0", "-1"]),
        Error("ERR timeout is negative".into())
    );
    let started = Instant::now();
    assert_eq!(blocking(&mut c, &["WAIT", "1", "30"]), Int(0));
    assert!(started.elapsed() >= Duration::from_millis(15));
    let started = Instant::now();
    assert_eq!(
        blocking(&mut c, &["WAITAOF", "0", "1", "30"]),
        Array(vec![Int(0), Int(0)])
    );
    assert!(started.elapsed() >= Duration::from_millis(15));
    let mut ops = vec![
        op(&["SET", "tx", "1"]),
        op(&["WAIT", "1", "0"]),
        op(&["WAITAOF", "0", "0", "0"]),
    ];
    assert_eq!(
        c.execute(0, std::mem::take(&mut ops), true),
        Array(vec![Status("OK"), Int(0), Array(vec![Int(0), Int(0)])])
    );
    assert_eq!(
        run(&mut c, &["EVAL", "return redis.pcall('wait','0','0')", "0"]),
        Int(0)
    );
    assert_eq!(
        run(
            &mut c,
            &["EVAL", "return redis.pcall('waitaof','0','0','0')", "0"]
        ),
        Array(vec![Int(0), Int(0)])
    );
    assert!(error_contains(
        &run(
            &mut c,
            &["EVAL", "return redis.pcall('waitaof','1','0','0')", "0"]
        ),
        "appendonly is disabled"
    ));
}

#[test]
fn replica_role_error_precedence() {
    let engine = Engine::open(2, None).unwrap();
    engine
        .replica_flag()
        .store(true, std::sync::atomic::Ordering::Release);
    let mut c = engine.connect(1);
    assert!(error_contains(
        &blocking(&mut c, &["WAIT", "1", "-1"]),
        "WAIT cannot be used with replica instances"
    ));
    assert!(error_contains(
        &blocking(&mut c, &["WAITAOF", "0", "1", "0"]),
        "WAITAOF cannot be used with replica instances"
    ));
    assert!(error_contains(
        &blocking(&mut c, &["WAITAOF", "1", "0", "0"]),
        "WAITAOF cannot be used with replica instances"
    ));
    assert_eq!(
        blocking(&mut c, &["WAITAOF", "2", "0", "0"]),
        Error("ERR value is out of range, value must between 0 and 1".into())
    );
}

#[test]
fn aof_local_sync_state_and_concurrent_writers() {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("wait-sync");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("wait-{}.aof", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let engine = Engine::load(4, None, Some(&path), None).unwrap();
    let mut c = engine.connect(1);
    assert_eq!(
        blocking(&mut c, &["WAITAOF", "1", "0", "0"]),
        Array(vec![Int(1), Int(0)])
    );
    assert_eq!(run(&mut c, &["SET", "x", "1"]), Status("OK"));
    assert_eq!(
        blocking(&mut c, &["WAITAOF", "1", "0", "0"]),
        Array(vec![Int(1), Int(0)])
    );
    let handles: Vec<_> = (0..8)
        .map(|i| {
            let engine = engine.clone();
            std::thread::spawn(move || {
                let mut conn = engine.connect(100 + i);
                for j in 0..20 {
                    assert_eq!(
                        run(&mut conn, &["SET", &format!("k{i}"), &j.to_string()]),
                        Status("OK")
                    );
                    assert_eq!(
                        blocking(&mut conn, &["WAITAOF", "1", "0", "0"]),
                        Array(vec![Int(1), Int(0)])
                    );
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(
        run(
            &mut c,
            &["MGET", "k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"]
        ),
        Array((0..8).map(|_| Bulk(b"19".to_vec())).collect())
    );
    drop(c);
    drop(engine);
    let _ = std::fs::remove_file(&path);
}
