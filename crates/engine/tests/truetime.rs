use rr_commands::Op;
use rr_engine::Engine;
use rr_kernel::{LeapHandling, Reply, TrueTime, TrueTimeConfig};
use std::{
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}

fn config(commit_wait: bool) -> TrueTimeConfig {
    TrueTimeConfig {
        enabled: true,
        source: "manual".into(),
        base_error_us: 10_000,
        drift_ppm: 0,
        max_sync_age_ms: 60_000,
        max_clock_error_us: 20_000,
        interval_width_us: 40_000,
        leap_handling: LeapHandling::Slew,
        trusted_states: "synchronized,free_running".into(),
        commit_wait,
        max_wait_ms: 100,
        trace_file: None,
    }
}

fn sync(clock: &TrueTime) {
    let now = now_ns();
    clock.sync(now - 10_000_000, now + 10_000_000).unwrap();
}

fn op(parts: &[&str]) -> Op {
    let args: Vec<Vec<u8>> = parts.iter().map(|s| s.as_bytes().to_vec()).collect();
    Op::parse(args).unwrap()
}

fn run(conn: &mut rr_engine::Connection, parts: &[&str]) -> Reply {
    conn.execute(0, vec![op(parts)], false)
}

fn text(r: Reply) -> String {
    match r {
        Reply::Bulk(b) => String::from_utf8_lossy(&b).to_string(),
        Reply::Simple(s) => s,
        Reply::Status(s) => s.to_string(),
        Reply::Error(e) => format!("ERR:{e}"),
        Reply::Int(i) => i.to_string(),
        Reply::Null => "nil".into(),
        other => format!("{other:?}"),
    }
}

fn is_err_containing(r: &Reply, needle: &str) -> bool {
    matches!(r, Reply::Error(e) if e.contains(needle))
}

#[test]
fn expiry_is_not_premature_and_absolute_deadline_uses_earliest() {
    let clock = TrueTime::new(config(false)).unwrap();
    let engine = Engine::open_with_clock(2, None, clock.clone()).unwrap();
    let mut conn = engine.connect(1);
    sync(&clock);
    assert_eq!(
        run(&mut conn, &["SET", "k", "v", "PX", "50"]),
        Reply::Status("OK")
    );
    assert_eq!(text(run(&mut conn, &["GET", "k"])), "v");
    let pttl = match run(&mut conn, &["PTTL", "k"]) {
        Reply::Int(n) => n,
        other => panic!("unexpected pttl {other:?}"),
    };
    assert!((0..=50).contains(&pttl), "pttl lower bound {pttl}");
    thread::sleep(Duration::from_millis(60));
    assert_eq!(text(run(&mut conn, &["GET", "k"])), "v");
    thread::sleep(Duration::from_millis(25));
    assert_eq!(run(&mut conn, &["GET", "k"]), Reply::Null);

    sync(&clock);
    let bounds = clock.sample().bounds_ms();
    let deadline = bounds.midpoint_ms() + 3;
    assert_eq!(run(&mut conn, &["SET", "a", "v"]), Reply::Status("OK"));
    assert_eq!(
        run(&mut conn, &["PEXPIREAT", "a", &deadline.to_string()]),
        Reply::Int(1)
    );
    assert_eq!(text(run(&mut conn, &["GET", "a"])), "v");
    assert_eq!(run(&mut conn, &["PTTL", "a"]), Reply::Int(0));
    thread::sleep(Duration::from_millis(30));
    assert_eq!(run(&mut conn, &["GET", "a"]), Reply::Null);
}

#[test]
fn untrusted_clock_gates_deadline_keys_and_time_claims() {
    let clock = TrueTime::new(config(false)).unwrap();
    let engine = Engine::open_with_clock(2, None, clock.clone()).unwrap();
    let mut conn = engine.connect(1);
    sync(&clock);
    assert_eq!(
        run(&mut conn, &["SET", "gated", "v", "PX", "100000"]),
        Reply::Status("OK")
    );
    assert_eq!(
        run(&mut conn, &["SET", "gated2", "v", "PX", "100000"]),
        Reply::Status("OK")
    );
    assert_eq!(run(&mut conn, &["SET", "plain", "v"]), Reply::Status("OK"));
    assert!(matches!(
        run(&mut conn, &["XADD", "s", "*", "f", "v"]),
        Reply::Bulk(_)
    ));
    assert_eq!(
        run(&mut conn, &["XADD", "s", "4000000000000-0", "f", "v"]),
        Reply::Bulk(b"4000000000000-0".to_vec())
    );
    clock
        .set_state(rr_kernel::ClockState::Unsynchronized)
        .unwrap();
    assert!(is_err_containing(
        &run(&mut conn, &["GET", "gated"]),
        "CLOCK_UNTRUSTED"
    ));
    assert!(is_err_containing(
        &run(&mut conn, &["SET", "gated", "x", "PX", "1000"]),
        "CLOCK_UNTRUSTED"
    ));
    assert!(is_err_containing(
        &run(&mut conn, &["TIME"]),
        "CLOCK_UNTRUSTED"
    ));
    assert!(is_err_containing(
        &run(&mut conn, &["XADD", "s", "*", "f", "v2"]),
        "CLOCK_UNTRUSTED"
    ));
    assert_eq!(
        run(&mut conn, &["XADD", "s", "4000000000001-0", "f", "v2"]),
        Reply::Bulk(b"4000000000001-0".to_vec())
    );
    assert_eq!(run(&mut conn, &["SET", "plain", "v2"]), Reply::Status("OK"));
    assert_eq!(text(run(&mut conn, &["GET", "plain"])), "v2");
    assert_eq!(run(&mut conn, &["DEL", "gated"]), Reply::Int(1));
    let mut ops = vec![op(&["SET", "txplain", "x"]), op(&["GET", "gated2"])];
    let r = conn.execute(0, std::mem::take(&mut ops), true);
    assert!(is_err_containing(&r, "CLOCK_UNTRUSTED"));
    assert_eq!(run(&mut conn, &["GET", "txplain"]), Reply::Null);
    sync(&clock);
    assert_eq!(text(run(&mut conn, &["GET", "gated2"])), "v");
    assert!(matches!(run(&mut conn, &["TIME"]), Reply::Array(_)));
}

#[test]
fn bounded_clock_sweep_updates_memory_accounting() {
    let clock = TrueTime::new(config(false)).unwrap();
    let engine = Engine::open_with_clock(2, None, clock.clone()).unwrap();
    sync(&clock);
    engine.set_maxmemory(500);
    engine.set_maxmemory_policy(rr_engine::MemoryPolicy::AllKeysLru);
    let mut conn = engine.connect(1);
    let payload = "x".repeat(100);
    assert_eq!(run(&mut conn, &["SET", "a", &payload]), Reply::Status("OK"));
    assert_eq!(
        run(&mut conn, &["SET", "t", &payload, "PX", "50"]),
        Reply::Status("OK")
    );
    assert_eq!(engine.used_memory(), 330);
    thread::sleep(Duration::from_millis(80));
    sync(&clock);
    assert_eq!(run(&mut conn, &["GET", "t"]), Reply::Null);
    assert_eq!(engine.used_memory(), 165);
    assert_eq!(text(run(&mut conn, &["GET", "a"])), payload);
}

#[test]
fn stream_auto_ids_use_upper_bound_and_clamp_sequence() {
    let clock = TrueTime::new(config(false)).unwrap();
    let engine = Engine::open_with_clock(2, None, clock.clone()).unwrap();
    let mut conn = engine.connect(1);
    sync(&clock);
    let before = clock.sample().bounds_ms();
    let id = match run(&mut conn, &["XADD", "s", "*", "f", "v"]) {
        Reply::Bulk(b) => String::from_utf8_lossy(&b).to_string(),
        other => panic!("unexpected xadd {other:?}"),
    };
    let after = clock.sample().bounds_ms();
    let ms: i64 = id.split('-').next().unwrap().parse().unwrap();
    assert!(
        ms >= before.earliest_ms && ms <= after.latest_ms,
        "{id} outside interval"
    );
    assert_eq!(
        run(&mut conn, &["XADD", "s", "4000000000000-0", "f", "v"]),
        Reply::Bulk(b"4000000000000-0".to_vec())
    );
    assert_eq!(
        run(&mut conn, &["XADD", "s", "*", "f", "v"]),
        Reply::Bulk(b"4000000000000-1".to_vec())
    );
    assert_eq!(
        run(
            &mut conn,
            &["XADD", "s", "4000000000001-18446744073709551615", "f", "v"]
        ),
        Reply::Bulk(b"4000000000001-18446744073709551615".to_vec())
    );
    assert!(matches!(
        run(&mut conn, &["XADD", "s", "*", "f", "v"]),
        Reply::Error(_)
    ));
}

#[test]
fn watch_expiry_uses_definite_expiry_and_backward_time_cannot_resurrect() {
    let clock = TrueTime::new(config(false)).unwrap();
    let engine = Engine::open_with_clock(1, None, clock.clone()).unwrap();
    let mut conn = engine.connect(1);
    sync(&clock);
    assert_eq!(
        run(&mut conn, &["SET", "w", "v", "PX", "10"]),
        Reply::Status("OK")
    );
    conn.watch(0, &[b"w".to_vec()]);
    thread::sleep(Duration::from_millis(35));
    assert!(matches!(
        conn.execute(0, vec![op(&["SET", "other", "1"])], true),
        Reply::Abort
    ));
    assert_eq!(run(&mut conn, &["GET", "w"]), Reply::Null);
    let future = now_ns() - 30_000_000;
    assert!(is_err_containing(
        &match clock.sync(future - 1_000_000, future + 1_000_000) {
            Ok(()) => Reply::Status("OK"),
            Err(e) => Reply::Error(e.to_string()),
        },
        "DISRUPTED"
    ));
    assert_eq!(run(&mut conn, &["GET", "w"]), Reply::Null);
}

#[test]
fn commit_wait_delays_visibility_and_aborts_on_loss_of_trust() {
    let clock = TrueTime::new(config(true)).unwrap();
    let engine = Engine::open_with_clock(2, None, clock.clone()).unwrap();
    sync(&clock);
    let writer_engine = engine.clone();
    let started = Instant::now();
    let handle = thread::spawn(move || {
        let mut c = writer_engine.connect(2);
        let r = run(&mut c, &["SET", "vis", "1"]);
        (r, started.elapsed())
    });
    let result = handle.join().unwrap();
    assert_eq!(result.0, Reply::Status("OK"));
    assert!(
        result.1 >= Duration::from_millis(15),
        "commit-wait too short: {:?}",
        result.1
    );
    let mut reader = engine.connect(3);
    assert_eq!(text(run(&mut reader, &["GET", "vis"])), "1");

    let clock2 = TrueTime::new(config(true)).unwrap();
    let engine2 = Engine::open_with_clock(2, None, clock2.clone()).unwrap();
    sync(&clock2);
    let w = engine2.clone();
    let handle = thread::spawn(move || {
        let mut c = w.connect(4);
        run(&mut c, &["SET", "pending", "1"])
    });
    thread::sleep(Duration::from_millis(5));
    clock2
        .set_state(rr_kernel::ClockState::Unsynchronized)
        .unwrap();
    let reply = handle.join().unwrap();
    assert!(is_err_containing(&reply, "CLOCK_UNTRUSTED"));
    let mut r = engine2.connect(5);
    assert_eq!(run(&mut r, &["GET", "pending"]), Reply::Null);

    let err = engine2
        .clock()
        .commit_wait(engine2.clock().sample().latest_ms() + 100, Some(0));
    assert!(err.is_err());
}

#[test]
fn locks_use_bounded_leases_tokens_and_monotonic_handoff() {
    let clock = TrueTime::new(config(false)).unwrap();
    let engine = Engine::open_with_clock(1, None, clock.clone()).unwrap();
    sync(&clock);
    let args =
        |parts: &[&str]| -> Vec<Vec<u8>> { parts.iter().map(|s| s.as_bytes().to_vec()).collect() };
    let token_of = |r: &Reply| -> String {
        let Reply::Map(items) = r else {
            panic!("expected map, got {r:?}");
        };
        let mut i = 0;
        while i + 1 < items.len() {
            if matches!(&items[i], Reply::Bulk(b) if b == b"token")
                && let Reply::Bulk(b) = &items[i + 1]
            {
                return String::from_utf8_lossy(b).to_string();
            }
            i += 2;
        }
        panic!("no token in {r:?}");
    };
    let acquire = engine.locks_command(&args(&["REDIX.LOCK", "ACQUIRE", "res", "10"]));
    assert!(matches!(acquire, Reply::Map(_)), "{acquire:?}");
    let token = token_of(&acquire);
    assert!(is_err_containing(
        &engine.locks_command(&args(&["REDIX.LOCK", "ACQUIRE", "res", "10"])),
        "LOCK_HELD"
    ));
    assert!(matches!(
        engine.locks_command(&args(&["REDIX.LOCK", "RENEW", "res", &token, "10"])),
        Reply::Map(_)
    ));
    assert_eq!(
        engine.locks_command(&args(&["REDIX.LOCK", "RELEASE", "res", &token])),
        Reply::Int(1)
    );
    let first = token_of(&engine.locks_command(&args(&["REDIX.LOCK", "ACQUIRE", "res2", "10"])));
    thread::sleep(Duration::from_millis(40));
    let second_reply = engine.locks_command(&args(&["REDIX.LOCK", "ACQUIRE", "res2", "10"]));
    let second = token_of(&second_reply);
    assert!(second.parse::<u64>().unwrap() > first.parse::<u64>().unwrap());
    clock
        .set_state(rr_kernel::ClockState::Unsynchronized)
        .unwrap();
    assert!(is_err_containing(
        &engine.locks_command(&args(&["REDIX.LOCK", "ACQUIRE", "res3", "10"])),
        "CLOCK_UNTRUSTED"
    ));
    assert_eq!(
        engine.locks_command(&args(&["REDIX.LOCK", "RELEASE", "res2", &second])),
        Reply::Int(1)
    );
    assert!(matches!(
        engine.locks_command(&args(&["REDIX.LOCK", "INSPECT", "res2"])),
        Reply::Map(_)
    ));
}

#[test]
fn rdb_load_gates_deadline_keys_until_trusted() {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("truetime-{}.rdb", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let clock = TrueTime::new(config(false)).unwrap();
    let engine = Engine::open_with_clock(2, None, clock.clone()).unwrap();
    let mut conn = engine.connect(1);
    sync(&clock);
    assert_eq!(
        run(&mut conn, &["SET", "ttl", "v", "PX", "60000"]),
        Reply::Status("OK")
    );
    assert_eq!(run(&mut conn, &["SET", "plain", "p"]), Reply::Status("OK"));
    assert!(matches!(
        run(&mut conn, &["XADD", "s", "*", "f", "v"]),
        Reply::Bulk(_)
    ));
    engine.save(&path).unwrap();
    drop(engine);

    let fresh = TrueTime::new(config(false)).unwrap();
    let loaded = Engine::load_with_clock(2, None, None, Some(&path), fresh.clone()).unwrap();
    let mut c = loaded.connect(2);
    assert!(is_err_containing(
        &run(&mut c, &["GET", "ttl"]),
        "CLOCK_UNTRUSTED"
    ));
    assert_eq!(text(run(&mut c, &["GET", "plain"])), "p");
    sync(&fresh);
    assert_eq!(text(run(&mut c, &["GET", "ttl"])), "v");
    assert_eq!(run(&mut c, &["XLEN", "s"]), Reply::Int(1));
    let _ = std::fs::remove_file(path);
}
