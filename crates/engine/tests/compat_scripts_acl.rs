use rr_commands::Op;
use rr_engine::{Engine, MemoryPolicy};
use rr_kernel::RedisCompat;
use rr_kernel::Reply::{self, *};

fn op(parts: &[&str]) -> Op {
    Op::parse(parts.iter().map(|s| s.as_bytes().to_vec()).collect()).unwrap()
}
fn run(conn: &mut rr_engine::Connection, parts: &[&str]) -> Reply {
    conn.execute(0, vec![op(parts)], false)
}
fn eval(conn: &mut rr_engine::Connection, script: &str) -> Reply {
    run(conn, &["EVAL", script, "0"])
}
fn field<'a>(fields: &'a [Reply], name: &[u8]) -> Option<&'a Reply> {
    fields
        .chunks_exact(2)
        .find(|pair| matches!(&pair[0], Bulk(b) if b == name))
        .map(|pair| &pair[1])
}

#[test]
fn script_api_edges_and_errors() {
    let engine = Engine::open(2, None).unwrap();
    let mut conn = engine.connect(1);
    assert_eq!(
        run(
            &mut conn,
            &["EVAL_RO", "return redis.call('get','missing')", "0"]
        ),
        Null
    );
    assert!(matches!(
        run(&mut conn, &["EVAL_RO", "return redis.call('set','x','1')", "0"]),
        Error(e) if e.starts_with("ERR Write commands are not allowed from read-only scripts.")
            && !e.contains("stack traceback")
    ));
    assert_eq!(
        run(
            &mut conn,
            &["EVAL_RO", "return redis.pcall('set','x','1')", "0"]
        ),
        Error("ERR Write commands are not allowed from read-only scripts.".into())
    );
    assert!(matches!(
        eval(&mut conn, "return redis.set_repl(4)"),
        Error(e) if e.starts_with("ERR Invalid replication flags.")
            && !e.contains("stack traceback")
    ));
    assert_eq!(eval(&mut conn, "return redis.set_repl(3)"), Null);
    assert_eq!(eval(&mut conn, "return redis.setresp('3')"), Null);
    assert!(matches!(
        eval(&mut conn, "return redis.setresp(4)"),
        Error(e) if e.starts_with("ERR RESP version must be 2 or 3.")
    ));
    assert_eq!(
        eval(&mut conn, "return redis.sha1hex(123)"),
        Bulk(b"40bd001563085fc35165329ea1ff5c5ecbdbbeef".to_vec())
    );
    assert_eq!(
        eval(&mut conn, "return redis.error_reply('custom')"),
        Error("ERR custom".into())
    );
    assert_eq!(
        eval(&mut conn, "return redis.status_reply(123)"),
        Error("ERR wrong number or type of arguments".into())
    );
    assert_eq!(
        eval(
            &mut conn,
            "math.randomseed(1); return {math.random(10), math.random(10), math.random(5,10)}"
        ),
        Array(vec![Int(1), Int(5), Int(10)])
    );
    assert!(matches!(
        eval(&mut conn, "return type(debug)"),
        Error(e) if e.contains("nonexistent global variable 'debug'")
    ));
    assert!(matches!(
        eval(&mut conn, "local ok,e=pcall(function() return redis.call('get') end); return tostring(e)"),
        Bulk(b) if b == b"ERR Wrong number of args calling Redis command from script"
    ));
    assert!(matches!(
        eval(&mut conn, "return redis.call('acl','whoami')"),
        Error(e) if e.starts_with("ERR This Redis command is not allowed from script")
    ));
    assert!(matches!(
        eval(&mut conn, "return redis.call('unwatch')"),
        Error(e) if e.starts_with("ERR This Redis command is not allowed from script")
    ));

    engine.set_compat(RedisCompat::V8_12_2);
    assert_eq!(
        eval(&mut conn, "return redis.REDIS_VERSION"),
        Bulk(b"8.12.2".to_vec())
    );
    assert_eq!(
        eval(&mut conn, "return redis.REDIS_VERSION_NUM"),
        Int((8 << 16) | (12 << 8) | 2)
    );
}

#[test]
fn script_acl_checks_and_logging() {
    let engine = Engine::open(2, None).unwrap();
    let acl = engine.acl();
    let rules: Vec<Vec<u8>> = ["on", ">pw", "+eval", "+get", "~allowed", "resetchannels"]
        .iter()
        .map(|s| s.as_bytes().to_vec())
        .collect();
    acl.set_user("alice", &rules).unwrap();
    let mut conn = engine.connect(1);
    let r = conn.execute_as(
        "alice",
        0,
        vec![op(&[
            "EVAL",
            "return redis.acl_check_cmd('get','allowed')",
            "0",
        ])],
        false,
    );
    assert_eq!(r, Int(1));
    let denied = conn.execute_as(
        "alice",
        0,
        vec![op(&[
            "EVAL",
            "return redis.acl_check_cmd('get','denied')",
            "0",
        ])],
        false,
    );
    assert_eq!(denied, Null);
    assert!(matches!(
        conn.execute_as(
            "alice",
            0,
            vec![op(&[
                "EVAL",
                "return redis.acl_check_cmd('nosuch','x')",
                "0",
            ])],
            false,
        ),
        Error(e) if e.starts_with("ERR Invalid command passed to redis.acl_check_cmd()")
    ));
    let check = conn.execute_as(
        "alice",
        0,
        vec![op(&["EVAL", "return redis.call('set','allowed','1')", "0"])],
        false,
    );
    assert!(
        matches!(&check, Error(e) if e.starts_with("ERR ACL failure in script:")),
        "{check:?}"
    );
    let log = acl.log_reply(Some(10));
    let Array(entries) = log else {
        panic!("expected ACL log array");
    };
    assert_eq!(entries.len(), 1);
    let Map(fields) = &entries[0] else {
        panic!("expected map entry");
    };
    assert_eq!(field(fields, b"reason"), Some(&Bulk(b"command".to_vec())));
    assert_eq!(field(fields, b"context"), Some(&Bulk(b"lua".to_vec())));
    assert_eq!(field(fields, b"object"), Some(&Bulk(b"set".to_vec())));
    assert_eq!(field(fields, b"username"), Some(&Bulk(b"alice".to_vec())));
}

#[test]
fn function_flags_oom_and_readonly() {
    let engine = Engine::open(2, None).unwrap();
    let lib = b"#!lua name=fns\n\
redis.register_function{function_name='ro',callback=function(k,a) return redis.call('set','x','1') end,flags={'no-writes'}}\n\
redis.register_function{function_name='oom',callback=function(k,a) redis.call('set','d',string.rep('y',80)); return 1 end,flags={'allow-oom'}}\n\
redis.register_function('rw',function(k,a) return 2 end)\n";
    engine
        .scripts()
        .load_library_compat(lib, false, "7.4.7")
        .unwrap();
    let mut conn = engine.connect(1);
    assert!(matches!(
        run(&mut conn, &["FCALL_RO", "rw", "0"]),
        Error(e) if e == "ERR Can not execute a script with write flag using *_ro command."
    ));
    assert!(matches!(
        run(&mut conn, &["FCALL", "ro", "0"]),
        Error(e) if e.starts_with("ERR Write commands are not allowed from read-only scripts.")
    ));
    assert!(matches!(
        run(&mut conn, &["FCALL_RO", "ro", "0"]),
        Error(e) if e.starts_with("ERR Write commands are not allowed from read-only scripts.")
    ));
    engine.set_maxmemory(340);
    engine.set_maxmemory_policy(MemoryPolicy::NoEviction);
    let v = "x".repeat(80);
    for k in ["a", "b", "c"] {
        assert_eq!(run(&mut conn, &["SET", k, &v]), Status("OK"));
    }
    assert!(matches!(run(&mut conn, &["FCALL", "rw", "0"]), Int(2)));
    assert_eq!(run(&mut conn, &["FCALL", "oom", "0"]), Int(1));
    assert_eq!(run(&mut conn, &["GET", "d"]), Bulk(b"y".repeat(80)));
}

#[test]
fn lua_time_limit_is_configurable() {
    let engine = Engine::open(2, None).unwrap();
    assert_eq!(engine.lua_time_limit(), 5000);
    engine.set_lua_time_limit(25);
    let mut conn = engine.connect(1);
    let started = std::time::Instant::now();
    assert!(matches!(
        eval(&mut conn, "while true do end"),
        Error(e) if e == "ERR Script exceeded time limit"
    ));
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
}

#[test]
fn acl_dryrun_log_and_auth_edges() {
    let engine = Engine::open(2, None).unwrap();
    let acl = engine.acl();
    let rules: Vec<Vec<u8>> = ["on", ">pw", "+get", "~allowed"]
        .iter()
        .map(|s| s.as_bytes().to_vec())
        .collect();
    acl.set_user("u", &rules).unwrap();
    let get_allowed = Op {
        name: "GET".into(),
        args: vec![b"allowed".to_vec()],
    };
    let get_denied = Op {
        name: "GET".into(),
        args: vec![b"denied".to_vec()],
    };
    assert_eq!(acl.dryrun("u", &get_allowed), Status("OK"));
    assert!(matches!(
        acl.dryrun("u", &get_denied),
        Bulk(b) if String::from_utf8_lossy(&b).contains("has no permissions to access the 'denied' key")
    ));
    let unknown = Op {
        name: "NOT-A-COMMAND".into(),
        args: vec![],
    };
    assert_eq!(
        acl.dryrun("u", &unknown),
        Error("ERR Command 'not-a-command' not found".into())
    );
    assert_eq!(
        acl.dryrun("missing", &get_allowed),
        Error("ERR User 'missing' not found".into())
    );
    let off_rules: Vec<Vec<u8>> = ["off", "+get", "~*"]
        .iter()
        .map(|s| s.as_bytes().to_vec())
        .collect();
    acl.set_user("offuser", &off_rules).unwrap();
    assert_eq!(acl.dryrun("offuser", &get_allowed), Status("OK"));
    assert!(matches!(
        acl.set_user("u2", &[b"-@nosuch".to_vec()]),
        Err(Reply::Error(e)) if e.contains("Unknown command or category name in ACL")
    ));
    // Explicit username nopass accepts any password; one-argument AUTH on the
    // default nopass user still reports the special configuration error.
    assert!(acl.authenticate(Some("default"), b"anything").is_ok());
    assert!(acl.authenticate(None, b"anything").is_err());

    acl.log_reset();
    acl.record("bob", "command", "toplevel", b"get", "id=1 cmd=get");
    acl.record("bob", "command", "toplevel", b"get", "id=1 cmd=get");
    acl.record("alice", "key", "multi", b"k", "id=1 cmd=exec");
    let Array(entries) = acl.log_reply(Some(10)) else {
        panic!();
    };
    assert_eq!(entries.len(), 2);
    let Map(first) = &entries[0] else {
        panic!();
    };
    assert_eq!(field(first, b"object"), Some(&Bulk(b"k".to_vec())));
    let Map(second) = &entries[1] else {
        panic!();
    };
    assert_eq!(field(second, b"count"), Some(&Int(2)));
    let id = match field(second, b"entry-id") {
        Some(Int(n)) => *n,
        _ => panic!(),
    };
    assert_eq!(id, 0);
    assert_eq!(acl.log_reply(Some(0)), Array(vec![]));
}

#[test]
fn acl_file_duplicate_validation_is_atomic() {
    let engine = Engine::open(2, None).unwrap();
    let path = std::env::temp_dir().join(format!(
        "redix-acl-test-{}-{}.acl",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(
        &path,
        "user alice on (+get ~rw*)\nuser bob on (+set %W~w*) (+get %R~r*)\nuser default on nopass ~* &* +@all\n",
    )
    .unwrap();
    let acl = engine.acl();
    acl.load_file(&path).unwrap();
    assert!(acl.get_user("alice").is_some());
    assert!(acl.get_user("bob").is_some());
    std::fs::write(
        &path,
        "user alice on (+get ~rw*)\nuser bob on nopass ~* +@all\nuser alice on nopass ~* +@all\n",
    )
    .unwrap();
    assert!(matches!(
        acl.load_file(&path),
        Err(Reply::Error(e)) if e.contains("Duplicate user 'alice' found")
    ));
    // Failed loads leave the previously loaded users intact.
    assert!(acl.get_user("alice").is_some());
    assert!(acl.get_user("bob").is_some());
    let rule = |s: &str| s.as_bytes().to_vec();
    acl.set_user(
        "compacted",
        &[rule("+@all"), rule("-@hash"), rule("-@slow"), rule("+hget")],
    )
    .unwrap();
    let Reply::Map(fields) = acl.get_user("compacted").unwrap() else {
        panic!();
    };
    let commands = fields
        .chunks_exact(2)
        .find(|p| matches!(&p[0], Bulk(b) if b == b"commands"))
        .map(|p| p[1].clone())
        .unwrap();
    assert_eq!(commands, Bulk(b"+@all -@hash -@slow +hget".to_vec()));
    let _ = std::fs::remove_file(&path);
}
