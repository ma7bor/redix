use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Debug, PartialEq)]
enum Resp {
    Simple(String),
    Error(String),
    Int(i64),
    Bulk(Vec<u8>),
    Array(Vec<Resp>),
    Null,
}

impl Resp {
    fn bulk(&self) -> String {
        match self {
            Self::Bulk(b) => String::from_utf8_lossy(b).to_string(),
            other => panic!("expected bulk, got {other:?}"),
        }
    }
    fn text(&self) -> String {
        match self {
            Self::Simple(s) | Self::Error(s) => s.clone(),
            Self::Bulk(b) => String::from_utf8_lossy(b).to_string(),
            other => panic!("expected text, got {other:?}"),
        }
    }
    fn error(&self) -> &str {
        match self {
            Self::Error(e) => e,
            other => panic!("expected error, got {other:?}"),
        }
    }
}

struct Conn {
    stream: TcpStream,
}
impl Conn {
    fn connect(addr: &str) -> Self {
        let stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(8)))
            .unwrap();
        Self { stream }
    }
    fn cmd(&mut self, args: &[&str]) -> Resp {
        let mut req = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            req.extend_from_slice(format!("${}\r\n{}\r\n", a.len(), a).as_bytes());
        }
        self.stream.write_all(&req).unwrap();
        read_resp(&mut self.stream)
    }
    fn closed(&mut self) -> bool {
        self.stream
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
        let mut b = [0u8; 1];
        match self.stream.read(&mut b) {
            Ok(0) => true,
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::UnexpectedEof
                        | std::io::ErrorKind::BrokenPipe
                ) =>
            {
                true
            }
            _ => false,
        }
    }
}

fn read_line(stream: &mut TcpStream) -> Vec<u8> {
    let mut out = Vec::new();
    let mut b = [0u8; 1];
    loop {
        if stream.read(&mut b).unwrap() == 0 {
            break;
        }
        out.push(b[0]);
        if out.ends_with(b"\r\n") {
            out.truncate(out.len() - 2);
            break;
        }
    }
    out
}
fn read_exact(stream: &mut TcpStream, n: usize) -> Vec<u8> {
    let mut buf = vec![0u8; n];
    stream.read_exact(&mut buf).unwrap();
    buf
}
fn read_resp(stream: &mut TcpStream) -> Resp {
    let line = read_line(stream);
    let (kind, body) = (line[0], String::from_utf8_lossy(&line[1..]).to_string());
    match kind {
        b'+' => Resp::Simple(body),
        b'-' => Resp::Error(body),
        b':' => Resp::Int(body.parse().unwrap()),
        b'$' => {
            let n: i64 = body.parse().unwrap();
            if n < 0 {
                Resp::Null
            } else {
                let data = read_exact(stream, n as usize);
                assert_eq!(read_exact(stream, 2), b"\r\n");
                Resp::Bulk(data)
            }
        }
        b'*' | b'%' | b'~' | b'>' => {
            let n: i64 = body.parse().unwrap();
            if n < 0 {
                Resp::Null
            } else {
                // Reply maps are flattened by the RESP2 writer; RESP3 maps are
                // only used by tests that do not inspect this connection.
                let count = if kind == b'%' { n * 2 } else { n };
                Resp::Array((0..count).map(|_| read_resp(stream)).collect())
            }
        }
        b'_' => Resp::Null,
        _ => panic!("unexpected RESP kind: {kind}"),
    }
}

struct Server {
    child: Child,
    addr: String,
    conn: Conn,
}
impl Server {
    fn start(args: &[&str]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_rr-node"))
            .args(["--port", "0", "--shards", "2"])
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn rr-node");
        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(line.starts_with("ready "), "unexpected startup: {line}");
        let addr = line.split_whitespace().nth(1).unwrap().to_string();
        let conn = Conn::connect(&addr);
        Self { child, addr, conn }
    }
    fn kill(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn temp_name(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("redix-{tag}-{}-{nanos}.conf", std::process::id()))
}

#[test]
fn server_config_scripting_and_auth_chain() {
    let mut s = Server::start(&["--redis-compat-version", "8.12.2"]);
    assert!(
        s.conn
            .cmd(&["INFO", "server"])
            .bulk()
            .contains("redis_version:8.12.2")
    );
    assert_eq!(
        s.conn.cmd(&["CONFIG", "GET", "lua-time-limit"]),
        Resp::Array(vec![
            Resp::Bulk(b"lua-time-limit".to_vec()),
            Resp::Bulk(b"5000".to_vec())
        ])
    );
    assert_eq!(
        s.conn.cmd(&["CONFIG", "SET", "lua-time-limit", "25"]),
        Resp::Simple("OK".into())
    );
    let started = std::time::Instant::now();
    assert!(
        s.conn
            .cmd(&["EVAL", "while true do end", "0"])
            .error()
            .contains("Script exceeded time limit")
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(3));
    assert_eq!(
        s.conn.cmd(&["EVAL_RO", "return redis.REDIS_VERSION", "0"]),
        Resp::Bulk(b"8.12.2".to_vec())
    );
    assert!(
        s.conn
            .cmd(&["EVAL_RO", "return redis.call('set','x','1')", "0"])
            .error()
            .starts_with("ERR Write commands are not allowed from read-only scripts.")
    );
    assert_eq!(
        s.conn.cmd(&["ACL", "SETUSER", "u1", "on", ">pw", "+@all"]),
        Resp::Simple("OK".into())
    );
    assert_eq!(
        s.conn.cmd(&["ACL", "SETUSER", "u2", "on", ">pw", "+@all"]),
        Resp::Simple("OK".into())
    );
    assert_eq!(s.conn.cmd(&["AUTH", "u1", "pw"]), Resp::Simple("OK".into()));
    let _ = s
        .conn
        .cmd(&["HELLO", "2", "AUTH", "u2", "pw", "AUTH", "u1", "pw"]);
    assert_eq!(s.conn.cmd(&["ACL", "WHOAMI"]), Resp::Bulk(b"u1".to_vec()));
    assert!(
        s.conn
            .cmd(&["HELLO", "2", "AUTH", "u2", "pw", "AUTH", "nope", "bad"])
            .error()
            .starts_with("WRONGPASS")
    );
    assert_eq!(s.conn.cmd(&["ACL", "WHOAMI"]), Resp::Bulk(b"u1".to_vec()));
    assert_eq!(
        s.conn.cmd(&["SCRIPT", "DEBUG", "BAD"]).error(),
        "ERR Use SCRIPT DEBUG YES/SYNC/NO"
    );
    assert_eq!(
        s.conn.cmd(&["SCRIPT", "DEBUG", "YES"]),
        Resp::Simple("OK".into())
    );
    assert!(
        s.conn
            .cmd(&["SCRIPT", "EXISTS"])
            .error()
            .contains("wrong number of arguments for 'script|exists' command")
    );
    s.kill();
}

#[test]
fn sentinel_config_scripts_quorum_and_info() {
    let path = temp_name("sentinel");
    fs::write(
        &path,
        "port 0\nbind 127.0.0.1\nsentinel monitor mymaster 127.0.0.1 1 1\nsentinel down-after-milliseconds mymaster 1000\n",
    )
    .unwrap();
    let p = path.to_string_lossy().to_string();
    let mut child = Command::new(env!("CARGO_BIN_EXE_rr-node"))
        .args([
            "--port",
            "0",
            "--redis-compat-version",
            "8.12.2",
            "--sentinel",
            &p,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert!(line.starts_with("ready "), "startup failed: {line}");
    let addr = line.split_whitespace().nth(1).unwrap().to_string();
    let mut c = Conn::connect(&addr);

    let Resp::Array(cfg) = c.cmd(&["SENTINEL", "CONFIG", "GET", "*"]) else {
        panic!("expected config map");
    };
    let keys: Vec<String> = cfg.chunks_exact(2).map(|p| p[0].bulk()).collect();
    assert_eq!(
        keys,
        vec![
            "resolve-hostnames",
            "announce-hostnames",
            "announce-ip",
            "announce-port",
            "sentinel-user",
            "sentinel-pass",
            "loglevel"
        ]
    );
    assert_eq!(
        c.cmd(&[
            "SENTINEL",
            "CONFIG",
            "SET",
            "resolve-hostnames",
            "yes",
            "announce-port",
            "1234"
        ]),
        Resp::Simple("OK".into())
    );
    let Resp::Array(vals) = c.cmd(&[
        "SENTINEL",
        "CONFIG",
        "GET",
        "resolve-hostnames",
        "announce-port",
    ]) else {
        panic!();
    };
    let map: std::collections::BTreeMap<String, String> = vals
        .chunks_exact(2)
        .map(|p| (p[0].bulk(), p[1].bulk()))
        .collect();
    assert_eq!(
        map.get("resolve-hostnames").map(String::as_str),
        Some("yes")
    );
    assert_eq!(map.get("announce-port").map(String::as_str), Some("1234"));
    assert!(
        c.cmd(&[
            "SENTINEL",
            "CONFIG",
            "SET",
            "announce-port",
            "10",
            "announce-port",
            "20"
        ])
        .error()
        .contains("Duplicate argument")
    );
    let Resp::Array(vals) = c.cmd(&["SENTINEL", "CONFIG", "GET", "announce-port"]) else {
        panic!();
    };
    assert_eq!(vals[1].bulk(), "1234");
    assert!(
        c.cmd(&["SENTINEL", "CONFIG", "SET", "does-not-exist", "yes"])
            .error()
            .contains("Invalid argument")
    );
    assert!(
        c.cmd(&[
            "SENTINEL",
            "CONFIG",
            "SET",
            "announce-port",
            "-1",
            "resolve-hostnames",
            "yes"
        ])
        .error()
        .contains("Invalid value")
    );
    assert!(
        c.cmd(&[
            "SENTINEL",
            "CONFIG",
            "SET",
            "resolve-hostnames",
            "yes",
            "announce-ip"
        ])
        .error()
        .contains("Missing argument")
    );
    assert!(
        c.cmd(&["SENTINEL", "CONFIG", "SET", "announce-ip", "1.2.3.4\nevil"])
            .error()
            .contains("must not contain control characters")
    );
    // Remaining global config value mutation from the failed batch must not apply.
    let Resp::Array(vals) = c.cmd(&["SENTINEL", "CONFIG", "GET", "resolve-hostnames"]) else {
        panic!();
    };
    assert_eq!(vals[1].bulk(), "yes");

    assert!(
        c.cmd(&[
            "SENTINEL",
            "SET",
            "mymaster",
            "notification-script",
            "/tmp/ok\n/tmp/evil.sh"
        ])
        .error()
        .contains("must not contain control characters")
    );
    assert!(
        c.cmd(&[
            "SENTINEL",
            "SET",
            "mymaster",
            "client-reconfig-script",
            "/tmp/ok\n/tmp/evil.sh"
        ])
        .error()
        .contains("must not contain control characters")
    );
    let injected = "x\nsentinel notification-script mymaster /tmp/evil.sh";
    assert_eq!(
        c.cmd(&["SENTINEL", "SET", "mymaster", "auth-pass", injected]),
        Resp::Simple("OK".into())
    );
    assert_eq!(
        c.cmd(&["SENTINEL", "FLUSHCONFIG"]),
        Resp::Simple("OK".into())
    );
    let text = fs::read_to_string(&path).unwrap();
    assert!(
        !text
            .lines()
            .any(|l| l == "sentinel notification-script mymaster /tmp/evil.sh")
    );
    assert!(text.contains(
        "sentinel auth-pass mymaster \"x\\nsentinel notification-script mymaster /tmp/evil.sh\""
    ));
    assert!(
        c.cmd(&[
            "SENTINEL",
            "SET",
            "mymaster",
            "down-after-milliseconds",
            "-20"
        ])
        .error()
        .contains("Invalid argument '-20' for SENTINEL SET 'down-after-milliseconds'")
    );
    assert!(
        c.cmd(&["SENTINEL", "SET", "mymaster", "fakeoption", "value"])
            .error()
            .contains("Unknown option or number of arguments for SENTINEL SET 'fakeoption'")
    );
    assert!(
        c.cmd(&["SENTINEL", "SET", "mymaster", "fakeoption"])
            .error()
            .contains("wrong number of arguments for 'sentinel|set' command")
    );
    assert!(
        c.cmd(&["SENTINEL", "CKQUORUM", "mymaster"])
            .text()
            .contains("OK 1 usable Sentinels")
    );
    assert_eq!(
        c.cmd(&["SENTINEL", "SET", "mymaster", "quorum", "2"]),
        Resp::Simple("OK".into())
    );
    assert!(
        c.cmd(&["SENTINEL", "CKQUORUM", "mymaster"])
            .error()
            .contains("NOQUORUM 1 usable Sentinels")
    );
    let info = c.cmd(&["INFO"]).bulk();
    assert!(info.contains("redis_version:8.12.2"));
    assert_eq!(info.matches("master0:").count(), 1);
    let _ = c.cmd(&["QUIT"]);
    let _ = child.kill();
    let _ = child.wait();
    let _ = fs::remove_file(&path);
}

#[test]
fn acl_revocation_and_deletion_disconnect_affected_clients() {
    let mut s = Server::start(&["--shards", "2"]);
    assert_eq!(
        s.conn.cmd(&[
            "ACL",
            "SETUSER",
            "sub",
            "on",
            ">pw",
            "resetchannels",
            "&ok:*",
            "+subscribe",
            "+psubscribe",
            "+ping"
        ]),
        Resp::Simple("OK".into())
    );
    let mut sub = Conn::connect(&s.addr);
    assert_eq!(sub.cmd(&["AUTH", "sub", "pw"]), Resp::Simple("OK".into()));
    assert_eq!(
        sub.cmd(&["SUBSCRIBE", "ok:1"]),
        Resp::Array(vec![
            Resp::Bulk(b"subscribe".to_vec()),
            Resp::Bulk(b"ok:1".to_vec()),
            Resp::Int(1)
        ])
    );
    // An unrelated ACL update must not disconnect the subscriber.
    assert_eq!(
        s.conn
            .cmd(&["ACL", "SETUSER", "other", "on", "nopass", "+ping"]),
        Resp::Simple("OK".into())
    );
    assert_eq!(
        sub.cmd(&["PING"]),
        Resp::Array(vec![Resp::Bulk(b"pong".to_vec()), Resp::Bulk(b"".to_vec())])
    );
    // Revoking channel access closes the connection.
    assert_eq!(
        s.conn.cmd(&["ACL", "SETUSER", "sub", "resetchannels"]),
        Resp::Simple("OK".into())
    );
    assert!(sub.closed());
    let mut doomed = Conn::connect(&s.addr);
    assert_eq!(
        s.conn.cmd(&[
            "ACL", "SETUSER", "selfdel", "on", ">pw", "+@all", "~*", "&*"
        ]),
        Resp::Simple("OK".into())
    );
    assert_eq!(
        doomed.cmd(&["AUTH", "selfdel", "pw"]),
        Resp::Simple("OK".into())
    );
    assert_eq!(doomed.cmd(&["ACL", "DELUSER", "selfdel"]), Resp::Int(1));
    assert!(doomed.closed());
    s.kill();
}

#[test]
fn live_aof_cut_recovers_overlapping_writes_and_deleted_stream_entries() {
    let dir = temp_name("aof-cut");
    fs::create_dir(&dir).unwrap();
    let path = dir.to_str().unwrap();
    let mut s = Server::start(&["--dir", path]);
    let ok = Resp::Simple("OK".into());
    assert_eq!(s.conn.cmd(&["SET", "before", "v"]), ok);
    assert_eq!(
        s.conn.cmd(&["XADD", "events", "10-0", "f", "v"]).bulk(),
        "10-0"
    );
    assert_eq!(s.conn.cmd(&["XGROUP", "CREATE", "events", "g", "0"]), ok);
    assert!(matches!(
        s.conn
            .cmd(&["XREADGROUP", "GROUP", "g", "c", "STREAMS", "events", ">"]),
        Resp::Array(_)
    ));
    assert_eq!(s.conn.cmd(&["XDEL", "events", "10-0"]), Resp::Int(1));
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
    std::thread::scope(|scope| {
        for client in 0..2 {
            let mut writer = Conn::connect(&s.addr);
            let barrier = barrier.clone();
            scope.spawn(move || {
                barrier.wait();
                for n in 0..32 {
                    let key = format!("writer:{client}:{n}");
                    assert_eq!(writer.cmd(&["SET", &key, &key]).text(), "OK");
                }
            });
        }
        barrier.wait();
        assert_eq!(
            s.conn.cmd(&[
                "CONFIG",
                "SET",
                "appendonly",
                "yes",
                "appendfsync",
                "always"
            ]),
            ok
        );
    });
    assert_eq!(s.conn.cmd(&["SET", "after", "v"]), ok);
    assert_eq!(
        s.conn.cmd(&["WAITAOF", "1", "0", "3000"]),
        Resp::Array(vec![Resp::Int(1), Resp::Int(0)])
    );
    s.kill();
    let mut s = Server::start(&[
        "--dir",
        path,
        "--appendonly",
        "yes",
        "--appendfsync",
        "always",
    ]);
    for key in ["before", "after"] {
        assert_eq!(s.conn.cmd(&["GET", key]).bulk(), "v");
    }
    for client in 0..2 {
        for n in 0..32 {
            let key = format!("writer:{client}:{n}");
            assert_eq!(s.conn.cmd(&["GET", &key]).bulk(), key);
        }
    }
    assert!(matches!(
        s.conn.cmd(&["XADD", "events", "9-0", "f", "v"]),
        Resp::Error(_)
    ));
    assert_eq!(s.conn.cmd(&["XACK", "events", "g", "10-0"]), Resp::Int(1));
    s.kill();
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rejected_config_is_atomic_and_does_not_replace_aof() {
    let dir = temp_name("aof-collision");
    fs::create_dir(&dir).unwrap();
    let file = dir.join("appendonly.aof");
    fs::write(&file, b"unloaded").unwrap();
    let mut s = Server::start(&["--dir", dir.to_str().unwrap()]);
    for (key, value) in [
        ("maxmemory", "oops"),
        ("bad-name", "1"),
        ("appendonly", "yes"),
    ] {
        assert!(matches!(
            s.conn.cmd(&[
                "CONFIG",
                "SET",
                "maxmemory-policy",
                "allkeys-lru",
                key,
                value
            ]),
            Resp::Error(_)
        ));
        assert_eq!(
            s.conn.cmd(&["CONFIG", "GET", "maxmemory-policy"]),
            Resp::Array(vec![
                Resp::Bulk(b"maxmemory-policy".to_vec()),
                Resp::Bulk(b"noeviction".to_vec())
            ])
        );
    }
    assert!(
        s.conn
            .cmd(&["INFO", "persistence"])
            .bulk()
            .contains("aof_enabled:0\r\n")
    );
    assert_eq!(fs::read(file).unwrap(), b"unloaded");
    s.kill();
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn sharded_channels_are_separate_from_ordinary_pubsub() {
    let mut s = Server::start(&[]);
    let mut sub = Conn::connect(&s.addr);
    let push = |kind: &str, tail: Resp| {
        Resp::Array(vec![
            Resp::Bulk(kind.as_bytes().to_vec()),
            Resp::Bulk(b"ch".to_vec()),
            tail,
        ])
    };
    assert_eq!(
        sub.cmd(&["SSUBSCRIBE", "ch"]),
        push("ssubscribe", Resp::Int(1))
    );
    assert_eq!(s.conn.cmd(&["PUBLISH", "ch", "data"]), Resp::Int(0));
    assert_eq!(s.conn.cmd(&["SPUBLISH", "ch", "data"]), Resp::Int(1));
    assert_eq!(
        read_resp(&mut sub.stream),
        push("smessage", Resp::Bulk(b"data".to_vec()))
    );
    assert_eq!(
        sub.cmd(&["SUNSUBSCRIBE"]),
        push("sunsubscribe", Resp::Int(0))
    );
    assert_eq!(s.conn.cmd(&["SPUBLISH", "ch", "data"]), Resp::Int(0));
}

#[test]
fn maxclients_is_configurable_and_enforced() {
    let mut s = Server::start(&["--maxclients", "2"]);
    assert_eq!(
        s.conn.cmd(&["CONFIG", "GET", "maxclients"]),
        Resp::Array(vec![
            Resp::Bulk(b"maxclients".to_vec()),
            Resp::Bulk(b"2".to_vec()),
        ])
    );
    let info = s.conn.cmd(&["INFO"]).bulk();
    assert!(info.contains("maxclients:2\r\n"), "{info}");
    let _c2 = Conn::connect(&s.addr);
    // Give the accept thread a moment to count c2 as live.
    std::thread::sleep(std::time::Duration::from_millis(50));
    let mut c3 = Conn::connect(&s.addr);
    c3.stream.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    let reply = read_resp(&mut c3.stream);
    assert!(
        matches!(reply, Resp::Error(ref e) if e.contains("max number of clients")),
        "expected maxclients error, got {reply:?}"
    );
    assert_eq!(
        s.conn.cmd(&["CONFIG", "SET", "maxclients", "128"]),
        Resp::Simple("OK".into())
    );
    assert_eq!(
        s.conn.cmd(&["CONFIG", "GET", "maxclients"]),
        Resp::Array(vec![
            Resp::Bulk(b"maxclients".to_vec()),
            Resp::Bulk(b"128".to_vec()),
        ])
    );
    let mut c4 = Conn::connect(&s.addr);
    assert_eq!(c4.cmd(&["PING"]), Resp::Simple("PONG".into()));
    s.kill();
}

#[test]
fn redix_lock_survives_journal_and_aof_restart_and_replicates() {
    let dir = std::env::temp_dir().join(format!(
        "rr-lock-dur-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let jpath = dir.join("locks.rrj");
    let now_val = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let now_ns = now_val.to_string();
    let latest_ns = (now_val + 1_000).to_string();
    let token: String;
    {
        let mut s = Server::start(&[
            "--journal",
            jpath.to_str().unwrap(),
            "--redix-clock-mode",
            "bounded",
        ]);
        assert_eq!(
            s.conn.cmd(&["REDIX.CLOCK", "SYNC", &now_ns, &latest_ns]),
            Resp::Simple("OK".into())
        );
        let Resp::Array(items) = s.conn.cmd(&["REDIX.LOCK", "ACQUIRE", "lease-a", "60000"]) else {
            panic!("expected lock map");
        };
        token = items
            .chunks_exact(2)
            .find(|p| matches!(&p[0], Resp::Bulk(k) if k == b"token"))
            .unwrap()[1]
            .bulk();
        assert_eq!(s.conn.cmd(&["DBSIZE"]), Resp::Int(0));
        s.kill();
    }
    let mut s = Server::start(&[
        "--journal",
        jpath.to_str().unwrap(),
        "--redix-clock-mode",
        "bounded",
    ]);
    assert_eq!(
        s.conn.cmd(&["REDIX.CLOCK", "SYNC", &now_ns, &latest_ns]),
        Resp::Simple("OK".into())
    );
    let Resp::Array(items) = s.conn.cmd(&["REDIX.LOCK", "INSPECT", "lease-a"]) else {
        panic!("expected inspect map");
    };
    let held = &items
        .chunks_exact(2)
        .find(|p| matches!(&p[0], Resp::Bulk(k) if k == b"held"))
        .unwrap()[1];
    assert_eq!(held, &Resp::Int(1));
    assert_eq!(
        s.conn.cmd(&["REDIX.LOCK", "RELEASE", "lease-a", &token]),
        Resp::Int(1)
    );
    // Fencing tokens must stay strictly greater than the recovered token.
    let Resp::Array(items2) = s.conn.cmd(&["REDIX.LOCK", "ACQUIRE", "lease-a", "60000"]) else {
        panic!("expected re-acquire map");
    };
    let token2: u64 = items2
        .chunks_exact(2)
        .find(|p| matches!(&p[0], Resp::Bulk(k) if k == b"token"))
        .unwrap()[1]
        .bulk()
        .parse()
        .unwrap();
    assert!(token2 > token.parse::<u64>().unwrap());
    assert_eq!(s.conn.cmd(&["DBSIZE"]), Resp::Int(0));
    s.kill();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn redix_lock_survives_aof_restart_and_live_replication() {
    let dir = std::env::temp_dir().join(format!(
        "rr-lock-aof-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let apath = dir.join("locks.aof");
    let now_val = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let now_ns = now_val.to_string();
    let latest_ns = (now_val + 1_000).to_string();
    let token: String;
    {
        let mut s = Server::start(&[
            "--aof",
            apath.to_str().unwrap(),
            "--redix-clock-mode",
            "bounded",
        ]);
        assert_eq!(
            s.conn.cmd(&["REDIX.CLOCK", "SYNC", &now_ns, &latest_ns]),
            Resp::Simple("OK".into())
        );
        let Resp::Array(items) = s.conn.cmd(&["REDIX.LOCK", "ACQUIRE", "lease-aof", "60000"])
        else {
            panic!("expected lock map");
        };
        token = items
            .chunks_exact(2)
            .find(|p| matches!(&p[0], Resp::Bulk(k) if k == b"token"))
            .unwrap()[1]
            .bulk();
        assert_eq!(s.conn.cmd(&["DBSIZE"]), Resp::Int(0));
        s.kill();
    }
    let mut primary = Server::start(&[
        "--aof",
        apath.to_str().unwrap(),
        "--redix-clock-mode",
        "bounded",
    ]);
    assert_eq!(
        primary
            .conn
            .cmd(&["REDIX.CLOCK", "SYNC", &now_ns, &latest_ns]),
        Resp::Simple("OK".into())
    );
    let Resp::Array(items) = primary.conn.cmd(&["REDIX.LOCK", "INSPECT", "lease-aof"]) else {
        panic!("expected inspect map");
    };
    let held = &items
        .chunks_exact(2)
        .find(|p| matches!(&p[0], Resp::Bulk(k) if k == b"held"))
        .unwrap()[1];
    assert_eq!(held, &Resp::Int(1));
    let primary_port = primary.addr.rsplit(':').next().unwrap().to_string();
    let mut replica = Server::start(&[
        "--replica-of",
        &primary_port,
        "--redix-clock-mode",
        "bounded",
    ]);
    assert_eq!(
        replica
            .conn
            .cmd(&["REDIX.CLOCK", "SYNC", &now_ns, &latest_ns]),
        Resp::Simple("OK".into())
    );
    let Resp::Array(ritems) = replica.conn.cmd(&["REDIX.LOCK", "INSPECT", "lease-aof"]) else {
        panic!("expected replica inspect map");
    };
    let rheld = &ritems
        .chunks_exact(2)
        .find(|p| matches!(&p[0], Resp::Bulk(k) if k == b"held"))
        .unwrap()[1];
    assert_eq!(rheld, &Resp::Int(1));
    assert_eq!(
        primary
            .conn
            .cmd(&["REDIX.LOCK", "RELEASE", "lease-aof", &token]),
        Resp::Int(1)
    );
    let mut released = false;
    for _ in 0..100 {
        let Resp::Array(r2) = replica.conn.cmd(&["REDIX.LOCK", "INSPECT", "lease-aof"]) else {
            panic!("expected replica inspect map");
        };
        let rh = &r2
            .chunks_exact(2)
            .find(|p| matches!(&p[0], Resp::Bulk(k) if k == b"held"))
            .unwrap()[1];
        if rh == &Resp::Int(0) {
            released = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(released, "RELEASE did not replicate to replica");
    assert_eq!(replica.conn.cmd(&["DBSIZE"]), Resp::Int(0));
    replica.kill();
    primary.kill();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn fast_path_edge_cases_and_live_aof_transition() {
    let dir = std::env::temp_dir().join(format!(
        "rr-fast-aof-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let mut s = Server::start(&["--dir", dir.to_str().unwrap()]);
    let mut raw = s.conn.stream.try_clone().unwrap();
    // Mix 0B, 1B, 63B, 64B, 65B, binary \r\n\0, lowercase get/set, and >64 KiB value.
    let vals: Vec<Vec<u8>> = vec![
        vec![],
        b"x".to_vec(),
        vec![b'a'; 63],
        vec![b'b'; 64],
        vec![b'c'; 65],
        b"hi\r\n\0there".to_vec(),
        vec![b'z'; 70_000],
    ];
    let mut pipe = Vec::new();
    for (i, v) in vals.iter().enumerate() {
        let k = format!("edge:{i:011}");
        pipe.extend_from_slice(
            format!("*3\r\n$3\r\nSET\r\n${}\r\n{k}\r\n${}\r\n", k.len(), v.len()).as_bytes(),
        );
        pipe.extend_from_slice(v);
        pipe.extend_from_slice(b"\r\n");
    }
    for i in 0..vals.len() {
        let k = format!("edge:{i:011}");
        let verb = if i % 2 == 0 { "GET" } else { "get" };
        pipe.extend_from_slice(format!("*2\r\n$3\r\n{verb}\r\n${}\r\n{k}\r\n", k.len()).as_bytes());
    }
    // 1-byte trickle write on the first command to exercise partial framing.
    for &byte in &pipe[..36] {
        raw.write_all(&[byte]).unwrap();
    }
    raw.write_all(&pipe[36..]).unwrap();
    for _ in 0..vals.len() {
        assert_eq!(read_resp(&mut s.conn.stream), Resp::Simple("OK".into()));
    }
    for v in &vals {
        assert_eq!(read_resp(&mut s.conn.stream), Resp::Bulk(v.clone()));
    }
    // Transition 65B+ and 70 KiB back to 64B inline value and re-read.
    let k6 = "edge:00000000006";
    let v64 = vec![b'q'; 64];
    let mut back = format!("*3\r\n$3\r\nSET\r\n${}\r\n{k6}\r\n$64\r\n", k6.len()).into_bytes();
    back.extend_from_slice(&v64);
    back.extend_from_slice(b"\r\n");
    back.extend_from_slice(format!("*2\r\n$3\r\nGET\r\n${}\r\n{k6}\r\n", k6.len()).as_bytes());
    raw.write_all(&back).unwrap();
    assert_eq!(read_resp(&mut s.conn.stream), Resp::Simple("OK".into()));
    assert_eq!(read_resp(&mut s.conn.stream), Resp::Bulk(v64.clone()));
    // Enable AOF live, then run a 256-op pipelined SET+GET batch across the
    // WRITE_BLOCK fallback boundary and verify restart durability.
    assert_eq!(
        s.conn.cmd(&["CONFIG", "SET", "appendonly", "yes"]),
        Resp::Simple("OK".into())
    );
    let mut aof_pipe = Vec::new();
    for i in 0..128usize {
        let k = format!("aofp:{i:011}");
        let v = format!("val:{i:012}");
        aof_pipe.extend_from_slice(
            format!(
                "*3\r\n$3\r\nSET\r\n${}\r\n{k}\r\n${}\r\n{v}\r\n",
                k.len(),
                v.len()
            )
            .as_bytes(),
        );
    }
    for i in 0..128usize {
        let k = format!("aofp:{i:011}");
        aof_pipe
            .extend_from_slice(format!("*2\r\n$3\r\nGET\r\n${}\r\n{k}\r\n", k.len()).as_bytes());
    }
    raw.write_all(&aof_pipe).unwrap();
    for _ in 0..128 {
        assert_eq!(read_resp(&mut s.conn.stream), Resp::Simple("OK".into()));
    }
    for i in 0..128usize {
        assert_eq!(
            read_resp(&mut s.conn.stream),
            Resp::Bulk(format!("val:{i:012}").into_bytes())
        );
    }
    s.kill();
    let apath = dir.join("appendonly.aof");
    let mut reopened = Server::start(&["--aof", apath.to_str().unwrap()]);
    assert_eq!(reopened.conn.cmd(&["GET", k6]), Resp::Bulk(v64));
    assert_eq!(
        reopened.conn.cmd(&["GET", "aofp:00000000127"]),
        Resp::Bulk(b"val:000000000127".to_vec())
    );
    reopened.kill();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn concurrent_aof_activation_and_redix_lock_no_deadlock() {
    let dir = std::env::temp_dir().join(format!(
        "rr-lock-order-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let mut s = Server::start(&[
        "--dir",
        dir.to_str().unwrap(),
        "--redix-clock-mode",
        "bounded",
    ]);
    let now_val = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let now_ns = now_val.to_string();
    let latest_ns = (now_val + 1_000).to_string();
    assert_eq!(
        s.conn.cmd(&["REDIX.CLOCK", "SYNC", &now_ns, &latest_ns]),
        Resp::Simple("OK".into())
    );
    let addr = s.addr.clone();
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done_bg = done.clone();
    let worker = std::thread::spawn(move || {
        let mut c = Conn::connect(&addr);
        for i in 0..40usize {
            let res = format!("res:{}", i % 8);
            let Resp::Array(items) = c.cmd(&["REDIX.LOCK", "ACQUIRE", &res, "60000"]) else {
                panic!("expected lock map");
            };
            let token = items
                .chunks_exact(2)
                .find(|p| matches!(&p[0], Resp::Bulk(k) if k == b"token"))
                .unwrap()[1]
                .bulk();
            let _ = c.cmd(&["REDIX.LOCK", "RENEW", &res, &token, "60000"]);
            assert_eq!(
                c.cmd(&["REDIX.LOCK", "RELEASE", &res, &token]),
                Resp::Int(1)
            );
        }
        done_bg.store(true, std::sync::atomic::Ordering::Release);
    });
    assert_eq!(
        s.conn.cmd(&["CONFIG", "SET", "appendonly", "yes"]),
        Resp::Simple("OK".into())
    );
    let start = std::time::Instant::now();
    while !done.load(std::sync::atomic::Ordering::Acquire) {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(10),
            "deadlock detected between AOF activation and REDIX.LOCK"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    worker.join().unwrap();
    s.kill();
    // Also exercise concurrent SAVE (cut() lock order) with REDIX.LOCK.
    let rdb_path = dir.join("locks.rdb");
    let mut s2 = Server::start(&[
        "--rdb",
        rdb_path.to_str().unwrap(),
        "--redix-clock-mode",
        "bounded",
    ]);
    assert_eq!(
        s2.conn.cmd(&["REDIX.CLOCK", "SYNC", &now_ns, &latest_ns]),
        Resp::Simple("OK".into())
    );
    let addr2 = s2.addr.clone();
    let done2 = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done2_bg = done2.clone();
    let worker2 = std::thread::spawn(move || {
        let mut c = Conn::connect(&addr2);
        for i in 0..40usize {
            let res = format!("rdb-res:{}", i % 8);
            let Resp::Array(items) = c.cmd(&["REDIX.LOCK", "ACQUIRE", &res, "60000"]) else {
                panic!("expected lock map");
            };
            let token = items
                .chunks_exact(2)
                .find(|p| matches!(&p[0], Resp::Bulk(k) if k == b"token"))
                .unwrap()[1]
                .bulk();
            let _ = c.cmd(&["REDIX.LOCK", "RENEW", &res, &token, "60000"]);
            assert_eq!(
                c.cmd(&["REDIX.LOCK", "RELEASE", &res, &token]),
                Resp::Int(1)
            );
        }
        done2_bg.store(true, std::sync::atomic::Ordering::Release);
    });
    assert_eq!(s2.conn.cmd(&["SAVE"]), Resp::Simple("OK".into()));
    let start2 = std::time::Instant::now();
    while !done2.load(std::sync::atomic::Ordering::Acquire) {
        assert!(
            start2.elapsed() < std::time::Duration::from_secs(10),
            "deadlock detected between SAVE and REDIX.LOCK"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    worker2.join().unwrap();
    s2.kill();
    let _ = fs::remove_dir_all(&dir);
}
