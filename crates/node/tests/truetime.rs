use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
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
    fn text(&self) -> String {
        match self {
            Self::Simple(s) | Self::Error(s) => s.clone(),
            Self::Int(i) => i.to_string(),
            Self::Bulk(b) => String::from_utf8_lossy(b).to_string(),
            Self::Array(a) => format!("{a:?}"),
            Self::Null => "nil".into(),
        }
    }
    fn map_get(&self, key: &str) -> Option<&Resp> {
        let Self::Array(items) = self else {
            return None;
        };
        let mut i = 0;
        while i + 1 < items.len() {
            if matches!(&items[i], Self::Bulk(b) if b == key.as_bytes()) {
                return Some(&items[i + 1]);
            }
            i += 2;
        }
        None
    }
}

struct Server {
    child: Child,
    stream: TcpStream,
    addr: String,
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
        assert!(
            line.starts_with("ready "),
            "unexpected startup line: {line}"
        );
        let addr = line.split_whitespace().nth(1).unwrap();
        let addr = addr.trim().to_string();
        let stream = TcpStream::connect(&addr).expect("connect");
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        Self {
            child,
            stream,
            addr,
        }
    }
    fn cmd(&mut self, args: &[&str]) -> Resp {
        let mut req = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            req.extend_from_slice(format!("${}\r\n{}\r\n", a.len(), a).as_bytes());
        }
        self.stream.write_all(&req).unwrap();
        read_resp(&mut self.stream)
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
        b'*' | b'%' => {
            let n: i64 = body.parse().unwrap();
            if n < 0 {
                Resp::Null
            } else {
                let count = if kind == b'%' { n * 2 } else { n };
                Resp::Array((0..count as usize).map(|_| read_resp(stream)).collect())
            }
        }
        _ => panic!("unexpected RESP prefix {kind}"),
    }
}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}

fn sync(server: &mut Server) {
    let now = now_ns();
    let e = (now - 10_000_000).to_string();
    let l = (now + 10_000_000).to_string();
    assert_eq!(
        server.cmd(&["REDIX.CLOCK", "SYNC", &e, &l]),
        Resp::Simple("OK".into())
    );
}

fn clock_args<'a>() -> Vec<&'a str> {
    vec![
        "--redix-clock-mode",
        "bounded",
        "--redix-clock-base-error-us",
        "10000",
        "--redix-clock-max-clock-error-us",
        "20000",
        "--redix-clock-interval-width-us",
        "40000",
        "--redix-clock-drift-ppm",
        "0",
        "--redix-commit-wait",
        "yes",
        "--redix-commit-wait-max-ms",
        "100",
    ]
}

#[test]
fn bounded_clock_command_surface_and_fail_closed() {
    let mut server = Server::start(&clock_args());
    assert!(matches!(
        server.cmd(&["SET", "k", "v", "PX", "1000"]),
        Resp::Error(ref e) if e.contains("CLOCK_UNTRUSTED")
    ));
    assert!(matches!(
        server.cmd(&["SET", "plain", "1"]),
        Resp::Error(ref e) if e.contains("CLOCK_UNTRUSTED")
    ));
    sync(&mut server);
    assert_eq!(
        server.cmd(&["SET", "plain", "1"]),
        Resp::Simple("OK".into())
    );
    assert_eq!(
        server.cmd(&["SET", "k", "v", "PX", "10000"]),
        Resp::Simple("OK".into())
    );
    assert_eq!(server.cmd(&["GET", "k"]), Resp::Bulk(b"v".to_vec()));
    let time = server.cmd(&["TIME"]);
    assert!(matches!(time, Resp::Array(ref a) if a.len() == 2));
    let status = server.cmd(&["REDIX.CLOCK", "STATUS"]);
    assert_eq!(status.map_get("mode").unwrap().text(), "bounded");
    assert_eq!(status.map_get("state").unwrap().text(), "synchronized");
    let commit = server.cmd(&["REDIX.CLOCK", "COMMIT"]);
    assert!(commit.text().parse::<i64>().unwrap() > 0);
    let acq = server.cmd(&["REDIX.LOCK", "ACQUIRE", "res", "500"]);
    let token = acq.map_get("token").unwrap().text();
    assert!(matches!(
        server.cmd(&["REDIX.LOCK", "ACQUIRE", "res", "500"]),
        Resp::Error(ref e) if e.contains("LOCK_HELD")
    ));
    assert_eq!(
        server.cmd(&["REDIX.LOCK", "RELEASE", "res", &token]),
        Resp::Int(1)
    );
    assert_eq!(
        server.cmd(&["REDIX.CLOCK", "STATE", "unsynchronized"]),
        Resp::Simple("OK".into())
    );
    assert!(matches!(
        server.cmd(&["GET", "k"]),
        Resp::Error(ref e) if e.contains("CLOCK_UNTRUSTED")
    ));
    assert_eq!(server.cmd(&["GET", "plain"]), Resp::Bulk(b"1".to_vec()));
    assert!(matches!(
        server.cmd(&["SET", "other", "2"]),
        Resp::Error(ref e) if e.contains("CLOCK_UNTRUSTED")
    ));
    assert!(matches!(
        server.cmd(&["TIME"]),
        Resp::Error(ref e) if e.contains("CLOCK_UNTRUSTED")
    ));
    sync(&mut server);
    assert_eq!(server.cmd(&["GET", "k"]), Resp::Bulk(b"v".to_vec()));
    assert!(matches!(
        server.cmd(&["CONFIG", "SET", "redix-clock-mode", "legacy"]),
        Resp::Error(_)
    ));
    server.kill();
}

#[test]
fn bounded_clock_aof_load_gates_deadlines_until_synced() {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("truetime-aof-{}.aof", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let path_s = path.to_string_lossy().to_string();
    let mut args = clock_args();
    args.extend(["--aof", &path_s]);
    {
        let mut server = Server::start(&args);
        sync(&mut server);
        assert_eq!(
            server.cmd(&["SET", "k", "v", "PX", "60000"]),
            Resp::Simple("OK".into())
        );
        assert_eq!(
            server.cmd(&["SET", "plain", "p"]),
            Resp::Simple("OK".into())
        );
        assert!(matches!(
            server.cmd(&["XADD", "s", "*", "f", "v"]),
            Resp::Bulk(_)
        ));
        server.kill();
    }
    {
        let mut server = Server::start(&args);
        assert!(matches!(
            server.cmd(&["GET", "k"]),
            Resp::Error(ref e) if e.contains("CLOCK_UNTRUSTED")
        ));
        assert_eq!(server.cmd(&["GET", "plain"]), Resp::Bulk(b"p".to_vec()));
        sync(&mut server);
        assert_eq!(server.cmd(&["GET", "k"]), Resp::Bulk(b"v".to_vec()));
        assert_eq!(server.cmd(&["XLEN", "s"]), Resp::Int(1));
        server.kill();
    }
    let _ = std::fs::remove_file(path);
}

#[test]
fn bounded_clock_replica_applies_concrete_effects_while_untrusted() {
    use std::{thread, time::Duration};
    let mut master = Server::start(&clock_args());
    sync(&mut master);
    assert_eq!(
        master.cmd(&["SET", "k", "v", "PX", "60000"]),
        Resp::Simple("OK".into())
    );
    assert!(matches!(
        master.cmd(&["XADD", "s", "*", "f", "v"]),
        Resp::Bulk(_)
    ));
    let port = master.addr.rsplit(':').next().unwrap().to_string();
    let mut args = clock_args();
    args.extend(["--replica-of", port.as_str()]);
    let mut replica = Server::start(&args);
    thread::sleep(Duration::from_millis(250));
    assert!(matches!(
        replica.cmd(&["GET", "k"]),
        Resp::Error(ref e) if e.contains("CLOCK_UNTRUSTED")
    ));
    assert_eq!(
        master.cmd(&["SET", "k2", "v2", "PX", "60000"]),
        Resp::Simple("OK".into())
    );
    thread::sleep(Duration::from_millis(250));
    sync(&mut replica);
    let mut got = false;
    for _ in 0..60 {
        if replica.cmd(&["GET", "k2"]) == Resp::Bulk(b"v2".to_vec()) {
            got = true;
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert!(got, "replica did not apply live deadline effect");
    assert_eq!(replica.cmd(&["GET", "k"]), Resp::Bulk(b"v".to_vec()));
    assert_eq!(replica.cmd(&["XLEN", "s"]), Resp::Int(1));
    replica.kill();
    master.kill();
}

#[test]
fn compatibility_selector_controls_reported_version_not_protocol() {
    let mut default = Server::start(&[]);
    let info = default.cmd(&["INFO", "server"]);
    assert!(
        matches!(&info, Resp::Bulk(b) if String::from_utf8_lossy(b).contains("redis_version:7.4.7\r\n"))
    );
    default.kill();

    let mut selected = Server::start(&["--redis-compat-version", "8.12.2"]);
    let info = selected.cmd(&["INFO", "server"]);
    assert!(
        matches!(&info, Resp::Bulk(b) if String::from_utf8_lossy(b).contains("redis_version:8.12.2\r\n"))
    );
    assert!(matches!(selected.cmd(&["HELLO", "3"]), Resp::Array(_)));
    let info = selected.cmd(&["INFO", "server"]);
    assert!(
        matches!(&info, Resp::Bulk(b) if String::from_utf8_lossy(b).contains("redis_version:8.12.2\r\n"))
    );
    selected.kill();

    let output = Command::new(env!("CARGO_BIN_EXE_rr-node"))
        .args(["--port", "0", "--redis-compat-version", "9.9.9"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid redis-compat-version"));
}

#[test]
fn command_discovery_matches_selected_profile() {
    let mut old = Server::start(&[]);
    assert_eq!(old.cmd(&["COMMAND", "COUNT"]), Resp::Int(250));
    let info = old.cmd(&["COMMAND", "INFO", "get", "bogus"]);
    assert!(
        matches!(&info, Resp::Array(items) if items.len() == 2 && matches!(&items[1], Resp::Null) && matches!(&items[0], Resp::Array(_)))
    );
    let docs = old.cmd(&["COMMAND", "DOCS", "get"]);
    assert!(
        matches!(&docs, Resp::Array(items) if items.len() == 2 && matches!(&items[0], Resp::Bulk(b) if b == b"get"))
    );
    let keys = old.cmd(&["COMMAND", "GETKEYS", "MSET", "a", "1", "b", "2"]);
    assert_eq!(
        keys,
        Resp::Array(vec![Resp::Bulk(b"a".to_vec()), Resp::Bulk(b"b".to_vec())])
    );
    old.kill();

    let mut new = Server::start(&["--redis-compat-version", "8.12.2"]);
    assert_eq!(new.cmd(&["COMMAND", "COUNT"]), Resp::Int(316));
    let info = new.cmd(&["COMMAND", "INFO", "hsetex"]);
    assert!(
        matches!(&info, Resp::Array(items) if items.len() == 1 && matches!(&items[0], Resp::Array(_)))
    );
    let keys = new.cmd(&["COMMAND", "GETKEYS", "HSETEX", "k", "FIELDS", "1", "f", "v"]);
    assert_eq!(keys, Resp::Array(vec![Resp::Bulk(b"k".to_vec())]));
    new.kill();
}
