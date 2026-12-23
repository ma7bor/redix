//! MIGRATE implementation using Redis RESTORE-ASKING payloads.
use super::*;
use rr_commands::Op;
use rr_kernel::Reply;
use std::{
    io::{BufRead, BufReader, Write},
    net::TcpStream,
    time::Duration,
};

fn parse_int(b: &[u8]) -> Result<i64, Reply> {
    rr_kernel::integer(b).ok_or_else(|| Reply::err("ERR value is not an integer or out of range"))
}

pub(crate) fn migrate(engine: &Arc<Engine>, args: &[Vec<u8>]) -> Reply {
    if args.len() < 5 {
        return Reply::err("ERR wrong number of arguments for 'migrate' command");
    }
    let host = String::from_utf8_lossy(&args[0]).to_string();
    let port = match parse_int(&args[1]) {
        Ok(p) if (1..=65535).contains(&p) => p as u16,
        _ => return Reply::err("ERR Invalid target port"),
    };
    let key_or_empty = args[2].clone();
    let dest_db = match parse_int(&args[3]) {
        Ok(d) if (0..16).contains(&d) => d as u8,
        _ => return Reply::err("ERR DB index is out of range"),
    };
    let timeout = match parse_int(&args[4]) {
        Ok(t) => {
            if t <= 0 {
                1000
            } else {
                t as u64
            }
        }
        _ => return Reply::err("ERR timeout is not an integer or out of range"),
    };
    let mut copy = false;
    let mut replace = false;
    let mut auth: Option<(Option<Vec<u8>>, Vec<u8>)> = None;
    let mut keys: Vec<Vec<u8>> = vec![];
    let mut keys_option = false;
    if !key_or_empty.is_empty() {
        keys.push(key_or_empty.clone());
    }
    let mut i = 5;
    while i < args.len() {
        if args[i].eq_ignore_ascii_case(b"COPY") {
            copy = true;
            i += 1;
        } else if args[i].eq_ignore_ascii_case(b"REPLACE") {
            replace = true;
            i += 1;
        } else if args[i].eq_ignore_ascii_case(b"AUTH") && i + 1 < args.len() {
            auth = Some((None, args[i + 1].clone()));
            i += 2;
        } else if args[i].eq_ignore_ascii_case(b"AUTH2") && i + 2 < args.len() {
            auth = Some((Some(args[i + 1].clone()), args[i + 2].clone()));
            i += 3;
        } else if args[i].eq_ignore_ascii_case(b"KEYS") {
            if !key_or_empty.is_empty() {
                return Reply::err(
                    "ERR When using MIGRATE KEYS option, the key argument must be set to the empty string",
                );
            }
            keys_option = true;
            if i + 1 < args.len() {
                keys.extend_from_slice(&args[i + 1..]);
            }
            break;
        } else {
            return Reply::err("ERR syntax error");
        }
    }
    if keys.is_empty() && !keys_option {
        return Reply::err("ERR syntax error");
    }
    if keys.is_empty() {
        return Reply::Status("NOKEY");
    }
    let addr = format!("{host}:{port}");
    let sock = match TcpStream::connect(&addr) {
        Ok(s) => s,
        Err(_) => return Reply::err("IOERR error or timeout connecting to the client"),
    };
    let _ = sock.set_read_timeout(Some(Duration::from_millis(timeout.max(1))));
    let _ = sock.set_write_timeout(Some(Duration::from_millis(timeout.max(1))));
    let mut writer = sock;
    let mut reader = BufReader::new(match writer.try_clone() {
        Ok(s) => s,
        Err(_) => return Reply::err("IOERR error or timeout connecting to the client"),
    });
    let send_cmd = |w: &mut TcpStream, parts: &[&[u8]]| -> std::io::Result<()> {
        let frame = Reply::Array(parts.iter().map(|p| Reply::Bulk(p.to_vec())).collect());
        rr_resp::write(w, rr_resp::Protocol::Resp2, &frame)?;
        w.flush()
    };
    let read_status = |r: &mut BufReader<TcpStream>| -> std::io::Result<(bool, String)> {
        let mut line = String::new();
        r.read_line(&mut line)?;
        if line.starts_with('+') || line.starts_with(':') {
            Ok((true, line[1..].trim().to_string()))
        } else if line.starts_with('-') {
            Ok((
                false,
                line.strip_prefix('-').unwrap_or(&line).trim().to_string(),
            ))
        } else if let Some(len) = line.strip_prefix('$') {
            let n: i64 = len.trim().parse().unwrap_or(-1);
            if n >= 0 {
                let mut buf = vec![0u8; n as usize + 2];
                std::io::Read::read_exact(r, &mut buf)?;
            }
            Ok((true, String::new()))
        } else {
            Ok((true, String::new()))
        }
    };
    if let Some((user, pass)) = &auth {
        let sent = if let Some(u) = user {
            send_cmd(&mut writer, &[b"AUTH", u, pass])
        } else {
            send_cmd(&mut writer, &[b"AUTH", pass])
        };
        if sent.is_err() {
            return Reply::err("IOERR error or timeout writing to target instance");
        }
        match read_status(&mut reader) {
            Ok((true, _)) => {}
            Ok((false, err)) => {
                return Reply::Error(format!("ERR Target instance replied with error: {err}"));
            }
            Err(_) => {
                return Reply::err("IOERR error or timeout reading from target instance");
            }
        }
    }
    if dest_db != 0 {
        if send_cmd(&mut writer, &[b"SELECT", dest_db.to_string().as_bytes()]).is_err() {
            return Reply::err("IOERR error or timeout writing to target instance");
        }
        match read_status(&mut reader) {
            Ok((true, _)) => {}
            Ok((false, err)) => {
                return Reply::Error(format!("ERR Target instance replied with error: {err}"));
            }
            Err(_) => {
                return Reply::err("IOERR error or timeout reading from target instance");
            }
        }
    }
    let sample = engine.clock().sample();
    if engine.clock().enabled() && !sample.trusted() {
        return Reply::Error(rr_kernel::ClockError::Untrusted(sample.state).to_string());
    }
    let now = sample.earliest_ms();
    let mut migrated = 0usize;
    let mut had_keys = 0usize;
    for key in keys {
        let Some(entry) = engine.get_entry(0, &key) else {
            continue;
        };
        had_keys += 1;
        let ttl = match entry.deadline {
            Some(d) if d > now => (d - now) as u64,
            Some(_) => continue,
            None => 0,
        };
        let payload = rr_rdb::encode_dump(&entry.data, entry.field_ttls());
        let ttl_s = ttl.to_string();
        let mut parts: Vec<&[u8]> = vec![
            b"RESTORE-ASKING".as_slice(),
            key.as_slice(),
            ttl_s.as_bytes(),
            payload.as_slice(),
        ];
        if replace {
            parts.push(b"REPLACE");
        }
        if send_cmd(&mut writer, &parts).is_err() {
            return Reply::err("IOERR error or timeout writing to target instance");
        }
        match read_status(&mut reader) {
            Ok((true, _)) => {
                migrated += 1;
            }
            Ok((false, err)) => {
                return Reply::Error(format!("ERR Target instance replied with error: {err}"));
            }
            Err(_) => {
                return Reply::err("IOERR error or timeout reading from target instance");
            }
        }
        if !copy {
            let mut conn = engine.connect(0);
            let _ = conn.execute(
                0,
                vec![Op {
                    name: "DEL".into(),
                    args: vec![key.clone()],
                }],
                true,
            );
        }
    }
    if migrated == 0 && had_keys == 0 {
        Reply::Status("NOKEY")
    } else {
        Reply::Status("OK")
    }
}
