//! Absolute effects in a single RESP transaction. Never re-run a script on recovery.
use rr_kernel::Args;
use rr_keyspace::{Data, Entry, Id};
use std::{
    collections::HashMap,
    io::{self, BufRead, Write},
};
fn frame(v: &mut Vec<u8>, a: &[&[u8]]) {
    write!(v, "*{}\r\n", a.len()).unwrap();
    for b in a {
        write!(v, "${}\r\n", b.len()).unwrap();
        v.extend_from_slice(b);
        v.extend(b"\r\n")
    }
}
pub fn encode(changes: &HashMap<Id, Option<Entry>>) -> Vec<u8> {
    let mut v = vec![];
    frame(&mut v, &[b"MULTI"]);
    let mut selected = None;
    for ((db, key), value) in changes {
        if selected != Some(db) {
            frame(&mut v, &[b"SELECT", db.to_string().as_bytes()]);
            selected = Some(db)
        }
        frame(&mut v, &[b"DEL", key]);
        let Some(entry) = value else { continue };
        match &entry.data {
            Data::String(b) => {
                for (i, part) in b.as_slice().chunks(8 << 20).enumerate() {
                    frame(
                        &mut v,
                        &[if i == 0 { b"SET" } else { b"APPEND" }, key, part],
                    )
                }
                if b.is_empty() {
                    frame(&mut v, &[b"SET", key, b""])
                }
            }
            Data::Hash(_) | Data::Set(_) if !entry.field_ttls.is_empty() => {
                let payload = rr_rdb::encode_dump(&entry.data, &entry.field_ttls);
                frame(&mut v, &[b"RESTORE", key, b"0", &payload, b"REPLACE"]);
            }
            Data::Hash(m) => {
                for (k, b) in m {
                    frame(&mut v, &[b"HSET", key, k, b])
                }
            }
            Data::List(l) => {
                for b in l {
                    frame(&mut v, &[b"RPUSH", key, b])
                }
            }
            Data::Set(s) => {
                for b in s {
                    frame(&mut v, &[b"SADD", key, b])
                }
            }
            Data::Zset(z) => {
                for (k, x) in z {
                    frame(&mut v, &[b"ZADD", key, x.to_string().as_bytes(), k])
                }
            }
            // RESTORE retains stream high-water marks, empty streams and pending
            // deliveries whose entries have been deleted. XCLAIM cannot recreate those.
            Data::Stream(_)
            | Data::Array(_)
            | Data::Gcra(_)
            | Data::Bitmap { .. }
            | Data::Module { .. } => {
                let payload = rr_rdb::encode_dump(&entry.data, &entry.field_ttls);
                frame(&mut v, &[b"RESTORE", key, b"0", &payload, b"REPLACE"]);
            }
        }
        if let Some(t) = entry.deadline {
            frame(&mut v, &[b"PEXPIREAT", key, t.to_string().as_bytes()])
        }
    }
    frame(&mut v, &[b"EXEC"]);
    v
}
pub fn batch(r: &mut impl BufRead) -> io::Result<Option<Vec<Args>>> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "expected complete MULTI/EXEC effects",
        )
    };
    let mut ops = vec![];
    let mut total = 0;
    loop {
        if r.fill_buf()?.is_empty() && total == 0 {
            return Ok(None);
        }
        if r.fill_buf()?.first() != Some(&b'*') {
            return Err(invalid());
        }
        let a = rr_resp::read(r)?.ok_or_else(invalid)?;
        let cmd = a.first().ok_or_else(invalid)?.as_slice();
        if total == 0 {
            if cmd == b"PING" && a.len() == 1 {
                continue;
            }
            if cmd != b"MULTI" || a.len() != 1 {
                return Err(invalid());
            }
        } else if cmd == b"EXEC" && a.len() == 1 {
            return Ok(Some(ops));
        } else if !matches!(
            cmd,
            b"SELECT"
                | b"SET"
                | b"APPEND"
                | b"DEL"
                | b"HSET"
                | b"RPUSH"
                | b"SADD"
                | b"ZADD"
                | b"PEXPIREAT"
                | b"XADD"
                | b"XGROUP"
                | b"XSETID"
                | b"XCLAIM"
                | b"XDEL"
                | b"XACK"
                | b"XREADGROUP"
                | b"XTRIM"
                | b"XAUTOCLAIM"
                | b"RESTORE"
        ) {
            return Err(invalid());
        }
        total += a.iter().map(|x| x.len() + 24).sum::<usize>();
        if total > 512 << 20 {
            return Err(invalid());
        }
        if cmd != b"MULTI" {
            ops.push(a)
        }
    }
}

pub fn next_command(r: &mut impl BufRead) -> io::Result<Option<Args>> {
    loop {
        if r.fill_buf()?.is_empty() {
            return Ok(None);
        }
        let a = match rr_resp::read(r) {
            Ok(Some(a)) => a,
            Ok(None) => return Ok(None),
            Err(e) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid AOF command: {e}"),
                ));
            }
        };
        if a.is_empty() {
            continue;
        }
        if a[0].first() == Some(&b'#') {
            continue;
        }
        return Ok(Some(a));
    }
}
