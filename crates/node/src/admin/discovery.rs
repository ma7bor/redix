//! Discovery must not narrow execution reservations for scripts, SORT or streams.
use super::*;

pub(super) fn keys(args: &[Vec<u8>], with_flags: bool, compat: rr_kernel::RedisCompat) -> Reply {
    let invalid = || Reply::err("ERR Invalid arguments specified for command");
    let Ok(op) = Op::parse(args.to_vec()) else {
        return Reply::err("ERR Invalid command specified");
    };
    if rr_commands::requires_8_12(&op.name) && !compat.supports_8_12() {
        return Reply::err("ERR Invalid command specified");
    }
    let a = &op.args;
    let name = op.name.as_str();
    let mut dest = None;
    let keys: Vec<&[u8]> = match name {
        "SORT" | "SORT_RO" => {
            let mut i = 1;
            while i < a.len() {
                match a[i].to_ascii_uppercase().as_slice() {
                    b"BY" | b"GET" => i += 2,
                    b"LIMIT" => i += 3,
                    b"STORE" if name == "SORT" => {
                        dest = a.get(i + 1);
                        i += 2;
                    }
                    _ => i += 1,
                }
            }
            vec![&a[0]]
        }
        "EVAL" | "EVAL_RO" | "EVALSHA" | "EVALSHA_RO" | "FCALL" | "FCALL_RO" => {
            let Some(n) = a
                .get(1)
                .and_then(|x| integer(x))
                .and_then(|x| usize::try_from(x).ok())
                .filter(|n| *n <= a.len() - 2)
            else {
                return invalid();
            };
            a[2..2 + n].iter().map(Vec::as_slice).collect()
        }
        "XREAD" | "XREADGROUP" => {
            let Some(index) = a.iter().position(|x| x.eq_ignore_ascii_case(b"STREAMS")) else {
                return invalid();
            };
            let tail = &a[index + 1..];
            if tail.is_empty() || !tail.len().is_multiple_of(2) {
                return invalid();
            }
            tail[..tail.len() / 2].iter().map(Vec::as_slice).collect()
        }
        "XGROUP" | "XINFO" | "OBJECT" | "MEMORY" => {
            a.get(1).map_or_else(Vec::new, |k| vec![k.as_slice()])
        }
        "COPY" => vec![&a[0], &a[1]],
        "BITOP" => a[1..].iter().map(Vec::as_slice).collect(),
        "DUMP" | "RESTORE" | "GEOPOS" | "GEOHASH" | "GEODIST" | "GEOSEARCH" | "MOVE" => vec![&a[0]],
        "PFCOUNT" => a.iter().map(Vec::as_slice).collect(),
        _ => op.keys().unwrap_or_default(),
    };
    if keys.is_empty()
        && !matches!(
            name,
            "EVAL" | "EVAL_RO" | "EVALSHA" | "EVALSHA_RO" | "FCALL" | "FCALL_RO"
        )
    {
        return Reply::err("ERR The command has no key arguments");
    }
    let n = keys.len();
    Reply::Array(
        keys.into_iter()
            .chain(dest.map(Vec::as_slice))
            .enumerate()
            .map(|(i, key)| {
                let key = Reply::Bulk(key.to_vec());
                if !with_flags {
                    return key;
                }
                let flags: &[&str] = match name {
                    "SET" if a[2..].iter().any(|x| x.eq_ignore_ascii_case(b"GET")) => {
                        &["RW", "access", "update"]
                    }
                    "MSET" | "SET" | "SETEX" | "PSETEX" => &["OW", "update"],
                    "MSETNX" | "SETNX" => &["OW", "insert"],
                    "DEL" | "UNLINK" => &["RM", "delete"],
                    "SORT" if i == n => &["OW", "update"],
                    "SORT" | "SORT_RO" | "XREAD" => &["RO", "access"],
                    "EVAL" | "EVALSHA" | "FCALL" => &["RW", "access", "update"],
                    _ if op.read_only() => &["RO", "access"],
                    _ => &["RW", "access", "update"],
                };
                Reply::Array(vec![
                    key,
                    Reply::Set(flags.iter().map(|x| Reply::Status(x)).collect()),
                ])
            })
            .collect(),
    )
}
