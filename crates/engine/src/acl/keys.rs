//! Key access requirements derived from command semantics.
use rr_commands::Op;

type Req = (Vec<u8>, bool, bool);

fn any(k: &[u8]) -> Req {
    (k.to_vec(), false, false)
}
fn read(k: &[u8]) -> Req {
    (k.to_vec(), true, false)
}
fn write(k: &[u8]) -> Req {
    (k.to_vec(), false, true)
}
fn rw(k: &[u8]) -> Req {
    (k.to_vec(), true, true)
}

fn streams_keys(a: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut i = 0;
    while i < a.len() {
        if a[i].eq_ignore_ascii_case(b"STREAMS") {
            let rest = &a[i + 1..];
            if rest.len() < 2 || !rest.len().is_multiple_of(2) {
                return vec![];
            }
            return rest[..rest.len() / 2].to_vec();
        }
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"COUNT" | b"BLOCK" | b"MAXCOUNT" | b"MAXSIZE" | b"CLAIM" => i += 2,
            b"GROUP" => i += 3,
            _ => i += 1,
        }
    }
    vec![]
}

fn migrate_keys(a: &[Vec<u8>]) -> Vec<Req> {
    let mut out = vec![];
    if let Some(k) = a.get(2).filter(|k| !k.is_empty()) {
        out.push(rw(k));
    }
    let mut i = 5;
    while i < a.len() {
        if a[i].eq_ignore_ascii_case(b"COPY") || a[i].eq_ignore_ascii_case(b"REPLACE") {
            i += 1;
        } else if a[i].eq_ignore_ascii_case(b"AUTH") {
            i += 2;
        } else if a[i].eq_ignore_ascii_case(b"AUTH2") {
            i += 3;
        } else if a[i].eq_ignore_ascii_case(b"KEYS") {
            for k in a.iter().skip(i + 1) {
                out.push(rw(k));
            }
            break;
        } else {
            i += 1;
        }
    }
    out
}

/// Key requirements with read/write attributes for ACL selectors.
pub(crate) fn key_requirements(op: &Op) -> Vec<Req> {
    let name = op.name.as_str();
    let a = &op.args;
    let mut out: Vec<Req> = vec![];
    if let Some(keys) = rr_commands::module_command_acl_keys(name, a) {
        return keys;
    }
    match name {
        "ACL" | "CONFIG" | "CLIENT" | "INFO" | "COMMAND" | "SCRIPT" | "FUNCTION" | "MODULE"
        | "CLUSTER" | "SENTINEL" | "ROLE" | "REPLCONF" | "REPLICAOF" | "SLAVEOF" | "SHUTDOWN"
        | "SAVE" | "BGSAVE" | "LASTSAVE" | "BGREWRITEAOF" | "WAIT" | "WAITAOF" | "PING"
        | "ECHO" | "HELLO" | "AUTH" | "RESET" | "QUIT" | "MULTI" | "EXEC" | "DISCARD"
        | "SELECT" | "UNWATCH" | "FLUSHDB" | "FLUSHALL" | "SWAPDB" | "DBSIZE" | "KEYS" | "SCAN"
        | "RANDOMKEY" | "TIME" | "PUBSUB" | "PUBLISH" | "SPUBLISH" | "SUBSCRIBE"
        | "UNSUBSCRIBE" | "PSUBSCRIBE" | "PUNSUBSCRIBE" | "SSUBSCRIBE" | "SUNSUBSCRIBE"
        | "REDIX.CLOCK" | "TRUETIME" | "LATENCY" | "SLOWLOG" | "DEBUG" | "MONITOR" | "FAILOVER" => {
            return vec![];
        }
        "WATCH" | "EXISTS" | "TOUCH" => return a.iter().map(|k| any(k)).collect(),
        "STRLEN" | "HLEN" | "LLEN" | "SCARD" | "ZCARD" | "XLEN" | "HEXISTS" | "HSTRLEN"
        | "SISMEMBER" | "TYPE" => return a.first().map(|k| vec![any(k)]).unwrap_or_default(),
        "MEMORY" if a.len() >= 2 && a[0].eq_ignore_ascii_case(b"USAGE") => {
            return vec![any(&a[1])];
        }
        "MEMORY" => return vec![],
        "OBJECT" if a.len() >= 2 => return vec![any(&a[1])],
        "OBJECT" => return vec![],
        "BITOP" if a.len() >= 3 => {
            out.push(write(&a[1]));
            for k in &a[2..] {
                out.push(read(k));
            }
            return out;
        }
        "COPY" if a.len() >= 2 => {
            out.push(read(&a[0]));
            out.push(write(&a[1]));
            return out;
        }
        "RENAME" | "RENAMENX" if a.len() >= 2 => {
            out.push(rw(&a[0]));
            out.push(write(&a[1]));
            return out;
        }
        "SMOVE" if a.len() >= 3 => {
            out.push(rw(&a[0]));
            out.push(write(&a[1]));
            return out;
        }
        "LMOVE" | "LMOVEM" | "BLMOVEM" | "ZMOVE" | "BZMOVE" | "ZMOVEMEMBER" | "RPOPLPUSH"
        | "BLMOVE" | "BRPOPLPUSH"
            if a.len() >= 2 =>
        {
            out.push(rw(&a[0]));
            out.push(write(&a[1]));
            return out;
        }
        "MIGRATE" if a.len() >= 3 => return migrate_keys(a),
        "SORT" | "SORT_RO" if !a.is_empty() => {
            out.push(read(&a[0]));
            let mut store: Option<&Vec<u8>> = None;
            let mut i = 1;
            while i < a.len() {
                if name == "SORT" && a[i].eq_ignore_ascii_case(b"STORE") && i + 1 < a.len() {
                    store = Some(&a[i + 1]);
                    i += 2;
                } else if (a[i].eq_ignore_ascii_case(b"BY") || a[i].eq_ignore_ascii_case(b"GET"))
                    && i + 1 < a.len()
                {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if let Some(k) = store {
                out.push(write(k));
            }
            return out;
        }
        "GEORADIUS"
        | "GEORADIUS_RO"
        | "GEORADIUSBYMEMBER"
        | "GEORADIUSBYMEMBER_RO"
        | "GEOSEARCH"
            if !a.is_empty() =>
        {
            out.push(read(&a[0]));
            let mut store: Option<&Vec<u8>> = None;
            let mut i = 1;
            while i < a.len() {
                if (a[i].eq_ignore_ascii_case(b"STORE") || a[i].eq_ignore_ascii_case(b"STOREDIST"))
                    && i + 1 < a.len()
                {
                    store = Some(&a[i + 1]);
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if let Some(k) = store {
                out.push(write(k));
            }
            return out;
        }
        "GEOSEARCHSTORE" if a.len() >= 2 => return vec![write(&a[0]), read(&a[1])],
        "MOVE" if !a.is_empty() => return vec![rw(&a[0])],
        "PFMERGE" if a.len() >= 2 => {
            out.push(rw(&a[0]));
            for k in &a[1..] {
                out.push(read(k));
            }
            return out;
        }
        "PFCOUNT" => return a.iter().map(|k| read(k)).collect(),
        "PFADD" => return a.iter().map(|k| write(k)).collect(),
        "RESTORE" if !a.is_empty() => return vec![write(&a[0])],
        "DUMP" if !a.is_empty() => return vec![read(&a[0])],
        "XGROUP" if a.len() >= 2 => {
            if a[0].eq_ignore_ascii_case(b"HELP") {
                return vec![];
            }
            return vec![write(&a[1])];
        }
        "XINFO" if a.len() >= 2 => {
            if a[0].eq_ignore_ascii_case(b"HELP") {
                return vec![];
            }
            return vec![read(&a[1])];
        }
        "XREAD" | "XREADGROUP" => {
            return streams_keys(a).iter().map(|k| read(k)).collect();
        }
        "EVAL" | "EVALSHA" | "EVAL_RO" | "EVALSHA_RO" => {
            if let Some(n) = a.get(1).and_then(|x| rr_kernel::integer(x))
                && n > 0
            {
                let readonly = name == "EVAL_RO" || name == "EVALSHA_RO";
                for k in a.iter().skip(2).take(n as usize) {
                    out.push(if readonly { read(k) } else { rw(k) });
                }
            }
            return out;
        }
        "FCALL" | "FCALL_RO" => {
            if let Some(n) = a.get(1).and_then(|x| rr_kernel::integer(x))
                && n > 0
            {
                for k in a.iter().skip(2).take(n as usize) {
                    out.push(if name == "FCALL_RO" { read(k) } else { rw(k) });
                }
            }
            return out;
        }
        "ZUNIONSTORE" | "ZINTERSTORE" | "ZDIFFSTORE" | "ZRANGESTORE" if a.len() >= 2 => {
            out.push(write(&a[0]));
            if name == "ZRANGESTORE" {
                out.push(read(&a[1]));
            } else if let Some(n) = rr_kernel::integer(&a[1])
                && n > 0
            {
                for k in a.iter().skip(2).take(n as usize) {
                    out.push(read(k));
                }
            }
            return out;
        }
        "SET" => {
            let k = a.first().map(|k| k.to_vec()).unwrap_or_default();
            let gets = a.iter().skip(2).any(|x| x.eq_ignore_ascii_case(b"GET"));
            return vec![if gets { rw(&k) } else { write(&k) }];
        }
        "BITFIELD" => {
            let k = a.first().map(|k| k.to_vec()).unwrap_or_default();
            let writes = a
                .iter()
                .skip(1)
                .any(|x| x.eq_ignore_ascii_case(b"SET") || x.eq_ignore_ascii_case(b"INCRBY"));
            return vec![if writes { rw(&k) } else { read(&k) }];
        }
        _ => {}
    }
    let Some(keys) = op.keys() else {
        return out;
    };
    if keys.is_empty() {
        return out;
    }
    if matches!(name, "SDIFFSTORE" | "SINTERSTORE" | "SUNIONSTORE") {
        out.push(write(keys[0]));
        for k in &keys[1..] {
            out.push(read(k));
        }
        return out;
    }
    let both = matches!(
        name,
        "INCR"
            | "DECR"
            | "INCRBY"
            | "DECRBY"
            | "INCRBYFLOAT"
            | "SETBIT"
            | "GETSET"
            | "GETDEL"
            | "GETEX"
            | "LPOP"
            | "RPOP"
            | "LMPOP"
            | "BLPOP"
            | "BRPOP"
            | "BLMPOP"
            | "SPOP"
            | "ZPOPMIN"
            | "ZPOPMAX"
            | "ZMPOP"
            | "BZPOPMIN"
            | "BZPOPMAX"
            | "BZMPOP"
            | "ZINCRBY"
            | "HINCRBY"
            | "HINCRBYFLOAT"
    );
    if both {
        return keys.into_iter().map(rw).collect();
    }
    if op.read_only() {
        if matches!(name, "BITFIELD_RO") {
            return keys.into_iter().map(read).collect();
        }
        return keys.into_iter().map(read).collect();
    }
    keys.into_iter().map(write).collect()
}
