//! Cluster key extraction, slot hashing and MOVED/ASK routing decisions.
use super::*;
use rr_commands::Op;

#[derive(Debug, Clone)]
pub enum RouteDecision {
    Allow,
    Moved(u16, String),
    Ask(u16, String),
    CrossSlot,
    ClusterDown(String),
}
impl RouteDecision {
    pub fn into_reply(self) -> Reply {
        match self {
            Self::Allow => Reply::Status("OK"),
            Self::Moved(slot, ep) => Reply::Error(format!("MOVED {slot} {ep}")),
            Self::Ask(slot, ep) => Reply::Error(format!("ASK {slot} {ep}")),
            Self::CrossSlot => Reply::err("CROSSSLOT Keys in request don't hash to the same slot"),
            Self::ClusterDown(m) => Reply::Error(format!("CLUSTERDOWN {m}")),
        }
    }
    pub fn is_allow(&self) -> bool {
        matches!(self, Self::Allow)
    }
}

pub fn crc16(data: &[u8]) -> u16 {
    let mut crc = 0u16;
    for &b in data {
        crc ^= (b as u16) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc
}

pub fn key_slot(key: &[u8]) -> u16 {
    if let Some(start) = key.iter().position(|&b| b == b'{')
        && let Some(rel) = key[start + 1..].iter().position(|&b| b == b'}')
        && rel > 0
    {
        return crc16(&key[start + 1..start + 1 + rel]) & 0x3fff;
    }
    crc16(key) & 0x3fff
}

fn find_streams_keys(args: &[Vec<u8>]) -> Option<Vec<Vec<u8>>> {
    let pos = args
        .iter()
        .position(|x| x.eq_ignore_ascii_case(b"STREAMS"))?;
    let rest = &args[pos + 1..];
    if rest.is_empty() || !rest.len().is_multiple_of(2) {
        return None;
    }
    Some(rest[..rest.len() / 2].to_vec())
}

fn numkeys_keys(args: &[Vec<u8>]) -> Option<Vec<Vec<u8>>> {
    let n = rr_kernel::integer(args.get(1)?)?;
    let n = usize::try_from(n).ok()?;
    if 2 + n > args.len() {
        return None;
    }
    Some(args[2..2 + n].to_vec())
}

pub fn extract_keys(name: &str, args: &[Vec<u8>]) -> Option<Vec<Vec<u8>>> {
    let upper = name.to_ascii_uppercase();
    match upper.as_str() {
        "EVAL" | "EVAL_RO" | "EVALSHA" | "EVALSHA_RO" | "FCALL" | "FCALL_RO" => {
            return numkeys_keys(args);
        }
        "XREAD" | "XREADGROUP" => return find_streams_keys(args),
        "WATCH" => return Some(args.to_vec()),
        "SORT" | "SORT_RO" => {
            let mut keys = vec![args.first()?.clone()];
            let mut i = 1;
            while i + 1 < args.len() {
                if args[i].eq_ignore_ascii_case(b"STORE") {
                    keys.push(args[i + 1].clone());
                    i += 2;
                } else {
                    i += 1;
                }
            }
            return Some(keys);
        }
        "COPY" | "RENAME" | "RENAMENX" => {
            if args.len() < 2 {
                return None;
            }
            return Some(vec![args[0].clone(), args[1].clone()]);
        }
        "MOVE" | "RESTORE" | "RESTORE-ASKING" | "DUMP" => {
            return args.first().map(|k| vec![k.clone()]);
        }
        "BITOP" => {
            if args.len() < 2 {
                return None;
            }
            return Some(args[1..].to_vec());
        }
        "PFCOUNT" | "PFMERGE" => return Some(args.to_vec()),
        "PFADD" => return args.first().map(|k| vec![k.clone()]),
        "GEORADIUS"
        | "GEORADIUS_RO"
        | "GEORADIUSBYMEMBER"
        | "GEORADIUSBYMEMBER_RO"
        | "GEOSEARCH" => {
            let mut keys = vec![args.first()?.clone()];
            let mut i = 1;
            while i + 1 < args.len() {
                if args[i].eq_ignore_ascii_case(b"STORE")
                    || args[i].eq_ignore_ascii_case(b"STOREDIST")
                {
                    keys.push(args[i + 1].clone());
                    i += 2;
                } else {
                    i += 1;
                }
            }
            return Some(keys);
        }
        "OBJECT" => {
            if args.len() < 2 {
                return None;
            }
            return Some(vec![args[1].clone()]);
        }
        "MEMORY" => {
            if args.len() >= 2 && args[0].eq_ignore_ascii_case(b"USAGE") {
                return Some(vec![args[1].clone()]);
            }
            return Some(vec![]);
        }
        "XGROUP" | "XINFO" => {
            if args.len() >= 2 {
                return Some(vec![args[1].clone()]);
            }
            return Some(vec![]);
        }
        _ => {}
    }
    let op = Op::parse({
        let mut full = vec![name.as_bytes().to_vec()];
        full.extend_from_slice(args);
        full
    })
    .ok()?;
    match op.keys() {
        Some(keys) => Some(keys.into_iter().map(|k| k.to_vec()).collect()),
        None => Some(vec![]),
    }
}

impl Cluster {
    pub fn endpoint(&self, node_id: &str) -> String {
        let st = self.state.lock().unwrap();
        let (ip, port) = st
            .nodes
            .get(node_id)
            .map(|n| {
                let ip = if n.ip.is_empty() {
                    self.announce_ip
                        .clone()
                        .unwrap_or_else(|| "127.0.0.1".into())
                } else {
                    n.ip.clone()
                };
                (ip, n.port)
            })
            .unwrap_or_else(|| ("127.0.0.1".into(), self.client_port));
        if ip.contains(':') {
            format!("[{ip}]:{port}")
        } else {
            format!("{ip}:{port}")
        }
    }

    pub fn decide_slot(
        &self,
        slot: u16,
        keys_exist_missing: impl Fn(&[u8]) -> bool,
        keys: &[Vec<u8>],
        read_only: bool,
        client_readonly: bool,
        asking: bool,
    ) -> RouteDecision {
        let st = self.state.lock().unwrap();
        let Some(owner) = st.slots.get(slot as usize).and_then(|o| o.clone()) else {
            return RouteDecision::ClusterDown("Hash slot not served".into());
        };
        let me = st.nodes.get(&self.my_id);
        let am_master = me.is_some_and(|n| n.is_master());
        let my_master = st.self_master_id(&self.my_id);
        if owner == self.my_id && am_master {
            let target = st.migrating.get(&slot).cloned();
            if let Some(target) = target {
                let missing = keys.iter().any(|k| keys_exist_missing(k));
                if missing {
                    drop(st);
                    return RouteDecision::Ask(slot, self.endpoint(&target));
                }
            }
            if st.importing.contains_key(&slot) && !asking {
                // Importing node still sees the source as owner; this branch is
                // reachable only if ownership has already flipped locally.
            }
            if !st.cluster_ok(self.require_full_coverage)
                && !(self.allow_reads_when_down && read_only)
            {
                return RouteDecision::ClusterDown("The cluster is down".into());
            }
            return RouteDecision::Allow;
        }
        if let Some(src) = st.importing.get(&slot)
            && asking
            && src == &owner
        {
            return RouteDecision::Allow;
        }
        if let Some(master) = my_master
            && owner == master
            && read_only
            && client_readonly
            && st.nodes.get(&self.my_id).is_some_and(|n| n.is_slave())
        {
            if !st.cluster_ok(self.require_full_coverage) && !self.allow_reads_when_down {
                return RouteDecision::ClusterDown("The cluster is down".into());
            }
            return RouteDecision::Allow;
        }
        if owner == self.my_id {
            if !st.cluster_ok(self.require_full_coverage)
                && !(self.allow_reads_when_down && read_only)
            {
                return RouteDecision::ClusterDown("The cluster is down".into());
            }
            return RouteDecision::Allow;
        }
        drop(st);
        RouteDecision::Moved(slot, self.endpoint(&owner))
    }

    pub fn route(
        &self,
        name: &str,
        args: &[Vec<u8>],
        client_readonly: bool,
        asking: bool,
    ) -> RouteDecision {
        let Some(keys) = extract_keys(name, args) else {
            return RouteDecision::Allow;
        };
        if keys.is_empty() {
            return RouteDecision::Allow;
        }
        let first = key_slot(&keys[0]);
        if keys[1..].iter().any(|k| key_slot(k) != first) {
            return RouteDecision::CrossSlot;
        }
        let mut read_only = self.engine_preview_read_only(name);
        if matches!(
            name.to_ascii_uppercase().as_str(),
            "GET"
                | "MGET"
                | "EXISTS"
                | "TTL"
                | "PTTL"
                | "TYPE"
                | "STRLEN"
                | "HGET"
                | "HMGET"
                | "HGETALL"
                | "LRANGE"
                | "LLEN"
                | "SMEMBERS"
                | "SCARD"
                | "SISMEMBER"
                | "ZSCORE"
                | "ZRANGE"
                | "ZCARD"
                | "XLEN"
                | "XRANGE"
                | "XREVRANGE"
                | "EVAL_RO"
                | "EVALSHA_RO"
                | "FCALL_RO"
                | "SORT_RO"
                | "DUMP"
        ) {
            read_only = true;
        }
        let engine = self.engine.clone();
        let keys_clone = keys.clone();
        self.decide_slot(
            first,
            move |k| !engine.key_exists(0, k),
            &keys_clone,
            read_only,
            client_readonly,
            asking,
        )
    }

    fn engine_preview_read_only(&self, name: &str) -> bool {
        let _ = self;
        matches!(
            name.to_ascii_uppercase().as_str(),
            "GET"
                | "GETRANGE"
                | "SUBSTR"
                | "STRLEN"
                | "MGET"
                | "GETBIT"
                | "BITCOUNT"
                | "BITPOS"
                | "BITFIELD_RO"
                | "ECHO"
                | "PING"
                | "PUBLISH"
                | "DBSIZE"
                | "TIME"
                | "EXISTS"
                | "TOUCH"
                | "TYPE"
                | "TTL"
                | "PTTL"
                | "EXPIRETIME"
                | "PEXPIRETIME"
                | "KEYS"
                | "SCAN"
                | "RANDOMKEY"
                | "OBJECT"
                | "MEMORY"
                | "DUMP"
                | "GEOPOS"
                | "GEOHASH"
                | "GEODIST"
                | "GEOSEARCH"
                | "PFCOUNT"
                | "LLEN"
                | "LINDEX"
                | "LRANGE"
                | "LPOS"
                | "HLEN"
                | "HGETALL"
                | "HKEYS"
                | "HVALS"
                | "HSTRLEN"
                | "HEXISTS"
                | "HMGET"
                | "HGET"
                | "HRANDFIELD"
                | "HSCAN"
                | "SMEMBERS"
                | "SCARD"
                | "SISMEMBER"
                | "SMISMEMBER"
                | "SDIFF"
                | "SINTER"
                | "SUNION"
                | "SINTERCARD"
                | "SSCAN"
                | "SRANDMEMBER"
                | "ZCARD"
                | "ZSCORE"
                | "ZMSCORE"
                | "ZRANGE"
                | "ZREVRANGE"
                | "ZRANGEBYSCORE"
                | "ZREVRANGEBYSCORE"
                | "ZRANGEBYLEX"
                | "ZREVRANGEBYLEX"
                | "ZRANK"
                | "ZREVRANK"
                | "ZCOUNT"
                | "ZLEXCOUNT"
                | "ZUNION"
                | "ZINTER"
                | "ZDIFF"
                | "ZINTERCARD"
                | "ZRANDMEMBER"
                | "ZSCAN"
                | "XLEN"
                | "XRANGE"
                | "XREVRANGE"
                | "XPENDING"
                | "XINFO"
                | "SORT_RO"
        )
    }

    pub fn route_ops(&self, ops: &[Op], client_readonly: bool, asking: bool) -> RouteDecision {
        let mut keys = Vec::new();
        let mut read_only = true;
        for op in ops {
            if matches!(op.name.as_str(), "SELECT" | "UNWATCH" | "__ACL_CHANGED__") {
                continue;
            }
            if !op.read_only() {
                read_only = false;
            }
            if let Some(mut k) = extract_keys(&op.name, &op.args) {
                keys.append(&mut k);
            }
        }
        if keys.is_empty() {
            return RouteDecision::Allow;
        }
        let first = key_slot(&keys[0]);
        if keys[1..].iter().any(|k| key_slot(k) != first) {
            return RouteDecision::CrossSlot;
        }
        let engine = self.engine.clone();
        let keys_clone = keys.clone();
        self.decide_slot(
            first,
            move |k| !engine.key_exists(0, k),
            &keys_clone,
            read_only,
            client_readonly,
            asking,
        )
    }
}
