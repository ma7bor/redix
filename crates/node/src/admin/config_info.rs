//! Runtime CONFIG and INFO reporting, including memory accounting.
use super::*;

impl Admin {
    pub(super) fn config(&self, a: &Args) -> Reply {
        let sub = a.get(1).map(|x| x.to_ascii_uppercase()).unwrap_or_default();
        match sub.as_slice() {
            b"GET" if a.len() >= 3 => {
                let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner());
                let mut out = vec![];
                for pat in &a[2..] {
                    let p = pat.to_ascii_lowercase();
                    for (k, v) in cfg.iter() {
                        if glob(&p, k.as_bytes()) {
                            out.push(Reply::bulk(k.as_str()));
                            out.push(Reply::Bulk(v.clone()));
                        }
                    }
                }
                Reply::Map(out)
            }
            b"SET" if a.len() >= 4 && (a.len() - 2).is_multiple_of(2) => {
                let mut cfg = self.config.lock().unwrap_or_else(|e| e.into_inner());
                let mut staged = BTreeMap::new();
                let mut memory = None;
                let mut policy = None;
                let mut lua = None;
                for pair in a[2..].chunks_exact(2) {
                    let key = String::from_utf8_lossy(&pair[0]).to_ascii_lowercase();
                    if staged.contains_key(&key) {
                        return Reply::Error(format!("ERR Duplicate parameter '{key}' specified"));
                    }
                    let invalid = |why: &str| {
                        Reply::Error(format!(
                            "ERR CONFIG SET failed (possibly related to argument '{key}') - {why}"
                        ))
                    };
                    let mut value = pair[1].clone();
                    match key.as_str() {
                        "maxclients" => {
                            let Some(n) = std::str::from_utf8(&value)
                                .ok()
                                .and_then(|x| x.parse::<usize>().ok())
                                .filter(|n| *n > 0)
                            else {
                                return invalid("argument must be a positive integer");
                            };
                            value = n.to_string().into_bytes();
                        }
                        "maxmemory" => {
                            let Some(bytes) = rr_engine::parse_memory_bytes(&value) else {
                                return invalid("argument must be a memory value");
                            };
                            memory = Some(bytes);
                            value = bytes.to_string().into_bytes();
                        }
                        "maxmemory-policy" => {
                            let Some(p) = std::str::from_utf8(&value)
                                .ok()
                                .and_then(rr_engine::MemoryPolicy::parse)
                            else {
                                return invalid(
                                    "argument(s) must be one of the following: volatile-lru, volatile-lfu, volatile-random, volatile-ttl, allkeys-lru, allkeys-lfu, allkeys-random, noeviction",
                                );
                            };
                            policy = Some(p);
                            value = p.as_str().as_bytes().to_vec();
                        }
                        "lua-time-limit" => {
                            let Some(n) = std::str::from_utf8(&value)
                                .ok()
                                .and_then(|x| x.parse::<u64>().ok())
                            else {
                                return invalid("argument must be a non-negative integer");
                            };
                            lua = Some(n);
                        }
                        "appendonly" => {
                            value.make_ascii_lowercase();
                            if !matches!(value.as_slice(), b"yes" | b"no") {
                                return invalid("argument must be 'yes' or 'no'");
                            }
                            if value == b"no" && self.engine.aof_enabled() {
                                return invalid("disabling the active AOF requires a restart");
                            }
                        }
                        "appendfsync" => {
                            value.make_ascii_lowercase();
                            if !matches!(value.as_slice(), b"always" | b"everysec" | b"no") {
                                return invalid(
                                    "argument(s) must be one of the following: always, everysec, no",
                                );
                            }
                        }
                        "requirepass" | "aclfile" => {}
                        "list-max-ziplist-size"
                        | "list-max-listpack-size"
                        | "set-max-intset-entries"
                        | "hash-max-listpack-entries"
                        | "hash-max-listpack-value"
                        | "hash-max-ziplist-value"
                        | "zset-max-listpack-entries"
                        | "zset-max-ziplist-entries" => {
                            if integer(&value).is_none() {
                                return invalid("argument must be an integer");
                            }
                        }
                        k if k.starts_with("redix-clock-")
                            || k.starts_with("redix-commit-wait") =>
                        {
                            return Reply::err("ERR clock configuration is immutable at runtime");
                        }
                        _ if cfg.contains_key(&key) => {
                            return invalid("can't set immutable config");
                        }
                        _ => {
                            return Reply::Error(format!(
                                "ERR Unknown option or number of arguments for CONFIG SET - '{key}'"
                            ));
                        }
                    }
                    staged.insert(key, value);
                }
                // Validate the entire request and perform fallible work before publishing any pair.
                if staged.get("appendonly").is_some_and(|x| x == b"yes")
                    && !self.engine.aof_enabled()
                {
                    let path = |k: &str| PathBuf::from(String::from_utf8_lossy(&cfg[k]).as_ref());
                    let dir = path("dir");
                    if dir.join(path("appenddirname")).exists() || self.file.is_some() {
                        return Reply::err(
                            "ERR CONFIG SET failed - existing persistence configuration requires startup recovery",
                        );
                    }
                    if let Err(e) = self.engine.enable_aof(&dir.join(path("appendfilename"))) {
                        return Reply::Error(format!(
                            "ERR CONFIG SET failed - cannot enable appendonly: {e}"
                        ));
                    }
                }
                if let Some(mc) = staged.get("maxclients")
                    && let Ok(s) = std::str::from_utf8(mc)
                    && let Ok(n) = s.parse::<usize>()
                {
                    self.maxclients.store(n, Ordering::Release);
                }
                if let Some(p) = policy {
                    self.engine.set_maxmemory_policy(p);
                }
                if let Some(bytes) = memory {
                    self.engine.set_maxmemory(bytes);
                }
                if let Some(limit) = lua {
                    self.engine.set_lua_time_limit(limit);
                }
                if let Some(password) = staged.get("requirepass") {
                    self.engine.acl().set_default_password(
                        (!password.is_empty()).then_some(password.as_slice()),
                    );
                }
                if let Some(file) = staged.get("aclfile") {
                    self.engine.acl().set_file(
                        (!file.is_empty())
                            .then(|| PathBuf::from(String::from_utf8_lossy(file).as_ref())),
                    );
                }
                cfg.extend(staged);
                OK
            }
            b"GETSET" | b"RESETSTAT" | b"REWRITE" => OK,
            _ => Reply::err(
                "ERR unknown subcommand or wrong number of arguments for 'config' command",
            ),
        }
    }
    pub(super) fn role(&self) -> Reply {
        let offset = Reply::Int(self.engine.replication_offset() as i64);
        if let Some((host, port)) = self
            .master
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            let state = if self.engine.upstream_connected() {
                "connected"
            } else {
                "connect"
            };
            return Reply::Array(vec![
                Reply::bulk("slave"),
                Reply::bulk(host),
                Reply::Int(port.into()),
                Reply::bulk(state),
                offset,
            ]);
        }
        let replicas = self.replicas.lock().unwrap_or_else(|e| e.into_inner());
        let ports = self.replica_ports.lock().unwrap_or_else(|e| e.into_inner());
        let connections = replicas
            .iter()
            .filter_map(|(id, socket)| {
                let addr = socket.peer_addr().ok()?;
                let ack = self.engine.replica_offset(addr)?;
                Some(Reply::Array(vec![
                    Reply::bulk(addr.ip().to_string()),
                    Reply::bulk(ports.get(id).copied().unwrap_or(0).to_string()),
                    Reply::bulk(ack.to_string()),
                ]))
            })
            .collect();
        Reply::Array(vec![
            Reply::bulk("master"),
            offset,
            Reply::Array(connections),
        ])
    }
    pub(super) fn info(&self, a: &Args) -> Reply {
        let _ = a;
        let role = if self.replica.load(Ordering::Acquire) {
            "slave"
        } else {
            "master"
        };
        let last = self.last.load(Ordering::Acquire);
        let cluster = self
            .config
            .lock()
            .unwrap()
            .get("cluster-enabled")
            .is_some_and(|v| v == b"yes");
        let mode = if cluster { "cluster" } else { "standalone" };
        let runid = self.engine.replication_replid();
        let offset = self.engine.replication_offset();
        let mut repl = format!(
            "# Replication\r\nrole:{role}\r\nconnected_slaves:",
            role = role
        );
        let ports: Vec<u16> = self
            .replica_ports
            .lock()
            .unwrap()
            .values()
            .copied()
            .collect();
        repl.push_str(&ports.len().to_string());
        repl.push_str("\r\n");
        for (i, port) in ports.iter().enumerate() {
            repl.push_str(&format!(
                "slave{i}:ip=127.0.0.1,port={port},state=online,offset={offset},lag=0\r\n"
            ));
        }
        if role == "slave" {
            let (host, port) = self
                .master
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| ("127.0.0.1".into(), 0));
            let link = if self.engine.upstream_connected() {
                "up"
            } else {
                "down"
            };
            repl.push_str(&format!(
                "master_host:{host}\r\nmaster_port:{port}\r\nmaster_link_status:{link}\r\nmaster_last_io_seconds_ago:0\r\nslave_read_repl_offset:{offset}\r\nslave_repl_offset:{offset}\r\nslave_priority:100\r\nmaster_replid:{runid}\r\nmaster_repl_offset:{offset}\r\n"
            ));
        } else {
            repl.push_str(&format!(
                "master_replid:{runid}\r\nmaster_repl_offset:{offset}\r\n"
            ));
        }
        let cs = self.engine.clock().sample();
        let cc = self.engine.clock().config();
        let usable = !cc.enabled || cs.trusted();
        let cinfo = format!(
            "# Clock\r\nclock_mode:{}\r\nclock_state:{}\r\nclock_usable:{}\r\nclock_earliest_ns:{}\r\nclock_latest_ns:{}\r\nclock_sync_age_ms:{}\r\nclock_epoch:{}\r\n\r\n",
            if cc.enabled { "bounded" } else { "legacy" },
            cs.state.as_str(),
            if usable { 1 } else { 0 },
            cs.earliest_ns,
            cs.latest_ns,
            cs.sync_age_ms,
            cs.epoch
        );
        let version = self.engine.compat().as_str();
        let used = self.engine.used_memory();
        let used_human = rr_engine::human_bytes(used);
        let changes = self.engine.unsaved_changes();
        let maxmemory = self.engine.maxmemory();
        let maxmemory_human = rr_engine::human_bytes(maxmemory);
        let policy = self.engine.maxmemory_policy().as_str();
        let maxclients = self.maxclients.load(Ordering::Acquire);
        let text = format!(
            "# Server\r\nredis_version:{version}\r\nredis_mode:{mode}\r\nrun_id:{runid}\r\nprocess_id:{}\r\n\r\n# Clients\r\nconnected_clients:1\r\nmaxclients:{maxclients}\r\n\r\n# Memory\r\nused_memory:{used}\r\nused_memory_human:{used_human}\r\nused_memory_rss:{used}\r\nused_memory_rss_human:{used_human}\r\nmaxmemory:{maxmemory}\r\nmaxmemory_human:{maxmemory_human}\r\nmaxmemory_policy:{policy}\r\nmem_fragmentation_ratio:1.00\r\n\r\n# Persistence\r\nloading:0\r\nrdb_bgsave_in_progress:0\r\nrdb_changes_since_last_save:{changes}\r\nrdb_last_save_time:{last}\r\naof_enabled:{}\r\n\r\n{repl}\r\n{cinfo}# Stats\r\ntotal_connections_received:1\r\ntotal_commands_processed:0\r\nkeyspace_hits:0\r\nkeyspace_misses:0\r\n\r\n# Keyspace\r\n",
            std::process::id(),
            u8::from(self.engine.aof_enabled()),
        );
        Reply::Bulk(text.into_bytes())
    }
}

pub(super) fn glob(pattern: &[u8], text: &[u8]) -> bool {
    fn go(p: &[u8], t: &[u8], pi: usize, ti: usize, depth: usize) -> bool {
        if depth > 128 {
            return false;
        }
        if pi == p.len() {
            return ti == t.len();
        }
        match p[pi] {
            b'*' => {
                let next = pi + 1;
                if next == p.len() {
                    return true;
                }
                for n in ti..=t.len() {
                    if go(p, t, next, n, depth + 1) {
                        return true;
                    }
                }
                false
            }
            b'?' => ti < t.len() && go(p, t, pi + 1, ti + 1, depth + 1),
            c => ti < t.len() && c == t[ti] && go(p, t, pi + 1, ti + 1, depth + 1),
        }
    }
    go(pattern, text, 0, 0, 0)
}
