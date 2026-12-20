//! Runtime CONFIG and INFO reporting, including memory accounting.
use super::*;

impl Admin {
    pub(super) fn config(&self, a: &Args) -> Reply {
        let sub = a.get(1).map(|x| x.to_ascii_uppercase()).unwrap_or_default();
        match sub.as_slice() {
            b"GET" if a.len() >= 3 => {
                let cfg = self.config.lock().unwrap();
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
                Reply::Array(out)
            }
            b"SET" if a.len() >= 4 && (a.len() - 2).is_multiple_of(2) => {
                let mut cfg = self.config.lock().unwrap();
                for pair in a[2..].chunks_exact(2) {
                    let key = String::from_utf8_lossy(&pair[0]).to_ascii_lowercase();
                    if key.starts_with("redix-clock-") || key.starts_with("redix-commit-wait") {
                        return Reply::err("ERR clock configuration is immutable at runtime");
                    }
                    if key == "requirepass" {
                        let pw = if pair[1].is_empty() {
                            None
                        } else {
                            Some(pair[1].as_slice())
                        };
                        self.engine.acl().set_default_password(pw);
                    }
                    if key == "maxmemory" {
                        let Some(bytes) = rr_engine::parse_memory_bytes(&pair[1]) else {
                            return Reply::err(
                                "ERR CONFIG SET failed (possibly related to argument 'maxmemory') - argument must be a memory value",
                            );
                        };
                        self.engine.set_maxmemory(bytes);
                        cfg.insert(key, bytes.to_string().into_bytes());
                        continue;
                    }
                    if key == "maxmemory-policy" {
                        let Some(policy) = std::str::from_utf8(&pair[1])
                            .ok()
                            .and_then(rr_engine::MemoryPolicy::parse)
                        else {
                            return Reply::err(
                                "ERR CONFIG SET failed (possibly related to argument 'maxmemory-policy') - argument(s) must be one of the following: volatile-lru, volatile-lfu, volatile-random, volatile-ttl, allkeys-lru, allkeys-lfu, allkeys-random, noeviction",
                            );
                        };
                        self.engine.set_maxmemory_policy(policy);
                        cfg.insert(key, policy.as_str().as_bytes().to_vec());
                        continue;
                    }
                    if key == "lua-time-limit" {
                        let Some(limit) = std::str::from_utf8(&pair[1])
                            .ok()
                            .and_then(|v| v.trim().parse::<u64>().ok())
                        else {
                            return Reply::err(
                                "ERR CONFIG SET failed (possibly related to argument 'lua-time-limit') - argument must be a non-negative integer",
                            );
                        };
                        self.engine.set_lua_time_limit(limit);
                        cfg.insert(key, limit.to_string().into_bytes());
                        continue;
                    }
                    if key == "aclfile" {
                        let p = String::from_utf8_lossy(&pair[1]).to_string();
                        if p.is_empty() {
                            self.engine.acl().set_file(None);
                        } else {
                            self.engine
                                .acl()
                                .set_file(Some(std::path::PathBuf::from(p)));
                        }
                    }
                    cfg.insert(key, pair[1].clone());
                }
                OK
            }
            b"GETSET" | b"RESETSTAT" | b"REWRITE" => OK,
            _ => Reply::err(
                "ERR unknown subcommand or wrong number of arguments for 'config' command",
            ),
        }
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
            repl.push_str(&format!(
                "master_host:{host}\r\nmaster_port:{port}\r\nmaster_link_status:up\r\nmaster_last_io_seconds_ago:0\r\nslave_read_repl_offset:{offset}\r\nslave_repl_offset:{offset}\r\nslave_priority:100\r\nmaster_replid:{runid}\r\nmaster_repl_offset:{offset}\r\n"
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
        let maxmemory = self.engine.maxmemory();
        let maxmemory_human = rr_engine::human_bytes(maxmemory);
        let policy = self.engine.maxmemory_policy().as_str();
        let text = format!(
            "# Server\r\nredis_version:{version}\r\nredis_mode:{mode}\r\nrun_id:{runid}\r\nprocess_id:{}\r\n\r\n# Clients\r\nconnected_clients:1\r\nmaxclients:256\r\n\r\n# Memory\r\nused_memory:{used}\r\nused_memory_human:{used_human}\r\nused_memory_rss:{used}\r\nused_memory_rss_human:{used_human}\r\nmaxmemory:{maxmemory}\r\nmaxmemory_human:{maxmemory_human}\r\nmaxmemory_policy:{policy}\r\nmem_fragmentation_ratio:1.00\r\n\r\n# Persistence\r\nloading:0\r\nrdb_bgsave_in_progress:0\r\nrdb_last_save_time:{last}\r\naof_enabled:{}\r\n\r\n{repl}\r\n{cinfo}# Stats\r\ntotal_connections_received:1\r\ntotal_commands_processed:0\r\nkeyspace_hits:0\r\nkeyspace_misses:0\r\n\r\n# Keyspace\r\n",
            std::process::id(),
            if self
                .config
                .lock()
                .unwrap()
                .get("appendonly")
                .is_some_and(|v| v == b"yes")
            {
                1
            } else {
                0
            },
        );
        Reply::Bulk(text.into_bytes())
    }
}

fn glob(pattern: &[u8], text: &[u8]) -> bool {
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
