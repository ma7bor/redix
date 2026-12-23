mod clock;
mod config_info;
mod discovery;

use rr_commands::Op;
use rr_engine::Engine;
use rr_kernel::{Args, OK, Reply, integer};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::{Shutdown, TcpStream};
use std::sync::Mutex;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
    },
    thread,
};
fn seconds() -> i64 {
    (rr_kernel::monotonic_unix_ms() / 1000) as i64
}
pub(crate) struct ClientAclSubs {
    pub channels: BTreeSet<Vec<u8>>,
    pub patterns: BTreeSet<Vec<u8>>,
    pub provenance: BTreeSet<String>,
}
pub(crate) struct ClientAclState {
    pub outbound: Option<rr_transport::Outbound>,
    pub user: std::borrow::Cow<'static, str>,
    pub subs: Option<Box<ClientAclSubs>>,
}
pub struct Admin {
    pub engine: Arc<Engine>,
    pub replica: std::sync::Arc<AtomicBool>,
    pub port: std::sync::atomic::AtomicU16,
    pub maxclients: Arc<AtomicUsize>,
    file: Option<PathBuf>,
    saving: AtomicBool,
    last: AtomicI64,
    config: Mutex<BTreeMap<String, Vec<u8>>>,
    replicas: Mutex<HashMap<u64, TcpStream>>,
    replica_ports: Mutex<HashMap<u64, u16>>,
    acl_clients: Mutex<HashMap<u64, Arc<Mutex<ClientAclState>>>>,
    pending_acl_kills: Mutex<BTreeSet<u64>>,
    pub(crate) master: std::sync::Arc<Mutex<Option<(String, u16)>>>,
}
impl Admin {
    pub fn register_replica(&self, id: u64, stream: TcpStream, port: u16) {
        self.replicas
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, stream);
        if port != 0 {
            self.replica_ports
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(id, port);
        }
    }
    pub fn unregister_client(&self, id: u64) {
        self.replicas
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
        self.replica_ports
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
    }
    pub(crate) fn register_acl_client(&self, id: u64, state: Arc<Mutex<ClientAclState>>) {
        self.acl_clients
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, state);
    }
    pub(crate) fn unregister_acl_client(&self, id: u64) {
        self.acl_clients
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
    }
    pub(crate) fn take_pending_acl_kill(&self, id: u64) -> bool {
        self.pending_acl_kills
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id)
    }
    fn recheck_acl_clients(&self, current_id: u64) {
        let states: Vec<(u64, Arc<Mutex<ClientAclState>>)> = self
            .acl_clients
            .lock()
            .unwrap()
            .iter()
            .map(|(id, state)| (*id, state.clone()))
            .collect();
        let acl = self.engine.acl();
        for (id, state) in states {
            let outbound = {
                let snap = state.lock().unwrap_or_else(|e| e.into_inner());
                let mut inactive = !acl.user_active(&snap.user);
                if !inactive
                    && let Some(subs) = snap.subs.as_deref()
                    && (!subs.channels.is_empty() || !subs.patterns.is_empty())
                {
                    inactive = subs.provenance.iter().any(|user| !acl.user_active(user))
                        || !acl.subscriptions_allowed(&snap.user, &subs.channels, &subs.patterns);
                }
                if inactive {
                    if id == current_id {
                        self.pending_acl_kills
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(id);
                        None
                    } else {
                        snap.outbound.clone()
                    }
                } else {
                    None
                }
            };
            if let Some(out) = outbound {
                out.shutdown();
            }
        }
    }
    pub fn set_port(&self, port: u16) {
        self.port.store(port, Ordering::Release);
    }
    pub fn with_shared(
        engine: Arc<Engine>,
        replica: Arc<AtomicBool>,
        master: std::sync::Arc<Mutex<Option<(String, u16)>>>,
        file: Option<PathBuf>,
        extra: BTreeMap<String, Vec<u8>>,
    ) -> Arc<Self> {
        let mut config = BTreeMap::new();
        for (k, v) in [
            ("databases", "16"),
            ("maxclients", "10000"),
            ("timeout", "0"),
            ("appendonly", "no"),
            ("save", ""),
            ("requirepass", ""),
            ("maxmemory", "0"),
            ("maxmemory-policy", "noeviction"),
            ("zset-max-listpack-entries", "128"),
            ("set-max-intset-entries", "512"),
            ("list-max-ziplist-size", "-2"),
            ("lua-time-limit", "5000"),
            ("tcp-keepalive", "300"),
            ("dir", "."),
            ("dbfilename", "dump.rdb"),
            ("appendfilename", "appendonly.aof"),
            ("appenddirname", "appendonlydir"),
            ("appendfsync", "everysec"),
            ("aof-use-rdb-preamble", "yes"),
            ("replica-read-only", "yes"),
            ("aclfile", ""),
            ("cluster-enabled", "no"),
            ("cluster-config-file", "nodes.conf"),
            ("cluster-node-timeout", "15000"),
            ("cluster-port", "0"),
            ("cluster-announce-ip", ""),
            ("cluster-announce-port", "0"),
            ("cluster-announce-bus-port", "0"),
            ("cluster-require-full-coverage", "yes"),
            ("cluster-allow-reads-when-down", "no"),
            ("redix-clock-mode", "legacy"),
            ("redix-clock-source", "manual"),
            ("redix-clock-trusted-states", "synchronized,free_running"),
            ("redix-clock-max-sync-age-ms", "30000"),
            ("redix-clock-drift-ppm", "15"),
            ("redix-clock-base-error-us", "500"),
            ("redix-clock-max-clock-error-us", "1000"),
            ("redix-clock-interval-width-us", "2000"),
            ("redix-clock-leap-handling", "slew"),
            ("redix-commit-wait", "no"),
            ("redix-commit-wait-timestamp", "latest"),
            ("redix-commit-wait-max-ms", "4"),
            ("redix-clock-trace-file", ""),
        ] {
            config.insert(k.to_string(), v.as_bytes().to_vec());
        }
        config.extend(extra);
        config.insert(
            "appendonly".into(),
            if engine.aof_enabled() {
                b"yes".to_vec()
            } else {
                b"no".to_vec()
            },
        );
        let maxclients = config
            .get("maxclients")
            .and_then(|v| std::str::from_utf8(v).ok())
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(10000);
        config.insert("maxclients".into(), maxclients.to_string().into_bytes());
        let maxmemory = config
            .get("maxmemory")
            .and_then(|v| rr_engine::parse_memory_bytes(v))
            .unwrap_or(0);
        config.insert("maxmemory".into(), maxmemory.to_string().into_bytes());
        let policy = config
            .get("maxmemory-policy")
            .and_then(|v| std::str::from_utf8(v).ok())
            .and_then(rr_engine::MemoryPolicy::parse)
            .unwrap_or(rr_engine::MemoryPolicy::NoEviction);
        config.insert(
            "maxmemory-policy".into(),
            policy.as_str().as_bytes().to_vec(),
        );
        engine.set_maxmemory(maxmemory);
        engine.set_maxmemory_policy(policy);
        let lua_limit = config
            .get("lua-time-limit")
            .and_then(|v| std::str::from_utf8(v).ok())
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(5000);
        config.insert("lua-time-limit".into(), lua_limit.to_string().into_bytes());
        engine.set_lua_time_limit(lua_limit);
        Arc::new(Self {
            engine,
            replica,
            port: std::sync::atomic::AtomicU16::new(0),
            maxclients: Arc::new(AtomicUsize::new(maxclients)),
            file,
            saving: AtomicBool::new(false),
            last: AtomicI64::new(seconds()),
            config: Mutex::new(config),
            replicas: Mutex::new(HashMap::new()),
            replica_ports: Mutex::new(HashMap::new()),
            acl_clients: Mutex::new(HashMap::new()),
            pending_acl_kills: Mutex::new(BTreeSet::new()),
            master,
        })
    }
    pub fn request(self: &Arc<Self>, user: &str, a: &Args, client_id: u64) -> Option<Reply> {
        let first = a.first()?.to_ascii_uppercase();
        if first.as_slice() == b"AUTH" {
            return None;
        }
        self.engine.evict_if_needed();
        if first.as_slice() == b"ACL" {
            return Some(self.acl(user, a, client_id));
        }
        if first.as_slice() == b"CONFIG" {
            return Some(self.config(a));
        }
        if first.as_slice() == b"INFO" {
            return Some(self.info(a));
        }
        if first.as_slice() == b"COMMAND" {
            return Some(self.command(a));
        }
        if first.as_slice() == b"SCRIPT" {
            return Some(self.script(a));
        }
        if first.as_slice() == b"CLUSTER" {
            return Some(Reply::err("ERR This instance has cluster support disabled"));
        }
        if first.as_slice() == b"MODULE" {
            return Some(module_command(&self.engine, a));
        }
        if first.as_slice() == b"FUNCTION" {
            return Some(self.function(a));
        }
        if matches!(
            first.as_slice(),
            b"REDIX.CLOCK" | b"REDIX.LOCK" | b"TRUETIME"
        ) {
            return Some(clock::command(self, a));
        }
        if first.as_slice() == b"CLIENT" && a.len() >= 2 {
            let sub = a[1].to_ascii_uppercase();
            if sub == b"KILL" {
                let mut by_type = None;
                let mut by_id = None;
                let mut i = 2;
                while i < a.len() {
                    let opt = a[i].to_ascii_uppercase();
                    if (opt == b"TYPE" || opt == b"SKIPME") && i + 1 < a.len() {
                        if opt == b"TYPE" {
                            by_type = Some(a[i + 1].to_ascii_lowercase());
                        }
                        i += 2;
                    } else if opt == b"ID" && i + 1 < a.len() {
                        by_id = integer(&a[i + 1]);
                        i += 2;
                    } else {
                        break;
                    }
                }
                let mut killed = 0i64;
                if by_id.is_none()
                    && by_type
                        .as_deref()
                        .is_none_or(|t| t == b"replica" || t == b"slave")
                {
                    let mut reps = self.replicas.lock().unwrap_or_else(|e| e.into_inner());
                    for (_, sock) in reps.drain() {
                        let _ = sock.shutdown(Shutdown::Both);
                        killed += 1;
                    }
                }
                return Some(Reply::Int(killed));
            }
            if sub == b"LIST" {
                let reps = self.replicas.lock().unwrap_or_else(|e| e.into_inner());
                let mut out = String::new();
                for id in reps.keys() {
                    out.push_str(&format!("id={id} flags=S db=0 cmd=psync\n"));
                }
                return Some(Reply::Bulk(out.into_bytes()));
            }
        }
        if first.as_slice() == b"ROLE" && a.len() == 1 {
            return Some(self.role());
        }
        let cmd = &a[0];
        if cmd.eq_ignore_ascii_case(b"REPLCONF")
            && a.len() >= 3
            && a.len() % 2 == 1
            && !self.replica.load(Ordering::Acquire)
        {
            return Some(OK);
        }
        if (cmd.eq_ignore_ascii_case(b"REPLICAOF") || cmd.eq_ignore_ascii_case(b"SLAVEOF"))
            && a.len() == 3
        {
            if a[1].eq_ignore_ascii_case(b"NO") && a[2].eq_ignore_ascii_case(b"ONE") {
                self.engine.stop_replication();
                self.engine.set_replica(false);
                *self.master.lock().unwrap_or_else(|e| e.into_inner()) = None;
                return Some(OK);
            }
            let host = String::from_utf8_lossy(&a[1]).to_string();
            let Ok(port) = String::from_utf8_lossy(&a[2]).parse::<u16>() else {
                return Some(Reply::err("ERR Invalid master port"));
            };
            let my_port = self.port.load(Ordering::Acquire);
            if port == my_port && (host == "127.0.0.1" || host == "localhost") {
                return Some(Reply::err("ERR Can't replicate myself"));
            }
            self.engine.set_replica(true);
            *self.master.lock().unwrap_or_else(|e| e.into_inner()) = Some((host.clone(), port));
            let engine = self.engine.clone();
            let my_port = self.port.load(Ordering::Acquire);
            let _ = thread::Builder::new()
                .name("replicaof".into())
                .spawn(move || {
                    if let Err(e) = engine.follow_addr_with_port(&host, port, my_port) {
                        eprintln!("replicaof failed: {e}");
                    }
                });
            return Some(OK);
        }
        if cmd.eq_ignore_ascii_case(b"LASTSAVE") && a.len() == 1 {
            return Some(Reply::Int(self.last.load(Ordering::Acquire)));
        }
        let bg = cmd.eq_ignore_ascii_case(b"BGSAVE");
        if a.len() != 1 || (!bg && !cmd.eq_ignore_ascii_case(b"SAVE")) {
            return None;
        }
        let Some(path) = self.file.clone() else {
            return Some(Reply::err("ERR no RDB path configured"));
        };
        if self.saving.swap(true, Ordering::AcqRel) {
            return Some(Reply::err("ERR Background save already in progress"));
        }
        let state = self.clone();
        let save = move || {
            let result = state.engine.save(&path);
            if result.is_ok() {
                state.last.store(seconds(), Ordering::Release)
            }
            state.saving.store(false, Ordering::Release);
            result
        };
        Some(if bg {
            match thread::Builder::new().name("rdb".into()).spawn(move || {
                if let Err(e) = save() {
                    eprintln!("background save failed: {e}")
                }
            }) {
                Ok(_) => Reply::Status("Background saving started"),
                Err(_) => {
                    self.saving.store(false, Ordering::Release);
                    Reply::err("ERR cannot start background save")
                }
            }
        } else if save().is_ok() {
            OK
        } else {
            Reply::err("ERR saving failed")
        })
    }

    fn acl(&self, user: &str, a: &Args, client_id: u64) -> Reply {
        let acl = self.engine.acl();
        let sub = a.get(1).map(|x| x.to_ascii_uppercase()).unwrap_or_default();
        let bad = || Reply::err("ERR wrong number of arguments");
        match sub.as_slice() {
            b"WHOAMI" if a.len() == 2 => Reply::Bulk(user.as_bytes().to_vec()),
            b"USERS" if a.len() == 2 => Reply::Array(
                acl.users()
                    .into_iter()
                    .map(|u| Reply::Bulk(u.into_bytes()))
                    .collect(),
            ),
            b"LIST" if a.len() == 2 => Reply::Array(
                acl.list()
                    .into_iter()
                    .map(|u| Reply::Bulk(u.into_bytes()))
                    .collect(),
            ),
            b"SETUSER" if a.len() >= 3 => {
                let name = String::from_utf8_lossy(&a[2]).to_string();
                let r = match acl.set_user(&name, &a[3..]) {
                    Ok(()) => OK,
                    Err(e) => e,
                };
                if !matches!(r, Reply::Error(_)) {
                    self.recheck_acl_clients(client_id);
                }
                r
            }
            b"DELUSER" if a.len() >= 3 => {
                let names: Vec<String> = a[2..]
                    .iter()
                    .map(|x| String::from_utf8_lossy(x).to_string())
                    .collect();
                let r = match acl.del_user(&names) {
                    Ok(n) => Reply::Int(n),
                    Err(e) => e,
                };
                if !matches!(r, Reply::Error(_)) {
                    self.recheck_acl_clients(client_id);
                }
                r
            }
            b"GETUSER" if a.len() == 3 => {
                let name = String::from_utf8_lossy(&a[2]).to_string();
                acl.get_user(&name).unwrap_or(Reply::Null)
            }
            b"CAT" => {
                if a.len() == 2 {
                    Reply::Array(
                        rr_engine::Acl::categories()
                            .iter()
                            .map(|c| Reply::bulk(*c))
                            .collect(),
                    )
                } else if a.len() == 3 {
                    let cat = String::from_utf8_lossy(&a[2]).to_string();
                    match acl.cat(&cat) {
                        Some(cmds) => Reply::Array(cmds.into_iter().map(Reply::bulk).collect()),
                        None => Reply::Error(format!("ERR Unknown category '{cat}'")),
                    }
                } else {
                    bad()
                }
            }
            b"GENPASS" => {
                if a.len() > 3 {
                    return bad();
                }
                let bits = if a.len() == 3 {
                    match integer(&a[2]).filter(|x| *x > 0 && *x <= 4096) {
                        Some(x) => x as usize,
                        None => {
                            return Reply::err(
                                "ERR ACL GENPASS argument must be the number of bits for the output password, a positive number up to 4096",
                            );
                        }
                    }
                } else {
                    256
                };
                Reply::Bulk(acl.genpass(bits).into_bytes())
            }
            b"LOG" if a.len() == 2 || a.len() == 3 => {
                if a.len() == 3 {
                    if a[2].eq_ignore_ascii_case(b"RESET") {
                        acl.log_reset();
                        OK
                    } else {
                        match integer(&a[2]) {
                            Some(n) => acl.log_reply(Some(n.max(0) as usize)),
                            None => Reply::err("ERR value is not an integer or out of range"),
                        }
                    }
                } else {
                    acl.log_reply(Some(10))
                }
            }
            b"DRYRUN" if a.len() >= 4 => {
                let name = String::from_utf8_lossy(&a[2]).to_string();
                let op = Op {
                    name: String::from_utf8_lossy(&a[3]).to_ascii_uppercase(),
                    args: a[4..].to_vec(),
                };
                acl.dryrun(&name, &op)
            }
            b"LOAD" | b"SAVE" if a.len() == 2 => {
                let Some(path) = acl.file() else {
                    return Reply::err(
                        "ERR This Redis instance is not configured to use an ACL file. You may want to specify users via the ACL SETUSER command and then issue a CONFIG REWRITE (assuming you have a Redis configuration file set) in order to store users in the Redis configuration.",
                    );
                };
                let result = if sub == b"LOAD" {
                    acl.load_file(&path)
                } else {
                    acl.save_file(&path)
                };
                if sub == b"LOAD" && result.is_ok() {
                    self.recheck_acl_clients(client_id);
                }
                match result {
                    Ok(()) => OK,
                    Err(e) => e,
                }
            }
            b"HELP" => Reply::Array(vec![Reply::bulk("ACL WHOAMI"), Reply::bulk("ACL LIST")]),
            _ => bad(),
        }
    }
    fn command(&self, a: &Args) -> Reply {
        let compat = self.engine.compat();
        if a.len() == 1 {
            return crate::command_meta::all(compat);
        }
        let sub = a[1].to_ascii_uppercase();
        match sub.as_slice() {
            b"COUNT" if a.len() == 2 => Reply::Int(crate::command_meta::count(compat)),
            b"INFO" => crate::command_meta::info(compat, &a[2..]),
            b"DOCS" => crate::command_meta::docs(compat, &a[2..]),
            b"LIST" if a.len() == 2 => crate::command_meta::list(compat),
            b"LIST"
                if a.len() == 5
                    && a[2].eq_ignore_ascii_case(b"FILTERBY")
                    && a[3].eq_ignore_ascii_case(b"PATTERN") =>
            {
                let mut list = crate::command_meta::list(compat);
                if let Reply::Array(names) = &mut list {
                    let pattern = a[4].to_ascii_lowercase();
                    names.retain(|k| matches!(k,Reply::Bulk(k) if config_info::glob(&pattern,&k.to_ascii_lowercase())));
                }
                list
            }
            b"GETKEYS" | b"GETKEYSANDFLAGS" if a.len() >= 3 => {
                discovery::keys(&a[2..], sub == b"GETKEYSANDFLAGS", compat)
            }
            b"HELP" => Reply::Array(vec![
                Reply::bulk("COMMAND <subcommand> [<arg> [value] [opt] ...]. Subcommands are:"),
                Reply::bulk("COUNT"),
                Reply::bulk("DOCS [<command-name> ...]"),
                Reply::bulk("GETKEYS <command> [<arg> ...]"),
                Reply::bulk("GETKEYSANDFLAGS <command> [<arg> ...]"),
                Reply::bulk("INFO [<command-name> ...]"),
                Reply::bulk("LIST"),
            ]),
            _ => Reply::err(
                "ERR unknown subcommand or wrong number of arguments for 'command' command",
            ),
        }
    }

    fn function(&self, a: &Args) -> Reply {
        let hub = self.engine.scripts();
        let sub = a.get(1).map(|x| x.to_ascii_uppercase()).unwrap_or_default();
        match sub.as_slice() {
            b"LOAD" if a.len() >= 3 => {
                let mut replace = false;
                let mut code_idx = 2;
                while code_idx < a.len() - 1 {
                    if a[code_idx].eq_ignore_ascii_case(b"REPLACE") {
                        replace = true;
                        code_idx += 1;
                    } else {
                        return Reply::Error(format!(
                            "ERR Unknown option given: {}",
                            String::from_utf8_lossy(&a[code_idx])
                        ));
                    }
                }
                if code_idx >= a.len() {
                    return Reply::err("ERR Function code is missing");
                }
                match hub.load_library_compat(&a[code_idx], replace, self.engine.compat().as_str())
                {
                    Ok(name) => Reply::Bulk(name.into_bytes()),
                    Err(e) => e,
                }
            }
            b"DELETE" if a.len() == 3 => {
                let name = String::from_utf8_lossy(&a[2]).to_string();
                match hub.delete_library(&name) {
                    Ok(()) => OK,
                    Err(e) => e,
                }
            }
            b"FLUSH" if a.len() <= 3 => {
                if a.len() == 3
                    && !a[2].eq_ignore_ascii_case(b"SYNC")
                    && !a[2].eq_ignore_ascii_case(b"ASYNC")
                {
                    return Reply::err("ERR FUNCTION FLUSH only supports SYNC|ASYNC option");
                }
                hub.flush_libraries();
                OK
            }
            b"LIST" => {
                let mut pattern: Option<Vec<u8>> = None;
                let mut withcode = false;
                let mut i = 2;
                while i < a.len() {
                    if a[i].eq_ignore_ascii_case(b"LIBRARYNAME") && i + 1 < a.len() {
                        pattern = Some(a[i + 1].clone());
                        i += 2;
                    } else if a[i].eq_ignore_ascii_case(b"WITHCODE") {
                        withcode = true;
                        i += 1;
                    } else {
                        return Reply::err("ERR syntax error");
                    }
                }
                hub.function_list(pattern.as_deref(), withcode)
            }
            b"STATS" if a.len() == 2 => hub.function_stats(),
            b"DUMP" if a.len() == 2 => Reply::Bulk(hub.function_dump()),
            b"RESTORE" if a.len() == 3 || a.len() == 4 => {
                let policy = if a.len() == 4 {
                    String::from_utf8_lossy(&a[3]).to_ascii_lowercase()
                } else {
                    "append".into()
                };
                match hub.function_restore_compat(&a[2], &policy, self.engine.compat().as_str()) {
                    Ok(()) => OK,
                    Err(e) => e,
                }
            }
            b"HELP" if a.len() == 2 => Reply::Array(vec![
                Reply::bulk("LOAD [REPLACE] <FUNCTION CODE>"),
                Reply::bulk("DELETE <LIBRARY NAME>"),
                Reply::bulk("LIST [LIBRARYNAME PATTERN] [WITHCODE]"),
                Reply::bulk("STATS"),
                Reply::bulk("DUMP"),
                Reply::bulk("RESTORE <PAYLOAD> [FLUSH|APPEND|REPLACE]"),
                Reply::bulk("FLUSH [SYNC|ASYNC]"),
            ]),
            _ => Reply::err(
                "ERR unknown subcommand or wrong number of arguments for 'function' command",
            ),
        }
    }

    fn script(&self, a: &Args) -> Reply {
        let sub = a.get(1).map(|x| x.to_ascii_uppercase()).unwrap_or_default();
        let hub = self.engine.scripts();
        let arity = |name: &str| {
            Reply::Error(format!(
                "ERR wrong number of arguments for 'script|{}' command",
                name.to_ascii_lowercase()
            ))
        };
        match sub.as_slice() {
            b"LOAD" if a.len() == 3 => Reply::Bulk(hub.load(&a[2]).into_bytes()),
            b"LOAD" => arity("LOAD"),
            b"EXISTS" if a.len() >= 3 => Reply::Array(
                hub.exists(&a[2..])
                    .into_iter()
                    .map(|x| Reply::Int(x as i64))
                    .collect(),
            ),
            b"EXISTS" => arity("EXISTS"),
            b"FLUSH" if a.len() <= 3 => {
                if a.len() == 3
                    && !a[2].eq_ignore_ascii_case(b"ASYNC")
                    && !a[2].eq_ignore_ascii_case(b"SYNC")
                {
                    return Reply::err("ERR SCRIPT FLUSH only support SYNC|ASYNC option");
                }
                hub.flush();
                OK
            }
            b"FLUSH" => arity("FLUSH"),
            b"KILL" if a.len() == 2 => hub.kill(),
            b"KILL" => arity("KILL"),
            b"DEBUG" if a.len() == 3 => {
                if a[2].eq_ignore_ascii_case(b"YES")
                    || a[2].eq_ignore_ascii_case(b"SYNC")
                    || a[2].eq_ignore_ascii_case(b"NO")
                {
                    OK
                } else {
                    Reply::err("ERR Use SCRIPT DEBUG YES/SYNC/NO")
                }
            }
            b"DEBUG" => arity("DEBUG"),
            b"HELP" if a.len() == 2 => Reply::Array(vec![
                Reply::bulk("SCRIPT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:"),
                Reply::bulk("DEBUG (YES|SYNC|NO)"),
                Reply::bulk("EXISTS <sha1> [<sha1> ...]"),
                Reply::bulk("FLUSH [ASYNC|SYNC]"),
                Reply::bulk("KILL"),
                Reply::bulk("LOAD <script>"),
                Reply::bulk("HELP"),
            ]),
            _ => Reply::err(
                "ERR unknown subcommand or wrong number of arguments for 'script' command",
            ),
        }
    }
}

fn module_command(engine: &Engine, a: &Args) -> Reply {
    let sub = a.get(1).map(|x| x.to_ascii_uppercase()).unwrap_or_default();
    match sub.as_slice() {
        b"LOAD" | b"LOADEX" => {
            if a.len() < 3 {
                return Reply::err("ERR wrong number of arguments for 'module|load' command");
            }
            let path = String::from_utf8_lossy(&a[2]).to_string();
            let mut configs = Vec::new();
            let mut args = Vec::new();
            if sub == b"LOADEX" {
                let mut i = 3;
                let mut in_args = false;
                while i < a.len() {
                    if !in_args && a[i].eq_ignore_ascii_case(b"CONFIG") && i + 2 < a.len() {
                        configs.push((
                            String::from_utf8_lossy(&a[i + 1]).to_string(),
                            String::from_utf8_lossy(&a[i + 2]).to_string(),
                        ));
                        i += 3;
                    } else if !in_args && a[i].eq_ignore_ascii_case(b"ARGS") {
                        in_args = true;
                        i += 1;
                    } else if in_args {
                        args.push(a[i].clone());
                        i += 1;
                    } else {
                        return Reply::err("ERR syntax error in MODULE LOADEX");
                    }
                }
            } else {
                args.extend_from_slice(&a[3..]);
            }
            let result = rr_modules::load_module_with_version(
                &path,
                args,
                configs,
                rr_modules::version_number(engine.compat().as_str()),
            );
            if result.is_ok() || rr_modules::commands_registered() {
                engine.mark_modules_active();
            }
            match result {
                Ok(_) => OK,
                Err(e) => {
                    eprintln!("module load failed: {e}");
                    Reply::err("ERR Error loading the extension. Please check the server logs.")
                }
            }
        }
        b"UNLOAD" => {
            if a.len() != 3 {
                return Reply::err("ERR wrong number of arguments for 'module|unload' command");
            }
            let name = String::from_utf8_lossy(&a[2]).to_string();
            match rr_modules::unload_module(&name) {
                Ok(()) => OK,
                Err(e) => Reply::Error(format!("ERR Error unloading module: {e}")),
            }
        }
        b"LIST" if a.len() == 2 => rr_modules::module_list(),
        b"HELP" => Reply::Array(vec![
            Reply::bulk("LOAD <path> [args...]"),
            Reply::bulk("LOADEX <path> [CONFIG <name> <value> ...] [ARGS <args...>]"),
            Reply::bulk("UNLOAD <name>"),
            Reply::bulk("LIST"),
            Reply::bulk("HELP"),
        ]),
        _ => Reply::err("ERR unknown subcommand or wrong number of arguments for 'module' command"),
    }
}
