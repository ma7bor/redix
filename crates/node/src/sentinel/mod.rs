//! Redis Sentinel mode: monitoring, quorum, leader election and failover.
mod client;
mod conf;
mod conn;
mod monitor;
mod views;
pub use client::SentinelClient;
pub use conn::RespConn;
use rr_engine::PubSub;
use rr_kernel::{RedisCompat, Reply};
use std::{
    collections::{BTreeMap, HashSet},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

pub fn now_ms() -> u64 {
    rr_kernel::monotonic_unix_ms()
}
pub fn new_id() -> String {
    let mut x = now_ms().wrapping_mul(0x9e3779b97f4a7c15)
        ^ (std::process::id() as u64) << 21
        ^ 0x517cc1b727220a95;
    let mut s = String::with_capacity(40);
    for _ in 0..20 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        s.push_str(&format!("{:02x}", (x & 0xff) as u8));
    }
    s
}

#[derive(Clone, Default)]
pub struct Replica {
    pub ip: String,
    pub port: u16,
    pub runid: String,
    pub role_reported: String,
    pub master_link_status: String,
    pub master_link_down_since: u64,
    pub priority: i64,
    pub repl_offset: i64,
    pub last_ok: u64,
    pub last_ping_sent: u64,
    pub last_ping_reply: u64,
    pub info_refresh: u64,
    pub sdown: bool,
    pub sdown_since: Option<u64>,
    pub announced: bool,
    pub master_host: String,
    pub master_port: u16,
}
#[derive(Clone)]
pub struct Peer {
    pub id: String,
    pub ip: String,
    pub port: u16,
    pub last_hello: u64,
    pub last_ok: u64,
    pub last_ping_sent: u64,
    pub last_ping_reply: u64,
    pub down: bool,
    pub master_down: bool,
    pub leader: Option<String>,
    pub leader_epoch: u64,
    pub last_master_down_reply: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailoverPhase {
    WaitLeader,
    SelectSlave,
    SendSlaveOf,
    WaitPromotion,
    ReconfSlaves,
}
#[derive(Clone)]
pub struct Failover {
    pub epoch: u64,
    pub phase: FailoverPhase,
    pub changed: u64,
    pub promoted: Option<String>,
    pub old_ip: String,
    pub old_port: u16,
    pub forced: bool,
    pub reconf_done: HashSet<String>,
}
#[derive(Clone)]
pub struct Master {
    pub name: String,
    pub ip: String,
    pub port: u16,
    pub quorum: usize,
    pub down_after_ms: u64,
    pub failover_timeout: u64,
    pub parallel_syncs: usize,
    pub auth_pass: Option<String>,
    pub auth_user: Option<String>,
    pub notification_script: Option<String>,
    pub client_reconfig_script: Option<String>,
    pub config_epoch: u64,
    pub leader_epoch: u64,
    pub leader: Option<String>,
    pub runid: String,
    pub role_reported: String,
    pub link_up: bool,
    pub last_ok: u64,
    pub last_ping_sent: u64,
    pub last_ping_reply: u64,
    pub info_refresh: u64,
    pub sdown: bool,
    pub sdown_since: Option<u64>,
    pub odown: bool,
    pub odown_since: Option<u64>,
    pub failover: Option<Failover>,
    pub replicas: BTreeMap<String, Replica>,
    pub sentinels: BTreeMap<String, Peer>,
    pub monitor_start: u64,
}
impl Master {
    pub fn new(name: &str, ip: &str, port: u16, quorum: usize, now: u64) -> Self {
        Self {
            name: name.to_string(),
            ip: ip.to_string(),
            port,
            quorum: quorum.max(1),
            down_after_ms: 30000,
            failover_timeout: 180000,
            parallel_syncs: 1,
            auth_pass: None,
            auth_user: None,
            notification_script: None,
            client_reconfig_script: None,
            config_epoch: 0,
            leader_epoch: 0,
            leader: None,
            runid: String::new(),
            role_reported: "master".into(),
            link_up: true,
            last_ok: now,
            last_ping_sent: 0,
            last_ping_reply: 0,
            info_refresh: 0,
            sdown: false,
            sdown_since: None,
            odown: false,
            odown_since: None,
            failover: None,
            replicas: BTreeMap::new(),
            sentinels: BTreeMap::new(),
            monitor_start: now,
        }
    }
    pub fn addr_key(ip: &str, port: u16) -> String {
        format!("{ip}:{port}")
    }
}
pub struct SentinelState {
    pub my_id: String,
    pub current_epoch: u64,
    pub masters: BTreeMap<String, Master>,
    pub config: BTreeMap<String, String>,
    pub announce_ip: Option<String>,
    pub announce_port: Option<u16>,
    pub resolve_hostnames: bool,
    pub announce_hostnames: bool,
    pub sentinel_user: Option<String>,
    pub sentinel_pass: Option<String>,
    pub deny_scripts_reconfig: bool,
    pub simfailure: String,
}
pub struct Sentinel {
    pub state: Mutex<SentinelState>,
    pub pubsub: Arc<PubSub>,
    pub config_file: PathBuf,
    pub compat: std::sync::atomic::AtomicU8,
    pub port: u16,
    pub bind: String,
    pub ip: String,
    pub dir: PathBuf,
    stop: AtomicBool,
    listeners: Mutex<HashSet<String>>,
}

impl Sentinel {
    pub fn load(
        config_file: PathBuf,
        port: u16,
        bind: String,
        dir: PathBuf,
    ) -> std::io::Result<Arc<Self>> {
        let parsed = conf::parse(&config_file)?;
        let now = now_ms();
        let my_id = parsed.my_id.clone().unwrap_or_else(new_id);
        let mut masters = parsed.masters;
        for m in masters.values_mut() {
            m.monitor_start = now;
            m.last_ok = now;
            m.link_up = true;
        }
        let mut config = parsed.config;
        config
            .entry("loglevel".into())
            .or_insert_with(|| "notice".into());
        let state = SentinelState {
            my_id,
            current_epoch: parsed.current_epoch,
            masters,
            config,
            announce_ip: parsed.announce_ip,
            announce_port: parsed.announce_port,
            resolve_hostnames: parsed.resolve_hostnames,
            announce_hostnames: parsed.announce_hostnames,
            sentinel_user: parsed.sentinel_user,
            sentinel_pass: parsed.sentinel_pass,
            deny_scripts_reconfig: parsed.deny_scripts_reconfig,
            simfailure: String::new(),
        };
        let ip = state.announce_ip.clone().unwrap_or_else(|| {
            bind.split_whitespace()
                .next()
                .unwrap_or("127.0.0.1")
                .trim_start_matches('-')
                .to_string()
        });
        let s = Arc::new(Self {
            state: Mutex::new(state),
            pubsub: Arc::new(PubSub::default()),
            config_file,
            compat: std::sync::atomic::AtomicU8::new(RedisCompat::V7_4_7 as u8),
            port,
            bind,
            ip,
            dir,
            stop: AtomicBool::new(false),
            listeners: Mutex::new(HashSet::new()),
        });
        s.rewrite_config()?;
        let bg = s.clone();
        thread::Builder::new()
            .name("sentinel-monitor".into())
            .spawn(move || bg.monitor_loop())?;
        Ok(s)
    }

    pub fn set_compat(&self, compat: RedisCompat) {
        self.compat.store(compat as u8, Ordering::Release);
    }
    pub fn compat(&self) -> RedisCompat {
        RedisCompat::from_u8(self.compat.load(Ordering::Acquire)).unwrap_or_default()
    }
    pub fn event(&self, level: &str, ty: &str, ri: Option<(&str, &str, u16)>, msg: &str) {
        if level == "debug" {
            return;
        }
        self.pubsub.publish(ty.as_bytes(), msg.as_bytes());
        let script = {
            let st = self.state.lock().unwrap();
            ri.and_then(|(kind, name, _)| {
                let master = if kind == "master" {
                    st.masters.get(name)
                } else {
                    st.masters.values().find(|m| {
                        m.name == name
                            || m.replicas.values().any(|r| r.ip == name && m.name == name)
                    })
                };
                master.and_then(|m| m.notification_script.clone())
            })
        };
        if let Some(script) = script
            && level == "warning"
        {
            run_script(&script, &[ty, msg], None);
        }
        eprintln!("sentinel: {ty} {msg}");
    }

    pub fn publish_hello(&self, master_name: &str, target_ip: &str, target_port: u16) {
        let msg = {
            let st = self.state.lock().unwrap();
            let Some(m) = st.masters.get(master_name) else {
                return;
            };
            let ip = st.announce_ip.clone().unwrap_or_else(|| self.ip.clone());
            let port = st.announce_port.unwrap_or(self.port);
            format!(
                "{ip},{port},{},{},{},{},{},{}",
                st.my_id, st.current_epoch, m.name, m.ip, m.port, m.config_epoch
            )
        };
        let Ok(mut c) = RespConn::connect(target_ip, target_port, 350) else {
            return;
        };
        let _ = c.command(&[b"PUBLISH".as_slice(), b"__sentinel__:hello", msg.as_bytes()]);
    }

    pub fn rewrite_config(&self) -> std::io::Result<()> {
        let text = {
            let st = self.state.lock().unwrap();
            conf::render(self, &st)
        };
        conf::write_atomic(&self.config_file, &text)
    }

    pub fn command(self: &Arc<Self>, a: &[Vec<u8>]) -> Reply {
        let sub = a.get(1).map(|x| x.to_ascii_uppercase()).unwrap_or_default();
        let args = if a.len() > 2 { &a[2..] } else { &[][..] };
        match sub.as_slice() {
            b"MYID" if args.is_empty() => {
                Reply::Bulk(self.state.lock().unwrap().my_id.clone().into_bytes())
            }
            b"MASTERS" if args.is_empty() => {
                let st = self.state.lock().unwrap();
                Reply::Array(
                    st.masters
                        .values()
                        .map(|m| self.master_reply(&st, m))
                        .collect(),
                )
            }
            b"MASTER" if args.len() == 1 => {
                let name = String::from_utf8_lossy(&args[0]).to_string();
                let st = self.state.lock().unwrap();
                match st.masters.get(&name) {
                    Some(m) => self.master_reply(&st, m),
                    None => Reply::err("ERR No such master with that name"),
                }
            }
            b"REPLICAS" | b"SLAVES" if args.len() == 1 => {
                let name = String::from_utf8_lossy(&args[0]).to_string();
                let st = self.state.lock().unwrap();
                let Some(m) = st.masters.get(&name) else {
                    return Reply::err("ERR No such master with that name");
                };
                Reply::Array(
                    m.replicas
                        .values()
                        .map(|r| self.replica_reply(&st, m, r))
                        .collect(),
                )
            }
            b"SENTINELS" if args.len() == 1 => {
                let name = String::from_utf8_lossy(&args[0]).to_string();
                let st = self.state.lock().unwrap();
                let Some(m) = st.masters.get(&name) else {
                    return Reply::err("ERR No such master with that name");
                };
                Reply::Array(
                    m.sentinels
                        .values()
                        .map(|p| self.peer_reply(&st, m, p))
                        .collect(),
                )
            }
            b"GET-MASTER-ADDR-BY-NAME" if args.len() == 1 => {
                let name = String::from_utf8_lossy(&args[0]).to_string();
                let st = self.state.lock().unwrap();
                match st.masters.get(&name) {
                    Some(m) => Reply::Array(vec![
                        Reply::Bulk(m.ip.clone().into_bytes()),
                        Reply::Bulk(m.port.to_string().into_bytes()),
                    ]),
                    None => Reply::Null,
                }
            }
            b"CKQUORUM" if args.len() == 1 => {
                let name = String::from_utf8_lossy(&args[0]).to_string();
                let st = self.state.lock().unwrap();
                let Some(m) = st.masters.get(&name) else {
                    return Reply::err("ERR No such master with that name");
                };
                let usable = m.sentinels.values().filter(|p| !p.down).count() + 1;
                let voters = m.sentinels.len() + 1;
                let noquorum = usable < m.quorum;
                let noauth = usable < voters / 2 + 1;
                if !noquorum && !noauth {
                    Reply::Simple(format!(
                        "OK {usable} usable Sentinels. Quorum and failover authorization can be reached"
                    ))
                } else {
                    let mut msg = format!("NOQUORUM {usable} usable Sentinels. ");
                    if noquorum {
                        msg.push_str(
                            "Not enough available Sentinels to reach the specified quorum for this master",
                        );
                    }
                    if noauth {
                        if noquorum {
                            msg.push_str(". ");
                        }
                        msg.push_str(
                            "Not enough available Sentinels to reach the majority and authorize a failover",
                        );
                    }
                    Reply::Error(msg)
                }
            }
            b"FAILOVER" if args.len() == 1 => {
                let name = String::from_utf8_lossy(&args[0]).to_string();
                self.manual_failover(&name)
            }
            b"RESET" if args.len() == 1 => {
                let pat = String::from_utf8_lossy(&args[0]).to_string();
                let mut st = self.state.lock().unwrap();
                let names: Vec<String> = st
                    .masters
                    .keys()
                    .filter(|n| glob(&pat, n))
                    .cloned()
                    .collect();
                let mut count = 0;
                for name in names {
                    if let Some(m) = st.masters.get_mut(&name) {
                        let ip = m.ip.clone();
                        let port = m.port;
                        let mut fresh = Master::new(&name, &ip, port, m.quorum, now_ms());
                        fresh.down_after_ms = m.down_after_ms;
                        fresh.failover_timeout = m.failover_timeout;
                        fresh.parallel_syncs = m.parallel_syncs;
                        fresh.auth_pass = m.auth_pass.clone();
                        fresh.auth_user = m.auth_user.clone();
                        fresh.notification_script = m.notification_script.clone();
                        fresh.client_reconfig_script = m.client_reconfig_script.clone();
                        fresh.config_epoch = m.config_epoch;
                        *m = fresh;
                        count += 1;
                    }
                }
                drop(st);
                let _ = self.rewrite_config();
                Reply::Int(count)
            }
            b"FLUSHCONFIG" if args.is_empty() => match self.rewrite_config() {
                Ok(()) => Reply::Status("OK"),
                Err(e) => Reply::Error(format!("ERR Failed to rewrite config: {e}")),
            },
            b"REMOVE" if args.len() == 1 => {
                let name = String::from_utf8_lossy(&args[0]).to_string();
                let mut st = self.state.lock().unwrap();
                if st.masters.remove(&name).is_some() {
                    drop(st);
                    let _ = self.rewrite_config();
                    Reply::Status("OK")
                } else {
                    Reply::err("ERR No such master with that name")
                }
            }
            b"MONITOR" if args.len() == 4 => {
                let name = String::from_utf8_lossy(&args[0]).to_string();
                let ip = String::from_utf8_lossy(&args[1]).to_string();
                if name.is_empty() || name.chars().any(char::is_control) {
                    return Reply::err("ERR Master name must not contain control characters");
                }
                if ip.chars().any(char::is_control) {
                    return Reply::err("ERR Invalid IP address");
                }
                let port = match rr_kernel::integer(&args[2]).filter(|p| (1..=65535).contains(p)) {
                    Some(p) => p as u16,
                    None => return Reply::err("ERR Invalid port"),
                };
                let quorum = match rr_kernel::integer(&args[3]).filter(|q| *q > 0) {
                    Some(q) => q as usize,
                    None => return Reply::err("ERR Quorum must be 1 or greater"),
                };
                let mut st = self.state.lock().unwrap();
                if st.masters.contains_key(&name) {
                    return Reply::err("ERR Duplicated master name");
                }
                let m = Master::new(&name, &ip, port, quorum, now_ms());
                st.masters.insert(name.clone(), m);
                drop(st);
                self.event(
                    "warning",
                    "+monitor",
                    Some(("master", &name, port)),
                    &format!("master {name} {ip} {port} quorum {quorum}"),
                );
                let _ = self.rewrite_config();
                Reply::Status("OK")
            }
            b"SET" if !args.is_empty() => {
                if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
                    return Reply::err("ERR wrong number of arguments for 'sentinel|set' command");
                }
                let name = String::from_utf8_lossy(&args[0]).to_string();
                self.set_master(&name, &args[1..])
            }
            b"CONFIG" => self.config_command(args),
            b"IS-MASTER-DOWN-BY-ADDR" if args.len() == 4 => self.is_master_down(args),
            b"SIMULATE-FAILURE" if args.len() == 1 => {
                let f = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
                if f == "help" {
                    Reply::Array(vec![
                        Reply::bulk("crash-after-election"),
                        Reply::bulk("crash-after-promotion"),
                        Reply::bulk("crash-after-send-ack"),
                    ])
                } else if matches!(
                    f.as_str(),
                    "crash-after-election" | "crash-after-promotion" | "crash-after-send-ack"
                ) {
                    self.state.lock().unwrap().simfailure = f;
                    Reply::Status("OK")
                } else {
                    Reply::err("ERR Invalid simulation mode")
                }
            }
            b"PENDING-SCRIPTS" if args.is_empty() => Reply::Array(vec![]),
            b"HELP" => Reply::Array(vec![
                Reply::bulk("SENTINEL <subcommand> [<arg> [value] [opt] ...]."),
                Reply::bulk("MASTERS"),
                Reply::bulk("MASTER <master-name>"),
                Reply::bulk("REPLICAS <master-name>"),
                Reply::bulk("SENTINELS <master-name>"),
                Reply::bulk("GET-MASTER-ADDR-BY-NAME <master-name>"),
                Reply::bulk("CKQUORUM <master-name>"),
                Reply::bulk("FAILOVER <master-name>"),
                Reply::bulk("RESET <pattern>"),
                Reply::bulk("FLUSHCONFIG"),
                Reply::bulk("REMOVE <master-name>"),
                Reply::bulk("MONITOR <name> <ip> <port> <quorum>"),
                Reply::bulk("SET <master-name> <option> <value> [<option> <value> ...]"),
                Reply::bulk("CONFIG GET|SET <pattern|option> [<value>]"),
                Reply::bulk("IS-MASTER-DOWN-BY-ADDR <ip> <port> <epoch> <runid>"),
                Reply::bulk("MYID"),
                Reply::bulk("SIMULATE-FAILURE <mode>"),
                Reply::bulk("HELP"),
            ]),
            _ => Reply::err("ERR unknown subcommand or wrong number of arguments for 'sentinel'"),
        }
    }

    pub fn is_master_down(&self, args: &[Vec<u8>]) -> Reply {
        let ip = String::from_utf8_lossy(&args[0]).to_string();
        let port = rr_kernel::integer(&args[1]).unwrap_or(0) as u16;
        let req_epoch = rr_kernel::integer(&args[2]).unwrap_or(0).max(0) as u64;
        let runid = String::from_utf8_lossy(&args[3]).to_string();
        let (reply, changed) = {
            let mut st = self.state.lock().unwrap();
            let mut changed = false;
            if req_epoch > st.current_epoch {
                st.current_epoch = req_epoch;
                changed = true;
            }
            let Some(mname) = st
                .masters
                .values()
                .find(|m| m.ip == ip && m.port == port)
                .map(|m| m.name.clone())
            else {
                return Reply::Array(vec![
                    Reply::Int(0),
                    Reply::Bulk(b"*".to_vec()),
                    Reply::Int(0),
                ]);
            };
            let isdown = {
                let m = &st.masters[&mname];
                m.sdown && m.role_reported != "slave"
            };
            let mut leader = "*".to_string();
            let mut leader_epoch = 0i64;
            if runid != "*" {
                let current = st.current_epoch;
                let m = st.masters.get_mut(&mname).unwrap();
                if m.leader_epoch < req_epoch && current <= req_epoch {
                    m.leader = Some(runid.clone());
                    m.leader_epoch = current;
                    changed = true;
                }
                if let Some(l) = &m.leader {
                    leader = l.clone();
                    leader_epoch = m.leader_epoch as i64;
                }
            }
            let reply = Reply::Array(vec![
                Reply::Int(if isdown { 1 } else { 0 }),
                Reply::Bulk(leader.into_bytes()),
                Reply::Int(leader_epoch),
            ]);
            (reply, changed)
        };
        if changed {
            let _ = self.rewrite_config();
        }
        reply
    }

    pub fn info(&self) -> Vec<u8> {
        let st = self.state.lock().unwrap();
        let mut s = format!(
            "# Server\r\nredis_version:{}\r\nredis_mode:sentinel\r\nprocess_id:{}\r\n\r\n# Sentinel\r\nsentinel_masters:{}\r\nsentinel_tilt:0\r\nsentinel_running_scripts:0\r\nsentinel_scripts_queue_length:0\r\nsentinel_simulate_failure_flags:0\r\n",
            self.compat().as_str(),
            std::process::id(),
            st.masters.len(),
        );
        for (i, m) in st.masters.values().enumerate() {
            let status = if m.odown {
                "odown"
            } else if m.sdown {
                "sdown"
            } else {
                "ok"
            };
            s.push_str(&format!(
                "master{i}:name={},status={status},address={}:{},slaves={},sentinels={}\r\n",
                m.name,
                m.ip,
                m.port,
                m.replicas.len(),
                m.sentinels.len()
            ));
        }
        s.into_bytes()
    }
}

pub fn glob(pattern: &str, text: &str) -> bool {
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
    go(pattern.as_bytes(), text.as_bytes(), 0, 0, 0)
}

pub fn run_script(path: &str, args: &[&str], timeout_ms: Option<u64>) {
    let mut cmd = std::process::Command::new(path);
    cmd.args(args);
    match cmd.spawn() {
        Ok(mut child) => {
            let started = std::time::Instant::now();
            loop {
                match child.try_wait() {
                    Ok(Some(_)) => break,
                    Ok(None) => {
                        if timeout_ms
                            .is_some_and(|ms| started.elapsed() >= Duration::from_millis(ms))
                        {
                            let _ = child.kill();
                            let _ = child.wait();
                            eprintln!("sentinel script timed out: {path}");
                            break;
                        }
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        }
        Err(e) => eprintln!("sentinel script failed: {e}"),
    }
}
