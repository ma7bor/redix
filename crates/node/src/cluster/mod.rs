//! Redis Cluster state, bus networking, failover and command routing.
mod bus;
mod commands;
mod migrate;
mod persist;
mod route;
mod runtime;
mod views;
use bus::*;
pub(crate) use migrate::migrate;

use rr_engine::Engine;
use rr_kernel::Reply;
use std::{
    collections::{HashMap, HashSet},
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::Duration,
};

#[derive(Clone)]
pub struct Node {
    pub id: String,
    pub ip: String,
    pub port: u16,
    pub cport: u16,
    pub flags: u16,
    pub master_id: Option<String>,
    pub ping_sent: u64,
    pub pong_received: u64,
    pub last_ping_sent: u64,
    pub config_epoch: u64,
    pub link_state: String,
    pub last_seen: u64,
    pub fail_time: u64,
    pub hostname: Option<String>,
}

impl Node {
    pub fn is_master(&self) -> bool {
        self.flags & NODE_MASTER != 0 && self.master_id.is_none()
    }
    pub fn is_slave(&self) -> bool {
        self.master_id.is_some() || (self.flags & NODE_SLAVE != 0 && self.master_id.is_some())
    }
}

pub struct Failover {
    pub epoch: u64,
    pub started: u64,
    pub votes: HashSet<String>,
}

pub struct State {
    pub nodes: HashMap<String, Node>,
    pub slots: Vec<Option<String>>,
    pub migrating: HashMap<u16, String>,
    pub importing: HashMap<u16, String>,
    pub current_epoch: u64,
    pub last_vote_epoch: u64,
    pub failover: Option<Failover>,
}
#[derive(Default)]
pub struct Stats {
    pub sent: u64,
    pub received: u64,
}
pub struct Cluster {
    pub engine: Arc<Engine>,
    pub my_id: String,
    pub client_port: u16,
    pub announce_ip: Option<String>,
    pub announce_port: u16,
    pub announce_bus_port: u16,
    pub hostname: Option<String>,
    pub node_timeout: u64,
    pub require_full_coverage: bool,
    pub allow_reads_when_down: bool,
    pub replica_no_failover: bool,
    #[allow(dead_code)]
    pub replica: Arc<AtomicBool>,
    pub master_addr: Arc<Mutex<Option<(String, u16)>>>,
    pub config_file: std::path::PathBuf,
    pub state: Mutex<State>,
    links: Mutex<HashMap<String, Arc<Mutex<TcpStream>>>>,
    pub stats: Mutex<Stats>,
    dirty: AtomicBool,
    save_at: Mutex<u64>,
    stop_flag: AtomicBool,
    id_counter: AtomicU64,
}

pub fn now_ms() -> u64 {
    rr_kernel::monotonic_unix_ms()
}

pub fn random_id(seed: u64) -> String {
    let mut x = seed.wrapping_mul(0x9e3779b97f4a7c15)
        ^ (now_ms() << 17)
        ^ (std::process::id() as u64) << 32;
    let mut s = String::with_capacity(40);
    for _ in 0..20 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        s.push_str(&format!("{:02x}", (x & 0xff) as u8));
    }
    s
}

pub fn valid_node_id(id: &str) -> bool {
    id.len() == 40 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

impl State {
    pub fn self_is_master(&self, my_id: &str) -> bool {
        self.nodes.get(my_id).is_some_and(|n| n.is_master())
    }
    pub fn self_master_id(&self, my_id: &str) -> Option<String> {
        self.nodes.get(my_id).and_then(|n| n.master_id.clone())
    }
    pub fn slots_for(&self, id: &str) -> Vec<u16> {
        self.slots
            .iter()
            .enumerate()
            .filter_map(|(i, o)| (o.as_deref() == Some(id)).then_some(i as u16))
            .collect()
    }
    pub fn slot_bitmap(&self, id: &str) -> [u8; SLOT_BYTES] {
        let mut b = [0u8; SLOT_BYTES];
        for (i, o) in self.slots.iter().enumerate() {
            if o.as_deref() == Some(id) {
                b[i >> 3] |= 1 << (i & 7);
            }
        }
        b
    }
    pub fn set_bitmap(&mut self, id: &str, bitmap: &[u8], epoch: u64) -> bool {
        let mut changed = false;
        for (slot, owner) in self.slots.iter_mut().enumerate() {
            if bitmap
                .get(slot >> 3)
                .is_some_and(|b| b & (1 << (slot & 7)) != 0)
                && owner.as_deref() != Some(id)
            {
                let replace = match owner {
                    None => true,
                    Some(o) => o == id || self.nodes.get(o).is_none_or(|n| n.config_epoch <= epoch),
                };
                if replace {
                    *owner = Some(id.to_string());
                    self.migrating.remove(&(slot as u16));
                    self.importing.remove(&(slot as u16));
                    changed = true;
                }
            }
        }
        changed
    }
    pub fn cluster_ok(&self, require_full_coverage: bool) -> bool {
        let all = self.slots.iter().all(|s| s.is_some());
        if !all && require_full_coverage {
            return false;
        }
        self.slots_ok()
    }
    pub fn slots_ok(&self) -> bool {
        self.slots.iter().all(|owner| {
            owner
                .as_deref()
                .and_then(|id| self.nodes.get(id))
                .is_some_and(|n| n.flags & (NODE_FAIL | NODE_PFAIL) == 0)
        })
    }
    pub fn masters_with_slots(&self) -> Vec<String> {
        self.nodes
            .iter()
            .filter(|(_, n)| {
                n.is_master() && self.slots.iter().any(|o| o.as_deref() == Some(&n.id))
            })
            .map(|(id, _)| id.clone())
            .collect()
    }
}

type ApiReply = Option<(Option<Vec<u8>>, Option<(String, String)>)>;
impl Cluster {
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        engine: Arc<Engine>,
        config_file: std::path::PathBuf,
        client_port: u16,
        bus_listener: TcpListener,
        bus_port: u16,
        announce_ip: Option<String>,
        announce_port: Option<u16>,
        announce_bus_port: Option<u16>,
        hostname: Option<String>,
        node_timeout: u64,
        require_full_coverage: bool,
        allow_reads_when_down: bool,
        replica_no_failover: bool,
        replica: Arc<AtomicBool>,
        master_addr: Arc<Mutex<Option<(String, u16)>>>,
    ) -> std::io::Result<Arc<Self>> {
        let mut state = persist::load_or_init(&config_file)?;
        let my_id = state
            .nodes
            .iter()
            .find(|(_, n)| n.flags & NODE_MYSELF != 0)
            .map(|(id, _)| id.clone())
            .unwrap_or_else(|| random_id(now_ms() ^ 0x55aa55aa));
        // Ensure the self node exists and has the current address information.
        let actual_bus = if bus_port == 0 {
            bus_listener.local_addr()?.port()
        } else {
            bus_port
        };
        let an_port = announce_port.unwrap_or(client_port);
        let an_bus = announce_bus_port.unwrap_or(actual_bus);
        let an_ip = announce_ip.clone().unwrap_or_else(|| "127.0.0.1".into());
        {
            let has_master = {
                let me = state.nodes.entry(my_id.clone()).or_insert_with(|| Node {
                    id: my_id.clone(),
                    ip: an_ip.clone(),
                    port: an_port,
                    cport: an_bus,
                    flags: NODE_MASTER | NODE_MYSELF,
                    master_id: None,
                    ping_sent: 0,
                    pong_received: 0,
                    last_ping_sent: 0,
                    config_epoch: 0,
                    link_state: "connected".into(),
                    last_seen: now_ms(),
                    fail_time: 0,
                    hostname: hostname.clone(),
                });
                me.ip = an_ip.clone();
                me.port = an_port;
                me.cport = an_bus;
                me.flags |= NODE_MYSELF;
                me.flags &= !NODE_HANDSHAKE;
                me.link_state = "connected".into();
                if let Some(h) = &hostname {
                    me.hostname = Some(h.clone());
                }
                me.master_id.is_some()
            };
            if let Some(me) = state.nodes.get_mut(&my_id) {
                if has_master {
                    me.flags &= !NODE_MASTER;
                    me.flags |= NODE_SLAVE;
                } else {
                    me.flags |= NODE_MASTER;
                    me.flags &= !NODE_SLAVE;
                    me.master_id = None;
                }
            }
        }
        let cluster = Arc::new(Self {
            engine,
            my_id,
            client_port,
            announce_ip,
            announce_port: an_port,
            announce_bus_port: an_bus,
            hostname,
            node_timeout,
            require_full_coverage,
            allow_reads_when_down,
            replica_no_failover,
            replica,
            master_addr,
            config_file,
            state: Mutex::new(state),
            links: Mutex::new(HashMap::new()),
            stats: Mutex::new(Stats::default()),
            dirty: AtomicBool::new(true),
            save_at: Mutex::new(0),
            stop_flag: AtomicBool::new(false),
            id_counter: AtomicU64::new(1),
        });
        cluster.save_config();
        // Bus listener accept loop.
        let c = cluster.clone();
        thread::Builder::new()
            .name("cluster-accept".into())
            .spawn(move || {
                for incoming in bus_listener.incoming() {
                    if c.stop_flag.load(Ordering::Relaxed) {
                        break;
                    }
                    let Ok(socket) = incoming else { continue };
                    let _ = socket.set_nodelay(true);
                    let Ok(read) = socket.try_clone() else {
                        continue;
                    };
                    let Ok(write) = socket.try_clone() else {
                        continue;
                    };
                    let write = Arc::new(Mutex::new(write));
                    let cc = c.clone();
                    let _ = thread::Builder::new()
                        .name("cluster-in".into())
                        .spawn(move || {
                            let ip = socket
                                .peer_addr()
                                .map(|a| a.ip().to_string())
                                .unwrap_or_else(|_| "127.0.0.1".into());
                            cc.read_link(read, write, ip, None);
                        });
                }
            })?;
        let c = cluster.clone();
        thread::Builder::new()
            .name("cluster-cron".into())
            .spawn(move || {
                while !c.stop_flag.load(Ordering::Relaxed) {
                    c.tick();
                    thread::sleep(Duration::from_millis(100));
                }
            })?;
        Ok(cluster)
    }

    pub fn next_local_id(&self) -> String {
        let n = self.id_counter.fetch_add(1, Ordering::Relaxed);
        random_id(now_ms() ^ n.wrapping_mul(0x9e3779b97f4a7c15))
    }

    pub fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::Release);
    }

    pub fn save_config(&self) {
        let text = {
            let st = self.state.lock().unwrap();
            self.render_nodes_file(&st)
        };
        if let Err(e) = persist::write_atomic(&self.config_file, &text) {
            eprintln!("cluster config save failed: {e}");
        }
        self.dirty.store(false, Ordering::Release);
        *self.save_at.lock().unwrap() = now_ms();
    }

    pub fn maybe_save(&self) {
        if !self.dirty.load(Ordering::Acquire) {
            return;
        }
        let now = now_ms();
        let last = *self.save_at.lock().unwrap();
        if now.saturating_sub(last) >= 300 {
            self.save_config();
        }
    }

    fn build_message(&self, st: &State, msg_type: u16, target: Option<&str>) -> Vec<u8> {
        let me = st.nodes.get(&self.my_id).cloned().unwrap_or(Node {
            id: self.my_id.clone(),
            ip: self
                .announce_ip
                .clone()
                .unwrap_or_else(|| "127.0.0.1".into()),
            port: self.announce_port,
            cport: self.announce_bus_port,
            flags: NODE_MASTER | NODE_MYSELF,
            master_id: None,
            ping_sent: 0,
            pong_received: 0,
            last_ping_sent: 0,
            config_epoch: 0,
            link_state: "connected".into(),
            last_seen: 0,
            fail_time: 0,
            hostname: None,
        });
        let master_owner = if me.is_master() {
            me.id.clone()
        } else if let Some(m) = &me.master_id {
            m.clone()
        } else {
            me.id.clone()
        };
        let slots = st.slot_bitmap(&master_owner);
        let master_epoch = st
            .nodes
            .get(&master_owner)
            .map_or(me.config_epoch, |n| n.config_epoch);
        let ip = self.announce_ip.clone().unwrap_or_else(|| {
            if me.ip.is_empty() {
                "127.0.0.1".into()
            } else {
                me.ip.clone()
            }
        });
        let slaveof = if me.is_slave() {
            me.master_id.clone()
        } else {
            None
        };
        let mut gossip = Vec::new();
        for (id, n) in &st.nodes {
            if id == &self.my_id || Some(id.as_str()) == target {
                continue;
            }
            if n.flags & (NODE_HANDSHAKE | NODE_NOADDR) != 0 || n.ip.is_empty() || n.port == 0 {
                continue;
            }
            gossip.push(Gossip {
                id: id.clone(),
                ip: n.ip.clone(),
                port: n.port,
                cport: n.cport,
                flags: n.flags,
                ping_sent: 0,
                pong_received: 0,
            });
            if gossip.len() >= 3 {
                break;
            }
        }
        let state_byte = if st.cluster_ok(self.require_full_coverage) {
            0
        } else {
            1
        };
        let h = BuildHeader {
            msg_type,
            sender: &self.my_id,
            slots: &slots,
            slaveof: slaveof.as_deref(),
            ip: &ip,
            port: self.announce_port,
            cport: self.announce_bus_port,
            flags: me.flags,
            state: state_byte,
            current_epoch: st.current_epoch,
            config_epoch: master_epoch,
            offset: self.engine.replication_offset(),
            mflags: [0; 3],
        };
        bus::build(&h, &gossip)
    }

    pub fn send_raw(&self, id: &str, msg: &[u8]) -> bool {
        let stream = {
            let links = self.links.lock().unwrap();
            links.get(id).cloned()
        };
        let Some(stream) = stream else { return false };
        let ok = (|| -> std::io::Result<()> {
            let mut s = stream.lock().unwrap();
            s.write_all(msg)?;
            s.flush()
        })()
        .is_ok();
        if ok {
            self.stats.lock().unwrap().sent += 1;
        }
        ok
    }

    fn ensure_link(self: &Arc<Self>, n: &Node, meet: bool) {
        let exists = {
            let links = self.links.lock().unwrap();
            links.contains_key(&n.id)
        };
        if exists {
            return;
        }
        let addr_str = format!("{}:{}", n.ip, n.cport);
        let Ok(addr) = addr_str.parse::<SocketAddr>() else {
            return;
        };
        let Ok(stream) = TcpStream::connect_timeout(&addr, Duration::from_millis(250)) else {
            return;
        };
        let _ = stream.set_nodelay(true);
        let Ok(read) = stream.try_clone() else { return };
        let Ok(write_sock) = stream.try_clone() else {
            return;
        };
        let write = Arc::new(Mutex::new(write_sock));
        {
            let mut links = self.links.lock().unwrap();
            links.insert(n.id.clone(), write.clone());
        }
        let msg = {
            let st = self.state.lock().unwrap();
            let ty = if meet { TYPE_MEET } else { TYPE_PING };
            self.build_message(&st, ty, Some(&n.id))
        };
        let _ = self.send_raw(&n.id, &msg);
        let c = self.clone();
        let id = n.id.clone();
        let ip = n.ip.clone();
        let _ = thread::Builder::new()
            .name("cluster-out".into())
            .spawn(move || c.read_link(read, write, ip.clone(), Some(id)));
    }

    fn read_link(
        self: Arc<Self>,
        mut read: TcpStream,
        write: Arc<Mutex<TcpStream>>,
        peer_ip: String,
        mut link_key: Option<String>,
    ) {
        let _ = read.set_read_timeout(Some(Duration::from_secs(2)));
        let mut buf: Vec<u8> = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            if self.stop_flag.load(Ordering::Relaxed) {
                break;
            }
            match read.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => {
                    buf.extend_from_slice(&tmp[..n]);
                    loop {
                        if buf.len() < 8 {
                            break;
                        }
                        if &buf[0..4] != b"RCmb" {
                            buf.clear();
                            break;
                        }
                        let tot = u32::from_be_bytes(buf[4..8].try_into().unwrap()) as usize;
                        if !(HEADER_LEN..=(64 << 20)).contains(&tot) {
                            buf.clear();
                            break;
                        }
                        if buf.len() < tot {
                            break;
                        }
                        let frame: Vec<u8> = buf.drain(..tot).collect();
                        let reply = self.handle_frame(&frame, &peer_ip, link_key.as_deref());
                        self.stats.lock().unwrap().received += 1;
                        if let Some((bytes, rename)) = reply {
                            if let Some((old, new)) = rename {
                                let mut links = self.links.lock().unwrap();
                                if let Some(stream) = links.remove(&old) {
                                    links.insert(new.clone(), stream);
                                }
                                if link_key.as_deref() == Some(old.as_str()) {
                                    link_key = Some(new);
                                }
                            }
                            if let Some(bytes) = bytes {
                                let mut s = write.lock().unwrap();
                                let _ = s.write_all(&bytes);
                                let _ = s.flush();
                                self.stats.lock().unwrap().sent += 1;
                            }
                        }
                    }
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    if !buf.is_empty() {
                        continue;
                    }
                }
                Err(_) => break,
            }
        }
        if let Some(key) = link_key {
            let mut links = self.links.lock().unwrap();
            if let Some(stream) = links.get(&key)
                && Arc::ptr_eq(stream, &write)
            {
                links.remove(&key);
            }
        }
    }
}

pub fn failover_epoch(c: &Cluster) -> u64 {
    c.state
        .lock()
        .unwrap()
        .failover
        .as_ref()
        .map_or(0, |f| f.epoch)
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.stop_flag.store(true, Ordering::Release);
    }
}
