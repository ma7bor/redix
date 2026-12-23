use super::admin::{Admin, ClientAclState};
mod pubsub;
use super::cluster;
use super::support::{client_info, is_blocking};
use rr_commands::Op;
use rr_engine::{Connection, Engine, PushSink, READ_BLOCK, WRITE_BLOCK};
use rr_kernel::{Args, Reply, integer};
use rr_resp::Protocol;
use rr_sessions::{Backend, Session};
use rr_transport::Outbound;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
#[inline(never)]
fn write_fast_get_cold(
    out: &mut rr_transport::Output,
    protocol: Protocol,
    read: rr_engine::FastRead<'_>,
) {
    match read {
        rr_engine::FastRead::Missing => {
            out.bytes_mut().extend_from_slice(match protocol {
                Protocol::Resp3 => b"_\r\n",
                Protocol::Resp2 => b"$-1\r\n",
            });
        }
        rr_engine::FastRead::String(value) => {
            rr_resp::write_bulk(out.bytes_mut(), value);
        }
        rr_engine::FastRead::SharedString(entry) => {
            rr_resp::write_bulk_header(out.bytes_mut(), entry.bytes().len());
            out.push_shared(entry);
            out.bytes_mut().extend_from_slice(b"\r\n");
        }
        rr_engine::FastRead::WrongType => {
            out.bytes_mut().push(b'-');
            out.bytes_mut()
                .extend_from_slice(rr_commands::WRONGTYPE.as_bytes());
            out.bytes_mut().extend_from_slice(b"\r\n");
        }
    }
}
#[inline(always)]
fn write_fast_get(
    out: &mut rr_transport::Output,
    protocol: Protocol,
    read: rr_engine::FastRead<'_>,
) {
    match read {
        rr_engine::FastRead::String(value) => rr_resp::write_bulk(out.bytes_mut(), value),
        other => write_fast_get_cold(out, protocol, other),
    }
}
fn upper_cow(b: &[u8]) -> Cow<'_, str> {
    match std::str::from_utf8(b) {
        Ok(text) if !text.bytes().any(|c| c.is_ascii_lowercase()) => Cow::Borrowed(text),
        Ok(text) => Cow::Owned(text.to_ascii_uppercase()),
        Err(_) => Cow::Owned(String::from_utf8_lossy(b).to_ascii_uppercase()),
    }
}
struct ClientFlags {
    readonly: AtomicBool,
    asking: AtomicBool,
}
struct Adapter {
    conn: Connection,
    replica: Arc<AtomicBool>,
    user: String,
    acl: Arc<rr_engine::Acl>,
    client_info: String,
    cluster: Option<Arc<cluster::Cluster>>,
    flags: Arc<ClientFlags>,
}
impl Backend for Adapter {
    fn watch(&mut self, db: u8, keys: &[Vec<u8>]) {
        self.conn.watch(db, keys)
    }
    fn clear(&mut self) {
        self.conn.clear()
    }
    fn run(&mut self, db: u8, ops: Vec<Op>, exec: bool) -> Reply {
        let user = self.user.as_str();
        if self.replica.load(Ordering::Acquire) && ops.iter().any(|op| !op.read_only()) {
            self.conn.clear();
            return Reply::err("READONLY You can't write against a read only replica.");
        }
        if !exec && ops.len() == 1 && is_blocking(&ops[0].name) {
            return self.conn.blocking_as(user, db, &ops[0]);
        }
        if exec {
            if let Some(cl) = &self.cluster {
                let d = cl.route_ops(
                    &ops,
                    self.flags.readonly.load(Ordering::Acquire),
                    self.flags.asking.load(Ordering::Acquire),
                );
                if !d.is_allow() {
                    self.conn.clear();
                    return d.into_reply();
                }
                self.flags.asking.store(false, Ordering::Release);
            }
            let mut ops = ops;
            for op in &mut ops {
                if op.name.starts_with("__ACL_CHANGED__") {
                    continue;
                }
                if let Err(denial) = self.acl.check_op(user, op) {
                    self.acl.record(
                        user,
                        denial.reason,
                        "multi",
                        &denial.object,
                        &self.client_info,
                    );
                    *op = Op {
                        name: format!("__ACL_CHANGED__:{}", denial.reason),
                        args: vec![],
                    };
                }
            }
            return self.conn.execute_prechecked(user, db, ops, true);
        }
        self.conn.execute_prechecked(user, db, ops, exec)
    }
    fn queue_check(&mut self, db: u8, op: &Op) -> Option<Reply> {
        self.conn.check_queue_oom(db, op)
    }
}
struct Sink(Outbound);
impl Sink {
    fn mark_shared(&self) {
        self.0.mark_shared();
    }
}
impl PushSink for Sink {
    fn push(&self, reply: Reply) {
        self.0.send(reply)
    }
}
pub(crate) struct Client {
    session: Session<Adapter>,
    admin: Arc<Admin>,
    acl: Arc<rr_engine::Acl>,
    id: u64,
    user: String,
    acl_gen: u64,
    unrestricted: bool,
    authed: bool,
    sink: Option<Arc<Sink>>,
    channels: BTreeSet<Vec<u8>>,
    shard_channels: BTreeSet<Vec<u8>>,
    patterns: BTreeSet<Vec<u8>>,
    cluster: Option<Arc<cluster::Cluster>>,
    flags: Arc<ClientFlags>,
    replica_port: u16,
    fast_ok: bool,
    acl_state: Arc<std::sync::Mutex<ClientAclState>>,
}
impl Client {
    fn new(
        session: Session<Adapter>,
        admin: Arc<Admin>,
        id: u64,
        cluster: Option<Arc<cluster::Cluster>>,
        flags: Arc<ClientFlags>,
    ) -> Self {
        let acl = admin.engine.acl().clone();
        let acl_gen = acl.generation();
        let unrestricted = acl.is_unrestricted("default");
        let authed = acl.default_nopass();
        let mut client = Self {
            session,
            admin,
            acl,
            id,
            user: "default".into(),
            acl_gen,
            unrestricted,
            authed,
            sink: None,
            channels: BTreeSet::new(),
            shard_channels: BTreeSet::new(),
            patterns: BTreeSet::new(),
            cluster,
            flags,
            replica_port: 0,
            fast_ok: false,
            acl_state: Arc::new(std::sync::Mutex::new(ClientAclState {
                outbound: None,
                user: "default".into(),
                channels: BTreeSet::new(),
                patterns: BTreeSet::new(),
                provenance: BTreeSet::new(),
            })),
        };
        client.refresh_fast_ok();
        client
    }
    #[inline]
    fn refresh_fast_ok(&mut self) {
        self.fast_ok = !self.session.in_multi()
            && self.channels.is_empty()
            && self.shard_channels.is_empty()
            && self.patterns.is_empty()
            && self.cluster.is_none()
            && self.authed
            && self.unrestricted;
    }
    fn set_user(&mut self, user: String) {
        self.session.backend_mut().user = user.clone();
        self.acl_gen = self.acl.generation();
        self.unrestricted = self.acl.is_unrestricted(&user);
        self.user = user;
        self.acl_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .user = self.user.clone();
        self.refresh_fast_ok();
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.admin.unregister_acl_client(self.id);
        self.admin.engine.pubsub().disconnect(self.id);
        self.admin.engine.shard_pubsub().disconnect(self.id);
    }
}
impl rr_transport::Client for Client {
    fn takeover(&mut self, a: &[&[u8]], socket: &std::net::TcpStream) -> io::Result<bool> {
        if a.len() == 3
            && a[0].eq_ignore_ascii_case(b"PSYNC")
            && !self.session.in_multi()
            && !self.admin.replica.load(Ordering::Acquire)
        {
            self.admin
                .register_replica(self.id, socket.try_clone()?, self.replica_port);
            let replid = a[1];
            let offset = integer(a[2]).unwrap_or(-1);
            self.admin
                .engine
                .psync(socket.try_clone()?, replid, offset)?;
            return Ok(true);
        }
        Ok(false)
    }
    fn attach(&mut self, outbound: Outbound) {
        self.sink = Some(Arc::new(Sink(outbound.clone())));
        self.acl_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .outbound = Some(outbound);
        self.admin
            .register_acl_client(self.id, self.acl_state.clone());
    }
    #[inline(never)]
    fn fast_requests(
        &mut self,
        buf: &[u8],
        mut cursor: usize,
        p: &mut Protocol,
        out: &mut rr_transport::Output,
    ) -> io::Result<Option<usize>> {
        if !(self.fast_ok && self.acl_gen == self.acl.generation()) {
            return Ok(None);
        }
        let db = self.session.db();
        let protocol = *p;
        let conn = &mut self.session.backend_mut().conn;
        let blocked = conn.fast_blocked();
        if blocked == (READ_BLOCK | WRITE_BLOCK) {
            return Ok(None);
        }
        let seed = conn.hash_seed();
        let start = cursor;
        while let Some(frame) = rr_resp::parse_fast_get_set(buf, cursor) {
            match frame {
                rr_resp::FastFrame::Get { key, next } => {
                    if blocked & READ_BLOCK != 0 {
                        break;
                    }
                    let handled = conn.try_fast_get_with_seed(db, key, seed, |read| {
                        write_fast_get(out, protocol, read)
                    });
                    if handled.is_none() {
                        break;
                    }
                    cursor = next;
                }
                rr_resp::FastFrame::Set { key, value, next } => {
                    if blocked != 0 {
                        break;
                    }
                    if !conn.fast_set_string_with_seed_prechecked(db, key, value, seed) {
                        break;
                    }
                    out.bytes_mut().extend_from_slice(b"+OK\r\n");
                    cursor = next;
                }
            }
        }
        Ok((cursor > start).then_some(cursor))
    }
    fn request(&mut self, mut args: Args, p: &mut Protocol) -> (Reply, bool) {
        let mut name: Cow<'_, str> = upper_cow(args.first().map(Vec::as_slice).unwrap_or(b""));
        let mut restore_asking = false;
        if name.as_ref() == "RESTORE-ASKING" && self.cluster.is_some() {
            name = Cow::Borrowed("RESTORE");
            if let Some(first) = args.first_mut() {
                *first = b"RESTORE".to_vec();
            }
            restore_asking = true;
        }
        let set_proto = |slf: &Client, p: &mut Protocol| {
            *p = if slf.session.protocol == 3 {
                Protocol::Resp3
            } else {
                Protocol::Resp2
            };
        };
        if !self.session.in_multi() {
            let subscribed = !self.channels.is_empty()
                || !self.patterns.is_empty()
                || !self.shard_channels.is_empty();
            if subscribed
                && self.session.protocol == 2
                && !matches!(
                    name.as_ref(),
                    "SUBSCRIBE"
                        | "SSUBSCRIBE"
                        | "SUNSUBSCRIBE"
                        | "UNSUBSCRIBE"
                        | "PSUBSCRIBE"
                        | "PUNSUBSCRIBE"
                        | "PING"
                        | "QUIT"
                        | "RESET"
                )
            {
                return (
                    Reply::Error(format!(
                        "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
                        String::from_utf8_lossy(&args[0]).to_ascii_lowercase()
                    )),
                    false,
                );
            }
        }
        if !self.session.in_multi() && name.as_ref() == "AUTH" {
            let acl = self.admin.engine.acl().clone();
            let result = if args.len() == 2 {
                acl.authenticate(None, &args[1])
            } else if args.len() == 3 {
                let u = String::from_utf8_lossy(&args[1]).to_string();
                acl.authenticate(Some(&u), &args[2])
            } else {
                Err(Reply::Error(
                    "ERR wrong number of arguments for 'auth' command".into(),
                ))
            };
            let r = match result {
                Ok(u) => {
                    self.set_user(u);
                    self.authed = true;
                    self.refresh_fast_ok();
                    Reply::Status("OK")
                }
                Err(e) => {
                    let attempted = if args.len() == 3 {
                        String::from_utf8_lossy(&args[1]).to_string()
                    } else {
                        "default".into()
                    };
                    let info = client_info(self.id, "auth", &self.user, self.session.protocol);
                    self.admin
                        .engine
                        .acl()
                        .record(&attempted, "auth", "toplevel", b"AUTH", &info);
                    e
                }
            };
            set_proto(self, p);
            return (r, false);
        }
        if !self.session.in_multi() && name.as_ref() == "RESET" && args.len() == 1 {
            self.clear_subs();
            let r = self.session.reset();
            self.set_user("default".into());
            self.authed = self.admin.engine.acl().default_nopass();
            self.refresh_fast_ok();
            set_proto(self, p);
            return (r, false);
        }
        if !self.session.in_multi() && name.as_ref() == "HELLO" {
            let acl = self.admin.engine.acl().clone();
            let mut i = 1;
            let mut final_user: Option<String> = None;
            while i < args.len() {
                if args[i].eq_ignore_ascii_case(b"AUTH") && i + 2 < args.len() {
                    let u = String::from_utf8_lossy(&args[i + 1]).to_string();
                    match acl.authenticate(Some(&u), &args[i + 2]) {
                        Ok(u) => final_user = Some(u),
                        Err(e) => return (e, false),
                    }
                    i += 3;
                } else {
                    i += 1;
                }
            }
            if let Some(u) = final_user {
                self.set_user(u);
                self.authed = true;
                self.refresh_fast_ok();
            }
        }
        if name.as_ref() == "REPLCONF"
            && args.len() >= 3
            && args[1].eq_ignore_ascii_case(b"listening-port")
            && let Some(p) = integer(&args[2])
            && (0..=65535).contains(&p)
        {
            self.replica_port = p as u16;
        }
        if !args.is_empty() {
            let acl = self.admin.engine.acl().clone();
            if !self.authed
                && !matches!(name.as_ref(), "AUTH" | "HELLO" | "QUIT" | "RESET")
                && !acl.default_nopass()
            {
                return (Reply::err("NOAUTH Authentication required."), false);
            }
            let generation = acl.generation();
            if generation != self.acl_gen {
                self.acl_gen = generation;
                self.unrestricted = acl.is_unrestricted(&self.user);
                self.refresh_fast_ok();
            }
            if !matches!(name.as_ref(), "HELLO" | "AUTH") && !self.unrestricted {
                let context = if self.session.in_multi() {
                    "multi"
                } else {
                    "toplevel"
                };
                let op = Op {
                    name: name.as_ref().to_string(),
                    args: args[1..].to_vec(),
                };
                if let Err(mut denial) = acl.check_op(&self.user, &op) {
                    denial.context = context.to_string();
                    let info = client_info(
                        self.id,
                        &name.as_ref().to_ascii_lowercase(),
                        &self.user,
                        self.session.protocol,
                    );
                    acl.record_denial(&self.user, &denial, context, &info);
                    let r = self.session.reject(denial.reply());
                    set_proto(self, p);
                    return (r, false);
                }
            }
        }
        if !self.session.in_multi() {
            let subscribed = !self.channels.is_empty()
                || !self.patterns.is_empty()
                || !self.shard_channels.is_empty();
            if subscribed && self.session.protocol == 2 && name.as_ref() == "PING" {
                let msg = args.get(1).cloned().unwrap_or_default();
                return (
                    Reply::Push(vec![Reply::bulk("pong"), Reply::Bulk(msg)]),
                    false,
                );
            }
            if let Some(cl) = self.cluster.clone() {
                let asking = self.flags.asking.load(Ordering::Acquire);
                if name != "ASKING" {
                    self.flags.asking.store(false, Ordering::Release);
                }
                match name.as_ref() {
                    "CLUSTER" => {
                        let r = cl.command(&args);
                        set_proto(self, p);
                        return (r, false);
                    }
                    "READONLY" => {
                        self.flags.readonly.store(true, Ordering::Release);
                        return (Reply::Status("OK"), false);
                    }
                    "READWRITE" => {
                        self.flags.readonly.store(false, Ordering::Release);
                        return (Reply::Status("OK"), false);
                    }
                    "ASKING" => {
                        self.flags.asking.store(true, Ordering::Release);
                        return (Reply::Status("OK"), false);
                    }
                    "MIGRATE" => {
                        let r = cluster::migrate(&self.admin.engine, &args[1..]);
                        set_proto(self, p);
                        return (r, false);
                    }
                    "PUBLISH" if args.len() == 3 => {
                        let n = self.admin.engine.publish_local(&args[1], &args[2]);
                        cl.publish_cluster(&args[1], &args[2]);
                        return (Reply::Int(n), false);
                    }
                    "SELECT" => {
                        if args.get(1).and_then(|x| integer(x)) == Some(0) {
                            return (Reply::Status("OK"), false);
                        }
                        return (
                            Reply::err("ERR SELECT is not allowed in cluster mode"),
                            false,
                        );
                    }
                    _ => {}
                }
                if matches!(name.as_ref(), "FCALL" | "FCALL_RO")
                    && let Some(fname) = args.get(1)
                {
                    let fname = String::from_utf8_lossy(fname);
                    if self
                        .admin
                        .engine
                        .scripts()
                        .function_code(&fname)
                        .is_some_and(|(_, flags)| flags.iter().any(|f| f == "+no-cluster"))
                    {
                        return (
                            Reply::err(
                                "ERR Can not run script on cluster, 'no-cluster' flag is set.",
                            ),
                            false,
                        );
                    }
                }
                if !matches!(
                    name.as_ref(),
                    "INFO"
                        | "CONFIG"
                        | "ACL"
                        | "SCRIPT"
                        | "CLIENT"
                        | "COMMAND"
                        | "FUNCTION"
                        | "MODULE"
                        | "WAIT"
                        | "WAITAOF"
                        | "ROLE"
                        | "REPLCONF"
                        | "PSYNC"
                        | "SAVE"
                        | "BGSAVE"
                        | "LASTSAVE"
                        | "BGREWRITEAOF"
                        | "SHUTDOWN"
                        | "MULTI"
                        | "EXEC"
                        | "DISCARD"
                        | "UNWATCH"
                        | "AUTH"
                        | "HELLO"
                        | "RESET"
                        | "QUIT"
                        | "SUBSCRIBE"
                        | "UNSUBSCRIBE"
                        | "PSUBSCRIBE"
                        | "PUNSUBSCRIBE"
                        | "PUBSUB"
                        | "DEBUG"
                        | "REPLICAOF"
                        | "SLAVEOF"
                ) {
                    let d = cl.route(
                        name.as_ref(),
                        &args[1..],
                        self.flags.readonly.load(Ordering::Acquire),
                        asking || restore_asking,
                    );
                    if !d.is_allow() {
                        set_proto(self, p);
                        return (d.into_reply(), false);
                    }
                }
                if let Some(r) = self.admin.request(&self.user, &args, self.id) {
                    set_proto(self, p);
                    if self.admin.take_pending_acl_kill(self.id) {
                        return (r, true);
                    }
                    return (r, false);
                }
            } else if matches!(name.as_ref(), "READONLY" | "READWRITE" | "ASKING") {
                return (
                    Reply::err("ERR This instance has cluster support disabled"),
                    false,
                );
            }
            if matches!(
                name.as_ref(),
                "SUBSCRIBE"
                    | "SSUBSCRIBE"
                    | "SUNSUBSCRIBE"
                    | "UNSUBSCRIBE"
                    | "PSUBSCRIBE"
                    | "PUNSUBSCRIBE"
                    | "PUBSUB"
            ) && let Some(r) = self.pubsub_command(name.as_ref(), &args)
            {
                self.refresh_fast_ok();
                set_proto(self, p);
                return (r, false);
            }
            if matches!(
                name.as_ref(),
                "ACL"
                    | "CONFIG"
                    | "INFO"
                    | "COMMAND"
                    | "SCRIPT"
                    | "CLUSTER"
                    | "MODULE"
                    | "FUNCTION"
                    | "REDIX.CLOCK"
                    | "REDIX.LOCK"
                    | "TRUETIME"
                    | "WAIT"
                    | "WAITAOF"
                    | "CLIENT"
                    | "ROLE"
                    | "REPLCONF"
                    | "REPLICAOF"
                    | "SLAVEOF"
                    | "LASTSAVE"
                    | "BGSAVE"
                    | "SAVE"
            ) && let Some(r) = self.admin.request(&self.user, &args, self.id)
            {
                self.flags.asking.store(false, Ordering::Release);
                set_proto(self, p);
                if self.admin.take_pending_acl_kill(self.id) {
                    return (r, true);
                }
                return (r, false);
            }
            if let Some(r) = rr_modules::dispatch(
                &self.admin.engine,
                &self.user,
                self.session.db(),
                self.session.protocol == 3,
                self.id,
                &args,
            ) {
                set_proto(self, p);
                return (r, false);
            }
        }
        if name.as_ref() == "EXEC" {
            let info = client_info(self.id, "exec", &self.user, self.session.protocol);
            self.session.backend_mut().client_info = info;
        }
        let stream_map =
            self.session.protocol == 3 && matches!(name.as_ref(), "XREAD" | "XREADGROUP");
        let mut r = self.session.request(args);
        if stream_map && let Reply::Array(rows) = r {
            let mut flat = Vec::with_capacity(rows.len() * 2);
            for row in rows {
                if let Reply::Array(pair) = row {
                    flat.extend(pair);
                }
            }
            r = Reply::Map(flat);
        }
        self.refresh_fast_ok();
        set_proto(self, p);
        (r, self.session.quit)
    }
}
pub(crate) fn make_client(
    engine: &Arc<Engine>,
    admin: &Arc<Admin>,
    id: u64,
    cluster: Option<Arc<cluster::Cluster>>,
) -> Client {
    let flags = Arc::new(ClientFlags {
        readonly: AtomicBool::new(false),
        asking: AtomicBool::new(false),
    });
    let adapter = Adapter {
        conn: engine.connect(id),
        replica: admin.replica.clone(),
        user: "default".into(),
        acl: engine.acl().clone(),
        client_info: client_info(id, "connect", "default", 2),
        cluster: cluster.clone(),
        flags: flags.clone(),
    };
    Client::new(Session::new(adapter, id), admin.clone(), id, cluster, flags)
}
