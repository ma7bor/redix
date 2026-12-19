use super::admin::Admin;
use super::cluster;
use super::support::{client_info, is_blocking};
use rr_commands::Op;
use rr_engine::{Connection, Engine, PushSink};
use rr_kernel::{Args, Reply, integer};
use rr_resp::Protocol;
use rr_sessions::{Backend, Session};
use rr_transport::Outbound;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
#[inline(always)]
fn command3(bytes: &[u8], expected: [u8; 3]) -> bool {
    if bytes.len() != 3 {
        return false;
    }
    let word = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], 0]);
    let target = u32::from_le_bytes([expected[0], expected[1], expected[2], 0]);
    (word & 0x00DF_DFDF) == target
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
                if op.name == "__ACL_CHANGED__" {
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
                        name: "__ACL_CHANGED__".into(),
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
    sink: Option<Arc<dyn PushSink>>,
    channels: BTreeSet<Vec<u8>>,
    patterns: BTreeSet<Vec<u8>>,
    cluster: Option<Arc<cluster::Cluster>>,
    flags: Arc<ClientFlags>,
    replica_port: u16,
    fast_ok: bool,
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
            patterns: BTreeSet::new(),
            cluster,
            flags,
            replica_port: 0,
            fast_ok: false,
        };
        client.refresh_fast_ok();
        client
    }
    #[inline]
    fn refresh_fast_ok(&mut self) {
        self.fast_ok = !self.session.in_multi()
            && self.channels.is_empty()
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
        self.refresh_fast_ok();
    }
    fn clear_subs(&mut self) {
        self.admin.unregister_client(self.id);
        let pubsub = self.admin.engine.pubsub();
        for c in std::mem::take(&mut self.channels) {
            pubsub.unsubscribe(self.id, &c);
        }
        for p in std::mem::take(&mut self.patterns) {
            pubsub.punsubscribe(self.id, &p);
        }
        self.refresh_fast_ok();
    }
    fn total_subs(&self) -> i64 {
        (self.channels.len() + self.patterns.len()) as i64
    }
    fn confirmation(kind: &str, name: Reply, count: i64) -> Reply {
        Reply::Push(vec![Reply::bulk(kind), name, Reply::Int(count)])
    }
    fn pubsub_command(&mut self, name: &str, args: &Args) -> Option<Reply> {
        let pubsub = self.admin.engine.pubsub().clone();
        match name {
            "SUBSCRIBE" | "PSUBSCRIBE" => {
                if args.len() < 2 {
                    return Some(Reply::Error(format!(
                        "ERR wrong number of arguments for '{}' command",
                        name.to_ascii_lowercase()
                    )));
                }
                let Some(sink) = self.sink.clone() else {
                    return Some(Reply::err("ERR pubsub unavailable"));
                };
                let mut replies = vec![];
                let is_pattern = name == "PSUBSCRIBE";
                for item in &args[1..] {
                    if is_pattern {
                        pubsub.psubscribe(self.id, &sink, item);
                        self.patterns.insert(item.clone());
                    } else {
                        pubsub.subscribe(self.id, &sink, item);
                        self.channels.insert(item.clone());
                    }
                    let count = self.total_subs();
                    replies.push(Self::confirmation(
                        if is_pattern {
                            "psubscribe"
                        } else {
                            "subscribe"
                        },
                        Reply::Bulk(item.clone()),
                        count,
                    ));
                }
                Some(Reply::Multi(replies))
            }
            "UNSUBSCRIBE" | "PUNSUBSCRIBE" => {
                let is_pattern = name == "PUNSUBSCRIBE";
                let requested: Vec<Vec<u8>> = if args.len() > 1 {
                    args[1..].to_vec()
                } else if is_pattern {
                    self.patterns.iter().cloned().collect()
                } else {
                    self.channels.iter().cloned().collect()
                };
                let mut replies = vec![];
                if requested.is_empty() {
                    let count = self.total_subs();
                    replies.push(Self::confirmation(
                        if is_pattern {
                            "punsubscribe"
                        } else {
                            "unsubscribe"
                        },
                        Reply::Null,
                        count,
                    ));
                } else {
                    for item in requested {
                        if is_pattern {
                            pubsub.punsubscribe(self.id, &item);
                            self.patterns.remove(&item);
                        } else {
                            pubsub.unsubscribe(self.id, &item);
                            self.channels.remove(&item);
                        }
                        let count = self.total_subs();
                        replies.push(Self::confirmation(
                            if is_pattern {
                                "punsubscribe"
                            } else {
                                "unsubscribe"
                            },
                            Reply::Bulk(item),
                            count,
                        ));
                    }
                }
                Some(Reply::Multi(replies))
            }
            "PUBSUB" => {
                let sub = args
                    .get(1)
                    .map(|x| x.to_ascii_uppercase())
                    .unwrap_or_default();
                match sub.as_slice() {
                    b"CHANNELS" => {
                        let pattern = args.get(2).map(Vec::as_slice);
                        if args.len() > 3 {
                            return Some(Reply::err(
                                "ERR wrong number of arguments for 'pubsub|channels' command",
                            ));
                        }
                        Some(Reply::Array(
                            pubsub
                                .channels(pattern)
                                .into_iter()
                                .map(Reply::Bulk)
                                .collect(),
                        ))
                    }
                    b"NUMSUB" => {
                        let chans: Vec<Vec<u8>> = args[2..].to_vec();
                        Some(Reply::Array(
                            pubsub
                                .numsub(&chans)
                                .into_iter()
                                .flat_map(|(c, n)| [Reply::Bulk(c), Reply::Int(n as i64)])
                                .collect(),
                        ))
                    }
                    b"NUMPAT" => Some(Reply::Int(pubsub.numpat() as i64)),
                    b"SHARDCHANNELS" => {
                        let pattern = args.get(2).map(Vec::as_slice);
                        Some(Reply::Array(
                            pubsub
                                .channels(pattern)
                                .into_iter()
                                .map(Reply::Bulk)
                                .collect(),
                        ))
                    }
                    b"SHARDNUMSUB" => {
                        let chans: Vec<Vec<u8>> = args[2..].to_vec();
                        Some(Reply::Array(
                            pubsub
                                .numsub(&chans)
                                .into_iter()
                                .flat_map(|(c, n)| [Reply::Bulk(c), Reply::Int(n as i64)])
                                .collect(),
                        ))
                    }
                    _ => Some(Reply::err("ERR unknown subcommand")),
                }
            }
            _ => None,
        }
    }
}
impl Client {
    #[inline]
    fn fast_ready(&self) -> bool {
        self.fast_ok && self.acl_gen == self.acl.generation()
    }
}
impl Drop for Client {
    fn drop(&mut self) {
        self.admin.engine.pubsub().disconnect(self.id);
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
        self.sink = Some(Arc::new(Sink(outbound)));
    }
    fn request_frame(
        &mut self,
        frame: &rr_resp::SmallFrame<'_>,
        p: &mut Protocol,
        out: &mut rr_transport::Output,
    ) -> io::Result<bool> {
        let n = frame.len();
        if n == 2 && frame.get(0).is_some_and(|c| command3(c, *b"GET")) && self.fast_ready() {
            let key = frame.get(1).unwrap();
            let db = self.session.db();
            let protocol = *p;
            let handled = self
                .session
                .backend()
                .conn
                .try_fast_get(db, key, |read| match read {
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
                });
            if handled.is_some() {
                return Ok(false);
            }
        } else if n == 3 && frame.get(0).is_some_and(|c| command3(c, *b"SET")) && self.fast_ready()
        {
            let key = frame.get(1).unwrap();
            let value = frame.get(2).unwrap();
            let db = self.session.db();
            if self
                .session
                .backend_mut()
                .conn
                .fast_set_string(db, key, value)
            {
                out.bytes_mut().extend_from_slice(b"+OK\r\n");
                return Ok(false);
            }
        }
        let (reply, end) = self.request(frame.to_owned(), p);
        rr_resp::write(out, *p, &reply)?;
        Ok(end)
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
            let subscribed = !self.channels.is_empty() || !self.patterns.is_empty();
            if subscribed
                && self.session.protocol == 2
                && !matches!(
                    name.as_ref(),
                    "SUBSCRIBE"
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
            while i < args.len() {
                if args[i].eq_ignore_ascii_case(b"AUTH") && i + 2 < args.len() {
                    let u = String::from_utf8_lossy(&args[i + 1]).to_string();
                    match acl.authenticate(Some(&u), &args[i + 2]) {
                        Ok(u) => {
                            self.set_user(u);
                            self.authed = true;
                            self.refresh_fast_ok();
                        }
                        Err(e) => return (e, false),
                    }
                    i += 3;
                } else {
                    i += 1;
                }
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
            let subscribed = !self.channels.is_empty() || !self.patterns.is_empty();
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
                if let Some(r) = self.admin.request(&self.user, &args) {
                    set_proto(self, p);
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
                "SUBSCRIBE" | "UNSUBSCRIBE" | "PSUBSCRIBE" | "PUNSUBSCRIBE" | "PUBSUB"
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
            ) && let Some(r) = self.admin.request(&self.user, &args)
            {
                self.flags.asking.store(false, Ordering::Release);
                set_proto(self, p);
                return (r, false);
            }
            if let Some(r) = rr_modules::dispatch(
                &self.admin.engine,
                &self.user,
                self.session.db(),
                self.session.protocol == 3,
                &args,
            ) {
                set_proto(self, p);
                return (r, false);
            }
        }
        let r = self.session.request(args);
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
