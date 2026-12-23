//! RESP client adapter for Sentinel mode.
use super::*;
use rr_engine::PushSink;
use rr_kernel::{Args, OK, Reply};
use rr_resp::Protocol;
use rr_transport::Outbound;
use std::collections::BTreeSet;
struct Sink(Outbound);
impl PushSink for Sink {
    fn push(&self, reply: Reply) {
        self.0.send(reply);
    }
}
pub struct SentinelClient {
    sentinel: Arc<Sentinel>,
    id: u64,
    protocol: i64,
    sink: Option<Arc<dyn PushSink>>,
    channels: BTreeSet<Vec<u8>>,
    patterns: BTreeSet<Vec<u8>>,
    name: Option<Vec<u8>>,
}
impl SentinelClient {
    pub fn new(sentinel: Arc<Sentinel>, id: u64) -> Self {
        Self {
            sentinel,
            id,
            protocol: 2,
            sink: None,
            channels: BTreeSet::new(),
            patterns: BTreeSet::new(),
            name: None,
        }
    }
    fn total_subs(&self) -> i64 {
        (self.channels.len() + self.patterns.len()) as i64
    }
    fn confirm(kind: &str, name: Reply, count: i64) -> Reply {
        Reply::Push(vec![Reply::bulk(kind), name, Reply::Int(count)])
    }
    fn pubsub(&mut self, name: &str, args: &Args) -> Option<Reply> {
        let ps = self.sentinel.pubsub.clone();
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
                let is_pattern = name == "PSUBSCRIBE";
                let mut out = vec![];
                for item in &args[1..] {
                    if is_pattern {
                        ps.psubscribe(self.id, &sink, item);
                        self.patterns.insert(item.clone());
                    } else {
                        ps.subscribe(self.id, &sink, item);
                        self.channels.insert(item.clone());
                    }
                    out.push(Self::confirm(
                        if is_pattern {
                            "psubscribe"
                        } else {
                            "subscribe"
                        },
                        Reply::Bulk(item.clone()),
                        self.total_subs(),
                    ));
                }
                Some(Reply::Multi(out))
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
                let mut out = vec![];
                if requested.is_empty() {
                    out.push(Self::confirm(
                        if is_pattern {
                            "punsubscribe"
                        } else {
                            "unsubscribe"
                        },
                        Reply::Null,
                        self.total_subs(),
                    ));
                } else {
                    for item in requested {
                        if is_pattern {
                            ps.punsubscribe(self.id, &item);
                            self.patterns.remove(&item);
                        } else {
                            ps.unsubscribe(self.id, &item);
                            self.channels.remove(&item);
                        }
                        out.push(Self::confirm(
                            if is_pattern {
                                "punsubscribe"
                            } else {
                                "unsubscribe"
                            },
                            Reply::Bulk(item),
                            self.total_subs(),
                        ));
                    }
                }
                Some(Reply::Multi(out))
            }
            "PUBLISH" if args.len() == 3 => Some(Reply::Int(ps.publish(&args[1], &args[2]))),
            "PUBSUB" => {
                let sub = args
                    .get(1)
                    .map(|x| x.to_ascii_uppercase())
                    .unwrap_or_default();
                match sub.as_slice() {
                    b"CHANNELS" => Some(Reply::Array(
                        ps.channels(args.get(2).map(Vec::as_slice))
                            .into_iter()
                            .map(Reply::Bulk)
                            .collect(),
                    )),
                    b"NUMSUB" => Some(Reply::Array(
                        ps.numsub(&args[2..])
                            .into_iter()
                            .flat_map(|(c, n)| [Reply::Bulk(c), Reply::Int(n as i64)])
                            .collect(),
                    )),
                    b"NUMPAT" => Some(Reply::Int(ps.numpat() as i64)),
                    _ => Some(Reply::err("ERR unknown subcommand")),
                }
            }
            _ => None,
        }
    }
}
impl Drop for SentinelClient {
    fn drop(&mut self) {
        self.sentinel.pubsub.disconnect(self.id);
    }
}
impl rr_transport::Client for SentinelClient {
    fn attach(&mut self, outbound: Outbound) {
        outbound.mark_shared();
        self.sink = Some(Arc::new(Sink(outbound)));
    }
    fn request(&mut self, args: Args, p: &mut Protocol) -> (Reply, bool) {
        let name = args
            .first()
            .map(|x| String::from_utf8_lossy(x).to_ascii_uppercase())
            .unwrap_or_default();
        let lower = name.to_ascii_lowercase();
        let subscribed = !self.channels.is_empty() || !self.patterns.is_empty();
        if subscribed
            && self.protocol == 2
            && !matches!(
                name.as_str(),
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
                    lower
                )),
                false,
            );
        }
        if subscribed && self.protocol == 2 && name == "PING" {
            let msg = args.get(1).cloned().unwrap_or_default();
            return (
                Reply::Push(vec![Reply::bulk("pong"), Reply::Bulk(msg)]),
                false,
            );
        }
        let reply = match name.as_str() {
            "PING" => args
                .get(1)
                .cloned()
                .map_or(Reply::Status("PONG"), Reply::Bulk),
            "ECHO" if args.len() == 2 => Reply::Bulk(args[1].clone()),
            "QUIT" => {
                self.protocol = 2;
                *p = Protocol::Resp2;
                return (OK, true);
            }
            "RESET" => {
                self.sentinel.pubsub.disconnect(self.id);
                self.channels.clear();
                self.patterns.clear();
                self.protocol = 2;
                self.name = None;
                *p = Protocol::Resp2;
                Reply::Status("RESET")
            }
            "HELLO" => {
                let mut ver = self.protocol;
                let mut i = 1;
                if i < args.len()
                    && let Some(x) = rr_kernel::integer(&args[i])
                {
                    if !matches!(x, 2 | 3) {
                        return (Reply::err("NOPROTO unsupported protocol version"), false);
                    }
                    ver = x;
                    i += 1;
                }
                while i < args.len() {
                    if args[i].eq_ignore_ascii_case(b"AUTH") && i + 2 < args.len() {
                        i += 3;
                    } else if args[i].eq_ignore_ascii_case(b"SETNAME") && i + 1 < args.len() {
                        self.name = Some(args[i + 1].clone());
                        i += 2;
                    } else {
                        return (Reply::err("ERR syntax error"), false);
                    }
                }
                self.protocol = ver;
                Reply::Map(vec![
                    Reply::bulk("server"),
                    Reply::bulk("redis"),
                    Reply::bulk("version"),
                    Reply::bulk(self.sentinel.compat().as_str()),
                    Reply::bulk("proto"),
                    Reply::Int(self.protocol),
                    Reply::bulk("id"),
                    Reply::Int(self.id as i64),
                    Reply::bulk("mode"),
                    Reply::bulk("sentinel"),
                    Reply::bulk("role"),
                    Reply::bulk("sentinel"),
                    Reply::bulk("modules"),
                    Reply::Array(vec![]),
                ])
            }
            "AUTH" => Reply::err(
                "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?",
            ),
            "SENTINEL" => self.sentinel.command(&args),
            "INFO" => Reply::Bulk(self.sentinel.info()),
            "ROLE" => Reply::Array(vec![Reply::bulk("sentinel"), Reply::Array(vec![])]),
            "TIME" => {
                let ms = now_ms();
                Reply::Array(vec![
                    Reply::Bulk((ms / 1000).to_string().into_bytes()),
                    Reply::Bulk(((ms % 1000) * 1000).to_string().into_bytes()),
                ])
            }
            "DBSIZE" => Reply::Int(0),
            "CONFIG" => {
                let sub = args
                    .get(1)
                    .map(|x| x.to_ascii_uppercase())
                    .unwrap_or_default();
                match sub.as_slice() {
                    b"GET" if args.len() >= 3 => {
                        let st = self.sentinel.state.lock().unwrap();
                        let mut pairs = vec![];
                        for pat in &args[2..] {
                            let p = String::from_utf8_lossy(pat).to_lowercase();
                            let mut vals = st.config.clone();
                            vals.insert("port".into(), self.sentinel.port.to_string());
                            vals.insert("bind".into(), self.sentinel.bind.clone());
                            vals.insert("dir".into(), self.sentinel.dir.display().to_string());
                            for (k, v) in vals {
                                if glob(&p, &k) {
                                    pairs.push(Reply::bulk(k));
                                    pairs.push(Reply::bulk(v));
                                }
                            }
                        }
                        Reply::Map(pairs)
                    }
                    b"SET" if args.len() >= 4 && (args.len() - 2).is_multiple_of(2) => {
                        let mut st = self.sentinel.state.lock().unwrap();
                        for pair in args[2..].chunks_exact(2) {
                            let k = String::from_utf8_lossy(&pair[0]).to_ascii_lowercase();
                            let v = String::from_utf8_lossy(&pair[1]).to_string();
                            if k == "requirepass" {
                                continue;
                            }
                            st.config.insert(k, v);
                        }
                        drop(st);
                        let _ = self.sentinel.rewrite_config();
                        OK
                    }
                    b"REWRITE" => match self.sentinel.rewrite_config() {
                        Ok(()) => OK,
                        Err(e) => Reply::Error(format!("ERR Failed to rewrite config: {e}")),
                    },
                    b"RESETSTAT" => OK,
                    _ => Reply::err(
                        "ERR unknown subcommand or wrong number of arguments for 'config' command",
                    ),
                }
            }
            "CLIENT" => {
                let sub = args
                    .get(1)
                    .map(|x| x.to_ascii_uppercase())
                    .unwrap_or_default();
                match sub.as_slice() {
                    b"ID" if args.len() == 2 => Reply::Int(self.id as i64),
                    b"GETNAME" if args.len() == 2 => {
                        Reply::Bulk(self.name.clone().unwrap_or_default())
                    }
                    b"SETNAME" if args.len() == 3 => {
                        self.name = Some(args[2].clone());
                        OK
                    }
                    b"SETINFO" if args.len() == 4 => OK,
                    b"INFO" | b"LIST" if args.len() <= 3 => Reply::Bulk(
                        format!(
                            "id={} addr=127.0.0.1:0 name={} db=0 resp={} cmd=client\n",
                            self.id,
                            self.name
                                .as_ref()
                                .map(|x| String::from_utf8_lossy(x).to_string())
                                .unwrap_or_default(),
                            self.protocol
                        )
                        .into_bytes(),
                    ),
                    b"NO-EVICT" | b"NO-TOUCH" if args.len() == 3 => OK,
                    _ => Reply::err(
                        "ERR unknown subcommand or wrong number of arguments for 'client' command",
                    ),
                }
            }
            "COMMAND" => {
                let sub = args
                    .get(1)
                    .map(|x| x.to_ascii_uppercase())
                    .unwrap_or_default();
                match sub.as_slice() {
                    b"COUNT" => Reply::Int(0),
                    b"INFO" => Reply::Array(
                        args[2..]
                            .iter()
                            .map(|n| {
                                Reply::Array(vec![
                                    Reply::Bulk(n.to_ascii_lowercase()),
                                    Reply::Int(-1),
                                    Reply::Array(vec![]),
                                    Reply::Int(0),
                                    Reply::Int(0),
                                    Reply::Int(0),
                                ])
                            })
                            .collect(),
                    ),
                    _ => Reply::Array(vec![]),
                }
            }
            "ACL" => {
                let sub = args
                    .get(1)
                    .map(|x| x.to_ascii_uppercase())
                    .unwrap_or_default();
                match sub.as_slice() {
                    b"WHOAMI" => Reply::Bulk(b"default".to_vec()),
                    b"USERS" | b"LIST" => Reply::Array(vec![Reply::Bulk(b"default".to_vec())]),
                    _ => Reply::err("ERR unknown subcommand"),
                }
            }
            "SHUTDOWN" => Reply::err("ERR SHUTDOWN is not supported in this build"),
            _ => {
                if let Some(r) = self.pubsub(&name, &args) {
                    r
                } else {
                    Reply::Error(format!("ERR unknown command '{}'", lower))
                }
            }
        };
        *p = if self.protocol == 3 {
            Protocol::Resp3
        } else {
            Protocol::Resp2
        };
        (reply, false)
    }
}
