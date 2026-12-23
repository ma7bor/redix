use super::*;

impl Client {
    pub(super) fn sync_acl_subs(&self) {
        let mut st = self.acl_state.lock().unwrap_or_else(|e| e.into_inner());
        st.channels = self.channels.union(&self.shard_channels).cloned().collect();
        st.patterns = self.patterns.clone();
        if st.channels.is_empty() && st.patterns.is_empty() {
            st.provenance.clear();
        }
    }
    fn note_acl_sub(&self) {
        let mut st = self.acl_state.lock().unwrap_or_else(|e| e.into_inner());
        st.provenance.insert(self.user.clone());
        st.channels = self.channels.union(&self.shard_channels).cloned().collect();
        st.patterns = self.patterns.clone();
    }
    pub(super) fn clear_subs(&mut self) {
        self.admin.unregister_client(self.id);
        let pubsub = self.admin.engine.pubsub();
        for c in std::mem::take(&mut self.shard_channels) {
            self.admin.engine.shard_pubsub().unsubscribe(self.id, &c);
        }
        for c in std::mem::take(&mut self.channels) {
            pubsub.unsubscribe(self.id, &c);
        }
        for p in std::mem::take(&mut self.patterns) {
            pubsub.punsubscribe(self.id, &p);
        }
        self.sync_acl_subs();
        self.refresh_fast_ok();
    }
    fn total_subs(&self) -> i64 {
        (self.channels.len() + self.patterns.len()) as i64
    }
    fn confirmation(kind: &str, name: Reply, count: i64) -> Reply {
        Reply::Push(vec![Reply::bulk(kind), name, Reply::Int(count)])
    }
    pub(super) fn pubsub_command(&mut self, name: &str, args: &Args) -> Option<Reply> {
        let shard = matches!(name, "SSUBSCRIBE" | "SUNSUBSCRIBE");
        let pubsub = if shard {
            self.admin.engine.shard_pubsub()
        } else {
            self.admin.engine.pubsub()
        }
        .clone();
        match name {
            "SUBSCRIBE" | "PSUBSCRIBE" | "SSUBSCRIBE" => {
                if args.len() < 2 {
                    return Some(Reply::Error(format!(
                        "ERR wrong number of arguments for '{}' command",
                        name.to_ascii_lowercase()
                    )));
                }
                let Some(sink) = self.sink.clone() else {
                    return Some(Reply::err("ERR pubsub unavailable"));
                };
                sink.mark_shared();
                let sink: Arc<dyn PushSink> = sink;
                let mut replies = vec![];
                let is_pattern = name == "PSUBSCRIBE";
                for item in &args[1..] {
                    if is_pattern {
                        pubsub.psubscribe(self.id, &sink, item);
                        self.patterns.insert(item.clone());
                    } else {
                        pubsub.subscribe(self.id, &sink, item);
                        if shard {
                            self.shard_channels.insert(item.clone());
                        } else {
                            self.channels.insert(item.clone());
                        }
                    }
                    let count = if shard {
                        self.shard_channels.len() as i64
                    } else {
                        self.total_subs()
                    };
                    replies.push(Self::confirmation(
                        if is_pattern {
                            "psubscribe"
                        } else {
                            if shard { "ssubscribe" } else { "subscribe" }
                        },
                        Reply::Bulk(item.clone()),
                        count,
                    ));
                }
                self.note_acl_sub();
                Some(Reply::Multi(replies))
            }
            "UNSUBSCRIBE" | "PUNSUBSCRIBE" | "SUNSUBSCRIBE" => {
                let is_pattern = name == "PUNSUBSCRIBE";
                let requested: Vec<Vec<u8>> = if args.len() > 1 {
                    args[1..].to_vec()
                } else if is_pattern {
                    self.patterns.iter().cloned().collect()
                } else {
                    if shard {
                        &self.shard_channels
                    } else {
                        &self.channels
                    }
                    .iter()
                    .cloned()
                    .collect()
                };
                let mut replies = vec![];
                if requested.is_empty() {
                    let count = if shard {
                        self.shard_channels.len() as i64
                    } else {
                        self.total_subs()
                    };
                    replies.push(Self::confirmation(
                        if is_pattern {
                            "punsubscribe"
                        } else {
                            if shard { "sunsubscribe" } else { "unsubscribe" }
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
                            if shard {
                                self.shard_channels.remove(&item);
                            } else {
                                self.channels.remove(&item);
                            }
                        }
                        let count = if shard {
                            self.shard_channels.len() as i64
                        } else {
                            self.total_subs()
                        };
                        replies.push(Self::confirmation(
                            if is_pattern {
                                "punsubscribe"
                            } else {
                                if shard { "sunsubscribe" } else { "unsubscribe" }
                            },
                            Reply::Bulk(item),
                            count,
                        ));
                    }
                }
                self.sync_acl_subs();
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
                            self.admin
                                .engine
                                .shard_pubsub()
                                .channels(pattern)
                                .into_iter()
                                .map(Reply::Bulk)
                                .collect(),
                        ))
                    }
                    b"SHARDNUMSUB" => {
                        let chans: Vec<Vec<u8>> = args[2..].to_vec();
                        Some(Reply::Array(
                            self.admin
                                .engine
                                .shard_pubsub()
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
