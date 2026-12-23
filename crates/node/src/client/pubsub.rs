use super::*;

impl Client {
    pub(super) fn sync_acl_subs(&self) {
        let mut st = self.acl_state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(subs) = self.subs.as_deref().filter(|s| !s.is_empty()) else {
            st.subs = None;
            return;
        };
        let acl_subs = st.subs.get_or_insert_with(|| {
            Box::new(super::super::admin::ClientAclSubs {
                channels: BTreeSet::new(),
                patterns: BTreeSet::new(),
                provenance: BTreeSet::new(),
            })
        });
        acl_subs.channels = subs.channels.union(&subs.shard_channels).cloned().collect();
        acl_subs.patterns = subs.patterns.clone();
    }
    fn note_acl_sub(&self) {
        let mut st = self.acl_state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(subs) = self.subs.as_deref().filter(|s| !s.is_empty()) else {
            st.subs = None;
            return;
        };
        let acl_subs = st.subs.get_or_insert_with(|| {
            Box::new(super::super::admin::ClientAclSubs {
                channels: BTreeSet::new(),
                patterns: BTreeSet::new(),
                provenance: BTreeSet::new(),
            })
        });
        acl_subs.provenance.insert(self.user.to_string());
        acl_subs.channels = subs.channels.union(&subs.shard_channels).cloned().collect();
        acl_subs.patterns = subs.patterns.clone();
    }
    pub(super) fn clear_subs(&mut self) {
        self.admin.unregister_client(self.id);
        if let Some(subs) = self.subs.take() {
            let pubsub = self.admin.engine.pubsub();
            for c in subs.shard_channels {
                self.admin.engine.shard_pubsub().unsubscribe(self.id, &c);
            }
            for c in subs.channels {
                pubsub.unsubscribe(self.id, &c);
            }
            for p in subs.patterns {
                pubsub.punsubscribe(self.id, &p);
            }
        }
        self.sync_acl_subs();
        self.refresh_fast_ok();
    }
    fn total_subs(subs: &ClientSubs) -> i64 {
        (subs.channels.len() + subs.patterns.len()) as i64
    }
    fn confirmation(kind: &str, name: Reply, count: i64) -> Reply {
        Reply::Push(vec![Reply::bulk(kind), name, Reply::Int(count)])
    }
    fn ensure_sink(&mut self) -> Option<Arc<Sink>> {
        if let Some(sink) = &self.sink {
            return Some(sink.clone());
        }
        let outbound = self.outbound.clone()?;
        let sink = Arc::new(Sink(outbound));
        self.sink = Some(sink.clone());
        Some(sink)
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
                let Some(sink) = self.ensure_sink() else {
                    return Some(Reply::err("ERR pubsub unavailable"));
                };
                sink.mark_shared();
                let sink: Arc<dyn PushSink> = sink;
                let subs = self.subs.get_or_insert_with(Default::default);
                let mut replies = vec![];
                let is_pattern = name == "PSUBSCRIBE";
                for item in &args[1..] {
                    if is_pattern {
                        pubsub.psubscribe(self.id, &sink, item);
                        subs.patterns.insert(item.clone());
                    } else {
                        pubsub.subscribe(self.id, &sink, item);
                        if shard {
                            subs.shard_channels.insert(item.clone());
                        } else {
                            subs.channels.insert(item.clone());
                        }
                    }
                    let count = if shard {
                        subs.shard_channels.len() as i64
                    } else {
                        Self::total_subs(subs)
                    };
                    replies.push(Self::confirmation(
                        if is_pattern {
                            "psubscribe"
                        } else if shard {
                            "ssubscribe"
                        } else {
                            "subscribe"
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
                } else if let Some(subs) = self.subs.as_deref() {
                    if is_pattern {
                        subs.patterns.iter().cloned().collect()
                    } else if shard {
                        subs.shard_channels.iter().cloned().collect()
                    } else {
                        subs.channels.iter().cloned().collect()
                    }
                } else {
                    Vec::new()
                };
                let mut replies = vec![];
                if requested.is_empty() {
                    let count = self.subs.as_deref().map_or(0, |subs| {
                        if shard {
                            subs.shard_channels.len() as i64
                        } else {
                            Self::total_subs(subs)
                        }
                    });
                    replies.push(Self::confirmation(
                        if is_pattern {
                            "punsubscribe"
                        } else if shard {
                            "sunsubscribe"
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
                            if let Some(subs) = self.subs.as_deref_mut() {
                                subs.patterns.remove(&item);
                            }
                        } else {
                            pubsub.unsubscribe(self.id, &item);
                            if let Some(subs) = self.subs.as_deref_mut() {
                                if shard {
                                    subs.shard_channels.remove(&item);
                                } else {
                                    subs.channels.remove(&item);
                                }
                            }
                        }
                        let count = self.subs.as_deref().map_or(0, |subs| {
                            if shard {
                                subs.shard_channels.len() as i64
                            } else {
                                Self::total_subs(subs)
                            }
                        });
                        replies.push(Self::confirmation(
                            if is_pattern {
                                "punsubscribe"
                            } else if shard {
                                "sunsubscribe"
                            } else {
                                "unsubscribe"
                            },
                            Reply::Bulk(item),
                            count,
                        ));
                    }
                }
                if self.subs.as_deref().is_some_and(ClientSubs::is_empty) {
                    self.subs = None;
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
