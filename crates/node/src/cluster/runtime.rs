//! Cluster bus message processing, failure detection and elections.
use super::*;

impl Cluster {
    pub(super) fn handle_frame(
        &self,
        frame: &[u8],
        peer_ip: &str,
        link_key: Option<&str>,
    ) -> ApiReply {
        let hdr = parse(frame).ok()?;
        let now = now_ms();
        let mut rename: Option<(String, String)> = None;
        let mut reply_bytes: Option<Vec<u8>> = None;
        let mut promote = false;
        let mut demote_to: Option<(String, u16, bool)> = None;
        {
            let mut st = self.state.lock().unwrap();
            if hdr.current_epoch > st.current_epoch {
                st.current_epoch = hdr.current_epoch;
                self.mark_dirty();
            }
            let sender = hdr.sender.clone();
            let sender_valid = valid_node_id(&sender) && sender != self.my_id;
            if matches!(hdr.msg_type, TYPE_PING | TYPE_PONG | TYPE_MEET) && sender_valid {
                let ip = if hdr.myip.is_empty() {
                    peer_ip.to_string()
                } else {
                    hdr.myip.clone()
                };
                let mut pending_key = None;
                if !st.nodes.contains_key(&sender) {
                    if let Some(k) = link_key
                        && st
                            .nodes
                            .get(k)
                            .is_some_and(|n| n.flags & NODE_HANDSHAKE != 0)
                    {
                        pending_key = Some(k.to_string());
                    } else if let Some((k, _)) = st.nodes.iter().find(|(k, n)| {
                        **k != self.my_id
                            && n.flags & NODE_HANDSHAKE != 0
                            && n.ip == ip
                            && (n.port == hdr.port || hdr.port == 0)
                    }) {
                        pending_key = Some(k.clone());
                    }
                }
                let existing = st.nodes.get(&sender).cloned();
                let is_new = existing.is_none();
                let (old_key, mut node) = if let Some(existing) = existing {
                    (None, existing)
                } else if let Some(k) = pending_key {
                    let n = st.nodes.remove(&k).unwrap();
                    rename = Some((k.clone(), sender.clone()));
                    (Some(k), n)
                } else {
                    (
                        None,
                        Node {
                            id: sender.clone(),
                            ip: ip.clone(),
                            port: hdr.port,
                            cport: hdr.cport,
                            flags: NODE_MASTER,
                            master_id: None,
                            ping_sent: 0,
                            pong_received: 0,
                            last_ping_sent: 0,
                            config_epoch: 0,
                            link_state: "connected".into(),
                            last_seen: now,
                            fail_time: 0,
                            hostname: None,
                        },
                    )
                };
                let _ = old_key;
                if !ip.is_empty() {
                    node.ip = ip;
                }
                if hdr.port != 0 {
                    node.port = hdr.port;
                }
                if hdr.cport != 0 {
                    node.cport = hdr.cport;
                }
                node.id = sender.clone();
                node.last_seen = now;
                node.link_state = "connected".into();
                node.flags &= !(NODE_HANDSHAKE | NODE_NOADDR);
                if hdr.msg_type == TYPE_PONG {
                    node.pong_received = now;
                    node.ping_sent = 0;
                    node.flags &= !(NODE_PFAIL | NODE_FAIL);
                }
                if let Some(m) = &hdr.slaveof {
                    if st.nodes.contains_key(m) && m != &sender {
                        node.flags &= !NODE_MASTER;
                        node.flags |= NODE_SLAVE;
                        node.master_id = Some(m.clone());
                    } else {
                        node.master_id = Some(m.clone());
                        node.flags &= !NODE_MASTER;
                        node.flags |= NODE_SLAVE;
                    }
                } else if sender_valid {
                    node.flags |= NODE_MASTER;
                    node.flags &= !NODE_SLAVE;
                    node.master_id = None;
                }
                if hdr.flags & NODE_NOFAILOVER != 0 {
                    node.flags |= NODE_NOFAILOVER;
                } else {
                    node.flags &= !NODE_NOFAILOVER;
                }
                if hdr.config_epoch > node.config_epoch || is_new {
                    node.config_epoch = hdr.config_epoch;
                }
                let before_self_slots = st.slots_for(&self.my_id).len();
                if node.is_master() {
                    if st.set_bitmap(&sender, &hdr.slots, node.config_epoch) {
                        self.mark_dirty();
                    }
                    // Transfer slots when a known replica takes over from its master.
                } else if let Some(m) = node.master_id.clone() {
                    let owned = st.slots_for(&sender);
                    if !owned.is_empty() && st.nodes.contains_key(&m) {
                        for slot in owned {
                            st.slots[slot as usize] = Some(m.clone());
                        }
                        self.mark_dirty();
                    }
                }
                let sender_info = (node.ip.clone(), node.port, node.is_master());
                st.nodes.insert(sender.clone(), node);
                if sender_info.2
                    && before_self_slots > 0
                    && st.slots_for(&self.my_id).is_empty()
                    && st.nodes.get(&self.my_id).is_some_and(|n| n.is_master())
                {
                    if let Some(me) = st.nodes.get_mut(&self.my_id) {
                        me.flags &= !NODE_MASTER;
                        me.flags |= NODE_SLAVE | NODE_MYSELF;
                        me.master_id = Some(sender.clone());
                    }
                    demote_to = Some(sender_info);
                    self.mark_dirty();
                }
                // Gossip discovery.
                for g in gossip(frame, hdr.count as usize) {
                    if !valid_node_id(&g.id) || g.id == self.my_id || g.id == sender {
                        continue;
                    }
                    let sender_is_master =
                        sender_valid && st.nodes.get(&sender).is_some_and(|s| s.is_master());
                    if let Some(n) = st.nodes.get_mut(&g.id) {
                        if n.ip.is_empty() && !g.ip.is_empty() {
                            n.ip = g.ip.clone();
                            n.port = g.port;
                            n.cport = g.cport;
                            n.flags &= !NODE_NOADDR;
                            self.mark_dirty();
                        }
                        if sender_is_master
                            && g.flags & NODE_FAIL != 0
                            && n.flags & NODE_MYSELF == 0
                        {
                            n.flags |= NODE_FAIL;
                            n.flags &= !NODE_PFAIL;
                            n.fail_time = now;
                            self.mark_dirty();
                        }
                    } else if !g.ip.is_empty() {
                        let mut flags = g.flags & (NODE_MASTER | NODE_SLAVE | NODE_NOFAILOVER);
                        if flags & (NODE_MASTER | NODE_SLAVE) == 0 {
                            flags |= NODE_MASTER;
                        }
                        st.nodes.insert(
                            g.id.clone(),
                            Node {
                                id: g.id,
                                ip: g.ip,
                                port: g.port,
                                cport: g.cport,
                                flags,
                                master_id: None,
                                ping_sent: 0,
                                pong_received: 0,
                                last_ping_sent: 0,
                                config_epoch: 0,
                                link_state: "disconnected".into(),
                                last_seen: now,
                                fail_time: 0,
                                hostname: None,
                            },
                        );
                        self.mark_dirty();
                    }
                }
                if hdr.msg_type == TYPE_PING || hdr.msg_type == TYPE_MEET {
                    let pong = self.build_message(&st, TYPE_PONG, Some(&sender));
                    reply_bytes = Some(pong);
                }
            } else if hdr.msg_type == TYPE_FAIL {
                if let Some(target) = parse_fail(frame)
                    && target != self.my_id
                    && let Some(n) = st.nodes.get_mut(&target)
                {
                    n.flags |= NODE_FAIL;
                    n.flags &= !NODE_PFAIL;
                    n.fail_time = now;
                    self.mark_dirty();
                }
            } else if hdr.msg_type == TYPE_PUBLISH || hdr.msg_type == TYPE_PUBLISHSHARD {
                if let Some((ch, msg)) = parse_publish(frame) {
                    if hdr.msg_type == TYPE_PUBLISHSHARD {
                        self.engine.shard_pubsub().publish_shard(&ch, &msg);
                    } else {
                        self.engine.pubsub().publish(&ch, &msg);
                    }
                }
            } else if hdr.msg_type == TYPE_UPDATE {
                if let Some((epoch, target, bitmap)) = parse_update(frame)
                    && target != self.my_id
                {
                    if let Some(n) = st.nodes.get_mut(&target)
                        && epoch >= n.config_epoch
                    {
                        n.config_epoch = epoch;
                        n.flags |= NODE_MASTER;
                        n.flags &= !NODE_SLAVE;
                        n.master_id = None;
                    }
                    if st.set_bitmap(&target, &bitmap, epoch) {
                        self.mark_dirty();
                    }
                }
            } else if hdr.msg_type == TYPE_FAILOVER_AUTH_REQUEST {
                let sender_ok = sender_valid && st.nodes.contains_key(&sender);
                let me_is_master = st.self_is_master(&self.my_id);
                let has_slots = !st.slots_for(&self.my_id).is_empty();
                if sender_ok
                    && me_is_master
                    && has_slots
                    && st.last_vote_epoch < hdr.current_epoch
                    && hdr.current_epoch >= st.current_epoch
                {
                    st.last_vote_epoch = hdr.current_epoch;
                    self.mark_dirty();
                    reply_bytes = Some(build_auth(
                        TYPE_FAILOVER_AUTH_ACK,
                        &self.my_id,
                        hdr.current_epoch,
                        st.nodes.get(&self.my_id).map_or(0, |n| n.config_epoch),
                    ));
                }
            } else if hdr.msg_type == TYPE_FAILOVER_AUTH_ACK
                && sender_valid
                && st.nodes.get(&sender).is_some_and(|n| n.is_master())
            {
                let quorum = st.masters_with_slots().len() / 2 + 1;
                if let Some(f) = &mut st.failover
                    && hdr.current_epoch >= f.epoch
                {
                    f.votes.insert(sender.clone());
                    if f.votes.len() >= quorum.max(1) {
                        promote = true;
                    }
                }
            }
        }
        if let Some((host, port, _)) = demote_to {
            self.replica.store(true, Ordering::Release);
            *self.master_addr.lock().unwrap() = Some((host.clone(), port));
            let engine = self.engine.clone();
            let client_port = self.client_port;
            let _ = thread::Builder::new()
                .name("cluster-rejoin".into())
                .spawn(move || {
                    if let Err(e) = engine.follow_addr_with_port(&host, port, client_port) {
                        eprintln!("replication setup failed: {e}");
                    }
                });
        }
        if promote {
            self.promote(failover_epoch(self));
        }
        let _ = now;
        Some((reply_bytes, rename))
    }

    pub fn broadcast(&self, msg_for: impl Fn(&str) -> Vec<u8>) {
        let ids: Vec<String> = {
            let st = self.state.lock().unwrap();
            st.nodes
                .keys()
                .filter(|id| **id != self.my_id)
                .cloned()
                .collect()
        };
        for id in ids {
            let msg = msg_for(&id);
            self.send_raw(&id, &msg);
        }
    }

    pub(super) fn tick(self: &Arc<Self>) {
        let now = now_ms();
        let targets: Vec<Node> = {
            let st = self.state.lock().unwrap();
            st.nodes
                .values()
                .filter(|n| n.id != self.my_id && !n.ip.is_empty() && n.cport != 0)
                .cloned()
                .collect()
        };
        for n in targets {
            let need_meet = n.flags & NODE_HANDSHAKE != 0;
            let exists = self.links.lock().unwrap().contains_key(&n.id);
            if !exists {
                self.ensure_link(&n, need_meet);
            }
            let now2 = now_ms();
            let send_ping = need_meet || now2.saturating_sub(n.last_ping_sent) >= 350;
            if !send_ping {
                continue;
            }
            let msg = {
                let mut st = self.state.lock().unwrap();
                if let Some(node) = st.nodes.get_mut(&n.id) {
                    node.last_ping_sent = now2;
                    node.ping_sent = now2;
                }
                let ty = if need_meet { TYPE_MEET } else { TYPE_PING };
                self.build_message(&st, ty, Some(&n.id))
            };
            self.send_raw(&n.id, &msg);
        }
        let mut to_fail = vec![];
        let mut to_promote = false;
        let mut sends: Vec<(String, Vec<u8>)> = vec![];
        {
            let mut st = self.state.lock().unwrap();
            let masters: Vec<String> = st
                .nodes
                .iter()
                .filter(|(id, n)| *id != &self.my_id && n.is_master() && !n.ip.is_empty())
                .map(|(id, _)| id.clone())
                .collect();
            let mut newly_failed = vec![];
            for (id, n) in st.nodes.iter_mut() {
                if id == &self.my_id {
                    continue;
                }
                if n.last_seen == 0 {
                    n.last_seen = now;
                }
                if now.saturating_sub(n.last_seen) > self.node_timeout
                    && n.flags & (NODE_PFAIL | NODE_FAIL) == 0
                {
                    n.flags |= NODE_PFAIL;
                    n.ping_sent = now;
                    self.mark_dirty();
                }
                if n.flags & NODE_PFAIL != 0
                    && now.saturating_sub(n.last_seen) > self.node_timeout + 500
                {
                    n.flags &= !NODE_PFAIL;
                    n.flags |= NODE_FAIL;
                    n.fail_time = now;
                    newly_failed.push(id.clone());
                    self.mark_dirty();
                }
            }
            to_fail = newly_failed;
            // Failover election for a replica whose master failed.
            let me_master = st.self_master_id(&self.my_id);
            if let Some(mid) = me_master {
                let master_failed = st.nodes.get(&mid).is_some_and(|n| n.flags & NODE_FAIL != 0);
                if master_failed && !self.replica_no_failover {
                    let quorum = st.masters_with_slots().len() / 2 + 1;
                    let need_new = match &st.failover {
                        None => true,
                        Some(f) => now.saturating_sub(f.started) > self.node_timeout.max(1000) * 2,
                    };
                    if need_new {
                        let epoch = st.current_epoch + 1;
                        st.current_epoch = epoch;
                        st.failover = Some(Failover {
                            epoch,
                            started: now,
                            votes: HashSet::new(),
                        });
                        for m in &masters {
                            if st
                                .nodes
                                .get(m)
                                .is_some_and(|n| !st.slots_for(&n.id).is_empty() || n.is_master())
                            {
                                sends.push((
                                    m.clone(),
                                    build_auth(
                                        TYPE_FAILOVER_AUTH_REQUEST,
                                        &self.my_id,
                                        epoch,
                                        st.nodes.get(&self.my_id).map_or(0, |n| n.config_epoch),
                                    ),
                                ));
                            }
                        }
                    } else if let Some(f) = &st.failover {
                        if f.votes.len() >= quorum.max(1) {
                            to_promote = true;
                        } else if now.saturating_sub(f.started) > 500 {
                            for m in &masters {
                                sends.push((
                                    m.clone(),
                                    build_auth(
                                        TYPE_FAILOVER_AUTH_REQUEST,
                                        &self.my_id,
                                        f.epoch,
                                        st.nodes.get(&self.my_id).map_or(0, |n| n.config_epoch),
                                    ),
                                ));
                            }
                        }
                    }
                }
            }
        }
        for id in to_fail {
            let fail_msg = {
                let st = self.state.lock().unwrap();
                build_fail(
                    &self.my_id,
                    st.current_epoch,
                    st.nodes.get(&self.my_id).map_or(0, |n| n.config_epoch),
                    &id,
                )
            };
            self.broadcast(|_| fail_msg.clone());
        }
        for (id, msg) in sends {
            self.send_raw(&id, &msg);
        }
        if to_promote {
            let epoch = self
                .state
                .lock()
                .unwrap()
                .failover
                .as_ref()
                .map_or(0, |f| f.epoch);
            self.promote(epoch);
        }
        self.maybe_save();
    }

    pub fn promote(&self, epoch: u64) {
        let old_master;
        {
            let mut st = self.state.lock().unwrap();
            old_master = st.self_master_id(&self.my_id);
            let epoch = epoch.max(st.current_epoch);
            st.current_epoch = epoch.max(st.current_epoch);
            if let Some(me) = st.nodes.get_mut(&self.my_id) {
                me.flags &= !(NODE_SLAVE | NODE_PFAIL | NODE_FAIL | NODE_NOFAILOVER);
                me.flags |= NODE_MASTER | NODE_MYSELF;
                me.master_id = None;
                me.config_epoch = epoch;
                me.ping_sent = 0;
            }
            if let Some(old) = &old_master {
                let mut moved = Vec::new();
                for (slot, owner) in st.slots.iter_mut().enumerate() {
                    if owner.as_deref() == Some(old.as_str()) {
                        *owner = Some(self.my_id.clone());
                        moved.push(slot as u16);
                    }
                }
                for slot in moved {
                    st.importing.remove(&slot);
                    st.migrating.remove(&slot);
                }
            }
            st.failover = None;
            st.last_vote_epoch = epoch;
        }
        self.engine.stop_replication();
        self.replica.store(false, Ordering::Release);
        *self.master_addr.lock().unwrap() = None;
        self.mark_dirty();
        self.save_config();
        let update = {
            let st = self.state.lock().unwrap();
            let bitmap = st.slot_bitmap(&self.my_id);
            build_update(
                &self.my_id,
                st.current_epoch,
                epoch,
                &self.my_id,
                epoch,
                &bitmap,
            )
        };
        self.broadcast(|_| update.clone());
    }

    pub fn publish_cluster(&self, channel: &[u8], message: &[u8]) {
        let (msg, epoch, conf) = {
            let st = self.state.lock().unwrap();
            (
                build_publish(
                    &self.my_id,
                    st.current_epoch,
                    st.nodes.get(&self.my_id).map_or(0, |n| n.config_epoch),
                    TYPE_PUBLISH,
                    channel,
                    message,
                ),
                st.current_epoch,
                (),
            )
        };
        let _ = (epoch, conf);
        self.broadcast(|_| msg.clone());
    }
}
