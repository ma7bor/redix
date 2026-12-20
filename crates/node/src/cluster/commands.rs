//! CLUSTER and MIGRATE command surface.
use super::bus::*;
use super::route::key_slot;
use super::*;
use rr_kernel::Reply;
fn parse_slot(b: &[u8]) -> Result<u16, Reply> {
    let n = rr_kernel::integer(b).ok_or_else(|| Reply::err("ERR Invalid or out of range slot"))?;
    if !(0..16384).contains(&n) {
        return Err(Reply::err("ERR Invalid or out of range slot"));
    }
    Ok(n as u16)
}

fn parse_int(b: &[u8]) -> Result<i64, Reply> {
    rr_kernel::integer(b).ok_or_else(|| Reply::err("ERR value is not an integer or out of range"))
}

impl Cluster {
    pub fn command(self: &Arc<Self>, a: &[Vec<u8>]) -> Reply {
        let sub = a.get(1).map(|x| x.to_ascii_uppercase()).unwrap_or_default();
        let args = if a.len() > 2 { &a[2..] } else { &[][..] };
        match sub.as_slice() {
            b"MYID" if args.is_empty() => Reply::Bulk(self.my_id.as_bytes().to_vec()),
            b"MYSHARDID" if args.is_empty() => Reply::Bulk(self.my_id.as_bytes().to_vec()),
            b"INFO" if args.is_empty() => self.info_reply(),
            b"SLOTS" if args.is_empty() => self.slots_reply(),
            b"SHARDS" if args.is_empty() => self.shards_reply(),
            b"NODES" if args.is_empty() => Reply::Bulk(self.nodes_reply().into_bytes()),
            b"KEYSLOT" if args.len() == 1 => Reply::Int(key_slot(&args[0]) as i64),
            b"COUNTKEYSINSLOT" if args.len() == 1 => match parse_slot(&args[0]) {
                Ok(slot) => Reply::Int(
                    self.engine
                        .all_keys()
                        .into_iter()
                        .filter(|(db, k)| *db == 0 && key_slot(k) == slot)
                        .count() as i64,
                ),
                Err(e) => e,
            },
            b"GETKEYSINSLOT" if args.len() == 2 => {
                let slot = match parse_slot(&args[0]) {
                    Ok(s) => s,
                    Err(e) => return e,
                };
                let count = match parse_int(&args[1]) {
                    Ok(n) if n >= 0 => n as usize,
                    Ok(_) => return Reply::err("ERR value is not an integer or out of range"),
                    Err(e) => return e,
                };
                let mut keys: Vec<Vec<u8>> = self
                    .engine
                    .all_keys()
                    .into_iter()
                    .filter(|(db, k)| *db == 0 && key_slot(k) == slot)
                    .map(|(_, k)| k)
                    .collect();
                keys.sort();
                keys.truncate(count);
                Reply::Array(keys.into_iter().map(Reply::Bulk).collect())
            }
            b"ADDSLOTS" if !args.is_empty() => {
                let mut slots = Vec::new();
                let mut seen = HashSet::new();
                for raw in args {
                    let slot = match parse_slot(raw) {
                        Ok(s) => s,
                        Err(e) => return e,
                    };
                    if !seen.insert(slot) {
                        return Reply::Error(format!("ERR Slot {slot} specified multiple times"));
                    }
                    slots.push(slot);
                }
                let mut st = self.state.lock().unwrap();
                for &slot in &slots {
                    if st.slots[slot as usize].is_some() {
                        return Reply::Error(format!("ERR Slot {slot} is already busy"));
                    }
                }
                for slot in slots {
                    st.slots[slot as usize] = Some(self.my_id.clone());
                }
                drop(st);
                self.mark_dirty();
                self.save_config();
                Reply::Status("OK")
            }
            b"DELSLOTS" if !args.is_empty() => {
                let slots: Result<Vec<u16>, Reply> = args.iter().map(|x| parse_slot(x)).collect();
                let slots = match slots {
                    Ok(s) => s,
                    Err(e) => return e,
                };
                let mut seen = HashSet::new();
                for &slot in &slots {
                    if !seen.insert(slot) {
                        return Reply::Error(format!("ERR Slot {slot} specified multiple times"));
                    }
                }
                let mut st = self.state.lock().unwrap();
                for &slot in &slots {
                    match st.slots[slot as usize].as_deref() {
                        None => {
                            return Reply::Error(format!("ERR Slot {slot} is already unassigned"));
                        }
                        Some(owner) if owner != self.my_id => {
                            return Reply::Error(format!(
                                "ERR Slot {slot} is assigned to another node"
                            ));
                        }
                        _ => {}
                    }
                }
                for slot in slots {
                    st.slots[slot as usize] = None;
                    st.migrating.remove(&slot);
                    st.importing.remove(&slot);
                }
                drop(st);
                self.mark_dirty();
                self.save_config();
                Reply::Status("OK")
            }
            b"ADDSLOTSRANGE" | b"DELSLOTSRANGE" => {
                if args.is_empty() || !args.len().is_multiple_of(2) {
                    return Reply::err("ERR wrong number of arguments for 'cluster' command");
                }
                let mut slots = Vec::new();
                let mut seen = HashSet::new();
                for pair in args.chunks_exact(2) {
                    let start = match parse_slot(&pair[0]) {
                        Ok(s) => s,
                        Err(e) => return e,
                    };
                    let end = match parse_slot(&pair[1]) {
                        Ok(s) => s,
                        Err(e) => return e,
                    };
                    if start > end {
                        return Reply::Error(format!(
                            "ERR start slot number {start} is greater than end slot number {end}"
                        ));
                    }
                    for s in start..=end {
                        if !seen.insert(s) {
                            return Reply::Error(format!("ERR Slot {s} specified multiple times"));
                        }
                        slots.push(s);
                    }
                }
                let add = sub == b"ADDSLOTSRANGE";
                let mut st = self.state.lock().unwrap();
                for &slot in &slots {
                    if add && st.slots[slot as usize].is_some() {
                        return Reply::Error(format!("ERR Slot {slot} is already busy"));
                    }
                    if !add {
                        match st.slots[slot as usize].as_deref() {
                            None => {
                                return Reply::Error(format!(
                                    "ERR Slot {slot} is already unassigned"
                                ));
                            }
                            Some(owner) if owner != self.my_id => {
                                return Reply::Error(format!(
                                    "ERR Slot {slot} is assigned to another node"
                                ));
                            }
                            _ => {}
                        }
                    }
                }
                for slot in slots {
                    if add {
                        st.slots[slot as usize] = Some(self.my_id.clone());
                    } else {
                        st.slots[slot as usize] = None;
                        st.migrating.remove(&slot);
                        st.importing.remove(&slot);
                    }
                }
                drop(st);
                self.mark_dirty();
                self.save_config();
                Reply::Status("OK")
            }
            b"SETSLOT" if args.len() >= 2 => self.setslot(args),
            b"MEET" if args.len() == 2 || args.len() == 3 => self.meet(args),
            b"FORGET" if args.len() == 1 => self.forget(args),
            b"REPLICATE" if args.len() == 1 => self.replicate(args),
            b"RESET" => self.reset(args),
            b"SAVECONFIG" if args.is_empty() => {
                self.save_config();
                Reply::Status("OK")
            }
            b"FAILOVER" => self.failover_cmd(args),
            b"SET-CONFIG-EPOCH" if args.len() == 1 => {
                let epoch = match parse_int(&args[0]) {
                    Ok(n) if n >= 0 => n as u64,
                    _ => return Reply::err("ERR Invalid config epoch specified"),
                };
                let mut st = self.state.lock().unwrap();
                if let Some(me) = st.nodes.get(&self.my_id)
                    && me.config_epoch != 0
                {
                    return Reply::err("ERR Node config epoch is already non-zero");
                }
                if let Some(me) = st.nodes.get_mut(&self.my_id) {
                    me.config_epoch = epoch;
                }
                st.current_epoch = st.current_epoch.max(epoch);
                drop(st);
                self.mark_dirty();
                self.save_config();
                Reply::Status("OK")
            }
            b"BUMPEPOCH" if args.is_empty() => {
                let mut st = self.state.lock().unwrap();
                let max_epoch = st.nodes.values().map(|n| n.config_epoch).max().unwrap_or(0);
                let mine = st.nodes.get(&self.my_id).map_or(0, |n| n.config_epoch);
                let reply = if mine == 0 || mine != max_epoch {
                    st.current_epoch += 1;
                    let epoch = st.current_epoch;
                    if let Some(me) = st.nodes.get_mut(&self.my_id) {
                        me.config_epoch = epoch;
                    }
                    Reply::Simple(format!("BUMPED {epoch}"))
                } else {
                    Reply::Simple(format!("STILL {}", st.current_epoch))
                };
                drop(st);
                self.mark_dirty();
                self.save_config();
                reply
            }
            b"FLUSHSLOTS" if args.is_empty() => {
                if !self.engine.all_keys().is_empty() {
                    return Reply::err("ERR DB must be empty to perform CLUSTER FLUSHSLOTS.");
                }
                let mut st = self.state.lock().unwrap();
                for slot in st.slots.iter_mut() {
                    if slot.as_deref() == Some(self.my_id.as_str()) {
                        *slot = None;
                    }
                }
                st.migrating.clear();
                st.importing.clear();
                drop(st);
                self.mark_dirty();
                self.save_config();
                Reply::Status("OK")
            }
            b"LINKS" if args.is_empty() => {
                let ids: Vec<String> = self.links.lock().unwrap().keys().cloned().collect();
                Reply::Array(
                    ids.into_iter()
                        .map(|id| {
                            Reply::Map(vec![
                                Reply::bulk("direction"),
                                Reply::bulk("to"),
                                Reply::bulk("node"),
                                Reply::Bulk(id.into_bytes()),
                                Reply::bulk("create-time"),
                                Reply::Int(now_ms() as i64),
                                Reply::bulk("events"),
                                Reply::bulk("rw"),
                                Reply::bulk("send-buffer-allocated"),
                                Reply::Int(0),
                                Reply::bulk("send-buffer-used"),
                                Reply::Int(0),
                            ])
                        })
                        .collect(),
                )
            }
            b"COUNT-FAILURE-REPORTS" if args.len() == 1 => Reply::Int(0),
            b"REPLICAS" if args.len() == 1 => {
                let id = String::from_utf8_lossy(&args[0]).to_string();
                let st = self.state.lock().unwrap();
                let lines: Vec<Reply> = st
                    .nodes
                    .values()
                    .filter(|n| n.master_id.as_deref() == Some(id.as_str()))
                    .map(|n| Reply::Bulk(self.render_node_line(&st, n).into_bytes()))
                    .collect();
                Reply::Array(lines)
            }
            b"HELP" => Reply::Array(help_lines()),
            _ => Reply::Error(format!(
                "ERR Unknown subcommand or wrong number of arguments for '{}'. Try CLUSTER HELP.",
                String::from_utf8_lossy(a.get(1).map(Vec::as_slice).unwrap_or(b""))
            )),
        }
    }

    fn setslot(self: &Arc<Self>, args: &[Vec<u8>]) -> Reply {
        let slot = match parse_slot(&args[0]) {
            Ok(s) => s,
            Err(e) => return e,
        };
        let me_is_slave = self
            .state
            .lock()
            .unwrap()
            .nodes
            .get(&self.my_id)
            .is_some_and(|n| n.is_slave());
        if me_is_slave {
            return Reply::err("ERR Please use SETSLOT only with masters.");
        }
        let opt = args[1].to_ascii_uppercase();
        if opt == b"STABLE" {
            if args.len() != 2 {
                return Reply::err(
                    "ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP",
                );
            }
            let mut st = self.state.lock().unwrap();
            st.migrating.remove(&slot);
            st.importing.remove(&slot);
            drop(st);
            self.mark_dirty();
            self.save_config();
            return Reply::Status("OK");
        }
        if opt == b"MIGRATING" && args.len() == 3 {
            let target = String::from_utf8_lossy(&args[2]).to_string();
            let mut st = self.state.lock().unwrap();
            if st.slots.get(slot as usize).and_then(|o| o.as_deref()) != Some(self.my_id.as_str()) {
                return Reply::Error(format!("ERR I'm not the owner of hash slot {slot}"));
            }
            let Some(node) = st.nodes.get(&target) else {
                return Reply::Error(format!("ERR I don't know about node {target}"));
            };
            if node.is_slave() {
                return Reply::err("ERR Target node is not a master");
            }
            st.migrating.insert(slot, target);
            drop(st);
            self.mark_dirty();
            self.save_config();
            return Reply::Status("OK");
        }
        if opt == b"IMPORTING" && args.len() == 3 {
            let source = String::from_utf8_lossy(&args[2]).to_string();
            let mut st = self.state.lock().unwrap();
            if st.slots.get(slot as usize).and_then(|o| o.as_deref()) == Some(self.my_id.as_str()) {
                return Reply::Error(format!("ERR I'm already the owner of hash slot {slot}"));
            }
            let Some(node) = st.nodes.get(&source) else {
                return Reply::Error(format!("ERR I don't know about node {source}"));
            };
            if node.is_slave() {
                return Reply::err("ERR Target node is not a master");
            }
            st.importing.insert(slot, source);
            drop(st);
            self.mark_dirty();
            self.save_config();
            return Reply::Status("OK");
        }
        if opt == b"NODE" && args.len() == 3 {
            let target = String::from_utf8_lossy(&args[2]).to_string();
            let mut st = self.state.lock().unwrap();
            let Some(node) = st.nodes.get(&target) else {
                return Reply::Error(format!("ERR Unknown node {target}"));
            };
            if node.is_slave() {
                return Reply::err("ERR Target node is not a master");
            }
            if st.slots.get(slot as usize).and_then(|o| o.as_deref()) == Some(self.my_id.as_str())
                && target != self.my_id
                && self
                    .engine
                    .all_keys()
                    .iter()
                    .any(|(_, k)| key_slot(k) == slot)
            {
                return Reply::Error(format!(
                    "ERR Can't assign hashslot {slot} to a different node while I still hold keys for this hash slot."
                ));
            }
            let was_importing = st.importing.remove(&slot).is_some();
            st.migrating.remove(&slot);
            st.slots[slot as usize] = Some(target.clone());
            if target == self.my_id && was_importing {
                let max_epoch = st.nodes.values().map(|n| n.config_epoch).max().unwrap_or(0);
                let mine = st.nodes.get(&self.my_id).map_or(0, |n| n.config_epoch);
                if mine == 0 || mine != max_epoch {
                    st.current_epoch += 1;
                    let e = st.current_epoch;
                    if let Some(me) = st.nodes.get_mut(&self.my_id) {
                        me.config_epoch = e;
                    }
                }
            }
            drop(st);
            self.mark_dirty();
            self.save_config();
            let bitmap = {
                let st = self.state.lock().unwrap();
                let epoch = st.nodes.get(&target).map_or(0, |n| n.config_epoch);
                (st.slot_bitmap(&target), epoch, st.current_epoch)
            };
            let msg = build_update(
                &self.my_id,
                bitmap.2,
                bitmap.2,
                &target,
                bitmap.1,
                &bitmap.0,
            );
            self.broadcast(|_| msg.clone());
            return Reply::Status("OK");
        }
        Reply::err("ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP")
    }

    fn meet(self: &Arc<Self>, args: &[Vec<u8>]) -> Reply {
        let ip = String::from_utf8_lossy(&args[0]).to_string();
        if ip.is_empty() {
            return Reply::err("ERR Invalid node address specified");
        }
        let port = match parse_int(&args[1]) {
            Ok(p) if (1..=65535).contains(&p) => p as u16,
            _ => return Reply::err("ERR Invalid node address specified"),
        };
        let cport = if args.len() == 3 {
            match parse_int(&args[2]) {
                Ok(p) if (1..=65535).contains(&p) => p as u16,
                _ => return Reply::err("ERR Invalid node address specified"),
            }
        } else {
            port.saturating_add(10000)
        };
        {
            let st = self.state.lock().unwrap();
            if let Some(existing) = st
                .nodes
                .values()
                .find(|n| n.id != self.my_id && n.ip == ip && n.port == port)
            {
                let node = existing.clone();
                drop(st);
                self.ensure_link(&node, true);
                return Reply::Status("OK");
            }
        }
        let id = self.next_local_id();
        let node = Node {
            id: id.clone(),
            ip,
            port,
            cport,
            flags: NODE_HANDSHAKE | NODE_MASTER,
            master_id: None,
            ping_sent: 0,
            pong_received: 0,
            last_ping_sent: 0,
            config_epoch: 0,
            link_state: "disconnected".into(),
            last_seen: now_ms(),
            fail_time: 0,
            hostname: None,
        };
        {
            let mut st = self.state.lock().unwrap();
            st.nodes.insert(id.clone(), node.clone());
        }
        self.mark_dirty();
        self.ensure_link(&node, true);
        Reply::Status("OK")
    }

    fn forget(self: &Arc<Self>, args: &[Vec<u8>]) -> Reply {
        let id = String::from_utf8_lossy(&args[0]).to_string();
        if id == self.my_id {
            return Reply::err("ERR I tried hard but I can't forget myself...");
        }
        let mut st = self.state.lock().unwrap();
        if !st.nodes.contains_key(&id) {
            return Reply::Error(format!("ERR Unknown node {id}"));
        }
        if !st.slots_for(&id).is_empty() {
            return Reply::err("ERR Can't forget a node that has assigned slots");
        }
        st.nodes.remove(&id);
        st.migrating.retain(|_, v| v != &id);
        st.importing.retain(|_, v| v != &id);
        drop(st);
        self.links.lock().unwrap().remove(&id);
        self.mark_dirty();
        self.save_config();
        Reply::Status("OK")
    }

    fn replicate(self: &Arc<Self>, args: &[Vec<u8>]) -> Reply {
        let id = String::from_utf8_lossy(&args[0]).to_string();
        if id == self.my_id {
            return Reply::err("ERR Can't replicate myself");
        }
        let target = {
            let mut st = self.state.lock().unwrap();
            let Some(target) = st.nodes.get(&id).cloned() else {
                return Reply::Error(format!("ERR Unknown node {id}"));
            };
            if !target.is_master() {
                return Reply::err("ERR I can only replicate a master, not a replica.");
            }
            if !st.slots_for(&self.my_id).is_empty() {
                return Reply::err(
                    "ERR To set a master the node must be empty and without assigned slots.",
                );
            }
            if let Some(me) = st.nodes.get_mut(&self.my_id) {
                me.flags &= !NODE_MASTER;
                me.flags |= NODE_SLAVE | NODE_MYSELF;
                me.master_id = Some(id.clone());
            }
            target
        };
        self.mark_dirty();
        self.save_config();
        self.replica.store(true, Ordering::Release);
        *self.master_addr.lock().unwrap() = Some((target.ip.clone(), target.port));
        let engine = self.engine.clone();
        let host = target.ip.clone();
        let port = target.port;
        let client_port = self.client_port;
        let _ = thread::Builder::new()
            .name("cluster-follow".into())
            .spawn(move || {
                if let Err(e) = engine.follow_addr_with_port(&host, port, client_port) {
                    eprintln!("replication setup failed: {e}");
                }
            });
        Reply::Status("OK")
    }

    fn reset(self: &Arc<Self>, args: &[Vec<u8>]) -> Reply {
        if args.len() > 1 {
            return Reply::err("ERR syntax error");
        }
        let hard = if args.len() == 1 {
            if args[0].eq_ignore_ascii_case(b"HARD") {
                true
            } else if args[0].eq_ignore_ascii_case(b"SOFT") {
                false
            } else {
                return Reply::err("ERR syntax error");
            }
        } else {
            false
        };
        let was_slave;
        let (keep_epoch, keep_vote, keep_config, old_id) = {
            let st = self.state.lock().unwrap();
            let me = st.nodes.get(&self.my_id);
            was_slave = me.is_some_and(|n| n.is_slave());
            (
                st.current_epoch,
                st.last_vote_epoch,
                me.map_or(0, |n| n.config_epoch),
                self.my_id.clone(),
            )
        };
        if !was_slave && !self.engine.all_keys().is_empty() {
            return Reply::err(
                "ERR CLUSTER RESET can't be called with master nodes containing keys",
            );
        }
        self.engine.stop_replication();
        self.replica.store(false, Ordering::Release);
        *self.master_addr.lock().unwrap() = None;
        if was_slave {
            let mut conn = self.engine.connect(0);
            let _ = conn.execute(
                0,
                vec![rr_commands::Op {
                    name: "FLUSHALL".into(),
                    args: vec![],
                }],
                false,
            );
        }
        let mut st = self.state.lock().unwrap();
        let id = if hard { self.next_local_id() } else { old_id };
        st.nodes.clear();
        st.slots.iter_mut().for_each(|s| *s = None);
        st.migrating.clear();
        st.importing.clear();
        if hard {
            st.current_epoch = 0;
            st.last_vote_epoch = 0;
        } else {
            st.current_epoch = keep_epoch;
            st.last_vote_epoch = keep_vote;
        }
        st.failover = None;
        let ip = self
            .announce_ip
            .clone()
            .unwrap_or_else(|| "127.0.0.1".into());
        st.nodes.insert(
            id.clone(),
            Node {
                id,
                ip,
                port: self.announce_port,
                cport: self.announce_bus_port,
                flags: NODE_MASTER | NODE_MYSELF,
                master_id: None,
                ping_sent: 0,
                pong_received: 0,
                last_ping_sent: 0,
                config_epoch: if hard { 0 } else { keep_config },
                link_state: "connected".into(),
                last_seen: now_ms(),
                fail_time: 0,
                hostname: self.hostname.clone(),
            },
        );
        drop(st);
        self.mark_dirty();
        self.save_config();
        Reply::Status("OK")
    }

    fn failover_cmd(self: &Arc<Self>, args: &[Vec<u8>]) -> Reply {
        if args.len() > 1 {
            return Reply::err("ERR syntax error");
        }
        let mode = if args.len() == 1 {
            if args[0].eq_ignore_ascii_case(b"FORCE") {
                1
            } else if args[0].eq_ignore_ascii_case(b"TAKEOVER") {
                2
            } else {
                return Reply::err("ERR syntax error");
            }
        } else {
            0
        };
        let is_slave;
        {
            let st = self.state.lock().unwrap();
            is_slave = st.nodes.get(&self.my_id).is_some_and(|n| n.is_slave());
        }
        if !is_slave {
            return Reply::err("ERR You should send CLUSTER FAILOVER to a replica");
        }
        if mode == 2 {
            let epoch = self.state.lock().unwrap().current_epoch + 1;
            self.promote(epoch);
            return Reply::Status("OK");
        }
        let sends = {
            let mut st = self.state.lock().unwrap();
            let epoch = st.current_epoch + 1;
            st.current_epoch = epoch;
            st.failover = Some(Failover {
                epoch,
                started: now_ms(),
                votes: HashSet::new(),
            });
            let me_epoch = st.nodes.get(&self.my_id).map_or(0, |n| n.config_epoch);
            let masters: Vec<String> = st
                .nodes
                .iter()
                .filter(|(id, n)| *id != &self.my_id && n.is_master())
                .map(|(id, _)| id.clone())
                .collect();
            masters
                .into_iter()
                .map(|m| {
                    (
                        m,
                        build_auth(TYPE_FAILOVER_AUTH_REQUEST, &self.my_id, epoch, me_epoch),
                    )
                })
                .collect::<Vec<_>>()
        };
        for (id, msg) in sends {
            self.send_raw(&id, &msg);
        }
        self.mark_dirty();
        Reply::Status("OK")
    }
}

pub(super) fn flags_string(st: &State, n: &Node) -> String {
    let mut parts = vec![];
    if n.flags & NODE_MYSELF != 0 {
        parts.push("myself");
    }
    if n.is_master() {
        parts.push("master");
    } else {
        parts.push("slave");
    }
    if n.flags & NODE_FAIL != 0 {
        parts.push("fail");
    }
    if n.flags & NODE_PFAIL != 0 {
        parts.push("fail?");
    }
    if n.flags & NODE_HANDSHAKE != 0 {
        parts.push("handshake");
    }
    if n.flags & NODE_NOADDR != 0 {
        parts.push("noaddr");
    }
    if n.flags & NODE_NOFAILOVER != 0 {
        parts.push("nofailover");
    }
    let _ = st;
    parts.join(",")
}

fn help_lines() -> Vec<Reply> {
    const LINES: &[&str] = &[
        "CLUSTER <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "COUNTKEYSINSLOT <slot>",
        "    Return the number of keys in <slot>.",
        "GETKEYSINSLOT <slot> <count>",
        "    Return key names stored by current node in a slot.",
        "INFO",
        "    Return information about the cluster.",
        "KEYSLOT <key>",
        "    Return the hash slot for <key>.",
        "MYID",
        "    Return the node id.",
        "MYSHARDID",
        "    Return the node's shard id.",
        "NODES",
        "    Return cluster configuration seen by node. Output format:",
        "    <id> <ip:port@bus-port[,hostname]> <flags> <master> <pings> <pongs> <epoch> <link> <slot> ...",
        "REPLICAS <node-id>",
        "    Return <node-id> replicas.",
        "SLOTS",
        "    Return information about slots range mappings. Each range is made of:",
        "    start, end, master and replicas IP addresses, ports and ids",
        "SHARDS",
        "    Return information about slot range mappings and the nodes associated with them.",
        "ADDSLOTS <slot> [<slot> ...]",
        "    Assign slots to current node.",
        "ADDSLOTSRANGE <start slot> <end slot> [<start slot> <end slot> ...]",
        "    Assign slots which are between <start-slot> and <end-slot> to current node.",
        "BUMPEPOCH",
        "    Advance the cluster config epoch.",
        "COUNT-FAILURE-REPORTS <node-id>",
        "    Return number of failure reports for <node-id>.",
        "DELSLOTS <slot> [<slot> ...]",
        "    Delete slots information from current node.",
        "DELSLOTSRANGE <start slot> <end slot> [<start slot> <end slot> ...]",
        "    Delete slots information which are between <start-slot> and <end-slot> from current node.",
        "FAILOVER [FORCE|TAKEOVER]",
        "    Promote current replica node to being a master.",
        "FORGET <node-id>",
        "    Remove a node from the cluster.",
        "FLUSHSLOTS",
        "    Delete current node own slots information.",
        "MEET <ip> <port> [<bus-port>]",
        "    Connect nodes into a working cluster.",
        "REPLICATE <node-id>",
        "    Configure current node as replica to <node-id>.",
        "RESET [HARD|SOFT]",
        "    Reset current node (default: soft).",
        "SET-CONFIG-EPOCH <epoch>",
        "    Set config epoch of current node.",
        "SETSLOT <slot> (IMPORTING <node-id>|MIGRATING <node-id>|STABLE|NODE <node-id>)",
        "    Set slot state.",
        "SAVECONFIG",
        "    Force saving cluster configuration on disk.",
        "LINKS",
        "    Return information about all network links between this node and its peers.",
        "HELP",
        "    Print this help.",
    ];
    LINES
        .iter()
        .map(|s| Reply::Simple((*s).to_string()))
        .collect()
}
