use super::*;

impl Engine {
    pub fn run_with(
        &self,
        user: &str,
        db: u8,
        f: impl FnOnce(&mut dyn rr_commands::Dataset, i64) -> Reply,
    ) -> Reply {
        let n = self.shards.len();
        let clock_view = self.clock_view();
        if clock_view.bounded && !clock_view.trusted && !clock_view.loading {
            return Reply::Error(rr_kernel::ClockError::Untrusted(clock_view.state).to_string());
        }
        let mut guards: BTreeMap<usize, RwLockWriteGuard<'_, Store>> = BTreeMap::new();
        for (i, shard) in self.shards.iter().enumerate() {
            guards.insert(i, shard.write().unwrap());
        }
        let t = clock_view.now();
        if clock_view.trusted {
            for guard in guards.values_mut() {
                let removed = guard.sweep(t);
                self.account_swept(removed);
            }
        }
        let (reply, changes) = {
            let mut view = Overlay {
                db,
                now: t,
                now_latest: clock_view.latest(),
                bounded: clock_view.bounded,
                clock_trusted: clock_view.trusted,
                clock_state: clock_view.state,
                loading: clock_view.loading,
                base: Base::Reserved(&guards, n),
                changes: Changes::new(),
                writes: 0,
                current_prop: 3,
                write_props: HashMap::new(),
                script_cmd: String::new(),
                engine: self,
                repl_woff: self.feed.offset(),
                aof_woff: self.journal.as_ref().map_or(0, |j| j.written()),
                user: user.to_string(),
                acl_prechecked: false,
            };
            let reply = f(&mut view, t);
            (reply, view.changes)
        };
        if changes.is_empty() {
            return reply;
        }
        if let Err(e) = self.commit_gate() {
            return e;
        }
        let frame: Option<Arc<[u8]>> = if self.feed.active() || (self.aof && self.journal.is_some())
        {
            Some(Arc::from(rr_persistence::aof::encode(&changes)))
        } else {
            None
        };
        let submission = if let Some(j) = &self.journal {
            let submitted = if self.aof {
                j.submit_raw(frame.clone().expect("AOF frame"))
            } else {
                j.submit(&changes)
            };
            match submitted {
                Ok(s) => Some(s),
                Err(_) => return Reply::err("MISCONF journal admission failed"),
            }
        } else {
            None
        };
        if self.feed.active() {
            self.feed.publish(frame.expect("replication frame"));
        }
        let mut groups = BTreeMap::<usize, Changes>::new();
        for (k, v) in changes {
            groups.entry(owner(&k, n)).or_default().insert(k, v);
        }
        let id = TxId {
            epoch: 0,
            serial: 1,
            home: Owner(0),
        };
        let participants: Vec<Owner> = (0..n).map(|i| Owner(i as u16)).collect();
        let mut install = Production::new(id, &participants).unwrap();
        for (&i, batch) in &mut groups {
            if let Some(guard) = guards.get_mut(&i) {
                if clock_view.trusted {
                    let removed = guard.sweep(t);
                    self.account_swept(removed);
                }
                for (k, v) in batch.drain() {
                    if self.memory_enabled() {
                        self.account_replace(&k, guard.raw_get(&k), v.as_ref());
                    }
                    guard.replace(k, v);
                }
            }
            install.installed(id, Owner(i as u16)).unwrap();
        }
        for i in 0..n {
            if !groups.contains_key(&i) {
                install.installed(id, Owner(i as u16)).unwrap();
            }
        }
        let permit = install.finish().unwrap();
        assert_eq!(permit.transaction(), id);
        drop(guards);
        if let Some(submission) = submission
            && submission.ack.recv().is_err()
        {
            std::process::abort()
        }
        self.notify_change();
        reply
    }
}
