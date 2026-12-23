use super::*;
use rr_persistence::rdb::{Snapshot, decode};
use rr_replication::{Feed, Subscription};
use std::sync::Arc;
use std::{fs, net::TcpStream, path::PathBuf, thread, time::Duration};
impl Engine {
    pub fn load(
        n: usize,
        journal: Option<&Path>,
        aof_path: Option<&Path>,
        rdb: Option<&Path>,
    ) -> io::Result<Arc<Self>> {
        Self::load_with_clock(n, journal, aof_path, rdb, rr_kernel::TrueTime::disabled())
    }
    pub fn load_with_clock(
        n: usize,
        journal: Option<&Path>,
        aof_path: Option<&Path>,
        rdb: Option<&Path>,
        clock: std::sync::Arc<rr_kernel::TrueTime>,
    ) -> io::Result<Arc<Self>> {
        if [journal, aof_path, rdb].iter().flatten().count() > 1 {
            return Err(io::Error::other("choose one recovery source"));
        }
        let mut engine = Self::open_with_clock(n, journal, clock)?;
        engine.sync_locks_from_store();
        if let Some(p) = rdb
            && p.try_exists()?
        {
            engine.restore(&fs::read(p)?)?;
        }
        if let Some(p) = aof_path {
            engine.set_loading(true);
            let loaded = Self::load_aof(&mut engine, p);
            engine.set_loading(false);
            let log = loaded?.ok_or_else(|| io::Error::other("missing writable AOF segment"))?;
            engine
                .journal
                .set(log)
                .map_err(|_| io::Error::other("journal already open"))?;
            engine.refresh_fast_blocked();
            engine.sync_locks_from_store();
        }
        for shard in &engine.shards {
            shard.write_guard().reset_changes();
        }
        Ok(engine)
    }

    /// Publish the writer at the same shard-ordered cut as the initial RDB image.
    /// A pre-existing file must be loaded at startup, never silently replaced.
    pub fn enable_aof(&self, path: &Path) -> io::Result<()> {
        // Global lock order: `self.locks` before `self.shards[0..n]`.
        let locks_guard = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        let guards: Vec<_> = self.shards.iter().map(|s| s.write_guard()).collect();
        if self.aof_enabled() {
            return Ok(());
        }
        if self.native_journal || self.is_replica() {
            return Err(io::Error::other("incompatible recovery mode"));
        }
        let image = Snapshot {
            at: self.snapshot_cutoff(),
            images: guards.iter().map(|g| g.image()).collect(),
            functions: self.scripts.library_codes(),
            extras: self.extras_with_locks_locked(&locks_guard),
        };
        let log = FileJournal::create_aof(path, &image.encode())?;
        self.journal
            .set(log)
            .map_err(|_| io::Error::other("journal already open"))?;
        self.refresh_fast_blocked();
        drop(guards);
        drop(locks_guard);
        Ok(())
    }
    fn load_aof(engine: &mut Arc<Self>, p: &Path) -> io::Result<Option<FileJournal>> {
        let manifest = if p.is_dir() {
            let mut found = None;
            for e in fs::read_dir(p)? {
                let e = e?;
                if e.file_name().to_string_lossy().ends_with(".manifest") {
                    found = Some(e.path());
                    break;
                }
            }
            found
        } else if p.to_string_lossy().ends_with(".manifest") {
            Some(p.to_path_buf())
        } else {
            None
        };
        let Some(manifest) = manifest else {
            let log = Self::open_single_aof(engine, p)?;
            return Ok(Some(log));
        };
        let dir = manifest.parent().unwrap_or(Path::new("."));
        let text = fs::read_to_string(&manifest)?;
        let mut entries: Vec<(u64, u8, PathBuf)> = vec![];
        for line in text.lines() {
            let toks: Vec<&str> = line.split_whitespace().collect();
            if toks.len() < 6 || toks[0] != "file" {
                continue;
            }
            let name = toks[1];
            let mut seq = 0u64;
            let mut ty = b'?';
            let mut i = 2;
            while i + 1 < toks.len() {
                match toks[i] {
                    "seq" => seq = toks[i + 1].parse().unwrap_or(0),
                    "type" => ty = toks[i + 1].as_bytes().first().copied().unwrap_or(b'?'),
                    _ => {}
                }
                i += 2;
            }
            entries.push((seq, ty, dir.join(name)));
        }
        if entries.is_empty() {
            return Err(io::Error::other("empty AOF manifest"));
        }
        entries.sort_by_key(|(seq, ty, _)| (*seq, *ty));
        let mut last = None;
        for (_, ty, path) in entries {
            if ty == b'b' {
                let bytes = fs::read(&path)?;
                if bytes.starts_with(b"REDIS") {
                    engine.restore(&bytes)?;
                } else {
                    let log = FileJournal::open_aof(&path, |batch| engine.apply_frames(batch))?;
                    drop(log);
                }
            } else if ty == b'i' {
                last = Some(FileJournal::open_aof(&path, |batch| {
                    engine.apply_frames(batch)
                })?);
            }
        }
        Ok(last)
    }
    fn open_single_aof(engine: &Arc<Self>, path: &Path) -> io::Result<FileJournal> {
        if path.try_exists()? {
            let bytes = fs::read(path)?;
            if bytes.starts_with(b"REDIS") {
                let (decoded, used) = rr_persistence::rdb::decode_prefix(&bytes)?;
                engine.restore_decoded(decoded)?;
                return FileJournal::open_aof_from(path, used as u64, |batch| {
                    engine.apply_frames(batch)
                });
            }
        }
        FileJournal::open_aof(path, |batch| engine.apply_frames(batch))
    }
    fn apply_frames(self: &Arc<Self>, batch: Vec<rr_kernel::Args>) -> io::Result<()> {
        let ops = batch
            .into_iter()
            .map(Op::parse)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| io::Error::other("invalid effect"))?;
        let previous = self.loading.load(std::sync::atomic::Ordering::Acquire);
        if !previous {
            self.set_loading(true);
        }
        let result = self.connect(0).execute(0, ops, true);
        if !previous {
            self.set_loading(false);
        }
        self.sync_locks_from_store();
        match result {
            Reply::Array(replies) => {
                if let Some(e) = replies.iter().find_map(|r| match r {
                    Reply::Error(e) => Some(e),
                    _ => None,
                }) {
                    Err(io::Error::other(format!(
                        "effect could not be applied: {e}"
                    )))
                } else {
                    Ok(())
                }
            }
            Reply::Error(e) => Err(io::Error::other(format!(
                "effect could not be applied: {e}"
            ))),
            _ => Err(io::Error::other("effect could not be applied")),
        }
    }
    fn restore(&self, bytes: &[u8]) -> io::Result<()> {
        self.restore_decoded(decode(bytes)?)
    }
    fn restore_decoded(&self, decoded: rr_persistence::rdb::Decoded) -> io::Result<()> {
        let n = self.shards.len();
        let mut stores: Vec<Store> = (0..n).map(|_| Store::default()).collect();
        let sample = self.clock.sample();
        let keep_deadlines = self.clock.enabled() && !sample.trusted();
        let t = sample.earliest_ms();
        for (k, v) in decoded.entries {
            let has_deadline = v.deadline.is_some() || !v.field_ttls.is_empty();
            if (keep_deadlines && has_deadline) || v.alive(t) {
                stores[owner(&k, n)].replace(k, Some(v));
            }
        }
        self.scripts.flush_libraries();
        for code in &decoded.functions {
            self.scripts
                .restore_library(code, false)
                .map_err(|_| io::Error::other("invalid function library in RDB"))?;
        }
        self.restore_extras(&decoded.extras);
        let mut guards: Vec<_> = self.shards.iter().map(|s| s.write_guard()).collect();
        self.saved_changes
            .store(0, std::sync::atomic::Ordering::Release);
        for (guard, mut state) in guards.iter_mut().zip(stores) {
            state.reset_changes();
            **guard = state;
        }
        drop(guards);
        self.recompute_used();
        self.clear_access();
        self.sync_locks_from_store();
        Ok(())
    }
    fn cut(&self, subscribe: bool) -> (Snapshot, Option<(Subscription, String, u64)>, u64) {
        let at = self.snapshot_cutoff();
        // Global lock order: `self.locks` before `self.shards[0..n]`.
        let locks_guard = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        let guards: Vec<_> = self.shards.iter().map(|s| s.read_guard()).collect();
        let images = guards.iter().map(|guard| guard.image()).collect();
        let changes = guards.iter().map(|g| g.changes()).sum();
        let sub = subscribe.then(|| {
            let sub = self.feed.subscribe_full();
            self.mark_feed_active();
            sub
        });
        let extras = self.extras_with_locks_locked(&locks_guard);
        drop(guards);
        drop(locks_guard);
        (
            Snapshot {
                at,
                images,
                functions: self.scripts.library_codes(),
                extras,
            },
            sub,
            changes,
        )
    }
    pub fn save(&self, path: &Path) -> io::Result<()> {
        let (image, _, changes) = self.cut(false);
        image.save(path)?;
        self.saved_changes
            .fetch_max(changes, std::sync::atomic::Ordering::Release);
        Ok(())
    }
    pub fn unsaved_changes(&self) -> u64 {
        let total: u64 = self.shards.iter().map(|s| s.read_guard().changes()).sum();
        total.saturating_sub(
            self.saved_changes
                .load(std::sync::atomic::Ordering::Acquire),
        )
    }
    pub fn synchronize(&self, socket: TcpStream) -> io::Result<()> {
        let (image, sub, _) = self.cut(true);
        let (sub, replid, offset) = sub.unwrap();
        sub.stream_full(socket, &replid, offset, &image.encode())
    }
    pub fn psync(&self, socket: TcpStream, replid: &[u8], offset: i64) -> io::Result<()> {
        self.mark_feed_active();
        if offset >= 0
            && let Ok(id) = std::str::from_utf8(replid)
            && let Some((sub, missed)) = self.feed.subscribe_from(id, offset as u64)
        {
            return sub.stream_partial(socket, &missed);
        }
        self.synchronize(socket)
    }
    pub fn follow(self: &Arc<Self>, port: u16) -> io::Result<()> {
        self.follow_addr("127.0.0.1", port)
    }
    pub fn stop_replication(&self) {
        if let Some(flag) = self
            .upstream_stop
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            flag.store(true, std::sync::atomic::Ordering::Release);
        }
    }
    pub fn follow_addr(self: &Arc<Self>, host: &str, port: u16) -> io::Result<()> {
        self.follow_addr_with_port(host, port, 0)
    }
    pub fn follow_addr_with_port(
        self: &Arc<Self>,
        host: &str,
        port: u16,
        listener_port: u16,
    ) -> io::Result<()> {
        if self.journal.get().is_some() {
            return Err(io::Error::other("replica needs a fresh memory-only store"));
        }
        self.stop_replication();
        let (image, mut input) = rr_replication::connect_addr_port(host, port, listener_port)?;
        self.restore(&image)?;
        self.upstream_offset
            .store(input.offset(), std::sync::atomic::Ordering::Release);
        self.upstream_connected
            .store(true, std::sync::atomic::Ordering::Release);
        drop(image);
        let engine = self.clone();
        let host = host.to_string();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        *self.upstream_stop.lock().unwrap_or_else(|e| e.into_inner()) = Some(stop.clone());
        thread::Builder::new()
            .name("upstream".into())
            .spawn(move || {
                loop {
                    if stop.load(std::sync::atomic::Ordering::Acquire) {
                        return;
                    }
                    if let Err(e) = input.consume_with_offset(
                        |batch| engine.apply_frames(batch),
                        |n| {
                            engine
                                .upstream_offset
                                .store(n, std::sync::atomic::Ordering::Release)
                        },
                    ) {
                        eprintln!("replication interrupted: {e}")
                    }
                    if stop.load(std::sync::atomic::Ordering::Acquire) {
                        return;
                    }
                    engine
                        .upstream_connected
                        .store(false, std::sync::atomic::Ordering::Release);
                    loop {
                        thread::sleep(Duration::from_millis(500));
                        if stop.load(std::sync::atomic::Ordering::Acquire) {
                            return;
                        }
                        if let Ok((image, r)) =
                            rr_replication::connect_addr_port(&host, port, listener_port)
                            && engine.restore(&image).is_ok()
                        {
                            engine
                                .upstream_offset
                                .store(r.offset(), std::sync::atomic::Ordering::Release);
                            engine
                                .upstream_connected
                                .store(true, std::sync::atomic::Ordering::Release);
                            input = r;
                            break;
                        }
                    }
                }
            })?;
        Ok(())
    }
    pub fn replication_replid(&self) -> String {
        self.feed.replid()
    }
}
pub(super) fn feed() -> io::Result<Feed> {
    Feed::start()
}
