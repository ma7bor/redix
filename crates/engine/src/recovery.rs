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
        if let Some(p) = rdb
            && p.try_exists()?
        {
            engine.restore(&fs::read(p)?)?;
        }
        if let Some(p) = aof_path {
            engine.set_loading(true);
            let loaded = Self::load_aof(&mut engine, p);
            engine.set_loading(false);
            let log = loaded?;
            let state = Arc::get_mut(&mut engine).expect("unpublished engine");
            state.journal = log;
            state.aof = true;
            engine.refresh_fast_blocked();
        }
        Ok(engine)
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
        *self.extras.lock().unwrap() = decoded.extras;
        let mut guards: Vec<_> = self.shards.iter().map(|s| s.write().unwrap()).collect();
        for (guard, state) in guards.iter_mut().zip(stores) {
            **guard = state;
        }
        drop(guards);
        self.recompute_used();
        self.clear_access();
        Ok(())
    }
    fn cut(&self, subscribe: bool) -> (Snapshot, Option<(Subscription, String, u64)>) {
        let at = self.snapshot_cutoff();
        let guards: Vec<_> = self.shards.iter().map(|s| s.read().unwrap()).collect();
        let images = guards.iter().map(|guard| guard.image()).collect();
        drop(guards);
        let sub = subscribe.then(|| {
            self.mark_feed_active();
            self.feed.subscribe_full()
        });
        (
            Snapshot {
                at,
                images,
                functions: self.scripts.library_codes(),
                extras: self.extras.lock().unwrap().clone(),
            },
            sub,
        )
    }
    pub fn save(&self, path: &Path) -> io::Result<()> {
        self.cut(false).0.save(path)
    }
    pub fn synchronize(&self, socket: TcpStream) -> io::Result<()> {
        let (image, sub) = self.cut(true);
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
        if let Some(flag) = self.upstream_stop.lock().unwrap().take() {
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
        if self.journal.is_some() {
            return Err(io::Error::other("replica needs a fresh memory-only store"));
        }
        self.stop_replication();
        let (image, mut input) = rr_replication::connect_addr_port(host, port, listener_port)?;
        self.restore(&image)?;
        drop(image);
        let engine = self.clone();
        let host = host.to_string();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        *self.upstream_stop.lock().unwrap() = Some(stop.clone());
        thread::Builder::new()
            .name("upstream".into())
            .spawn(move || {
                loop {
                    if stop.load(std::sync::atomic::Ordering::Acquire) {
                        return;
                    }
                    if let Err(e) = input.consume(|batch| engine.apply_frames(batch)) {
                        eprintln!("replication interrupted: {e}")
                    }
                    if stop.load(std::sync::atomic::Ordering::Acquire) {
                        return;
                    }
                    loop {
                        thread::sleep(Duration::from_millis(500));
                        if stop.load(std::sync::atomic::Ordering::Acquire) {
                            return;
                        }
                        if let Ok((image, r)) =
                            rr_replication::connect_addr_port(&host, port, listener_port)
                            && engine.restore(&image).is_ok()
                        {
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
