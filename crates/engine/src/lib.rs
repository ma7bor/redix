//! Orders owner reservations and publishes one set of effects per request.
mod acl;
mod clock;
mod fast;
mod locks;
mod memory;
mod overlay;
mod pubsub;
mod recovery;
mod run;
mod script;
mod shard;
mod wait;
pub use acl::Acl;
pub use fast::{FastRead, FastReadCold, READ_BLOCK, SharedBulk, WRITE_BLOCK};
pub use memory::{MemoryPolicy, human_bytes, parse_memory_bytes};
use overlay::{Base, Changes, Overlay};
pub use pubsub::{PubSub, PushSink};
use rr_commands::{Op, WRONGTYPE};
use rr_kernel::{Owner, Reply, TrueTime, TxId};
use rr_keyspace::{Entry, Id, Store, Watch};
use rr_persistence::FileJournal;
use rr_transactions::{Installation as Production, Installation};
pub use script::ScriptHub;
use shard::Shard;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    io,
    path::Path,
    sync::{Arc, RwLockWriteGuard},
};
#[inline(always)]
fn owner_hash(hash: u64, n: usize) -> usize {
    let index = hash as usize;
    if n.is_power_of_two() {
        index & (n - 1)
    } else {
        index % n
    }
}
fn owner_parts(db: u8, key: &[u8], n: usize) -> usize {
    owner_hash(rr_kernel::key_hash(db, key), n)
}
fn owner(id: &Id, n: usize) -> usize {
    owner_parts(id.0, &id.1, n)
}
type KeyspaceHook = (fn(u8, &[u8], &str), fn() -> bool);
#[repr(C, align(64))]
struct HotEngineFlags {
    fast_blocked: std::sync::atomic::AtomicU8,
    blockers: std::sync::atomic::AtomicUsize,
}
pub struct Engine {
    hot: HotEngineFlags,
    shards: Box<[Shard]>,
    journal: std::sync::OnceLock<FileJournal>,
    native_journal: bool,
    feed: rr_replication::Feed,
    replica: Arc<std::sync::atomic::AtomicBool>,
    pubsub: Arc<PubSub>,
    shard_pubsub: Arc<PubSub>,
    acl: Arc<Acl>,
    scripts: Arc<ScriptHub>,
    extras: std::sync::Mutex<Vec<Vec<u8>>>,
    upstream_offset: std::sync::atomic::AtomicU64,
    saved_changes: std::sync::atomic::AtomicU64,
    upstream_connected: std::sync::atomic::AtomicBool,
    upstream_stop: std::sync::Mutex<Option<Arc<std::sync::atomic::AtomicBool>>>,
    notify: Arc<(std::sync::Mutex<u64>, std::sync::Condvar)>,
    pub(crate) clock: Arc<TrueTime>,
    pub(crate) locks: std::sync::Mutex<locks::LockTable>,
    pub(crate) loading: std::sync::atomic::AtomicBool,
    compat: std::sync::atomic::AtomicU8,
    maxmemory: std::sync::atomic::AtomicU64,
    maxmemory_policy: std::sync::atomic::AtomicU8,
    used: std::sync::atomic::AtomicU64,
    fast_modules: std::sync::atomic::AtomicBool,
    lua_time_limit_ms: std::sync::atomic::AtomicU64,
    keyspace_hook: std::sync::OnceLock<KeyspaceHook>,
    access: std::sync::Mutex<memory::AccessState>,
}
pub struct Connection {
    engine: Arc<Engine>,
    hash_seed: u64,
    watched: BTreeMap<Id, Watch>,
    client: u64,
    serial: u64,
    repl_woff: u64,
    aof_woff: u64,
}
impl Engine {
    pub fn open(n: usize, path: Option<&Path>) -> io::Result<Arc<Self>> {
        Self::open_with_clock(n, path, TrueTime::disabled())
    }
    pub fn open_with_clock(
        n: usize,
        path: Option<&Path>,
        clock: Arc<TrueTime>,
    ) -> io::Result<Arc<Self>> {
        assert!((1..=64).contains(&n));
        let shards: Box<[Shard]> = (0..n)
            .map(|_| Shard::new(Store::default()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let journal = path
            .map(|p| {
                FileJournal::open(p, |batch: Changes| {
                    for (k, v) in batch {
                        shards[owner(&k, n)].write_guard().replace(k, v);
                    }
                })
            })
            .transpose()?;
        let feed = recovery::feed()?;
        let mut fast_bits = 0u8;
        if clock.enabled() {
            fast_bits |= fast::READ_BLOCK;
        }
        if journal.is_some() || feed.active() {
            fast_bits |= fast::WRITE_BLOCK;
        }
        Ok(Arc::new(Self {
            hot: HotEngineFlags {
                fast_blocked: std::sync::atomic::AtomicU8::new(fast_bits),
                blockers: std::sync::atomic::AtomicUsize::new(0),
            },
            shards,
            native_journal: journal.is_some(),
            journal: journal.map(std::sync::OnceLock::from).unwrap_or_default(),
            feed,
            replica: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            pubsub: Arc::new(PubSub::default()),
            shard_pubsub: Arc::new(PubSub::default()),
            acl: Arc::new(Acl::default()),
            scripts: Arc::new(ScriptHub::default()),
            extras: std::sync::Mutex::new(Vec::new()),
            upstream_offset: Default::default(),
            saved_changes: Default::default(),
            upstream_connected: Default::default(),
            upstream_stop: std::sync::Mutex::new(None),
            notify: Arc::new((std::sync::Mutex::new(0), std::sync::Condvar::new())),
            clock,
            locks: std::sync::Mutex::new(locks::LockTable::default()),
            loading: std::sync::atomic::AtomicBool::new(false),
            compat: std::sync::atomic::AtomicU8::new(rr_kernel::RedisCompat::V7_4_7 as u8),
            maxmemory: std::sync::atomic::AtomicU64::new(0),
            maxmemory_policy: std::sync::atomic::AtomicU8::new(
                memory::MemoryPolicy::NoEviction as u8,
            ),
            used: std::sync::atomic::AtomicU64::new(0),
            fast_modules: std::sync::atomic::AtomicBool::new(false),
            lua_time_limit_ms: std::sync::atomic::AtomicU64::new(5000),
            keyspace_hook: std::sync::OnceLock::new(),
            access: std::sync::Mutex::new(memory::AccessState::default()),
        }))
    }
    pub fn connect(self: &Arc<Self>, client: u64) -> Connection {
        Connection {
            engine: self.clone(),
            hash_seed: rr_kernel::key_hash_seed(),
            watched: BTreeMap::new(),
            client,
            serial: 0,
            repl_woff: 0,
            aof_woff: 0,
        }
    }
    pub fn shard_pubsub(&self) -> &Arc<PubSub> {
        &self.shard_pubsub
    }
    pub fn pubsub(&self) -> &Arc<PubSub> {
        &self.pubsub
    }
    pub fn acl(&self) -> &Arc<Acl> {
        &self.acl
    }
    pub fn scripts(&self) -> &Arc<ScriptHub> {
        &self.scripts
    }
    pub fn aof_enabled(&self) -> bool {
        !self.native_journal && self.journal.get().is_some()
    }
    pub fn set_lua_time_limit(&self, ms: u64) {
        self.lua_time_limit_ms
            .store(ms, std::sync::atomic::Ordering::Release);
    }
    pub fn set_keyspace_hook(&self, hook: fn(u8, &[u8], &str), active: fn() -> bool) {
        let _ = self.keyspace_hook.set((hook, active));
    }
    pub fn lua_time_limit(&self) -> u64 {
        self.lua_time_limit_ms
            .load(std::sync::atomic::Ordering::Acquire)
    }
    pub fn set_compat(&self, compat: rr_kernel::RedisCompat) {
        self.compat
            .store(compat as u8, std::sync::atomic::Ordering::Release);
    }
    pub fn compat(&self) -> rr_kernel::RedisCompat {
        rr_kernel::RedisCompat::from_u8(self.compat.load(std::sync::atomic::Ordering::Acquire))
            .unwrap_or_default()
    }
    pub fn replica_flag(&self) -> Arc<std::sync::atomic::AtomicBool> {
        self.replica.clone()
    }
    pub fn set_replica(&self, value: bool) {
        self.replica
            .store(value, std::sync::atomic::Ordering::Release);
        self.refresh_fast_blocked();
    }
    pub fn is_replica(&self) -> bool {
        self.replica.load(std::sync::atomic::Ordering::Acquire)
    }
    pub fn replica_acks(&self, target: u64) -> usize {
        self.feed.count_acks_at(target, false)
    }
    pub fn aof_replica_acks(&self, target: u64) -> usize {
        self.feed.count_acks_at(target, true)
    }
    pub fn local_aof_synced(&self, target: u64) -> bool {
        self.aof_enabled() && self.journal.get().is_some_and(|j| j.durable(target))
    }
    pub fn request_replica_ack(&self) -> bool {
        self.feed.request_ack()
    }
    pub fn wait_replica_acks(
        &self,
        target: u64,
        required: usize,
        timeout: Option<std::time::Duration>,
    ) -> usize {
        self.feed.wait_acks(target, required, timeout, false)
    }
    pub fn wait_aof_replica_acks(
        &self,
        target: u64,
        required: usize,
        timeout: Option<std::time::Duration>,
    ) -> usize {
        self.feed.wait_acks(target, required, timeout, true)
    }
    pub fn wait_local_aof(&self, target: u64, timeout: Option<std::time::Duration>) -> bool {
        self.aof_enabled()
            && self
                .journal
                .get()
                .is_some_and(|j| j.wait_durable(target, timeout))
    }
    pub fn all_keys(&self) -> Vec<(u8, Vec<u8>)> {
        let view = self.clock_view();
        let t = view.now();
        let raw = view.bounded && !view.trusted;
        let guards: Vec<_> = self.shards.iter().map(|s| s.read_guard()).collect();
        let mut out = Vec::new();
        for guard in guards {
            let iter = if raw {
                guard.raw_keys(None)
            } else {
                guard.keys(None, t)
            };
            out.extend(iter.into_iter().filter(|(db, _)| *db != locks::LEASE_DB));
        }
        out
    }
    pub fn get_entry(&self, db: u8, key: &[u8]) -> Option<Entry> {
        let id = (db, key.to_vec());
        let n = self.shards.len();
        let view = self.clock_view();
        let t = view.now();
        let raw = view.bounded && !view.trusted;
        let guard = self.shards[owner(&id, n)].read_guard();
        if raw {
            guard.raw_get(&id).cloned()
        } else {
            guard.get(&id, t).cloned()
        }
    }
    pub fn key_exists(&self, db: u8, key: &[u8]) -> bool {
        let id = (db, key.to_vec());
        let n = self.shards.len();
        let view = self.clock_view();
        let t = view.now();
        let raw = view.bounded && !view.trusted;
        let guard = self.shards[owner(&id, n)].read_guard();
        if raw {
            guard.raw_get(&id).is_some()
        } else {
            guard.get(&id, t).is_some()
        }
    }
    pub fn replication_offset(&self) -> u64 {
        if self.is_replica() {
            self.upstream_offset
                .load(std::sync::atomic::Ordering::Acquire)
        } else {
            self.feed.offset()
        }
    }
    pub fn upstream_connected(&self) -> bool {
        self.upstream_connected
            .load(std::sync::atomic::Ordering::Acquire)
    }
    pub fn replica_offset(&self, peer: std::net::SocketAddr) -> Option<u64> {
        self.feed.peer_offset(peer)
    }

    pub fn publish_local(&self, channel: &[u8], message: &[u8]) -> i64 {
        self.pubsub.publish(channel, message)
    }
    #[inline(always)]
    pub(crate) fn notify_change_fast(&self) {
        if self.hot.blockers.load(std::sync::atomic::Ordering::Acquire) != 0 {
            self.notify_change();
        }
    }
    fn notify_change(&self) {
        if self.hot.blockers.load(std::sync::atomic::Ordering::Acquire) == 0 {
            return;
        }
        let (lock, cv) = &*self.notify;
        let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
        *g += 1;
        cv.notify_all();
    }
    fn notify_generation(&self) -> u64 {
        let (lock, _) = &*self.notify;
        *lock.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn wait_change(&self, generation: u64, timeout: Option<std::time::Duration>) {
        let (lock, cv) = &*self.notify;
        drop(rr_kernel::wait_until(lock, cv, timeout, |g| {
            *g != generation
        }));
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        self.clear()
    }
}
struct BlockingGuard {
    engine: Arc<Engine>,
}
impl Drop for BlockingGuard {
    fn drop(&mut self) {
        self.engine
            .hot
            .blockers
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}
impl Connection {
    pub fn clear(&mut self) {
        for (k, watch) in std::mem::take(&mut self.watched) {
            drop(watch);
            let n = self.engine.shards.len();
            self.engine.shards[owner(&k, n)].write_guard().prune(&k);
        }
    }
    pub fn watch(&mut self, db: u8, keys: &[Vec<u8>]) {
        let n = self.engine.shards.len();
        let t = self.engine.clock_view().now();
        for key in keys {
            let id = (db, key.clone());
            let watch = self.engine.shards[owner(&id, n)]
                .write()
                .unwrap()
                .watch(id.clone(), t);
            self.watched.entry(id).or_insert(watch);
        }
    }
    pub fn blocking_as(&mut self, user: &str, db: u8, op: &Op) -> Reply {
        match op.name.as_str() {
            "WAIT" => return self.wait_reply(&op.args),
            "WAITAOF" => return self.waitaof_reply(&op.args),
            _ => {}
        }
        let timeout_arg: &[u8] = match op.name.as_str() {
            "BLPOP" | "BRPOP" | "BZPOPMIN" | "BZPOPMAX" => {
                op.args.last().map(Vec::as_slice).unwrap_or(b"")
            }
            "BZMOVE" => op.args.get(3).map(Vec::as_slice).unwrap_or(b""),
            "BLMOVE" | "BLMOVEM" => op.args.get(4).map(Vec::as_slice).unwrap_or(b""),
            "BRPOPLPUSH" => op.args.get(2).map(Vec::as_slice).unwrap_or(b""),
            "BLMPOP" | "BZMPOP" => op.args.first().map(Vec::as_slice).unwrap_or(b""),
            _ => return Reply::err("ERR syntax error"),
        };
        let seconds = match std::str::from_utf8(timeout_arg)
            .ok()
            .and_then(|s| s.parse::<f64>().ok())
        {
            Some(x) if x.is_finite() && x >= 0.0 => x,
            _ => return Reply::err("ERR timeout is not a float or out of range"),
        };
        let deadline = if seconds == 0.0 {
            None
        } else {
            match std::time::Duration::try_from_secs_f64(seconds) {
                Ok(d) => Some(std::time::Instant::now() + d),
                Err(_) => return Reply::err("ERR timeout is not a float or out of range"),
            }
        };
        self.engine
            .hot
            .blockers
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let _blocking_guard = BlockingGuard {
            engine: self.engine.clone(),
        };
        loop {
            let generation = self.engine.notify_generation();
            let next = Op {
                name: op.name.clone(),
                args: op.args.clone(),
            };
            let reply = self.execute_as(user, db, vec![next], false);
            if !matches!(reply, Reply::Abort) || (op.name == "BZMOVE" && op.args[0] == op.args[1]) {
                return reply;
            }
            let remaining = match deadline {
                None => None,
                Some(d) => {
                    let now = std::time::Instant::now();
                    if now >= d {
                        return Reply::Abort;
                    }
                    Some(d - now)
                }
            };
            self.engine.wait_change(generation, remaining);
        }
    }
    pub fn execute(&mut self, db: u8, ops: Vec<Op>, exec: bool) -> Reply {
        self.execute_as("default", db, ops, exec)
    }
    pub fn execute_as(&mut self, user: &str, db: u8, ops: Vec<Op>, exec: bool) -> Reply {
        let r = self.batch_as(user, db, ops, exec, false);
        if exec {
            self.clear()
        }
        r
    }
    pub fn execute_prechecked(&mut self, user: &str, db: u8, ops: Vec<Op>, exec: bool) -> Reply {
        let r = self.batch_as(user, db, ops, exec, true);
        if exec {
            self.clear()
        }
        r
    }
    fn single_view(
        &self,
        base: Base<'_>,
        db: u8,
        user: &str,
        op: &Op,
        acl_prechecked: bool,
        clock_view: clock::ClockView,
    ) -> (Reply, Changes, bool) {
        let t = clock_view.now();
        let mut view = Overlay {
            db,
            now: t,
            now_latest: clock_view.latest(),
            bounded: clock_view.bounded,
            clock_trusted: clock_view.trusted,
            clock_state: clock_view.state,
            loading: clock_view.loading,
            base,
            changes: Changes::new(),
            writes: 0,
            current_prop: 3,
            write_props: HashMap::new(),
            script_cmd: String::new(),
            engine: &self.engine,
            repl_woff: self.repl_woff,
            aof_woff: self.aof_woff,
            user: if acl_prechecked {
                String::new()
            } else {
                user.to_string()
            },
            acl_prechecked,
        };
        let reply = view.apply(op);
        let edited = matches!(view.base, Base::Exclusive(_, true));
        (reply, view.changes, edited)
    }
    fn execute_single(
        &mut self,
        db: u8,
        user: &str,
        mut op: Op,
        idx: usize,
        acl_prechecked: bool,
        clock_view: clock::ClockView,
    ) -> Reply {
        if op.read_only() {
            let guard = self.engine.shards[idx].read_guard();
            if acl_prechecked && !clock_view.bounded && op.name == "GET" && op.args.len() == 1 {
                let key = op.args.pop().unwrap();
                return match guard.get(&(db, key), clock_view.now()) {
                    None => Reply::Null,
                    Some(Entry {
                        data: rr_keyspace::Data::String(value),
                        ..
                    }) => Reply::Bulk(value.to_vec()),
                    Some(_) => Reply::err(WRONGTYPE),
                };
            }
            let base = Base::Local(&guard);
            let (reply, changes, _) =
                self.single_view(base, db, user, &op, acl_prechecked, clock_view);
            debug_assert!(changes.is_empty());
            return reply;
        }
        let mut guard = self.engine.shards[idx].write_guard();
        // A runtime AOF cut may have completed while this operation waited.
        if self.engine.journal.get().is_some() {
            drop(guard);
            return self.batch_as(user, db, vec![op], false, acl_prechecked);
        }
        let s = &mut *guard;
        if clock_view.trusted {
            s.sweep(clock_view.now());
        }
        // Consume both buffers only for unconditional, pre-authorized SET.
        // Journaled writes, replication and bounded clocks retain the full effect path.
        if acl_prechecked
            && !clock_view.bounded
            && op.name == "SET"
            && op.args.len() == 2
            && !self.engine.feed.active()
        {
            let value = op.args.pop().unwrap();
            let key = op.args.pop().unwrap();
            s.replace(
                (db, key),
                Some(Entry::new(rr_keyspace::Data::String(value.into()))),
            );
            self.engine.notify_change();
            return rr_kernel::OK;
        }
        // A replica's first full sync subscribes under every shard's read guard,
        // so it cannot slip in between this check and the change below.
        let base = if self.engine.feed.active() {
            Base::Local(s)
        } else {
            Base::Exclusive(s, false)
        };
        let (reply, changes, edited) =
            self.single_view(base, db, user, &op, acl_prechecked, clock_view);
        let mut published = None;
        if !changes.is_empty() && self.engine.feed.active() {
            let frame = rr_persistence::aof::encode(&changes);
            self.engine.feed.publish(frame);
            published = Some(self.engine.feed.offset());
        }
        let changed = edited || !changes.is_empty();
        for (k, v) in changes {
            s.replace(k, v);
        }
        drop(guard);
        if let Some(offset) = published {
            self.repl_woff = offset;
        }
        if changed {
            self.engine.notify_change();
        }
        reply
    }
    fn batch_as(
        &mut self,
        user: &str,
        db: u8,
        ops: Vec<Op>,
        exec: bool,
        acl_prechecked: bool,
    ) -> Reply {
        if !exec
            && ops.len() == 1
            && let Some(key) = ops[0].single_key()
            && self.engine.journal.get().is_none()
            && !self.engine.memory_enabled()
            && !self
                .engine
                .fast_modules
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            let clock_view = self.engine.clock_view();
            if !(self.engine.clock.commit_wait_enabled() && !clock_view.loading) {
                let idx = owner_parts(db, key, self.engine.shards.len());
                return self.execute_single(
                    db,
                    user,
                    ops.into_iter().next().unwrap(),
                    idx,
                    acl_prechecked,
                    clock_view,
                );
            }
        }
        let engine = self.engine.clone();
        let n = engine.shards.len();
        let mut owners = BTreeSet::new();
        if exec {
            owners.extend(self.watched.keys().map(|k| owner(k, n)))
        }
        for op in &ops {
            if let Some(keys) = op.keys() {
                owners.extend(keys.into_iter().map(|k| owner_parts(db, k, n)))
            } else {
                owners.extend(0..n);
                break;
            }
        }
        if engine.memory_enabled() {
            owners.extend(0..n);
        }
        let clock_view = engine.clock_view();
        let t = clock_view.now();
        let later = clock_view.latest();
        let trusted = clock_view.trusted;
        if exec && clock_view.bounded && !trusted && !clock_view.loading && !self.watched.is_empty()
        {
            let has_gated = self.watched.keys().any(|(db, key)| {
                engine
                    .get_entry(*db, key)
                    .is_some_and(|e| e.deadline.is_some() || e.has_field_ttls())
            });
            if has_gated {
                return Reply::Error(
                    rr_kernel::ClockError::Untrusted(clock_view.state).to_string(),
                );
            }
        }
        let mut guards: BTreeMap<usize, RwLockWriteGuard<'_, Store>> = BTreeMap::new();
        for &i in &owners {
            guards.insert(i, engine.shards[i].write_guard());
        }
        if trusted {
            for guard in guards.values_mut() {
                let removed = guard.sweep(t);
                engine.account_swept(removed);
            }
        }
        if exec && trusted && self.watched.values().any(|w| w.dirty(t)) {
            return Reply::Abort;
        }
        let needs_user = !acl_prechecked
            || ops.iter().any(|op| {
                matches!(
                    op.name.as_str(),
                    "EVAL" | "EVAL_RO" | "EVALSHA" | "EVALSHA_RO" | "FCALL" | "FCALL_RO"
                )
            });
        let (reply, changes, write_props) = {
            let mut view = Overlay {
                db,
                now: t,
                now_latest: later,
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
                engine: &engine,
                repl_woff: self.repl_woff,
                aof_woff: self.aof_woff,
                user: if needs_user {
                    user.to_string()
                } else {
                    String::new()
                },
                acl_prechecked,
            };
            if exec && let Some(err) = ops.iter().find_map(|op| view.gate_error(op)) {
                return err;
            }
            let reply = if exec {
                Reply::Array(ops.iter().map(|x| view.apply(x)).collect())
            } else {
                view.apply(&ops[0])
            };
            (reply, view.changes, view.write_props)
        };
        if changes.is_empty() {
            return reply;
        }
        let keyspace_hook = engine.keyspace_hook.get().filter(|(_, active)| active());
        let (notify_event, notify_keys) = if keyspace_hook.is_some() {
            (
                ops.last()
                    .map(|op| op.name.to_ascii_lowercase())
                    .unwrap_or_default(),
                changes.keys().cloned().collect::<Vec<_>>(),
            )
        } else {
            (String::new(), Vec::new())
        };
        if let Err(e) = engine.commit_gate() {
            return e;
        }
        let all_prop = write_props.values().all(|f| *f == 3);
        let filter_prop = |mask: u8| -> Option<Changes> {
            if all_prop {
                None
            } else {
                Some(
                    changes
                        .iter()
                        .filter(|(k, _)| write_props.get(*k).copied().unwrap_or(3) & mask != 0)
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                )
            }
        };
        let aof_filtered = filter_prop(1);
        let repl_filtered = filter_prop(2);
        let aof_changes = aof_filtered.as_ref().unwrap_or(&changes);
        let repl_changes = repl_filtered.as_ref().unwrap_or(&changes);
        let aof_frame: Option<Arc<[u8]>> = if engine.aof_enabled() && !aof_changes.is_empty() {
            Some(Arc::from(rr_persistence::aof::encode(aof_changes)))
        } else {
            None
        };
        let submission = if let Some(j) = engine.journal.get() {
            let submitted = if engine.aof_enabled() {
                aof_frame.clone().map(|frame| j.submit_raw(frame))
            } else if aof_changes.is_empty() {
                None
            } else {
                Some(j.submit(aof_changes))
            };
            match submitted {
                Some(Ok(s)) => Some(s),
                Some(Err(_)) => return Reply::err("MISCONF journal admission failed"),
                None => None,
            }
        } else {
            None
        };
        let aof_sequence = if engine.aof_enabled() {
            submission.as_ref().map(|submission| submission.sequence)
        } else {
            None
        };
        let mut published = None;
        if engine.feed.active() && !repl_changes.is_empty() {
            if aof_filtered.is_none()
                && repl_filtered.is_none()
                && let Some(shared) = aof_frame.as_ref()
            {
                engine.feed.publish(shared.clone());
            } else {
                let frame = rr_persistence::aof::encode(repl_changes);
                engine.feed.publish(frame);
            }
            published = Some(engine.feed.offset());
        }
        let mut groups = BTreeMap::<usize, Changes>::new();
        for (k, v) in changes {
            groups.entry(owner(&k, n)).or_default().insert(k, v);
        }
        self.serial += 1;
        let first_owner = owners.first().copied().unwrap_or(0);
        let id = TxId {
            epoch: self.client,
            serial: self.serial,
            home: Owner(first_owner as u16),
        };
        let participants: Vec<Owner> = owners.iter().map(|&i| Owner(i as u16)).collect();
        let mut install = Installation::new(id, &participants).unwrap();
        let had_changes = !groups.is_empty();
        for &i in &owners {
            if let Some(batch) = groups.remove(&i) {
                let guard = guards.get_mut(&i).unwrap();
                if trusted {
                    let removed = guard.sweep(t);
                    engine.account_swept(removed);
                }
                for (k, v) in batch {
                    if engine.memory_enabled() {
                        engine.account_replace(&k, guard.raw_get(&k), v.as_ref());
                    }
                    guard.replace(k, v);
                }
            }
            install.installed(id, Owner(i as u16)).unwrap();
        }
        let permit = install.finish().unwrap();
        assert_eq!(permit.transaction(), id);
        drop(guards);
        if let Some(submission) = submission
            && submission.ack.recv().is_err()
        {
            std::process::abort()
        }
        if let Some(offset) = published {
            self.repl_woff = offset;
        }
        if let Some(sequence) = aof_sequence {
            self.aof_woff = sequence;
        }
        if had_changes {
            engine.notify_change();
        }
        if let Some((hook, _)) = keyspace_hook
            && !notify_event.is_empty()
        {
            for (db, key) in &notify_keys {
                hook(*db, key, &notify_event);
            }
        }
        reply
    }
}
