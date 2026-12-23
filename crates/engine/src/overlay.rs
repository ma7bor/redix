use super::*;
use rr_commands::Dataset;
use rr_kernel::{Args, ClockState, TimeBounds};
use rr_keyspace::Data;
use std::{
    cell::Cell,
    collections::{BTreeMap, HashMap, HashSet},
    sync::RwLockWriteGuard,
    time::Duration,
};
pub type Changes = HashMap<Id, Option<Entry>>;
pub struct Overlay<'a> {
    pub db: u8,
    pub now: i64,
    pub now_latest: i64,
    pub bounded: bool,
    pub clock_trusted: bool,
    pub clock_state: ClockState,
    pub loading: bool,
    pub base: Base<'a>,
    pub changes: Changes,
    pub engine: &'a Engine,
    pub repl_woff: u64,
    pub aof_woff: u64,
    pub user: String,
    pub acl_prechecked: bool,
    pub writes: u64,
    pub current_prop: u8,
    pub write_props: HashMap<Id, u8>,
    pub script_cmd: String,
}
pub enum Base<'a> {
    Local(&'a Store),
    /// One write-locked shard whose changes need no journal or replica record,
    /// so existing values may change in place. The flag records such a change.
    Exclusive(&'a mut Store, bool),
    Reserved(&'a BTreeMap<usize, RwLockWriteGuard<'a, Store>>, usize),
}
impl Dataset for Overlay<'_> {
    fn time_bounds(&self) -> Option<TimeBounds> {
        self.bounded.then_some(TimeBounds {
            earliest_ms: self.now,
            latest_ms: self.now_latest,
        })
    }
    fn view_db(&self, db: u8, k: &[u8]) -> Option<&Entry> {
        let entry = self.raw_entry(&(db, k.to_vec()))?;
        let visible = (self.bounded && !self.clock_trusted) || entry.alive(self.now);
        if visible {
            self.engine.touch_access(db, k);
        }
        visible.then_some(entry)
    }
    fn get_db(&mut self, db: u8, k: &[u8]) -> Option<Entry> {
        let mut e = self.view_db(db, k)?.clone();
        if e.has_field_ttls() && self.clock_trusted && matches!(e.data, rr_keyspace::Data::Set(_)) {
            let mut ttls = e.take_field_ttls();
            let rr_keyspace::Data::Set(m) = &mut e.data else {
                unreachable!()
            };
            ttls.retain(|x, d| {
                if *d < self.now {
                    m.remove(x);
                    false
                } else {
                    true
                }
            });
            e.set_field_ttls(ttls);
        }
        Some(e)
    }
    fn put_db(&mut self, db: u8, k: &[u8], v: Option<Entry>) {
        self.writes += 1;
        let id = (db, k.to_vec());
        match &v {
            Some(_) => self.engine.touch_access(db, k),
            None => self.engine.forget_access(&id),
        }
        if self.current_prop != 3 {
            self.write_props.insert(id.clone(), self.current_prop);
        } else if !self.write_props.is_empty() {
            self.write_props.remove(&id);
        }
        self.changes.insert(id, v);
    }
    fn edit(&mut self, k: &[u8]) -> Option<&mut Data> {
        let id = self.editable(k)?;
        self.writes += 1;
        self.engine.touch_access(id.0, k);
        if self.changes.contains_key(&id) {
            return self
                .changes
                .get_mut(&id)?
                .as_mut()
                .map(|entry| &mut entry.data);
        }
        let Base::Exclusive(store, edited) = &mut self.base else {
            return None;
        };
        let data = store.edit(id.0, k)?;
        *edited = true;
        Some(data)
    }
    fn edit_deadline(&mut self, k: &[u8], deadline: Option<i64>) -> bool {
        let Some(id) = self.editable(k) else {
            return false;
        };
        let done = if let Some(staged) = self.changes.get_mut(&id) {
            staged.as_mut().is_some_and(|entry| {
                entry.deadline = deadline;
                true
            })
        } else if let Base::Exclusive(store, edited) = &mut self.base {
            let done = store.edit_deadline(id.0, k, deadline);
            *edited |= done;
            done
        } else {
            false
        };
        if done {
            self.writes += 1;
            self.engine.touch_access(id.0, k);
        }
        done
    }
    fn keys(&mut self, all: bool) -> Vec<(u8, Vec<u8>)> {
        let db = (!all).then_some(self.db);
        let t = self.now;
        let raw = self.bounded && !self.clock_trusted;
        let mut keys: HashSet<Id> = match &self.base {
            Base::Local(_) | Base::Exclusive(..) => {
                let s: &Store = match &self.base {
                    Base::Exclusive(s, _) => s,
                    Base::Local(s) => s,
                    Base::Reserved(..) => unreachable!(),
                };
                if raw {
                    s.raw_keys(db).into_iter().collect()
                } else {
                    s.keys(db, t).into_iter().collect()
                }
            }
            Base::Reserved(w, _) => w
                .values()
                .flat_map(|guard| {
                    if raw {
                        guard.raw_keys(db)
                    } else {
                        guard.keys(db, t)
                    }
                })
                .collect(),
        };
        for (k, v) in &self.changes {
            if all || k.0 == self.db {
                let present = if raw {
                    v.is_some()
                } else {
                    v.as_ref().is_some_and(|x| x.alive(t))
                };
                if present {
                    keys.insert(k.clone());
                } else {
                    keys.remove(k);
                }
            }
        }
        let mut out: Vec<(u8, Vec<u8>)> = keys
            .into_iter()
            .filter(|(d, _)| *d != locks::LEASE_DB)
            .collect();
        out.sort();
        out
    }
    fn remove_db_key(&mut self, db: u8, k: Vec<u8>) {
        let id = (db, k);
        self.engine.forget_access(&id);
        if self.current_prop != 3 {
            self.write_props.insert(id.clone(), self.current_prop);
        } else if !self.write_props.is_empty() {
            self.write_props.remove(&id);
        }
        self.changes.insert(id, None);
    }
    fn db(&self) -> u8 {
        self.db
    }
    fn set_db(&mut self, db: u8) {
        self.db = db;
    }
    fn spublish(&mut self, channel: &[u8], message: &[u8]) -> i64 {
        self.engine.shard_pubsub().publish_shard(channel, message)
    }
    fn publish(&mut self, channel: &[u8], message: &[u8]) -> i64 {
        self.engine.publish_local(channel, message)
    }
    fn replica_mode(&self) -> bool {
        self.engine.is_replica()
    }
    fn aof_enabled(&self) -> bool {
        self.engine.aof_enabled()
    }
    fn wait_offset(&self) -> u64 {
        self.repl_woff
    }
    fn aof_offset(&self) -> u64 {
        self.aof_woff
    }
    fn replica_acks_at(&self, offset: u64) -> usize {
        self.engine.replica_acks(offset)
    }
    fn aof_replica_acks_at(&self, offset: u64) -> usize {
        self.engine.aof_replica_acks(offset)
    }
    fn local_aof_synced_at(&self, offset: u64) -> bool {
        self.engine.local_aof_synced(offset)
    }
    fn compat_version(&self) -> rr_kernel::RedisCompat {
        self.engine.compat()
    }
}
fn xadd_auto_id(op: &Op) -> bool {
    let a = &op.args;
    let mut i = 1;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"NOMKSTREAM" => i += 1,
            b"MAXLEN" | b"MINID" => {
                i += 1;
                if i < a.len() && (a[i] == b"=" || a[i] == b"~") {
                    i += 1;
                }
                if i < a.len() {
                    i += 1;
                }
                if i < a.len() && a[i].eq_ignore_ascii_case(b"LIMIT") {
                    i += 2;
                }
            }
            _ => break,
        }
    }
    a.get(i).is_some_and(|x| x == b"*")
}
fn clock_dependent(op: &Op) -> bool {
    match op.name.as_str() {
        "STTL" | "SPTTL" | "SEXPIRETIME" | "SPEXPIRETIME" | "SADDEX" | "SPERSIST" | "SEXPIRE"
        | "SPEXPIRE" | "SEXPIREAT" | "SPEXPIREAT" | "TIME" | "SETEX" | "PSETEX" | "EXPIRE"
        | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT" | "TTL" | "PTTL" | "EXPIRETIME" | "PEXPIRETIME"
        | "RESTORE" | "HEXPIRE" | "HPEXPIRE" | "HEXPIREAT" | "HPEXPIREAT" | "HTTL" | "HPTTL"
        | "HEXPIRETIME" | "HPEXPIRETIME" | "HPERSIST" | "HSETEX" | "HGETEX" | "HGETDEL"
        | "XACKDEL" | "XDELEX" | "XNACK" | "XCFGSET" => true,
        "MSETEX" => op
            .args
            .first()
            .and_then(|n| rr_kernel::integer(n))
            .is_some_and(|n| {
                let skip = (n as usize).saturating_mul(2).saturating_add(1);
                op.args.iter().skip(skip).any(|x| {
                    matches!(
                        x.to_ascii_uppercase().as_slice(),
                        b"EX" | b"PX" | b"EXAT" | b"PXAT"
                    )
                })
            }),
        "SET" | "INCREX" => op
            .args
            .iter()
            .skip(if op.name == "SET" { 2 } else { 1 })
            .any(|x| {
                matches!(
                    x.to_ascii_uppercase().as_slice(),
                    b"EX" | b"PX" | b"EXAT" | b"PXAT"
                )
            }),
        "GETEX" => op.args.len() > 1,
        "XADD" => xadd_auto_id(op),
        _ => false,
    }
}
impl Overlay<'_> {
    /// The id of a visible value that `edit` may borrow. Values with per-field
    /// state, and writes a script excludes from replication or the AOF, keep the
    /// staged path.
    fn editable(&self, k: &[u8]) -> Option<Id> {
        if self.current_prop != 3 || !self.write_props.is_empty() {
            return None;
        }
        let id = (self.db, k.to_vec());
        if !self.changes.contains_key(&id) && !matches!(self.base, Base::Exclusive(..)) {
            return None;
        }
        let entry = self.raw_entry(&id)?;
        let visible = (self.bounded && !self.clock_trusted) || entry.alive(self.now);
        (visible && !entry.has_extras()).then_some(id)
    }
    fn untrusted(&self) -> Reply {
        Reply::Error(rr_kernel::ClockError::Untrusted(self.clock_state).to_string())
    }
    fn raw_entry(&self, id: &Id) -> Option<&Entry> {
        if let Some(e) = self.changes.get(id) {
            return e.as_ref();
        }
        match &self.base {
            Base::Local(s) => s.raw_get(id),
            Base::Exclusive(s, _) => s.raw_get(id),
            Base::Reserved(w, n) => w[&owner(id, *n)].raw_get(id),
        }
    }
    fn has_deadlines(&self) -> bool {
        if self
            .changes
            .values()
            .flatten()
            .any(|e| e.deadline.is_some() || e.has_field_ttls())
        {
            return true;
        }
        match &self.base {
            Base::Local(s) => s.has_deadlines(),
            Base::Exclusive(s, _) => s.has_deadlines(),
            Base::Reserved(w, _) => w.values().any(|guard| guard.has_deadlines()),
        }
    }
    fn key_gated(&self, key: &[u8]) -> bool {
        self.raw_entry(&(self.db, key.to_vec()))
            .is_some_and(|e| e.deadline.is_some() || e.has_field_ttls())
    }
    fn any_gated(&self, keys: &[Vec<u8>]) -> bool {
        keys.iter().any(|k| self.key_gated(k))
    }
    pub(crate) fn gate_error(&self, op: &Op) -> Option<Reply> {
        if !self.bounded || self.clock_trusted || self.loading {
            return None;
        }
        let name = op.name.as_str();
        if matches!(
            name,
            "PING" | "ECHO" | "SELECT" | "UNWATCH" | "WAIT" | "WAITAOF"
        ) {
            return None;
        }
        if clock_dependent(op) {
            return Some(self.untrusted());
        }
        if matches!(name, "DEL" | "UNLINK" | "FLUSHDB" | "FLUSHALL") {
            return None;
        }
        if let Some(keys) = op.keys() {
            let keys: Vec<Vec<u8>> = keys.into_iter().map(<[u8]>::to_vec).collect();
            if self.any_gated(&keys) {
                return Some(self.untrusted());
            }
            return None;
        }
        let a = &op.args;
        let keys: Vec<Vec<u8>> = match name {
            "KEYS" | "SCAN" | "DBSIZE" | "RANDOMKEY" | "SWAPDB" | "SORT" | "SORT_RO" => {
                return self.has_deadlines().then(|| self.untrusted());
            }
            "PFCOUNT" | "PFMERGE" => a.to_vec(),
            "MOVE" => a.first().cloned().into_iter().collect(),
            "EVAL" | "EVAL_RO" | "EVALSHA" | "EVALSHA_RO" => {
                let n = a
                    .get(1)
                    .and_then(|x| rr_kernel::integer(x))
                    .and_then(|x| usize::try_from(x).ok())
                    .unwrap_or(0);
                a.get(2..2 + n).unwrap_or(&[]).to_vec()
            }
            "COPY" => a.iter().take(2).cloned().collect(),
            "BITOP" => a.get(1..).unwrap_or(&[]).to_vec(),
            "XREAD" | "XREADGROUP" => {
                if let Some(pos) = a.iter().position(|x| x.eq_ignore_ascii_case(b"STREAMS")) {
                    let rest = &a[pos + 1..];
                    rest[..rest.len() / 2].to_vec()
                } else {
                    return self.has_deadlines().then(|| self.untrusted());
                }
            }
            "XGROUP" | "XINFO" => a.get(1).cloned().into_iter().collect(),
            "OBJECT" | "MEMORY" => a.get(1).cloned().into_iter().collect(),
            "GEOSEARCH" | "GEORADIUS" | "GEORADIUSBYMEMBER" => {
                let mut keys = a.first().cloned().into_iter().collect::<Vec<_>>();
                let mut i = 1;
                while i + 1 < a.len() {
                    if a[i].eq_ignore_ascii_case(b"STORE")
                        || a[i].eq_ignore_ascii_case(b"STOREDIST")
                    {
                        keys.push(a[i + 1].clone());
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                keys
            }
            _ => {
                if let Some(first) = a.first() {
                    vec![first.clone()]
                } else if self.has_deadlines() {
                    return Some(self.untrusted());
                } else {
                    vec![]
                }
            }
        };
        if self.any_gated(&keys) {
            Some(self.untrusted())
        } else {
            None
        }
    }
    fn script_acl_error(&self, user: &str, op: &Op) -> Option<Reply> {
        let d = self.engine.acl().check_op(user, op).err()?;
        let msg = match d.reply() {
            Reply::Error(m) => m.strip_prefix("NOPERM ").unwrap_or(&m).to_string(),
            _ => "No permissions to access a key".into(),
        };
        let info = format!(
            "id=0 addr=127.0.0.1:0 laddr=127.0.0.1:0 fd=0 name= age=0 idle=0 flags=N db=0 sub=0 psub=0 ssub=0 multi=-1 watch=0 qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 rbs=16384 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={}",
            self.script_cmd
        );
        self.engine
            .acl()
            .record(user, d.reason, "lua", &d.object, &info);
        Some(Reply::Error(format!("ERR ACL failure in script: {msg}")))
    }
    pub fn apply(&mut self, op: &Op) -> Reply {
        self.current_prop = 3;
        if rr_commands::requires_8_12(&op.name) && !self.engine.compat().supports_8_12() {
            return rr_commands::unknown_command(&op.name, &op.args);
        }
        if let Some(reason) = op.name.strip_prefix("__ACL_CHANGED__") {
            let why = match reason.trim_start_matches(':') {
                "key" => "no permission to touch the specified keys",
                "channel" => "no permission to access one of the channels used as arguments",
                _ => "no permission to execute the command or subcommand",
            };
            return Reply::Error(format!(
                "NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: {why}"
            ));
        }
        if !self.acl_prechecked
            && let Err(e) = self.engine.acl().authorize_op(&self.user, op)
        {
            return e;
        }
        if let Some(err) = self.gate_error(op) {
            return err;
        }
        if let Some(err) = self.enforce_memory(op) {
            return err;
        }
        if op.name == "FUNCTION" {
            return Reply::err("ERR FUNCTION is not allowed from script");
        }
        if op.name == "SELECT" {
            if let Some(d) = rr_kernel::integer(&op.args[0]).filter(|d| {
                (0..16).contains(d) || (self.loading && *d == i64::from(locks::LEASE_DB))
            }) {
                self.db = d as u8;
                rr_kernel::OK
            } else {
                Reply::err("ERR DB index is out of range")
            }
        } else if op.name == "UNWATCH" {
            rr_kernel::OK
        } else if op.name == "FCALL" || op.name == "FCALL_RO" {
            let a = &op.args;
            if a.len() < 2 {
                return Reply::Error(format!(
                    "ERR wrong number of arguments for '{}' command",
                    op.name.to_ascii_lowercase()
                ));
            }
            let name = String::from_utf8_lossy(&a[0]).to_string();
            self.script_cmd = op.name.to_ascii_lowercase();
            let Some(n) = rr_kernel::integer(&a[1]).and_then(|n| usize::try_from(n).ok()) else {
                return Reply::err("ERR Number of keys can't be negative");
            };
            if n > a.len() - 2 {
                return Reply::err("ERR Number of keys can't be greater than number of args");
            }
            let keys = a[2..2 + n].to_vec();
            let argv = a[2 + n..].to_vec();
            let Some((code, flags)) = self.engine.scripts().function_code(&name) else {
                return Reply::err("ERR Function not found");
            };
            let no_writes = flags.iter().any(|x| x == "+no-writes");
            let allow_oom = flags.iter().any(|x| x == "+allow-oom");
            if op.name == "FCALL_RO" && !no_writes {
                return Reply::err(
                    "ERR Can not execute a script with write flag using *_ro command.",
                );
            }
            let readonly = op.name == "FCALL_RO" || no_writes;
            let (id, kill, wrote) = self.engine.scripts().begin();
            let kill_hook = kill.clone();
            let wrote_hook = wrote.clone();
            let repl = Cell::new(3u8);
            let acl = self.engine.acl().clone();
            let user = self.user.clone();
            let timeout = Duration::from_millis(self.engine.lua_time_limit());
            let mut acl_check = |args: Args| acl.check_script_cmd(&user, &args);
            let options = rr_scripting::ScriptOptions {
                version: self.engine.compat().as_str(),
                timeout,
                repl: &repl,
                acl_check: &mut acl_check,
            };
            let result = rr_scripting::call_function_with(
                &code,
                &name,
                &keys,
                &argv,
                |args| {
                    if let Some(first) = args.first() {
                        let name = String::from_utf8_lossy(first).to_ascii_lowercase();
                        if rr_commands::script_forbidden(&name) {
                            return Reply::err("ERR This Redis command is not allowed from script");
                        }
                    }
                    match Op::parse(args) {
                        Ok(x) => {
                            if readonly && !x.read_only() {
                                return Reply::err(
                                    "ERR Write commands are not allowed from read-only scripts.",
                                );
                            }
                            self.current_prop = repl.get();
                            let before = self.writes;
                            let r = if let Some(e) = self.script_acl_error(&self.user, &x) {
                                e
                            } else if !allow_oom && let Some(e) = self.enforce_memory(&x) {
                                e
                            } else {
                                x.run(self, self.now)
                            };
                            if self.writes > before {
                                wrote_hook.store(true, std::sync::atomic::Ordering::Release);
                            }
                            r
                        }
                        Err(e) => e,
                    }
                },
                options,
                Some(kill_hook),
                Some(wrote_hook.clone()),
            );
            self.engine.scripts().end(id);
            result
        } else if matches!(
            op.name.as_str(),
            "EVAL" | "EVAL_RO" | "EVALSHA" | "EVALSHA_RO"
        ) {
            let readonly = op.name.ends_with("_RO");
            self.script_cmd = op.name.to_ascii_lowercase();
            let script = if matches!(op.name.as_str(), "EVAL" | "EVAL_RO") {
                let bytes = op.args[0].clone();
                self.engine.scripts().load(&bytes);
                bytes
            } else {
                let hash = String::from_utf8_lossy(&op.args[0]).to_ascii_lowercase();
                match self.engine.scripts().get(&hash) {
                    Some(s) => s,
                    None => {
                        return Reply::err("NOSCRIPT No matching script. Please use EVAL.");
                    }
                }
            };
            let (id, kill, wrote) = self.engine.scripts().begin();
            let kill_hook = kill.clone();
            let wrote_hook = wrote.clone();
            let repl = Cell::new(3u8);
            let acl = self.engine.acl().clone();
            let user = self.user.clone();
            let timeout = Duration::from_millis(self.engine.lua_time_limit());
            let mut acl_check = |args: Args| acl.check_script_cmd(&user, &args);
            let options = rr_scripting::ScriptOptions {
                version: self.engine.compat().as_str(),
                timeout,
                repl: &repl,
                acl_check: &mut acl_check,
            };
            let result = rr_scripting::eval_script_with(
                &script,
                &op.args[1..],
                |a| {
                    if let Some(first) = a.first() {
                        let name = String::from_utf8_lossy(first).to_ascii_lowercase();
                        if rr_commands::script_forbidden(&name) {
                            return Reply::err("ERR This Redis command is not allowed from script");
                        }
                    }
                    match Op::parse(a) {
                        Ok(x) => {
                            if readonly && !x.read_only() {
                                return Reply::err(
                                    "ERR Write commands are not allowed from read-only scripts.",
                                );
                            }
                            self.current_prop = repl.get();
                            let before = self.writes;
                            let r = if let Some(e) = self.script_acl_error(&self.user, &x) {
                                e
                            } else if let Some(e) = self.enforce_memory(&x) {
                                e
                            } else {
                                x.run(self, self.now)
                            };
                            if self.writes > before {
                                wrote_hook.store(true, std::sync::atomic::Ordering::Release);
                            }
                            r
                        }
                        Err(e) => e,
                    }
                },
                options,
                Some(kill_hook),
                Some(wrote_hook.clone()),
            );
            self.engine.scripts().end(id);
            result
        } else {
            op.run(self, self.now)
        }
    }
}
