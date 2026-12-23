//! Redis ACL v2: users, selectors, key permissions, logs and ACL files.
mod commands;
mod file;
mod keys;
mod log;
mod selector;
pub(crate) use commands::category_commands;
use commands::{ALL_COMMANDS, CATEGORIES, known_command};
use log::Log;
use rr_commands::Op;
use rr_kernel::Reply;
use selector::{Selector, User};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

struct State {
    users: BTreeMap<String, User>,
}
pub struct Acl {
    state: Mutex<State>,
    log: Mutex<Log>,
    file: Mutex<Option<PathBuf>>,
    counter: AtomicU64,
    version: AtomicU64,
}
impl Default for Acl {
    fn default() -> Self {
        let mut users = BTreeMap::new();
        users.insert("default".into(), User::default_user());
        Self {
            state: Mutex::new(State { users }),
            log: Mutex::new(Log::default()),
            file: Mutex::new(None),
            counter: AtomicU64::new(1),
            version: AtomicU64::new(1),
        }
    }
}
pub(crate) fn err(msg: impl Into<String>) -> Reply {
    Reply::Error(msg.into())
}
pub(crate) fn glob(pattern: &[u8], text: &[u8]) -> bool {
    fn go(p: &[u8], t: &[u8], pi: usize, ti: usize, depth: usize) -> bool {
        if depth > 128 {
            return false;
        }
        if pi == p.len() {
            return ti == t.len();
        }
        match p[pi] {
            b'*' => {
                let next = pi + 1;
                if next == p.len() {
                    return true;
                }
                for n in ti..=t.len() {
                    if go(p, t, next, n, depth + 1) {
                        return true;
                    }
                }
                false
            }
            b'?' => ti < t.len() && go(p, t, pi + 1, ti + 1, depth + 1),
            b'\\' if pi + 1 < p.len() => {
                ti < t.len() && p[pi + 1] == t[ti] && go(p, t, pi + 2, ti + 1, depth + 1)
            }
            c => ti < t.len() && c == t[ti] && go(p, t, pi + 1, ti + 1, depth + 1),
        }
    }
    go(pattern, text, 0, 0, 0)
}
fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ (!e & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (x, v) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *x = x.wrapping_add(v);
        }
    }
    let mut out = [0u8; 32];
    for (i, x) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&x.to_be_bytes());
    }
    out
}
fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}
pub(crate) fn hash_password(pw: &[u8]) -> String {
    hex(&sha256(pw))
}

#[derive(Debug, Clone)]
pub struct Denial {
    pub reason: &'static str,
    pub object: Vec<u8>,
    pub context: String,
    pub detail: Option<String>,
}
impl Denial {
    fn command(user: &str, full: &str) -> Self {
        Self {
            reason: "command",
            object: full.as_bytes().to_vec(),
            context: String::new(),
            detail: Some(format!(
                "User {user} has no permissions to run the '{full}' command"
            )),
        }
    }
    fn key(user: &str, key: &[u8]) -> Self {
        Self {
            reason: "key",
            object: key.to_vec(),
            context: String::new(),
            detail: Some(format!(
                "User {user} has no permissions to access the '{}' key",
                String::from_utf8_lossy(key)
            )),
        }
    }
    fn channel(user: &str, ch: &[u8]) -> Self {
        Self {
            reason: "channel",
            object: ch.to_vec(),
            context: String::new(),
            detail: Some(format!(
                "User {user} has no permissions to access the '{}' channel",
                String::from_utf8_lossy(ch)
            )),
        }
    }
    pub fn reply(&self) -> Reply {
        match self.reason {
            "command" => Reply::Error(format!(
                "NOPERM {}",
                self.detail.clone().unwrap_or_default()
            )),
            "key" => Reply::err("NOPERM No permissions to access a key"),
            "channel" => Reply::err("NOPERM No permissions to access a channel"),
            "sort" => Reply::Error(self.detail.clone().unwrap_or_else(|| "ERR NOPERM".into())),
            _ => Reply::err("NOPERM No permissions to access a channel"),
        }
    }
    pub fn dryrun(&self) -> Reply {
        Reply::Bulk(
            self.detail
                .clone()
                .unwrap_or_else(|| "Permission denied".into())
                .into_bytes(),
        )
    }
}

fn subcommand_of(name: &str) -> bool {
    matches!(
        name,
        "ACL"
            | "CONFIG"
            | "PUBSUB"
            | "CLIENT"
            | "SCRIPT"
            | "OBJECT"
            | "MEMORY"
            | "FUNCTION"
            | "MODULE"
            | "REDIX.CLOCK"
            | "REDIX.LOCK"
            | "TRUETIME"
            | "CLUSTER"
            | "SENTINEL"
            | "XGROUP"
            | "XINFO"
            | "COMMAND"
            | "LATENCY"
            | "SLOWLOG"
    )
}

fn op_full_name(op: &Op) -> String {
    let lc = op.name.to_ascii_lowercase();
    if subcommand_of(&lc)
        && let Some(sub) = op.args.first()
    {
        let s = String::from_utf8_lossy(sub).to_ascii_lowercase();
        return format!("{lc}|{s}");
    }
    lc
}

fn channel_requirements(op: &Op) -> Vec<Vec<u8>> {
    match op.name.as_str() {
        "PUBLISH" | "SPUBLISH" => op.args.first().cloned().into_iter().collect(),
        "SUBSCRIBE" | "PSUBSCRIBE" | "SSUBSCRIBE" => op.args.clone(),
        _ => vec![],
    }
}

impl Acl {
    fn check_op_inner(&self, user: &str, op: &Op) -> Result<(), Denial> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(u) = st.users.get(user) else {
            return Err(Denial {
                reason: "command",
                object: b"user".to_vec(),
                context: String::new(),
                detail: Some(format!("User {user} does not exist")),
            });
        };
        if !u.enabled {
            return Err(Denial {
                reason: "command",
                object: b"user".to_vec(),
                context: String::new(),
                detail: Some(format!("User {user} is disabled")),
            });
        }
        self.check_user_perms(u, op, true)
    }
    fn check_user_perms(
        &self,
        u: &selector::User,
        op: &Op,
        dynamic_keys: bool,
    ) -> Result<(), Denial> {
        let user = u.name.as_str();
        let lc = op.name.to_ascii_lowercase();
        let sub = if subcommand_of(&lc) {
            op.args
                .first()
                .map(|x| String::from_utf8_lossy(x).to_ascii_lowercase())
        } else {
            None
        };
        let full = op_full_name(op);
        if !u
            .iter_selectors()
            .any(|s| s.allows_command(&lc, sub.as_deref()))
        {
            return Err(Denial::command(user, &full));
        }
        let keys = keys::key_requirements(op);
        if !keys.is_empty()
            && !u
                .iter_selectors()
                .any(|s| s.allows_command(&lc, sub.as_deref()) && s.allows_keys(&keys).is_none())
        {
            let denied = u
                .iter_selectors()
                .filter(|s| s.allows_command(&lc, sub.as_deref()))
                .find_map(|s| s.allows_keys(&keys))
                .unwrap_or_default();
            let key = keys
                .iter()
                .find(|(k, r, w)| {
                    !u.iter_selectors()
                        .any(|s| s.allows_command(&lc, sub.as_deref()) && s.allows_key(k, *r, *w))
                })
                .map(|(k, _, _)| k.clone())
                .unwrap_or(denied);
            return Err(Denial::key(user, &key));
        }
        let channels = channel_requirements(op);
        if !channels.is_empty()
            && !u.iter_selectors().any(|s| {
                let refs: Vec<&[u8]> = channels.iter().map(Vec::as_slice).collect();
                s.allows_command(&lc, sub.as_deref())
                    && s.allows_keys(&keys).is_none()
                    && s.allows_channels(&refs).is_none()
            })
        {
            let denied = u
                .iter_selectors()
                .filter(|s| s.allows_command(&lc, sub.as_deref()))
                .find_map(|s| {
                    let refs: Vec<&[u8]> = channels.iter().map(Vec::as_slice).collect();
                    s.allows_channels(&refs)
                })
                .unwrap_or_else(|| channels[0].clone());
            return Err(Denial::channel(user, &denied));
        }
        if dynamic_keys && matches!(lc.as_str(), "sort" | "sort_ro") {
            let mut option: Option<&'static str> = None;
            let mut i = 1;
            while i + 1 < op.args.len() {
                let is_by = op.args[i].eq_ignore_ascii_case(b"BY");
                let is_get = op.args[i].eq_ignore_ascii_case(b"GET");
                if (is_by || is_get) && !op.args[i + 1].eq_ignore_ascii_case(b"nosort") {
                    let name = if is_by { "BY" } else { "GET" };
                    if !u.iter_selectors().any(|s| {
                        s.allows_command(&lc, sub.as_deref())
                            && s.allows_keys(&keys).is_none()
                            && s.has_unrestricted_key_access(true, false)
                    }) {
                        option = Some(name);
                        break;
                    }
                }
                i += 2;
            }
            if let Some(opt) = option {
                return Err(Denial {
                    reason: "sort",
                    object: op.name.to_ascii_lowercase().into_bytes(),
                    context: String::new(),
                    detail: Some(format!(
                        "ERR {opt} option of SORT denied due to insufficient ACL permissions."
                    )),
                });
            }
        }
        Ok(())
    }
    pub fn check_op(&self, user: &str, op: &Op) -> Result<(), Denial> {
        self.check_op_inner(user, op)
    }
    /// Check ACL permissions for a raw command invocation from
    /// `redis.acl_check_cmd()`. Command arity is checked by the caller when it
    /// actually executes; Redis reports permission without rejecting partial
    /// argument lists here.
    pub(crate) fn check_script_cmd(&self, user: &str, args: &[Vec<u8>]) -> Result<bool, Reply> {
        let Some(first) = args.first() else {
            return Err(err("ERR Invalid command passed to redis.acl_check_cmd()"));
        };
        let lc = String::from_utf8_lossy(first).to_ascii_lowercase();
        if lc.is_empty() || !Self::known(&lc) {
            return Err(err("ERR Invalid command passed to redis.acl_check_cmd()"));
        }
        let op = Op {
            name: lc.to_ascii_uppercase(),
            args: args[1..].to_vec(),
        };
        Ok(self.check_op_inner(user, &op).is_ok())
    }
    pub fn user_active(&self, user: &str) -> bool {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.users.get(user).is_some_and(|u| u.enabled)
    }
    pub fn subscriptions_allowed(
        &self,
        user: &str,
        channels: &std::collections::BTreeSet<Vec<u8>>,
        patterns: &std::collections::BTreeSet<Vec<u8>>,
    ) -> bool {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(u) = st.users.get(user) else {
            return false;
        };
        if !u.enabled {
            return false;
        }
        for ch in channels {
            if !u
                .iter_selectors()
                .any(|s| s.allows_command("subscribe", None) && s.allows_channel(ch))
            {
                return false;
            }
        }
        for pat in patterns {
            if !u
                .iter_selectors()
                .any(|s| s.allows_command("psubscribe", None) && s.allows_channel(pat))
            {
                return false;
            }
        }
        true
    }
    pub fn is_unrestricted(&self, user: &str) -> bool {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.users
            .get(user)
            .is_some_and(|u| u.enabled && u.root.is_unrestricted())
    }
    #[inline]
    pub fn generation(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }
    pub(crate) fn bump_generation(&self) {
        self.version.fetch_add(1, Ordering::Release);
    }
    pub fn record(&self, username: &str, reason: &str, context: &str, object: &[u8], client: &str) {
        self.log
            .lock()
            .unwrap()
            .record(username, reason, context, object, client);
    }
    pub fn record_denial(&self, username: &str, d: &Denial, context: &str, client: &str) {
        self.record(username, d.reason, context, &d.object, client);
    }
    pub fn log_reply(&self, count: Option<usize>) -> Reply {
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reply(count)
    }
    pub fn log_reset(&self) {
        self.log.lock().unwrap_or_else(|e| e.into_inner()).reset();
    }
    pub fn file(&self) -> Option<PathBuf> {
        self.file.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    pub fn set_file(&self, path: Option<PathBuf>) {
        *self.file.lock().unwrap_or_else(|e| e.into_inner()) = path;
    }
    pub fn load_file(&self, path: &Path) -> Result<(), Reply> {
        self.load_path(path)
    }
    pub fn save_file(&self, path: &Path) -> Result<(), Reply> {
        self.save_path(path)
    }
    pub fn set_user(&self, name: &str, rules: &[Vec<u8>]) -> Result<(), Reply> {
        if name.is_empty() || name.contains([' ', '\0']) {
            return Err(err("ERR Usernames can't contain spaces or null characters"));
        }
        let tokens: Vec<String> = rules
            .iter()
            .map(|r| String::from_utf8_lossy(r).to_string())
            .collect();
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut u = st
            .users
            .get(name)
            .cloned()
            .unwrap_or_else(|| User::new(name));
        let mut i = 0;
        while i < tokens.len() {
            let t = &tokens[i];
            if t.is_empty() {
                i += 1;
                continue;
            }
            if t.starts_with('(') {
                let mut joined = t.clone();
                while !joined.ends_with(')') && i + 1 < tokens.len() {
                    i += 1;
                    joined.push(' ');
                    joined.push_str(&tokens[i]);
                }
                u.apply_selector(&joined)?;
            } else {
                u.apply_rule(t)?;
            }
            i += 1;
        }
        st.users.insert(name.to_string(), u);
        drop(st);
        self.bump_generation();
        Ok(())
    }
    pub fn del_user(&self, names: &[String]) -> Result<i64, Reply> {
        let mut count = 0;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        for name in names {
            if name == "default" {
                return Err(err("ERR The 'default' user cannot be removed"));
            }
        }
        for name in names {
            if st.users.remove(name).is_some() {
                count += 1;
            }
        }
        drop(st);
        if count > 0 {
            self.bump_generation();
        }
        Ok(count)
    }
    pub fn users(&self) -> Vec<String> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .users
            .keys()
            .cloned()
            .collect()
    }
    pub fn list(&self) -> Vec<String> {
        self.state
            .lock()
            .unwrap()
            .users
            .values()
            .map(User::list_line)
            .collect()
    }
    pub fn get_user(&self, name: &str) -> Option<Reply> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let u = st.users.get(name)?;
        let mut flags = vec![if u.enabled { "on" } else { "off" }];
        if u.nopass {
            flags.push("nopass");
        }
        flags.push(if u.sanitize_payload {
            "sanitize-payload"
        } else {
            "skip-sanitize-payload"
        });
        Some(Reply::Map(vec![
            Reply::bulk("flags"),
            Reply::Array(flags.into_iter().map(Reply::bulk).collect()),
            Reply::bulk("passwords"),
            Reply::Array(u.passwords.iter().cloned().map(Reply::bulk).collect()),
            Reply::bulk("commands"),
            Reply::bulk(u.command_rules()),
            Reply::bulk("keys"),
            Reply::bulk(u.root.keys_string()),
            Reply::bulk("channels"),
            Reply::bulk(u.root.channels_string()),
            Reply::bulk("selectors"),
            Reply::Array(u.selectors.iter().map(Selector::map_reply).collect()),
        ]))
    }
    pub fn authenticate(&self, username: Option<&str>, password: &[u8]) -> Result<String, Reply> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let name = username.unwrap_or("default");
        let Some(u) = st.users.get(name) else {
            return Err(err(
                "WRONGPASS invalid username-password pair or user is disabled.",
            ));
        };
        if username.is_none() && u.nopass {
            return Err(err(
                "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?",
            ));
        }
        if !u.enabled {
            return Err(err(
                "WRONGPASS invalid username-password pair or user is disabled.",
            ));
        }
        if u.nopass || u.passwords.contains(&hash_password(password)) {
            return Ok(u.name.clone());
        }
        Err(err(
            "WRONGPASS invalid username-password pair or user is disabled.",
        ))
    }
    pub fn default_nopass(&self) -> bool {
        self.state
            .lock()
            .unwrap()
            .users
            .get("default")
            .is_none_or(|u| u.nopass)
    }
    pub fn set_default_password(&self, password: Option<&[u8]>) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(u) = st.users.get_mut("default") {
            u.passwords.clear();
            match password {
                Some(pw) => {
                    u.nopass = false;
                    u.passwords.insert(hash_password(pw));
                }
                None => u.nopass = true,
            }
        }
        self.bump_generation();
    }
    pub fn authorize_channels(&self, user: &str, channels: &[&[u8]]) -> Result<(), Reply> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(u) = st.users.get(user) else {
            return Err(err("NOPERM User does not exist"));
        };
        if !u.enabled {
            return Err(err("NOPERM User is disabled"));
        }
        if u.iter_selectors()
            .any(|s| s.allows_channels(channels).is_some())
            && !u
                .iter_selectors()
                .any(|s| s.allows_channels(channels).is_none())
        {
            return Err(err("NOPERM No permissions to access a channel"));
        }
        Ok(())
    }
    pub fn authorize_command(
        &self,
        user: &str,
        cmd: &str,
        sub: Option<&str>,
        keys: &[&[u8]],
        channels: &[&[u8]],
    ) -> Result<(), Reply> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(u) = st.users.get(user) else {
            return Err(err("NOPERM User does not exist"));
        };
        if !u.enabled {
            return Err(err("NOPERM User is disabled"));
        }
        let lc = cmd.to_ascii_lowercase();
        let sub_lc = sub.map(|s| s.to_ascii_lowercase());
        let full = match &sub_lc {
            Some(s) => format!("{lc}|{s}"),
            None => lc.clone(),
        };
        if !u
            .iter_selectors()
            .any(|s| s.allows_command(&lc, sub_lc.as_deref()))
        {
            return Err(Denial::command(user, &full).reply());
        }
        let reqs: Vec<(Vec<u8>, bool, bool)> =
            keys.iter().map(|k| (k.to_vec(), true, false)).collect();
        if !reqs.is_empty()
            && !u
                .iter_selectors()
                .any(|s| s.allows_command(&lc, sub_lc.as_deref()) && s.allows_keys(&reqs).is_none())
        {
            return Err(err("NOPERM No permissions to access a key"));
        }
        if !channels.is_empty()
            && !u.iter_selectors().any(|s| {
                s.allows_command(&lc, sub_lc.as_deref()) && s.allows_channels(channels).is_none()
            })
        {
            return Err(err("NOPERM No permissions to access a channel"));
        }
        Ok(())
    }
    pub fn authorize_op(&self, user: &str, op: &Op) -> Result<(), Reply> {
        self.check_op_inner(user, op).map_err(|d| d.reply())
    }
    pub fn authorize_op_ctx(
        &self,
        user: &str,
        op: &Op,
        context: &str,
        client: &str,
    ) -> Result<(), Reply> {
        match self.check_op_inner(user, op) {
            Ok(()) => Ok(()),
            Err(mut d) => {
                d.context = context.to_string();
                self.record(user, d.reason, context, &d.object, client);
                Err(d.reply())
            }
        }
    }
    pub fn dryrun(&self, user: &str, op: &Op) -> Reply {
        let lc = op.name.to_ascii_lowercase();
        if !Self::known(&lc) {
            return Reply::Error(format!("ERR Command '{lc}' not found"));
        }
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(u) = st.users.get(user) else {
            return Reply::Error(format!("ERR User '{user}' not found"));
        };
        match self.check_user_perms(u, op, false) {
            Ok(()) => Reply::Status("OK"),
            Err(d) => d.dryrun(),
        }
    }
    pub fn categories() -> &'static [&'static str] {
        CATEGORIES
    }
    pub fn cat(&self, category: &str) -> Option<Vec<&'static str>> {
        category_commands(&category.to_ascii_lowercase())
    }
    pub fn genpass(&self, bits: usize) -> String {
        let bytes = bits.div_ceil(8);
        let mut out = vec![];
        let mut x = self
            .counter
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_mul(0x9e3779b97f4a7c15)
            ^ std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as u64;
        for _ in 0..bytes {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            out.push(x as u8);
        }
        let s = hex(&out);
        let chars = bits.div_ceil(4);
        s[..chars].to_string()
    }
    pub fn known(cmd: &str) -> bool {
        known_command(cmd)
    }
    pub fn register_command(cmd: &str) {
        commands::register_dynamic_command(cmd);
    }
    pub fn unregister_command(cmd: &str) {
        commands::unregister_dynamic_command(cmd);
    }
    pub fn all_commands() -> &'static [&'static str] {
        ALL_COMMANDS
    }
}
