//! ACL v2 users, selectors, key permissions and canonical serialization.
use super::commands::{category_commands, known_command, subcommand_status};
use crate::acl::{err, glob, hash_password};
use rr_kernel::Reply;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyPattern {
    pub pattern: Vec<u8>,
    pub read: bool,
    pub write: bool,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Selector {
    /// Ordered command rules; later matching rules win.
    pub rules: Vec<(bool, String)>,
    pub keys: Vec<KeyPattern>,
    pub channels: Vec<Vec<u8>>,
}

impl Selector {
    pub(crate) fn all() -> Self {
        Self {
            rules: vec![(true, "@all".into())],
            keys: vec![KeyPattern {
                pattern: vec![b'*'],
                read: true,
                write: true,
            }],
            channels: vec![vec![b'*']],
        }
    }
    pub(crate) fn empty() -> Self {
        Self::default()
    }
    pub(crate) fn allows_command(&self, cmd: &str, sub: Option<&str>) -> bool {
        let full = match sub {
            Some(s) => format!("{cmd}|{}", s.to_ascii_lowercase()),
            None => cmd.to_string(),
        };
        let mut allowed = false;
        for (allow, rule) in &self.rules {
            if let Some(cat) = rule.strip_prefix('@') {
                if cat == "all" {
                    allowed = *allow;
                } else if let Some(list) = category_commands(cat)
                    && list.contains(&cmd)
                {
                    allowed = *allow;
                }
            } else if let Some((base, subname)) = rule.split_once('|') {
                if base == cmd && sub.is_some_and(|s| s.eq_ignore_ascii_case(subname)) {
                    allowed = *allow;
                }
            } else if rule == cmd || rule == &full {
                allowed = *allow;
            }
        }
        allowed
    }
    pub(crate) fn has_unrestricted_key_access(&self, read: bool, write: bool) -> bool {
        self.keys
            .iter()
            .any(|p| p.pattern == b"*" && (!read || p.read) && (!write || p.write))
    }
    pub(crate) fn is_unrestricted(&self) -> bool {
        self.rules.len() == 1
            && self.rules[0].0
            && self.rules[0].1 == "@all"
            && self
                .keys
                .iter()
                .any(|k| k.pattern == b"*" && k.read && k.write)
            && self.channels.iter().any(|c| c == b"*")
    }
    pub(crate) fn allows_key(&self, key: &[u8], read: bool, write: bool) -> bool {
        self.keys
            .iter()
            .any(|p| (!read || p.read) && (!write || p.write) && glob(&p.pattern, key))
    }
    pub(crate) fn allows_keys(&self, keys: &[(Vec<u8>, bool, bool)]) -> Option<Vec<u8>> {
        for (k, r, w) in keys {
            if !self.allows_key(k, *r, *w) {
                return Some(k.clone());
            }
        }
        None
    }
    pub(crate) fn allows_channel(&self, ch: &[u8]) -> bool {
        self.channels.iter().any(|p| glob(p, ch))
    }
    pub(crate) fn allows_channels(&self, channels: &[&[u8]]) -> Option<Vec<u8>> {
        for c in channels {
            if !self.allows_channel(c) {
                return Some(c.to_vec());
            }
        }
        None
    }
    pub(crate) fn command_string(&self) -> String {
        if self.rules.is_empty() {
            return "-@all".into();
        }
        let mut out = String::new();
        if self.rules[0].1 != "@all" {
            out.push_str("-@all ");
        }
        out.push_str(
            &self
                .rules
                .iter()
                .map(|(a, r)| format!("{}{}", if *a { '+' } else { '-' }, r))
                .collect::<Vec<_>>()
                .join(" "),
        );
        out
    }
    pub(crate) fn keys_string(&self) -> String {
        self.keys
            .iter()
            .map(|p| {
                let pat = String::from_utf8_lossy(&p.pattern);
                if p.read && p.write {
                    format!("~{pat}")
                } else if p.read {
                    format!("%R~{pat}")
                } else {
                    format!("%W~{pat}")
                }
            })
            .collect::<Vec<_>>()
            .join(" ")
    }
    pub(crate) fn channels_string(&self) -> String {
        self.channels
            .iter()
            .map(|p| format!("&{}", String::from_utf8_lossy(p)))
            .collect::<Vec<_>>()
            .join(" ")
    }
    pub(crate) fn list_fragment(&self) -> String {
        let mut parts = vec![];
        if !self.keys.is_empty() {
            parts.push(self.keys_string());
        }
        if self.channels.len() == 1 && self.channels[0] == b"*" {
            parts.push("&*".into());
        } else {
            parts.push("resetchannels".into());
            parts.extend(
                self.channels
                    .iter()
                    .map(|p| format!("&{}", String::from_utf8_lossy(p))),
            );
        }
        parts.push(self.command_string());
        parts.join(" ")
    }
    pub(crate) fn map_reply(&self) -> Reply {
        Reply::Map(vec![
            Reply::bulk("commands"),
            Reply::bulk(self.command_string()),
            Reply::bulk("keys"),
            Reply::bulk(self.keys_string()),
            Reply::bulk("channels"),
            Reply::bulk(self.channels_string()),
        ])
    }
    fn set_rule(&mut self, allow: bool, rule: &str) {
        let rule = rule.to_ascii_lowercase();
        if rule == "@all" {
            self.rules.clear();
            self.rules.push((allow, "@all".into()));
            return;
        }
        // Adding/removing an entire command subsumes earlier subcommand rules;
        // exact matches are moved to the end to preserve last-wins ordering.
        let prefix = format!("{rule}|");
        self.rules
            .retain(|(_, r)| r != &rule && (rule.contains('|') || !r.starts_with(&prefix)));
        self.rules.push((allow, rule));
    }
    fn add_key(&mut self, pattern: &[u8], read: bool, write: bool) {
        if let Some(k) = self.keys.iter_mut().find(|k| k.pattern == pattern) {
            k.read |= read;
            k.write |= write;
        } else {
            self.keys.push(KeyPattern {
                pattern: pattern.to_vec(),
                read,
                write,
            });
        }
    }
    fn clear_keys(&mut self) {
        self.keys.clear();
    }
    fn add_channel(&mut self, pattern: &[u8]) {
        if !self.channels.iter().any(|c| c == pattern) {
            self.channels.push(pattern.to_vec());
        }
    }
    fn clear_channels(&mut self) {
        self.channels.clear();
    }

    pub(crate) fn apply_selector_rule(&mut self, token: &str) -> Result<(), Reply> {
        let lower = token.to_ascii_lowercase();
        match lower.as_str() {
            "allkeys" => {
                self.clear_keys();
                self.add_key(b"*", true, true);
            }
            "resetkeys" => self.clear_keys(),
            "allchannels" => {
                self.clear_channels();
                self.add_channel(b"*");
            }
            "resetchannels" => self.clear_channels(),
            "allcommands" => self.set_rule(true, "@all"),
            "nocommands" => self.set_rule(false, "@all"),
            _ => {
                if let Some(pat) = token.strip_prefix('~') {
                    self.add_key(pat.as_bytes(), true, true);
                } else if let Some(rest) = token.strip_prefix('%') {
                    let (r, w, pat) = parse_percent(rest).ok_or_else(|| bad_modifier(token))?;
                    self.add_key(pat.as_bytes(), r, w);
                } else if let Some(pat) = token.strip_prefix('&') {
                    self.add_channel(pat.as_bytes());
                } else if let Some(cat) = lower.strip_prefix("+@") {
                    if cat != "all" && category_commands(cat).is_none() {
                        return Err(unknown_acl(token));
                    }
                    self.set_rule(true, &format!("@{cat}"));
                } else if let Some(cat) = lower.strip_prefix("-@") {
                    if cat != "all" && category_commands(cat).is_none() {
                        return Err(unknown_acl(token));
                    }
                    self.set_rule(false, &format!("@{cat}"));
                } else if let Some(cmd) = lower.strip_prefix('+') {
                    self.apply_plus_minus(true, cmd, token)?;
                } else if let Some(cmd) = lower.strip_prefix('-') {
                    self.apply_plus_minus(false, cmd, token)?;
                } else {
                    return Err(bad_modifier(token));
                }
            }
        }
        Ok(())
    }
    fn apply_plus_minus(&mut self, allow: bool, cmd: &str, original: &str) -> Result<(), Reply> {
        if cmd.is_empty() || cmd.ends_with('|') || cmd.starts_with('|') {
            return Err(bad_modifier(original));
        }
        let parts: Vec<&str> = cmd.split('|').collect();
        if parts.len() > 2 {
            let valid_sub = subcommand_status(parts[0], parts[1]) == Some(true);
            if valid_sub {
                return Err(Reply::Error(format!(
                    "ERR Error in ACL SETUSER modifier '{original}': Allowing first-arg of a subcommand is not supported"
                )));
            }
            return Err(unknown_acl(original));
        }
        let base = parts[0];
        if !known_command(base) {
            return Err(unknown_acl(original));
        }
        if parts.len() == 2 && subcommand_status(base, parts[1]) == Some(false) {
            return Err(unknown_acl(original));
        }
        self.set_rule(allow, cmd);
        Ok(())
    }
}

fn parse_percent(rest: &str) -> Option<(bool, bool, &str)> {
    let (flags, pat) = rest.split_once('~')?;
    let mut read = false;
    let mut write = false;
    if flags.is_empty() {
        return None;
    }
    for ch in flags.chars() {
        match ch {
            'R' | 'r' => read = true,
            'W' | 'w' => write = true,
            _ => return None,
        }
    }
    if !read && !write {
        return None;
    }
    Some((read, write, pat))
}

fn bad_modifier(token: &str) -> Reply {
    Reply::Error(format!(
        "ERR Error in ACL SETUSER modifier '{token}': Syntax error"
    ))
}
fn unknown_acl(token: &str) -> Reply {
    Reply::Error(format!(
        "ERR Error in ACL SETUSER modifier '{token}': Unknown command or category name in ACL"
    ))
}
fn valid_password_hash(h: &str) -> bool {
    h.len() == 64 && h.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

#[derive(Clone, Debug)]
pub(crate) struct User {
    pub name: String,
    pub enabled: bool,
    pub nopass: bool,
    pub passwords: BTreeSet<String>,
    pub sanitize_payload: bool,
    pub root: Selector,
    pub selectors: Vec<Selector>,
}

impl User {
    pub(crate) fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            enabled: false,
            nopass: false,
            passwords: BTreeSet::new(),
            sanitize_payload: true,
            root: Selector::empty(),
            selectors: Vec::new(),
        }
    }
    pub(crate) fn default_user() -> Self {
        let mut u = Self::new("default");
        u.enabled = true;
        u.nopass = true;
        u.root = Selector::all();
        u
    }
    pub(crate) fn iter_selectors(&self) -> impl Iterator<Item = &Selector> {
        std::iter::once(&self.root).chain(self.selectors.iter())
    }
    pub(crate) fn command_rules(&self) -> String {
        self.root.command_string()
    }
    pub(crate) fn list_line(&self) -> String {
        let mut parts = vec![
            "user".to_string(),
            self.name.clone(),
            if self.enabled { "on" } else { "off" }.to_string(),
        ];
        if self.nopass {
            parts.push("nopass".into());
        }
        parts.push(
            if self.sanitize_payload {
                "sanitize-payload"
            } else {
                "skip-sanitize-payload"
            }
            .into(),
        );
        if !self.nopass {
            for p in &self.passwords {
                parts.push(format!("#{p}"));
            }
        }
        parts.push(self.root.list_fragment());
        for s in &self.selectors {
            parts.push(format!("({})", s.list_fragment()));
        }
        parts.join(" ")
    }
    pub(crate) fn apply_rule(&mut self, token: &str) -> Result<(), Reply> {
        let lower = token.to_ascii_lowercase();
        match lower.as_str() {
            "on" => self.enabled = true,
            "off" => self.enabled = false,
            "nopass" => {
                self.nopass = true;
                self.passwords.clear();
            }
            "resetpass" => {
                self.nopass = false;
                self.passwords.clear();
            }
            "sanitize-payload" => self.sanitize_payload = true,
            "skip-sanitize-payload" => self.sanitize_payload = false,
            "clearselectors" => self.selectors.clear(),
            "reset" => {
                let name = self.name.clone();
                *self = User::new(&name);
            }
            _ => {
                if let Some(pw) = token.strip_prefix('>') {
                    self.nopass = false;
                    self.passwords.insert(hash_password(pw.as_bytes()));
                } else if let Some(h) = token.strip_prefix('#') {
                    if !valid_password_hash(h) {
                        return Err(err(format!(
                            "ERR Error in ACL SETUSER modifier '{token}': The password hash must be exactly 64 characters and contain only lowercase hexadecimal characters"
                        )));
                    }
                    self.nopass = false;
                    self.passwords.insert(h.to_string());
                } else if let Some(pw) = token.strip_prefix('<') {
                    self.passwords.remove(&hash_password(pw.as_bytes()));
                } else if let Some(h) = token.strip_prefix('!') {
                    if !valid_password_hash(h) {
                        return Err(err(format!(
                            "ERR Error in ACL SETUSER modifier '{token}': The password hash must be exactly 64 characters and contain only lowercase hexadecimal characters"
                        )));
                    }
                    self.passwords.remove(h);
                } else {
                    self.root.apply_selector_rule(token)?;
                }
            }
        }
        Ok(())
    }
    pub(crate) fn apply_selector(&mut self, raw: &str) -> Result<(), Reply> {
        let inner = raw
            .strip_prefix('(')
            .and_then(|x| x.strip_suffix(')'))
            .ok_or_else(|| bad_modifier(raw))?;
        let mut selector = Selector::empty();
        for token in inner.split_whitespace() {
            if matches!(
                token.to_ascii_lowercase().as_str(),
                "on" | "off" | "nopass" | "reset" | "clearselectors"
            ) {
                return Err(bad_modifier(raw));
            }
            selector.apply_selector_rule(token).map_err(|e| {
                if let Reply::Error(m) = e
                    && m.contains("Unknown command or category name in ACL")
                {
                    unknown_acl(raw)
                } else {
                    bad_modifier(raw)
                }
            })?;
        }
        self.selectors.push(selector);
        Ok(())
    }
}
