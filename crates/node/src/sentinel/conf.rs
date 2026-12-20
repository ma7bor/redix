//! Sentinel configuration parsing and canonical atomic rewrite.
use super::*;
use std::{
    fs,
    io::{self, Write},
    path::Path,
};

pub struct Parsed {
    pub my_id: Option<String>,
    pub current_epoch: u64,
    pub masters: BTreeMap<String, Master>,
    pub config: BTreeMap<String, String>,
    pub announce_ip: Option<String>,
    pub announce_port: Option<u16>,
    pub resolve_hostnames: bool,
    pub announce_hostnames: bool,
    pub sentinel_user: Option<String>,
    pub sentinel_pass: Option<String>,
    pub deny_scripts_reconfig: bool,
}

fn decode_escape(chars: &[char], i: &mut usize) -> char {
    if *i >= chars.len() {
        return '\\';
    }
    let c = chars[*i];
    *i += 1;
    match c {
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        'a' => '\x07',
        'b' => '\x08',
        'x' => {
            let mut v = 0u32;
            let mut n = 0;
            while n < 2 && *i < chars.len() {
                if let Some(d) = chars[*i].to_digit(16) {
                    v = v * 16 + d;
                    *i += 1;
                    n += 1;
                } else {
                    break;
                }
            }
            if n == 2 {
                char::from_u32(v).unwrap_or('\0')
            } else {
                'x'
            }
        }
        other => other,
    }
}

pub fn repr_arg(value: &str) -> String {
    let bytes = value.as_bytes();
    let needs = bytes.iter().any(|&b| {
        matches!(b, b'\\' | b'"' | b'\n' | b'\r' | b'\t' | 0x07 | 0x08)
            || !(0x20..=0x7e).contains(&b)
            || b.is_ascii_whitespace()
    });
    if !needs {
        return value.to_string();
    }
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for &b in bytes {
        match b {
            b'\\' | b'"' => {
                out.push('\\');
                out.push(b as char);
            }
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            0x07 => out.push_str("\\a"),
            0x08 => out.push_str("\\b"),
            0x20..=0x7e => out.push(b as char),
            _ => out.push_str(&format!("\\x{b:02x}")),
        }
    }
    out.push('"');
    out
}

pub fn split(line: &str) -> Vec<String> {
    let chars: Vec<char> = line.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        while i < chars.len() && chars[i].is_whitespace() {
            i += 1;
        }
        if i >= chars.len() || chars[i] == '#' {
            break;
        }
        let mut cur = String::new();
        let mut started = false;
        let mut quote: Option<char> = None;
        while i < chars.len() {
            let c = chars[i];
            if let Some(q) = quote {
                if c == q {
                    quote = None;
                    i += 1;
                } else if c == '\\' {
                    i += 1;
                    cur.push(decode_escape(&chars, &mut i));
                } else {
                    cur.push(c);
                    i += 1;
                }
                continue;
            }
            if c == '"' || c == '\'' {
                quote = Some(c);
                started = true;
                i += 1;
            } else if c == '#' {
                i = chars.len();
                break;
            } else if c.is_whitespace() {
                break;
            } else if c == '\\' {
                started = true;
                i += 1;
                cur.push(decode_escape(&chars, &mut i));
            } else {
                cur.push(c);
                started = true;
                i += 1;
            }
        }
        if quote.is_some() {
            // Keep the partial token, matching Redis' lenient config parser.
        }
        if started {
            out.push(cur);
        }
    }
    out
}

pub fn parse(path: &Path) -> io::Result<Parsed> {
    let text = fs::read_to_string(path).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!(
                "Can't open or read sentinel config '{}': {e}",
                path.display()
            ),
        )
    })?;
    let now = now_ms();
    let mut p = Parsed {
        my_id: None,
        current_epoch: 0,
        masters: BTreeMap::new(),
        config: BTreeMap::new(),
        announce_ip: None,
        announce_port: None,
        resolve_hostnames: false,
        announce_hostnames: false,
        sentinel_user: None,
        sentinel_pass: None,
        deny_scripts_reconfig: false,
    };
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let toks = split(line);
        if toks.is_empty() {
            continue;
        }
        if !toks[0].eq_ignore_ascii_case("sentinel") {
            let key = toks[0].to_ascii_lowercase();
            let val = toks[1..].join(" ");
            p.config.insert(key, val);
            continue;
        }
        if toks.len() < 2 {
            continue;
        }
        let sub = toks[1].to_ascii_lowercase();
        match sub.as_str() {
            "monitor" if toks.len() >= 6 => {
                let name = toks[2].clone();
                let ip = toks[3].clone();
                let port: u16 = toks[4]
                    .parse()
                    .map_err(|_| io::Error::other("invalid sentinel monitor port"))?;
                let quorum: usize = toks[5]
                    .parse()
                    .map_err(|_| io::Error::other("invalid sentinel quorum"))?;
                p.masters
                    .insert(name.clone(), Master::new(&name, &ip, port, quorum, now));
            }
            "down-after-milliseconds" if toks.len() >= 4 => {
                if let Some(m) = p.masters.get_mut(&toks[2])
                    && let Ok(v) = toks[3].parse::<u64>()
                    && v > 0
                {
                    m.down_after_ms = v;
                }
            }
            "failover-timeout" if toks.len() >= 4 => {
                if let Some(m) = p.masters.get_mut(&toks[2])
                    && let Ok(v) = toks[3].parse::<u64>()
                    && v > 0
                {
                    m.failover_timeout = v;
                }
            }
            "parallel-syncs" if toks.len() >= 4 => {
                if let Some(m) = p.masters.get_mut(&toks[2])
                    && let Ok(v) = toks[3].parse::<usize>()
                    && v > 0
                {
                    m.parallel_syncs = v;
                }
            }
            "auth-pass" if toks.len() >= 4 => {
                if let Some(m) = p.masters.get_mut(&toks[2]) {
                    m.auth_pass = Some(toks[3].clone());
                }
            }
            "auth-user" if toks.len() >= 4 => {
                if let Some(m) = p.masters.get_mut(&toks[2]) {
                    m.auth_user = Some(toks[3].clone());
                }
            }
            "notification-script" if toks.len() >= 4 => {
                if let Some(m) = p.masters.get_mut(&toks[2]) {
                    m.notification_script = Some(toks[3..].join(" "));
                }
            }
            "client-reconfig-script" if toks.len() >= 4 => {
                if let Some(m) = p.masters.get_mut(&toks[2]) {
                    m.client_reconfig_script = Some(toks[3..].join(" "));
                }
            }
            "config-epoch" if toks.len() >= 4 => {
                if let Some(m) = p.masters.get_mut(&toks[2])
                    && let Ok(v) = toks[3].parse::<u64>()
                {
                    m.config_epoch = v;
                }
            }
            "leader-epoch" if toks.len() >= 4 => {
                if let Some(m) = p.masters.get_mut(&toks[2])
                    && let Ok(v) = toks[3].parse::<u64>()
                {
                    m.leader_epoch = v;
                }
            }
            "known-replica" | "known-slave" if toks.len() >= 5 => {
                let ip = toks[3].clone();
                let port: u16 = toks[4].parse().unwrap_or(0);
                if let Some(m) = p.masters.get_mut(&toks[2])
                    && port != 0
                {
                    m.replicas.insert(
                        Master::addr_key(&ip, port),
                        Replica {
                            ip,
                            port,
                            role_reported: "slave".into(),
                            master_link_status: "down".into(),
                            last_ok: now,
                            ..Replica::default()
                        },
                    );
                }
            }
            "known-sentinel" if toks.len() >= 5 => {
                let ip = toks[3].clone();
                let port: u16 = toks[4].parse().unwrap_or(0);
                let id = toks.get(5).cloned().unwrap_or_default();
                if let Some(m) = p.masters.get_mut(&toks[2])
                    && port != 0
                    && !id.is_empty()
                {
                    m.sentinels.insert(
                        id.clone(),
                        Peer {
                            id,
                            ip,
                            port,
                            last_hello: now,
                            last_ok: now,
                            last_ping_sent: 0,
                            last_ping_reply: 0,
                            down: false,
                            master_down: false,
                            leader: None,
                            leader_epoch: 0,
                            last_master_down_reply: 0,
                        },
                    );
                }
            }
            "current-epoch" if toks.len() >= 3 => {
                p.current_epoch = toks[2].parse().unwrap_or(0);
            }
            "myid" if toks.len() >= 3 => p.my_id = Some(toks[2].clone()),
            "announce-ip" if toks.len() >= 3 => {
                p.announce_ip = Some(toks[2].clone());
            }
            "announce-port" if toks.len() >= 3 => {
                p.announce_port = toks[2].parse().ok();
            }
            "resolve-hostnames" if toks.len() >= 3 => {
                p.resolve_hostnames = matches!(toks[2].as_str(), "yes" | "1" | "true");
            }
            "announce-hostnames" if toks.len() >= 3 => {
                p.announce_hostnames = matches!(toks[2].as_str(), "yes" | "1" | "true");
            }
            "sentinel-user" if toks.len() >= 3 => p.sentinel_user = Some(toks[2].clone()),
            "sentinel-pass" if toks.len() >= 3 => p.sentinel_pass = Some(toks[2].clone()),
            "deny-scripts-reconfig" if toks.len() >= 3 => {
                p.deny_scripts_reconfig = matches!(toks[2].as_str(), "yes" | "1" | "true");
            }
            _ => {}
        }
    }
    Ok(p)
}

pub fn render(sentinel: &Sentinel, st: &SentinelState) -> String {
    let q = repr_arg;
    let mut out = String::new();
    out.push_str("# Generated by Redix Sentinel\n");
    out.push_str(&format!("port {}\n", sentinel.port));
    if !sentinel.bind.is_empty() {
        out.push_str(&format!("bind {}\n", sentinel.bind));
    }
    out.push_str(&format!("dir {}\n", q(&sentinel.dir.display().to_string())));
    for (k, v) in &st.config {
        if matches!(k.as_str(), "loglevel" | "tls-verify-hostnames") {
            out.push_str(&format!("{k} {}\n", q(v)));
        }
    }
    out.push_str(&format!("sentinel myid {}\n", st.my_id));
    out.push_str(&format!("sentinel current-epoch {}\n", st.current_epoch));
    if let Some(ip) = &st.announce_ip {
        out.push_str(&format!("sentinel announce-ip {}\n", q(ip)));
    }
    if let Some(port) = st.announce_port {
        out.push_str(&format!("sentinel announce-port {port}\n"));
    }
    out.push_str(&format!(
        "sentinel resolve-hostnames {}\n",
        if st.resolve_hostnames { "yes" } else { "no" }
    ));
    out.push_str(&format!(
        "sentinel announce-hostnames {}\n",
        if st.announce_hostnames { "yes" } else { "no" }
    ));
    out.push_str(&format!(
        "sentinel deny-scripts-reconfig {}\n",
        if st.deny_scripts_reconfig {
            "yes"
        } else {
            "no"
        }
    ));
    if let Some(u) = &st.sentinel_user {
        out.push_str(&format!("sentinel sentinel-user {}\n", q(u)));
    }
    if let Some(p) = &st.sentinel_pass {
        out.push_str(&format!("sentinel sentinel-pass {}\n", q(p)));
    }
    for (name, m) in &st.masters {
        let qn = q(name);
        out.push_str(&format!(
            "sentinel monitor {} {} {} {}\n",
            qn,
            q(&m.ip),
            m.port,
            m.quorum
        ));
        if let Some(p) = &m.auth_pass {
            out.push_str(&format!("sentinel auth-pass {} {}\n", qn, q(p)));
        }
        if let Some(u) = &m.auth_user {
            out.push_str(&format!("sentinel auth-user {} {}\n", qn, q(u)));
        }
        out.push_str(&format!(
            "sentinel down-after-milliseconds {} {}\n",
            qn, m.down_after_ms
        ));
        out.push_str(&format!(
            "sentinel failover-timeout {} {}\n",
            qn, m.failover_timeout
        ));
        out.push_str(&format!(
            "sentinel parallel-syncs {} {}\n",
            qn, m.parallel_syncs
        ));
        if let Some(s) = &m.notification_script {
            out.push_str(&format!("sentinel notification-script {} {}\n", qn, q(s)));
        }
        if let Some(s) = &m.client_reconfig_script {
            out.push_str(&format!(
                "sentinel client-reconfig-script {} {}\n",
                qn,
                q(s)
            ));
        }
        out.push_str(&format!(
            "sentinel config-epoch {} {}\n",
            qn, m.config_epoch
        ));
        out.push_str(&format!(
            "sentinel leader-epoch {} {}\n",
            qn, m.leader_epoch
        ));
        for r in m.replicas.values() {
            out.push_str(&format!(
                "sentinel known-replica {} {} {}\n",
                qn,
                q(&r.ip),
                r.port
            ));
        }
        for p in m.sentinels.values() {
            out.push_str(&format!(
                "sentinel known-sentinel {} {} {} {}\n",
                qn,
                q(&p.ip),
                p.port,
                p.id
            ));
        }
    }
    out
}

pub fn write_atomic(path: &Path, text: &str) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = path
        .file_name()
        .map(|x| x.to_string_lossy().to_string())
        .unwrap_or_else(|| "sentinel.conf".into());
    let tmp = parent.join(format!(".{name}.{}.tmp", std::process::id()));
    let result = (|| -> io::Result<()> {
        let mut f = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp)?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
        drop(f);
        fs::rename(&tmp, path)?;
        fs::File::open(parent)?.sync_all()
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}
