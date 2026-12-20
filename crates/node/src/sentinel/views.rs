//! Sentinel reply shaping and master configuration commands.
use super::*;

impl Sentinel {
    pub(super) fn master_reply(&self, _st: &SentinelState, m: &Master) -> Reply {
        let mut flags = vec![];
        if m.sdown {
            flags.push("s_down");
        }
        if m.odown {
            flags.push("o_down");
        }
        if m.failover.is_some() {
            flags.push("failover_in_progress");
        }
        flags.push("master");
        if !m.link_up {
            flags.push("disconnected");
        }
        Reply::Map(
            vec![
                Reply::bulk("name"),
                Reply::bulk(m.name.as_str()),
                Reply::bulk("ip"),
                Reply::bulk(m.ip.as_str()),
                Reply::bulk("port"),
                Reply::Bulk(m.port.to_string().into_bytes()),
                Reply::bulk("runid"),
                Reply::bulk(m.runid.as_str()),
                Reply::bulk("flags"),
                Reply::bulk(flags.join(",")),
                Reply::bulk("link-pending-commands"),
                Reply::Int(0),
                Reply::bulk("link-refcount"),
                Reply::Int(1),
                Reply::bulk("last-ping-sent"),
                Reply::Int(m.last_ping_sent as i64),
                Reply::bulk("last-ok-ping-reply"),
                Reply::Int(m.last_ok as i64),
                Reply::bulk("last-ping-reply"),
                Reply::Int(m.last_ping_reply as i64),
                Reply::bulk("down-after-milliseconds"),
                Reply::Int(m.down_after_ms as i64),
                Reply::bulk("info-refresh"),
                Reply::Int(m.info_refresh as i64),
                Reply::bulk("role-reported"),
                Reply::bulk(m.role_reported.as_str()),
                Reply::bulk("role-reported-time"),
                Reply::Int(m.info_refresh as i64),
                Reply::bulk("config-epoch"),
                Reply::Int(m.config_epoch as i64),
                Reply::bulk("num-slaves"),
                Reply::Int(m.replicas.len() as i64),
                Reply::bulk("num-other-sentinels"),
                Reply::Int(m.sentinels.len() as i64),
                Reply::bulk("quorum"),
                Reply::Int(m.quorum as i64),
                Reply::bulk("failover-timeout"),
                Reply::Int(m.failover_timeout as i64),
                Reply::bulk("parallel-syncs"),
                Reply::Int(m.parallel_syncs as i64),
            ]
            .into_iter()
            .chain(
                m.notification_script
                    .iter()
                    .flat_map(|s| [Reply::bulk("notification-script"), Reply::bulk(s.as_str())]),
            )
            .chain(m.client_reconfig_script.iter().flat_map(|s| {
                [
                    Reply::bulk("client-reconfig-script"),
                    Reply::bulk(s.as_str()),
                ]
            }))
            .collect(),
        )
    }

    pub(super) fn replica_reply(&self, _st: &SentinelState, _m: &Master, r: &Replica) -> Reply {
        let mut flags = vec![];
        if r.sdown {
            flags.push("s_down");
        }
        if r.master_link_status != "up" {
            flags.push("disconnected");
        }
        if r.role_reported == "master" {
            flags.push("master");
        } else {
            flags.push("slave");
        }
        Reply::Map(vec![
            Reply::bulk("name"),
            Reply::Bulk(format!("{}:{}", r.ip, r.port).into_bytes()),
            Reply::bulk("ip"),
            Reply::bulk(r.ip.as_str()),
            Reply::bulk("port"),
            Reply::Bulk(r.port.to_string().into_bytes()),
            Reply::bulk("runid"),
            Reply::bulk(r.runid.as_str()),
            Reply::bulk("flags"),
            Reply::bulk(flags.join(",")),
            Reply::bulk("link-pending-commands"),
            Reply::Int(0),
            Reply::bulk("link-refcount"),
            Reply::Int(1),
            Reply::bulk("last-ping-sent"),
            Reply::Int(r.last_ping_sent as i64),
            Reply::bulk("last-ok-ping-reply"),
            Reply::Int(r.last_ok as i64),
            Reply::bulk("last-ping-reply"),
            Reply::Int(r.last_ping_reply as i64),
            Reply::bulk("down-after-milliseconds"),
            Reply::Int(_m.down_after_ms as i64),
            Reply::bulk("info-refresh"),
            Reply::Int(r.info_refresh as i64),
            Reply::bulk("role-reported"),
            Reply::bulk(r.role_reported.as_str()),
            Reply::bulk("role-reported-time"),
            Reply::Int(r.info_refresh as i64),
            Reply::bulk("master-link-down-time"),
            Reply::Int(r.master_link_down_since as i64),
            Reply::bulk("master-link-status"),
            Reply::bulk(r.master_link_status.as_str()),
            Reply::bulk("master-host"),
            Reply::bulk(r.master_host.as_str()),
            Reply::bulk("master-port"),
            Reply::Bulk(r.master_port.to_string().into_bytes()),
            Reply::bulk("slave-priority"),
            Reply::Int(r.priority),
            Reply::bulk("slave-repl-offset"),
            Reply::Int(r.repl_offset),
            Reply::bulk("replica-announced"),
            Reply::Int(if r.announced { 1 } else { 0 }),
        ])
    }

    pub(super) fn peer_reply(&self, _st: &SentinelState, m: &Master, p: &Peer) -> Reply {
        let mut flags = vec!["sentinel"];
        if p.down {
            flags.push("s_down");
        }
        if p.master_down {
            flags.push("master_down");
        }
        Reply::Map(vec![
            Reply::bulk("name"),
            Reply::Bulk(format!("{}:{}", p.ip, p.port).into_bytes()),
            Reply::bulk("ip"),
            Reply::bulk(p.ip.as_str()),
            Reply::bulk("port"),
            Reply::Bulk(p.port.to_string().into_bytes()),
            Reply::bulk("runid"),
            Reply::bulk(p.id.as_str()),
            Reply::bulk("flags"),
            Reply::bulk(flags.join(",")),
            Reply::bulk("link-pending-commands"),
            Reply::Int(0),
            Reply::bulk("link-refcount"),
            Reply::Int(1),
            Reply::bulk("last-ping-sent"),
            Reply::Int(p.last_ping_sent as i64),
            Reply::bulk("last-ok-ping-reply"),
            Reply::Int(p.last_ok as i64),
            Reply::bulk("last-ping-reply"),
            Reply::Int(p.last_ping_reply as i64),
            Reply::bulk("down-after-milliseconds"),
            Reply::Int(m.down_after_ms as i64),
            Reply::bulk("info-refresh"),
            Reply::Int(0),
            Reply::bulk("role-reported"),
            Reply::bulk("sentinel"),
            Reply::bulk("role-reported-time"),
            Reply::Int(0),
            Reply::bulk("master-link-down-time"),
            Reply::Int(0),
            Reply::bulk("master-link-status"),
            Reply::bulk("ok"),
            Reply::bulk("master-host"),
            Reply::bulk(m.ip.as_str()),
            Reply::bulk("master-port"),
            Reply::Bulk(m.port.to_string().into_bytes()),
            Reply::bulk("slave-priority"),
            Reply::Int(0),
            Reply::bulk("slave-repl-offset"),
            Reply::Int(0),
            Reply::bulk("replica-announced"),
            Reply::Int(0),
            Reply::bulk("last-hello-message"),
            Reply::Int(p.last_hello as i64),
            Reply::bulk("voted-leader"),
            Reply::Bulk(p.leader.clone().unwrap_or_else(|| "*".into()).into_bytes()),
            Reply::bulk("voted-leader-epoch"),
            Reply::Int(p.leader_epoch as i64),
        ])
    }

    fn script_contains_controls(s: &str) -> bool {
        s.chars().any(|c| c.is_control())
    }
    fn script_executable(path: &str) -> bool {
        let Ok(meta) = std::fs::metadata(path) else {
            return false;
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            meta.is_file() && meta.permissions().mode() & 0o111 != 0
        }
        #[cfg(not(unix))]
        {
            meta.is_file()
        }
    }
    pub(super) fn set_master(&self, name: &str, args: &[Vec<u8>]) -> Reply {
        let mut st = self.state.lock().unwrap();
        let deny_scripts = st.deny_scripts_reconfig;
        let Some(current) = st.masters.get(name).cloned() else {
            return Reply::err("ERR No such master with that name");
        };
        let mut updated = current;
        let mut i = 0;
        while i + 1 < args.len() {
            let opt = String::from_utf8_lossy(&args[i]).to_ascii_lowercase();
            let val = String::from_utf8_lossy(&args[i + 1]).to_string();
            match opt.as_str() {
                "down-after-milliseconds" => match val.parse::<u64>() {
                    Ok(v) if v > 0 => updated.down_after_ms = v,
                    _ => {
                        return Reply::Error(format!(
                            "ERR Invalid argument '{val}' for SENTINEL SET 'down-after-milliseconds'"
                        ));
                    }
                },
                "failover-timeout" => match val.parse::<u64>() {
                    Ok(v) if v > 0 => updated.failover_timeout = v,
                    _ => {
                        return Reply::Error(format!(
                            "ERR Invalid argument '{val}' for SENTINEL SET 'failover-timeout'"
                        ));
                    }
                },
                "parallel-syncs" => match val.parse::<usize>() {
                    Ok(v) if v > 0 => updated.parallel_syncs = v,
                    _ => {
                        return Reply::Error(format!(
                            "ERR Invalid argument '{val}' for SENTINEL SET 'parallel-syncs'"
                        ));
                    }
                },
                "quorum" => match val.parse::<usize>() {
                    Ok(v) if v > 0 => updated.quorum = v,
                    _ => {
                        return Reply::Error(format!(
                            "ERR Invalid argument '{val}' for SENTINEL SET 'quorum'"
                        ));
                    }
                },
                "auth-pass" => updated.auth_pass = (!val.is_empty()).then_some(val),
                "auth-user" => updated.auth_user = (!val.is_empty()).then_some(val),
                "notification-script" => {
                    if deny_scripts {
                        return Reply::err(
                            "ERR Reconfiguration of scripts path is denied for security reasons. Check the deny-scripts-reconfig configuration directive in your Sentinel configuration",
                        );
                    }
                    if Self::script_contains_controls(&val) {
                        return Reply::err(
                            "ERR notification-script must not contain control characters",
                        );
                    }
                    if !val.is_empty() && !Self::script_executable(&val) {
                        return Reply::err(
                            "ERR Notification script seems non existing or non executable",
                        );
                    }
                    updated.notification_script = (!val.is_empty()).then_some(val);
                }
                "client-reconfig-script" => {
                    if deny_scripts {
                        return Reply::err(
                            "ERR Reconfiguration of scripts path is denied for security reasons. Check the deny-scripts-reconfig configuration directive in your Sentinel configuration",
                        );
                    }
                    if Self::script_contains_controls(&val) {
                        return Reply::err(
                            "ERR client-reconfig-script must not contain control characters",
                        );
                    }
                    if !val.is_empty() && !Self::script_executable(&val) {
                        return Reply::err(
                            "ERR Client reconfiguration script seems non existing or non executable",
                        );
                    }
                    updated.client_reconfig_script = (!val.is_empty()).then_some(val);
                }
                _ => {
                    return Reply::Error(format!(
                        "ERR Unknown option or number of arguments for SENTINEL SET '{opt}'"
                    ));
                }
            }
            i += 2;
        }
        st.masters.insert(name.to_string(), updated);
        drop(st);
        let _ = self.rewrite_config();
        Reply::Status("OK")
    }

    pub(super) fn config_command(&self, args: &[Vec<u8>]) -> Reply {
        let sub = args
            .first()
            .map(|x| x.to_ascii_uppercase())
            .unwrap_or_default();
        match sub.as_slice() {
            b"GET" if args.len() >= 2 => {
                let st = self.state.lock().unwrap();
                let mut vals: Vec<(String, String)> = vec![
                    (
                        "resolve-hostnames".into(),
                        if st.resolve_hostnames { "yes" } else { "no" }.into(),
                    ),
                    (
                        "announce-hostnames".into(),
                        if st.announce_hostnames { "yes" } else { "no" }.into(),
                    ),
                    (
                        "announce-ip".into(),
                        st.announce_ip.clone().unwrap_or_default(),
                    ),
                    (
                        "announce-port".into(),
                        st.announce_port
                            .map(|p| p.to_string())
                            .unwrap_or_else(|| "0".into()),
                    ),
                    (
                        "sentinel-user".into(),
                        st.sentinel_user.clone().unwrap_or_default(),
                    ),
                    (
                        "sentinel-pass".into(),
                        st.sentinel_pass.clone().unwrap_or_default(),
                    ),
                    (
                        "loglevel".into(),
                        st.config
                            .get("loglevel")
                            .cloned()
                            .unwrap_or_else(|| "notice".into()),
                    ),
                ];
                if let Some(v) = st.config.get("tls-verify-hostnames") {
                    vals.push(("tls-verify-hostnames".into(), v.clone()));
                }
                let mut seen = std::collections::BTreeSet::new();
                let mut pairs = vec![];
                for pat in &args[1..] {
                    let pattern = String::from_utf8_lossy(pat).to_lowercase();
                    for (k, v) in &vals {
                        if glob(&pattern, k) && seen.insert(k.clone()) {
                            pairs.push(Reply::bulk(k.as_str()));
                            pairs.push(Reply::bulk(v.as_str()));
                        }
                    }
                }
                Reply::Map(pairs)
            }
            b"SET" if args.len() >= 2 => {
                if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
                    return Reply::err("ERR Missing argument");
                }
                let mut st = self.state.lock().unwrap();
                let mut seen = std::collections::BTreeSet::new();
                let mut changes: Vec<(String, String)> = vec![];
                for pair in args[1..].chunks_exact(2) {
                    let k = String::from_utf8_lossy(&pair[0]).to_ascii_lowercase();
                    let v = String::from_utf8_lossy(&pair[1]).to_string();
                    if !seen.insert(k.clone()) {
                        return Reply::Error(format!("ERR Duplicate argument '{k}'"));
                    }
                    if !matches!(
                        k.as_str(),
                        "announce-ip"
                            | "announce-port"
                            | "resolve-hostnames"
                            | "announce-hostnames"
                            | "deny-scripts-reconfig"
                            | "sentinel-user"
                            | "sentinel-pass"
                            | "loglevel"
                            | "tls-verify-hostnames"
                    ) {
                        return Reply::Error(format!("ERR Invalid argument '{k}'"));
                    }
                    let valid_bool = matches!(
                        v.to_ascii_lowercase().as_str(),
                        "yes" | "no" | "1" | "0" | "true" | "false" | "on" | "off"
                    );
                    match k.as_str() {
                        "resolve-hostnames"
                        | "announce-hostnames"
                        | "deny-scripts-reconfig"
                        | "tls-verify-hostnames" => {
                            if !valid_bool {
                                return Reply::Error(format!(
                                    "ERR Invalid value '{v}' for option '{k}'"
                                ));
                            }
                        }
                        "announce-port" => {
                            if v.parse::<u16>().is_err() {
                                return Reply::Error(format!(
                                    "ERR Invalid value '{v}' for option '{k}'"
                                ));
                            }
                        }
                        "announce-ip" => {
                            if v.chars().any(char::is_control) {
                                return Reply::err(
                                    "ERR announce-ip must not contain control characters",
                                );
                            }
                        }
                        "loglevel"
                            if !matches!(
                                v.to_ascii_lowercase().as_str(),
                                "debug" | "verbose" | "notice" | "warning"
                            ) =>
                        {
                            return Reply::Error(format!(
                                "ERR Invalid value '{v}' for option '{k}'"
                            ));
                        }
                        "loglevel" => {}
                        _ => {}
                    }
                    if k == "deny-scripts-reconfig"
                        && st.deny_scripts_reconfig
                        && matches!(
                            v.to_ascii_lowercase().as_str(),
                            "no" | "0" | "false" | "off"
                        )
                    {
                        return Reply::err(
                            "ERR Sentinel is configured with deny-scripts-reconfig yes",
                        );
                    }
                    changes.push((k, v));
                }
                for (k, v) in changes {
                    let yes =
                        matches!(v.to_ascii_lowercase().as_str(), "yes" | "1" | "true" | "on");
                    match k.as_str() {
                        "announce-ip" => st.announce_ip = (!v.is_empty()).then_some(v),
                        "announce-port" => {
                            let p: u16 = v.parse().unwrap_or(0);
                            st.announce_port = (p != 0).then_some(p);
                        }
                        "resolve-hostnames" => st.resolve_hostnames = yes,
                        "announce-hostnames" => st.announce_hostnames = yes,
                        "deny-scripts-reconfig" => st.deny_scripts_reconfig = yes,
                        "sentinel-user" => st.sentinel_user = (!v.is_empty()).then_some(v),
                        "sentinel-pass" => st.sentinel_pass = (!v.is_empty()).then_some(v),
                        _ => {
                            st.config.insert(k, v);
                        }
                    }
                }
                drop(st);
                let _ = self.rewrite_config();
                Reply::Status("OK")
            }
            _ => Reply::err(
                "ERR Only SENTINEL CONFIG GET <param> [<param> ...] / SET <param> <value> [<param> <value> ...] are supported.",
            ),
        }
    }
}
