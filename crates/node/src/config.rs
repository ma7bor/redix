//! Redis-compatible command line and configuration file parsing.
use rr_kernel::{LeapHandling, RedisCompat, TrueTimeConfig};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

#[derive(Debug, Clone)]
pub struct Config {
    pub port: u16,
    pub bind: String,
    pub shards: usize,
    pub journal: Option<PathBuf>,
    pub aof: Option<PathBuf>,
    pub rdb: Option<PathBuf>,
    pub replica_of: Option<(String, u16)>,
    pub tls_port: Option<u16>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub tls_ca: Option<PathBuf>,
    pub tls_auth: bool,
    pub sentinel: Option<PathBuf>,
    pub sentinel_mode: bool,
    pub aclfile: Option<PathBuf>,
    pub dir: PathBuf,
    pub cluster_enabled: bool,
    pub cluster_config_file: PathBuf,
    pub cluster_node_timeout: u64,
    pub cluster_port: Option<u16>,
    pub cluster_announce_ip: Option<String>,
    pub cluster_announce_port: Option<u16>,
    pub cluster_announce_bus_port: Option<u16>,
    pub cluster_announce_hostname: Option<String>,
    pub cluster_require_full_coverage: bool,
    pub cluster_allow_reads_when_down: bool,
    pub cluster_replica_no_failover: bool,
    pub clock: TrueTimeConfig,
    pub compat: RedisCompat,
    pub map: BTreeMap<String, Vec<u8>>,
}

impl Config {
    pub fn parse(args: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut cli: Vec<(String, Vec<u8>)> = vec![];
        let mut positional: Vec<String> = vec![];
        let mut args: Vec<String> = args.collect();
        let mut i = 0;
        while i < args.len() {
            let arg = std::mem::take(&mut args[i]);
            i += 1;
            if let Some(body) = arg.strip_prefix("--") {
                let (key, val) = if let Some((k, v)) = body.split_once('=') {
                    (k.to_ascii_lowercase(), Some(v.to_string()))
                } else {
                    (body.to_ascii_lowercase(), None)
                };
                let value = if let Some(v) = val {
                    v
                } else if key == "sentinel" {
                    if i < args.len() && !args[i].starts_with("--") {
                        let v = std::mem::take(&mut args[i]);
                        i += 1;
                        v
                    } else {
                        String::new()
                    }
                } else if key == "replicaof" {
                    if i + 1 < args.len()
                        && !args[i].starts_with("--")
                        && !args[i + 1].starts_with("--")
                    {
                        let host = std::mem::take(&mut args[i]);
                        let port = std::mem::take(&mut args[i + 1]);
                        i += 2;
                        format!("{host} {port}")
                    } else if i < args.len() && !args[i].starts_with("--") {
                        let host = std::mem::take(&mut args[i]);
                        i += 1;
                        host
                    } else {
                        return Err("expected --replicaof host port".into());
                    }
                } else if i < args.len() {
                    let v = std::mem::take(&mut args[i]);
                    i += 1;
                    v
                } else {
                    return Err("expected option value".into());
                };
                cli.push((key, value.into_bytes()));
            } else if !arg.is_empty() {
                positional.push(arg);
            }
        }
        let config_file = positional.first().map(PathBuf::from);
        let mut map: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        if let Some(path) = &config_file {
            parse_file(path, &mut map, 0)?;
        }
        for (k, v) in &cli {
            if !matches!(
                k.as_str(),
                "sentinel"
                    | "journal"
                    | "aof"
                    | "rdb"
                    | "shards"
                    | "replica-of"
                    | "tls-cert-file"
                    | "tls-key-file"
                    | "tls-ca-cert-file"
                    | "tls-auth-clients"
                    | "tls-port"
                    | "aclfile"
                    | "bind"
            ) {
                map.insert(k.clone(), v.clone());
            }
            map.insert(format!("__cli_{k}"), v.clone());
        }
        // Keep the core keys available for CONFIG GET and for extraction below.
        for (k, v) in &cli {
            if matches!(
                k.as_str(),
                "bind"
                    | "aclfile"
                    | "tls-port"
                    | "tls-cert-file"
                    | "tls-key-file"
                    | "tls-ca-cert-file"
                    | "tls-auth-clients"
            ) {
                map.insert(k.clone(), v.clone());
            }
        }
        let early_sentinel_mode = cli.iter().any(|(k, _)| k == "sentinel");
        let early_sentinel_arg = cli
            .iter()
            .rev()
            .find(|(k, _)| k == "sentinel")
            .map(|(_, v)| String::from_utf8_lossy(v).to_string())
            .filter(|v| !v.is_empty());
        let early_sentinel = early_sentinel_arg.map(PathBuf::from).or_else(|| {
            if early_sentinel_mode {
                config_file.clone()
            } else {
                None
            }
        });
        if let Some(path) = &early_sentinel {
            parse_file(path, &mut map, 0)?;
        }
        let get = |key: &str| -> Option<String> {
            cli.iter()
                .rev()
                .find(|(k, _)| k == key)
                .map(|(_, v)| String::from_utf8_lossy(v).to_string())
                .or_else(|| map.get(key).map(|v| String::from_utf8_lossy(v).to_string()))
        };
        let get_cli = |key: &str| -> Option<String> {
            cli.iter()
                .rev()
                .find(|(k, _)| k == key)
                .map(|(_, v)| String::from_utf8_lossy(v).to_string())
        };
        let compat = match get("redis-compat-version") {
            Some(value) => RedisCompat::parse(&value).ok_or_else(|| {
                format!(
                    "invalid redis-compat-version '{value}' (expected 7.4.7, 8.12.0, 8.12.1 or 8.12.2)"
                )
            })?,
            None => RedisCompat::default(),
        };
        let bool_val = |s: Option<String>, default: bool| match s {
            None => default,
            Some(v) => matches!(
                v.to_ascii_lowercase().as_str(),
                "yes" | "on" | "1" | "true" | "enabled"
            ),
        };
        let port: u16 = get("port")
            .unwrap_or_else(|| "6380".into())
            .parse()
            .map_err(|_| "invalid port")?;
        let bind = get("bind").unwrap_or_else(|| "127.0.0.1".into());
        let shards: usize = match get_cli("shards").or_else(|| get("shards")) {
            Some(v) => v.parse().map_err(|_| "invalid shards")?,
            None => std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
                .min(64),
        };
        if !(1..=64).contains(&shards) {
            return Err("expected 1..64 shards".into());
        }
        let dir = PathBuf::from(get("dir").unwrap_or_else(|| ".".into()));
        let explicit_journal = get_cli("journal").or_else(|| get("journal"));
        let explicit_aof = get_cli("aof").or_else(|| get("aof"));
        let explicit_rdb = get_cli("rdb").or_else(|| get("rdb"));
        let has_explicit_aof = explicit_aof.is_some();
        let has_explicit_rdb = explicit_rdb.is_some();
        let appendonly = bool_val(get("appendonly"), false);
        let aof = match explicit_aof {
            Some(p) => Some(PathBuf::from(p)),
            None if appendonly => {
                let dirname = get("appenddirname").unwrap_or_else(|| "appendonlydir".into());
                let d = dir.join(dirname);
                let manifest = fs::read_dir(&d).ok().and_then(|rd| {
                    rd.filter_map(|e| e.ok())
                        .map(|e| e.path())
                        .find(|p| p.to_string_lossy().ends_with(".manifest"))
                });
                Some(manifest.unwrap_or_else(|| {
                    let name = get("appendfilename").unwrap_or_else(|| "appendonly.aof".into());
                    dir.join(name)
                }))
            }
            None => None,
        };
        let rdb = match explicit_rdb {
            Some(p) => Some(PathBuf::from(p)),
            None if map.contains_key("dbfilename") => {
                let name = get("dbfilename").unwrap_or_else(|| "dump.rdb".into());
                Some(if Path::new(&name).is_absolute() {
                    PathBuf::from(name)
                } else {
                    dir.join(name)
                })
            }
            None => None,
        };
        let replica_of = match get("replicaof").or_else(|| get("slaveof")) {
            Some(v) => {
                let parts: Vec<&str> = v.split_whitespace().collect();
                if parts.len() >= 2 {
                    Some((
                        parts[0].to_string(),
                        parts[1].parse().map_err(|_| "invalid replicaof")?,
                    ))
                } else {
                    Some((
                        "127.0.0.1".into(),
                        parts[0].parse().map_err(|_| "invalid replicaof")?,
                    ))
                }
            }
            None => get_cli("replica-of")
                .filter(|v| !v.is_empty())
                .map(|v| {
                    Ok::<_, String>((
                        "127.0.0.1".to_string(),
                        v.parse::<u16>().map_err(|_| "invalid replica-of")?,
                    ))
                })
                .transpose()?,
        };
        let tls_port = match get("tls-port") {
            Some(v) if v != "0" && !v.is_empty() => {
                Some(v.parse().map_err(|_| "invalid tls-port")?)
            }
            _ => None,
        };
        let tls_cert = get("tls-cert-file")
            .filter(|x| !x.is_empty())
            .map(PathBuf::from);
        let tls_key = get("tls-key-file")
            .filter(|x| !x.is_empty())
            .map(PathBuf::from);
        let tls_ca = get("tls-ca-cert-file")
            .filter(|x| !x.is_empty())
            .map(PathBuf::from);
        let tls_auth = bool_val(get("tls-auth-clients"), false);
        let sentinel_mode = early_sentinel_mode;
        let sentinel = early_sentinel;
        let aclfile = get("aclfile").filter(|x| !x.is_empty()).map(PathBuf::from);
        let clock_mode = get_cli("truetime")
            .or_else(|| get_cli("truetime-enabled"))
            .or_else(|| get("redix-clock-mode"))
            .or_else(|| get("truetime-enabled"))
            .or_else(|| get("truetime"))
            .unwrap_or_else(|| "legacy".into())
            .to_ascii_lowercase();
        let clock_enabled = match clock_mode.as_str() {
            "legacy" | "off" | "no" | "false" | "disabled" => false,
            "bounded" | "truetime" | "on" | "yes" | "true" | "enabled" => true,
            _ => return Err("invalid redix-clock-mode".into()),
        };
        let number = |key: &str, default: u64| -> Result<u64, String> {
            match get(key) {
                Some(v) => v.parse::<u64>().map_err(|_| format!("invalid {key}")),
                None => Ok(default),
            }
        };
        let clock_leap = get("redix-clock-leap-handling").unwrap_or_else(|| "slew".into());
        let leap_handling = LeapHandling::parse(&clock_leap)
            .ok_or_else(|| "invalid redix-clock-leap-handling".to_string())?;
        if let Some(v) = get("redix-commit-wait-timestamp")
            && !v.eq_ignore_ascii_case("latest")
        {
            return Err("redix-commit-wait-timestamp must be latest".into());
        }
        let clock = TrueTimeConfig {
            enabled: clock_enabled,
            source: get("redix-clock-source").unwrap_or_else(|| "manual".into()),
            base_error_us: number("redix-clock-base-error-us", 500)?,
            drift_ppm: number("redix-clock-drift-ppm", 15)?,
            max_sync_age_ms: number("redix-clock-max-sync-age-ms", 30_000)?,
            max_clock_error_us: number("redix-clock-max-clock-error-us", 1_000)?,
            interval_width_us: number("redix-clock-interval-width-us", 2_000)?,
            leap_handling,
            trusted_states: get("redix-clock-trusted-states")
                .unwrap_or_else(|| "synchronized,free_running".into()),
            commit_wait: bool_val(
                get("redix-commit-wait").or_else(|| get("truetime-commit-wait")),
                false,
            ),
            max_wait_ms: number("redix-commit-wait-max-ms", 4)?,
            trace_file: get("redix-clock-trace-file")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
        };
        let cluster_enabled = bool_val(get("cluster-enabled"), false);
        let cluster_node_timeout: u64 = get("cluster-node-timeout")
            .unwrap_or_else(|| "15000".into())
            .parse()
            .map_err(|_| "invalid cluster-node-timeout")?;
        let cluster_port = get("cluster-port")
            .and_then(|v| v.parse::<u16>().ok())
            .filter(|p| *p != 0);
        let cluster_cfg_name = get("cluster-config-file").unwrap_or_else(|| "nodes.conf".into());
        let cluster_config_file = if Path::new(&cluster_cfg_name).is_absolute() {
            PathBuf::from(cluster_cfg_name)
        } else {
            dir.join(cluster_cfg_name)
        };
        let cluster_announce_port = get("cluster-announce-port")
            .and_then(|v| v.parse::<u16>().ok())
            .filter(|p| *p != 0);
        let cluster_announce_bus_port = get("cluster-announce-bus-port")
            .and_then(|v| v.parse::<u16>().ok())
            .filter(|p| *p != 0);
        if let Some(v) = get("lua-time-limit") {
            v.trim()
                .parse::<u64>()
                .map_err(|_| "invalid lua-time-limit".to_string())?;
        }
        rr_engine::parse_memory_bytes(get("maxmemory").unwrap_or_else(|| "0".into()).as_bytes())
            .ok_or_else(|| "invalid maxmemory".to_string())?;
        rr_engine::MemoryPolicy::parse(
            &get("maxmemory-policy").unwrap_or_else(|| "noeviction".into()),
        )
        .ok_or_else(|| "invalid maxmemory-policy".to_string())?;
        if let Some((_, p)) = &replica_of
            && explicit_journal.is_none()
            && !has_explicit_aof
            && !has_explicit_rdb
            && *p == port
        {
            return Err("self replication".into());
        }
        Ok(Self {
            port,
            bind,
            shards,
            journal: explicit_journal.map(PathBuf::from),
            aof,
            rdb,
            replica_of,
            tls_port,
            tls_cert,
            tls_key,
            tls_ca,
            tls_auth,
            sentinel,
            sentinel_mode,
            aclfile,
            dir,
            cluster_enabled,
            cluster_config_file,
            cluster_node_timeout,
            cluster_port,
            cluster_announce_ip: get("cluster-announce-ip").filter(|x| !x.is_empty()),
            cluster_announce_port,
            cluster_announce_bus_port,
            cluster_announce_hostname: get("cluster-announce-hostname").filter(|x| !x.is_empty()),
            cluster_require_full_coverage: bool_val(get("cluster-require-full-coverage"), true),
            cluster_allow_reads_when_down: bool_val(get("cluster-allow-reads-when-down"), false),
            cluster_replica_no_failover: bool_val(get("cluster-replica-no-failover"), false),
            clock,
            compat,
            map,
        })
    }
}

fn split_config_value(rest: &str) -> String {
    let mut out = String::new();
    let mut chars = rest.trim().chars().peekable();
    let mut quote: Option<char> = None;
    let mut started = false;
    let mut parts: Vec<String> = vec![];
    while let Some(c) = chars.next() {
        if let Some(q) = quote {
            if c == q {
                quote = None;
            } else if c == '\\' {
                if let Some(n) = chars.next() {
                    out.push(n);
                }
            } else {
                out.push(c);
            }
            continue;
        }
        if c == '"' || c == '\'' {
            quote = Some(c);
            started = true;
        } else if c == '#' {
            break;
        } else if c.is_whitespace() {
            if started {
                parts.push(std::mem::take(&mut out));
                started = false;
            }
        } else {
            out.push(c);
            started = true;
        }
    }
    if started {
        parts.push(out);
    }
    parts.join(" ")
}

fn parse_file(
    path: &Path,
    map: &mut BTreeMap<String, Vec<u8>>,
    depth: usize,
) -> Result<(), String> {
    if depth > 8 {
        return Err("include nesting too deep".into());
    }
    let text = fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut it = line.splitn(2, char::is_whitespace);
        let key = it.next().unwrap_or("").to_ascii_lowercase();
        let val = split_config_value(it.next().unwrap_or(""));
        if key == "include" {
            let p = if Path::new(&val).is_absolute() {
                PathBuf::from(&val)
            } else {
                path.parent().unwrap_or(Path::new(".")).join(&val)
            };
            parse_file(&p, map, depth + 1)?;
            continue;
        }
        let key = if key == "slaveof" {
            "replicaof".into()
        } else {
            key
        };
        map.insert(key, val.into_bytes());
    }
    Ok(())
}
