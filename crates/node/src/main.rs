mod admin;
mod client;
mod cluster;
mod command_docs_747;
mod command_docs_812;
mod command_meta;
mod command_table_747;
mod command_table_812;
mod config;
mod sentinel;
mod support;
use admin::Admin;
use client::make_client;
use config::Config;
use rr_engine::Engine;
use rr_kernel::Reply;
use std::io;
use std::sync::Arc;
use support::bind_addr;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = Config::parse(std::env::args().skip(1))?;
    if cfg.sentinel_mode {
        return support::run_sentinel(cfg);
    }
    let port = cfg.port;
    let shards = cfg.shards;
    let socket = bind_addr(&cfg.bind, port)?;
    if cfg.replica_of.is_some() && (cfg.journal.is_some() || cfg.aof.is_some() || cfg.rdb.is_some())
    {
        return Err("replica cannot use local recovery files".into());
    }
    let clock = rr_kernel::TrueTime::new(cfg.clock.clone())
        .map_err(|e| format!("invalid clock configuration: {e}"))?;
    let engine = Engine::load_with_clock(
        shards,
        cfg.journal.as_deref(),
        cfg.aof.as_deref(),
        cfg.rdb.as_deref(),
        clock,
    )?;
    engine.set_compat(cfg.compat);
    engine.set_keyspace_hook(
        rr_modules::notify_command_event,
        rr_modules::has_keyspace_listeners,
    );
    if let Some(path) = &cfg.aclfile {
        engine.acl().load_file(path).map_err(|e| {
            format!(
                "ACL file: {}",
                match e {
                    Reply::Error(m) => m,
                    _ => "invalid ACL file".into(),
                }
            )
        })?;
        engine.acl().set_file(Some(path.clone()));
    }
    if let Some(pw) = cfg.map.get("requirepass").filter(|v| !v.is_empty()) {
        engine.acl().set_default_password(Some(pw));
    }
    if let Some((host, port)) = &cfg.replica_of {
        let self_port = socket.local_addr()?.port();
        if *port == self_port && (host == "127.0.0.1" || host == "localhost") {
            return Err("self replication".into());
        }
        engine.follow_addr_with_port(host, *port, self_port)?;
    }
    let replica_flag = engine.replica_flag();
    engine.set_replica(cfg.replica_of.is_some());
    let master_addr: Arc<std::sync::Mutex<Option<(String, u16)>>> =
        Arc::new(std::sync::Mutex::new(cfg.replica_of.clone()));
    let mut config_map = cfg.map.clone();
    config_map.insert(
        "redis-compat-version".into(),
        cfg.compat.as_str().as_bytes().to_vec(),
    );
    if let Some(path) = &cfg.aclfile {
        config_map.insert("aclfile".into(), path.to_string_lossy().as_bytes().to_vec());
    }
    let cluster = if cfg.cluster_enabled {
        let actual_client = socket.local_addr()?.port();
        let bus_port = cfg.cluster_port.unwrap_or_else(|| {
            if cfg.port != 0 {
                cfg.port.saturating_add(10000)
            } else {
                0
            }
        });
        let bus_listener = bind_addr(&cfg.bind, bus_port)?;
        let actual_bus = bus_listener.local_addr()?.port();
        let announced_port = cfg.cluster_announce_port.unwrap_or(actual_client);
        let announced_bus = cfg.cluster_announce_bus_port.unwrap_or(actual_bus);
        config_map.insert("cluster-enabled".into(), b"yes".to_vec());
        config_map.insert(
            "cluster-config-file".into(),
            cfg.cluster_config_file
                .to_string_lossy()
                .as_bytes()
                .to_vec(),
        );
        config_map.insert(
            "cluster-node-timeout".into(),
            cfg.cluster_node_timeout.to_string().into_bytes(),
        );
        config_map.insert(
            "cluster-port".into(),
            announced_bus.to_string().into_bytes(),
        );
        config_map.insert(
            "cluster-announce-ip".into(),
            cfg.cluster_announce_ip
                .clone()
                .unwrap_or_default()
                .into_bytes(),
        );
        config_map.insert(
            "cluster-announce-port".into(),
            announced_port.to_string().into_bytes(),
        );
        config_map.insert(
            "cluster-announce-bus-port".into(),
            announced_bus.to_string().into_bytes(),
        );
        Some(cluster::Cluster::start(
            engine.clone(),
            cfg.cluster_config_file.clone(),
            actual_client,
            bus_listener,
            actual_bus,
            cfg.cluster_announce_ip.clone(),
            Some(announced_port),
            Some(announced_bus),
            cfg.cluster_announce_hostname.clone(),
            cfg.cluster_node_timeout,
            cfg.cluster_require_full_coverage,
            cfg.cluster_allow_reads_when_down,
            cfg.cluster_replica_no_failover,
            replica_flag.clone(),
            master_addr.clone(),
        )?)
    } else {
        None
    };
    let admin = Admin::with_shared(
        engine.clone(),
        replica_flag,
        master_addr,
        cfg.rdb.clone(),
        config_map,
    );
    // Admin listens on the effective client port for replication announcements.
    admin.set_port(socket.local_addr()?.port());

    let mut tls_addr = None;
    if let Some(tp) = cfg.tls_port {
        let cert = cfg
            .tls_cert
            .clone()
            .ok_or("--tls-port requires --tls-cert-file")?;
        let key = cfg
            .tls_key
            .clone()
            .ok_or("--tls-port requires --tls-key-file")?;
        let tls_config =
            rr_transport::server_config(&cert, &key, cfg.tls_ca.as_deref(), cfg.tls_auth)?;
        let listener = bind_addr(&cfg.bind, tp)?;
        tls_addr = Some(listener.local_addr()?);
        let eng = engine.clone();
        let adm = admin.clone();
        let cl = cluster.clone();
        let tls_limit = admin.maxclients.clone();
        std::thread::Builder::new()
            .name("tls-listener".into())
            .spawn(move || {
                let _ =
                    rr_transport::listen_tls_with_limit(listener, tls_config, tls_limit, |id| {
                        make_client(&eng, &adm, id + 1_000_000, cl.clone())
                    });
            })?;
    }
    println!(
        "ready {} shards={shards} journal={}{}",
        socket.local_addr()?,
        cfg.journal.is_some() || cfg.aof.is_some(),
        tls_addr.map(|a| format!(" tls={a}")).unwrap_or_default()
    );
    io::Write::flush(&mut io::stdout())?;
    let cl = cluster.clone();
    let maxclients = admin.maxclients.clone();
    rr_transport::listen_with_limit(socket, maxclients, move |id| {
        make_client(&engine, &admin, id, cl.clone())
    })?;
    Ok(())
}
