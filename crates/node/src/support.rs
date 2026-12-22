//! Shared helpers for the node entrypoints.
use std::{io, net::TcpListener};

pub(crate) fn is_blocking(name: &str) -> bool {
    matches!(
        name,
        "WAIT"
            | "WAITAOF"
            | "BLPOP"
            | "BRPOP"
            | "BLMOVE"
            | "BLMOVEM"
            | "BZMOVE"
            | "BRPOPLPUSH"
            | "BLMPOP"
            | "BZPOPMIN"
            | "BZPOPMAX"
            | "BZMPOP"
    )
}
pub(crate) fn client_info(id: u64, cmd: &str, user: &str, resp: i64) -> String {
    format!(
        "id={id} addr=127.0.0.1:0 laddr=127.0.0.1:0 fd=0 name= age=0 idle=0 flags=N db=0 sub=0 psub=0 ssub=0 multi=-1 watch=0 qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 rbs=16384 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={cmd} user={user} redir=-1 resp={resp} lib-name= lib-ver="
    )
}

pub(crate) fn bind_addr(bind: &str, port: u16) -> io::Result<TcpListener> {
    let mut last = None;
    for addr in bind.split_whitespace() {
        let addr = addr.strip_prefix('-').unwrap_or(addr);
        if addr.is_empty() {
            continue;
        }
        let host_port = if addr.contains(':') && !addr.starts_with('[') {
            format!("[{addr}]:{port}")
        } else {
            format!("{addr}:{port}")
        };
        match TcpListener::bind(&host_port) {
            Ok(l) => return Ok(l),
            Err(e) => last = Some(e),
        }
    }
    Err(last.unwrap_or_else(|| io::Error::other("no bind address")))
}

pub(crate) fn run_sentinel(cfg: crate::config::Config) -> Result<(), Box<dyn std::error::Error>> {
    let path = cfg
        .sentinel
        .clone()
        .ok_or("sentinel mode requires a configuration file")?;
    let port = if cfg.map.contains_key("port") {
        cfg.port
    } else {
        26379
    };
    let socket = bind_addr(&cfg.bind, port)?;
    let actual = socket.local_addr()?;
    let sentinel =
        crate::sentinel::Sentinel::load(path, actual.port(), cfg.bind.clone(), cfg.dir.clone())?;
    sentinel.set_compat(cfg.compat);
    println!("ready {} shards=0 journal=false sentinel=1", actual);
    std::io::Write::flush(&mut std::io::stdout())?;
    rr_transport::listen(socket, move |id| {
        crate::sentinel::SentinelClient::new(sentinel.clone(), id + 1)
    })?;
    Ok(())
}
