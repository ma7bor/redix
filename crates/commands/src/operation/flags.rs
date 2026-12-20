//! Memory-pressure classification shared by the engine eviction gate.
use super::Op;

impl Op {
    /// Commands that Redis marks `DENYOOM`: they may grow the dataset and are
    /// rejected under `noeviction` once memory is over `maxmemory`.
    pub fn deny_oom(&self) -> bool {
        matches!(
            self.name.as_str(),
            "APPEND"
                | "BITFIELD"
                | "BITOP"
                | "BLMOVE"
                | "BRPOPLPUSH"
                | "COPY"
                | "DECR"
                | "DECRBY"
                | "GEOADD"
                | "GEORADIUS"
                | "GEORADIUSBYMEMBER"
                | "GETSET"
                | "HEXPIRE"
                | "HEXPIREAT"
                | "HINCRBY"
                | "HINCRBYFLOAT"
                | "HMSET"
                | "HPEXPIRE"
                | "HPEXPIREAT"
                | "HSET"
                | "HSETEX"
                | "HSETNX"
                | "INCR"
                | "INCRBY"
                | "INCRBYFLOAT"
                | "LINSERT"
                | "LMOVE"
                | "LPUSH"
                | "LPUSHX"
                | "LSET"
                | "MSET"
                | "MSETNX"
                | "PFADD"
                | "PFMERGE"
                | "PSETEX"
                | "RESTORE"
                | "RPOPLPUSH"
                | "RPUSH"
                | "RPUSHX"
                | "SADD"
                | "SDIFFSTORE"
                | "SET"
                | "SETBIT"
                | "SETEX"
                | "SETNX"
                | "SETRANGE"
                | "SINTERSTORE"
                | "SORT"
                | "SUNIONSTORE"
                | "XADD"
                | "XGROUP"
                | "XSETID"
                | "ZADD"
                | "ZDIFFSTORE"
                | "ZINCRBY"
                | "ZINTERSTORE"
                | "ZRANGESTORE"
                | "ZUNIONSTORE"
        )
    }
}

/// Commands Redis marks `noscript`; they cannot be invoked from Lua or
/// functions through `redis.call`/`redis.pcall`.
pub fn script_forbidden(name: &str) -> bool {
    matches!(
        name,
        "acl"
            | "auth"
            | "backup"
            | "bgrewriteaof"
            | "bgsave"
            | "client"
            | "config"
            | "debug"
            | "discard"
            | "eval"
            | "eval_ro"
            | "evalsha"
            | "evalsha_ro"
            | "exec"
            | "failover"
            | "fcall"
            | "fcall_ro"
            | "function"
            | "hello"
            | "hotkeys"
            | "latency"
            | "module"
            | "monitor"
            | "multi"
            | "psubscribe"
            | "psync"
            | "punsubscribe"
            | "quit"
            | "replconf"
            | "replicaof"
            | "reset"
            | "role"
            | "save"
            | "script"
            | "shutdown"
            | "slaveof"
            | "ssubscribe"
            | "subscribe"
            | "sunsubscribe"
            | "sync"
            | "unsubscribe"
            | "unwatch"
            | "watch"
    )
}

#[derive(Clone)]
pub(crate) struct ModuleCommandMeta {
    pub firstkey: i32,
    pub lastkey: i32,
    pub keystep: i32,
    pub readonly: bool,
}
static HAS_MODULE_COMMANDS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
static MODULE_COMMANDS: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, ModuleCommandMeta>>,
> = std::sync::OnceLock::new();
fn module_commands()
-> &'static std::sync::Mutex<std::collections::HashMap<String, ModuleCommandMeta>> {
    MODULE_COMMANDS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}
pub fn register_module_command(name: &str, flags: &str, firstkey: i32, lastkey: i32, keystep: i32) {
    let flags = flags.to_ascii_lowercase();
    let readonly = flags
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
        .any(|w| matches!(w, "readonly" | "read-only" | "ro"));
    let mut map = module_commands().lock().unwrap();
    map.insert(
        name.to_ascii_lowercase(),
        ModuleCommandMeta {
            firstkey,
            lastkey,
            keystep,
            readonly,
        },
    );
    HAS_MODULE_COMMANDS.store(true, std::sync::atomic::Ordering::Release);
}
pub fn unregister_module_command(name: &str) {
    let mut map = module_commands().lock().unwrap();
    map.remove(&name.to_ascii_lowercase());
    if map.is_empty() {
        HAS_MODULE_COMMANDS.store(false, std::sync::atomic::Ordering::Release);
    }
}
pub(crate) fn module_command_meta(name: &str) -> Option<ModuleCommandMeta> {
    if !HAS_MODULE_COMMANDS.load(std::sync::atomic::Ordering::Acquire) {
        return None;
    }
    module_commands()
        .lock()
        .unwrap()
        .get(&name.to_ascii_lowercase())
        .cloned()
}
pub fn module_command_is_readonly(name: &str) -> bool {
    module_command_meta(name).is_some_and(|m| m.readonly)
}
pub fn module_command_acl_keys(name: &str, args: &[Vec<u8>]) -> Option<Vec<(Vec<u8>, bool, bool)>> {
    let meta = module_command_meta(name)?;
    let mut out = vec![];
    if meta.firstkey <= 0 || meta.lastkey == 0 || args.is_empty() {
        return Some(out);
    }
    let start = (meta.firstkey - 1).max(0) as usize;
    let end = if meta.lastkey > 0 {
        (meta.lastkey - 1) as usize
    } else {
        let idx = args.len() as isize + meta.lastkey as isize;
        if idx < 0 {
            return Some(out);
        }
        idx as usize
    };
    let step = meta.keystep.max(1) as usize;
    let mut i = start;
    while i <= end && i < args.len() {
        out.push(if meta.readonly {
            (args[i].clone(), true, false)
        } else {
            (args[i].clone(), true, true)
        });
        i += step;
    }
    Some(out)
}
