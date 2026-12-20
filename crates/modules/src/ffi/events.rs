//! Module keyspace events, context user and notification APIs.
use super::*;
use crate::types::{HostCtx, rstring, with_ctx, with_string};
use crate::{drop_ctx, install_ctx};
use std::{
    ffi::{CString, c_char, c_int, c_void},
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicBool, AtomicI32, Ordering},
    },
};

static NOTIFY_EVENTS: AtomicI32 = AtomicI32::new(0);
static HAS_LISTENERS: AtomicBool = AtomicBool::new(false);
struct Listener {
    types: i32,
    callback: usize,
}
fn listeners() -> &'static Mutex<Vec<Listener>> {
    static L: OnceLock<Mutex<Vec<Listener>>> = OnceLock::new();
    L.get_or_init(|| Mutex::new(Vec::new()))
}
pub(crate) extern "C" fn rm_subscribe_keyspace_events(
    ctx: *mut CtxRepr,
    types: c_int,
    cb: *mut c_void,
) -> c_int {
    if cb.is_null() || types == 0 {
        return 1;
    }
    let _ = ctx;
    let mut ls = listeners().lock().unwrap();
    ls.retain(|l| l.callback != cb as usize);
    ls.push(Listener {
        types,
        callback: cb as usize,
    });
    HAS_LISTENERS.store(true, Ordering::Release);
    0
}
#[inline]
pub fn has_keyspace_listeners() -> bool {
    HAS_LISTENERS.load(Ordering::Acquire)
}
pub(crate) extern "C" fn rm_notify_keyspace_event(
    ctx: *mut CtxRepr,
    ty: c_int,
    event: *const c_char,
    key: *mut c_void,
) -> c_int {
    let Some(host) = with_ctx(ctx as *mut c_void) else {
        return 1;
    };
    let Some(k) = with_string(key) else {
        return 1;
    };
    let event = cstring(event);
    let key_bytes = k.data.clone();
    let db = host.db;
    let event_mask = ty;
    if let Some(ds) = host.dataset {
        let dataset = unsafe { &mut *ds };
        let key_text = String::from_utf8_lossy(&key_bytes);
        let keyspace = format!("__keyspace@{db}__:{key_text}");
        dataset.publish(keyspace.as_bytes(), event.as_bytes());
        let keyevent = format!("__keyevent@{db}__:{event}");
        dataset.publish(keyevent.as_bytes(), &key_bytes);
    }
    NOTIFY_EVENTS.store(event_mask, Ordering::Relaxed);
    let event_c = CString::new(event.as_bytes()).unwrap_or_default();
    let subscribers: Vec<usize> = listeners()
        .lock()
        .unwrap()
        .iter()
        .filter(|l| l.types & event_mask != 0)
        .map(|l| l.callback)
        .collect();
    for cb in subscribers {
        let key_s = rstring(key_bytes.clone());
        let f: unsafe extern "C" fn(*mut CtxRepr, c_int, *const c_char, *mut c_void) -> c_int =
            unsafe { std::mem::transmute(cb) };
        let _ = unsafe { f(ctx, ty, event_c.as_ptr(), key_s as *mut c_void) };
    }
    0
}
pub(crate) extern "C" fn rm_notify_keyspace_event_with_subkeys(
    ctx: *mut CtxRepr,
    ty: c_int,
    event: *const c_char,
    key: *mut c_void,
    _subkeys: *mut *mut c_void,
    _count: c_int,
) -> c_int {
    rm_notify_keyspace_event(ctx, ty, event, key)
}
pub(crate) extern "C" fn rm_get_notify_keyspace_events() -> c_int {
    NOTIFY_EVENTS.load(Ordering::Relaxed)
}
pub(crate) extern "C" fn rm_get_context_user(ctx: *mut CtxRepr) -> *const c_void {
    let u = with_ctx(ctx as *mut c_void)
        .map(|h| h.user.clone())
        .unwrap_or_else(|| "default".into());
    rstring(u.into_bytes()) as *const c_void
}
pub(crate) extern "C" fn rm_set_context_user(ctx: *mut CtxRepr, user: *const c_void) {
    let Some(name) = with_string(user).map(|s| String::from_utf8_lossy(&s.data).to_string()) else {
        return;
    };
    let Some(host) = with_ctx(ctx as *mut c_void) else {
        return;
    };
    if host.acl.users().iter().any(|u| u == &name) {
        host.user = name;
    }
}

fn event_type_mask(event: &str) -> i32 {
    match event {
        "set" | "setnx" | "setex" | "psetex" | "mset" | "msetnx" | "append" | "setrange"
        | "incr" | "decr" | "incrby" | "decrby" | "incrbyfloat" | "getset" | "getdel" | "getex"
        | "setbit" => 1 << 3,
        "lpush" | "rpush" | "lpushx" | "rpushx" | "lpop" | "rpop" | "lset" | "ltrim" | "lrem"
        | "linsert" | "lmove" | "rpoplpush" | "lmpop" | "blpop" | "brpop" | "blmove"
        | "brpoplpush" | "blmpop" => 1 << 4,
        "sadd" | "srem" | "spop" | "smove" | "sinterstore" | "sunionstore" | "sdiffstore"
        | "saddex" | "sexpire" | "sexpireat" | "spersist" => 1 << 5,
        "hset" | "hmset" | "hsetnx" | "hdel" | "hincrby" | "hincrbyfloat" | "hexpire"
        | "hpexpire" | "hexpireat" | "hpexpireat" | "hpersist" | "hgetex" | "hgetdel"
        | "hsetex" => 1 << 6,
        "zadd" | "zrem" | "zincrby" | "zremrangebyrank" | "zremrangebyscore" | "zremrangebylex"
        | "zpopmin" | "zpopmax" | "zmpop" | "zrangestore" | "zunionstore" | "zinterstore"
        | "zdiffstore" => 1 << 7,
        "xadd" | "xdel" | "xtrim" | "xgroup" | "xsetid" | "xack" | "xclaim" | "xautoclaim"
        | "xackdel" | "xdelex" | "xnack" | "xcfgset" => 1 << 10,
        "expired" => 1 << 8,
        "evicted" | "evict" => 1 << 9,
        _ => 1 << 2,
    }
}
pub fn notify_command_event(db: u8, key: &[u8], event: &str) {
    if !has_keyspace_listeners() {
        return;
    }
    let ty = event_type_mask(event);
    let subscribers: Vec<usize> = listeners()
        .lock()
        .unwrap()
        .iter()
        .filter(|l| l.types & ty != 0)
        .map(|l| l.callback)
        .collect();
    if subscribers.is_empty() {
        return;
    }
    let event_c = CString::new(event.as_bytes()).unwrap_or_default();
    for cb in subscribers {
        let mut host = Box::new(HostCtx::new(
            String::new(),
            "default".into(),
            Default::default(),
            false,
        ));
        host.db = db;
        let ctx = install_ctx(&mut *host);
        let key_s = rstring(key.to_vec());
        let f: unsafe extern "C" fn(*mut CtxRepr, c_int, *const c_char, *mut c_void) -> c_int =
            unsafe { std::mem::transmute(cb) };
        let _ = unsafe { f(ctx, ty, event_c.as_ptr(), key_s as *mut c_void) };
        drop_ctx(ctx);
    }
}
