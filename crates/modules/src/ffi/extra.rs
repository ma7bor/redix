//! Additional small Redis Modules APIs used by common modules.
use super::*;
use crate::types::{HostCtx, RKey, RString, rstring, with_ctx, with_key, with_string};
use std::{
    ffi::{c_int, c_ulonglong, c_void},
    sync::atomic::{AtomicU64, Ordering},
};

pub(crate) extern "C" fn rm_string_compare(a: *const c_void, b: *const c_void) -> c_int {
    let Some(a) = with_string(a) else {
        return -1;
    };
    let Some(b) = with_string(b) else {
        return 1;
    };
    match a.data.cmp(&b.data) {
        std::cmp::Ordering::Less => -1,
        std::cmp::Ordering::Equal => 0,
        std::cmp::Ordering::Greater => 1,
    }
}
pub(crate) extern "C" fn rm_trim_string_allocation(_s: *mut c_void) {}
pub(crate) extern "C" fn rm_malloc_size(_p: *mut c_void) -> usize {
    0
}
pub(crate) extern "C" fn rm_malloc_usable_size(_p: *mut c_void) -> usize {
    0
}
pub(crate) extern "C" fn rm_malloc_size_string(s: *mut c_void) -> usize {
    with_string(s).map_or(0, |x| x.data.len())
}
pub(crate) extern "C" fn rm_malloc_size_dict(_d: *mut c_void) -> usize {
    0
}
pub(crate) extern "C" fn rm_get_db_id_from_module_key(key: *mut c_void) -> c_int {
    with_key(key).map_or(0, |k| k.db as c_int)
}
pub(crate) extern "C" fn rm_get_key_name_from_module_key(key: *mut c_void) -> *const c_void {
    let Some(k) = with_key(key) else {
        return std::ptr::null();
    };
    rstring(k.key.clone()) as *const c_void
}
pub(crate) extern "C" fn rm_hash_field_min_expire(key: *mut c_void) -> i64 {
    with_key(key)
        .and_then(|k| k.entry.as_ref())
        .and_then(|e| e.field_ttls().values().copied().min())
        .unwrap_or(-1)
}
pub(crate) extern "C" fn rm_dbsize(ctx: *mut CtxRepr) -> c_ulonglong {
    let Some(host) = with_ctx(ctx as *mut c_void) else {
        return 0;
    };
    let Some(ds) = host.dataset else {
        return 0;
    };
    unsafe { (&mut *ds).keys(false).len() as c_ulonglong }
}
pub(crate) extern "C" fn rm_random_key(ctx: *mut CtxRepr) -> *mut c_void {
    let Some(host) = with_ctx(ctx as *mut c_void) else {
        return std::ptr::null_mut();
    };
    let Some(ds) = host.dataset else {
        return std::ptr::null_mut();
    };
    let keys = unsafe { (&mut *ds).keys(false) };
    if keys.is_empty() {
        return std::ptr::null_mut();
    }
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let idx = NEXT.fetch_add(1, Ordering::Relaxed) as usize % keys.len();
    rstring(keys[idx].1.clone()) as *mut c_void
}
pub(crate) extern "C" fn rm_publish_message(
    ctx: *mut CtxRepr,
    channel: *mut c_void,
    message: *mut c_void,
) -> c_int {
    let Some(host) = with_ctx(ctx as *mut c_void) else {
        return 0;
    };
    let Some(ds) = host.dataset else {
        return 0;
    };
    let Some(ch) = with_string(channel) else {
        return 0;
    };
    let Some(msg) = with_string(message) else {
        return 0;
    };
    unsafe { (&mut *ds).publish(&ch.data, &msg.data) as c_int }
}
pub(crate) extern "C" fn rm_get_used_memory_ratio() -> f32 {
    0.0
}
pub(crate) extern "C" fn rm_get_context_flags_all() -> c_int {
    (1 << 24) - 1
}
pub(crate) extern "C" fn rm_get_keyspace_notification_flags_all() -> c_int {
    (1 << 15) - 1
}
pub(crate) extern "C" fn rm_get_client_name_by_id(
    ctx: *mut CtxRepr,
    _id: c_ulonglong,
) -> *mut c_void {
    let _ = ctx;
    rstring(Vec::new()) as *mut c_void
}
pub(crate) extern "C" fn rm_set_client_name_by_id(_id: c_ulonglong, _name: *mut c_void) -> c_int {
    0
}
pub(crate) extern "C" fn rm_get_client_user_name_by_id(
    ctx: *mut CtxRepr,
    _id: c_ulonglong,
) -> *mut c_void {
    let user = with_ctx(ctx as *mut c_void)
        .map(|h| h.user.clone())
        .unwrap_or_else(|| "default".into());
    rstring(user.into_bytes()) as *mut c_void
}
pub(crate) extern "C" fn rm_deauthenticate_and_close_client(
    _ctx: *mut CtxRepr,
    _id: c_ulonglong,
) -> c_int {
    0
}
pub(crate) extern "C" fn rm_get_lru(_key: *mut c_void, out: *mut i64) -> c_int {
    if !out.is_null() {
        unsafe { *out = 0 };
    }
    0
}
pub(crate) extern "C" fn rm_set_lru(_key: *mut c_void, _idle: i64) -> c_int {
    0
}
pub(crate) extern "C" fn rm_get_lfu(_key: *mut c_void, out: *mut c_ulonglong) -> c_int {
    if !out.is_null() {
        unsafe { *out = 0 };
    }
    0
}
pub(crate) extern "C" fn rm_set_lfu(_key: *mut c_void, _freq: c_ulonglong) -> c_int {
    0
}
pub(crate) extern "C" fn rm_noop_int() -> c_int {
    0
}
pub(crate) extern "C" fn rm_noop_void() {}
pub(crate) extern "C" fn rm_noop_ptr() -> *mut c_void {
    std::ptr::null_mut()
}
#[allow(dead_code)]
fn _host(_: HostCtx, _: RKey, _: RString) {}
