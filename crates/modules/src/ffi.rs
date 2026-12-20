//! Module API core: memory, strings, replies, context and command calls.
use crate::types::*;
use crate::{create_command, registry};
use rr_commands::Op;
use rr_kernel::Reply;
use std::{
    ffi::{CString, c_char, c_double, c_int, c_longlong, c_uchar, c_ulonglong, c_void},
    sync::atomic::{AtomicU64, Ordering},
};

mod events;
mod extra;
mod keys;
mod strings;
mod table;
use events::*;
pub use events::{has_keyspace_listeners, notify_command_event};
use extra::*;
use strings::*;
pub use table::lookup;

#[allow(improper_ctypes)]
unsafe extern "C" {
    fn malloc(size: usize) -> *mut c_void;
    fn calloc(n: usize, size: usize) -> *mut c_void;
    fn realloc(p: *mut c_void, size: usize) -> *mut c_void;
    fn free(p: *mut c_void);
    fn strdup(s: *const c_char) -> *mut c_char;
}
unsafe extern "C" {
    pub fn redix_shim_call(
        ctx: *mut CtxRepr,
        cmd: *const c_char,
        fmt: *const c_char,
        ...
    ) -> *mut c_void;
    pub fn redix_shim_reply_error_format(ctx: *mut CtxRepr, fmt: *const c_char, ...) -> c_int;
    pub fn redix_shim_create_string_printf(
        ctx: *mut CtxRepr,
        fmt: *const c_char,
        ...
    ) -> *mut c_void;
    pub fn redix_shim_log(ctx: *mut CtxRepr, level: *const c_char, fmt: *const c_char, ...);
    pub fn redix_shim_log_io_error(io: *mut c_void, level: *const c_char, fmt: *const c_char, ...);
    pub fn redix_shim_replicate(
        ctx: *mut CtxRepr,
        cmd: *const c_char,
        fmt: *const c_char,
        ...
    ) -> c_int;
    pub fn redix_shim_hash_set(key: *mut c_void, flags: c_int, ...) -> c_int;
    pub fn redix_shim_hash_get(key: *mut c_void, flags: c_int, ...) -> c_int;
}

#[repr(C)]
pub struct RedixCallArg {
    pub kind: c_int,
    pub ptr: *const c_void,
    pub val: c_ulonglong,
    pub len: usize,
}
#[repr(C)]
pub struct RedixHashArg {
    pub field: *const c_void,
    pub value: *const c_void,
}

#[unsafe(no_mangle)]
pub extern "C" fn redix_module_create_string_buf(
    _ctx: *mut CtxRepr,
    ptr: *const c_char,
    len: usize,
) -> *mut c_void {
    let data = if ptr.is_null() || len == 0 {
        vec![]
    } else {
        unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }.to_vec()
    };
    rstring(data) as *mut c_void
}

#[unsafe(no_mangle)]
pub extern "C" fn redix_module_call_raw(
    ctx: *mut CtxRepr,
    cmdname: *const c_char,
    args: *const RedixCallArg,
    nargs: usize,
) -> *mut c_void {
    let Some(host) = with_ctx(ctx as *mut c_void) else {
        return std::ptr::null_mut();
    };
    let cmd = cstring(cmdname);
    let mut argv: Vec<Vec<u8>> = vec![cmd.as_bytes().to_vec()];
    if !args.is_null() {
        let args = unsafe { std::slice::from_raw_parts(args, nargs) };
        for a in args {
            match a.kind {
                0 => argv.push(cstr(a.ptr as *const c_char)),
                1 => {
                    if let Some(s) = with_string(a.ptr) {
                        argv.push(s.data.clone());
                    } else {
                        argv.push(vec![]);
                    }
                }
                2 => {
                    if a.ptr.is_null() || a.len == 0 {
                        argv.push(vec![]);
                    } else {
                        argv.push(
                            unsafe { std::slice::from_raw_parts(a.ptr as *const u8, a.len) }
                                .to_vec(),
                        );
                    }
                }
                3 => argv.push(a.val.to_string().into_bytes()),
                _ => {}
            }
        }
    }
    let value = if let Some(ds) = host.dataset {
        match Op::parse(argv) {
            Ok(op) => match host.acl.check_op(&host.user, &op) {
                Err(d) => {
                    let info = format!("cmd={}", host.current_cmd);
                    host.acl
                        .record(&host.user, d.reason, "module", &d.object, &info);
                    CallValue::from_reply(d.reply())
                }
                Ok(()) => {
                    let dataset = unsafe { &mut *ds };
                    CallValue::from_reply(op.run(dataset, host.time))
                }
            },
            Err(e) => CallValue::from_reply(e),
        }
    } else {
        CallValue::Error("ERR module context not attached".into())
    };
    Box::into_raw(Box::new(value)) as *mut c_void
}

#[unsafe(no_mangle)]
pub extern "C" fn redix_module_reply_error_str(ctx: *mut CtxRepr, msg: *const c_char) -> c_int {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        host.push(Reply::Error(cstring(msg)));
    }
    0
}
#[unsafe(no_mangle)]
pub extern "C" fn redix_module_log_str(
    _ctx: *mut CtxRepr,
    level: *const c_char,
    msg: *const c_char,
) {
    eprintln!("[module {}] {}", cstring(level), cstring(msg));
}
#[unsafe(no_mangle)]
pub extern "C" fn redix_module_hash_set_raw(
    key: *mut c_void,
    flags: c_int,
    args: *const RedixHashArg,
    n: usize,
) -> c_int {
    keys::hash_set_raw(key, flags, args, n)
}
#[unsafe(no_mangle)]
pub extern "C" fn redix_module_hash_get_raw(
    key: *mut c_void,
    flags: c_int,
    fields: *const *const c_void,
    outs: *const *mut c_void,
    n: usize,
) -> c_int {
    keys::hash_get_raw(key, flags, fields, outs, n)
}

pub(crate) extern "C" fn rm_alloc(bytes: usize) -> *mut c_void {
    unsafe { malloc(bytes.max(1)) }
}
pub(crate) extern "C" fn rm_try_alloc(bytes: usize) -> *mut c_void {
    unsafe { malloc(bytes.max(1)) }
}
pub(crate) extern "C" fn rm_realloc(p: *mut c_void, bytes: usize) -> *mut c_void {
    unsafe { realloc(p, bytes.max(1)) }
}
pub(crate) extern "C" fn rm_try_realloc(p: *mut c_void, bytes: usize) -> *mut c_void {
    unsafe { realloc(p, bytes.max(1)) }
}
pub(crate) extern "C" fn rm_calloc(n: usize, size: usize) -> *mut c_void {
    unsafe { calloc(n.max(1), size.max(1)) }
}
pub(crate) extern "C" fn rm_try_calloc(n: usize, size: usize) -> *mut c_void {
    unsafe { calloc(n.max(1), size.max(1)) }
}
pub(crate) extern "C" fn rm_free(p: *mut c_void) {
    unsafe { free(p) }
}
pub(crate) extern "C" fn rm_strdup(p: *const c_char) -> *mut c_char {
    unsafe { strdup(p) }
}
pub(crate) extern "C" fn rm_pool_alloc(_ctx: *mut CtxRepr, bytes: usize) -> *mut c_void {
    unsafe { malloc(bytes.max(1)) }
}
pub(crate) extern "C" fn rm_auto_memory(_ctx: *mut CtxRepr) {}
pub(crate) extern "C" fn rm_auto_memory_add(_ctx: *mut CtxRepr, _k: c_int, _p: *mut c_void) {}
pub(crate) extern "C" fn rm_auto_memory_bucket(_ctx: *mut CtxRepr, _k: c_int) {}

pub(crate) extern "C" fn rm_set_module_attribs(
    ctx: *mut CtxRepr,
    name: *const c_char,
    ver: c_int,
    apiver: c_int,
) {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        crate::set_module_attribs(host, &cstring(name), ver, apiver);
    }
}
pub(crate) extern "C" fn rm_is_module_name_busy(name: *const c_char) -> c_int {
    let n = cstring(name);
    registry().lock().unwrap().modules.contains_key(&n) as c_int
}
pub(crate) extern "C" fn rm_create_command(
    ctx: *mut CtxRepr,
    name: *const c_char,
    cb: *const c_void,
    flags: *const c_char,
    first: c_int,
    last: c_int,
    step: c_int,
) -> c_int {
    let Some(host) = with_ctx(ctx as *mut c_void) else {
        return 1;
    };
    create_command(
        host,
        &cstring(name),
        cb as usize,
        &cstring(flags),
        first,
        last,
        step,
    )
}
#[derive(Clone)]
pub(crate) struct ModuleCommandHandle {
    pub name: String,
}
pub(crate) extern "C" fn rm_get_command(ctx: *mut CtxRepr, name: *const c_char) -> *mut c_void {
    let _ = ctx;
    let n = cstring(name).to_ascii_lowercase();
    if registry().lock().unwrap().commands.contains_key(&n) {
        Box::into_raw(Box::new(ModuleCommandHandle { name: n })) as *mut c_void
    } else {
        std::ptr::null_mut()
    }
}
pub(crate) extern "C" fn rm_create_subcommand(
    parent: *mut c_void,
    name: *const c_char,
    cb: *const c_void,
    flags: *const c_char,
    first: c_int,
    last: c_int,
    step: c_int,
) -> c_int {
    if parent.is_null() {
        return 1;
    }
    let h = unsafe { &*(parent as *const ModuleCommandHandle) };
    let full = format!("{}|{}", h.name, cstring(name).to_ascii_lowercase());
    let mut reg = registry().lock().unwrap();
    if reg.commands.contains_key(&full) {
        return 1;
    }
    let module = reg
        .commands
        .get(&h.name)
        .map(|c| c.module.clone())
        .unwrap_or_default();
    rr_engine::Acl::register_command(&full);
    rr_commands::register_module_command(&full, &cstring(flags), first, last, step);
    reg.commands.insert(
        full,
        crate::CommandEntry {
            name: cstring(name),
            module,
            callback: cb as usize,
            flags: cstring(flags),
            firstkey: first,
            lastkey: last,
            keystep: step,
            acl_categories: String::new(),
        },
    );
    0
}
pub(crate) extern "C" fn rm_set_command_info(_c: *mut c_void, _i: *const c_void) -> c_int {
    0
}
pub(crate) extern "C" fn rm_set_command_acl_categories(
    command: *mut c_void,
    cats: *const c_char,
) -> c_int {
    if let Ok(mut reg) = registry().lock()
        && let Some(h) = unsafe { (command as *const ModuleCommandHandle).as_ref() }
        && let Some(c) = reg.commands.get_mut(&h.name)
    {
        c.acl_categories = cstring(cats);
    }
    0
}
pub(crate) extern "C" fn rm_add_acl_category(_ctx: *mut CtxRepr, _name: *const c_char) -> c_int {
    0
}
pub(crate) extern "C" fn rm_wrong_arity(ctx: *mut CtxRepr) -> c_int {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        let cmd = host.current_cmd.replace('|', " ");
        host.push(Reply::Error(format!(
            "ERR wrong number of arguments for '{cmd}' command"
        )));
    }
    0
}

fn push_reply(ctx: *mut CtxRepr, r: Reply) -> c_int {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        host.push(r);
    }
    0
}
pub(crate) extern "C" fn rm_reply_longlong(ctx: *mut CtxRepr, v: c_longlong) -> c_int {
    push_reply(ctx, Reply::Int(v))
}
pub(crate) extern "C" fn rm_reply_error(ctx: *mut CtxRepr, msg: *const c_char) -> c_int {
    push_reply(ctx, Reply::Error(cstring(msg)))
}
pub(crate) extern "C" fn rm_reply_simple_string(ctx: *mut CtxRepr, msg: *const c_char) -> c_int {
    push_reply(ctx, Reply::Simple(cstring(msg)))
}
pub(crate) extern "C" fn rm_reply_string_buffer(
    ctx: *mut CtxRepr,
    buf: *const c_char,
    len: usize,
) -> c_int {
    let data = if buf.is_null() || len == 0 {
        vec![]
    } else {
        unsafe { std::slice::from_raw_parts(buf as *const u8, len) }.to_vec()
    };
    push_reply(ctx, Reply::Bulk(data))
}
pub(crate) extern "C" fn rm_reply_cstring(ctx: *mut CtxRepr, buf: *const c_char) -> c_int {
    push_reply(ctx, Reply::Bulk(cstr(buf)))
}
pub(crate) extern "C" fn rm_reply_string(ctx: *mut CtxRepr, s: *mut c_void) -> c_int {
    let data = with_string(s).map(|x| x.data.clone()).unwrap_or_default();
    push_reply(ctx, Reply::Bulk(data))
}
pub(crate) extern "C" fn rm_reply_empty_string(ctx: *mut CtxRepr) -> c_int {
    push_reply(ctx, Reply::Bulk(vec![]))
}
pub(crate) extern "C" fn rm_reply_verbatim_string(
    ctx: *mut CtxRepr,
    buf: *const c_char,
    len: usize,
) -> c_int {
    rm_reply_verbatim_string_type(ctx, buf, len, c"txt".as_ptr())
}
pub(crate) extern "C" fn rm_reply_verbatim_string_type(
    ctx: *mut CtxRepr,
    buf: *const c_char,
    len: usize,
    ext: *const c_char,
) -> c_int {
    let data = if buf.is_null() || len == 0 {
        vec![]
    } else {
        unsafe { std::slice::from_raw_parts(buf as *const u8, len) }.to_vec()
    };
    let fmt = cstr(ext);
    push_reply(ctx, Reply::Verbatim(fmt, data))
}
pub(crate) extern "C" fn rm_reply_null(ctx: *mut CtxRepr) -> c_int {
    push_reply(ctx, Reply::Null)
}
pub(crate) extern "C" fn rm_reply_null_array(ctx: *mut CtxRepr) -> c_int {
    push_reply(ctx, Reply::Abort)
}
pub(crate) extern "C" fn rm_reply_empty_array(ctx: *mut CtxRepr) -> c_int {
    push_reply(ctx, Reply::Array(vec![]))
}
pub(crate) extern "C" fn rm_reply_bool(ctx: *mut CtxRepr, b: c_int) -> c_int {
    push_reply(ctx, Reply::Bool(b != 0))
}
pub(crate) extern "C" fn rm_reply_double(ctx: *mut CtxRepr, d: c_double) -> c_int {
    push_reply(ctx, Reply::Double(d))
}
pub(crate) extern "C" fn rm_reply_longdouble(ctx: *mut CtxRepr, d: c_double) -> c_int {
    push_reply(ctx, Reply::Double(d))
}
pub(crate) extern "C" fn rm_reply_big_number(
    ctx: *mut CtxRepr,
    s: *const c_char,
    len: usize,
) -> c_int {
    let data = if s.is_null() || len == 0 {
        vec![]
    } else {
        unsafe { std::slice::from_raw_parts(s as *const u8, len) }.to_vec()
    };
    push_reply(
        ctx,
        Reply::BigNumber(String::from_utf8_lossy(&data).to_string()),
    )
}
pub(crate) extern "C" fn rm_reply_with_array(ctx: *mut CtxRepr, len: c_longlong) -> c_int {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        if len < 0 {
            host.begin(FrameKind::Array, None);
        } else {
            host.begin(FrameKind::Array, Some(len as usize));
        }
    }
    0
}
pub(crate) extern "C" fn rm_reply_with_map(ctx: *mut CtxRepr, len: c_longlong) -> c_int {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        if len < 0 {
            host.begin(FrameKind::Map, None);
        } else {
            host.begin(FrameKind::Map, Some(len as usize * 2));
        }
    }
    0
}
pub(crate) extern "C" fn rm_reply_with_set(ctx: *mut CtxRepr, len: c_longlong) -> c_int {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        if len < 0 {
            host.begin(FrameKind::Set, None);
        } else {
            host.begin(FrameKind::Set, Some(len as usize));
        }
    }
    0
}
pub(crate) extern "C" fn rm_reply_with_attribute(ctx: *mut CtxRepr, len: c_longlong) -> c_int {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        if len < 0 {
            host.begin(FrameKind::Attribute, None);
        } else {
            host.begin(FrameKind::Attribute, Some(len as usize * 2));
        }
    }
    0
}
pub(crate) extern "C" fn rm_reply_set_array_length(ctx: *mut CtxRepr, len: c_longlong) {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        host.set_len(FrameKind::Array, len.max(0) as usize);
    }
}
pub(crate) extern "C" fn rm_reply_set_map_length(ctx: *mut CtxRepr, len: c_longlong) {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        host.set_len(FrameKind::Map, len.max(0) as usize);
    }
}
pub(crate) extern "C" fn rm_reply_set_set_length(ctx: *mut CtxRepr, len: c_longlong) {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        host.set_len(FrameKind::Set, len.max(0) as usize);
    }
}
pub(crate) extern "C" fn rm_reply_set_attribute_length(ctx: *mut CtxRepr, len: c_longlong) {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        host.set_len(FrameKind::Attribute, len.max(0) as usize);
    }
}
pub(crate) extern "C" fn rm_reply_set_push_length(ctx: *mut CtxRepr, len: c_longlong) {
    rm_reply_set_array_length(ctx, len)
}
pub(crate) extern "C" fn rm_reply_with_call_reply(ctx: *mut CtxRepr, reply: *mut c_void) -> c_int {
    let Some(v) = callval(reply) else {
        return 1;
    };
    push_reply(ctx, v.to_reply());
    0
}
pub(crate) extern "C" fn rm_reset_reply_buffer(ctx: *mut CtxRepr) -> c_int {
    if let Some(host) = with_ctx(ctx as *mut c_void) {
        host.top_reply = None;
        host.frames.truncate(1);
        host.frames[0].items.clear();
    }
    0
}
pub(crate) extern "C" fn rm_reply_with_buffered_reply(
    ctx: *mut CtxRepr,
    buffer: *mut CtxRepr,
) -> c_int {
    if let Some(h) = with_ctx(buffer as *mut c_void) {
        let r = h.top_reply.clone().unwrap_or(Reply::Null);
        if let Some(host) = with_ctx(ctx as *mut c_void) {
            host.push(r);
            return 0;
        }
    }
    1
}

fn callval<'a>(p: *mut c_void) -> Option<&'a CallValue> {
    if p.is_null() {
        None
    } else {
        Some(unsafe { &*(p as *const CallValue) })
    }
}
pub(crate) extern "C" fn rm_free_call_reply(p: *mut c_void) {
    if !p.is_null() {
        unsafe {
            drop(Box::from_raw(p as *mut CallValue));
        }
    }
}
pub(crate) extern "C" fn rm_call_reply_type(p: *mut c_void) -> c_int {
    match callval(p) {
        None => -1,
        Some(v) => match v {
            CallValue::Bulk(_) => 0,
            CallValue::Error(_) => 1,
            CallValue::Int(_) => 2,
            CallValue::Array(_) => 3,
            CallValue::Null => 4,
            CallValue::Map(_) => 5,
            CallValue::Set(_) => 6,
            CallValue::Bool(_) => 7,
            CallValue::Double(_) => 8,
            CallValue::BigNumber(_) => 9,
            CallValue::Verbatim(_, _) => 10,
            CallValue::Attribute(_) => 11,
            CallValue::Status(_) => 0,
        },
    }
}
pub(crate) extern "C" fn rm_call_reply_integer(p: *mut c_void) -> c_longlong {
    match callval(p) {
        Some(CallValue::Int(i)) => *i as c_longlong,
        _ => 0,
    }
}
pub(crate) extern "C" fn rm_call_reply_double(p: *mut c_void) -> c_double {
    match callval(p) {
        Some(CallValue::Double(d)) => *d,
        _ => 0.0,
    }
}
pub(crate) extern "C" fn rm_call_reply_bool(p: *mut c_void) -> c_int {
    match callval(p) {
        Some(CallValue::Bool(b)) => *b as c_int,
        Some(CallValue::Int(i)) => (*i != 0) as c_int,
        _ => 0,
    }
}
fn call_str_ptr(v: &CallValue, len: *mut usize) -> *const c_char {
    let bytes: &[u8] = match v {
        CallValue::Bulk(b) => b,
        CallValue::Status(s) | CallValue::Error(s) | CallValue::BigNumber(s) => s.as_bytes(),
        CallValue::Verbatim(_, d) => d,
        _ => &[],
    };
    if !len.is_null() {
        unsafe { *len = bytes.len() };
    }
    let mut copy = bytes.to_vec();
    copy.push(0);
    Box::leak(copy.into_boxed_slice()).as_ptr() as *const c_char
}
pub(crate) extern "C" fn rm_call_reply_string_ptr(
    p: *mut c_void,
    len: *mut usize,
) -> *const c_char {
    match callval(p) {
        Some(v) => call_str_ptr(v, len),
        None => std::ptr::null(),
    }
}
pub(crate) extern "C" fn rm_call_reply_big_number(
    p: *mut c_void,
    len: *mut usize,
) -> *const c_char {
    match callval(p) {
        Some(CallValue::BigNumber(s)) => {
            if !len.is_null() {
                unsafe { *len = s.len() };
            }
            let s = CString::new(s.as_bytes()).unwrap_or_default();
            s.into_raw()
        }
        _ => std::ptr::null(),
    }
}
pub(crate) extern "C" fn rm_call_reply_verbatim(
    p: *mut c_void,
    len: *mut usize,
    format: *mut *const c_char,
) -> *const c_char {
    match callval(p) {
        Some(CallValue::Verbatim(f, d)) => {
            if !len.is_null() {
                unsafe { *len = d.len() };
            }
            if !format.is_null() {
                unsafe {
                    *format = Box::leak(f.clone().into_bytes().into_boxed_slice()).as_ptr()
                        as *const c_char
                };
            }
            let mut copy = d.clone();
            copy.push(0);
            Box::leak(copy.into_boxed_slice()).as_ptr() as *const c_char
        }
        _ => std::ptr::null(),
    }
}
pub(crate) extern "C" fn rm_call_reply_length(p: *mut c_void) -> usize {
    match callval(p) {
        Some(CallValue::Array(a)) | Some(CallValue::Set(a)) => a.len(),
        Some(CallValue::Map(m)) | Some(CallValue::Attribute(m)) => m.len(),
        Some(CallValue::Bulk(b)) => b.len(),
        Some(CallValue::Status(s)) | Some(CallValue::Error(s)) => s.len(),
        _ => 0,
    }
}
pub(crate) extern "C" fn rm_call_reply_array_element(p: *mut c_void, idx: usize) -> *mut c_void {
    match callval(p) {
        Some(CallValue::Array(a)) => a.get(idx).map_or(std::ptr::null_mut(), |v| {
            v as *const CallValue as *mut c_void
        }),
        _ => std::ptr::null_mut(),
    }
}
pub(crate) extern "C" fn rm_call_reply_set_element(p: *mut c_void, idx: usize) -> *mut c_void {
    match callval(p) {
        Some(CallValue::Set(a)) => a.get(idx).map_or(std::ptr::null_mut(), |v| {
            v as *const CallValue as *mut c_void
        }),
        _ => std::ptr::null_mut(),
    }
}
pub(crate) extern "C" fn rm_call_reply_map_element(
    p: *mut c_void,
    idx: usize,
    key: *mut *mut c_void,
    val: *mut *mut c_void,
) -> c_int {
    let pairs = match callval(p) {
        Some(CallValue::Map(m)) | Some(CallValue::Attribute(m)) => m,
        _ => return 1,
    };
    let Some((k, v)) = pairs.get(idx) else {
        return 1;
    };
    if !key.is_null() {
        unsafe { *key = k as *const CallValue as *mut c_void };
    }
    if !val.is_null() {
        unsafe { *val = v as *const CallValue as *mut c_void };
    }
    0
}
pub(crate) extern "C" fn rm_call_reply_attribute_element(
    p: *mut c_void,
    idx: usize,
    key: *mut *mut c_void,
    val: *mut *mut c_void,
) -> c_int {
    rm_call_reply_map_element(p, idx, key, val)
}
pub(crate) extern "C" fn rm_call_reply_attribute(p: *mut c_void) -> *mut c_void {
    match callval(p) {
        Some(v @ CallValue::Attribute(_)) => v as *const CallValue as *mut c_void,
        _ => std::ptr::null_mut(),
    }
}
pub(crate) extern "C" fn rm_call_reply_proto(p: *mut c_void, len: *mut usize) -> *const c_char {
    let Some(v) = callval(p) else {
        return std::ptr::null();
    };
    let mut out = Vec::new();
    let _ = rr_resp::write(&mut out, rr_resp::Protocol::Resp2, &v.to_reply());
    if !len.is_null() {
        unsafe { *len = out.len() };
    }
    Box::leak(out.into_boxed_slice()).as_ptr() as *const c_char
}

pub(crate) extern "C" fn rm_get_selected_db(ctx: *mut CtxRepr) -> c_int {
    with_ctx(ctx as *mut c_void).map_or(0, |h| h.db as c_int)
}
pub(crate) extern "C" fn rm_select_db(ctx: *mut CtxRepr, db: c_int) -> c_int {
    if let Some(h) = with_ctx(ctx as *mut c_void)
        && (0..16).contains(&db)
    {
        h.db = db as u8;
        return 0;
    }
    1
}
pub(crate) extern "C" fn rm_get_context_flags(ctx: *mut CtxRepr) -> c_int {
    let mut f = (1 << 2) | (1 << 7);
    if let Some(h) = with_ctx(ctx as *mut c_void) {
        if h.resp3 {
            f |= 1 << 22;
        }
        if h.loading {
            f |= 1 << 13;
        }
    }
    f
}
pub(crate) extern "C" fn rm_get_client_id(ctx: *mut CtxRepr) -> c_ulonglong {
    with_ctx(ctx as *mut c_void).map_or(1, |h| h.client_id)
}
pub(crate) extern "C" fn rm_get_server_version() -> c_int {
    crate::current_server_version()
}
pub(crate) extern "C" fn rm_get_current_command_name(ctx: *mut CtxRepr) -> *const c_char {
    with_ctx(ctx as *mut c_void).map_or(std::ptr::null(), |h| {
        let mut b = h.current_cmd.as_bytes().to_vec();
        b.push(0);
        Box::leak(b.into_boxed_slice()).as_ptr() as *const c_char
    })
}
pub(crate) extern "C" fn rm_set_module_options(_ctx: *mut CtxRepr, _opts: c_int) {}
pub(crate) extern "C" fn rm_get_module_options_all() -> c_int {
    0
}
pub(crate) extern "C" fn rm_signal_modified_key(_ctx: *mut CtxRepr, _key: *mut c_void) -> c_int {
    0
}
pub(crate) extern "C" fn rm_replicate_verbatim(_ctx: *mut CtxRepr) -> c_int {
    0
}
pub(crate) extern "C" fn rm_get_my_cluster_id() -> *const c_char {
    std::ptr::null()
}
pub(crate) extern "C" fn rm_get_cluster_size() -> usize {
    1
}
static RNG: AtomicU64 = AtomicU64::new(0x9e3779b97f4a7c15);
fn rng_bytes(n: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(n);
    let mut x = RNG.fetch_add(0x9e3779b97f4a7c15, Ordering::Relaxed);
    for _ in 0..n {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push(x as u8);
    }
    out
}
pub(crate) extern "C" fn rm_get_random_bytes(dst: *mut c_uchar, len: usize) {
    if !dst.is_null() {
        let b = rng_bytes(len);
        unsafe { std::ptr::copy_nonoverlapping(b.as_ptr(), dst, len) };
    }
}
pub(crate) extern "C" fn rm_get_random_hex_chars(dst: *mut c_char, len: usize) {
    if !dst.is_null() {
        let b = rng_bytes(len);
        let chars = b"0123456789abcdef";
        for (i, x) in b.iter().enumerate() {
            unsafe { *dst.add(i) = chars[(x & 15) as usize] as c_char };
        }
    }
}
pub(crate) extern "C" fn rm_is_keys_position_request(ctx: *mut CtxRepr) -> c_int {
    with_ctx(ctx as *mut c_void).is_some_and(|h| h.is_keys_request) as c_int
}
pub(crate) extern "C" fn rm_key_at_pos(ctx: *mut CtxRepr, pos: c_int) {
    if let Some(h) = with_ctx(ctx as *mut c_void) {
        h.keys_positions.push(pos);
    }
}
pub(crate) extern "C" fn rm_key_at_pos_with_flags(ctx: *mut CtxRepr, pos: c_int, _flags: c_int) {
    rm_key_at_pos(ctx, pos);
}
pub(crate) extern "C" fn rm_get_current_user_name(ctx: *mut CtxRepr) -> *mut c_void {
    let u = with_ctx(ctx as *mut c_void)
        .map(|h| h.user.clone())
        .unwrap_or_else(|| "default".into());
    rstring(u.into_bytes()) as *mut c_void
}
pub(crate) extern "C" fn rm_load_configs(_ctx: *mut CtxRepr) -> c_int {
    0
}
