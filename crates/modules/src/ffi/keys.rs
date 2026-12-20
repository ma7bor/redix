//! Module keyspace, collection, data type and RDB IO APIs.
use super::{ModuleCommandHandle, RedixHashArg};
mod io;
use crate::ffi;
use crate::types::*;
use io::*;
use rr_keyspace::{ConsumerGroup, ConsumerState, Data, Entry, Pending, StreamData, StreamId};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    ffi::{c_char, c_double, c_float, c_int, c_long, c_longlong, c_void},
};

type Ctx = *mut CtxRepr;
type Key = *mut c_void;
type Str = *mut c_void;

fn close_key_internal(k: &mut RKey) {
    if k.dma_active
        && let Some(e) = &mut k.entry
        && let Data::String(b) = &mut e.data
    {
        *b = k.dma.as_slice().into();
        k.dirty = true;
    }
    k.dma_active = false;
    if k.dirty {
        let entry = k.entry.clone();
        if !k.dataset.is_null() {
            unsafe {
                (&mut *k.dataset).put_db(k.db, &k.key, entry.clone());
            }
        }
        if entry.is_none() {
            module_values()
                .lock()
                .unwrap()
                .remove(&(k.db, k.key.clone()));
        }
    }
}
pub(crate) extern "C" fn rm_open_key(ctx: Ctx, name: Str, mode: c_int) -> *mut c_void {
    let Some(host) = with_ctx(ctx as *mut c_void) else {
        return std::ptr::null_mut();
    };
    let Some(s) = with_string(name) else {
        return std::ptr::null_mut();
    };
    let _ = mode;
    match host.open_key(&s.data, mode) {
        Some(k) => Box::into_raw(k) as *mut c_void,
        None => std::ptr::null_mut(),
    }
}
pub(crate) extern "C" fn rm_close_key(k: Key) {
    if let Some(k) = with_key(k) {
        close_key_internal(k);
    }
    if !k.is_null() {
        unsafe { drop(Box::from_raw(k as *mut RKey)) };
    }
}
pub(crate) extern "C" fn rm_key_exists(ctx: Ctx, name: Str) -> c_int {
    let Some(host) = with_ctx(ctx as *mut c_void) else {
        return 0;
    };
    let Some(s) = with_string(name) else {
        return 0;
    };
    let Some(ds) = host.dataset else {
        return 0;
    };
    unsafe { (&mut *ds).get_db(host.db, &s.data).is_some() as c_int }
}
pub(crate) extern "C" fn rm_key_type(k: Key) -> c_int {
    with_key(k).map_or(0, |k| key_type(&k.entry))
}
pub(crate) extern "C" fn rm_value_length(k: Key) -> usize {
    let Some(k) = with_key(k) else {
        return 0;
    };
    match k.entry.as_ref().map(|e| &e.data) {
        Some(Data::String(b)) => b.len(),
        Some(Data::List(l)) => l.len(),
        Some(Data::Set(s)) => s.len(),
        Some(Data::Hash(h)) => h.len(),
        Some(Data::Zset(z)) => z.len(),
        Some(Data::Stream(st)) => st.entries.len(),
        Some(Data::Array(a)) => a.elements.len(),
        Some(Data::Bitmap { payload, .. }) => payload.len(),
        Some(Data::Module { body, .. }) => body.len(),
        _ => 0,
    }
}
pub(crate) extern "C" fn rm_delete_key(k: Key) -> c_int {
    if let Some(k) = with_key(k)
        && k.entry.is_some()
    {
        k.entry = None;
        k.dirty = true;
        return 0;
    }
    1
}
pub(crate) extern "C" fn rm_unlink_key(k: Key) -> c_int {
    rm_delete_key(k)
}
pub(crate) extern "C" fn rm_string_set(k: Key, s: Str) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    let data = with_string(s).map(|x| x.data.clone()).unwrap_or_default();
    let deadline = k.entry.as_ref().and_then(|e| e.deadline);
    k.entry = Some(Entry {
        data: Data::String(data.into()),
        deadline,
        field_ttls: BTreeMap::new(),
        attrs: vec![],
    });
    k.dirty = true;
    0
}
pub(crate) extern "C" fn rm_string_dma(k: Key, len: *mut usize, _mode: c_int) -> *mut c_char {
    let Some(k) = with_key(k) else {
        return std::ptr::null_mut();
    };
    match k.entry.as_ref().map(|e| &e.data) {
        None => {
            if !len.is_null() {
                unsafe { *len = 0 };
            }
            Box::leak(b"\0".to_vec().into_boxed_slice()).as_mut_ptr() as *mut c_char
        }
        Some(Data::String(b)) => {
            k.dma = b.to_vec();
            k.dma_active = true;
            if k.dma.is_empty() {
                k.dma.push(0);
                k.dma.pop();
            }
            if !len.is_null() {
                unsafe { *len = b.len() };
            }
            let ptr = k.dma.as_mut_ptr();
            ptr as *mut c_char
        }
        _ => std::ptr::null_mut(),
    }
}
pub(crate) extern "C" fn rm_string_truncate(k: Key, newlen: usize) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    let deadline = k.entry.as_ref().and_then(|e| e.deadline);
    match k.entry.as_mut().map(|e| &mut e.data) {
        Some(Data::String(b)) => {
            b.resize(newlen, 0);
            k.dirty = true;
            0
        }
        None => {
            k.entry = Some(Entry {
                data: Data::String(vec![0; newlen].into()),
                deadline,
                field_ttls: BTreeMap::new(),
                attrs: vec![],
            });
            k.dirty = true;
            0
        }
        _ => 1,
    }
}
pub(crate) extern "C" fn rm_get_abs_expire(k: Key) -> c_longlong {
    with_key(k)
        .and_then(|k| k.entry.as_ref().and_then(|e| e.deadline))
        .unwrap_or(-1)
}
pub(crate) extern "C" fn rm_set_abs_expire(k: Key, expire: c_longlong) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    let Some(e) = k.entry.as_mut() else {
        return 1;
    };
    let normalized = if expire == -1 || expire == 0 {
        None
    } else {
        Some(expire)
    };
    e.deadline = normalized;
    k.dirty = true;
    0
}
pub(crate) extern "C" fn rm_get_expire(k: Key) -> c_longlong {
    let Some(k) = with_key(k) else {
        return -1;
    };
    let now = now_ms();
    k.entry
        .as_ref()
        .and_then(|e| e.deadline)
        .map(|d| (d - now).max(0))
        .unwrap_or(-1)
}
pub(crate) extern "C" fn rm_set_expire(k: Key, expire: c_longlong) -> c_int {
    if expire < 0 {
        return rm_set_abs_expire(k, -1);
    }
    rm_set_abs_expire(k, now_ms() + expire)
}
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn list_of(k: &mut RKey) -> Option<&mut VecDeque<Vec<u8>>> {
    match k.entry.as_mut().map(|e| &mut e.data) {
        Some(Data::List(l)) => Some(l),
        _ => None,
    }
}
pub(crate) extern "C" fn rm_list_push(k: Key, where_: c_int, ele: Str) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    let data = with_string(ele).map(|s| s.data.clone()).unwrap_or_default();
    if k.entry.is_none() {
        k.entry = Some(Entry {
            data: Data::List(VecDeque::new()),
            deadline: None,
            field_ttls: BTreeMap::new(),
            attrs: vec![],
        });
    }
    let Some(l) = list_of(k) else {
        return 1;
    };
    if where_ == 0 {
        l.push_front(data);
    } else {
        l.push_back(data);
    }
    k.dirty = true;
    0
}
pub(crate) extern "C" fn rm_list_pop(k: Key, where_: c_int) -> Str {
    let Some(k) = with_key(k) else {
        return std::ptr::null_mut();
    };
    let Some(l) = list_of(k) else {
        return std::ptr::null_mut();
    };
    let v = if where_ == 0 {
        l.pop_front()
    } else {
        l.pop_back()
    };
    match v {
        Some(v) => {
            k.dirty = true;
            rstring(v) as Str
        }
        None => std::ptr::null_mut(),
    }
}
fn list_index(len: usize, idx: i64) -> Option<usize> {
    let i = if idx < 0 { idx + len as i64 } else { idx };
    if i < 0 || i as usize >= len {
        None
    } else {
        Some(i as usize)
    }
}
pub(crate) extern "C" fn rm_list_get(k: Key, index: c_long) -> Str {
    let Some(k) = with_key(k) else {
        return std::ptr::null_mut();
    };
    let Some(l) = list_of(k) else {
        return std::ptr::null_mut();
    };
    match list_index(l.len(), index).and_then(|i| l.get(i).cloned()) {
        Some(v) => rstring(v) as Str,
        None => std::ptr::null_mut(),
    }
}
pub(crate) extern "C" fn rm_list_set(k: Key, index: c_long, value: Str) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    let data = with_string(value)
        .map(|s| s.data.clone())
        .unwrap_or_default();
    let Some(l) = list_of(k) else {
        return 1;
    };
    let Some(i) = list_index(l.len(), index) else {
        return 1;
    };
    l[i] = data;
    k.dirty = true;
    0
}
pub(crate) extern "C" fn rm_list_insert(k: Key, index: c_long, value: Str) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    let data = with_string(value)
        .map(|s| s.data.clone())
        .unwrap_or_default();
    if k.entry.is_none() && (index == 0 || index == -1) {
        k.entry = Some(Entry {
            data: Data::List(VecDeque::new()),
            deadline: None,
            field_ttls: BTreeMap::new(),
            attrs: vec![],
        });
        let l = list_of(k).unwrap();
        l.push_back(data);
        k.dirty = true;
        return 0;
    }
    let Some(l) = list_of(k) else {
        return 1;
    };
    let Some(i) = list_index(l.len(), index) else {
        return 1;
    };
    l.insert(i, data);
    k.dirty = true;
    0
}
pub(crate) extern "C" fn rm_list_delete(k: Key, index: c_long) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    let Some(l) = list_of(k) else {
        return 1;
    };
    let Some(i) = list_index(l.len(), index) else {
        return 1;
    };
    l.remove(i);
    k.dirty = true;
    0
}

pub(crate) extern "C" fn rm_zset_add(
    k: Key,
    score: c_double,
    ele: Str,
    flags: *mut c_int,
) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    let m = match with_string(ele) {
        Some(s) => s.data.clone(),
        None => return 1,
    };
    if k.entry.is_none() {
        k.entry = Some(Entry {
            data: Data::Zset(BTreeMap::new()),
            deadline: None,
            field_ttls: BTreeMap::new(),
            attrs: vec![],
        });
    }
    let Some(Data::Zset(z)) = k.entry.as_mut().map(|e| &mut e.data) else {
        return 1;
    };
    let in_flags = if flags.is_null() {
        0
    } else {
        unsafe { *flags }
    };
    let exists = z.contains_key(&m);
    if (in_flags & 1 != 0) && !exists {
        return 1;
    }
    if (in_flags & 2 != 0) && exists {
        return 1;
    }
    let old = z.insert(m, score);
    if !flags.is_null() {
        let mut out = 0;
        if old.is_none() {
            out |= 1 << 2;
        } else {
            out |= 1 << 3;
        }
        unsafe { *flags = out };
    }
    k.dirty = true;
    0
}
pub(crate) extern "C" fn rm_zset_incrby(
    k: Key,
    score: c_double,
    ele: Str,
    flags: *mut c_int,
    newscore: *mut c_double,
) -> c_int {
    let Some(key) = with_key(k) else {
        return 1;
    };
    let m = match with_string(ele) {
        Some(s) => s.data.clone(),
        None => return 1,
    };
    if key.entry.is_none() {
        key.entry = Some(Entry {
            data: Data::Zset(BTreeMap::new()),
            deadline: None,
            field_ttls: BTreeMap::new(),
            attrs: vec![],
        });
    }
    let Some(Data::Zset(z)) = key.entry.as_mut().map(|e| &mut e.data) else {
        return 1;
    };
    let old = z.get(&m).copied();
    let val = old.unwrap_or(0.0) + score;
    z.insert(m, val);
    if !newscore.is_null() {
        unsafe { *newscore = val };
    }
    if !flags.is_null() {
        unsafe { *flags = if old.is_none() { 1 << 2 } else { 1 << 3 } };
    }
    key.dirty = true;
    0
}
pub(crate) extern "C" fn rm_zset_score(k: Key, ele: Str, score: *mut c_double) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    let Some(m) = with_string(ele).map(|s| s.data.clone()) else {
        return 1;
    };
    match k.entry.as_ref().map(|e| &e.data) {
        Some(Data::Zset(z)) => match z.get(&m) {
            Some(v) => {
                if !score.is_null() {
                    unsafe { *score = *v };
                }
                0
            }
            None => 1,
        },
        None => 1,
        _ => 1,
    }
}
pub(crate) extern "C" fn rm_zset_rem(k: Key, ele: Str, deleted: *mut c_int) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    let Some(m) = with_string(ele).map(|s| s.data.clone()) else {
        return 1;
    };
    if k.entry.is_none() {
        if !deleted.is_null() {
            unsafe { *deleted = 0 };
        }
        return 0;
    }
    let Some(Data::Zset(z)) = k.entry.as_mut().map(|e| &mut e.data) else {
        return 1;
    };
    let removed = z.remove(&m).is_some();
    if !deleted.is_null() {
        unsafe { *deleted = removed as c_int };
    }
    if removed {
        k.dirty = true;
    }
    0
}

pub(crate) fn hash_set_raw(k: Key, flags: c_int, args: *const RedixHashArg, n: usize) -> c_int {
    let Some(k) = with_key(k) else {
        return 0;
    };
    if k.entry.is_none() {
        k.entry = Some(Entry {
            data: Data::Hash(BTreeMap::new()),
            deadline: None,
            field_ttls: BTreeMap::new(),
            attrs: vec![],
        });
    }
    let Some(Data::Hash(h)) = k.entry.as_mut().map(|e| &mut e.data) else {
        return 0;
    };
    let cfields = flags & (1 << 2) != 0;
    let nx = flags & 1 != 0;
    let xx = flags & 2 != 0;
    let mut changed = 0;
    if !args.is_null() {
        let args = unsafe { std::slice::from_raw_parts(args, n) };
        for a in args {
            let field = if cfields {
                cstr(a.field as *const c_char)
            } else {
                with_string(a.field)
                    .map(|s| s.data.clone())
                    .unwrap_or_default()
            };
            if a.value as usize == 1 {
                if h.remove(&field).is_some() {
                    changed += 1;
                }
                continue;
            }
            let value = if cfields {
                cstr(a.value as *const c_char)
            } else {
                with_string(a.value)
                    .map(|s| s.data.clone())
                    .unwrap_or_default()
            };
            let exists = h.contains_key(&field);
            if (nx && exists) || (xx && !exists) {
                continue;
            }
            h.insert(field, value);
            changed += 1;
        }
    }
    if changed > 0 {
        k.dirty = true;
    }
    changed as c_int
}
pub(crate) fn hash_get_raw(
    k: Key,
    flags: c_int,
    fields: *const *const c_void,
    outs: *const *mut c_void,
    n: usize,
) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    let Some(Data::Hash(h)) = k.entry.as_ref().map(|e| &e.data) else {
        if k.entry.is_some() {
            return 1;
        }
        return 0;
    };
    let cfields = flags & (1 << 2) != 0;
    let fields = unsafe { std::slice::from_raw_parts(fields, n) };
    let outs = unsafe { std::slice::from_raw_parts(outs, n) };
    for i in 0..n {
        let field = if cfields {
            cstr(fields[i] as *const c_char)
        } else {
            with_string(fields[i])
                .map(|s| s.data.clone())
                .unwrap_or_default()
        };
        let result = match h.get(&field) {
            Some(v) => {
                if cfields {
                    let mut b = v.clone();
                    b.push(0);
                    Box::leak(b.into_boxed_slice()).as_mut_ptr() as *mut c_void
                } else {
                    rstring(v.clone()) as *mut c_void
                }
            }
            None => std::ptr::null_mut(),
        };
        let slot = outs[i] as *mut *mut c_void;
        if !slot.is_null() {
            unsafe { *slot = result };
        }
    }
    0
}

pub(crate) extern "C" fn rm_register_string_config() -> c_int {
    0
}
pub(crate) extern "C" fn rm_register_numeric_config() -> c_int {
    0
}
pub(crate) extern "C" fn rm_register_bool_config() -> c_int {
    0
}
pub(crate) extern "C" fn rm_register_enum_config() -> c_int {
    0
}

pub fn lookup_keys(name: &str) -> Option<*mut c_void> {
    macro_rules! api {
        ($n:literal, $f:expr) => {
            if name == concat!("RedisModule_", $n) {
                return Some($f as *const () as *mut c_void);
            }
        };
    }
    api!("OpenKey", rm_open_key);
    api!("OpenKeyReadOnly", rm_open_key);
    api!("CloseKey", rm_close_key);
    api!("KeyExists", rm_key_exists);
    api!("KeyType", rm_key_type);
    api!("ValueLength", rm_value_length);
    api!("DeleteKey", rm_delete_key);
    api!("UnlinkKey", rm_unlink_key);
    api!("StringSet", rm_string_set);
    api!("StringDMA", rm_string_dma);
    api!("StringTruncate", rm_string_truncate);
    api!("GetExpire", rm_get_expire);
    api!("SetExpire", rm_set_expire);
    api!("GetAbsExpire", rm_get_abs_expire);
    api!("SetAbsExpire", rm_set_abs_expire);
    api!("ListPush", rm_list_push);
    api!("ListPop", rm_list_pop);
    api!("ListGet", rm_list_get);
    api!("ListSet", rm_list_set);
    api!("ListInsert", rm_list_insert);
    api!("ListDelete", rm_list_delete);
    api!("ZsetAdd", rm_zset_add);
    api!("ZsetIncrby", rm_zset_incrby);
    api!("ZsetScore", rm_zset_score);
    api!("ZsetRem", rm_zset_rem);
    api!("HashSet", ffi::redix_shim_hash_set);
    api!("HashGet", ffi::redix_shim_hash_get);
    api!("CreateDataType", rm_create_data_type);
    api!("ModuleTypeSetValue", rm_module_type_set_value);
    api!("ModuleTypeReplaceValue", rm_module_type_replace_value);
    api!("ModuleTypeGetType", rm_module_type_get_type);
    api!("ModuleTypeGetValue", rm_module_type_get_value);
    api!("IsIOError", rm_is_io_error);
    api!("SaveUnsigned", rm_save_unsigned);
    api!("LoadUnsigned", rm_load_unsigned);
    api!("SaveSigned", rm_save_signed);
    api!("LoadSigned", rm_load_signed);
    api!("SaveString", rm_save_string);
    api!("SaveStringBuffer", rm_save_string_buffer);
    api!("LoadString", rm_load_string);
    api!("LoadStringBuffer", rm_load_string_buffer);
    api!("SaveDouble", rm_save_double);
    api!("LoadDouble", rm_load_double);
    api!("SaveFloat", rm_save_float);
    api!("LoadFloat", rm_load_float);
    api!("RegisterStringConfig", rm_register_string_config);
    api!("RegisterNumericConfig", rm_register_numeric_config);
    api!("RegisterBoolConfig", rm_register_bool_config);
    api!("RegisterEnumConfig", rm_register_enum_config);
    None
}

// Unused imports are kept for ABI completeness of stream/collection signatures.
#[allow(dead_code)]
fn _stream_types(_: ConsumerGroup, _: ConsumerState, _: Pending, _: StreamData, _: StreamId) {}
#[allow(dead_code)]
fn _extra_types(_: BTreeSet<u8>, _: ModuleCommandHandle, _: c_void) {}
