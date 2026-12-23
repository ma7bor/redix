//! Module data types, callbacks and RDB serialization primitives.
use super::*;
use crate::ffi::*;

// Module data types.
pub(super) extern "C" fn rm_create_data_type(
    ctx: Ctx,
    name: *const c_char,
    encver: c_int,
    methods: *const c_void,
) -> *mut c_void {
    let Some(host) = with_ctx(ctx as *mut c_void) else {
        return std::ptr::null_mut();
    };
    let name_s = cstring(name);
    if name_s.is_empty() || name_s.len() > 9 {
        return std::ptr::null_mut();
    }
    let mut m = TypeMethods::default();
    if !methods.is_null() {
        let p = methods as *const u64;
        unsafe {
            let read = |i: usize| *p.add(i);
            m.version = read(0);
            m.rdb_load = read(1) as usize;
            m.rdb_save = read(2) as usize;
            m.aof_rewrite = read(3) as usize;
            m.mem_usage = read(4) as usize;
            m.digest = read(5) as usize;
            m.free = read(6) as usize;
            m.aux_load = read(7) as usize;
            m.aux_save = read(8) as usize;
            m.aux_save_triggers = *(p.add(9) as *const i32);
            m.free_effort = read(10) as usize;
            m.unlink = read(11) as usize;
            m.copy = read(12) as usize;
            m.defrag = read(13) as usize;
            m.mem_usage2 = read(14) as usize;
            m.free_effort2 = read(15) as usize;
            m.unlink2 = read(16) as usize;
            m.copy2 = read(17) as usize;
            m.aux_save2 = read(18) as usize;
        }
    }
    let id = encode_type_id(&name_s, encver);
    let mut reg = registry().lock().unwrap();
    if reg.types.contains_key(&id) {
        return std::ptr::null_mut();
    }
    let info = Box::new(ModuleTypeInfo {
        id,
        name: name_s,
        encver,
        module: host.module.clone(),
        methods: m,
    });
    let ptr = Box::into_raw(info);
    reg.types.insert(
        id,
        ModuleTypeInfo {
            id,
            name: unsafe { (*ptr).name.clone() },
            encver,
            module: unsafe { (*ptr).module.clone() },
            methods: unsafe { (*ptr).methods.clone() },
        },
    );
    reg.type_ptrs.insert(id, ptr as usize);
    ptr as *mut c_void
}
pub(super) extern "C" fn rm_module_type_set_value(
    k: Key,
    mt: *mut c_void,
    value: *mut c_void,
) -> c_int {
    let Some(k) = with_key(k) else {
        return 1;
    };
    if mt.is_null() {
        return 1;
    }
    let info = unsafe { &*(mt as *const ModuleTypeInfo) };
    let body = serialize_module_value(info, value);
    k.entry = Some(Entry::new(Data::Module { id: info.id, body }));
    k.dirty = true;
    module_values()
        .lock()
        .unwrap()
        .insert((k.db, k.key.clone()), (info.id, value as usize));
    0
}
pub(super) extern "C" fn rm_module_type_replace_value(
    k: Key,
    mt: *mut c_void,
    new_value: *mut c_void,
    old_value: *mut *mut c_void,
) -> c_int {
    let rc = rm_module_type_set_value(k, mt, new_value);
    if rc == 0 && !old_value.is_null() {
        unsafe { *old_value = std::ptr::null_mut() };
    }
    rc
}
pub(super) extern "C" fn rm_module_type_get_type(k: Key) -> *mut c_void {
    let Some(k) = with_key(k) else {
        return std::ptr::null_mut();
    };
    let Some(Data::Module { id, .. }) = k.entry.as_ref().map(|e| &e.data) else {
        return std::ptr::null_mut();
    };
    registry()
        .lock()
        .unwrap()
        .type_ptrs
        .get(id)
        .map_or(std::ptr::null_mut(), |p| *p as *mut c_void)
}
pub(super) extern "C" fn rm_module_type_get_value(k: Key) -> *mut c_void {
    let Some(k) = with_key(k) else {
        return std::ptr::null_mut();
    };
    let Some(Data::Module { id, body }) = k.entry.as_ref().map(|e| &e.data) else {
        return std::ptr::null_mut();
    };
    if let Some((_, ptr)) = module_values().lock().unwrap().get(&(k.db, k.key.clone())) {
        return *ptr as *mut c_void;
    }
    let info = {
        let reg = registry().lock().unwrap();
        reg.type_ptrs.get(id).and_then(|p| {
            unsafe { (*(*p as *const ModuleTypeInfo)).methods.rdb_load != 0 }.then_some(*p)
        })
    };
    let Some(info_ptr) = info else {
        return std::ptr::null_mut();
    };
    let info = unsafe { &*(info_ptr as *const ModuleTypeInfo) };
    let load: unsafe extern "C" fn(*mut c_void, c_int) -> *mut c_void =
        unsafe { std::mem::transmute(info.methods.rdb_load) };
    let mut io = RModuleIo::new_read(body);
    let ptr = unsafe { load(&mut io as *mut RModuleIo as *mut c_void, info.encver) };
    if !ptr.is_null() {
        module_values()
            .lock()
            .unwrap()
            .insert((k.db, k.key.clone()), (info.id, ptr as usize));
    }
    ptr
}

struct RModuleIo {
    buf: Vec<u8>,
    data: Vec<u8>,
    pos: usize,
    error: bool,
}
impl RModuleIo {
    fn new_write() -> Self {
        Self {
            buf: vec![],
            data: vec![],
            pos: 0,
            error: false,
        }
    }
    fn new_read(data: &[u8]) -> Self {
        Self {
            buf: vec![],
            data: data.to_vec(),
            pos: 0,
            error: false,
        }
    }
    fn rd_len(&mut self) -> u64 {
        if self.pos >= self.data.len() {
            self.error = true;
            return 0;
        }
        let b = self.data[self.pos];
        self.pos += 1;
        match b >> 6 {
            0 => (b & 63) as u64,
            1 => {
                if self.pos >= self.data.len() {
                    self.error = true;
                    return 0;
                }
                let lo = self.data[self.pos] as u64;
                self.pos += 1;
                (((b & 63) as u64) << 8) | lo
            }
            2 => {
                if b == 128 {
                    if self.pos + 4 > self.data.len() {
                        self.error = true;
                        return 0;
                    }
                    let v =
                        u32::from_be_bytes(self.data[self.pos..self.pos + 4].try_into().unwrap());
                    self.pos += 4;
                    v as u64
                } else {
                    if self.pos + 8 > self.data.len() {
                        self.error = true;
                        return 0;
                    }
                    let v =
                        u64::from_be_bytes(self.data[self.pos..self.pos + 8].try_into().unwrap());
                    self.pos += 8;
                    v
                }
            }
            _ => (b & 63) as u64,
        }
    }
    fn rd_str(&mut self) -> Vec<u8> {
        let n = self.rd_len() as usize;
        if self.pos + n > self.data.len() {
            self.error = true;
            return vec![];
        }
        let v = self.data[self.pos..self.pos + n].to_vec();
        self.pos += n;
        v
    }
}
fn io_len(v: &mut Vec<u8>, n: u64) {
    if n < 64 {
        v.push(n as u8);
    } else if n < 16384 {
        v.extend(((n as u16) | 0x4000).to_be_bytes());
    } else if n <= u32::MAX as u64 {
        v.push(128);
        v.extend((n as u32).to_be_bytes());
    } else {
        v.push(129);
        v.extend(n.to_be_bytes());
    }
}
fn serialize_module_value(info: &ModuleTypeInfo, ptr: *mut c_void) -> Vec<u8> {
    if info.methods.rdb_save == 0 {
        return vec![];
    }
    let f: unsafe extern "C" fn(*mut c_void, *mut c_void) =
        unsafe { std::mem::transmute(info.methods.rdb_save) };
    let mut io = RModuleIo::new_write();
    unsafe { f(&mut io as *mut RModuleIo as *mut c_void, ptr) };
    io.buf
}
pub(super) extern "C" fn rm_is_io_error(io: *mut c_void) -> c_int {
    if io.is_null() {
        1
    } else {
        unsafe { (*(io as *const RModuleIo)).error as c_int }
    }
}
pub(super) extern "C" fn rm_save_unsigned(io: *mut c_void, v: c_ulonglong) {
    if let Some(io) = unsafe { (io as *mut RModuleIo).as_mut() } {
        io_len(&mut io.buf, 2);
        io_len(&mut io.buf, v);
    }
}
pub(super) extern "C" fn rm_load_unsigned(io: *mut c_void) -> c_ulonglong {
    let Some(io) = (unsafe { (io as *mut RModuleIo).as_mut() }) else {
        return 0;
    };
    if io.rd_len() != 2 {
        io.error = true;
        return 0;
    }
    io.rd_len()
}
pub(super) extern "C" fn rm_save_signed(io: *mut c_void, v: c_longlong) {
    rm_save_unsigned(io, v as u64);
}
pub(super) extern "C" fn rm_load_signed(io: *mut c_void) -> c_longlong {
    rm_load_unsigned(io) as i64 as c_longlong
}
pub(super) extern "C" fn rm_save_string(io: *mut c_void, s: Str) {
    if let Some(s) = with_string(s) {
        rm_save_string_buffer(io, s.data.as_ptr() as *const c_char, s.data.len());
    }
}
pub(super) extern "C" fn rm_save_string_buffer(io: *mut c_void, s: *const c_char, len: usize) {
    if let Some(io) = unsafe { (io as *mut RModuleIo).as_mut() } {
        io_len(&mut io.buf, 5);
        io_len(&mut io.buf, len as u64);
        if !s.is_null() && len > 0 {
            io.buf
                .extend_from_slice(unsafe { std::slice::from_raw_parts(s as *const u8, len) });
        }
    }
}
pub(super) extern "C" fn rm_load_string(io: *mut c_void) -> Str {
    if let Some(io) = unsafe { (io as *mut RModuleIo).as_mut() } {
        if io.rd_len() != 5 {
            io.error = true;
            return std::ptr::null_mut();
        }
        rstring(io.rd_str()) as Str
    } else {
        std::ptr::null_mut()
    }
}
pub(super) extern "C" fn rm_load_string_buffer(io: *mut c_void, lenptr: *mut usize) -> *mut c_char {
    if let Some(io) = unsafe { (io as *mut RModuleIo).as_mut() } {
        if io.rd_len() != 5 {
            io.error = true;
            return std::ptr::null_mut();
        }
        let mut v = io.rd_str();
        let len = v.len();
        let ptr = v.as_mut_ptr();
        std::mem::forget(v);
        if !lenptr.is_null() {
            unsafe { *lenptr = len };
        }
        ptr as *mut c_char
    } else {
        std::ptr::null_mut()
    }
}
pub(super) extern "C" fn rm_save_double(io: *mut c_void, v: c_double) {
    if let Some(io) = unsafe { (io as *mut RModuleIo).as_mut() } {
        io_len(&mut io.buf, 4);
        io.buf.extend(v.to_le_bytes());
    }
}
pub(super) extern "C" fn rm_load_double(io: *mut c_void) -> c_double {
    if let Some(io) = unsafe { (io as *mut RModuleIo).as_mut() } {
        if io.rd_len() != 4 || io.pos + 8 > io.data.len() {
            io.error = true;
            return 0.0;
        }
        let v = f64::from_le_bytes(io.data[io.pos..io.pos + 8].try_into().unwrap());
        io.pos += 8;
        v
    } else {
        0.0
    }
}
pub(super) extern "C" fn rm_save_float(io: *mut c_void, v: c_float) {
    if let Some(io) = unsafe { (io as *mut RModuleIo).as_mut() } {
        io_len(&mut io.buf, 3);
        io.buf.extend(v.to_le_bytes());
    }
}
pub(super) extern "C" fn rm_load_float(io: *mut c_void) -> c_float {
    if let Some(io) = unsafe { (io as *mut RModuleIo).as_mut() } {
        if io.rd_len() != 3 || io.pos + 4 > io.data.len() {
            io.error = true;
            return 0.0;
        }
        let v = f32::from_le_bytes(io.data[io.pos..io.pos + 4].try_into().unwrap());
        io.pos += 4;
        v
    } else {
        0.0
    }
}
