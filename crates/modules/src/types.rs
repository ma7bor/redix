//! Core C ABI types and per-call host context for the module runtime.
use rr_commands::Dataset;
use rr_engine::Acl;
use rr_kernel::Reply;
use rr_keyspace::{Data, Entry};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
};

#[repr(C)]
pub struct CtxRepr {
    pub api: *const std::ffi::c_void,
    pub host: *mut HostCtx,
}
pub struct RString {
    pub data: Vec<u8>,
}
pub struct RKey {
    pub db: u8,
    pub key: Vec<u8>,
    pub entry: Option<Entry>,
    pub dirty: bool,
    pub dataset: *mut (dyn Dataset + 'static),
    pub changed_type: bool,
    pub dma: Vec<u8>,
    pub dma_active: bool,
}
#[derive(Clone)]
pub struct TypeMethods {
    pub version: u64,
    pub rdb_load: usize,
    pub rdb_save: usize,
    pub aof_rewrite: usize,
    pub mem_usage: usize,
    pub digest: usize,
    pub free: usize,
    pub aux_load: usize,
    pub aux_save: usize,
    pub aux_save_triggers: i32,
    pub free_effort: usize,
    pub unlink: usize,
    pub copy: usize,
    pub defrag: usize,
    pub mem_usage2: usize,
    pub free_effort2: usize,
    pub unlink2: usize,
    pub copy2: usize,
    pub aux_save2: usize,
}
impl Default for TypeMethods {
    fn default() -> Self {
        Self {
            version: 5,
            rdb_load: 0,
            rdb_save: 0,
            aof_rewrite: 0,
            mem_usage: 0,
            digest: 0,
            free: 0,
            aux_load: 0,
            aux_save: 0,
            aux_save_triggers: 0,
            free_effort: 0,
            unlink: 0,
            copy: 0,
            defrag: 0,
            mem_usage2: 0,
            free_effort2: 0,
            unlink2: 0,
            copy2: 0,
            aux_save2: 0,
        }
    }
}
pub struct ModuleTypeInfo {
    pub id: u64,
    pub name: String,
    pub encver: i32,
    pub module: String,
    pub methods: TypeMethods,
}

#[derive(Clone)]
pub enum CallValue {
    Error(String),
    Status(String),
    Int(i64),
    Bulk(Vec<u8>),
    Null,
    Array(Vec<CallValue>),
    Map(Vec<(CallValue, CallValue)>),
    Set(Vec<CallValue>),
    Bool(bool),
    Double(f64),
    BigNumber(String),
    Verbatim(String, Vec<u8>),
    Attribute(Vec<(CallValue, CallValue)>),
}
impl CallValue {
    pub fn from_reply(r: Reply) -> Self {
        match r {
            Reply::Simple(s) => CallValue::Status(s),
            Reply::Status(s) => CallValue::Status(s.to_string()),
            Reply::Error(e) => CallValue::Error(e),
            Reply::Int(i) => CallValue::Int(i),
            Reply::Bulk(b) => CallValue::Bulk(b),
            Reply::Null | Reply::Abort => CallValue::Null,
            Reply::Double(d) => CallValue::Double(d),
            Reply::Bool(b) => CallValue::Bool(b),
            Reply::BigNumber(s) => CallValue::BigNumber(s),
            Reply::Verbatim(f, d) => {
                CallValue::Verbatim(String::from_utf8_lossy(&f).to_string(), d)
            }
            Reply::Attribute(items) => {
                let mut pairs = vec![];
                let mut it = items.into_iter();
                while let (Some(k), Some(v)) = (it.next(), it.next()) {
                    pairs.push((Self::from_reply(k), Self::from_reply(v)));
                }
                CallValue::Attribute(pairs)
            }
            Reply::Map(items) | Reply::Pairs(items) => {
                let mut pairs = vec![];
                let mut it = items.into_iter();
                while let (Some(k), Some(v)) = (it.next(), it.next()) {
                    pairs.push((Self::from_reply(k), Self::from_reply(v)));
                }
                CallValue::Map(pairs)
            }
            Reply::Set(items) => CallValue::Set(items.into_iter().map(Self::from_reply).collect()),
            Reply::Scored(items)
            | Reply::Push(items)
            | Reply::Array(items)
            | Reply::Multi(items) => {
                CallValue::Array(items.into_iter().map(Self::from_reply).collect())
            }
        }
    }
    pub fn to_reply(&self) -> Reply {
        match self {
            CallValue::Error(e) => Reply::Error(e.clone()),
            CallValue::Status(s) => Reply::Simple(s.clone()),
            CallValue::Int(i) => Reply::Int(*i),
            CallValue::Bulk(b) => Reply::Bulk(b.clone()),
            CallValue::Null => Reply::Null,
            CallValue::Array(a) => Reply::Array(a.iter().map(|x| x.to_reply()).collect()),
            CallValue::Map(m) => Reply::Map(
                m.iter()
                    .flat_map(|(k, v)| [k.to_reply(), v.to_reply()])
                    .collect(),
            ),
            CallValue::Set(s) => Reply::Set(s.iter().map(|x| x.to_reply()).collect()),
            CallValue::Bool(b) => Reply::Bool(*b),
            CallValue::Double(d) => Reply::Double(*d),
            CallValue::BigNumber(s) => Reply::BigNumber(s.clone()),
            CallValue::Verbatim(f, d) => Reply::Verbatim(f.as_bytes().to_vec(), d.clone()),
            CallValue::Attribute(a) => Reply::Attribute(
                a.iter()
                    .flat_map(|(k, v)| [k.to_reply(), v.to_reply()])
                    .collect(),
            ),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    Array,
    Map,
    Set,
    Attribute,
}
pub struct Frame {
    pub kind: FrameKind,
    pub items: Vec<Reply>,
    pub expected: Option<usize>,
    pub postponed: bool,
}
pub struct HostCtx {
    pub module: String,
    pub module_ver: i32,
    pub module_apiver: i32,
    pub server_version: i32,
    pub client_id: u64,
    pub db: u8,
    pub dataset: Option<*mut (dyn Dataset + 'static)>,
    pub user: String,
    pub acl: Arc<Acl>,
    pub time: i64,
    pub frames: Vec<Frame>,
    pub top_reply: Option<Reply>,
    pub current_cmd: String,
    pub is_keys_request: bool,
    pub keys_positions: Vec<i32>,
    pub resp3: bool,
    pub loading: bool,
    pub auto_memory: bool,
}
unsafe impl Send for HostCtx {}

impl HostCtx {
    pub fn new(module: String, user: String, acl: Arc<Acl>, resp3: bool) -> Self {
        Self {
            module,
            module_ver: 0,
            module_apiver: 0,
            server_version: 0x0007_0407,
            client_id: 1,
            db: 0,
            dataset: None,
            user,
            acl,
            time: 0,
            frames: vec![Frame {
                kind: FrameKind::Array,
                items: vec![],
                expected: None,
                postponed: false,
            }],
            top_reply: None,
            current_cmd: String::new(),
            is_keys_request: false,
            keys_positions: vec![],
            resp3,
            loading: false,
            auto_memory: false,
        }
    }
    pub fn push(&mut self, r: Reply) {
        if self.frames.len() == 1 {
            self.top_reply = Some(r);
            return;
        }
        let last = self.frames.last_mut().unwrap();
        last.items.push(r);
        self.collapse();
    }
    pub fn collapse(&mut self) {
        loop {
            if self.frames.len() <= 1 {
                break;
            }
            let ready = {
                let f = self.frames.last().unwrap();
                if f.postponed {
                    false
                } else {
                    f.expected.is_some_and(|n| f.items.len() >= n)
                }
            };
            if !ready {
                break;
            }
            let f = self.frames.pop().unwrap();
            let n = f.expected.unwrap_or(f.items.len());
            let items = if f.kind == FrameKind::Array {
                f.items
            } else {
                f.items.into_iter().take(n).collect()
            };
            let reply = match f.kind {
                FrameKind::Array => Reply::Array(items),
                FrameKind::Map => Reply::Map(items),
                FrameKind::Set => Reply::Set(items),
                FrameKind::Attribute => Reply::Attribute(items),
            };
            if self.frames.len() == 1 {
                self.top_reply = Some(reply);
                break;
            }
            self.frames.last_mut().unwrap().items.push(reply);
        }
    }
    pub fn begin(&mut self, kind: FrameKind, len: Option<usize>) {
        self.frames.push(Frame {
            kind,
            items: vec![],
            expected: len,
            postponed: len.is_none(),
        });
        self.collapse();
    }
    pub fn set_len(&mut self, kind: FrameKind, len: usize) {
        if let Some(f) = self.frames.last_mut()
            && f.kind == kind
        {
            f.expected = Some(if matches!(kind, FrameKind::Map | FrameKind::Attribute) {
                len * 2
            } else {
                len
            });
            f.postponed = false;
        }
        self.collapse();
    }
    pub fn finalize(mut self) -> Reply {
        while self.frames.len() > 1 {
            let f = self.frames.pop().unwrap();
            let reply = match f.kind {
                FrameKind::Array => Reply::Array(f.items),
                FrameKind::Map => Reply::Map(f.items),
                FrameKind::Set => Reply::Set(f.items),
                FrameKind::Attribute => Reply::Attribute(f.items),
            };
            if self.frames.len() == 1 {
                if self.top_reply.is_none() {
                    self.top_reply = Some(reply);
                } else {
                    self.frames.last_mut().unwrap().items.push(reply);
                }
            } else {
                self.frames.last_mut().unwrap().items.push(reply);
            }
        }
        self.top_reply.take().unwrap_or(Reply::Null)
    }
    pub fn open_key(&mut self, key: &[u8], _mode: i32) -> Option<Box<RKey>> {
        let dataset = self.dataset?;
        let entry = unsafe { (&mut *dataset).get_db(self.db, key) };
        Some(Box::new(RKey {
            db: self.db,
            key: key.to_vec(),
            entry,
            dirty: false,
            dataset,
            changed_type: false,
            dma: Vec::new(),
            dma_active: false,
        }))
    }
}

pub fn with_ctx<'a>(ctx: *mut std::ffi::c_void) -> Option<&'a mut HostCtx> {
    if ctx.is_null() {
        return None;
    }
    let repr = unsafe { &mut *(ctx as *mut CtxRepr) };
    if repr.host.is_null() {
        None
    } else {
        Some(unsafe { &mut *repr.host })
    }
}
pub fn with_key<'a>(key: *mut std::ffi::c_void) -> Option<&'a mut RKey> {
    if key.is_null() {
        None
    } else {
        Some(unsafe { &mut *(key as *mut RKey) })
    }
}
pub fn with_string<'a>(s: *const std::ffi::c_void) -> Option<&'a RString> {
    if s.is_null() {
        None
    } else {
        Some(unsafe { &*(s as *const RString) })
    }
}
pub fn with_string_mut<'a>(s: *mut std::ffi::c_void) -> Option<&'a mut RString> {
    if s.is_null() {
        None
    } else {
        Some(unsafe { &mut *(s as *mut RString) })
    }
}

pub fn rstring(data: Vec<u8>) -> *mut RString {
    Box::into_raw(Box::new(RString { data }))
}
pub fn cstr(p: *const std::ffi::c_char) -> Vec<u8> {
    if p.is_null() {
        return vec![];
    }
    unsafe {
        let mut len = 0usize;
        while *p.add(len) != 0 {
            len += 1;
        }
        std::slice::from_raw_parts(p as *const u8, len).to_vec()
    }
}
pub fn cstring(p: *const std::ffi::c_char) -> String {
    String::from_utf8_lossy(&cstr(p)).to_string()
}

pub type ModuleValMap = HashMap<(u8, Vec<u8>), (u64, usize)>;
pub fn module_values() -> &'static Mutex<ModuleValMap> {
    static V: OnceLock<Mutex<ModuleValMap>> = OnceLock::new();
    V.get_or_init(|| Mutex::new(HashMap::new()))
}
pub fn key_type(d: &Option<Entry>) -> i32 {
    match d.as_ref().map(|e| &e.data) {
        None => 0,
        Some(Data::String(_)) => 1,
        Some(Data::List(_)) => 2,
        Some(Data::Hash(_)) => 3,
        Some(Data::Set(_)) => 4,
        Some(Data::Zset(_)) => 5,
        Some(Data::Module { .. }) => 6,
        Some(Data::Stream(_)) => 7,
        Some(Data::Array(_)) => 8,
        Some(Data::Bitmap { .. }) => 9,
        _ => 0,
    }
}
pub fn module_type_charset() -> &'static [u8; 64] {
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
}
pub fn encode_type_id(name: &str, encver: i32) -> u64 {
    let mut v: u64 = 0;
    let chars = module_type_charset();
    let mut bytes = name.as_bytes().to_vec();
    bytes.resize(9, b'A');
    for &b in bytes.iter().take(9) {
        let idx = chars.iter().position(|c| *c == b).unwrap_or(0) as u64;
        v = (v << 6) | idx;
    }
    (v << 10) | (encver as u64 & 1023)
}
