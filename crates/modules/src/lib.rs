//! Redis Modules host: dynamic C loading, API table and command dispatch.
#![allow(unsafe_code)]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    clippy::type_complexity,
    clippy::too_many_arguments,
    improper_ctypes,
    improper_ctypes_definitions
)]
mod ffi;
mod types;
use rr_engine::Engine;
use rr_kernel::Reply;
use std::{
    collections::{BTreeMap, HashMap},
    ffi::{CStr, CString, c_char, c_int, c_void},
    path::Path,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};
use types::*;
pub use types::{ModuleTypeInfo, TypeMethods};

#[derive(Clone)]
pub struct CommandEntry {
    pub name: String,
    pub module: String,
    pub callback: usize,
    pub flags: String,
    pub firstkey: i32,
    pub lastkey: i32,
    pub keystep: i32,
    pub acl_categories: String,
}
pub struct LoadedModule {
    pub name: String,
    pub ver: i32,
    pub path: String,
    pub args: Vec<Vec<u8>>,
    pub handle: *mut c_void,
    pub commands: Vec<String>,
    pub types: Vec<u64>,
}
unsafe impl Send for LoadedModule {}
pub struct Registry {
    pub modules: BTreeMap<String, LoadedModule>,
    pub commands: HashMap<String, CommandEntry>,
    pub types: HashMap<u64, ModuleTypeInfo>,
    pub type_ptrs: HashMap<u64, usize>,
    pub configs: BTreeMap<String, String>,
}
static ANY_COMMANDS: AtomicBool = AtomicBool::new(false);
static SERVER_VERSION: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(0x0007_0407);
pub fn current_server_version() -> i32 {
    SERVER_VERSION.load(Ordering::Relaxed)
}
#[inline]
pub fn commands_registered() -> bool {
    ANY_COMMANDS.load(Ordering::Acquire)
}
pub fn registry() -> &'static Mutex<Registry> {
    static R: OnceLock<Mutex<Registry>> = OnceLock::new();
    R.get_or_init(|| {
        Mutex::new(Registry {
            modules: BTreeMap::new(),
            commands: HashMap::new(),
            types: HashMap::new(),
            type_ptrs: HashMap::new(),
            configs: BTreeMap::new(),
        })
    })
}
pub fn get_api_ptr() -> *const c_void {
    RedisModule_GetApi as *const () as *const c_void
}
pub fn on_load_ctx() -> *mut CtxRepr {
    Box::into_raw(Box::new(CtxRepr {
        api: get_api_ptr(),
        host: std::ptr::null_mut(),
    }))
}
pub fn install_ctx(host: *mut HostCtx) -> *mut CtxRepr {
    Box::into_raw(Box::new(CtxRepr {
        api: get_api_ptr(),
        host,
    }))
}
pub fn drop_ctx(p: *mut CtxRepr) {
    if !p.is_null() {
        unsafe {
            drop(Box::from_raw(p));
        }
    }
}

#[cfg(target_os = "linux")]
#[link(name = "dl")]
unsafe extern "C" {
    fn dlopen(filename: *const c_char, flags: c_int) -> *mut c_void;
    fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
    fn dlclose(handle: *mut c_void) -> c_int;
    fn dlerror() -> *const c_char;
}
#[cfg(not(target_os = "linux"))]
unsafe extern "C" {
    fn dlopen(filename: *const c_char, flags: c_int) -> *mut c_void;
    fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
    fn dlclose(handle: *mut c_void) -> c_int;
    fn dlerror() -> *const c_char;
}
fn dl_error() -> String {
    unsafe {
        let p = dlerror();
        if p.is_null() {
            "unknown dynamic loader error".into()
        } else {
            CStr::from_ptr(p).to_string_lossy().to_string()
        }
    }
}

pub fn load_module(
    path: &str,
    args: Vec<Vec<u8>>,
    configs: Vec<(String, String)>,
) -> Result<String, String> {
    load_module_with_version(path, args, configs, 0x0007_0407)
}

pub fn load_module_with_version(
    path: &str,
    args: Vec<Vec<u8>>,
    configs: Vec<(String, String)>,
    server_version: i32,
) -> Result<String, String> {
    let resolved = if Path::new(path).exists() {
        path.to_string()
    } else {
        // Permit short names relative to the current directory.
        path.to_string()
    };
    let cpath = CString::new(resolved.clone()).map_err(|_| "invalid module path")?;
    let flag = 2 | if cfg!(target_os = "macos") { 4 } else { 0 };
    let handle = unsafe { dlopen(cpath.as_ptr(), flag) };
    if handle.is_null() {
        return Err(format!(
            "Error loading module from {resolved}: {}",
            dl_error()
        ));
    }
    let sym = CString::new("RedisModule_OnLoad").unwrap();
    let onload = unsafe { dlsym(handle, sym.as_ptr()) };
    if onload.is_null() {
        unsafe { dlclose(handle) };
        return Err("module does not export RedisModule_OnLoad".into());
    }
    SERVER_VERSION.store(server_version, Ordering::Release);
    let mut host = Box::new(HostCtx::new(
        String::new(),
        "default".into(),
        Default::default(),
        false,
    ));
    host.loading = true;
    host.server_version = server_version;
    let (old_commands, old_types): (
        std::collections::HashSet<String>,
        std::collections::HashSet<u64>,
    ) = {
        let reg = registry().lock().unwrap();
        (
            reg.commands.keys().cloned().collect(),
            reg.types.keys().cloned().collect(),
        )
    };
    for (k, v) in configs {
        crate::registry().lock().unwrap().configs.insert(k, v);
    }
    let ctx = install_ctx(&mut *host);
    let mut arg_ptrs: Vec<*mut RString> = args.iter().map(|a| rstring(a.clone())).collect();
    let argv_ptr = if arg_ptrs.is_empty() {
        std::ptr::null_mut()
    } else {
        arg_ptrs.as_mut_ptr()
    };
    let f: unsafe extern "C" fn(*mut CtxRepr, *mut *mut RString, c_int) -> c_int =
        unsafe { std::mem::transmute(onload) };
    let rc = unsafe { f(ctx, argv_ptr, args.len() as c_int) };
    drop_ctx(ctx);
    let rollback = |name: &str| {
        let mut reg = registry().lock().unwrap();
        let removed: Vec<String> = reg
            .commands
            .iter()
            .filter(|(k, c)| !old_commands.contains(*k) && !name.is_empty() && c.module == name)
            .map(|(k, _)| k.clone())
            .collect();
        for k in removed {
            reg.commands.remove(&k);
            rr_engine::Acl::unregister_command(&k);
            rr_commands::unregister_module_command(&k);
        }
        reg.types
            .retain(|k, t| old_types.contains(k) || (!name.is_empty() && t.module != name));
        ANY_COMMANDS.store(!reg.commands.is_empty(), Ordering::Release);
    };
    if rc != 0 {
        rollback(&host.module);
        unsafe { dlclose(handle) };
        return Err("module OnLoad returned an error".into());
    }
    let name = host.module.clone();
    if name.is_empty() {
        rollback("");
        unsafe { dlclose(handle) };
        return Err("module did not set its name".into());
    }
    let mut reg = registry().lock().unwrap();
    if reg.modules.contains_key(&name) {
        rollback(&name);
        unsafe { dlclose(handle) };
        return Err(format!("module '{name}' already loaded"));
    }
    let commands: Vec<String> = reg
        .commands
        .iter()
        .filter(|(_, c)| c.module == name)
        .map(|(k, _)| k.clone())
        .collect();
    let types: Vec<u64> = reg
        .types
        .iter()
        .filter(|(_, t)| t.module == name)
        .map(|(k, _)| *k)
        .collect();
    reg.modules.insert(
        name.clone(),
        LoadedModule {
            name: name.clone(),
            ver: host.module_ver,
            path: resolved,
            args,
            handle,
            commands,
            types,
        },
    );
    Ok(name)
}

pub fn unload_module(name: &str) -> Result<(), String> {
    let (handle, cmds, types, has_unload) = {
        let mut reg = registry().lock().unwrap();
        let Some(m) = reg.modules.remove(name) else {
            return Err("No such module with that name".into());
        };
        for c in &m.commands {
            reg.commands.remove(c);
            rr_engine::Acl::unregister_command(c);
            rr_commands::unregister_module_command(c);
        }
        for t in &m.types {
            reg.types.remove(t);
            reg.type_ptrs.remove(t);
        }
        ANY_COMMANDS.store(!reg.commands.is_empty(), Ordering::Release);
        (m.handle, m.commands.len(), m.types.len(), true)
    };
    let _ = (cmds, types);
    let sym = CString::new("RedisModule_OnUnload").unwrap();
    let onunload = unsafe { dlsym(handle, sym.as_ptr()) };
    if !onunload.is_null() {
        let mut host = Box::new(HostCtx::new(
            name.to_string(),
            "default".into(),
            Default::default(),
            false,
        ));
        let ctx = install_ctx(&mut *host);
        let f: unsafe extern "C" fn(*mut CtxRepr) = unsafe { std::mem::transmute(onunload) };
        unsafe { f(ctx) };
        drop_ctx(ctx);
    }
    if has_unload {
        unsafe { dlclose(handle) };
    }
    Ok(())
}

pub fn module_list() -> Reply {
    let reg = registry().lock().unwrap();
    Reply::Array(
        reg.modules
            .values()
            .map(|m| {
                Reply::Map(vec![
                    Reply::bulk("name"),
                    Reply::bulk(m.name.as_str()),
                    Reply::bulk("ver"),
                    Reply::Int(m.ver as i64),
                    Reply::bulk("path"),
                    Reply::bulk(m.path.as_str()),
                    Reply::bulk("args"),
                    Reply::Array(m.args.iter().cloned().map(Reply::Bulk).collect()),
                ])
            })
            .collect(),
    )
}

pub fn dispatch(
    engine: &std::sync::Arc<Engine>,
    user: &str,
    db: u8,
    resp3: bool,
    client_id: u64,
    args: &[Vec<u8>],
) -> Option<Reply> {
    if !ANY_COMMANDS.load(Ordering::Acquire) {
        return None;
    }
    let cmd = String::from_utf8_lossy(args.first()?).to_ascii_lowercase();
    let (entry, call_name) = {
        let reg = registry().lock().unwrap();
        if let Some(e) = reg.commands.get(&cmd) {
            (e.clone(), cmd.clone())
        } else {
            let sub = args
                .get(1)
                .map(|a| String::from_utf8_lossy(a).to_ascii_lowercase())
                .unwrap_or_default();
            let full = format!("{cmd}|{sub}");
            let e = reg.commands.get(&full)?;
            (e.clone(), full)
        }
    };
    let acl = engine.acl().clone();
    let module = entry.module.clone();
    let callback: unsafe extern "C" fn(*mut CtxRepr, *mut *mut RString, c_int) -> c_int =
        unsafe { std::mem::transmute(entry.callback) };
    let mut strings: Vec<*mut RString> = args.iter().map(|a| rstring(a.clone())).collect();
    let argv = strings.as_mut_ptr();
    let argc = strings.len() as c_int;
    let reply = engine.run_with(user, db, move |dataset, t| {
        let mut host = Box::new(HostCtx::new(module, user.to_string(), acl, resp3));
        host.server_version = version_number(engine.compat().as_str());
        SERVER_VERSION.store(host.server_version, Ordering::Release);
        host.client_id = client_id;
        host.dataset = Some(unsafe {
            std::mem::transmute::<
                &mut dyn rr_commands::Dataset,
                *mut (dyn rr_commands::Dataset + 'static),
            >(dataset)
        });
        host.time = t;
        host.db = db;
        host.current_cmd = call_name;
        let ctx = install_ctx(&mut *host);
        let _ = unsafe { callback(ctx, argv, argc) };
        let rep = host.finalize();
        drop_ctx(ctx);
        rep
    });
    for s in strings {
        // Module strings remain live for the process unless collected by the
        // module; command arguments are cached for safety across callbacks.
        std::mem::forget(unsafe { Box::from_raw(s) });
    }
    Some(reply)
}
#[unsafe(no_mangle)]
pub extern "C" fn RedisModule_GetApi(name: *const c_char, out: *mut *mut c_void) -> c_int {
    if name.is_null() || out.is_null() {
        return 1;
    }
    let n = unsafe { CStr::from_ptr(name) }.to_string_lossy();
    if let Some(p) = ffi::lookup(&n) {
        unsafe { *out = p };
        0
    } else {
        1
    }
}
pub fn set_module_attribs(host: &mut HostCtx, name: &str, ver: i32, apiver: i32) {
    host.module = name.to_string();
    host.module_ver = ver;
    host.module_apiver = apiver;
}
pub fn version_number(version: &str) -> i32 {
    let mut parts = version.split('.').map(|p| p.parse::<u32>().unwrap_or(0));
    let major = parts.next().unwrap_or(0) as i32;
    let minor = parts.next().unwrap_or(0) as i32;
    let patch = parts.next().unwrap_or(0) as i32;
    (major << 16) | (minor << 8) | patch
}
pub fn create_command(
    ctx: &mut HostCtx,
    name: &str,
    callback: usize,
    flags: &str,
    firstkey: i32,
    lastkey: i32,
    keystep: i32,
) -> i32 {
    let mut reg = registry().lock().unwrap();
    let module = ctx.module.clone();
    if name.is_empty() || reg.commands.contains_key(&name.to_ascii_lowercase()) {
        return 1;
    }
    ANY_COMMANDS.store(true, Ordering::Release);
    rr_engine::Acl::register_command(name);
    rr_commands::register_module_command(name, flags, firstkey, lastkey, keystep);
    reg.commands.insert(
        name.to_ascii_lowercase(),
        CommandEntry {
            name: name.to_string(),
            module,
            callback,
            flags: flags.to_string(),
            firstkey,
            lastkey,
            keystep,
            acl_categories: String::new(),
        },
    );
    0
}
pub fn has_command(name: &str) -> bool {
    registry()
        .lock()
        .unwrap()
        .commands
        .contains_key(&name.to_ascii_lowercase())
}
pub fn command_entries() -> Vec<CommandEntry> {
    registry()
        .lock()
        .unwrap()
        .commands
        .values()
        .cloned()
        .collect()
}
pub use ffi::*;
