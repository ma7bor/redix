use rr_kernel::Reply;
use rr_scripting::{FunctionMeta, LibraryMeta};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
struct Active {
    id: u64,
    kill: Arc<AtomicBool>,
    wrote: Arc<AtomicBool>,
}
#[derive(Clone)]
pub struct FunctionLibrary {
    pub name: String,
    pub engine: String,
    pub code: Vec<u8>,
    pub functions: Vec<FunctionMeta>,
}
#[derive(Default)]
struct Libraries {
    libs: BTreeMap<String, FunctionLibrary>,
}
impl Libraries {
    fn find_function(&self, name: &str) -> Option<(&FunctionLibrary, &FunctionMeta)> {
        for lib in self.libs.values() {
            if let Some(f) = lib.functions.iter().find(|f| f.name == name) {
                return Some((lib, f));
            }
        }
        None
    }
}
#[derive(Default)]
pub struct ScriptHub {
    scripts: Mutex<HashMap<String, Vec<u8>>>,
    functions: Mutex<Libraries>,
    active: Mutex<Vec<Active>>,
    next: AtomicU64,
}
impl ScriptHub {
    pub fn load(&self, script: &[u8]) -> String {
        let hash = rr_scripting::sha1_hex(script);
        self.scripts
            .lock()
            .unwrap()
            .insert(hash.clone(), script.to_vec());
        hash
    }
    pub fn get(&self, hash: &str) -> Option<Vec<u8>> {
        self.scripts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(hash)
            .cloned()
    }
    pub fn exists(&self, hashes: &[Vec<u8>]) -> Vec<bool> {
        let st = self.scripts.lock().unwrap_or_else(|e| e.into_inner());
        hashes
            .iter()
            .map(|h| st.contains_key(&String::from_utf8_lossy(h).to_ascii_lowercase()))
            .collect()
    }
    pub fn flush(&self) {
        self.scripts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }
    pub fn begin(&self) -> (u64, Arc<AtomicBool>, Arc<AtomicBool>) {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        let kill = Arc::new(AtomicBool::new(false));
        let wrote = Arc::new(AtomicBool::new(false));
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Active {
                id,
                kill: kill.clone(),
                wrote: wrote.clone(),
            });
        (id, kill, wrote)
    }
    pub fn end(&self, id: u64) {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|a| a.id != id);
    }
    pub fn kill(&self) -> Reply {
        let active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        if active.is_empty() {
            return Reply::err("NOTBUSY No scripts in execution right now.");
        }
        if active.iter().any(|a| a.wrote.load(Ordering::Acquire)) {
            return Reply::err(
                "UNKILLABLE Sorry the script already executed write commands against the dataset. You can either wait the script termination or kill the server in a hard way using the SHUTDOWN NOSAVE command.",
            );
        }
        for a in active.iter() {
            a.kill.store(true, Ordering::Release);
        }
        Reply::Status("OK")
    }
    pub fn is_busy(&self) -> bool {
        !self
            .active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    pub fn load_library(&self, code: &[u8], replace: bool) -> Result<String, Reply> {
        self.load_library_compat(code, replace, "7.4.7")
    }
    pub fn load_library_compat(
        &self,
        code: &[u8],
        replace: bool,
        version: &str,
    ) -> Result<String, Reply> {
        let meta: LibraryMeta = rr_scripting::validate_library_with(code, version)
            .map_err(|m| Reply::Error(format!("ERR {m}")))?;
        let mut st = self.functions.lock().unwrap_or_else(|e| e.into_inner());
        if st.libs.contains_key(&meta.name) && !replace {
            return Err(Reply::Error(format!(
                "ERR Library '{}' already exists",
                meta.name
            )));
        }
        for f in &meta.functions {
            if let Some((lib, _)) = st.find_function(&f.name)
                && lib.name != meta.name
            {
                return Err(Reply::Error(format!(
                    "ERR Function {} already exists",
                    f.name
                )));
            }
        }
        let library = FunctionLibrary {
            name: meta.name.clone(),
            engine: meta.engine,
            code: code.to_vec(),
            functions: meta.functions,
        };
        st.libs.insert(meta.name.clone(), library);
        Ok(meta.name)
    }
    pub fn delete_library(&self, name: &str) -> Result<(), Reply> {
        let mut st = self.functions.lock().unwrap_or_else(|e| e.into_inner());
        if st.libs.remove(name).is_some() {
            Ok(())
        } else {
            Err(Reply::err("ERR Library not found"))
        }
    }
    pub fn flush_libraries(&self) {
        self.functions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .libs
            .clear();
    }
    pub fn function_code(&self, name: &str) -> Option<(Vec<u8>, Vec<String>)> {
        let st = self.functions.lock().unwrap_or_else(|e| e.into_inner());
        st.find_function(name)
            .map(|(lib, f)| (lib.code.clone(), f.flags.clone()))
    }
    pub fn library_codes(&self) -> Vec<Vec<u8>> {
        self.functions
            .lock()
            .unwrap()
            .libs
            .values()
            .map(|l| l.code.clone())
            .collect()
    }
    pub fn restore_library(&self, code: &[u8], replace: bool) -> Result<(), Reply> {
        self.restore_library_compat(code, replace, "7.4.7")
    }
    pub fn restore_library_compat(
        &self,
        code: &[u8],
        replace: bool,
        version: &str,
    ) -> Result<(), Reply> {
        self.load_library_compat(code, replace, version).map(|_| ())
    }
    pub fn function_list(&self, pattern: Option<&[u8]>, withcode: bool) -> Reply {
        let st = self.functions.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = vec![];
        for lib in st.libs.values() {
            if let Some(p) = pattern
                && !glob(p, lib.name.as_bytes())
            {
                continue;
            }
            let mut fields = vec![
                Reply::bulk("library_name"),
                Reply::bulk(lib.name.as_str()),
                Reply::bulk("engine"),
                Reply::bulk(lib.engine.as_str()),
                Reply::bulk("functions"),
                Reply::Array(
                    lib.functions
                        .iter()
                        .map(|f| {
                            Reply::Map(vec![
                                Reply::bulk("name"),
                                Reply::bulk(f.name.as_str()),
                                Reply::bulk("description"),
                                f.description
                                    .as_ref()
                                    .map_or(Reply::Null, |d| Reply::bulk(d.as_str())),
                                Reply::bulk("flags"),
                                Reply::Array(
                                    f.flags.iter().map(|x| Reply::bulk(x.as_str())).collect(),
                                ),
                            ])
                        })
                        .collect(),
                ),
            ];
            if withcode {
                fields.push(Reply::bulk("library_code"));
                fields.push(Reply::Bulk(lib.code.clone()));
            }
            out.push(Reply::Map(fields));
        }
        Reply::Array(out)
    }
    pub fn function_stats(&self) -> Reply {
        let st = self.functions.lock().unwrap_or_else(|e| e.into_inner());
        let libraries = st.libs.len();
        let functions: usize = st.libs.values().map(|l| l.functions.len()).sum();
        let active = self.active.lock().unwrap_or_else(|e| e.into_inner()).len();
        Reply::Map(vec![
            Reply::bulk("running_script"),
            if active > 0 {
                Reply::Array(vec![])
            } else {
                Reply::Null
            },
            Reply::bulk("engines"),
            Reply::Map(vec![
                Reply::bulk("LUA"),
                Reply::Map(vec![
                    Reply::bulk("libraries_count"),
                    Reply::Int(libraries as i64),
                    Reply::bulk("functions_count"),
                    Reply::Int(functions as i64),
                ]),
            ]),
        ])
    }
    pub fn functions_count(&self) -> i64 {
        let st = self.functions.lock().unwrap_or_else(|e| e.into_inner());
        st.libs.values().map(|l| l.functions.len() as i64).sum()
    }
    pub fn function_dump(&self) -> Vec<u8> {
        let codes = self.library_codes();
        rr_persistence::rdb::encode_functions_dump(&codes)
    }
    pub fn function_restore(&self, payload: &[u8], policy: &str) -> Result<(), Reply> {
        self.function_restore_compat(payload, policy, "7.4.7")
    }
    pub fn function_restore_compat(
        &self,
        payload: &[u8],
        policy: &str,
        version: &str,
    ) -> Result<(), Reply> {
        let policy = policy.to_ascii_lowercase();
        if !matches!(policy.as_str(), "append" | "replace" | "flush") {
            return Err(Reply::err(
                "ERR Wrong restore policy given, value should be either FLUSH, APPEND or REPLACE.",
            ));
        }
        let codes = rr_persistence::rdb::decode_functions_dump(payload)
            .map_err(|_| Reply::err("ERR DUMP payload version or checksum are wrong"))?;
        // Validate every library first so restore is atomic.
        let mut parsed = Vec::with_capacity(codes.len());
        for code in &codes {
            let meta = rr_scripting::validate_library_with(code, version)
                .map_err(|m| Reply::Error(format!("ERR {m}")))?;
            parsed.push((code.clone(), meta));
        }
        let mut st = self.functions.lock().unwrap_or_else(|e| e.into_inner());
        if policy == "flush" {
            st.libs.clear();
        } else if policy == "replace" {
            for (_, meta) in &parsed {
                st.libs.remove(&meta.name);
            }
        }
        for (i, (code, meta)) in parsed.into_iter().enumerate() {
            if st.libs.contains_key(&meta.name) {
                if policy == "flush" {
                    break;
                }
                return Err(Reply::Error(format!(
                    "ERR Library '{}' already exists",
                    meta.name
                )));
            }
            for f in &meta.functions {
                if let Some((lib, _)) = st.find_function(&f.name)
                    && lib.name != meta.name
                {
                    return Err(Reply::Error(format!(
                        "ERR Function {} already exists",
                        f.name
                    )));
                }
            }
            let _ = i;
            st.libs.insert(
                meta.name.clone(),
                FunctionLibrary {
                    name: meta.name,
                    engine: meta.engine,
                    code,
                    functions: meta.functions,
                },
            );
        }
        Ok(())
    }
    pub fn call(
        &self,
        function: &str,
        keys: &[Vec<u8>],
        argv: &[Vec<u8>],
        invoke: impl FnMut(Vec<Vec<u8>>) -> Reply,
        kill: Arc<AtomicBool>,
        wrote: Arc<AtomicBool>,
    ) -> Reply {
        let Some((code, _)) = self.function_code(function) else {
            return Reply::err("ERR Function not found");
        };
        rr_scripting::call_function(&code, function, keys, argv, invoke, Some(kill), Some(wrote))
    }
}

fn glob(pattern: &[u8], text: &[u8]) -> bool {
    fn go(p: &[u8], t: &[u8], pi: usize, ti: usize, depth: usize) -> bool {
        if depth > 128 {
            return false;
        }
        if pi == p.len() {
            return ti == t.len();
        }
        match p[pi] {
            b'*' => {
                let next = pi + 1;
                if next == p.len() {
                    return true;
                }
                for n in ti..=t.len() {
                    if go(p, t, next, n, depth + 1) {
                        return true;
                    }
                }
                false
            }
            b'?' => ti < t.len() && go(p, t, pi + 1, ti + 1, depth + 1),
            c => ti < t.len() && c == t[ti] && go(p, t, pi + 1, ti + 1, depth + 1),
        }
    }
    go(pattern, text, 0, 0, 0)
}
