//! Sandbox environment and pure Lua standard libraries.
use super::{bit, json, msgpack, structlib};
use mlua::{Error, Function, Lua, MultiValue, Result, Table, Value, Variadic};
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

pub const GLOBAL_NAMES: &[&str] = &[
    "_G",
    "_VERSION",
    "assert",
    "collectgarbage",
    "coroutine",
    "error",
    "gcinfo",
    "getmetatable",
    "ipairs",
    "load",
    "loadstring",
    "math",
    "next",
    "pairs",
    "pcall",
    "rawequal",
    "rawget",
    "rawset",
    "select",
    "setmetatable",
    "string",
    "table",
    "tonumber",
    "tostring",
    "type",
    "unpack",
    "xpcall",
];

fn number_arg(v: &Value) -> Option<f64> {
    match v {
        Value::Integer(i) => Some(*i as f64),
        Value::Number(n) => Some(*n),
        Value::String(s) => s.to_string_lossy().trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn clean_pcall_error(raw: &str) -> String {
    for marker in ["__REDISERR__", "__REDISCMD__"] {
        if let Some(pos) = raw.find(marker) {
            let mut msg = raw[pos + marker.len()..].to_string();
            if let Some(end) = msg.find("stack traceback:") {
                msg.truncate(end);
            }
            if let Some(end) = msg.find("\n\t") {
                msg.truncate(end);
            }
            return msg.trim_end().to_string();
        }
    }
    let mut msg = raw
        .trim_start_matches("runtime error: ")
        .trim_start_matches("syntax error: ")
        .to_string();
    if let Some(end) = msg.find("stack traceback:") {
        msg.truncate(end);
    }
    if let Some(end) = msg.find("\n\t") {
        msg.truncate(end);
    }
    msg.trim_end().to_string()
}

fn protect_globals(lua: &Lua, env: &Table) -> Result<()> {
    let mt = lua.create_table()?;
    mt.set(
        "__index",
        lua.create_function(|_, (_t, key): (Value, Value)| -> Result<Value> {
            let name = match key {
                Value::String(s) => s.to_string_lossy().to_string(),
                other => format!("{other:?}"),
            };
            Err(Error::runtime(format!(
                "Script attempted to access nonexistent global variable '{name}'"
            )))
        })?,
    )?;
    mt.set(
        "__newindex",
        lua.create_function(|_, (_t, _k, _v): (Value, Value, Value)| -> Result<()> {
            Err(Error::runtime("Attempt to modify a readonly table"))
        })?,
    )?;
    env.set_metatable(Some(mt))
}

pub fn base_env(lua: &Lua) -> Result<Table> {
    let env = lua.create_table()?;
    let globals = lua.globals();
    for name in GLOBAL_NAMES {
        let v: Value = globals.get(*name)?;
        env.set(*name, v)?;
    }
    env.set("_G", env.clone())?;
    // Redis replaces global pcall so errors raised by the redis library are
    // returned as the plain error message without the Lua traceback suffix.
    let std_pcall: Function = globals.get("pcall")?;
    let pcall = lua.create_function(move |lua, args: MultiValue| {
        let mut vals: Vec<Value> = args.into_iter().collect();
        if vals.is_empty() {
            return Err(Error::runtime(
                "bad argument #1 to 'pcall' (function expected, got no value)",
            ));
        }
        let call_args: Vec<Value> = vals.clone();
        let _ = &mut vals;
        let mut out = match std_pcall.call::<MultiValue>(MultiValue::from_vec(call_args)) {
            Ok(out) => out.into_vec(),
            Err(e) => {
                let msg = clean_pcall_error(&e.to_string());
                vec![
                    Value::Boolean(false),
                    Value::String(lua.create_string(msg)?),
                ]
            }
        };
        if matches!(out.first(), Some(Value::Boolean(false))) {
            let cleaned = match out.get(1) {
                Some(Value::String(s)) => Some(clean_pcall_error(&s.to_string_lossy())),
                Some(Value::Error(e)) => Some(clean_pcall_error(&e.to_string())),
                _ => None,
            };
            if let Some(msg) = cleaned {
                out[1] = Value::String(lua.create_string(msg)?);
            }
            return Ok(MultiValue::from_vec(out));
        }
        let mut res = Vec::with_capacity(out.len() + 1);
        res.push(Value::Boolean(true));
        res.extend(out);
        Ok(MultiValue::from_vec(res))
    })?;
    env.set("pcall", pcall)?;
    let os = lua.create_table()?;
    let start = Instant::now();
    // Redis restricts the os table to clock(), returning process CPU seconds.
    os.set(
        "clock",
        lua.create_function(move |_, ()| Ok(start.elapsed().as_secs_f64()))?,
    )?;
    env.set("os", os)?;
    let state = Arc::new(Mutex::new(0x330eu64));
    let math: Table = env.get("math")?;
    let rng = state.clone();
    math.set(
        "random",
        lua.create_function(move |_, args: Variadic<Value>| {
            let vals: Vec<Value> = args.into_iter().collect();
            let r = {
                let mut x = rng.lock().unwrap();
                *x = (0x5DEECE66Du64.wrapping_mul(*x).wrapping_add(0xB)) & ((1u64 << 48) - 1);
                let value = (*x >> 17) & 0x7fff_ffff;
                (value % 0x7fff_ffff) as f64 / 0x7fff_ffffu32 as f64
            };
            let arg_num = |v: &Value, idx: usize| -> Result<i64> {
                number_arg(v)
                    .map(|n| n as i64)
                    .ok_or_else(|| Error::runtime(format!("bad argument #{idx} (number expected)")))
            };
            match vals.as_slice() {
                [] => Ok(Value::Number(r)),
                [u] => {
                    let u = arg_num(u, 1)?;
                    if u < 1 {
                        return Err(Error::runtime(
                            "bad argument #1 to 'random' (interval is empty)",
                        ));
                    }
                    Ok(Value::Number((r * u as f64).floor() + 1.0))
                }
                [l, u] => {
                    let l = arg_num(l, 1)?;
                    let u = arg_num(u, 2)?;
                    if l > u {
                        return Err(Error::runtime(
                            "bad argument #2 to 'random' (interval is empty)",
                        ));
                    }
                    Ok(Value::Number((r * (u - l + 1) as f64).floor() + l as f64))
                }
                _ => Err(Error::runtime("wrong number of arguments")),
            }
        })?,
    )?;
    let rng = state;
    math.set(
        "randomseed",
        lua.create_function(move |_, v: Value| {
            let seed = number_arg(&v)
                .ok_or_else(|| Error::runtime("bad argument #1 (number expected)"))?
                as i64 as u32;
            *rng.lock().unwrap() = ((seed as u64) << 16) | 0x330e;
            Ok(())
        })?,
    )?;
    json::install(lua, &env)?;
    msgpack::install(lua, &env)?;
    bit::install(lua, &env)?;
    structlib::install(lua, &env)?;
    let handler = lua.create_function(|_, msg: Value| {
        Ok(match msg {
            Value::String(s) => s.to_string_lossy(),
            other => format!("{other:?}"),
        })
    })?;
    env.set("__redis__err__handler", handler)?;
    protect_globals(lua, &env)?;
    Ok(env)
}
