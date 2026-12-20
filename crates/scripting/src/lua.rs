//! Lua runtime public entry points.
mod bit;
mod convert;
mod json;
mod msgpack;
mod runtime;
mod stdlib;
mod structlib;

pub(super) fn version_number(version: &str) -> i64 {
    let mut parts = version.split('.').map(|p| p.parse::<u32>().unwrap_or(0));
    let major = parts.next().unwrap_or(0) as i64;
    let minor = parts.next().unwrap_or(0) as i64;
    let patch = parts.next().unwrap_or(0) as i64;
    (major << 16) | (minor << 8) | patch
}

pub use runtime::{
    FunctionMeta, LibraryMeta, ScriptOptions, call_function, call_function_with, eval, eval_script,
    eval_script_with, validate_library, validate_library_with,
};
