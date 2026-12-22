use crate::operation::*;
use rr_kernel::{Args, Reply as R, integer};
use std::time::Duration;
pub fn parse_timeout(b: &[u8]) -> Result<Duration, R> {
    let s =
        std::str::from_utf8(b).map_err(|_| R::err("ERR timeout is not a float or out of range"))?;
    let x: f64 = s
        .parse()
        .map_err(|_| R::err("ERR timeout is not a float or out of range"))?;
    if !x.is_finite() || x < 0.0 {
        return Err(R::err("ERR timeout is not a float or out of range"));
    }
    Duration::try_from_secs_f64(x).map_err(|_| R::err("ERR timeout is not a float or out of range"))
}
fn op(args: &[&[u8]]) -> Vec<Vec<u8>> {
    args.iter().map(|x| x.to_vec()).collect()
}

const WAIT_REPLICA: &str = "ERR WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.";
const WAITAOF_REPLICA: &str = "ERR WAITAOF cannot be used with replica instances. Please also note that writes to replicas are just local and are not propagated.";
const WAITAOF_DISABLED: &str =
    "ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.";
#[derive(Clone, Copy, Debug)]
pub struct WaitSpec {
    pub numreplicas: i64,
    pub timeout_ms: u64,
}
#[derive(Clone, Copy, Debug)]
pub struct WaitAofSpec {
    pub numlocal: i64,
    pub numreplicas: i64,
    pub timeout_ms: u64,
}
fn timeout_ms(raw: &[u8]) -> Result<u64, R> {
    let tval =
        integer(raw).ok_or_else(|| R::err("ERR timeout is not an integer or out of range"))?;
    if tval < 0 {
        return Err(R::err("ERR timeout is negative"));
    }
    if tval > 0 {
        let now = rr_kernel::monotonic_unix_ms();
        if tval as u64 > (i64::MAX as u64).saturating_sub(now) {
            return Err(R::err("ERR timeout is out of range"));
        }
    }
    Ok(tval as u64)
}
pub fn parse_wait_args(a: &Args, replica: bool) -> Result<WaitSpec, R> {
    if replica {
        return Err(R::err(WAIT_REPLICA));
    }
    let [numreplicas, timeout] = a.as_slice() else {
        return Err(R::err("ERR wrong number of arguments for 'wait' command"));
    };
    Ok(WaitSpec {
        numreplicas: num(numreplicas)?,
        timeout_ms: timeout_ms(timeout)?,
    })
}
pub fn parse_waitaof_args(a: &Args, replica: bool, aof_enabled: bool) -> Result<WaitAofSpec, R> {
    let [numlocal, numreplicas, timeout] = a.as_slice() else {
        return Err(R::err(
            "ERR wrong number of arguments for 'waitaof' command",
        ));
    };
    let numlocal = num(numlocal)?;
    if !(0..=1).contains(&numlocal) {
        return Err(R::err(
            "ERR value is out of range, value must between 0 and 1",
        ));
    }
    let numreplicas = num(numreplicas)?;
    if numreplicas < 0 {
        return Err(R::err("ERR value is out of range, must be positive"));
    }
    let timeout_ms = timeout_ms(timeout)?;
    if replica {
        return Err(R::err(WAITAOF_REPLICA));
    }
    if numlocal > 0 && !aof_enabled {
        return Err(R::err(WAITAOF_DISABLED));
    }
    Ok(WaitAofSpec {
        numlocal,
        numreplicas,
        timeout_ms,
    })
}
fn wait_nonblocking(a: &Args, s: &(impl Dataset + ?Sized)) -> Result<R, R> {
    let _spec = parse_wait_args(a, s.replica_mode())?;
    Ok(R::number(s.replica_acks_at(s.wait_offset())))
}
fn waitaof_nonblocking(a: &Args, s: &(impl Dataset + ?Sized)) -> Result<R, R> {
    let _spec = parse_waitaof_args(a, s.replica_mode(), s.aof_enabled())?;
    Ok(R::Array(vec![
        R::Int(s.local_aof_synced_at(s.aof_offset()) as i64),
        R::Int(s.aof_replica_acks_at(s.wait_offset()) as i64),
    ]))
}
pub fn run(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    match name {
        "WAIT" => wait_nonblocking(a, s),
        "WAITAOF" => waitaof_nonblocking(a, s),
        "BLPOP" | "BRPOP" => {
            let _ = parse_timeout(&a[a.len() - 1])?;
            let (inner, from_left) = (if name == "BLPOP" { "LPOP" } else { "RPOP" }, true);
            let _ = from_left;
            for key in &a[..a.len() - 1] {
                let r = super::list::run(inner, &vec![key.clone()], s)?;
                match r {
                    R::Null => continue,
                    R::Error(_) => return Err(r),
                    v => return Ok(R::Array(vec![R::Bulk(key.clone()), v])),
                }
            }
            Ok(R::Abort)
        }
        "BLMOVE" | "BRPOPLPUSH" => {
            let timeout_arg = if name == "BLMOVE" { &a[4] } else { &a[2] };
            parse_timeout(timeout_arg)?;
            let args = if name == "BLMOVE" {
                a[..4].to_vec()
            } else {
                vec![
                    a[0].clone(),
                    a[1].clone(),
                    b"RIGHT".to_vec(),
                    b"LEFT".to_vec(),
                ]
            };
            match super::list::run("LMOVE", &args, s)? {
                R::Null => Ok(R::Abort),
                v @ R::Error(_) => Err(v),
                v => Ok(v),
            }
        }
        "BLMPOP" => {
            parse_timeout(&a[0])?;
            let args = a[1..].to_vec();
            match super::list::run("LMPOP", &args, s)? {
                R::Null => Ok(R::Abort),
                v @ R::Error(_) => Err(v),
                v => Ok(v),
            }
        }
        "BZPOPMIN" | "BZPOPMAX" => {
            let _ = parse_timeout(&a[a.len() - 1])?;
            let inner = if name == "BZPOPMIN" {
                "ZPOPMIN"
            } else {
                "ZPOPMAX"
            };
            for key in &a[..a.len() - 1] {
                let r = super::zset::run(inner, &op(&[key, b"1"]), s, t)?;
                match r {
                    R::Scored(items) if items.is_empty() => continue,
                    R::Scored(mut items) => {
                        let score = items.remove(1);
                        let member = items.remove(0);
                        return Ok(R::Array(vec![R::Bulk(key.clone()), member, score]));
                    }
                    R::Error(_) => return Err(r),
                    _ => continue,
                }
            }
            Ok(R::Abort)
        }
        "BZMPOP" | "ZMPOP" => {
            let a = if name == "BZMPOP" {
                parse_timeout(&a[0])?;
                &a[1..]
            } else {
                a.as_slice()
            };
            let numkeys = num(&a[0])?;
            if numkeys <= 0 {
                return Err(R::err("ERR numkeys should be greater than 0"));
            }
            let n = usize::try_from(numkeys).map_err(|_| R::err(INT))?;
            if 1 + n >= a.len() {
                return Err(R::err(SYNTAX));
            }
            let dir = a[1 + n].to_ascii_uppercase();
            let inner = match dir.as_slice() {
                b"MIN" => "ZPOPMIN",
                b"MAX" => "ZPOPMAX",
                _ => return Err(R::err(SYNTAX)),
            };
            let rest = &a[2 + n..];
            let count = if rest.is_empty() {
                1usize
            } else if rest.len() == 2 && rest[0].eq_ignore_ascii_case(b"COUNT") {
                let c = num(&rest[1])?;
                if c <= 0 {
                    return Err(R::err("ERR count should be greater than 0"));
                }
                usize::try_from(c).map_err(|_| R::err(INT))?
            } else {
                return Err(R::err(SYNTAX));
            };
            let cs = count.to_string().into_bytes();
            for key in &a[1..1 + n] {
                let r = super::zset::run(inner, &op(&[key, &cs]), s, t)?;
                match r {
                    R::Scored(items) if items.is_empty() => continue,
                    R::Scored(items) => {
                        let mut pairs = vec![];
                        for pair in items.chunks_exact(2) {
                            pairs.push(R::Array(vec![pair[0].clone(), pair[1].clone()]));
                        }
                        return Ok(R::Array(vec![R::Bulk(key.clone()), R::Array(pairs)]));
                    }
                    R::Error(_) => return Err(r),
                    _ => continue,
                }
            }
            Ok(R::Abort)
        }
        _ => Err(R::err(SYNTAX)),
    }
}
