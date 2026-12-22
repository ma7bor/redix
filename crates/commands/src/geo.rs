use crate::operation::*;
use rr_kernel::{Args, Reply as R};
use rr_keyspace::{Data, Entry};
use std::collections::BTreeMap;
type ZMap = BTreeMap<Vec<u8>, f64>;
const LAT_MIN: f64 = -85.05112878;
const LAT_MAX: f64 = 85.05112878;
const LON_MIN: f64 = -180.0;
const LON_MAX: f64 = 180.0;
const EARTH: f64 = 6372797.560856;
fn interleave(x: u32, y: u32) -> u64 {
    const B: [u64; 5] = [
        0x5555555555555555,
        0x3333333333333333,
        0x0f0f0f0f0f0f0f0f,
        0x00ff00ff00ff00ff,
        0x0000ffff0000ffff,
    ];
    const S: [u32; 5] = [1, 2, 4, 8, 16];
    let mut x = x as u64;
    let mut y = y as u64;
    for i in (0..5).rev() {
        x = (x | (x << S[i])) & B[i];
        y = (y | (y << S[i])) & B[i];
    }
    x | (y << 1)
}
fn deinterleave(v: u64) -> (u32, u32) {
    const B: [u64; 6] = [
        0x5555555555555555,
        0x3333333333333333,
        0x0f0f0f0f0f0f0f0f,
        0x00ff00ff00ff00ff,
        0x0000ffff0000ffff,
        0x00000000ffffffff,
    ];
    const S: [u32; 6] = [0, 1, 2, 4, 8, 16];
    let mut x = v;
    let mut y = v >> 1;
    for i in 0..6 {
        x = (x | (x >> S[i])) & B[i];
        y = (y | (y >> S[i])) & B[i];
    }
    (x as u32, y as u32)
}
fn encode_with(lon: f64, lat: f64, lat_min: f64, lat_max: f64) -> Option<u64> {
    if !(LON_MIN..=LON_MAX).contains(&lon) || !(LAT_MIN..=LAT_MAX).contains(&lat) {
        return None;
    }
    let lat_off = ((lat - lat_min) / (lat_max - lat_min) * ((1u64 << 26) as f64)) as u32;
    let lon_off = ((lon - LON_MIN) / (LON_MAX - LON_MIN) * ((1u64 << 26) as f64)) as u32;
    Some(interleave(lat_off, lon_off))
}
fn decode(score: f64) -> Option<(f64, f64)> {
    let bits = score as u64;
    let (lat_i, lon_i) = deinterleave(bits);
    let step = 26;
    let lat_min = LAT_MIN + (lat_i as f64 / (1u64 << step) as f64) * (LAT_MAX - LAT_MIN);
    let lat_max = LAT_MIN + ((lat_i as f64 + 1.0) / (1u64 << step) as f64) * (LAT_MAX - LAT_MIN);
    let lon_min = LON_MIN + (lon_i as f64 / (1u64 << step) as f64) * (LON_MAX - LON_MIN);
    let lon_max = LON_MIN + ((lon_i as f64 + 1.0) / (1u64 << step) as f64) * (LON_MAX - LON_MIN);
    Some(((lon_min + lon_max) / 2.0, (lat_min + lat_max) / 2.0))
}
fn dist(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let to_rad = |d: f64| d * std::f64::consts::PI / 180.0;
    let v = ((to_rad(lon2) - to_rad(lon1)) / 2.0).sin();
    if v == 0.0 {
        return EARTH * (to_rad(lat2) - to_rad(lat1)).abs();
    }
    let u = ((to_rad(lat2) - to_rad(lat1)) / 2.0).sin();
    let a = u * u + to_rad(lat1).cos() * to_rad(lat2).cos() * v * v;
    2.0 * EARTH * a.sqrt().asin()
}
fn unit(b: &[u8]) -> Result<f64, R> {
    match b.to_ascii_uppercase().as_slice() {
        b"M" => Ok(1.0),
        b"KM" => Ok(1000.0),
        b"FT" => Ok(0.3048),
        b"MI" => Ok(1609.34),
        _ => Err(R::err(
            "ERR unsupported unit provided. please use M, KM, FT, MI",
        )),
    }
}
fn load(s: &mut (impl Dataset + ?Sized), k: &[u8]) -> Result<(ZMap, Option<i64>, bool), R> {
    match s.get(k) {
        None => Ok((BTreeMap::new(), None, false)),
        Some(Entry {
            data: Data::Zset(m),
            deadline,
            ..
        }) => Ok((m, deadline, true)),
        _ => Err(R::err(WRONG)),
    }
}
fn save(s: &mut (impl Dataset + ?Sized), k: &[u8], m: ZMap, d: Option<i64>) {
    if m.is_empty() {
        s.put(k, None)
    } else {
        s.put(k, Some(Entry::with_deadline(Data::Zset(m), d)));
    }
}
fn coord(b: &[u8]) -> Result<f64, R> {
    float(b).map_err(|_| R::err("ERR value is not a valid float"))
}
pub fn run(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    match name {
        "GEOADD" => {
            let k = &a[0];
            let mut nx = false;
            let mut xx = false;
            let mut ch = false;
            let mut i = 1;
            while i < a.len() {
                let t = a[i].to_ascii_uppercase();
                match t.as_slice() {
                    b"NX" => nx = true,
                    b"XX" => xx = true,
                    b"CH" => ch = true,
                    _ => break,
                }
                i += 1;
            }
            if nx && xx {
                return Err(R::err("ERR syntax error"));
            }
            let rest = &a[i..];
            if rest.is_empty() || !rest.len().is_multiple_of(3) {
                return Err(R::err(SYNTAX));
            }
            let mut parsed = vec![];
            for t in rest.chunks_exact(3) {
                let lon = coord(&t[0])?;
                let lat = coord(&t[1])?;
                if encode_with(lon, lat, LAT_MIN, LAT_MAX).is_none() {
                    return Err(R::Error(format!(
                        "ERR invalid longitude,latitude pair {:.6},{:.6}",
                        lon, lat
                    )));
                }
                parsed.push((lon, lat, t[2].clone()));
            }
            let (mut m, d, _) = load(s, k)?;
            let mut added = 0;
            let mut changed = 0;
            for (lon, lat, member) in parsed {
                let score = encode_with(lon, lat, LAT_MIN, LAT_MAX).unwrap() as f64;
                let old = m.get(&member).copied();
                if nx && old.is_some() {
                    continue;
                }
                if xx && old.is_none() {
                    continue;
                }
                if let Some(o) = old {
                    if o != score {
                        changed += 1;
                        m.insert(member, score);
                    }
                } else {
                    added += 1;
                    changed += 1;
                    m.insert(member, score);
                }
            }
            if changed > 0 {
                save(s, k, m, d);
            }
            Ok(R::Int(if ch { changed } else { added } as i64))
        }
        "GEOPOS" | "GEOHASH" => {
            let (m, _, _) = load(s, &a[0])?;
            let mut out = vec![];
            for member in &a[1..] {
                match m.get(member).and_then(|x| decode(*x)) {
                    None => out.push(R::Null),
                    Some((lon, lat)) => {
                        if name == "GEOPOS" {
                            out.push(R::Array(vec![
                                R::Bulk(format!("{:.17}", lon).into_bytes()),
                                R::Bulk(format!("{:.17}", lat).into_bytes()),
                            ]));
                        } else {
                            let bits = encode_with(lon, lat, -90.0, 90.0).unwrap();
                            let alpha = b"0123456789bcdefghjkmnpqrstuvwxyz";
                            let mut s = vec![];
                            for i in 0..11 {
                                let idx = if i == 10 {
                                    0
                                } else {
                                    ((bits >> (52 - (i + 1) * 5)) & 0x1f) as usize
                                };
                                s.push(alpha[idx]);
                            }
                            out.push(R::Bulk(s));
                        }
                    }
                }
            }
            Ok(R::Array(out))
        }
        "GEODIST" => {
            let factor = if a.len() == 4 { unit(&a[3])? } else { 1.0 };
            let (m, _, _) = load(s, &a[0])?;
            let (Some(s1), Some(s2)) = (m.get(&a[1]).copied(), m.get(&a[2]).copied()) else {
                return Ok(R::Null);
            };
            let (Some((lon1, lat1)), Some((lon2, lat2))) = (decode(s1), decode(s2)) else {
                return Ok(R::Null);
            };
            Ok(R::Bulk(
                format!("{:.4}", dist(lon1, lat1, lon2, lat2) / factor).into_bytes(),
            ))
        }
        "GEOSEARCH"
        | "GEOSEARCHSTORE"
        | "GEORADIUS"
        | "GEORADIUSBYMEMBER"
        | "GEORADIUS_RO"
        | "GEORADIUSBYMEMBER_RO" => geo_search(name, a, s),
        _ => Err(R::err(SYNTAX)),
    }
}
fn geo_search(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let storing = name == "GEOSEARCHSTORE";
    let mut store = storing.then(|| a[0].clone());
    let a = &a[usize::from(storing)..];
    let key = &a[0];
    let (m, _, exists) = load(s, key)?;
    let mut center: Option<(f64, f64)> = None;
    let mut radius: Option<f64> = None;
    let mut box_size: Option<(f64, f64)> = None;
    let mut to_meter = 1.0f64;
    let mut withdist = false;
    let mut withhash = false;
    let mut withcoord = false;
    let mut count: Option<usize> = None;
    let mut sort_desc = false;
    let mut explicit_sort = false;
    let mut any = false;
    let mut member_center = false;
    let mut storedist = false;
    let geo_radius = name.starts_with("GEORADIUS");
    let from_member = name.ends_with("BYMEMBER") || name.ends_with("BYMEMBER_RO");
    let mut i = 1;
    if geo_radius {
        if from_member {
            if a.len() < 4 {
                return Err(R::err(SYNTAX));
            }
            member_center = true;
            if let Some(score) = m.get(&a[1]).copied() {
                center = decode(score);
            }
            radius = Some(coord(&a[2])?);
            to_meter = unit(&a[3])?;
            i = 4;
        } else {
            if a.len() < 5 {
                return Err(R::err(SYNTAX));
            }
            let lon = coord(&a[1])?;
            let lat = coord(&a[2])?;
            if encode_with(lon, lat, LAT_MIN, LAT_MAX).is_none() {
                return Err(R::err("ERR invalid longitude,latitude pair"));
            }
            center = Some((lon, lat));
            radius = Some(coord(&a[3])?);
            to_meter = unit(&a[4])?;
            i = 5;
        }
    }
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"FROMMEMBER" if !geo_radius && center.is_none() && !member_center => {
                member_center = true;
                let member = a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?;
                center = m.get(member).copied().and_then(decode);
                i += 2;
            }
            b"FROMLONLAT" if !geo_radius && center.is_none() && !member_center => {
                let lon = coord(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                let lat = coord(a.get(i + 2).ok_or_else(|| R::err(SYNTAX))?)?;
                if encode_with(lon, lat, LAT_MIN, LAT_MAX).is_none() {
                    return Err(R::err("ERR invalid longitude,latitude pair"));
                }
                center = Some((lon, lat));
                i += 3;
            }
            b"BYRADIUS" if !geo_radius && radius.is_none() && box_size.is_none() => {
                radius = Some(coord(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?);
                to_meter = unit(a.get(i + 2).ok_or_else(|| R::err(SYNTAX))?)?;
                i += 3;
            }
            b"BYBOX" if !geo_radius && radius.is_none() && box_size.is_none() => {
                let w = coord(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                let h = coord(a.get(i + 2).ok_or_else(|| R::err(SYNTAX))?)?;
                to_meter = unit(a.get(i + 3).ok_or_else(|| R::err(SYNTAX))?)?;
                box_size = Some((w, h));
                i += 4;
            }
            b"WITHCOORD" => {
                withcoord = true;
                i += 1;
            }
            b"WITHDIST" => {
                withdist = true;
                i += 1;
            }
            b"WITHHASH" => {
                withhash = true;
                i += 1;
            }
            b"ASC" => {
                explicit_sort = true;
                sort_desc = false;
                i += 1;
            }
            b"DESC" => {
                explicit_sort = true;
                sort_desc = true;
                i += 1;
            }
            b"COUNT" => {
                let n = num(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?)?;
                if n <= 0 {
                    return Err(R::err("ERR COUNT must be > 0"));
                }
                count = Some(n as usize);
                i += 2;
            }
            b"ANY" => {
                any = true;
                i += 1;
            }
            b"STOREDIST" if storing => {
                storedist = true;
                i += 1;
            }
            b"STORE" if geo_radius && !name.ends_with("_RO") => {
                store = Some(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?.clone());
                storedist = false;
                i += 2;
            }
            b"STOREDIST" if geo_radius && !name.ends_with("_RO") => {
                store = Some(a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?.clone());
                storedist = true;
                i += 2;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    if any && count.is_none() {
        return Err(R::err("ERR the ANY argument requires COUNT argument"));
    }
    if radius.is_none() && box_size.is_none() {
        return Err(R::err(
            "ERR exactly one of BYRADIUS and BYBOX can be specified for GEOSEARCH",
        ));
    }
    if radius.is_some_and(|r| r < 0.) || box_size.is_some_and(|(w, h)| w < 0. || h < 0.) {
        return Err(R::err("ERR radius cannot be negative"));
    }
    if (withcoord || withdist || withhash) && store.is_some() {
        return Err(R::err(SYNTAX));
    }
    let Some(center) = center else {
        if !member_center {
            return Err(R::err(
                "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for GEOSEARCH",
            ));
        }
        if exists {
            return Err(R::err("ERR could not decode requested zset member"));
        }
        if let Some(dest) = store {
            s.put(&dest, None);
            return Ok(R::Int(0));
        }
        return Ok(R::Array(vec![]));
    };
    let mut matches = vec![];
    for (member, score) in &m {
        let Some((lon, lat)) = decode(*score) else {
            continue;
        };
        let d = dist(center.0, center.1, lon, lat);
        let ok = if let Some(r) = radius {
            d <= r * to_meter
        } else if let Some((w, h)) = box_size {
            let lat_dist = dist(center.0, center.1, center.0, lat);
            let lon_dist = dist(center.0, lat, lon, lat);
            lat_dist <= h * to_meter / 2.0 && lon_dist <= w * to_meter / 2.0
        } else {
            false
        };
        if ok {
            matches.push((member.clone(), d, lon, lat, *score));
        }
    }
    if any || (!explicit_sort && count.is_none()) {
        // Redis visits the center cell before its neighbors, then scans by score.
        let range = radius.unwrap_or_else(|| {
            let (w, h) = box_size.unwrap();
            w.hypot(h) * 0.5
        }) * to_meter;
        let steps = if range > 0. {
            let polar = i32::from(center.1.abs() > 66.) + i32::from(center.1.abs() > 80.);
            (((20_037_726.37 / range).log2().ceil() as i32).saturating_sub(1 + polar)).clamp(1, 26)
        } else {
            26
        };
        let shift = 52 - steps * 2;
        let cell = encode_with(center.0, center.1, LAT_MIN, LAT_MAX).unwrap_or_default() >> shift;
        matches.sort_by_key(|x| ((x.4 as u64 >> shift) != cell, x.4 as u64));
    }
    if any && let Some(c) = count {
        matches.truncate(c);
    }
    if explicit_sort || (count.is_some() && !any) {
        matches.sort_by(|x, y| x.1.total_cmp(&y.1));
    }
    if sort_desc {
        matches.reverse();
    }
    if let Some(c) = count {
        matches.truncate(c);
    }
    if let Some(dest) = store {
        let mut z = BTreeMap::new();
        for (member, d, lon, lat, _) in &matches {
            let score = if storedist {
                *d / to_meter
            } else {
                m.get(member).copied().unwrap_or_else(|| {
                    encode_with(*lon, *lat, LAT_MIN, LAT_MAX).unwrap_or(0) as f64
                })
            };
            z.insert(member.clone(), score);
        }
        let n = z.len();
        save(s, &dest, z, None);
        return Ok(R::number(n));
    }
    let factor = to_meter;
    let mut out = vec![];
    for (member, d, lon, lat, _) in matches {
        if withcoord || withdist || withhash {
            let mut item = vec![R::Bulk(member.clone())];
            if withdist {
                item.push(R::Bulk(format!("{:.4}", d / factor).into_bytes()));
            }
            if withhash {
                item.push(R::Int(m.get(&member).copied().unwrap_or(0.0) as i64));
            }
            if withcoord {
                item.push(R::Array(vec![
                    R::Bulk(format!("{:.17}", lon).into_bytes()),
                    R::Bulk(format!("{:.17}", lat).into_bytes()),
                ]));
            }
            out.push(R::Array(item));
        } else {
            out.push(R::Bulk(member));
        }
    }
    Ok(R::Array(out))
}
