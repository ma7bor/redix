//! Redis 8.12 sparse arrays. The vector is ordered by index, never by span.
use crate::operation::*;
use rr_kernel::{Args, Reply as R, integer};
use rr_keyspace::{ArrayData, ArrayValue as V, Data, Entry};
type Cell = (u64, V);
const MAX: u64 = u64::MAX - 1;
fn syntax() -> R {
    R::err(SYNTAX)
}
fn index(b: &[u8]) -> Result<u64, R> {
    decimal(b)
        .filter(|v| *v <= MAX)
        .ok_or_else(|| R::err("ERR invalid array index"))
}
fn decimal(b: &[u8]) -> Option<u64> {
    if !b.first()?.is_ascii_digit() || b.len() > 1 && b[0] == b'0' {
        return None;
    }
    std::str::from_utf8(b).ok()?.parse().ok()
}
fn number(v: u64) -> R {
    i64::try_from(v).map_or_else(|_| R::BigNumber(v.to_string()), R::Int)
}
fn value(v: &V) -> Vec<u8> {
    match v {
        V::Str(b) | V::SmallStr(b) => b.clone(),
        V::Int(v) => v.to_string().into_bytes(),
        V::Float(v) => format_float(*v).into_bytes(),
    }
}
fn get(cells: &[Cell], i: u64) -> R {
    cells
        .binary_search_by_key(&i, |c| c.0)
        .map_or(R::Null, |p| R::Bulk(value(&cells[p].1)))
}
fn slice(cells: &[Cell], x: u64, y: u64) -> &[Cell] {
    &cells[cells.partition_point(|e| e.0 < x.min(y))..cells.partition_point(|e| e.0 <= x.max(y))]
}
fn range(cells: &[Cell], x: u64, y: u64) -> Result<R, R> {
    let n = x.abs_diff(y) + 1;
    if n > 1_000_000 {
        return Err(R::err("ERR range exceeds maximum of 1000000 items"));
    }
    let mut out = vec![R::Null; n as usize];
    for (idx, v) in slice(cells, x, y) {
        out[x.abs_diff(*idx) as usize] = R::Bulk(value(v));
    }
    Ok(R::Array(out))
}
fn aggregate(a: &Args, cells: &[Cell]) -> Result<R, R> {
    let op = a[3].to_ascii_uppercase();
    match op.as_slice() {
        b"MATCH" if a.len() == 4 => return Err(R::err("ERR MATCH requires a value argument")),
        b"MATCH" if a.len() == 5 => {
            return Ok(R::number(
                cells.iter().filter(|(_, v)| value(v) == a[4]).count(),
            ));
        }
        _ if a.len() != 4 => return Err(syntax()),
        b"USED" => return Ok(R::number(cells.len())),
        b"SUM" | b"MIN" | b"MAX" | b"AND" | b"OR" | b"XOR" => {}
        _ => return Err(R::err("ERR unknown operation")),
    }
    let mut nums = cells.iter().filter_map(|(_, v)| match v {
        V::Int(n) => Some(*n as f64),
        V::Float(x) => Some(*x),
        V::Str(b) | V::SmallStr(b) => float(b).ok().filter(|n| n.is_finite()),
    });
    let Some(first) = nums.next() else {
        return Ok(R::Null);
    };
    Ok(match op.as_slice() {
        b"SUM" => R::Double(nums.fold(first, |a, b| a + b)),
        b"MIN" => R::Double(nums.fold(first, f64::min)),
        b"MAX" => R::Double(nums.fold(first, f64::max)),
        _ => R::Int(nums.fold(first as i64, |a, b| match op.as_slice() {
            b"AND" => a & (b as i64),
            b"OR" => a | (b as i64),
            _ => a ^ (b as i64),
        })),
    })
}
fn scan(a: &Args, cells: &[Cell], grep: bool) -> Result<R, R> {
    let bound = |b: &[u8]| match b {
        b"-" if grep => Ok(0),
        b"+" if grep => Ok(MAX),
        _ => index(b),
    };
    let (x, y) = (bound(&a[1])?, bound(&a[2])?);
    let (mut values, mut nocase, mut all, mut limit) = (!grep, false, false, usize::MAX);
    let mut predicates = vec![];
    let mut tail = a[3..].iter();
    while let Some(k) = tail.next() {
        let op = k.to_ascii_uppercase();
        match op.as_slice() {
            b"LIMIT" if grep || limit == usize::MAX => {
                let n = num(tail.next().ok_or_else(syntax)?)?;
                if n <= 0 {
                    return Err(R::err("ERR LIMIT must be positive"));
                }
                limit = n as usize;
            }
            _ if !grep => return Err(syntax()),
            b"WITHVALUES" => values = true,
            b"NOCASE" => nocase = true,
            b"AND" | b"OR" => all = op == b"AND",
            b"EXACT" | b"MATCH" | b"GLOB" => {
                if predicates.len() == 250 {
                    return Err(R::err("ERR too many predicates, maximum is 250"));
                }
                predicates.push((op, tail.next().ok_or_else(syntax)?.clone()))
            }
            b"RE" => return Err(R::err("ERR regular expression predicates are unsupported")),
            _ => return Err(syntax()),
        }
    }
    if grep && predicates.is_empty() {
        return Err(syntax());
    }
    if nocase {
        for (_, pat) in &mut predicates {
            pat.make_ascii_lowercase();
        }
    }
    let mut out = vec![];
    let entries = slice(cells, x, y);
    for n in 0..entries.len() {
        let (idx, v) = &entries[if x > y { entries.len() - 1 - n } else { n }];
        let bytes = value(v);
        if grep {
            let folded;
            let b = if nocase {
                folded = bytes.to_ascii_lowercase();
                &folded
            } else {
                &bytes
            };
            let matched = |(op, p): &(Vec<u8>, Vec<u8>)| match op.as_slice() {
                b"GLOB" => glob(p, b),
                b"MATCH" => p.is_empty() || b.windows(p.len()).any(|w| w == p),
                _ => p == b,
            };
            if !(if all {
                predicates.iter().all(matched)
            } else {
                predicates.iter().any(matched)
            }) {
                continue;
            }
        }
        out.push(if values {
            R::Array(vec![number(*idx), R::Bulk(bytes)])
        } else {
            number(*idx)
        });
        if out.len() >= limit {
            break;
        }
    }
    Ok(R::Array(out))
}
pub(super) fn run(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let mut empty = ArrayData {
        elements: vec![],
        count: 0,
        insert_idx: None,
    };
    let (array, ttl) = match s.view(&a[0]) {
        Some(Entry {
            data: Data::Array(data),
            deadline,
            ..
        }) => (data, *deadline),
        None => (&empty, None),
        _ => return Err(R::err(WRONG)),
    };
    let cells = &array.elements;
    let len = cells.last().map_or(0, |e| e.0 + 1);
    let next = array.insert_idx.map_or(0, |i| i.saturating_add(1));
    let next_reply = || if next > MAX { R::Null } else { number(next) };
    match name {
        "ARLEN" => return Ok(number(len)),
        "ARCOUNT" => return Ok(R::number(cells.len())),
        "ARNEXT" => return Ok(next_reply()),
        "ARGET" => return Ok(get(cells, index(&a[1])?)),
        "ARMGET" => {
            return a[1..]
                .iter()
                .map(|v| index(v).map(|i| get(cells, i)))
                .collect::<Result<_, _>>()
                .map(R::Array);
        }
        "ARGETRANGE" => return range(cells, index(&a[1])?, index(&a[2])?),
        "ARSCAN" | "ARGREP" => return scan(a, cells, name == "ARGREP"),
        "AROP" => return aggregate(a, slice(cells, index(&a[1])?, index(&a[2])?)),
        "ARINFO" => {
            if cells.is_empty() {
                return Err(R::err("ERR no such key"));
            }
            if a.len() > 1 {
                return Err(R::err("ERR physical slice statistics are unsupported"));
            }
            return Ok(R::Map(vec![
                R::bulk("count"),
                R::number(cells.len()),
                R::bulk("len"),
                number(len),
                R::bulk("next-insert-index"),
                next_reply(),
            ]));
        }
        "ARLASTITEMS" => {
            let n = integer(&a[1])
                .ok_or_else(|| R::err("ERR invalid COUNT"))?
                .max(0) as u64;
            let count = n.min(len);
            if a.len() > 3 || a.get(2).is_some_and(|v| !v.eq_ignore_ascii_case(b"REV")) {
                return Err(syntax());
            }
            if count > 1_000_000 && count > array.count {
                return Err(R::err("ERR count exceeds maximum of 1000000 items"));
            }
            let mut i = array.insert_idx.unwrap_or(MAX).min(len.saturating_sub(1));
            let mut out = Vec::with_capacity(count as usize);
            for _ in 0..count {
                out.push(get(cells, i));
                i = if i == 0 { len - 1 } else { i - 1 };
            }
            if a.len() == 2 {
                out.reverse();
            }
            return Ok(R::Array(out));
        }
        _ => {}
    }
    if !cells.is_empty() {
        empty = array.clone();
    }
    let data = &mut empty;
    let before = data.elements.len();
    let reply = match name {
        "ARDEL" | "ARDELRANGE" => {
            let step = if name == "ARDEL" { 1 } else { 2 };
            if !(a.len() - 1).is_multiple_of(step) {
                return Err(syntax());
            }
            let mut spans = vec![];
            for pair in a[1..].chunks_exact(step) {
                let (lo, hi) = (index(&pair[0])?, index(&pair[step - 1])?);
                spans.push((lo.min(hi), lo.max(hi)));
            }
            spans.sort_unstable();
            let mut it = spans.into_iter().peekable();
            let mut end = None;
            data.elements.retain(|(i, _)| {
                while let Some((_, hi)) = it.next_if(|(lo, _)| lo <= i) {
                    end = end.max(Some(hi));
                }
                end.is_none_or(|hi| *i > hi)
            });
            let removed = before - data.elements.len();
            if removed == 0 {
                return Ok(R::Int(0));
            }
            R::number(removed)
        }
        "ARSEEK" => {
            let idx = decimal(&a[1]).ok_or_else(|| R::err("ERR invalid array index"))?;
            if before == 0 {
                return Ok(R::Int(0));
            }
            data.insert_idx = idx.checked_sub(1);
            R::Int(1)
        }
        "ARSET" | "ARMSET" => {
            if name == "ARSET" {
                let start = index(&a[1])?;
                if MAX - start < (a.len() - 3) as u64 {
                    return Err(R::err("ERR array index overflow"));
                }
                for (j, v) in a[2..].iter().enumerate() {
                    set(data, start + j as u64, v);
                }
            } else {
                if !(a.len() - 1).is_multiple_of(2) {
                    return Err(syntax());
                }
                for pair in a[1..].chunks_exact(2) {
                    set(data, index(&pair[0])?, &pair[1]);
                }
            }
            R::number(data.elements.len() - before)
        }
        "ARINSERT" | "ARRING" => {
            let mut cursor = next;
            let (size, values) = if name == "ARRING" {
                let size = decimal(&a[1])
                    .filter(|v| *v > 0)
                    .ok_or_else(|| R::err("ERR size must be positive"))?;
                if len > size || len < size && data.insert_idx.is_some() && cursor < len {
                    let mut retained = vec![];
                    let mut pos = data.insert_idx.unwrap_or(len - 1) % len;
                    for _ in 0..len.min(size) {
                        let Ok(i) = data.elements.binary_search_by_key(&pos, |e| e.0) else {
                            break;
                        };
                        retained.push(data.elements[i].1.clone());
                        pos = if pos == 0 { len - 1 } else { pos - 1 };
                    }
                    cursor = retained.len() as u64;
                    data.elements = retained
                        .into_iter()
                        .rev()
                        .enumerate()
                        .map(|(i, v)| (i as u64, v))
                        .collect();
                }
                (size, &a[2..])
            } else {
                if cursor > MAX || MAX - cursor < (a.len() - 2) as u64 {
                    return Err(R::err("ERR insert index overflow"));
                }
                (u64::MAX, &a[1..])
            };
            for v in values {
                let i = cursor % size;
                set(data, i, v);
                data.insert_idx = Some(i);
                cursor = i + 1;
            }
            number(cursor - 1)
        }
        _ => return Err(syntax()),
    };
    data.count = data.elements.len() as u64;
    let entry = (!data.elements.is_empty()).then(|| Entry::with_deadline(Data::Array(empty), ttl));
    s.put(&a[0], entry);
    Ok(reply)
}
fn set(data: &mut ArrayData, i: u64, v: &[u8]) {
    let value = if let Some(n) = integer(v) {
        V::Int(n)
    } else if v.len() <= 7 {
        V::SmallStr(v.to_vec())
    } else {
        V::Str(v.to_vec())
    };
    let cells = &mut data.elements;
    if cells.last().is_none_or(|e| e.0 < i) {
        cells.push((i, value));
        return;
    }
    match cells.binary_search_by_key(&i, |e| e.0) {
        Ok(p) => cells[p].1 = value,
        Err(p) => cells.insert(p, (i, value)),
    }
}
