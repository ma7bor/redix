//! Binary-safe longest common subsequence. LEN needs only the previous row.
use crate::operation::{Dataset, SYNTAX, WRONG, num};
use rr_kernel::{Args, Reply as R};
use rr_keyspace::Data;

pub(super) fn run(a: &Args, s: &(impl Dataset + ?Sized)) -> Result<R, R> {
    let value = |k: &[u8]| match s.view(k).map(|e| &e.data) {
        Some(Data::String(v)) => Ok(v.as_slice()),
        None => Ok(&[][..]),
        _ => Err(R::err(WRONG)),
    };
    let (x, y) = (value(&a[0])?, value(&a[1])?);
    let (mut len, mut idx, mut with_len, mut min) = (false, false, false, 0);
    let mut args = a[2..].iter();
    while let Some(arg) = args.next() {
        match arg.to_ascii_uppercase().as_slice() {
            b"LEN" => len = true,
            b"IDX" => idx = true,
            b"WITHMATCHLEN" => with_len = true,
            b"MINMATCHLEN" => {
                min = num(args.next().ok_or_else(|| R::err(SYNTAX))?)?.max(0) as usize
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    if len && idx {
        return Err(R::err(
            "ERR If you want both the length and indexes, please just use IDX.",
        ));
    }
    let cols = y.len() + 1;
    let cells = (x.len() + 1)
        .checked_mul(cols)
        .filter(|n| *n <= (512 << 20) / size_of::<u32>())
        .ok_or_else(|| {
            R::err("ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len")
        })?;
    let n = if len { cols } else { cells };
    let mut table = Vec::<u32>::new();
    table.try_reserve_exact(n).map_err(|_| {
        R::err("ERR Insufficient memory, failed allocating transient memory for LCS")
    })?;
    table.resize(n, 0);
    for (i, &c) in x.iter().enumerate() {
        let prev = if len { 0 } else { i * cols };
        let row = if len { 0 } else { prev + cols };
        let mut diag = 0;
        for (j, &d) in y.iter().enumerate() {
            let up = table[prev + j + 1];
            table[row + j + 1] = if c == d {
                diag + 1
            } else {
                up.max(table[row + j])
            };
            diag = up;
        }
    }
    let total = table[n - 1] as usize;
    if len {
        return Ok(R::Int(total as i64));
    }
    let mut result = Vec::with_capacity(if idx { 0 } else { total });
    let mut matches = vec![];
    let (mut i, mut j) = (x.len(), y.len());
    while i != 0 && j != 0 {
        if x[i - 1] != y[j - 1] {
            if table[(i - 1) * cols + j] > table[i * cols + j - 1] {
                i -= 1;
            } else {
                j -= 1;
            }
            continue;
        }
        let end = i;
        while i > 0 && j > 0 && x[i - 1] == y[j - 1] {
            i -= 1;
            j -= 1;
            if !idx {
                result.push(x[i]);
            }
        }
        let count = end - i;
        if idx && count >= min {
            let span = |start: usize| {
                R::Array(vec![
                    R::Int(start as i64),
                    R::Int((start + count - 1) as i64),
                ])
            };
            let mut part = vec![span(i), span(j)];
            if with_len {
                part.push(R::Int(count as i64));
            }
            matches.push(R::Array(part));
        }
    }
    if idx {
        Ok(R::Map(vec![
            R::bulk("matches"),
            R::Array(matches),
            R::bulk("len"),
            R::Int(total as i64),
        ]))
    } else {
        result.reverse();
        Ok(R::Bulk(result))
    }
}
