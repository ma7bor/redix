//! Redis command discovery metadata selected by compatibility profile.
use crate::{
    command_docs_747::COMMAND_DOCS_747, command_docs_812::COMMAND_DOCS_812,
    command_table_747::COMMAND_TABLE_747, command_table_812::COMMAND_TABLE_812,
};
use rr_kernel::{RedisCompat, Reply};
fn tables(compat: RedisCompat) -> (&'static str, &'static str) {
    if compat.supports_8_12() {
        (COMMAND_TABLE_812, COMMAND_DOCS_812)
    } else {
        (COMMAND_TABLE_747, COMMAND_DOCS_747)
    }
}
struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
}
impl Parser<'_> {
    fn digits(&mut self, end: u8) -> Option<usize> {
        let start = self.pos;
        while *self.bytes.get(self.pos)? != end {
            if !self.bytes[self.pos].is_ascii_digit() {
                return None;
            }
            self.pos += 1;
        }
        let value = std::str::from_utf8(&self.bytes[start..self.pos])
            .ok()?
            .parse()
            .ok()?;
        self.pos += 1;
        Some(value)
    }
    fn value(&mut self) -> Option<Reply> {
        let tag = *self.bytes.get(self.pos)?;
        self.pos += 1;
        match tag {
            b'Z' => {
                if *self.bytes.get(self.pos)? != b';' {
                    return None;
                }
                self.pos += 1;
                Some(Reply::Null)
            }
            b'I' => {
                let start = self.pos;
                while *self.bytes.get(self.pos)? != b';' {
                    self.pos += 1;
                }
                let value = std::str::from_utf8(&self.bytes[start..self.pos])
                    .ok()?
                    .parse()
                    .ok()?;
                self.pos += 1;
                Some(Reply::Int(value))
            }
            b'S' => {
                let len = self.digits(b':')?;
                let end = self.pos.checked_add(len)?;
                let bytes = self.bytes.get(self.pos..end)?.to_vec();
                self.pos = end;
                Some(Reply::Bulk(bytes))
            }
            b'A' => {
                let count = self.digits(b':')?;
                let mut items = Vec::with_capacity(count.min(1024));
                for _ in 0..count {
                    items.push(self.value()?);
                }
                Some(Reply::Array(items))
            }
            _ => None,
        }
    }
}
fn parse(encoded: &str) -> Option<Reply> {
    let mut parser = Parser {
        bytes: encoded.as_bytes(),
        pos: 0,
    };
    let value = parser.value()?;
    (parser.pos == parser.bytes.len()).then_some(value)
}
fn lookup(table: &str, name: &str) -> Option<Reply> {
    for line in table.lines() {
        let (key, encoded) = line.split_once('\t')?;
        if key.eq_ignore_ascii_case(name) {
            return parse(encoded);
        }
    }
    None
}
pub(super) fn count(compat: RedisCompat) -> i64 {
    let (table, _) = tables(compat);
    table
        .lines()
        .filter(|line| {
            line.split_once('\t')
                .is_some_and(|(name, _)| !name.contains('|'))
        })
        .count() as i64
}
pub(super) fn list(compat: RedisCompat) -> Reply {
    let (table, _) = tables(compat);
    Reply::Array(
        table
            .lines()
            .filter_map(|line| line.split_once('\t').map(|(name, _)| Reply::bulk(name)))
            .collect(),
    )
}
pub(super) fn all(compat: RedisCompat) -> Reply {
    let (table, _) = tables(compat);
    Reply::Array(
        table
            .lines()
            .filter_map(|line| {
                let (name, encoded) = line.split_once('\t')?;
                (!name.contains('|')).then(|| parse(encoded)).flatten()
            })
            .collect(),
    )
}
pub(super) fn info(compat: RedisCompat, names: &[Vec<u8>]) -> Reply {
    let (table, _) = tables(compat);
    Reply::Array(
        names
            .iter()
            .map(|raw| {
                let name = String::from_utf8_lossy(raw).to_ascii_lowercase();
                if name.contains(' ') {
                    Reply::Null
                } else {
                    lookup(table, &name).unwrap_or(Reply::Null)
                }
            })
            .collect(),
    )
}
pub(super) fn docs(compat: RedisCompat, names: &[Vec<u8>]) -> Reply {
    let (_, docs) = tables(compat);
    let mut out = Vec::new();
    if names.is_empty() {
        for line in docs.lines() {
            if let Some((name, encoded)) = line.split_once('\t')
                && let Some(value) = parse(encoded)
            {
                out.push(Reply::bulk(name));
                out.push(doc_map(value));
            }
        }
    } else {
        for raw in names {
            let name = String::from_utf8_lossy(raw).to_ascii_lowercase();
            if let Some(value) = lookup(docs, &name) {
                out.push(Reply::bulk(name));
                out.push(doc_map(value));
            }
        }
    }
    Reply::Map(out)
}

fn doc_map(value: Reply) -> Reply {
    let Reply::Array(mut fields) = value else {
        return value;
    };
    for pair in fields.chunks_exact_mut(2) {
        let [Reply::Bulk(key), v] = pair else {
            continue;
        };
        let Reply::Array(parts) = v else { continue };
        match key.as_slice() {
            b"arguments" => {
                for arg in parts {
                    *arg = doc_map(std::mem::replace(arg, Reply::Null));
                }
            }
            b"subcommands" => {
                for sub in parts.iter_mut().skip(1).step_by(2) {
                    *sub = doc_map(std::mem::replace(sub, Reply::Null));
                }
                *v = Reply::Map(std::mem::take(parts));
            }
            b"flags" | b"doc_flags" => *v = Reply::Set(std::mem::take(parts)),
            _ => {}
        }
    }
    Reply::Map(fields)
}
