//! Redis RDB interoperability for snapshots, AOF preambles and DUMP payloads.
mod extras;
mod objects;
mod packed;
mod stream;
pub use extras::{decode_functions_dump, encode_functions_dump};
pub(crate) use rr_keyspace::Data;
use rr_keyspace::{Entry, Id, Image};
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::Path,
};
pub struct Snapshot {
    pub at: i64,
    pub images: Vec<Image>,
    pub functions: Vec<Vec<u8>>,
    pub extras: Vec<Vec<u8>>,
}
pub struct Decoded {
    pub entries: Vec<(Id, Entry)>,
    pub functions: Vec<Vec<u8>>,
    pub extras: Vec<Vec<u8>>,
}
pub(crate) fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "unsupported or malformed RDB")
}
pub fn crc64(data: &[u8]) -> u64 {
    static TABLE: std::sync::OnceLock<[u64; 256]> = std::sync::OnceLock::new();
    let table = TABLE.get_or_init(|| {
        std::array::from_fn(|i| {
            let mut x = i as u64;
            for _ in 0..8 {
                x = (x >> 1)
                    ^ if x & 1 == 1 {
                        0xad93d23594c935a9u64.reverse_bits()
                    } else {
                        0
                    }
            }
            x
        })
    });
    data.iter()
        .fold(0, |x, b| table[(x as u8 ^ b) as usize] ^ (x >> 8))
}
pub(crate) fn size(v: &mut Vec<u8>, n: usize) {
    if n < 64 {
        v.push(n as u8)
    } else if n < 16384 {
        v.extend(((n as u16) | 0x4000).to_be_bytes())
    } else if n <= u32::MAX as usize {
        v.push(128);
        v.extend((n as u32).to_be_bytes())
    } else {
        v.push(129);
        v.extend((n as u64).to_be_bytes())
    }
}
pub(crate) fn bytes(v: &mut Vec<u8>, b: &[u8]) {
    size(v, b.len());
    v.extend_from_slice(b)
}
impl Snapshot {
    pub fn encode(&self) -> Vec<u8> {
        let mut v = b"REDIS0012".to_vec();
        for raw in &self.extras {
            v.extend_from_slice(raw);
        }
        for code in &self.functions {
            v.push(245);
            bytes(&mut v, code);
        }
        let mut rows: Vec<_> = self
            .images
            .iter()
            .flat_map(Image::iter)
            .filter(|(_, e)| e.alive(self.at))
            .collect();
        rows.sort_unstable_by_key(|(id, _)| *id);
        let mut selected = None;
        for ((db, key), e) in rows {
            if selected != Some(db) {
                v.push(254);
                size(&mut v, db as usize);
                selected = Some(db);
            }
            if let Some(d) = e.deadline {
                v.push(252);
                v.extend(d.to_le_bytes());
            }
            for attr in e.attrs() {
                v.extend_from_slice(attr);
            }
            let tag = objects::object_type(&e.data, e.field_ttls());
            v.push(tag);
            bytes(&mut v, key);
            objects::encode(&e.data, e.field_ttls(), &mut v);
        }
        v.push(255);
        let c = crc64(&v);
        v.extend_from_slice(&c.to_le_bytes());
        v
    }
    pub fn save(&self, path: &Path) -> io::Result<()> {
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(format!(".{}.tmp", std::process::id()));
        let mut f = File::create_new(&tmp)?;
        let result = (|| {
            f.write_all(&self.encode())?;
            f.sync_all()?;
            fs::rename(&tmp, path)?;
            File::open(
                path.parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new(".")),
            )?
            .sync_all()
        })();
        if result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        result
    }
}
pub(crate) fn take<const N: usize>(r: &mut &[u8]) -> io::Result<[u8; N]> {
    let mut b = [0; N];
    r.read_exact(&mut b)?;
    Ok(b)
}
pub(crate) fn length(r: &mut &[u8], b: u8) -> io::Result<usize> {
    Ok(match b {
        0..=63 => b as usize,
        64..=127 => (((b & 63) as usize) << 8) | take::<1>(r)?[0] as usize,
        128 => u32::from_be_bytes(take(r)?) as usize,
        129 => usize::try_from(u64::from_be_bytes(take(r)?)).map_err(|_| bad())?,
        _ => return Err(bad()),
    })
}
pub(crate) fn count(r: &mut &[u8]) -> io::Result<usize> {
    let [b] = take(r)?;
    length(r, b)
}
pub(crate) fn string(r: &mut &[u8]) -> io::Result<Vec<u8>> {
    let [b] = take(r)?;
    Ok(match b {
        195 => packed::lzf(r)?,
        192 => i8::from_le_bytes(take(r)?).to_string().into_bytes(),
        193 => i16::from_le_bytes(take(r)?).to_string().into_bytes(),
        194 => i32::from_le_bytes(take(r)?).to_string().into_bytes(),
        _ => {
            let n = length(r, b)?;
            let (head, tail) = r.split_at_checked(n).ok_or_else(bad)?;
            *r = tail;
            head.to_vec()
        }
    })
}
pub fn encode_dump(data: &Data, ttls: &std::collections::BTreeMap<Vec<u8>, i64>) -> Vec<u8> {
    let mut v = Vec::new();
    v.push(objects::object_type(data, ttls));
    objects::encode(data, ttls, &mut v);
    v.extend_from_slice(&extras::RDB_VERSION.to_le_bytes());
    let c = crc64(&v);
    v.extend_from_slice(&c.to_le_bytes());
    v
}
pub fn decode_dump(payload: &[u8]) -> io::Result<(Data, std::collections::BTreeMap<Vec<u8>, i64>)> {
    if payload.len() < 10 {
        return Err(bad());
    }
    let footer = payload.len() - 10;
    let ver = u16::from_le_bytes(payload[footer..footer + 2].try_into().unwrap());
    if ver > 17 {
        return Err(bad());
    }
    let expected = u64::from_le_bytes(payload[payload.len() - 8..].try_into().unwrap());
    if expected != 0 && expected != crc64(&payload[..payload.len() - 8]) {
        return Err(bad());
    }
    let mut r = &payload[..footer];
    let [tag] = take(&mut r)?;
    let obj = objects::decode(tag, &mut r)?;
    if !r.is_empty() {
        return Err(bad());
    }
    Ok((obj.data, obj.field_ttls))
}
pub fn decode(buf: &[u8]) -> io::Result<Decoded> {
    let (decoded, used) = decode_prefix(buf)?;
    if used != buf.len() {
        return Err(bad());
    }
    Ok(decoded)
}
pub fn decode_prefix(buf: &[u8]) -> io::Result<(Decoded, usize)> {
    if buf.len() < 9 || !buf.starts_with(b"REDIS") {
        return Err(bad());
    }
    let ver = std::str::from_utf8(&buf[5..9])
        .ok()
        .and_then(|s| s.parse::<u32>().ok())
        .ok_or_else(bad)?;
    if !(1..=17).contains(&ver) {
        return Err(bad());
    }
    let mut r = &buf[9..];
    let base = 9usize;
    let mut rows = Vec::new();
    let mut functions = Vec::new();
    let mut extras = Vec::new();
    let mut db = 0u8;
    let mut ttl: Option<i64> = None;
    let mut attrs: Vec<Vec<u8>> = Vec::new();
    loop {
        let start = base + (buf.len() - base - r.len());
        let [tag] = take(&mut r)?;
        match tag {
            255 => {
                if ttl.is_some() || !attrs.is_empty() {
                    return Err(bad());
                }
                let consumed = start + 1;
                if ver >= 5 {
                    if r.len() < 8 {
                        return Err(bad());
                    }
                    let expected = u64::from_le_bytes(take(&mut r)?);
                    if expected != 0 && expected != crc64(&buf[..consumed]) {
                        return Err(bad());
                    }
                    return Ok((
                        Decoded {
                            entries: rows,
                            functions,
                            extras,
                        },
                        consumed + 8,
                    ));
                }
                return Ok((
                    Decoded {
                        entries: rows,
                        functions,
                        extras,
                    },
                    consumed,
                ));
            }
            254 => {
                let d = count(&mut r)?;
                if d >= 16 && d != 255 {
                    return Err(bad());
                }
                db = d as u8;
            }
            252 => ttl = Some(i64::from_le_bytes(take(&mut r)?)),
            253 => ttl = Some(i64::from_le_bytes(take(&mut r)?) * 1000),
            250 => {
                let k = string(&mut r)?;
                let _ = string(&mut r)?;
                if k == b"redix-locks-v1" {
                    let end = base + (buf.len() - base - r.len());
                    extras.push(buf[start..end].to_vec());
                }
            }
            251 => {
                count(&mut r)?;
                count(&mut r)?;
            }
            248 => {
                count(&mut r)?;
            }
            249 => {
                take::<1>(&mut r)?;
            }
            241 => attrs.push(vec![241]),
            243 => {
                extras::skip_key_meta(&mut r)?;
                let end = base + (buf.len() - base - r.len());
                attrs.push(buf[start..end].to_vec());
            }
            242 => {
                extras::skip_hash_template(&mut r)?;
                let end = base + (buf.len() - base - r.len());
                extras.push(buf[start..end].to_vec());
            }
            244 => {
                extras::skip_slot_info(&mut r)?;
                let end = base + (buf.len() - base - r.len());
                extras.push(buf[start..end].to_vec());
            }
            247 => {
                extras::skip_module_aux(&mut r)?;
                let end = base + (buf.len() - base - r.len());
                extras.push(buf[start..end].to_vec());
            }
            245 | 246 => {
                let code = string(&mut r)?;
                functions.push(code);
            }
            _ => {
                let key = string(&mut r)?;
                let decoded = objects::decode(tag, &mut r)?;
                let mut entry = Entry::with_extras(
                    decoded.data,
                    ttl.take(),
                    decoded.field_ttls,
                    std::mem::take(&mut attrs),
                );
                if !entry.attrs().is_empty() {
                    entry.attrs_mut().shrink_to_fit();
                }
                rows.push(((db, key), entry));
            }
        }
    }
}
