use super::Protocol;
use rr_kernel::{Args, Reply};
use std::io::{self, BufRead, Read, Write};
fn bad() -> io::Error {
    io::ErrorKind::InvalidData.into()
}
fn line(r: &mut impl BufRead) -> io::Result<Vec<u8>> {
    let mut v = vec![];
    r.take(65536).read_until(b'\n', &mut v)?;
    if v.pop() != Some(b'\n') {
        return Err(bad());
    }
    if v.last() == Some(&13) {
        v.pop();
    }
    Ok(v)
}
#[inline(always)]
fn size(b: &[u8]) -> io::Result<usize> {
    let Some((&first, rest)) = b.split_first() else {
        return Err(bad());
    };
    if first == b'0' {
        return if rest.is_empty() { Ok(0) } else { Err(bad()) };
    }
    if !first.is_ascii_digit() || first > b'9' {
        return Err(bad());
    }
    let mut acc = (first - b'0') as usize;
    for &c in rest {
        if !c.is_ascii_digit() {
            return Err(bad());
        }
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add((c - b'0') as usize))
            .filter(|v| *v <= i64::MAX as usize)
            .ok_or_else(bad)?;
    }
    Ok(acc)
}
#[inline(always)]
fn scan_line(buf: &[u8], start: usize) -> io::Result<Option<(&[u8], usize)>> {
    let limit = start.saturating_add(65536);
    let end = limit.min(buf.len());
    let slice = &buf[start..end];
    if let Some(pos) = slice.iter().position(|&b| b == b'\n') {
        let mut content_end = start + pos;
        let next = content_end + 1;
        if content_end > start && buf[content_end - 1] == b'\r' {
            content_end -= 1;
        }
        return Ok(Some((&buf[start..content_end], next)));
    }
    if buf.len() >= limit {
        return Err(bad());
    }
    Ok(None)
}
const INLINE_ARGS: usize = 3;

/// A small borrowed RESP frame for the common array forms carrying at most
/// three bulk arguments. Keeping it fixed-size means GET/SET/PING never touch
/// the allocator. Anything outside this shape uses [`parse_buffer`].
pub struct SmallFrame<'a> {
    inline: [&'a [u8]; INLINE_ARGS],
    len: usize,
    next: usize,
}
impl<'a> SmallFrame<'a> {
    #[inline]
    pub fn empty() -> Self {
        Self {
            inline: [&[]; INLINE_ARGS],
            len: 0,
            next: 0,
        }
    }
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    #[inline]
    pub fn get(&self, i: usize) -> Option<&'a [u8]> {
        (i < self.len).then(|| self.inline[i])
    }
    #[inline]
    pub fn args(&self) -> &[&'a [u8]] {
        &self.inline[..self.len]
    }
    #[inline]
    pub fn next(&self) -> usize {
        self.next
    }
    #[inline]
    pub fn to_owned(&self) -> Args {
        self.args().iter().map(|arg| arg.to_vec()).collect()
    }
}
const MAX_BULK: usize = 16 * 1024 * 1024;
#[inline(always)]
fn bulk_finish(b: &[u8], start: usize, len: usize) -> Option<(&[u8], usize)> {
    let end = start.checked_add(len)?;
    let end2 = end.checked_add(2)?;
    if end2 > b.len() || b[end] != b'\r' || b[end + 1] != b'\n' {
        return None;
    }
    Some((&b[start..end], end2))
}
#[inline(never)]
fn bulk_long(mut i: usize, b: &[u8], mut len: usize, mut digits: usize) -> Option<(&[u8], usize)> {
    loop {
        let d = *b.get(i)?;
        if d == b'\r' {
            if b.get(i + 1) != Some(&b'\n') {
                return None;
            }
            return bulk_finish(b, i + 2, len);
        }
        if !d.is_ascii_digit() || digits >= 8 {
            return None;
        }
        len = len.checked_mul(10)?.checked_add((d - b'0') as usize)?;
        if len > MAX_BULK {
            return None;
        }
        digits += 1;
        i += 1;
    }
}
#[inline(never)]
fn fast_bulk_fallback(b: &[u8], p: usize) -> Option<(&[u8], usize)> {
    bulk_arg(b, p)
}
#[inline(always)]
fn fast_bulk(b: &[u8], p: usize) -> Option<(&[u8], usize)> {
    let s = b.get(p..)?;
    if s.len() >= 5 && s[0] == b'$' {
        let d0 = s[1];
        let d1 = s[2];
        if (b'1'..=b'9').contains(&d0)
            && d1.is_ascii_digit()
            && u16::from_le_bytes([s[3], s[4]]) == 0x0a0d
        {
            let len = (d0 - b'0') as usize * 10 + (d1 - b'0') as usize;
            let body_end = 5 + len;
            if s.len() < body_end + 2 {
                return None;
            }
            if u16::from_le_bytes([s[body_end], s[body_end + 1]]) != 0x0a0d {
                return None;
            }
            return Some((&s[5..body_end], p + body_end + 2));
        }
    }
    fast_bulk_fallback(b, p)
}
#[inline(always)]
fn bulk_arg(b: &[u8], p: usize) -> Option<(&[u8], usize)> {
    if b.get(p) != Some(&b'$') {
        return None;
    }
    let q = p + 1;
    let first = *b.get(q)?;
    if first == b'0' {
        if b.get(q + 1) != Some(&b'\r') || b.get(q + 2) != Some(&b'\n') {
            return None;
        }
        return bulk_finish(b, q + 3, 0);
    }
    if !(b'1'..=b'9').contains(&first) {
        return None;
    }
    let mut len = (first - b'0') as usize;
    let mut i = q + 1;
    let d1 = *b.get(i)?;
    if d1 == b'\r' {
        if b.get(i + 1) != Some(&b'\n') {
            return None;
        }
        return bulk_finish(b, i + 2, len);
    }
    if !d1.is_ascii_digit() {
        return None;
    }
    len = len * 10 + (d1 - b'0') as usize;
    i += 1;
    let d2 = *b.get(i)?;
    if d2 == b'\r' {
        if b.get(i + 1) != Some(&b'\n') {
            return None;
        }
        return bulk_finish(b, i + 2, len);
    }
    if d2.is_ascii_digit() {
        return bulk_long(i, b, len, 2);
    }
    None
}
/// Canonical, complete plain GET/SET frames, for zero-allocation hot loops.
#[derive(Debug, Clone, Copy)]
pub enum FastFrame<'a> {
    Get {
        key: &'a [u8],
        next: usize,
    },
    Set {
        key: &'a [u8],
        value: &'a [u8],
        next: usize,
    },
}
/// Parse the exact canonical `*2 GET` / `*3 SET` bulk-array form. Any
/// variation or partial frame returns `None` so the generic parser keeps
/// ownership of protocol errors and edge cases.
#[inline(always)]
pub fn parse_fast_get_set<'a>(buf: &'a [u8], start: usize) -> Option<FastFrame<'a>> {
    let b = buf.get(start..)?;
    if b.len() < 19 {
        return None;
    }
    let head = u64::from_le_bytes(b[..8].try_into().ok()?);
    const EXPECT_HEAD: u64 = u64::from_le_bytes(*b"*\0\r\n$3\r\n");
    if head & !0xFF00 != EXPECT_HEAD {
        return None;
    }
    let command = u32::from_le_bytes(b[8..12].try_into().ok()?);
    if b[12] != b'\n' {
        return None;
    }
    match (b[1], command) {
        (b'2', c) if c == u32::from_le_bytes(*b"GET\r") => {
            let (key, p) = fast_bulk(b, 13)?;
            if key.len() > MAX_BULK - 3 {
                return None;
            }
            Some(FastFrame::Get {
                key,
                next: start + p,
            })
        }
        (b'3', c) if c == u32::from_le_bytes(*b"SET\r") => {
            let (key, p) = fast_bulk(b, 13)?;
            let (value, p) = fast_bulk(b, p)?;
            if key.len() + value.len() > MAX_BULK - 3 {
                return None;
            }
            Some(FastFrame::Set {
                key,
                value,
                next: start + p,
            })
        }
        _ => None,
    }
}
/// Try to parse the common complete `*1..3` bulk-array form with CRLF
/// terminators into a borrowed frame. Returns `None` for any other shape,
/// fragmentation, or protocol edge case; the caller then uses the full parser
/// so error behavior stays identical.
#[inline(always)]
pub fn parse_small_frame_into<'a>(
    frame: &mut SmallFrame<'a>,
    buf: &'a [u8],
    start: usize,
) -> Option<()> {
    let b = buf.get(start..)?;
    if b.len() < 5 || b[0] != b'*' || b[2] != b'\r' || b[3] != b'\n' || b[4] != b'$' {
        return None;
    }
    let n = match b[1] {
        b'1' => 1usize,
        b'2' => 2,
        b'3' => 3,
        _ => return None,
    };
    let (a0, p) = bulk_arg(b, 4)?;
    if n == 1 {
        frame.inline = [a0, &[], &[]];
        frame.len = 1;
        frame.next = start + p;
        return Some(());
    }
    let (a1, p) = bulk_arg(b, p)?;
    if a0.len().checked_add(a1.len())? > 16 * 1024 * 1024 {
        return None;
    }
    if n == 2 {
        frame.inline = [a0, a1, &[]];
        frame.len = 2;
        frame.next = start + p;
        return Some(());
    }
    let (a2, p) = bulk_arg(b, p)?;
    if a0.len().checked_add(a1.len())?.checked_add(a2.len())? > 16 * 1024 * 1024 {
        return None;
    }
    frame.inline = [a0, a1, a2];
    frame.len = 3;
    frame.next = start + p;
    Some(())
}
/// The length an unfinished array frame at the start of `buf` is known to need,
/// counting only the arguments whose size has arrived. Returns 0 when nothing is
/// known. This is a sizing hint: it validates nothing.
pub fn declared_len(buf: &[u8]) -> usize {
    let mut pos = 0;
    let mut known = 0;
    while let Ok(Some((line, next))) = scan_line(buf, pos) {
        let (len, tail) = match line.split_first() {
            Some((b'*', _)) if pos == 0 => (0, 0),
            Some((b'$', digits)) => match size(digits) {
                Ok(len) => (len, 2),
                Err(_) => break,
            },
            _ => break,
        };
        known = next.saturating_add(len).saturating_add(tail);
        if known >= buf.len() {
            break;
        }
        pos = known;
    }
    known
}
/// The arguments of an array frame in which only the last one is unfinished,
/// with the size that argument declares. The last argument holds the bytes that
/// have arrived, in a buffer with room for the rest and its CRLF, up to
/// `max_reserve` bytes. Anything else, including every invalid frame, returns `None`
/// and is left to [`parse_buffer`].
pub fn open_value(buf: &[u8], max_reserve: usize) -> Option<(Args, usize)> {
    let (head, mut pos) = scan_line(buf, 0).ok()??;
    let n = size(head.strip_prefix(b"*")?).ok()?;
    if n == 0 || n > 65536 {
        return None;
    }
    let mut total = 0usize;
    let mut args = Args::new();
    for left in (0..n).rev() {
        let (line, next) = scan_line(buf, pos).ok()??;
        let len = size(line.strip_prefix(b"$")?).ok()?;
        total = total.checked_add(len)?;
        if total > 16 * 1024 * 1024 {
            return None;
        }
        let rest = &buf[next..];
        if left == 0 {
            return (rest.len() <= len).then(|| {
                let mut value = Vec::with_capacity((len + 2).min(max_reserve).max(rest.len()));
                value.extend_from_slice(rest);
                args.push(value);
                (args, len)
            });
        }
        if rest.get(len..len + 2)? != b"\r\n" {
            return None;
        }
        args.push(rest[..len].to_vec());
        pos = next + len + 2;
    }
    None
}
/// Full RESP parser returning owned arguments and the cursor immediately after
/// the frame. Also accepts inline commands and reports incomplete input.
pub fn parse_buffer(buf: &[u8], start: usize) -> io::Result<Option<(Args, usize)>> {
    if start >= buf.len() {
        return Ok(None);
    }
    let Some((head, mut pos)) = scan_line(buf, start)? else {
        return Ok(None);
    };
    let args = if let Some(c) = head.strip_prefix(b"*") {
        let n = size(c)?;
        if n > 65536 {
            return Err(bad());
        }
        let mut total = 0usize;
        let mut args = Vec::with_capacity(n);
        for _ in 0..n {
            let Some((line, next)) = scan_line(buf, pos)? else {
                return Ok(None);
            };
            pos = next;
            let len = size(line.strip_prefix(b"$").ok_or_else(bad)?)?;
            total = total.checked_add(len).ok_or_else(bad)?;
            if total > 16 * 1024 * 1024 {
                return Err(bad());
            }
            let end = pos.checked_add(len).ok_or_else(bad)?;
            if buf.len() < end.saturating_add(2) {
                return Ok(None);
            }
            if buf[end] != b'\r' || buf[end + 1] != b'\n' {
                return Err(bad());
            }
            args.push(buf[pos..end].to_vec());
            pos = end + 2;
        }
        args
    } else {
        head.split(u8::is_ascii_whitespace)
            .filter(|x| !x.is_empty())
            .map(Vec::from)
            .collect()
    };
    Ok(Some((args, pos)))
}
pub fn read(r: &mut impl BufRead) -> io::Result<Option<Args>> {
    if r.fill_buf()?.is_empty() {
        return Ok(None);
    }
    let h = line(r)?;
    let Some(c) = h.strip_prefix(b"*") else {
        return Ok(Some(
            h.split(u8::is_ascii_whitespace)
                .filter(|x| !x.is_empty())
                .map(Vec::from)
                .collect(),
        ));
    };
    let n = size(c)?;
    if n > 65536 {
        return Err(bad());
    }
    let mut total = 0;
    let mut a = vec![];
    for _ in 0..n {
        let len = size(line(r)?.strip_prefix(b"$").ok_or_else(bad)?)?;
        total += len;
        if total > 16 * 1024 * 1024 {
            return Err(bad());
        }
        let mut b = vec![0; len];
        r.read_exact(&mut b)?;
        let mut crlf = [0; 2];
        r.read_exact(&mut crlf)?;
        if crlf != *b"\r\n" {
            return Err(bad());
        }
        a.push(b);
    }
    Ok(Some(a))
}
#[inline(always)]
fn digits(mut n: u64, buf: &mut [u8; 20]) -> &[u8] {
    let mut i = 20;
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    &buf[i..]
}
fn write_u64(w: &mut impl Write, n: u64) -> io::Result<()> {
    let mut buf = [0u8; 20];
    w.write_all(digits(n, &mut buf))
}
#[inline(never)]
fn fill_bulk_header_large(len: usize, hdr: &mut [u8; 24]) -> usize {
    hdr[0] = b'$';
    let mut dbuf = [0u8; 20];
    let ds = digits(len as u64, &mut dbuf);
    let dlen = ds.len();
    hdr[1..1 + dlen].copy_from_slice(ds);
    hdr[1 + dlen] = b'\r';
    hdr[2 + dlen] = b'\n';
    3 + dlen
}
#[inline(always)]
fn push_bulk_header(out: &mut Vec<u8>, len: usize) {
    if len < 10 {
        out.extend_from_slice(&[b'$', b'0' + len as u8, b'\r']);
        out.push(b'\n');
    } else if len < 100 {
        out.extend_from_slice(&[
            b'$',
            b'0' + (len / 10) as u8,
            b'0' + (len % 10) as u8,
            b'\r',
        ]);
        out.push(b'\n');
    } else if len < 1000 {
        out.extend_from_slice(&[
            b'$',
            b'0' + (len / 100) as u8,
            b'0' + (len / 10 % 10) as u8,
            b'0' + (len % 10) as u8,
            b'\r',
        ]);
        out.push(b'\n');
    } else {
        let mut hdr = [0u8; 24];
        let n = fill_bulk_header_large(len, &mut hdr);
        out.extend_from_slice(&hdr[..n]);
    }
}
/// Append one RESP bulk string to an in-memory output buffer without an
/// intermediate Reply. Used by zero-copy request fast paths.
#[inline(always)]
pub fn write_bulk_header(out: &mut Vec<u8>, len: usize) {
    push_bulk_header(out, len);
}
#[inline(never)]
fn write_bulk_general(out: &mut Vec<u8>, bytes: &[u8]) {
    let extra = if bytes.len() < 10 {
        6
    } else if bytes.len() < 100 {
        7
    } else if bytes.len() < 1000 {
        8
    } else {
        26
    };
    out.reserve(bytes.len() + extra);
    push_bulk_header(out, bytes.len());
    rr_kernel::extend_bytes(out, bytes);
    out.push(b'\r');
    out.push(b'\n');
}
#[inline(always)]
pub fn write_bulk(out: &mut Vec<u8>, bytes: &[u8]) {
    if let Ok(src) = <&[u8; 64]>::try_from(bytes) {
        out.reserve(71);
        out.extend_from_slice(b"$64\r\n");
        out.extend_from_slice(src);
        out.push(b'\r');
        out.push(b'\n');
    } else {
        write_bulk_general(out, bytes);
    }
}

/// Encode a frame and hand it to an unbuffered writer in one call. [`write`]
/// emits many small pieces, each of which would be its own socket send.
pub fn send(w: &mut impl Write, p: Protocol, r: &Reply) -> io::Result<()> {
    let mut frame = Vec::with_capacity(256);
    write(&mut frame, p, r)?;
    w.write_all(&frame)?;
    w.flush()
}
pub fn write(w: &mut impl Write, p: Protocol, r: &Reply) -> io::Result<()> {
    use Reply::*;
    let three = matches!(p, Protocol::Resp3);
    match r {
        Multi(items) => {
            for x in items {
                write(w, p, x)?;
            }
            Ok(())
        }
        Simple(s) => {
            w.write_all(b"+")?;
            w.write_all(s.replace(['\r', '\n'], " ").as_bytes())?;
            w.write_all(b"\r\n")
        }
        Status(x) => {
            w.write_all(b"+")?;
            w.write_all(x.as_bytes())?;
            w.write_all(b"\r\n")
        }
        Error(x) => {
            w.write_all(b"-")?;
            w.write_all(x.replace(['\r', '\n'], " ").as_bytes())?;
            w.write_all(b"\r\n")
        }
        Int(i) => {
            w.write_all(b":")?;
            if *i < 0 {
                w.write_all(b"-")?;
            }
            write_u64(w, i.unsigned_abs())?;
            w.write_all(b"\r\n")
        }
        Bulk(b) => {
            w.write_all(b"$")?;
            write_u64(w, b.len() as u64)?;
            w.write_all(b"\r\n")?;
            w.write_all(b)?;
            w.write_all(b"\r\n")
        }
        Null | Abort if three => w.write_all(b"_\r\n"),
        Null => w.write_all(b"$-1\r\n"),
        Abort => w.write_all(b"*-1\r\n"),
        Double(f) if three => write!(w, ",{f}\r\n"),
        Double(f) => write(w, p, &Bulk(f.to_string().into_bytes())),
        Bool(b) if three => write!(w, "#{}\r\n", if *b { 't' } else { 'f' }),
        Bool(b) => write!(w, ":{}\r\n", if *b { 1 } else { 0 }),
        BigNumber(s) if three => write!(w, "({s}\r\n"),
        BigNumber(s) => write(w, p, &Bulk(s.clone().into_bytes())),
        Verbatim(format, data) if three => {
            let len = format.len() + 1 + data.len();
            write!(w, "={len}\r\n")?;
            w.write_all(format)?;
            w.write_all(b":")?;
            w.write_all(data)?;
            w.write_all(b"\r\n")
        }
        Verbatim(_, data) => write(w, p, &Bulk(data.clone())),
        Attribute(a) if three => {
            write!(w, "|{}\r\n", a.len() / 2)?;
            for x in a {
                write(w, p, x)?
            }
            Ok(())
        }
        Attribute(_) => Ok(()),
        Scored(a) if three => {
            write!(w, "*{}\r\n", a.len() / 2)?;
            for pair in a.chunks_exact(2) {
                w.write_all(b"*2\r\n")?;
                write(w, p, &pair[0])?;
                write(w, p, &pair[1])?;
            }
            Ok(())
        }
        Pairs(a) if three => {
            write!(w, "*{}\r\n", a.len() / 2)?;
            for pair in a.chunks_exact(2) {
                w.write_all(b"*2\r\n")?;
                write(w, p, &pair[0])?;
                write(w, p, &pair[1])?;
            }
            Ok(())
        }
        Push(a) if three => {
            write!(w, ">{}\r\n", a.len())?;
            for x in a {
                write(w, p, x)?
            }
            Ok(())
        }
        Pairs(a) | Push(a) | Scored(a) | Array(a) | Map(a) | Set(a) => {
            let (prefix, n) = match r {
                Map(_) if three => ('%', a.len() / 2),
                Set(_) if three => ('~', a.len()),
                _ => ('*', a.len()),
            };
            write!(w, "{prefix}{n}\r\n")?;
            for x in a {
                write(w, p, x)?
            }
            Ok(())
        }
    }
}
