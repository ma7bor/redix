use rr_kernel::{Args, Reply};
use rr_resp::{Protocol, SmallFrame, read, write};
mod tls;
#[cfg(test)]
use std::time::Duration;
use std::{
    io::{self, BufReader, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    thread,
};
pub use tls::{listen_tls, server_config};
#[derive(Clone)]
pub struct Outbound {
    writer: Arc<Mutex<TcpStream>>,
    proto: Arc<AtomicU8>,
}
impl Outbound {
    fn proto(&self) -> Protocol {
        if self.proto.load(Ordering::Acquire) == 3 {
            Protocol::Resp3
        } else {
            Protocol::Resp2
        }
    }
    pub fn shutdown(&self) {
        if let Ok(out) = self.writer.lock() {
            let _ = out.shutdown(Shutdown::Both);
        }
    }
    pub fn send(&self, reply: Reply) {
        let p = self.proto();
        let mut buf = Vec::with_capacity(64);
        let encoded = write(&mut buf, p, &reply).is_ok();
        if encoded && let Ok(mut out) = self.writer.lock() {
            if out.write_all(&buf).is_ok() {
                return;
            }
            let _ = out.shutdown(Shutdown::Both);
        }
    }
}
pub trait Client {
    fn takeover(&mut self, _args: &[&[u8]], _socket: &TcpStream) -> io::Result<bool> {
        Ok(false)
    }
    fn attach(&mut self, _outbound: Outbound) {}
    fn request(&mut self, args: Args, protocol: &mut Protocol) -> (Reply, bool);
    /// Consume one or more canonical fast frames in-place, appending wire
    /// replies to `out`. Returning `None` defers to the generic parser.
    fn fast_requests(
        &mut self,
        _buf: &[u8],
        _cursor: usize,
        _protocol: &mut Protocol,
        _out: &mut Output,
    ) -> io::Result<Option<usize>> {
        Ok(None)
    }
    /// Handle a small parsed frame, appending its wire reply to `out`.
    /// The default materializes owned arguments and delegates to `request`;
    /// hot clients override this for common commands without allocating.
    fn request_frame(
        &mut self,
        frame: &SmallFrame<'_>,
        protocol: &mut Protocol,
        out: &mut Output,
    ) -> io::Result<bool> {
        let (reply, end) = self.request(frame.to_owned(), protocol);
        write(out, *protocol, &reply)?;
        Ok(end)
    }
}
type SharedBytes = Arc<dyn AsRef<[u8]> + Send + Sync>;
/// Per-connection reply buffer. Small replies accumulate contiguously in
/// `bytes`; large values are recorded as shared slices and drained with
/// vectored socket writes without copying them into `bytes`.
pub struct Output {
    bytes: Vec<u8>,
    shared: Vec<(usize, SharedBytes)>,
}
impl Output {
    pub fn new(capacity: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(capacity),
            shared: Vec::new(),
        }
    }
    pub fn bytes_mut(&mut self) -> &mut Vec<u8> {
        &mut self.bytes
    }
    pub fn push_shared(&mut self, bytes: SharedBytes) {
        let pos = self.bytes.len();
        self.shared.push((pos, bytes));
    }
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty() && self.shared.is_empty()
    }
    fn clear(&mut self) {
        self.bytes.clear();
        self.shared.clear();
    }
}
impl Write for Output {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn write_pieces(out: &mut TcpStream, pieces: &[&[u8]]) -> io::Result<()> {
    let mut idx = 0usize;
    let mut offset = 0usize;
    while idx < pieces.len() {
        let remaining = pieces[idx].len() - offset;
        if remaining == 0 {
            idx += 1;
            offset = 0;
            continue;
        }
        let mut slices = [io::IoSlice::new(&[]); 32];
        let end = (idx + 32).min(pieces.len());
        let mut n = 0usize;
        slices[n] = io::IoSlice::new(&pieces[idx][offset..]);
        n += 1;
        for piece in &pieces[idx + 1..end] {
            slices[n] = io::IoSlice::new(piece);
            n += 1;
        }
        let written = out.write_vectored(&slices[..n])?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write vectored reply",
            ));
        }
        let mut left = written;
        while left > 0 {
            let available = pieces[idx].len() - offset;
            if left < available {
                offset += left;
                left = 0;
            } else {
                left -= available;
                idx += 1;
                offset = 0;
                if idx >= pieces.len() {
                    break;
                }
            }
        }
    }
    Ok(())
}
fn write_vectored_all(out: &mut TcpStream, data: &Output) -> io::Result<()> {
    if data.shared.len() <= 16 {
        let empty: &[u8] = &[];
        let mut pieces = [empty; 33];
        let mut n = 0usize;
        let mut cursor = 0usize;
        for (pos, shared) in &data.shared {
            if *pos > cursor {
                pieces[n] = &data.bytes[cursor..*pos];
                n += 1;
            }
            pieces[n] = shared.as_ref().as_ref();
            n += 1;
            cursor = *pos;
        }
        if cursor < data.bytes.len() {
            pieces[n] = &data.bytes[cursor..];
            n += 1;
        }
        return write_pieces(out, &pieces[..n]);
    }
    let mut pieces: Vec<&[u8]> = Vec::with_capacity(data.shared.len() * 2 + 1);
    let mut cursor = 0usize;
    for (pos, shared) in &data.shared {
        if *pos > cursor {
            pieces.push(&data.bytes[cursor..*pos]);
        }
        pieces.push(shared.as_ref().as_ref());
        cursor = *pos;
    }
    if cursor < data.bytes.len() {
        pieces.push(&data.bytes[cursor..]);
    }
    write_pieces(out, &pieces)
}

pub(crate) struct TlsPrefixed<'a> {
    pending: Vec<u8>,
    pos: usize,
    stream: &'a mut rustls::StreamOwned<rustls::ServerConnection, TcpStream>,
}
impl Read for TlsPrefixed<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos < self.pending.len() {
            let n = (self.pending.len() - self.pos).min(buf.len());
            buf[..n].copy_from_slice(&self.pending[self.pos..self.pos + n]);
            self.pos += n;
            return Ok(n);
        }
        self.stream.read(buf)
    }
}
pub(crate) fn read_command_tls(
    stream: &mut rustls::StreamOwned<rustls::ServerConnection, TcpStream>,
    pending: &mut Vec<u8>,
) -> io::Result<Option<Args>> {
    let old = std::mem::take(pending);
    let mut prefixed = TlsPrefixed {
        pending: old,
        pos: 0,
        stream,
    };
    let mut br = BufReader::with_capacity(16 * 1024, &mut prefixed);
    let res = read(&mut br);
    let leftover = br.buffer().to_vec();
    drop(br);
    let mut rest = leftover;
    if prefixed.pos < prefixed.pending.len() {
        rest.extend_from_slice(&prefixed.pending[prefixed.pos..]);
    }
    *pending = rest;
    res
}
fn flushes(writer: &Arc<Mutex<TcpStream>>, data: &mut Output) -> io::Result<()> {
    if data.is_empty() {
        return Ok(());
    }
    let mut out = writer.lock().unwrap();
    let result = if data.shared.is_empty() {
        out.write_all(&data.bytes)
    } else {
        write_vectored_all(&mut out, data)
    };
    data.clear();
    if result.is_err() {
        let _ = out.shutdown(Shutdown::Both);
    }
    result
}
enum Step {
    Continue,
    End,
    ProtocolError,
}
#[inline]
fn record_proto(proto: &AtomicU8, p: Protocol) {
    proto.store(
        match p {
            Protocol::Resp3 => 3,
            Protocol::Resp2 => 2,
        },
        Ordering::Release,
    );
}
enum FrameAction {
    Next(usize),
    Return(Step, usize),
    Break,
}
#[inline(never)]
fn process_slow_frame<C: Client>(
    chunk: &[u8],
    cursor: usize,
    client: &mut C,
    p: &mut Protocol,
    output: &mut Output,
    proto: &AtomicU8,
    socket: &TcpStream,
) -> io::Result<FrameAction> {
    let mut small = SmallFrame::empty();
    if rr_resp::parse_small_frame_into(&mut small, chunk, cursor).is_some() {
        let next = small.next();
        if small.is_empty() {
            return Ok(FrameAction::Next(next));
        }
        if small.len() == 3 && client.takeover(small.args(), socket)? {
            return Ok(FrameAction::Return(Step::End, next));
        }
        let end = client.request_frame(&small, p, output)?;
        record_proto(proto, *p);
        return Ok(if end {
            FrameAction::Return(Step::End, next)
        } else {
            FrameAction::Next(next)
        });
    }
    let (args, next) = match rr_resp::parse_buffer(chunk, cursor) {
        Ok(Some(parsed)) => parsed,
        Ok(None) => return Ok(FrameAction::Break),
        Err(e) if e.kind() == io::ErrorKind::InvalidData => {
            return Ok(FrameAction::Return(Step::ProtocolError, cursor));
        }
        Err(e) => return Err(e),
    };
    if args.is_empty() {
        return Ok(FrameAction::Next(next));
    }
    if args.len() == 3 {
        let refs = [args[0].as_slice(), args[1].as_slice(), args[2].as_slice()];
        if client.takeover(&refs, socket)? {
            return Ok(FrameAction::Return(Step::End, next));
        }
    }
    let (reply, end) = client.request(args, p);
    write(output, *p, &reply)?;
    record_proto(proto, *p);
    Ok(if end {
        FrameAction::Return(Step::End, next)
    } else {
        FrameAction::Next(next)
    })
}
fn process_chunk<C: Client>(
    chunk: &[u8],
    client: &mut C,
    p: &mut Protocol,
    output: &mut Output,
    proto: &AtomicU8,
    socket: &TcpStream,
) -> io::Result<(Step, usize)> {
    let mut cursor = 0usize;
    while cursor < chunk.len() {
        if let Some(next) = client.fast_requests(chunk, cursor, p, output)? {
            cursor = next;
            continue;
        }
        match process_slow_frame(chunk, cursor, client, p, output, proto, socket)? {
            FrameAction::Next(next) => cursor = next,
            FrameAction::Break => break,
            FrameAction::Return(step, at) => return Ok((step, at)),
        }
    }
    Ok((Step::Continue, cursor))
}

fn serve(mut socket: TcpStream, mut client: impl Client) -> io::Result<()> {
    socket.set_nodelay(true)?;
    let writer_socket = socket.try_clone()?;
    let proto = Arc::new(AtomicU8::new(2));
    let writer = Arc::new(Mutex::new(writer_socket));
    let outbound = Outbound {
        writer: writer.clone(),
        proto: proto.clone(),
    };
    client.attach(outbound.clone());
    let mut input = Vec::with_capacity(64 * 1024);
    let mut output = Output::new(64 * 1024);
    let mut scratch = [0u8; 64 * 1024];
    let mut p = Protocol::Resp2;
    let result = (|| -> io::Result<()> {
        loop {
            let n = socket.read(&mut scratch)?;
            if n == 0 {
                break;
            }
            let step = if input.is_empty() {
                let (step, cursor) = process_chunk(
                    &scratch[..n],
                    &mut client,
                    &mut p,
                    &mut output,
                    &proto,
                    &socket,
                )?;
                if matches!(step, Step::Continue) && cursor < n {
                    input.extend_from_slice(&scratch[cursor..n]);
                }
                step
            } else {
                if input.len().saturating_add(n) > 64 * 1024 * 1024 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "pipeline buffer limit",
                    ));
                }
                input.extend_from_slice(&scratch[..n]);
                let (step, cursor) = process_chunk(
                    &input[..],
                    &mut client,
                    &mut p,
                    &mut output,
                    &proto,
                    &socket,
                )?;
                if matches!(step, Step::Continue) {
                    if cursor == input.len() {
                        input.clear();
                    } else {
                        input.drain(..cursor);
                    }
                }
                step
            };
            match step {
                Step::ProtocolError => {
                    let _ = write(&mut output, p, &Reply::err("ERR Protocol error"));
                    let _ = flushes(&writer, &mut output);
                    input.clear();
                    let _ = socket.shutdown(Shutdown::Both);
                    return Ok(());
                }
                Step::End => {
                    flushes(&writer, &mut output)?;
                    break;
                }
                Step::Continue => flushes(&writer, &mut output)?,
            }
        }
        Ok(())
    })();
    drop(outbound);
    drop(client);
    let _ = socket.shutdown(Shutdown::Both);
    result
}
pub fn listen<C: Client + Send + 'static>(
    listener: TcpListener,
    factory: impl Fn(u64) -> C,
) -> io::Result<()> {
    let live = Arc::new(());
    for (id, entry) in listener.incoming().enumerate() {
        let mut socket = entry?;
        if Arc::strong_count(&live) > 256 {
            let _ = socket.write_all(b"-ERR max number of clients reached\r\n");
            continue;
        }
        let guard = live.clone();
        let c = factory(id as u64 + 1);
        thread::Builder::new()
            .name(format!("client-{id}"))
            .spawn(move || {
                let _guard = guard;
                let _ = serve(socket, c);
            })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::Read, net::TcpListener};

    #[test]
    fn output_vectored_flush_preserves_owned_and_shared_order() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        let mut out = Output::new(64);
        out.write_all(b"one:").unwrap();
        out.push_shared(Arc::new(b"middle".to_vec()));
        out.bytes_mut().extend_from_slice(b":");
        out.push_shared(Arc::new(b"tail".to_vec()));
        out.bytes_mut().extend_from_slice(b":end");
        assert!(!out.is_empty());
        write_vectored_all(&mut client, &out).unwrap();
        client.shutdown(Shutdown::Both).unwrap();
        drop(client);
        out.clear();
        assert!(out.is_empty());
        let mut got = Vec::new();
        server
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        server.read_to_end(&mut got).unwrap();
        assert_eq!(got, b"one:middle:tail:end");
    }
}
