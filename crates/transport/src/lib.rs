use rr_kernel::{Args, Reply};
use rr_resp::{Protocol, SmallFrame, write};
mod tls;
use std::{
    io::{self, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
    thread,
};
pub use tls::{listen_tls, listen_tls_with_limit, server_config};

pub const DEFAULT_MAX_CLIENTS: usize = 10_000;

/// Data-path handle for a connected socket.
///
/// `TcpStream` always calls `recv`/`send`, whose socket-specific argument
/// handling costs about 1,000 more kernel instructions per request batch on
/// macOS than plain `read`/`write`. A `File` over the same socket uses those.
#[cfg(unix)]
type SocketIo = std::fs::File;
#[cfg(not(unix))]
type SocketIo = TcpStream;

fn socket_io(stream: &TcpStream) -> io::Result<SocketIo> {
    let stream = stream.try_clone()?;
    #[cfg(unix)]
    let stream = SocketIo::from(std::os::fd::OwnedFd::from(stream));
    Ok(stream)
}

struct OutboundInner {
    /// Control handle: shutdown and connection takeover.
    stream: TcpStream,
    io: SocketIo,
    push_lock: Mutex<()>,
    push_used: AtomicBool,
    proto: AtomicU8,
}
#[derive(Clone)]
pub struct Outbound(Arc<OutboundInner>);
impl Outbound {
    fn proto(&self) -> Protocol {
        if self.0.proto.load(Ordering::Acquire) == 3 {
            Protocol::Resp3
        } else {
            Protocol::Resp2
        }
    }
    /// Mark this writer as concurrently reachable by Pub/Sub or async pushers
    /// before exposing it to another thread. While unmarked, `flushes` runs
    /// completely lock-free on the connection thread.
    pub fn mark_shared(&self) {
        self.0.push_used.store(true, Ordering::Release);
    }
    pub fn shutdown(&self) {
        let _ = self.0.stream.shutdown(Shutdown::Both);
    }
    pub fn send(&self, reply: Reply) {
        self.0.push_used.store(true, Ordering::Release);
        let p = self.proto();
        let mut buf = Vec::with_capacity(64);
        let encoded = write(&mut buf, p, &reply).is_ok();
        if encoded {
            let _guard = self.0.push_lock.lock().unwrap_or_else(|e| e.into_inner());
            if (&self.0.io).write_all(&buf).is_ok() {
                return;
            }
            let _ = self.0.stream.shutdown(Shutdown::Both);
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
const MAX_RETAINED_BUF: usize = 256 * 1024;
const MID_CHUNK_FLUSH_BYTES: usize = 1024 * 1024;
/// Per-connection reply buffer. Small replies accumulate contiguously in
/// `bytes`; large values are recorded as shared slices and drained with
/// vectored socket writes without copying them into `bytes`.
pub struct Output {
    bytes: Vec<u8>,
    shared: Vec<(usize, Option<SharedBytes>)>,
    shared_bytes: usize,
}
impl Output {
    pub fn new(capacity: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(capacity),
            shared: Vec::new(),
            shared_bytes: 0,
        }
    }
    pub fn bytes_mut(&mut self) -> &mut Vec<u8> {
        &mut self.bytes
    }
    pub fn push_shared(&mut self, bytes: SharedBytes) {
        let pos = self.bytes.len();
        self.shared_bytes = self
            .shared_bytes
            .saturating_add(bytes.as_ref().as_ref().len());
        self.shared.push((pos, Some(bytes)));
    }
    pub fn buffered_bytes(&self) -> usize {
        self.bytes.len().saturating_add(self.shared_bytes)
    }
    #[inline]
    pub fn needs_flush(&self) -> bool {
        self.buffered_bytes() >= MID_CHUNK_FLUSH_BYTES
    }
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty() && self.shared.is_empty()
    }
    fn clear(&mut self) {
        self.bytes.clear();
        self.shared.clear();
        self.shared_bytes = 0;
        if self.bytes.capacity() > MAX_RETAINED_BUF {
            self.bytes = Vec::new();
        }
        if self.shared.capacity() > 64 {
            self.shared = Vec::new();
        }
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
#[cold]
#[inline(never)]
fn write_vectored_drain(mut out: impl Write, data: &mut Output) -> io::Result<()> {
    let mut bytes_cursor = 0usize;
    let mut shared_idx = 0usize;
    let mut shared_off = 0usize;
    let mut in_shared = false;
    loop {
        let mut meta = [(0usize, false, 0usize); 32]; // (len, is_shared, shared_index)
        let mut count = 0usize;
        let written = {
            let mut slices = [io::IoSlice::new(&[]); 32];
            let mut bcur = bytes_cursor;
            let mut sidx = shared_idx;
            let mut soff = shared_off;
            let mut ish = in_shared;
            while count < 32 {
                if sidx < data.shared.len() {
                    let (pos, opt) = &data.shared[sidx];
                    if !ish && bcur < *pos {
                        let s = &data.bytes[bcur..*pos];
                        slices[count] = io::IoSlice::new(s);
                        meta[count] = (s.len(), false, sidx);
                        count += 1;
                        bcur = *pos;
                        continue;
                    }
                    if let Some(shared) = opt {
                        let all = shared.as_ref().as_ref();
                        if soff < all.len() {
                            let s = &all[soff..];
                            slices[count] = io::IoSlice::new(s);
                            meta[count] = (s.len(), true, sidx);
                            count += 1;
                        }
                    }
                    sidx += 1;
                    soff = 0;
                    ish = false;
                } else if bcur < data.bytes.len() {
                    let s = &data.bytes[bcur..];
                    slices[count] = io::IoSlice::new(s);
                    meta[count] = (s.len(), false, sidx);
                    count += 1;
                    bcur = data.bytes.len();
                } else {
                    break;
                }
            }
            if count == 0 {
                break;
            }
            match out.write_vectored(&slices[..count]) {
                Ok(w) => w,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        };
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write vectored reply",
            ));
        }
        let mut left = written;
        for &(seg_len, is_shared, idx) in &meta[..count] {
            if left < seg_len {
                if is_shared {
                    shared_idx = idx;
                    shared_off += left;
                    in_shared = true;
                } else {
                    bytes_cursor += left;
                    shared_idx = idx;
                    shared_off = 0;
                    in_shared = false;
                }
                break;
            }
            left -= seg_len;
            if is_shared {
                // All bytes of this shared payload have been accepted by the socket;
                // release its Arc immediately before writing subsequent batches.
                data.shared[idx].1 = None;
                shared_idx = idx + 1;
                shared_off = 0;
                in_shared = false;
            } else {
                bytes_cursor += seg_len;
                shared_idx = idx;
                shared_off = 0;
                in_shared = idx < data.shared.len();
            }
        }
    }
    Ok(())
}
#[inline(never)]
fn flushes_locked(outbound: &Outbound, data: &mut Output) -> io::Result<()> {
    let _guard = outbound
        .0
        .push_lock
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let result = if data.shared.is_empty() {
        (&outbound.0.io).write_all(&data.bytes)
    } else {
        write_vectored_drain(&outbound.0.io, data)
    };
    data.clear();
    if result.is_err() {
        let _ = outbound.0.stream.shutdown(Shutdown::Both);
    }
    result
}
#[cold]
#[inline(never)]
fn flush_mid_chunk(outbound: &Outbound, data: &mut Output) -> io::Result<()> {
    flushes(outbound, data)
}
#[inline(always)]
fn flushes(outbound: &Outbound, data: &mut Output) -> io::Result<()> {
    if data.is_empty() {
        return Ok(());
    }
    if outbound.0.push_used.load(Ordering::Acquire) {
        return flushes_locked(outbound, data);
    }
    let result = if data.shared.is_empty() {
        (&outbound.0.io).write_all(&data.bytes)
    } else {
        write_vectored_drain(&outbound.0.io, data)
    };
    data.clear();
    if result.is_err() {
        let _ = outbound.0.stream.shutdown(Shutdown::Both);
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
#[inline(always)]
fn process_chunk<C: Client>(
    chunk: &[u8],
    client: &mut C,
    p: &mut Protocol,
    output: &mut Output,
    proto: &AtomicU8,
    outbound: &Outbound,
) -> io::Result<(Step, usize)> {
    let mut cursor = 0usize;
    while cursor < chunk.len() {
        if let Some(next) = client.fast_requests(chunk, cursor, p, output)? {
            cursor = next;
            if output.needs_flush() {
                flush_mid_chunk(outbound, output)?;
            }
            continue;
        }
        match process_slow_frame(chunk, cursor, client, p, output, proto, &outbound.0.stream)? {
            FrameAction::Next(next) => {
                cursor = next;
                if output.needs_flush() {
                    flush_mid_chunk(outbound, output)?;
                }
            }
            FrameAction::Break => break,
            FrameAction::Return(step, at) => return Ok((step, at)),
        }
    }
    Ok((Step::Continue, cursor))
}

// Small clients keep only a small initialized receive window. A full read
// grows it for pipelines. Only a single unfinished frame can grow past READ_WINDOW.
const INITIAL_READ: usize = 2 * 1024;
const READ_WINDOW: usize = 32 * 1024;
const MAX_FRAME_BUFFER: usize = 64 * 1024 * 1024;

struct Input {
    bytes: Vec<u8>,
    filled: usize,
}

impl Input {
    fn new() -> Self {
        Self {
            bytes: vec![0; INITIAL_READ],
            filled: 0,
        }
    }

    #[inline]
    fn receive(&mut self, mut reader: impl Read) -> io::Result<bool> {
        let end = self.bytes.len().min(self.filled + READ_WINDOW);
        let n = loop {
            match reader.read(&mut self.bytes[self.filled..end]) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                result => break result?,
            }
        };
        self.filled += n;
        Ok(n != 0)
    }

    #[inline]
    fn consume(&mut self, cursor: usize) -> io::Result<()> {
        let full = self.filled == self.bytes.len();
        if cursor != 0 && cursor < self.filled {
            self.bytes.copy_within(cursor..self.filled, 0);
        }
        self.filled -= cursor;
        if full && (self.bytes.len() < READ_WINDOW || cursor == 0) {
            if self.bytes.len() == MAX_FRAME_BUFFER {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "pipeline buffer limit",
                ));
            }
            self.bytes.resize(self.bytes.len() * 2, 0);
        } else if self.bytes.len() > MAX_RETAINED_BUF && self.filled < READ_WINDOW {
            // Keep even a fragmented next frame, without pinning a jumbo allocation.
            let mut small = vec![0; READ_WINDOW];
            small[..self.filled].copy_from_slice(&self.bytes[..self.filled]);
            self.bytes = small;
        }
        Ok(())
    }
}

fn serve(socket: TcpStream, mut client: impl Client) -> io::Result<()> {
    socket.set_nodelay(true)?;
    let outbound = Outbound(Arc::new(OutboundInner {
        io: socket_io(&socket)?,
        stream: socket,
        push_lock: Mutex::new(()),
        push_used: AtomicBool::new(false),
        proto: AtomicU8::new(2),
    }));
    client.attach(outbound.clone());
    let mut input = Input::new();
    let mut output = Output::new(512);
    let mut p = Protocol::Resp2;
    let result = (|| -> io::Result<()> {
        while input.receive(&outbound.0.io)? {
            let (step, cursor) = process_chunk(
                &input.bytes[..input.filled],
                &mut client,
                &mut p,
                &mut output,
                &outbound.0.proto,
                &outbound,
            )?;
            match step {
                Step::ProtocolError => {
                    let _ = write(&mut output, p, &Reply::err("ERR Protocol error"));
                    let _ = flushes(&outbound, &mut output);
                    let _ = outbound.0.stream.shutdown(Shutdown::Both);
                    return Ok(());
                }
                Step::End => {
                    flushes(&outbound, &mut output)?;
                    break;
                }
                Step::Continue => {
                    flushes(&outbound, &mut output)?;
                    input.consume(cursor)?;
                }
            }
        }
        Ok(())
    })();
    drop(client);
    let _ = outbound.0.stream.shutdown(Shutdown::Both);
    drop(outbound);
    result
}
struct LiveGuard(Arc<AtomicUsize>);
impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}
pub fn listen<C: Client + Send + 'static>(
    listener: TcpListener,
    factory: impl Fn(u64) -> C,
) -> io::Result<()> {
    listen_with_limit(
        listener,
        Arc::new(AtomicUsize::new(DEFAULT_MAX_CLIENTS)),
        factory,
    )
}
pub fn listen_with_limit<C: Client + Send + 'static>(
    listener: TcpListener,
    max_clients: Arc<AtomicUsize>,
    factory: impl Fn(u64) -> C,
) -> io::Result<()> {
    let live = Arc::new(AtomicUsize::new(0));
    for (id, entry) in listener.incoming().enumerate() {
        let mut socket = entry?;
        let current = live.load(Ordering::Acquire);
        if current >= max_clients.load(Ordering::Acquire) {
            let _ = socket.write_all(b"-ERR max number of clients reached\r\n");
            continue;
        }
        live.fetch_add(1, Ordering::Release);
        let guard = LiveGuard(live.clone());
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
    use std::{io::Read, net::TcpListener, time::Duration};

    #[test]
    fn fragmented_input_grows_then_releases_capacity_with_a_partial_tail() {
        let mut input = Input::new();
        let mut wire = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$300000\r\n".to_vec();
        wire.extend_from_slice(&[0, 13, 10].repeat(100_000));
        wire.extend_from_slice(b"\r\n*2\r");
        let mut src = wire.as_slice();
        while !src.is_empty() {
            assert!(input.receive(&mut src).unwrap());
            if !src.is_empty() {
                assert!(rr_resp::parse_fast_get_set(&input.bytes[..input.filled], 0).is_none());
                input.consume(0).unwrap();
            }
        }
        assert!(input.bytes.capacity() > MAX_RETAINED_BUF);
        let Some(rr_resp::FastFrame::Set { value, next, .. }) =
            rr_resp::parse_fast_get_set(&input.bytes[..input.filled], 0)
        else {
            panic!("incomplete SET")
        };
        assert_eq!(value.len(), 300_000);
        assert!(value.chunks_exact(3).all(|v| v == [0, 13, 10]));
        input.consume(next).unwrap();
        assert!(input.bytes.capacity() <= READ_WINDOW);
        assert_eq!(&input.bytes[..input.filled], b"*2\r");
        assert!(input.receive(&b"\n$3\r\nGET\r\n$1\r\nk\r\n"[..]).unwrap());
        assert!(
            matches!(rr_resp::parse_fast_get_set(&input.bytes[..input.filled], 0),
            Some(rr_resp::FastFrame::Get {key:b"k", next}) if next == input.filled)
        );
    }

    #[test]
    fn socket_io_shares_the_connection_and_reports_a_closed_peer() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        let io = socket_io(&server).unwrap();
        (&io).write_all(b"pong").unwrap();
        client.write_all(b"ping").unwrap();
        let mut buf = [0; 4];
        client.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"pong");
        (&io).read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ping");
        // Shutdown through the control handle must end reads and fail writes
        // with an error, not a SIGPIPE.
        server.shutdown(Shutdown::Both).unwrap();
        assert_eq!((&io).read(&mut buf).unwrap(), 0);
        assert!((&io).write_all(b"late").is_err());
    }

    #[test]
    fn small_pipelines_reuse_one_receive_buffer() {
        let mut input = Input::new();
        let start = input.bytes.as_ptr();
        for _ in 0..4 {
            assert!(input.receive(&[1; 1500][..]).unwrap());
            input.consume(1500).unwrap();
            assert_eq!(input.bytes.as_ptr(), start);
            assert_eq!(input.bytes.len(), INITIAL_READ);
        }
    }

    #[test]
    fn output_vectored_drain_releases_shared_arcs_and_retires_oversized_capacity() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        let mid = Arc::new(b"middle".to_vec());
        let tail = Arc::new(b"tail".to_vec());
        let mut out = Output::new(64);
        out.write_all(b"one:").unwrap();
        out.push_shared(mid.clone());
        out.bytes_mut().extend_from_slice(b":");
        out.push_shared(tail.clone());
        out.bytes_mut().extend_from_slice(b":end");
        assert!(!out.is_empty());
        assert_eq!(out.buffered_bytes(), 19);
        assert_eq!(Arc::strong_count(&mid), 2);
        assert_eq!(Arc::strong_count(&tail), 2);
        write_vectored_drain(&client, &mut out).unwrap();
        // Completed shared payloads are released progressively before clear().
        assert_eq!(Arc::strong_count(&mid), 1);
        assert_eq!(Arc::strong_count(&tail), 1);
        client.shutdown(Shutdown::Both).unwrap();
        drop(client);
        out.bytes_mut().reserve(MAX_RETAINED_BUF + 1024);
        assert!(out.bytes_mut().capacity() > MAX_RETAINED_BUF);
        out.clear();
        assert!(out.is_empty());
        assert_eq!(out.buffered_bytes(), 0);
        assert!(out.bytes_mut().capacity() <= 64 * 1024);
        let mut got = Vec::new();
        server
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        server.read_to_end(&mut got).unwrap();
        assert_eq!(got, b"one:middle:tail:end");
    }
}
