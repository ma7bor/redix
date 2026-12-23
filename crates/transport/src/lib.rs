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

struct OutboundInner {
    stream: TcpStream,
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
            if (&self.0.stream).write_all(&buf).is_ok() {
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
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty() && self.shared.is_empty()
    }
    fn clear(&mut self) {
        self.bytes.clear();
        self.shared.clear();
        self.shared_bytes = 0;
        if self.bytes.capacity() > MAX_RETAINED_BUF {
            self.bytes = Vec::with_capacity(32 * 1024);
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
fn write_vectored_drain(mut out: &TcpStream, data: &mut Output) -> io::Result<()> {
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
        (&outbound.0.stream).write_all(&data.bytes)
    } else {
        write_vectored_drain(&outbound.0.stream, data)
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
        (&outbound.0.stream).write_all(&data.bytes)
    } else {
        write_vectored_drain(&outbound.0.stream, data)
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
            if output.buffered_bytes() >= MID_CHUNK_FLUSH_BYTES {
                flush_mid_chunk(outbound, output)?;
            }
            continue;
        }
        match process_slow_frame(chunk, cursor, client, p, output, proto, &outbound.0.stream)? {
            FrameAction::Next(next) => {
                cursor = next;
                if output.buffered_bytes() >= MID_CHUNK_FLUSH_BYTES {
                    flush_mid_chunk(outbound, output)?;
                }
            }
            FrameAction::Break => break,
            FrameAction::Return(step, at) => return Ok((step, at)),
        }
    }
    Ok((Step::Continue, cursor))
}

fn serve(socket: TcpStream, mut client: impl Client) -> io::Result<()> {
    socket.set_nodelay(true)?;
    let outbound = Outbound(Arc::new(OutboundInner {
        stream: socket,
        push_lock: Mutex::new(()),
        push_used: AtomicBool::new(false),
        proto: AtomicU8::new(2),
    }));
    client.attach(outbound.clone());
    const MAX_BUF: usize = 64 * 1024 * 1024;
    let mut input: Vec<u8> = Vec::new();
    let mut output = Output::new(4 * 1024);
    let mut scratch = [0u8; 32 * 1024];
    let mut p = Protocol::Resp2;
    let result = (|| -> io::Result<()> {
        loop {
            let n = (&outbound.0.stream).read(&mut scratch)?;
            if n == 0 {
                break;
            }
            let step = if input.is_empty() {
                let (step, cursor) = process_chunk(
                    &scratch[..n],
                    &mut client,
                    &mut p,
                    &mut output,
                    &outbound.0.proto,
                    &outbound,
                )?;
                if matches!(step, Step::Continue) && cursor < n {
                    let rem = n - cursor;
                    input.reserve(rem.max(32 * 1024));
                    input.extend_from_slice(&scratch[cursor..n]);
                }
                step
            } else {
                if input.len().saturating_add(n) > MAX_BUF {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "pipeline buffer limit",
                    ));
                }
                input.extend_from_slice(&scratch[..n]);
                let (step, cursor) = process_chunk(
                    &input,
                    &mut client,
                    &mut p,
                    &mut output,
                    &outbound.0.proto,
                    &outbound,
                )?;
                if matches!(step, Step::Continue) {
                    if cursor == input.len() {
                        input.clear();
                        if input.capacity() > MAX_RETAINED_BUF {
                            input = Vec::new();
                        }
                    } else if cursor > 0 {
                        input.drain(..cursor);
                    }
                }
                step
            };
            match step {
                Step::ProtocolError => {
                    let _ = write(&mut output, p, &Reply::err("ERR Protocol error"));
                    let _ = flushes(&outbound, &mut output);
                    input.clear();
                    let _ = outbound.0.stream.shutdown(Shutdown::Both);
                    return Ok(());
                }
                Step::End => {
                    flushes(&outbound, &mut output)?;
                    break;
                }
                Step::Continue => flushes(&outbound, &mut output)?,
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
