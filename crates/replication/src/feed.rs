//! Consistent snapshots followed by a bounded replication stream with offsets.
use rr_kernel::{SocketIo, socket_io, wait_until};
use std::{
    collections::{BTreeMap, VecDeque},
    io::{self, BufRead, BufReader, Read, Write},
    net::{Shutdown, TcpStream},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
type Block = Arc<[u8]>;
const BACKLOG_LIMIT: usize = 64 << 20;
struct ReplicaAck {
    offset: std::sync::atomic::AtomicU64,
    aof: std::sync::atomic::AtomicU64,
}
struct State {
    replid: String,
    offset: u64,
    backlog: VecDeque<Block>,
    backlog_bytes: usize,
    backlog_head_offset: usize,
    next_replica: u64,
    peers: BTreeMap<u64, std::net::SocketAddr>,
    subscribers: BTreeMap<u64, SyncSender<Block>>,
    replicas: BTreeMap<u64, Arc<ReplicaAck>>,
}
#[derive(Clone)]
pub struct Feed {
    state: Arc<(Mutex<State>, Condvar)>,
    active: Arc<AtomicBool>,
}
pub struct Subscription {
    feed: Feed,
    id: u64,
    rx: Receiver<Block>,
}
const GETACK: &[u8] = b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n";
fn hex_replid() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{nanos:040x}")
}
impl Feed {
    pub fn start() -> io::Result<Self> {
        let state = State {
            replid: hex_replid(),
            offset: 0,
            backlog: VecDeque::new(),
            backlog_bytes: 0,
            backlog_head_offset: 0,
            next_replica: 0,
            peers: BTreeMap::new(),
            subscribers: BTreeMap::new(),
            replicas: BTreeMap::new(),
        };
        Ok(Self {
            state: Arc::new((Mutex::new(state), Condvar::new())),
            active: Arc::new(AtomicBool::new(false)),
        })
    }
    pub fn active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }
    pub fn replid(&self) -> String {
        self.state.0.lock().unwrap().replid.clone()
    }
    pub fn offset(&self) -> u64 {
        self.state.0.lock().unwrap().offset
    }
    pub fn subscribe_full(&self) -> (Subscription, String, u64) {
        let mut g = self.state.0.lock().unwrap();
        let id = g.next_replica;
        g.next_replica += 1;
        let replid = g.replid.clone();
        let offset = g.offset;
        let (tx, rx) = mpsc::sync_channel::<Block>(128);
        g.subscribers.insert(id, tx);
        g.replicas.insert(
            id,
            Arc::new(ReplicaAck {
                offset: std::sync::atomic::AtomicU64::new(offset),
                aof: std::sync::atomic::AtomicU64::new(0),
            }),
        );
        self.active.store(true, Ordering::Release);
        drop(g);
        self.state.1.notify_all();
        let sub = Subscription {
            feed: self.clone(),
            id,
            rx,
        };
        (sub, replid, offset)
    }
    pub fn subscribe_from(&self, replid: &str, offset: u64) -> Option<(Subscription, Vec<u8>)> {
        let mut g = self.state.0.lock().unwrap();
        if g.replid != replid || offset > g.offset {
            return None;
        }
        let backlog_start = g.offset - g.backlog_bytes as u64;
        if offset < backlog_start {
            return None;
        }
        let skip = (offset - backlog_start) as usize;
        let missed = read_backlog(&g, skip, (g.offset - offset) as usize);
        let id = g.next_replica;
        g.next_replica += 1;
        let (tx, rx) = mpsc::sync_channel::<Block>(128);
        g.subscribers.insert(id, tx);
        g.replicas.insert(
            id,
            Arc::new(ReplicaAck {
                offset: std::sync::atomic::AtomicU64::new(offset),
                aof: std::sync::atomic::AtomicU64::new(0),
            }),
        );
        self.active.store(true, Ordering::Release);
        drop(g);
        self.state.1.notify_all();
        let sub = Subscription {
            feed: self.clone(),
            id,
            rx,
        };
        Some((sub, missed))
    }
    pub fn publish(&self, frame: impl Into<Arc<[u8]>>) {
        let block: Block = frame.into();
        let mut g = self.state.0.lock().unwrap();
        push_backlog(&mut g, block.clone(), BACKLOG_LIMIT);
        let mut dead = vec![];
        for (&id, tx) in &g.subscribers {
            match tx.try_send(block.clone()) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => dead.push(id),
            }
        }
        for id in dead {
            g.subscribers.remove(&id);
            g.replicas.remove(&id);
        }
        drop(g);
        self.state.1.notify_all();
    }
    pub fn ack(&self, id: u64, offset: u64, aof: Option<u64>) {
        let g = self.state.0.lock().unwrap();
        if let Some(replica) = g.replicas.get(&id) {
            replica.offset.fetch_max(offset, Ordering::AcqRel);
            if let Some(aof) = aof {
                replica.aof.fetch_max(aof, Ordering::AcqRel);
            }
        }
        drop(g);
        self.state.1.notify_all();
    }
    pub fn request_ack(&self) -> bool {
        let has_subscriber = !self.state.0.lock().unwrap().subscribers.is_empty();
        if !has_subscriber {
            return false;
        }
        self.publish(Arc::<[u8]>::from(GETACK));
        true
    }
    fn count_acks(state: &State, target: u64, aof: bool) -> usize {
        state
            .replicas
            .values()
            .filter(|replica| {
                let ack = if aof { &replica.aof } else { &replica.offset };
                ack.load(Ordering::Acquire) >= target
            })
            .count()
    }
    pub fn count_acks_at(&self, target: u64, aof: bool) -> usize {
        let state = self.state.0.lock().unwrap();
        Self::count_acks(&state, target, aof)
    }
    fn disconnect(&self, id: u64) {
        let mut g = self.state.0.lock().unwrap();
        g.subscribers.remove(&id);
        g.replicas.remove(&id);
        drop(g);
        self.state.1.notify_all();
    }
    pub fn wait_acks(
        &self,
        target: u64,
        required: usize,
        timeout: Option<Duration>,
        aof: bool,
    ) -> usize {
        let state = wait_until(&self.state.0, &self.state.1, timeout, |state| {
            Self::count_acks(state, target, aof) >= required
        });
        Self::count_acks(&state, target, aof)
    }
    pub fn peer_offset(&self, peer: std::net::SocketAddr) -> Option<u64> {
        let state = self.state.0.lock().unwrap();
        let (id, _) = state.peers.iter().find(|(_, p)| **p == peer)?;
        state
            .replicas
            .get(id)
            .map(|ack| ack.offset.load(Ordering::Acquire))
    }
    pub fn replicas_acked(&self) -> usize {
        self.count_acks_at(self.offset(), false)
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        self.feed.state.0.lock().unwrap().peers.remove(&self.id);
        self.feed.disconnect(self.id);
    }
}
impl Subscription {
    pub fn stream_full(
        self,
        mut socket: TcpStream,
        replid: &str,
        offset: u64,
        image: &[u8],
    ) -> io::Result<()> {
        let head = format!("+FULLRESYNC {replid} {offset}\r\n${}\r\n", image.len());
        socket.write_all(head.as_bytes())?;
        socket.write_all(image)?;
        self.stream_tail(socket)
    }
    pub fn stream_partial(self, mut socket: TcpStream, missed: &[u8]) -> io::Result<()> {
        socket.write_all(format!("+CONTINUE {}\r\n", self.feed.replid()).as_bytes())?;
        if !missed.is_empty() {
            socket.write_all(missed)?;
        }
        self.stream_tail(socket)
    }
    fn stream_tail(self, socket: TcpStream) -> io::Result<()> {
        self.feed
            .state
            .0
            .lock()
            .unwrap()
            .peers
            .insert(self.id, socket.peer_addr()?);
        socket.set_read_timeout(None)?;
        let reader = socket_io(&socket)?;
        let mut out = socket_io(&socket)?;
        let disconnected = Arc::new(AtomicBool::new(false));
        let closed = disconnected.clone();
        let feed = self.feed.clone();
        let id = self.id;
        thread::Builder::new()
            .name("replica-acks".into())
            .spawn(move || {
                let mut buf = BufReader::new(reader);
                while let Ok(Some(a)) = rr_resp::read(&mut buf) {
                    if a.len() >= 3
                        && a[0].eq_ignore_ascii_case(b"replconf")
                        && a[1].eq_ignore_ascii_case(b"ack")
                    {
                        if let Ok(s) = std::str::from_utf8(&a[2])
                            && let Ok(off) = s.parse::<u64>()
                        {
                            let aof = if a.len() >= 5 && a[3].eq_ignore_ascii_case(b"fack") {
                                std::str::from_utf8(&a[4])
                                    .ok()
                                    .and_then(|s| s.parse::<u64>().ok())
                            } else {
                                None
                            };
                            feed.ack(id, off, aof);
                        }
                    } else {
                        break;
                    }
                }
                closed.store(true, Ordering::Release);
            })?;
        let result = (|| {
            while !disconnected.load(Ordering::Acquire) {
                match self.rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(bytes) => {
                        out.write_all(&bytes)?;
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
            Ok(())
        })();
        let _ = socket.shutdown(Shutdown::Both);
        result
    }
}
pub fn connect(port: u16) -> io::Result<(Vec<u8>, Upstream)> {
    connect_addr("127.0.0.1", port)
}
pub fn connect_addr(host: &str, port: u16) -> io::Result<(Vec<u8>, Upstream)> {
    connect_addr_port(host, port, 0)
}
pub fn connect_addr_port(
    host: &str,
    port: u16,
    listener_port: u16,
) -> io::Result<(Vec<u8>, Upstream)> {
    let socket = TcpStream::connect((host, port))?;
    socket.set_read_timeout(Some(Duration::from_secs(30)))?;
    socket.set_write_timeout(Some(Duration::from_secs(10)))?;
    let mut r = BufReader::new(socket_io(&socket)?);
    if listener_port != 0 {
        let p = listener_port.to_string();
        let hello = format!(
            "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n${}\r\n{}\r\n",
            p.len(),
            p
        );
        r.get_mut().write_all(hello.as_bytes())?;
        let mut line = String::new();
        while line.is_empty() || line == "\n" || line == "\r\n" {
            line.clear();
            if (&mut r).take(128).read_line(&mut line)? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid replication handshake",
                ));
            }
        }
        if !line.starts_with('+') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid replication handshake",
            ));
        }
    }
    r.get_mut()
        .write_all(b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n")?;
    let mut r = r;
    let mut h = String::new();
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid full sync");
    while h.is_empty() || h == "\n" || h == "\r\n" {
        h.clear();
        if (&mut r).take(128).read_line(&mut h)? == 0 {
            return Err(invalid());
        }
    }
    if !h.starts_with("+FULLRESYNC ") || !h.ends_with("\r\n") {
        return Err(invalid());
    }
    let offset = h
        .split_whitespace()
        .nth(2)
        .and_then(|x| x.parse().ok())
        .ok_or_else(invalid)?;
    loop {
        h.clear();
        if (&mut r).take(32).read_line(&mut h)? == 0 {
            return Err(invalid());
        }
        if h != "\n" && h != "\r\n" {
            break;
        }
    }
    let len = h
        .trim_end()
        .strip_prefix('$')
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&x| x <= 512 << 20)
        .ok_or_else(invalid)?;
    let mut image = Vec::new();
    (&mut r).take(len as u64).read_to_end(&mut image)?;
    if image.len() != len {
        return Err(invalid());
    }
    Ok((image, Upstream { input: r, offset }))
}
pub struct Upstream {
    input: BufReader<SocketIo>,
    offset: u64,
}
impl Upstream {
    pub fn offset(&self) -> u64 {
        self.offset
    }
    pub fn consume(
        &mut self,
        mut apply: impl FnMut(Vec<rr_kernel::Args>) -> io::Result<()>,
    ) -> io::Result<()> {
        self.consume_with_offset(&mut apply, |_| {})
    }
    pub fn consume_with_offset(
        &mut self,
        mut apply: impl FnMut(Vec<rr_kernel::Args>) -> io::Result<()>,
        mut progress: impl FnMut(u64),
    ) -> io::Result<()> {
        let mut db = 0;
        let mut pending = None::<Vec<rr_kernel::Args>>;
        let mut buffered = 0;
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid primary stream");
        loop {
            let mut reader = (&mut self.input).take(u64::MAX);
            let a = rr_resp::read(&mut reader)?.ok_or(io::ErrorKind::UnexpectedEof)?;
            let consumed = u64::MAX - reader.limit();
            let name = a.first().ok_or_else(invalid)?.to_ascii_uppercase();
            let mut request = false;
            match name.as_slice() {
                b"PING" => {}
                b"REPLCONF" if a.len() == 3 && a[1].eq_ignore_ascii_case(b"GETACK") => {
                    request = true;
                }
                b"MULTI" if pending.is_none() => {
                    pending = Some(vec![select(db)]);
                    buffered = 0;
                }
                b"EXEC" => apply(pending.take().ok_or_else(invalid)?)?,
                b"MULTI" | b"EVAL" | b"EVALSHA" => return Err(invalid()),
                _ => {
                    if name == b"SELECT" {
                        db = a
                            .get(1)
                            .and_then(|n| rr_kernel::integer(n))
                            .filter(|x| (0..16).contains(x))
                            .ok_or_else(invalid)?;
                    }
                    if let Some(q) = &mut pending {
                        buffered += consumed;
                        if buffered > 512 << 20 || q.len() > 1_000_000 {
                            return Err(invalid());
                        }
                        q.push(a);
                    } else if name != b"SELECT" {
                        apply(vec![select(db), a])?;
                    }
                }
            }
            self.offset = self.offset.checked_add(consumed).ok_or_else(invalid)?;
            if pending.is_none() {
                progress(self.offset);
                let n = self.offset.to_string();
                // One write per ACK: formatting straight into the socket sends
                // every fragment of the frame separately.
                let ack = format!(
                    "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n",
                    n.len(),
                    n
                );
                self.input.get_mut().write_all(ack.as_bytes())?;
                let _ = request;
            }
        }
    }
}
fn push_backlog(g: &mut State, block: Block, limit: usize) {
    g.offset = g.offset.saturating_add(block.len() as u64);
    if block.is_empty() || limit == 0 {
        return;
    }
    if block.len() >= limit {
        g.backlog.clear();
        g.backlog_head_offset = block.len() - limit;
        g.backlog_bytes = limit;
        g.backlog.push_back(block);
        return;
    }
    g.backlog_bytes += block.len();
    g.backlog.push_back(block);
    while g.backlog_bytes > limit {
        let excess = g.backlog_bytes - limit;
        let front_rem = g.backlog[0].len() - g.backlog_head_offset;
        if excess >= front_rem {
            g.backlog.pop_front();
            g.backlog_bytes -= front_rem;
            g.backlog_head_offset = 0;
        } else {
            g.backlog_head_offset += excess;
            g.backlog_bytes -= excess;
        }
    }
}
fn read_backlog(g: &State, mut skip: usize, len: usize) -> Vec<u8> {
    let mut missed = Vec::with_capacity(len);
    for (idx, blk) in g.backlog.iter().enumerate() {
        let base = if idx == 0 { g.backlog_head_offset } else { 0 };
        let avail = blk.len() - base;
        if skip >= avail {
            skip -= avail;
            continue;
        }
        missed.extend_from_slice(&blk[base + skip..]);
        skip = 0;
    }
    missed
}
fn select(db: i64) -> rr_kernel::Args {
    vec![b"SELECT".to_vec(), db.to_string().into_bytes()]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_state() -> State {
        State {
            replid: "test".into(),
            offset: 0,
            backlog: VecDeque::new(),
            backlog_bytes: 0,
            backlog_head_offset: 0,
            next_replica: 0,
            peers: BTreeMap::new(),
            subscribers: BTreeMap::new(),
            replicas: BTreeMap::new(),
        }
    }

    #[test]
    fn block_backlog_eviction_and_partial_resync_offsets() {
        let mut s = empty_state();
        push_backlog(&mut s, Arc::from(&b"abcd"[..]), 10);
        push_backlog(&mut s, Arc::from(&b"efgh"[..]), 10);
        push_backlog(&mut s, Arc::from(&b"ijkl"[..]), 10);
        // Retained window is [2, 12): "cdefghijkl".
        assert_eq!(s.offset, 12);
        assert_eq!(s.backlog_bytes, 10);
        assert_eq!(s.backlog_head_offset, 2);
        assert_eq!(read_backlog(&s, 0, 10), b"cdefghijkl");
        assert_eq!(read_backlog(&s, 3, 7), b"fghijkl");
        assert_eq!(read_backlog(&s, 6, 4), b"ijkl");
        // Whole-block eviction across head.
        push_backlog(&mut s, Arc::from(&b"mnop"[..]), 10);
        // Retained window is [6, 16): "ghijklmnop".
        assert_eq!(s.backlog_bytes, 10);
        assert_eq!(read_backlog(&s, 0, 10), b"ghijklmnop");
        // Single block larger than limit trims head offset directly.
        push_backlog(&mut s, Arc::from(&b"0123456789ABCDEF"[..]), 10);
        assert_eq!(s.backlog.len(), 1);
        assert_eq!(s.backlog_bytes, 10);
        assert_eq!(read_backlog(&s, 0, 10), b"6789ABCDEF");
    }
}
