use std::{
    cell::Cell,
    io::{self, Write},
    net::{Shutdown, TcpStream},
    ops::Deref,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

/// Pause after a failed accept, so running out of file descriptors does not spin.
const ACCEPT_RETRY: Duration = Duration::from_millis(10);

/// The accepted socket, or `None` after an error the listener can outlive.
pub(crate) fn accepted(entry: io::Result<TcpStream>) -> Option<TcpStream> {
    match entry {
        Ok(socket) => Some(socket),
        Err(e) => {
            // An aborted connection has left the queue, so the next accept can run now.
            if e.kind() != io::ErrorKind::ConnectionAborted {
                thread::sleep(ACCEPT_RETRY);
            }
            None
        }
    }
}

pub(crate) struct LiveGuard(pub(crate) Arc<AtomicUsize>);

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

const PLAIN_REFUSAL: &[u8] = b"-ERR unable to spawn client thread\r\n";
/// A fatal `internal_error` alert, which TLS allows in clear text before the handshake.
const TLS_REFUSAL: &[u8] = &[21, 3, 3, 0, 2, 2, 80];

thread_local! {
    static ACCEPTING: Cell<bool> = const { Cell::new(false) };
}

/// Marks this thread as one that only accepts connections. A `Conn` dropped here never
/// reached its client thread.
pub(crate) fn mark_accept_thread() {
    ACCEPTING.set(true);
}

/// A client's socket. When its thread cannot start, the unused closure is dropped on the
/// accept thread, and that drop tells the client why. Nothing has to be disarmed on the
/// client thread, so a connection that starts pays only for this check when it closes.
pub(crate) struct Conn<const TLS: bool>(pub(crate) TcpStream);

impl<const TLS: bool> Deref for Conn<TLS> {
    type Target = TcpStream;

    fn deref(&self) -> &TcpStream {
        &self.0
    }
}

impl<const TLS: bool> Drop for Conn<TLS> {
    fn drop(&mut self) {
        if ACCEPTING.get() {
            refuse(&self.0, if TLS { TLS_REFUSAL } else { PLAIN_REFUSAL });
        }
    }
}

#[cold]
#[inline(never)]
fn refuse(mut socket: &TcpStream, reply: &[u8]) {
    // Never let a slow client hold up the accept thread.
    if socket.set_nonblocking(true).is_ok() {
        let _ = socket.write_all(reply);
        let _ = socket.shutdown(Shutdown::Write);
    }
}

#[cfg(test)]
thread_local! {
    /// Makes the next `spawn` on this thread fail.
    static FAIL_NEXT: Cell<bool> = const { Cell::new(false) };
}

pub(crate) fn spawn(
    name: String,
    task: impl FnOnce() + Send + 'static,
) -> io::Result<thread::JoinHandle<()>> {
    #[cfg(test)]
    if FAIL_NEXT.take() {
        return Err(io::ErrorKind::WouldBlock.into());
    }
    thread::Builder::new().name(name).spawn(task)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Client;
    use rr_kernel::{Args, Reply};
    use rr_resp::Protocol;
    use rustls::{
        ClientConfig, ClientConnection, RootCertStore, StreamOwned, pki_types::CertificateDer,
    };
    use std::{fs, io::Read, net::TcpListener, path::Path};

    const CERT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/test-only-cert.pem");
    const KEY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/test-only-key.pem");
    const PING_QUIT: &[u8] = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nQUIT\r\n";

    /// A client thread frees its slot just after the client sees the connection close.
    fn wait_until_idle(live: &AtomicUsize) {
        for _ in 0..500 {
            if live.load(Ordering::Acquire) == 0 {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("a client slot was never freed");
    }

    struct Echo;

    impl Client for Echo {
        fn request(&mut self, args: Args, _: &mut Protocol) -> (Reply, bool) {
            let end = args.first().is_some_and(|a| a == b"QUIT");
            (
                Reply::Array(args.into_iter().map(Reply::Bulk).collect()),
                end,
            )
        }
    }

    #[test]
    fn plain_accept_loop_recovers_from_spawn_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let max_clients = Arc::new(AtomicUsize::new(1));
        let live = Arc::new(AtomicUsize::new(0));
        let server_live = live.clone();

        let server = thread::spawn(move || {
            FAIL_NEXT.set(true);
            crate::accept_loop(
                listener.incoming().take(2),
                max_clients,
                server_live,
                |_| Echo,
            )
        });

        let mut client1 = TcpStream::connect(addr).unwrap();
        client1
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut buf = Vec::new();
        client1.read_to_end(&mut buf).unwrap();
        assert_eq!(buf, PLAIN_REFUSAL);

        let mut client2 = TcpStream::connect(addr).unwrap();
        client2
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client2.write_all(PING_QUIT).unwrap();
        let mut got = vec![0; PING_QUIT.len()];
        client2.read_exact(&mut got).unwrap();
        assert_eq!(got, PING_QUIT);

        assert!(server.join().unwrap().is_ok());
        wait_until_idle(&live);
    }

    #[test]
    fn accept_loops_outlive_accept_errors() {
        let failures = || {
            [
                io::Error::from_raw_os_error(24), // EMFILE on Linux and macOS
                io::ErrorKind::ConnectionAborted.into(),
            ]
            .into_iter()
            .map(Err)
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let live = Arc::new(AtomicUsize::new(0));
        let server_live = live.clone();
        let server = thread::spawn(move || {
            crate::accept_loop(
                failures().chain(listener.incoming().take(1)),
                Arc::new(AtomicUsize::new(1)),
                server_live,
                |_| Echo,
            )
        });
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client.write_all(PING_QUIT).unwrap();
        let mut got = vec![0; PING_QUIT.len()];
        client.read_exact(&mut got).unwrap();
        assert_eq!(got, PING_QUIT);
        assert!(server.join().unwrap().is_ok());

        let config =
            crate::tls::server_config(Path::new(CERT), Path::new(KEY), None, false).unwrap();
        let live = Arc::new(AtomicUsize::new(0));
        let result = crate::tls::accept_tls_loop(
            failures(),
            config,
            Arc::new(AtomicUsize::new(1)),
            live.clone(),
            |_| Echo,
        );
        assert!(result.is_ok());
        assert_eq!(live.load(Ordering::Acquire), 0);
    }

    #[test]
    fn tls_accept_loop_recovers_from_spawn_failure() {
        let server_cfg =
            crate::tls::server_config(Path::new(CERT), Path::new(KEY), None, false).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let max_clients = Arc::new(AtomicUsize::new(1));
        let live = Arc::new(AtomicUsize::new(0));
        let server_live = live.clone();

        let server = thread::spawn(move || {
            FAIL_NEXT.set(true);
            crate::tls::accept_tls_loop(
                listener.incoming().take(2),
                server_cfg,
                max_clients,
                server_live,
                |_| Echo,
            )
        });

        let mut client1 = TcpStream::connect(addr).unwrap();
        client1
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut buf = Vec::new();
        client1.read_to_end(&mut buf).unwrap();
        assert_eq!(buf, TLS_REFUSAL);

        let mut roots = RootCertStore::empty();
        for cert in crate::tls::pem_blocks(&fs::read(CERT).unwrap(), &["CERTIFICATE"]).unwrap() {
            roots.add(CertificateDer::from(cert)).unwrap();
        }
        let client_cfg = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let conn =
            ClientConnection::new(Arc::new(client_cfg), "localhost".try_into().unwrap()).unwrap();
        let socket = TcpStream::connect(addr).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut client2 = StreamOwned::new(conn, socket);
        client2.write_all(PING_QUIT).unwrap();
        let mut got = vec![0; PING_QUIT.len()];
        client2.read_exact(&mut got).unwrap();
        assert_eq!(got, PING_QUIT);

        assert!(server.join().unwrap().is_ok());
        wait_until_idle(&live);
    }
}
