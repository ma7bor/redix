use std::{io, net::TcpStream};

/// Data-path handle for a connected socket.
///
/// `TcpStream` always calls `recv`/`send`, whose socket-specific argument
/// handling costs about 1,000 more kernel instructions per request batch on
/// macOS than plain `read`/`write`. A `File` over the same socket uses those.
#[cfg(unix)]
pub type SocketIo = std::fs::File;
#[cfg(not(unix))]
pub type SocketIo = TcpStream;

/// Duplicate `stream` for reads and writes. Timeouts, shutdown and other socket
/// options stay shared with the original handle.
pub fn socket_io(stream: &TcpStream) -> io::Result<SocketIo> {
    let stream = stream.try_clone()?;
    #[cfg(unix)]
    let stream = SocketIo::from(std::os::fd::OwnedFd::from(stream));
    Ok(stream)
}
