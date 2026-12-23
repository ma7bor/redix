//! Minimal blocking RESP client used for monitoring and failover actions.
use rr_kernel::Reply;
use std::{
    io::{BufRead, BufReader},
    net::{SocketAddr, TcpStream},
    time::Duration,
};

type Result<T> = std::result::Result<T, String>;

pub struct RespConn {
    stream: TcpStream,
    reader: BufReader<TcpStream>,
}
impl RespConn {
    pub fn connect(host: &str, port: u16, timeout_ms: u64) -> Result<Self> {
        let addr: SocketAddr = format!("{host}:{port}")
            .parse()
            .map_err(|_| "invalid address".to_string())?;
        let stream = TcpStream::connect_timeout(&addr, Duration::from_millis(timeout_ms.max(50)))
            .map_err(|e| e.to_string())?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(Duration::from_millis(timeout_ms.max(50))));
        let _ = stream.set_write_timeout(Some(Duration::from_millis(timeout_ms.max(50))));
        let reader = BufReader::new(stream.try_clone().map_err(|e| e.to_string())?);
        Ok(Self { stream, reader })
    }
    pub fn command(&mut self, parts: &[&[u8]]) -> Result<Reply> {
        let req = Reply::Array(parts.iter().map(|p| Reply::Bulk(p.to_vec())).collect());
        rr_resp::send(&mut self.stream, rr_resp::Protocol::Resp2, &req)
            .map_err(|e| e.to_string())?;
        read_reply(&mut self.reader)
    }
    pub fn read_one(&mut self) -> Result<Reply> {
        read_reply(&mut self.reader)
    }
    pub fn subscribe(&mut self, channel: &[u8]) -> Result<()> {
        let req = Reply::Array(vec![
            Reply::Bulk(b"SUBSCRIBE".to_vec()),
            Reply::Bulk(channel.to_vec()),
        ]);
        rr_resp::send(&mut self.stream, rr_resp::Protocol::Resp2, &req)
            .map_err(|e| e.to_string())?;
        let _ = read_reply(&mut self.reader)?;
        Ok(())
    }
}

fn line(r: &mut impl BufRead) -> Result<Vec<u8>> {
    let mut v = Vec::new();
    let n = r.read_until(b'\n', &mut v).map_err(|e| e.to_string())?;
    if n == 0 {
        return Err("unexpected eof".into());
    }
    while v.last().is_some_and(|b| *b == b'\n' || *b == b'\r') {
        v.pop();
    }
    Ok(v)
}

pub fn read_reply(r: &mut impl BufRead) -> Result<Reply> {
    let l = line(r)?;
    if l.is_empty() {
        return Err("empty reply".into());
    }
    let tag = l[0];
    let body = &l[1..];
    match tag {
        b'+' => Ok(Reply::Simple(String::from_utf8_lossy(body).to_string())),
        b'-' => Ok(Reply::Error(String::from_utf8_lossy(body).to_string())),
        b':' => body
            .iter()
            .map(|b| *b as char)
            .collect::<String>()
            .parse::<i64>()
            .map(Reply::Int)
            .map_err(|_| "invalid integer".into()),
        b'_' => Ok(Reply::Null),
        b'$' => {
            let n: i64 = String::from_utf8_lossy(body)
                .parse()
                .map_err(|_| "invalid bulk length".to_string())?;
            if n < 0 {
                return Ok(Reply::Null);
            }
            let mut buf = vec![0u8; n as usize];
            r.read_exact(&mut buf).map_err(|e| e.to_string())?;
            let mut crlf = [0u8; 2];
            let _ = r.read_exact(&mut crlf);
            Ok(Reply::Bulk(buf))
        }
        b'*' | b'~' | b'>' => {
            let n: i64 = String::from_utf8_lossy(body)
                .parse()
                .map_err(|_| "invalid array length".to_string())?;
            if n < 0 {
                return Ok(Reply::Null);
            }
            let mut out = Vec::with_capacity(n as usize);
            for _ in 0..n {
                out.push(read_reply(r)?);
            }
            Ok(if tag == b'~' {
                Reply::Set(out)
            } else if tag == b'>' {
                Reply::Push(out)
            } else {
                Reply::Array(out)
            })
        }
        b'%' => {
            let n: i64 = String::from_utf8_lossy(body)
                .parse()
                .map_err(|_| "invalid map length".to_string())?;
            let mut out = Vec::new();
            for _ in 0..n.max(0) * 2 {
                out.push(read_reply(r)?);
            }
            Ok(Reply::Map(out))
        }
        b',' => String::from_utf8_lossy(body)
            .parse::<f64>()
            .map(Reply::Double)
            .map_err(|_| "invalid double".into()),
        b'#' => Ok(Reply::Bool(body == b"t")),
        _ => Err("invalid RESP reply".into()),
    }
}
