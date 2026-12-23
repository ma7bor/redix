use rr_kernel::Reply;
use rr_resp::{Protocol, write};

fn encoded(protocol: Protocol, reply: &Reply) -> Vec<u8> {
    let mut out = Vec::new();
    write(&mut out, protocol, reply).unwrap();
    out
}

#[test]
fn writes_common_replies_without_formatting_path() {
    assert_eq!(encoded(Protocol::Resp2, &Reply::Status("OK")), b"+OK\r\n");
    assert_eq!(
        encoded(Protocol::Resp2, &Reply::Error("ERR bad\r\nline".into())),
        b"-ERR bad  line\r\n"
    );
    assert_eq!(encoded(Protocol::Resp2, &Reply::Int(0)), b":0\r\n");
    assert_eq!(encoded(Protocol::Resp2, &Reply::Int(-123)), b":-123\r\n");
    assert_eq!(
        encoded(Protocol::Resp2, &Reply::Int(i64::MIN)),
        b":-9223372036854775808\r\n"
    );
    assert_eq!(
        encoded(Protocol::Resp2, &Reply::Int(i64::MAX)),
        b":9223372036854775807\r\n"
    );
    assert_eq!(
        encoded(Protocol::Resp2, &Reply::Bulk(b"abc".to_vec())),
        b"$3\r\nabc\r\n"
    );
    assert_eq!(
        encoded(Protocol::Resp2, &Reply::Bulk(vec![])),
        b"$0\r\n\r\n"
    );
    assert_eq!(encoded(Protocol::Resp2, &Reply::Null), b"$-1\r\n");
    assert_eq!(encoded(Protocol::Resp3, &Reply::Null), b"_\r\n");
    assert_eq!(
        encoded(
            Protocol::Resp2,
            &Reply::Multi(vec![Reply::Status("OK"), Reply::Int(2)])
        ),
        b"+OK\r\n:2\r\n"
    );
}

#[test]
fn send_reaches_the_writer_in_one_piece() {
    struct Pieces(Vec<Vec<u8>>);
    impl std::io::Write for Pieces {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.push(b.to_vec());
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut out = Pieces(vec![]);
    let frame = Reply::Array(vec![Reply::Bulk(b"SET".to_vec()), Reply::Int(-7)]);
    rr_resp::send(&mut out, Protocol::Resp2, &frame).unwrap();
    assert_eq!(out.0, [b"*2\r\n$3\r\nSET\r\n:-7\r\n".to_vec()]);
}

#[test]
fn bulk_headers_are_exact_at_every_length() {
    let edges = (0..8).flat_map(|p| [10usize.pow(p) - 1, 10usize.pow(p)]);
    for len in edges.chain([64, 1024, 16_384, 1_048_576]) {
        let mut out = Vec::new();
        rr_resp::write_bulk_header(&mut out, len);
        assert_eq!(out, format!("${len}\r\n").as_bytes());
    }
}
