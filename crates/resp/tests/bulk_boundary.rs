use rr_resp::{write_bulk, write_bulk_header};

#[test]
fn inline_and_shared_headers_match_the_wire_at_decimal_boundaries() {
    for n in [
        0,
        1,
        9,
        10,
        63,
        64,
        65,
        99,
        100,
        999,
        1000,
        1001,
        9999,
        10000,
        16383,
        16384,
        16385,
        18000,
        1 << 20,
    ] {
        let bytes: Vec<_> = (0..n).map(|i| i as u8).collect();
        let mut expected = format!("+OK\r\n${n}\r\n").into_bytes();
        let mut shared = b"+OK\r\n".to_vec();
        write_bulk_header(&mut shared, n);
        assert_eq!(shared, expected);
        expected.extend_from_slice(&bytes);
        expected.extend_from_slice(b"\r\n");
        let mut inline = b"+OK\r\n".to_vec();
        write_bulk(&mut inline, &bytes);
        assert!(inline == expected, "wrong inline framing for {n} bytes");
    }
}
