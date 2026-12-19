use rr_resp::{SmallFrame, parse_buffer, parse_small_frame_into};

#[test]
fn parses_fragmented_and_pipelined_commands() {
    let first = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";
    let second = b"*1\r\n$4\r\nPING\r\n";
    let mut buffer = Vec::new();
    assert!(parse_buffer(&buffer, 0).unwrap().is_none());
    for chunk in first.chunks(5) {
        buffer.extend_from_slice(chunk);
        if buffer.len() < first.len() {
            assert!(parse_buffer(&buffer, 0).unwrap().is_none());
        }
    }
    let (args, cursor) = parse_buffer(&buffer, 0).unwrap().unwrap();
    assert_eq!(args, vec![b"GET".to_vec(), b"foo".to_vec()]);
    assert_eq!(cursor, first.len());
    buffer.extend_from_slice(second);
    let (args, cursor2) = parse_buffer(&buffer, cursor).unwrap().unwrap();
    assert_eq!(args, vec![b"PING".to_vec()]);
    assert_eq!(cursor2, buffer.len());
}

#[test]
fn parses_inline_and_rejects_bad_frames() {
    let mut buffer = b"PING hello\r\n".to_vec();
    let (args, cursor) = parse_buffer(&buffer, 0).unwrap().unwrap();
    assert_eq!(args, vec![b"PING".to_vec(), b"hello".to_vec()]);
    assert_eq!(cursor, buffer.len());
    buffer.clear();
    buffer.extend_from_slice(b"*1\r\n:5\r\n");
    assert!(parse_buffer(&buffer, 0).is_err());
    buffer.clear();
    buffer.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nfooXX");
    assert!(parse_buffer(&buffer, 0).is_err());
}

#[test]
fn small_frame_fast_path_covers_common_bulk_arrays() {
    let get = b"*2\r\n$3\r\nGET\r\n$16\r\nkey:000000000000\r\n";
    let mut frame = SmallFrame::empty();
    assert!(parse_small_frame_into(&mut frame, get, 0).is_some());
    assert_eq!(frame.len(), 2);
    assert_eq!(frame.args(), &[&b"GET"[..], &b"key:000000000000"[..]]);
    assert_eq!(frame.next(), get.len());

    let set = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n";
    assert!(parse_small_frame_into(&mut frame, set, 0).is_some());
    assert_eq!(frame.len(), 3);
    assert_eq!(frame.args(), &[&b"SET"[..], &b"k"[..], &b""[..]]);
    assert_eq!(frame.next(), set.len());

    // Unusual or incomplete forms fall back to the full parser without
    // affecting the owned parse result.
    for odd in [
        &b"*2\n$3\r\nGET\r\n$1\r\nk\r\n"[..],
        b"*4\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n",
        b"PING hello\r\n",
    ] {
        assert!(parse_small_frame_into(&mut frame, odd, 0).is_none());
        assert!(parse_buffer(odd, 0).unwrap().is_some());
    }
    let malformed = b"*2\r\n$03\r\nGET\r\n";
    assert!(parse_small_frame_into(&mut frame, malformed, 0).is_none());
    assert!(parse_buffer(malformed, 0).is_err());
    assert!(parse_small_frame_into(&mut frame, get, get.len()).is_none());
    assert!(parse_buffer(get, get.len()).unwrap().is_none());
}
