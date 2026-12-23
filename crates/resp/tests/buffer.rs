use rr_resp::{FastFrame, SmallFrame, parse_buffer, parse_fast_get_set, parse_small_frame_into};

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

#[test]
fn fast_get_set_matches_full_parser() {
    let value64 = [b'v'; 64];
    let mut set64 = b"*3\r\n$3\r\nSET\r\n$16\r\nkey:000000000000\r\n$64\r\n".to_vec();
    set64.extend_from_slice(&value64);
    set64.extend_from_slice(b"\r\n");
    let mut frames: Vec<Vec<u8>> = vec![
        b"*2\r\n$3\r\nGET\r\n$16\r\nkey:000000000000\r\n".to_vec(),
        set64,
        b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n".to_vec(),
        b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n".to_vec(),
        b"*2\r\n$3\r\nGET\r\n$0\r\n\r\n".to_vec(),
    ];
    frames.push({
        let key = vec![b'k'; 100];
        let mut frame = b"*2\r\n$3\r\nGET\r\n$100\r\n".to_vec();
        frame.extend_from_slice(&key);
        frame.extend_from_slice(b"\r\n");
        frame
    });
    frames.push({
        let value = vec![b'v'; 100];
        let mut frame = b"*3\r\n$3\r\nSET\r\n$2\r\nkk\r\n$100\r\n".to_vec();
        frame.extend_from_slice(&value);
        frame.extend_from_slice(b"\r\n");
        frame
    });
    for (frame_index, frame) in frames.iter().enumerate() {
        for prefix in [0usize, 3] {
            let mut buf = vec![b'x'; prefix];
            buf.extend_from_slice(frame);
            let (args, full_next) = parse_buffer(&buf, prefix).unwrap().unwrap();
            let fast = parse_fast_get_set(&buf, prefix)
                .unwrap_or_else(|| panic!("canonical frame {frame_index} prefix {prefix} failed"));
            match (args.as_slice(), fast) {
                ([cmd, key], FastFrame::Get { key: k, next }) if cmd == b"GET" => {
                    assert_eq!(k, key.as_slice());
                    assert_eq!(next, full_next);
                }
                (
                    [cmd, key, value],
                    FastFrame::Set {
                        key: k,
                        value: v,
                        next,
                    },
                ) if cmd == b"SET" => {
                    assert_eq!(k, key.as_slice());
                    assert_eq!(v, value.as_slice());
                    assert_eq!(next, full_next);
                }
                other => panic!("unexpected parse result {other:?}"),
            }
            assert_eq!(full_next, prefix + frame.len());
        }
    }
    for malformed in [
        &b"*2\r\n$3\r\nGET\r\n$016\r\nkey\r\n"[..],
        b"*2\r\n$3\r\nGET\r\n$00\r\n\r\n",
        b"*2\r\n$3\r\nGET\r\n$1\r\nk\r",
        b"*2\r\n$3\r\nGET\r\n$1\r\nk\rX",
        b"*2\r\n$3\r\nGET\r\n$1x\r\nk\r\n",
        b"*4\r\n$3\r\nGET\r\n$1\r\nk\r\n",
    ] {
        let full = parse_buffer(malformed, 0);
        assert!(full.is_err() || matches!(full, Ok(None)));
        assert!(parse_fast_get_set(malformed, 0).is_none());
    }
    let del = b"*2\r\n$3\r\nDEL\r\n$1\r\nk\r\n";
    assert!(parse_buffer(del, 0).unwrap().is_some());
    assert!(parse_fast_get_set(del, 0).is_none());
    assert!(parse_fast_get_set(&frames[0], frames[0].len()).is_none());
    assert!(parse_fast_get_set(&frames[0][..frames[0].len() - 1], 0).is_none());
}
