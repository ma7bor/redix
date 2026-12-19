use rr_replication::Feed;
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

fn recv_exact(socket: &mut TcpStream, n: usize) -> Vec<u8> {
    let mut buf = vec![0; n];
    socket.read_exact(&mut buf).unwrap();
    buf
}

fn connect(feed: &Feed) -> (TcpStream, u64, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (sub, replid, offset) = feed.subscribe_full();
    let handle = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        let _ = sub.stream_full(socket, &replid, offset, b"img");
    });
    let mut socket = TcpStream::connect(addr).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let header = format!("+FULLRESYNC {} {}\r\n$3\r\nimg", feed.replid(), offset);
    assert_eq!(recv_exact(&mut socket, header.len()), header.as_bytes());
    (socket, offset, handle)
}

fn send_ack(socket: &mut TcpStream, offset: u64, aof: Option<u64>) {
    let mut frame = format!("*{}", if aof.is_some() { 5 } else { 3 });
    frame.push_str("\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n");
    frame.push_str(&format!("${}\r\n{}\r\n", offset.to_string().len(), offset));
    if let Some(aof) = aof {
        frame.push_str("$4\r\nFACK\r\n");
        frame.push_str(&format!("${}\r\n{}\r\n", aof.to_string().len(), aof));
    }
    socket.write_all(frame.as_bytes()).unwrap();
}

fn wait_for(mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }
    panic!("condition not met before deadline");
}

#[test]
fn separate_replication_and_aof_ack_histories() {
    let feed = Feed::start().unwrap();
    let (mut socket, offset, handle) = connect(&feed);
    assert_eq!(offset, 0);
    assert_eq!(feed.count_acks_at(0, false), 1);
    assert_eq!(feed.count_acks_at(0, true), 1);
    assert_eq!(feed.count_acks_at(1, false), 0);
    assert_eq!(feed.count_acks_at(1, true), 0);

    feed.publish(b"12345".to_vec());
    assert_eq!(recv_exact(&mut socket, 5), b"12345");
    assert_eq!(feed.offset(), 5);
    assert_eq!(feed.count_acks_at(5, false), 0);
    assert_eq!(feed.count_acks_at(5, true), 0);

    let started = Instant::now();
    assert_eq!(
        feed.wait_acks(5, 1, Some(Duration::from_millis(30)), false),
        0
    );
    assert!(started.elapsed() >= Duration::from_millis(15));
    let started = Instant::now();
    assert_eq!(
        feed.wait_acks(5, 1, Some(Duration::from_millis(30)), true),
        0
    );
    assert!(started.elapsed() >= Duration::from_millis(15));
    assert_eq!(feed.wait_acks(5, 1, Some(Duration::ZERO), false), 0);

    let (tx, rx) = mpsc::channel();
    let waiting = feed.clone();
    let waiter = thread::spawn(move || {
        tx.send(waiting.wait_acks(5, 1, None, false)).unwrap();
    });
    thread::sleep(Duration::from_millis(30));
    assert!(rx.try_recv().is_err());
    send_ack(&mut socket, 5, None);
    wait_for(|| feed.count_acks_at(5, false) == 1);
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 1);
    waiter.join().unwrap();
    assert_eq!(feed.count_acks_at(5, true), 0);

    send_ack(&mut socket, 5, Some(5));
    wait_for(|| feed.count_acks_at(5, true) == 1);
    assert_eq!(feed.wait_acks(5, 1, Some(Duration::ZERO), true), 1);

    let before = feed.offset();
    assert!(feed.request_ack());
    let getack = b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n";
    assert_eq!(recv_exact(&mut socket, getack.len()), getack);
    assert_eq!(feed.offset(), before + getack.len() as u64);

    drop(socket);
    wait_for(|| feed.count_acks_at(5, false) == 0);
    handle.join().unwrap();
}
