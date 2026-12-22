use rr_persistence::FileJournal;
use std::{
    path::PathBuf,
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};

fn temp_path(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("journal-sync");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{name}-{}.aof", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

#[test]
fn durable_prefix_and_concurrent_submitters() {
    let path = temp_path("prefix");
    let journal = Arc::new(FileJournal::open_aof(&path, |_| Ok(())).unwrap());
    let submission = journal
        .submit_raw(b"*1\r\n$4\r\nPING\r\n".to_vec())
        .unwrap();
    assert_eq!(submission.sequence, 1);
    submission.ack.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(journal.durable(1));
    assert!(!journal.durable(2));
    let started = Instant::now();
    assert!(!journal.wait_durable(2, Some(Duration::from_millis(30))));
    assert!(started.elapsed() >= Duration::from_millis(15));
    assert!(!journal.wait_durable(2, Some(Duration::ZERO)));

    let submissions: Vec<_> = (0..32)
        .map(|i| {
            let journal = journal.clone();
            std::thread::spawn(move || {
                let submission = journal
                    .submit_raw(format!("*2\r\n$4\r\nPING\r\n${}\r\n{}\r\n", i, i).into_bytes())
                    .unwrap();
                submission.ack.recv_timeout(Duration::from_secs(2)).unwrap();
                submission.sequence
            })
        })
        .collect();
    let mut sequences: Vec<u64> = submissions
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect();
    sequences.sort_unstable();
    assert_eq!(sequences, (2..=33).collect::<Vec<_>>());
    assert!(journal.wait_durable(33, Some(Duration::from_secs(2))));
    assert_eq!(journal.written(), 33);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn stalled_and_failed_sync_never_report_durable() {
    let path = temp_path("stall");
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let release = gate.clone();
    let journal = FileJournal::open_aof_with_sync(
        &path,
        |_| Ok(()),
        move |file| {
            let (lock, cv) = &*release;
            let mut open = lock.lock().unwrap();
            while !*open {
                open = cv.wait(open).unwrap();
            }
            file.sync_data()
        },
    )
    .unwrap();
    let submission = journal.submit_raw(b"stalled".to_vec()).unwrap();
    assert!(!journal.durable(submission.sequence));
    let started = Instant::now();
    assert!(!journal.wait_durable(submission.sequence, Some(Duration::from_millis(30))));
    assert!(started.elapsed() >= Duration::from_millis(15));
    assert!(submission.ack.try_recv().is_err());
    {
        let (lock, cv) = &*gate;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
    assert!(journal.wait_durable(submission.sequence, Some(Duration::from_secs(2))));
    submission.ack.recv_timeout(Duration::from_secs(2)).unwrap();
    drop(journal);
    let _ = std::fs::remove_file(&path);

    let path = temp_path("fail");
    let journal = FileJournal::open_aof_with_sync(
        &path,
        |_| Ok(()),
        |_| Err(std::io::Error::other("injected sync failure")),
    )
    .unwrap();
    let submission = journal.submit_raw(b"failed".to_vec()).unwrap();
    assert!(submission.ack.recv_timeout(Duration::from_secs(2)).is_err());
    let started = Instant::now();
    assert!(!journal.wait_durable(submission.sequence, Some(Duration::from_secs(2))));
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(!journal.durable(submission.sequence));
    assert!(journal.failed());
    assert!(journal.submit_raw(b"after".to_vec()).is_err());
    let _ = std::fs::remove_file(&path);
}

#[test]
fn dropping_writer_drains_accepted_records_and_unlocks_file() {
    let path = temp_path("immediate-reopen");
    for n in 0..16 {
        let mut count = 0;
        let log = FileJournal::open_aof(&path, |_| {
            count += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(count, n);
        let submitted = log
            .submit_raw(b"*2\r\n$4\r\nINCR\r\n$1\r\nx\r\n".to_vec())
            .unwrap();
        drop(log);
        submitted
            .ack
            .try_recv()
            .expect("drop must drain the writer");
    }
    std::fs::remove_file(path).unwrap();
}
