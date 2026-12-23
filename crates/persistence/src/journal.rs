use crate::Prefix;
use rr_kernel::{LogSequence, wait_until};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs::OpenOptions,
    io::{self, Read, Seek, Write},
    path::Path,
    sync::{
        Arc, Condvar, Mutex,
        mpsc::{Receiver, SyncSender, sync_channel},
    },
    thread,
    time::Duration,
};
type Record = (Arc<[u8]>, u64, SyncSender<()>);
struct Progress {
    prefix: Prefix,
    failed: bool,
}
struct Shared {
    progress: Mutex<Progress>,
    cv: Condvar,
}
pub struct Submission {
    pub ack: Receiver<()>,
    pub sequence: u64,
}
struct Writer(Option<thread::JoinHandle<()>>);
impl Drop for Writer {
    fn drop(&mut self) {
        if let Some(worker) = self.0.take() {
            let _ = worker.join();
        }
    }
}
pub struct Journal {
    // Field drop order matters. Close the queue before joining, so all accepted
    // records drain and the exclusive file lock is released before reopen.
    tx: SyncSender<Record>,
    _writer: Writer,
    shared: Arc<Shared>,
    next: Mutex<u64>,
}
const LIMIT: usize = 256 << 20;
fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid or incomplete journal record",
    )
}
fn durable(prefix: &Prefix, target: u64) -> bool {
    target == 0 || prefix.durable(LogSequence(target))
}
impl Journal {
    pub fn open<T: DeserializeOwned>(path: &Path, mut replay: impl FnMut(T)) -> io::Result<Self> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(path)?;
        file.try_lock()?;
        if file.metadata()?.len() == 0 {
            file.write_all(b"RRJ1")?;
            file.sync_all()?
        }
        file.rewind()?;
        let mut word = [0; 4];
        file.read_exact(&mut word)?;
        if word != *b"RRJ1" {
            return Err(invalid());
        }
        loop {
            if file.read(&mut word[..1])? == 0 {
                break;
            }
            file.read_exact(&mut word[1..])?;
            let n = u32::from_le_bytes(word) as usize;
            if n > LIMIT {
                return Err(invalid());
            }
            let mut data = vec![0; n];
            file.read_exact(&mut data)?;
            file.read_exact(&mut word)?;
            if crc32fast::hash(&data) != u32::from_le_bytes(word) {
                return Err(invalid());
            }
            replay(bincode::deserialize(&data).map_err(|_| invalid())?);
        }
        Self::writer(file, false, |f| f.sync_data())
    }
    pub fn create_aof(path: &Path, preamble: &[u8]) -> io::Result<Self> {
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(format!(".{}.new", std::process::id()));
        let mut file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .append(true)
            .open(&tmp)?;
        let result = (|| {
            file.try_lock()?;
            file.write_all(preamble)?;
            file.sync_all()?;
            let log = Self::writer(file, true, |f| f.sync_data())?;
            std::fs::hard_link(&tmp, path)?;
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            std::fs::File::open(parent)?.sync_all()?;
            Ok(log)
        })();
        let _ = std::fs::remove_file(&tmp);
        result
    }
    pub fn open_aof(
        path: &Path,
        apply: impl FnMut(Vec<rr_kernel::Args>) -> io::Result<()>,
    ) -> io::Result<Self> {
        Self::open_aof_from(path, 0, apply)
    }
    pub fn open_aof_from(
        path: &Path,
        start: u64,
        apply: impl FnMut(Vec<rr_kernel::Args>) -> io::Result<()>,
    ) -> io::Result<Self> {
        let file = Self::open_aof_file(path, start, apply)?;
        Self::writer(file, true, |f| f.sync_data())
    }
    pub fn open_aof_with_sync(
        path: &Path,
        apply: impl FnMut(Vec<rr_kernel::Args>) -> io::Result<()>,
        sync: impl FnMut(&mut std::fs::File) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        let file = Self::open_aof_file(path, 0, apply)?;
        Self::writer(file, true, sync)
    }
    fn open_aof_file(
        path: &Path,
        start: u64,
        mut apply: impl FnMut(Vec<rr_kernel::Args>) -> io::Result<()>,
    ) -> io::Result<std::fs::File> {
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        file.try_lock()?;
        {
            let mut reader = io::BufReader::new(&file);
            if start > 0 {
                reader.seek(io::SeekFrom::Start(start))?;
            }
            let mut db = 0i64;
            let mut multi: Option<Vec<Vec<Vec<u8>>>> = None;
            let invalid = || {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected complete AOF command stream",
                )
            };
            while let Some(cmd) = crate::aof::next_command(&mut reader)? {
                let name = cmd[0].to_ascii_uppercase();
                if let Some(ops) = &mut multi {
                    if name == b"MULTI" {
                        return Err(invalid());
                    }
                    if name == b"EXEC" {
                        let batch = multi.take().unwrap();
                        if let Some(last) = batch.iter().rev().find_map(|op| {
                            if op
                                .first()
                                .is_some_and(|x| x.eq_ignore_ascii_case(b"SELECT"))
                                && op.len() == 2
                            {
                                rr_kernel::integer(&op[1]).filter(|d| (0..16).contains(d))
                            } else {
                                None
                            }
                        }) {
                            db = last;
                        }
                        apply(batch)?;
                    } else {
                        ops.push(cmd);
                    }
                    continue;
                }
                match name.as_slice() {
                    b"PING" => {}
                    b"MULTI" => multi = Some(vec![]),
                    b"SELECT" => {
                        if cmd.len() != 2 {
                            return Err(invalid());
                        }
                        db = rr_kernel::integer(&cmd[1])
                            .filter(|d| (0..16).contains(d))
                            .ok_or_else(invalid)?;
                    }
                    b"EXEC" | b"DISCARD" => return Err(invalid()),
                    _ => {
                        let select = vec![b"SELECT".to_vec(), db.to_string().into_bytes()];
                        apply(vec![select, cmd])?;
                    }
                }
            }
            if multi.is_some() {
                return Err(invalid());
            }
        }
        Ok(file)
    }
    fn writer(
        mut file: std::fs::File,
        raw: bool,
        mut sync: impl FnMut(&mut std::fs::File) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        let shared = Arc::new(Shared {
            progress: Mutex::new(Progress {
                prefix: Prefix::default(),
                failed: false,
            }),
            cv: Condvar::new(),
        });
        let worker = shared.clone();
        let (tx, rx) = sync_channel::<Record>(128);
        let handle = thread::Builder::new()
            .name("journal".into())
            .spawn(move || {
                while let Ok(first) = rx.recv() {
                    let mut batch = vec![first];
                    batch.extend(rx.try_iter().take(63));
                    let write_result = batch.iter().try_for_each(|(v, _, _)| {
                        if raw {
                            file.write_all(v.as_ref())
                        } else {
                            file.write_all(&(v.len() as u32).to_le_bytes())
                                .and_then(|_| file.write_all(v.as_ref()))
                                .and_then(|_| file.write_all(&crc32fast::hash(v).to_le_bytes()))
                        }
                    });
                    if write_result.is_err() || sync(&mut file).is_err() {
                        let mut progress = worker.progress.lock().unwrap();
                        progress.failed = true;
                        drop(progress);
                        worker.cv.notify_all();
                        break;
                    }
                    {
                        let mut progress = worker.progress.lock().unwrap();
                        for (_, sequence, _) in &batch {
                            progress
                                .prefix
                                .written(LogSequence(*sequence))
                                .expect("journal sequence gap");
                        }
                        let last = batch.last().map_or(0, |(_, sequence, _)| *sequence);
                        if last > 0 {
                            progress
                                .prefix
                                .synced_through(LogSequence(last))
                                .expect("journal sync regression");
                        }
                    }
                    worker.cv.notify_all();
                    for (_, _, ack) in batch {
                        let _ = ack.send(());
                    }
                }
            })?;
        Ok(Self {
            tx,
            _writer: Writer(Some(handle)),
            shared,
            next: Mutex::new(0),
        })
    }
    pub fn submit<T: Serialize>(&self, value: &T) -> io::Result<Submission> {
        struct LimitedWriter {
            buf: Vec<u8>,
            limit: usize,
        }
        impl Write for LimitedWriter {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                if self
                    .buf
                    .len()
                    .checked_add(data.len())
                    .is_none_or(|n| n > self.limit)
                {
                    return Err(invalid());
                }
                self.buf.extend_from_slice(data);
                Ok(data.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut writer = LimitedWriter {
            buf: Vec::new(),
            limit: LIMIT,
        };
        bincode::serialize_into(&mut writer, value).map_err(|_| invalid())?;
        self.submit_raw(writer.buf)
    }
    pub fn submit_raw(&self, data: impl Into<Arc<[u8]>>) -> io::Result<Submission> {
        let data: Arc<[u8]> = data.into();
        if data.len() > LIMIT {
            return Err(invalid());
        }
        let mut next = self.next.lock().unwrap();
        let sequence = next.checked_add(1).ok_or_else(invalid)?;
        let (tx, rx) = sync_channel(1);
        self.tx
            .try_send((data, sequence, tx))
            .map_err(|_| io::ErrorKind::WouldBlock)?;
        *next = sequence;
        Ok(Submission { ack: rx, sequence })
    }
    pub fn written(&self) -> u64 {
        *self.next.lock().unwrap()
    }
    pub fn durable(&self, target: u64) -> bool {
        durable(&self.shared.progress.lock().unwrap().prefix, target)
    }
    pub fn failed(&self) -> bool {
        self.shared.progress.lock().unwrap().failed
    }
    pub fn wait_durable(&self, target: u64, timeout: Option<Duration>) -> bool {
        let progress = wait_until(&self.shared.progress, &self.shared.cv, timeout, |p| {
            p.failed || durable(&p.prefix, target)
        });
        durable(&progress.prefix, target)
    }
}

#[cfg(test)]
mod tests {
    use rr_keyspace::SmallBytes;

    #[test]
    fn small_bytes_bincode_matches_vec_wire_format_and_roundtrips() {
        for len in [0usize, 1, 63, 64, 65, 4096] {
            let raw: Vec<u8> = (0..len).map(|i| (i * 37 + 13) as u8).collect();
            let sb = SmallBytes::from(raw.clone());
            let vec_bytes = bincode::serialize(&raw).unwrap();
            let sb_bytes = bincode::serialize(&sb).unwrap();
            assert_eq!(sb_bytes, vec_bytes, "mismatch at len={len}");
            let dec_sb: SmallBytes = bincode::deserialize(&vec_bytes).unwrap();
            assert_eq!(dec_sb.as_slice(), raw.as_slice(), "decode at len={len}");
            let dec_vec: Vec<u8> = bincode::deserialize(&sb_bytes).unwrap();
            assert_eq!(dec_vec, raw, "vec decode at len={len}");
        }
    }
}
