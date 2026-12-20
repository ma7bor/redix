use rr_commands::Op;
use rr_kernel::{Args, OK, Reply as R, integer};
use std::borrow::Cow;
pub trait Backend {
    fn watch(&mut self, db: u8, keys: &[Vec<u8>]);
    fn clear(&mut self);
    fn run(&mut self, db: u8, ops: Vec<Op>, exec: bool) -> R;
    fn queue_check(&mut self, _db: u8, _op: &Op) -> Option<R> {
        None
    }
}
#[derive(Default)]
struct Queue {
    ops: Vec<Op>,
    bytes: usize,
    dirty: bool,
}
pub struct Session<B> {
    backend: B,
    db: u8,
    queue: Option<Queue>,
    id: u64,
    name: Option<Vec<u8>>,
    pub protocol: i64,
    pub quit: bool,
}
impl<B: Backend> Session<B> {
    pub fn in_multi(&self) -> bool {
        self.queue.is_some()
    }
    pub fn db(&self) -> u8 {
        self.db
    }
    pub fn backend_mut(&mut self) -> &mut B {
        &mut self.backend
    }
    pub fn backend(&self) -> &B {
        &self.backend
    }
    pub fn new(backend: B, id: u64) -> Self {
        Self {
            backend,
            db: 0,
            queue: None,
            id,
            name: None,
            protocol: 2,
            quit: false,
        }
    }
    pub fn reject(&mut self, r: R) -> R {
        self.fail(r)
    }
    pub fn reset(&mut self) -> R {
        self.queue = None;
        self.db = 0;
        self.protocol = 2;
        self.quit = false;
        self.name = None;
        self.backend.clear();
        R::Status("RESET")
    }
    fn fail(&mut self, r: R) -> R {
        if let Some(q) = &mut self.queue {
            q.dirty = true
        }
        r
    }
    pub fn request(&mut self, a: Args) -> R {
        if a.is_empty() {
            return R::err("ERR empty command");
        }
        let cmd: Cow<'_, str> = match std::str::from_utf8(&a[0]) {
            Ok(text) if !text.bytes().any(|b| b.is_ascii_lowercase()) => Cow::Borrowed(text),
            Ok(text) => Cow::Owned(text.to_ascii_uppercase()),
            Err(_) => Cow::Owned(String::from_utf8_lossy(&a[0]).to_ascii_uppercase()),
        };
        let len = a.len();
        let multi = self.queue.is_some();
        let bad = match cmd.as_ref() {
            "MULTI" | "EXEC" | "DISCARD" | "UNWATCH" | "QUIT" => len != 1,
            "WATCH" => len < 2,
            "SELECT" => len != 2,
            "HELLO" => false,
            _ => false,
        };
        if bad {
            return self.fail(R::Error(format!(
                "ERR wrong number of arguments for '{}' command",
                cmd.to_lowercase()
            )));
        }
        match cmd.as_ref() {
            "QUIT" => {
                self.quit = true;
                OK
            }
            "MULTI" if multi => R::err("ERR MULTI calls can not be nested"),
            "MULTI" => {
                self.queue = Some(Queue::default());
                OK
            }
            "DISCARD" if !multi => R::err("ERR DISCARD without MULTI"),
            "DISCARD" => {
                self.queue = None;
                self.backend.clear();
                OK
            }
            "WATCH" if multi => R::err("ERR WATCH inside MULTI is not allowed"),
            "WATCH" => {
                self.backend.watch(self.db, &a[1..]);
                OK
            }
            "UNWATCH" if !multi => {
                self.backend.clear();
                OK
            }
            "EXEC" => match self.queue.take() {
                None => R::err("ERR EXEC without MULTI"),
                Some(q) if q.dirty => {
                    self.backend.clear();
                    R::err("EXECABORT Transaction discarded because of previous errors.")
                }
                Some(q) => {
                    let next = q
                        .ops
                        .iter()
                        .rev()
                        .filter(|op| op.name == "SELECT")
                        .find_map(|op| integer(&op.args[0]).filter(|d| (0..16).contains(d)));
                    let result = self.backend.run(self.db, q.ops, true);
                    if matches!(result, R::Array(_))
                        && let Some(d) = next
                    {
                        self.db = d as u8
                    }
                    result
                }
            },
            "RESET" if !multi && len <= 1 => self.reset(),
            "SELECT" if !multi => {
                let Some(d) = integer(&a[1]).filter(|x| (0..16).contains(x)) else {
                    return R::err("ERR DB index is out of range");
                };
                self.db = d as u8;
                OK
            }
            "CLIENT" if !multi => {
                let sub = a.get(1).map(|x| x.to_ascii_uppercase()).unwrap_or_default();
                match sub.as_slice() {
                    b"ID" if len == 2 => R::Int(self.id as i64),
                    b"GETNAME" if len == 2 => {
                        R::Bulk(self.name.clone().unwrap_or_default())
                    }
                    b"SETNAME" if len == 3 => {
                        if a[2].iter().any(|c| c.is_ascii_whitespace() || *c == 0) {
                            R::err("ERR Client names cannot contain spaces, newlines or special characters.")
                        } else {
                            self.name = Some(a[2].clone());
                            OK
                        }
                    }
                    b"INFO" if len == 2 => R::Bulk(
                        format!(
                            "id={} addr=127.0.0.1:0 name={} db={} resp={} lib-name= lib-ver= cmd=client\n",
                            self.id,
                            self.name.as_ref().map(|x| String::from_utf8_lossy(x).to_string()).unwrap_or_default(),
                            self.db,
                            self.protocol
                        )
                        .into_bytes(),
                    ),
                    b"LIST" if len == 2 => R::Bulk(
                        format!(
                            "id={} addr=127.0.0.1:0 name={} db={} resp={} lib-name= lib-ver= cmd=client\n",
                            self.id,
                            self.name.as_ref().map(|x| String::from_utf8_lossy(x).to_string()).unwrap_or_default(),
                            self.db,
                            self.protocol
                        )
                        .into_bytes(),
                    ),
                    b"SETINFO" if len == 4 => OK,
                    b"NO-EVICT" | b"NO-TOUCH" if len == 3 => OK,
                    _ => R::err("ERR unknown subcommand or wrong number of arguments for 'client' command"),
                }
            }
            "HELLO" if !multi => {
                let mut ver = self.protocol;
                let mut i = 1;
                if i < len {
                    if let Some(x) = integer(&a[i]) {
                        if !matches!(x, 2 | 3) {
                            return R::err("NOPROTO unsupported protocol version");
                        }
                        ver = x;
                        i += 1;
                    } else if !a[i].eq_ignore_ascii_case(b"AUTH")
                        && !a[i].eq_ignore_ascii_case(b"SETNAME")
                    {
                        return R::err("NOPROTO unsupported protocol version");
                    }
                }
                let mut new_name: Option<Vec<u8>> = None;
                while i < len {
                    if a[i].eq_ignore_ascii_case(b"AUTH") && i + 2 < len {
                        i += 3;
                    } else if a[i].eq_ignore_ascii_case(b"SETNAME") && i + 1 < len {
                        if a[i + 1].iter().any(|c| c.is_ascii_whitespace() || *c == 0) {
                            return R::err(
                                "ERR Client names cannot contain spaces, newlines or special characters.",
                            );
                        }
                        new_name = Some(a[i + 1].clone());
                        i += 2;
                    } else {
                        return R::err("ERR syntax error");
                    }
                }
                self.protocol = ver;
                if new_name.is_some() {
                    self.name = new_name;
                }
                R::Map(vec![
                    R::bulk("server"),
                    R::bulk("rusty-redis"),
                    R::bulk("version"),
                    R::bulk(env!("CARGO_PKG_VERSION")),
                    R::bulk("proto"),
                    R::Int(self.protocol),
                    R::bulk("id"),
                    R::Int(self.id as i64),
                    R::bulk("mode"),
                    R::bulk("standalone"),
                    R::bulk("role"),
                    R::bulk("master"),
                    R::bulk("modules"),
                    R::Array(vec![]),
                ])
            }
            _ => {
                let bytes = a.iter().map(|x| x.len() + 24).sum::<usize>();
                let op = match Op::parse(a) {
                    Ok(op) => op,
                    Err(e) => return self.fail(e),
                };
                if self.queue.is_some()
                    && let Some(r) = self.backend.queue_check(self.db, &op)
                {
                    return self.fail(r);
                }
                if let Some(q) = &mut self.queue {
                    if q.ops.len() >= 4096 || q.bytes + bytes > 16 << 20 {
                        return self.fail(R::err("ERR transaction too large"));
                    }
                    q.bytes += bytes;
                    q.ops.push(op);
                    R::Status("QUEUED")
                } else {
                    self.backend.run(self.db, vec![op], false)
                }
            }
        }
    }
}
