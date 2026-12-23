//! Writes that change a stored value in place must be indistinguishable from
//! writes that copy it. A journaled engine always takes the copying path.
use rr_commands::Op;
use rr_engine::{Connection, Engine};
use rr_kernel::Reply;

fn op(line: &str) -> Op {
    Op::parse(
        line.split_whitespace()
            .map(|s| s.as_bytes().to_vec())
            .collect(),
    )
    .unwrap()
}
fn run(conn: &mut Connection, line: &str) -> Reply {
    conn.execute(0, vec![op(line)], false)
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
    fn pick<'a>(&mut self, from: &[&'a str]) -> &'a str {
        from[self.below(from.len() as u64) as usize]
    }
}

/// Few keys and members, so commands meet missing keys, wrong types, repeated
/// members and collections that become empty.
fn command(r: &mut Rng) -> String {
    const SHAPES: &[&str] = &[
        "LPUSH K M M",
        "RPUSH K M M M",
        "LPUSHX K M",
        "RPUSHX K M",
        "LPOP K",
        "RPOP K",
        "LPOP K N",
        "RPOP K N",
        "LSET K N M",
        "LTRIM K N N",
        "LINSERT K BEFORE M M",
        "LREM K N M",
        "LRANGE K 0 -1",
        "SADD K M M",
        "SREM K M M",
        "SMEMBERS K",
        "HSET K M N M M",
        "HMSET K M N",
        "HSETNX K M N",
        "HDEL K M M",
        "HINCRBY K M N",
        "HINCRBYFLOAT K M N",
        "HGETALL K",
        "HPEXPIREAT K 99999999999999 FIELDS 1 M",
        "HPERSIST K FIELDS 1 M",
        "ZADD K N M N M",
        "ZADD K NX N M",
        "ZADD K XX CH N M N M",
        "ZADD K GT CH N M",
        "ZADD K LT N M",
        "ZADD K INCR N M",
        "ZINCRBY K N M",
        "ZREM K M M",
        "ZPOPMIN K",
        "ZPOPMAX K N",
        "ZRANK K M",
        "ZREVRANK K M WITHSCORE",
        "ZRANGE K N N WITHSCORES",
        "ZRANGE K N N REV",
        "ZRANGEBYSCORE K N N LIMIT 1 2",
        "ZREVRANGEBYSCORE K N (N",
        "ZCOUNT K N N",
        "XADD K I f M",
        "XADD K MAXLEN 3 I f M",
        "XADD K NOMKSTREAM I f M",
        "XDEL K I I",
        "XTRIM K MAXLEN 2",
        "XTRIM K MINID I",
        "XRANGE K - +",
        "XRANGE K (I I COUNT 2",
        "XREVRANGE K I (I",
        "XREAD COUNT 2 STREAMS K I",
        "XLEN K",
        "XINFO STREAM K",
        "SET K M",
        "PEXPIREAT K 99999999999999",
        "PEXPIREAT K 99999999999998 GT",
        "EXPIRE K -1",
        "PERSIST K",
        "PEXPIRETIME K",
        "TYPE K",
        "DEL K",
    ];
    // Deletes and type changes are rare enough to let values build up.
    let mut shape = r.pick(SHAPES);
    while matches!(shape, "DEL K" | "SET K M" | "EXPIRE K -1") && r.below(6) != 0 {
        shape = r.pick(SHAPES);
    }
    let family = shape.as_bytes()[0] as char;
    shape
        .split(' ')
        .map(|word| match word {
            "K" if r.below(12) == 0 => r.pick(&["L", "S", "H", "Z", "X"]).to_string(),
            "K" if "LSHZX".contains(family) => family.to_string(),
            "K" => r.pick(&["L", "S", "H", "Z", "X"]).to_string(),
            "M" => r.pick(&["a", "b", "c", "d", "e", "f", "7"]).to_string(),
            "N" => r
                .pick(&["-3", "-1", "0", "1", "2", "4", "9", "bad"])
                .to_string(),
            "(N" => format!("({}", r.below(5)),
            "I" => format!("{}-{}", r.below(40), r.below(3)),
            "(I" => format!("({}-{}", r.below(40), r.below(3)),
            _ => word.to_string(),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[test]
fn in_place_writes_match_copied_writes() {
    let path = std::env::temp_dir().join(format!("redix-in-place-{}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let edited = Engine::open(1, None).unwrap();
    let copied = Engine::open(1, Some(&path)).unwrap();
    let (mut a, mut b) = (edited.connect(1), copied.connect(1));
    let mut r = Rng(0x9e37_79b9_7f4a_7c15);
    for i in 0..800 {
        // A transaction edits its own staged copy, so mix those in as well.
        let exec = r.below(4) == 0;
        let lines: Vec<_> = (0..if exec { 5 } else { 1 })
            .map(|_| command(&mut r))
            .collect();
        let ops = || lines.iter().map(|x| op(x)).collect::<Vec<_>>();
        assert_eq!(
            a.execute(0, ops(), exec),
            b.execute(0, ops(), exec),
            "step {i}: {lines:?}"
        );
        for k in ["L", "S", "H", "Z", "X"] {
            assert_eq!(
                edited.get_entry(0, k.as_bytes()).map(|e| format!("{e:?}")),
                copied.get_entry(0, k.as_bytes()).map(|e| format!("{e:?}")),
                "step {i}: {lines:?} left different values at {k}"
            );
        }
    }
    drop((a, b, copied));
    let _ = std::fs::remove_file(&path);
}

#[test]
fn in_place_writes_dirty_watches_only_when_they_change_something() {
    let engine = Engine::open(1, None).unwrap();
    let mut writer = engine.connect(1);
    for (setup, idle, change) in [
        ("RPUSH k a b c", "LRANGE k 0 -1", "LPOP k"),
        ("SADD k a b c", "SADD k a", "SREM k a"),
        ("HSET k a 1 b 2", "HDEL k zz", "HDEL k a"),
        ("ZADD k 1 a 2 b", "ZADD k 1 a", "ZADD k 3 a"),
        ("XADD k 1-1 f v", "XDEL k 9-9", "XADD k 2-1 f v"),
        ("RPUSH k a b c", "PERSIST k", "EXPIRE k 100"),
    ] {
        for (line, dirty) in [(idle, false), (change, true)] {
            run(&mut writer, "DEL k");
            run(&mut writer, setup);
            let mut watcher = engine.connect(2);
            watcher.watch(0, &[b"k".to_vec()]);
            run(&mut writer, line);
            let reply = watcher.execute(0, vec![op("PING")], true);
            assert_eq!(matches!(reply, Reply::Abort), dirty, "{setup}; {line}");
        }
    }
}

#[test]
fn in_place_deadlines_still_expire_the_key() {
    let engine = Engine::open(1, None).unwrap();
    let mut conn = engine.connect(1);
    run(&mut conn, "RPUSH k a b c");
    assert_eq!(run(&mut conn, "PEXPIRE k 30"), Reply::Int(1));
    assert_eq!(run(&mut conn, "LPUSH k z"), Reply::Int(4));
    std::thread::sleep(std::time::Duration::from_millis(60));
    // The sweep before the next write must find the deadline and drop the key.
    assert_eq!(run(&mut conn, "RPUSH k only"), Reply::Int(1));
    assert_eq!(run(&mut conn, "PTTL k"), Reply::Int(-1));
}

#[test]
fn spop_in_place_returns_distinct_members_and_removes_them() {
    let engine = Engine::open(1, None).unwrap();
    let mut conn = engine.connect(1);
    run(&mut conn, "SADD k a b c d e");
    let Reply::Array(popped) = run(&mut conn, "SPOP k 4") else {
        panic!("SPOP with a count replies with an array")
    };
    assert_eq!(popped.len(), 4);
    for member in &popped {
        let Reply::Bulk(member) = member else {
            unreachable!()
        };
        let line = format!("SISMEMBER k {}", String::from_utf8_lossy(member));
        assert_eq!(run(&mut conn, &line), Reply::Int(0));
    }
    assert_eq!(run(&mut conn, "SCARD k"), Reply::Int(1));
    assert!(matches!(run(&mut conn, "SPOP k"), Reply::Bulk(_)));
    assert_eq!(run(&mut conn, "EXISTS k"), Reply::Int(0));
}
