use rr_commands::Op;
use rr_engine::{Engine, FastRead};

fn key(i: usize) -> Vec<u8> {
    format!("key:{i:012}").into_bytes()
}

#[test]
#[ignore]
fn pgo_workload() {
    let engine = Engine::open(16, None).unwrap();
    let mut setup = engine.connect(1);
    let mut args = vec![b"MSET".to_vec()];
    let value = vec![b'a'; 64];
    for i in 0..1024 {
        args.push(key(i));
        args.push(value.clone());
    }
    let mset = Op::parse(args).unwrap();
    setup.execute_prechecked("default", 0, vec![mset], false);

    let mut conn = engine.connect(2);
    let keys: Vec<Vec<u8>> = (0..1024).map(key).collect();
    let mut rng = 0x9e37_79b9_7f4a_7c15u64;
    for i in 0..3_000_000u32 {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let k = &keys[(rng as usize) & 1023];
        match i % 10 {
            0 | 1 => {
                assert!(conn.fast_set_string(0, k, &value));
            }
            _ => {
                let ok = conn
                    .try_fast_get(0, k, |read| match read {
                        FastRead::String(v) => v.len() == 64,
                        FastRead::SharedString(_) => true,
                        _ => false,
                    })
                    .unwrap();
                assert!(ok);
            }
        }
    }
}
