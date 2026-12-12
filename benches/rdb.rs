//! RDB encoding and loading, as `SAVE`, `BGSAVE`, a full resync to a
//! replica and a load at startup or `DEBUG RELOAD` run them.

use std::sync::atomic::AtomicBool;

use divan::Bencher;

use redis_rs::Databases;

fn main() {
    divan::main();
}

/// 10,000 strings of 100 bytes, 100 lists and 100 sorted sets of 100
/// elements each.
fn dataset() -> Databases {
    let dbs = Databases::default();
    let db = dbs.db(0);
    db.populate(10_000, b"string", 100);
    let elements: Vec<Vec<u8>> = (0..100)
        .map(|n| format!("element:{n}").into_bytes())
        .collect();
    let scored: Vec<(f64, &[u8])> = elements
        .iter()
        .enumerate()
        .map(|(n, e)| (f64::from(u32::try_from(n).unwrap()) * 1.5, e.as_slice()))
        .collect();
    for n in 0..100 {
        db.rpush(format!("list:{n}").as_bytes(), &elements).unwrap();
        db.zadd(format!("zset:{n}").as_bytes(), &scored).unwrap();
    }
    dbs
}

#[divan::bench]
fn save(bencher: Bencher) {
    let dbs = dataset();
    let cancelled = AtomicBool::new(false);
    bencher
        .with_inputs(|| dbs.snapshot())
        .bench_local_values(|snapshot| snapshot.into_rdb(&cancelled).unwrap());
}

#[divan::bench]
fn load(bencher: Bencher) {
    let rdb = dataset()
        .snapshot()
        .into_rdb(&AtomicBool::new(false))
        .unwrap();
    bencher
        .with_inputs(Databases::default)
        .bench_local_refs(|dbs| dbs.load_rdb(&rdb).unwrap());
}
