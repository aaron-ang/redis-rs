//! Saving and loading an RDB snapshot, as `SAVE`, a full resync and a
//! restart do.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use redis_rs::{Databases, Store};

fn main() {
    divan::main();
}

/// A mid-size dataset of each type a snapshot encodes apart: short
/// strings and integers, kept as is, longer strings, which LZF
/// compresses, and lists and sorted sets, packed or not by size.
fn dataset() -> Databases {
    let dbs = Databases::default();
    let store = dbs.db(0);
    // `value:<n>`, zero-padded to 100 bytes, as `DEBUG POPULATE` makes.
    store.populate(5000, b"string", 100);
    for n in 0..5000 {
        let value: Arc<[u8]> = n.to_string().into_bytes().into();
        store.set(format!("int:{n}").as_bytes(), value, None);
    }
    for list in 0..50 {
        let packed = list % 2 == 0;
        let key = format!("list:{list}");
        let len = if packed { 16 } else { 1024 };
        let elements: Vec<String> = (0..len).map(|n| format!("element:{n}")).collect();
        store.rpush(key.as_bytes(), &elements).unwrap();
        assert_eq!(is_listpack(store, &key), packed);
    }
    for zset in 0..50 {
        let packed = zset % 2 == 0;
        let key = format!("zset:{zset}");
        let len = if packed { 16 } else { 256 };
        let members: Vec<String> = (0..len).map(|n| format!("member:{n}")).collect();
        let pairs: Vec<(f64, &[u8])> = (0u32..)
            .zip(&members)
            .map(|(score, member)| (f64::from(score) / 3.0, member.as_bytes()))
            .collect();
        store.zadd(key.as_bytes(), &pairs).unwrap();
        assert_eq!(is_listpack(store, &key), packed);
    }
    dbs
}

/// Whether `key` is encoded as a listpack, as `OBJECT ENCODING` says.
fn is_listpack(store: &Store, key: &str) -> bool {
    store.object_encoding(key.as_bytes()) == Some("listpack")
}

/// The dataset written as an RDB file, compressed as `rdbcompression yes`.
#[divan::bench]
fn save(bencher: divan::Bencher) {
    let dbs = dataset();
    let cancelled = AtomicBool::new(false);
    bencher
        .with_inputs(|| dbs.snapshot())
        .bench_local_values(|snapshot| snapshot.into_rdb(&cancelled).unwrap());
}

/// The dataset's RDB file read into empty databases.
#[divan::bench]
fn load(bencher: divan::Bencher) {
    let rdb = dataset()
        .snapshot()
        .into_rdb(&AtomicBool::new(false))
        .unwrap();
    bencher
        .with_inputs(Databases::default)
        .bench_local_values(|dbs| {
            dbs.load_rdb(&rdb).unwrap();
            dbs
        });
}
