//! Commands' work on the keyspace, called on a `Store` directly, without
//! the parsing and replies around them.

use std::sync::Arc;

use redis_rs::Databases;

fn main() {
    divan::main();
}

/// Keys each benchmark touches.
const KEYS: usize = 1000;

/// `key:<n>` for each `n` under `count`.
fn keys(count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|n| format!("key:{n}").into_bytes())
        .collect()
}

/// A value of `len` bytes.
fn value(len: usize) -> Arc<[u8]> {
    vec![b'v'; len].into()
}

/// `SET` of new keys, into an empty database.
#[divan::bench]
fn set(bencher: divan::Bencher) {
    let keys = keys(KEYS);
    let value = value(64);
    bencher
        .with_inputs(Databases::default)
        .bench_local_values(|dbs| {
            let store = dbs.db(0);
            for key in &keys {
                store.set(key, Arc::clone(&value), None);
            }
            dbs
        });
}

/// `SET` over keys that hold a value already.
#[divan::bench]
fn overwrite(bencher: divan::Bencher) {
    let keys = keys(KEYS);
    let value = value(64);
    let dbs = Databases::default();
    let store = dbs.db(0);
    for key in &keys {
        store.set(key, Arc::clone(&value), None);
    }
    bencher.bench_local(|| {
        for key in &keys {
            store.set(key, Arc::clone(&value), None);
        }
    });
}

/// `GET` of keys that exist, in a database ten times as large.
#[divan::bench]
fn get(bencher: divan::Bencher) {
    let all = keys(10 * KEYS);
    let value = value(64);
    let dbs = Databases::default();
    let store = dbs.db(0);
    for key in &all {
        store.set(key, Arc::clone(&value), None);
    }
    bencher.bench_local(|| {
        all.iter()
            .step_by(10)
            .filter(|key| store.get_string(key).unwrap().is_some())
            .count()
    });
}

/// `GET` of keys that do not exist.
#[divan::bench]
fn get_missing(bencher: divan::Bencher) {
    let keys = keys(KEYS);
    let dbs = Databases::default();
    let store = dbs.db(0);
    bencher.bench_local(|| {
        keys.iter()
            .filter(|key| store.get_string(key).unwrap().is_some())
            .count()
    });
}

/// `INCRBY` on counters that exist.
#[divan::bench]
fn incr_by(bencher: divan::Bencher) {
    let keys = keys(KEYS);
    let dbs = Databases::default();
    let store = dbs.db(0);
    for key in &keys {
        store.set(key, b"0".as_slice().into(), None);
    }
    bencher.bench_local(|| {
        for key in &keys {
            store.incr_by(key, 1).unwrap();
        }
    });
}

/// `RPUSH` of one element at a time onto a few lists, from empty.
#[divan::bench]
fn rpush(bencher: divan::Bencher) {
    let lists = keys(10);
    let elements = keys(KEYS);
    bencher
        .with_inputs(Databases::default)
        .bench_local_values(|dbs| {
            let store = dbs.db(0);
            for (list, element) in lists.iter().cycle().zip(&elements) {
                store.rpush(list, &[element]).unwrap();
            }
            dbs
        });
}

/// `ZADD` of one member at a time to a sorted set, from empty.
#[divan::bench]
fn zadd(bencher: divan::Bencher) {
    let members = keys(KEYS);
    bencher
        .with_inputs(Databases::default)
        .bench_local_values(|dbs| {
            let store = dbs.db(0);
            for (n, member) in (0u32..).zip(&members) {
                // A score order unlike the members' order.
                let rank = f64::from(n.wrapping_mul(7919) % 1000);
                store.zadd(b"zset", &[(rank, member)]).unwrap();
            }
            dbs
        });
}
