//! Encoding replies into a client's output buffer.

use std::sync::Arc;

use redis_rs::bench::{Proto, Reply, Value};

fn main() {
    divan::main();
}

/// Replies in one pipelined batch.
const PIPELINE: usize = 100;

/// Encode `values` into a fresh buffer in `proto`.
fn encode(bencher: divan::Bencher, values: &[Value], proto: Proto) {
    bencher
        .with_inputs(Reply::default)
        .bench_local_values(|mut reply| {
            for value in values {
                reply.push_value(divan::black_box(value), proto);
            }
            reply
        });
}

/// `+OK` for each `SET` of a pipeline.
#[divan::bench]
fn ok(bencher: divan::Bencher) {
    let values = vec![Value::String("OK".into()); PIPELINE];
    encode(bencher, &values, Proto::Resp2);
}

/// An integer for each `INCR` of a pipeline.
#[divan::bench]
fn integers(bencher: divan::Bencher) {
    let values: Vec<_> = (0..PIPELINE)
        .map(|n| Value::Integer(i64::try_from(n).unwrap() * 1_000_003))
        .collect();
    encode(bencher, &values, Proto::Resp2);
}

/// One array of bulk strings, as `LRANGE` or `KEYS` replies.
#[divan::bench]
fn array(bencher: divan::Bencher) {
    let items = (0..PIPELINE)
        .map(|n| Value::Bulk(format!("element:{n}")))
        .collect();
    encode(bencher, &[Value::Array(items)], Proto::Resp2);
}

/// A map of members to scores, as `ZRANGE .. WITHSCORES` replies in each
/// protocol: an array in RESP2, a map of doubles in RESP3.
#[divan::bench(args = [Proto::Resp2, Proto::Resp3])]
fn map(bencher: divan::Bencher, proto: Proto) {
    let items = (0..PIPELINE)
        .flat_map(|n| {
            [
                Value::Bulk(format!("member:{n}")),
                Value::Double(format!("{n}.5")),
            ]
        })
        .collect();
    encode(bencher, &[Value::Map(items)], proto);
}

/// Stored values for each `GET` of a pipeline, as GET adds them: copied
/// below 512 bytes, held by reference from there.
#[divan::bench(args = [64, 4096])]
fn get(bencher: divan::Bencher, len: usize) {
    let value: Arc<[u8]> = vec![b'v'; len].into();
    bencher
        .with_inputs(Reply::default)
        .bench_local_values(|mut reply| {
            for _ in 0..PIPELINE {
                reply.push_bulk_shared(Arc::clone(&value));
            }
            reply
        });
}
