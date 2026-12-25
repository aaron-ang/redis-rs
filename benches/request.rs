//! Splitting requests off a client's read buffer, as each read does
//! before any command runs.

#[path = "../tests/common/mod.rs"]
mod common;

use bytes::BytesMut;
use redis_rs::bench::RequestParser;

fn main() {
    divan::main();
}

/// Redis' default `proto-max-bulk-len`.
const MAX_BULK_LEN: usize = 512 * 1024 * 1024;

/// Requests in one pipelined read.
const PIPELINE: usize = 100;

/// `SET key:<n> value:<n>` for each `n` under `count`, in RESP.
fn sets(count: usize) -> Vec<u8> {
    (0..count)
        .flat_map(|n| common::encode(&["SET", &format!("key:{n}"), &format!("value:{n}")]))
        .collect()
}

/// Split every request off `input`, with a parser as each client gets.
fn split(bencher: divan::Bencher, input: &[u8], requests: usize) {
    bencher
        .with_inputs(|| {
            let parser = RequestParser::new(MAX_BULK_LEN);
            (parser, BytesMut::from(input), Vec::with_capacity(requests))
        })
        .bench_local_values(|(mut parser, mut buf, mut out)| {
            parser.split(&mut buf, &mut out).unwrap();
            assert_eq!(out.len(), requests);
            (buf, out)
        });
}

/// One `GET`, as a client that waits for each reply sends it.
#[divan::bench]
fn single(bencher: divan::Bencher) {
    split(bencher, &common::encode(&["GET", "key:1"]), 1);
}

/// A pipeline of `SET`s read at once.
#[divan::bench]
fn pipelined(bencher: divan::Bencher) {
    split(bencher, &sets(PIPELINE), PIPELINE);
}

/// The same pipeline as inline commands, as `redis-cli` and telnet send.
#[divan::bench]
fn inline(bencher: divan::Bencher) {
    let input: Vec<u8> = (0..PIPELINE)
        .flat_map(|n| format!("SET key:{n} value:{n}\r\n").into_bytes())
        .collect();
    split(bencher, &input, PIPELINE);
}

/// One `SET` of a large value, which the parser finds the end of by length, then
/// copies for the store to keep.
#[divan::bench]
fn large_bulk(bencher: divan::Bencher) {
    let value = "v".repeat(64 * 1024);
    split(bencher, &common::encode(&["SET", "key", &value]), 1);
}

/// The pipeline arriving in reads that end partway through frames, as
/// a socket may split it: each read resumes the frame the last one left.
#[divan::bench]
fn fragmented(bencher: divan::Bencher) {
    const READ: usize = 61;
    let input = sets(PIPELINE);
    bencher
        .with_inputs(|| {
            let parser = RequestParser::new(MAX_BULK_LEN);
            // A read buffer as a connection keeps, large enough for all.
            let buf = BytesMut::with_capacity(input.len());
            (parser, buf, Vec::with_capacity(PIPELINE))
        })
        .bench_local_values(|(mut parser, mut buf, mut out)| {
            for chunk in input.chunks(READ) {
                buf.extend_from_slice(chunk);
                parser.split(&mut buf, &mut out).unwrap();
            }
            assert_eq!(out.len(), PIPELINE);
            (buf, out)
        });
}
