//! A pipeline of `SET`s and `GET`s sent to a server over its Unix socket,
//! from the read of each request to the write of its reply.
//!
//! The server starts from the config the integration tests start theirs
//! with, but runs on this thread, with one I/O thread, beside the client:
//! CPU simulation counts the instructions of every thread, so a server
//! thread of its own would add whatever it did meanwhile, and split each
//! pipeline into reads as the scheduler let it. Its active expire cycle is
//! off, and ticks at the lowest `hz`. Its other timers still fire on wall
//! clock time, so a measurement that one falls inside counts its work too:
//! this benchmark's count may vary a little between runs, where the
//! others' do not.

#[path = "../tests/common/mod.rs"]
mod common;

use common::{encode, server_config, Client};
use tokio::{net::TcpListener, task::LocalSet};

fn main() {
    divan::main();
}

/// Commands of each kind in one pipeline.
const PIPELINE: usize = 100;

/// Bytes in each value.
const VALUE_LEN: usize = 64;

/// One pipeline of `SET`s then `GET`s of the same keys, written at once,
/// and its replies read in full.
#[divan::bench]
fn set_get(bencher: divan::Bencher) {
    let dir = tempfile::Builder::new()
        .prefix("redis-rs-codspeed-")
        .tempdir()
        .unwrap();
    let socket = dir.path().join("redis.sock");
    let runtime = redis_rs::command_runtime().unwrap();
    let local = LocalSet::new();
    let mut client = local.block_on(&runtime, async {
        // The server listens on an unused loopback port too, as each does.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut config = server_config(port, None, dir.path());
        config.unixsocket = socket.display().to_string();
        config.active_expire.set_enabled(false);
        config.active_expire.set_hz(1);
        tokio::task::spawn_local(redis_rs::serve(listener, config, 1));
        Client::connect_unix(&socket).await
    });

    let value = "v".repeat(VALUE_LEN);
    let keys: Vec<String> = (0..PIPELINE).map(|n| format!("key:{n}")).collect();
    let mut request = Vec::new();
    for key in &keys {
        request.extend(encode(&["SET", key, &value]));
    }
    for key in &keys {
        request.extend(encode(&["GET", key]));
    }
    let get_reply = format!("${VALUE_LEN}\r\n{value}\r\n");
    let replies = PIPELINE * ("+OK\r\n".len() + get_reply.len());

    // Check the replies once, then only count them.
    local.block_on(&runtime, async {
        client.raw_write(&request).await;
        let expected = "+OK\r\n".repeat(PIPELINE) + &get_reply.repeat(PIPELINE);
        assert_eq!(client.read_exact(replies).await, expected.as_bytes());
    });
    bencher.bench_local(|| {
        local.block_on(&runtime, async {
            client.raw_write(&request).await;
            client.read_exact(replies).await
        })
    });
}
