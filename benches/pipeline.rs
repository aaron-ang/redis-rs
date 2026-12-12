//! A pipeline of `SET`s and `GET`s sent to a server over its Unix socket,
//! from the read of each request to the write of its reply. The server
//! runs in this process, started as the integration tests start it.

#[path = "../tests/common/mod.rs"]
mod common;

use common::{encode, start_server_with_config, Client};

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
    let (server_dir, unixsocket) = (dir.path().to_owned(), socket.display().to_string());
    start_server_with_config(move |config| {
        config.dir = server_dir;
        config.unixsocket = unixsocket;
    });

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut client = runtime.block_on(Client::connect_unix(&socket));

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
    runtime.block_on(async {
        client.raw_write(&request).await;
        let expected = "+OK\r\n".repeat(PIPELINE) + &get_reply.repeat(PIPELINE);
        assert_eq!(client.read_exact(replies).await, expected.as_bytes());
    });
    bencher.bench_local(|| {
        runtime.block_on(async {
            client.raw_write(&request).await;
            client.read_exact(replies).await
        })
    });
}
