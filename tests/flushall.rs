mod common;

use resp::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Send `parts` as one command and check that the reply is `expected`. The
/// read takes exactly `expected.len()` bytes, so the reply is compared in
/// full and nothing is left over for the next call.
async fn call(stream: &mut TcpStream, parts: &[&str], expected: &str) {
    let command = Value::Array(parts.iter().map(|s| Value::Bulk(s.to_string())).collect());
    stream.write_all(&command.encode()).await.unwrap();
    let mut reply = vec![0u8; expected.len()];
    tokio::time::timeout(
        tokio::time::Duration::from_secs(5),
        stream.read_exact(&mut reply),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&reply),
        expected,
        "reply to {parts:?}"
    );
}

/// Fill the keyspace with a list and a sorted set large enough to be freed
/// in the background, plus more keys than the background threshold.
async fn fill(stream: &mut TcpStream) {
    let elements: Vec<String> = (0..200).map(|i| i.to_string()).collect();
    let mut rpush = vec!["RPUSH", "list"];
    rpush.extend(elements.iter().map(String::as_str));
    call(stream, &rpush, ":200\r\n").await;
    for element in &elements {
        call(stream, &["ZADD", "zset", "1", element], ":1\r\n").await;
        call(stream, &["SET", &format!("key:{element}"), "v"], "+OK\r\n").await;
    }
    call(stream, &["DBSIZE"], ":202\r\n").await;
}

#[tokio::test]
async fn flushall_async_empties_the_keyspace() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

    fill(&mut stream).await;
    call(&mut stream, &["FLUSHALL", "ASYNC"], "+OK\r\n").await;
    call(&mut stream, &["DBSIZE"], ":0\r\n").await;
    call(&mut stream, &["LLEN", "list"], ":0\r\n").await;
    call(&mut stream, &["GET", "key:0"], "$-1\r\n").await;

    // The server keeps working after the hand-off.
    call(&mut stream, &["RPUSH", "list", "a"], ":1\r\n").await;
    call(&mut stream, &["DBSIZE"], ":1\r\n").await;
}

#[tokio::test]
async fn flushall_sync_and_default_empty_the_keyspace() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

    for mode in [
        &["FLUSHALL", "sync"][..],
        &["FLUSHALL"][..],
        &["flushall", "Async"][..],
    ] {
        fill(&mut stream).await;
        call(&mut stream, mode, "+OK\r\n").await;
        call(&mut stream, &["DBSIZE"], ":0\r\n").await;
    }
}

#[tokio::test]
async fn flushall_rejects_unknown_arguments() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

    call(&mut stream, &["SET", "k", "v"], "+OK\r\n").await;
    call(&mut stream, &["FLUSHALL", "LATER"], "-ERR syntax error\r\n").await;
    call(
        &mut stream,
        &["FLUSHALL", "ASYNC", "SYNC"],
        "-ERR syntax error\r\n",
    )
    .await;
    // A rejected flush leaves the keyspace alone.
    call(&mut stream, &["DBSIZE"], ":1\r\n").await;
}
