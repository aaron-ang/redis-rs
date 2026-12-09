//! Limits on what a client can make the server buffer, as Redis'
//! `proto-max-bulk-len` and `client-query-buffer-limit`.

mod common;

use std::time::Duration;

use redis_rs::InputLimits;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const MIB: usize = 1024 * 1024;

async fn connect(port: u16) -> TcpStream {
    TcpStream::connect(("127.0.0.1", port)).await.unwrap()
}

/// Encode a request whose arguments may be large.
fn request(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Write `bytes`, ignoring a failure: the server may close the connection
/// before it has read them all.
async fn send(stream: &mut TcpStream, bytes: &[u8]) {
    let _ = stream.write_all(bytes).await;
}

/// Read until the server closes the connection, failing after 5s.
async fn read_to_close(stream: &mut (impl AsyncRead + Unpin)) -> Vec<u8> {
    let mut out = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(5), async {
        let mut buf = [0u8; 4096];
        loop {
            match stream.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => out.extend_from_slice(&buf[..n]),
            }
        }
    });
    read.await.expect("the server should close the connection");
    out
}

/// Read exactly `len` reply bytes, failing after 5s.
async fn read_reply(stream: &mut TcpStream, len: usize) -> Vec<u8> {
    let mut reply = vec![0u8; len];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut reply))
        .await
        .unwrap()
        .unwrap();
    reply
}

/// Whether `key` is set, asked on a new connection: a missing key is `$-1`.
async fn exists(port: u16, key: &str) -> bool {
    let mut stream = connect(port).await;
    send(&mut stream, &request(&[b"GET", key.as_bytes()])).await;
    let mut buf = [0u8; 5];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut buf))
        .await
        .unwrap()
        .unwrap();
    &buf != b"$-1\r\n"
}

fn limits(max_bulk_len: usize, query_buffer: usize) -> InputLimits {
    InputLimits {
        max_bulk_len,
        query_buffer,
    }
}

#[tokio::test]
async fn a_bulk_over_the_limit_is_a_protocol_error() {
    let port = common::start_server_with_input_limits(limits(MIB, 4 * MIB));
    let mut stream = connect(port).await;
    // Rejected from the header alone, before the data arrives.
    send(
        &mut stream,
        format!("*2\r\n$4\r\nECHO\r\n${}\r\n", MIB + 1).as_bytes(),
    )
    .await;
    assert_eq!(
        read_to_close(&mut stream).await,
        b"-ERR Protocol error: invalid bulk length\r\n"
    );
}

#[tokio::test]
async fn a_bulk_at_the_limit_is_accepted() {
    let port = common::start_server_with_input_limits(limits(MIB, 4 * MIB));
    let mut stream = connect(port).await;
    let value = vec![b'x'; MIB];
    send(&mut stream, &request(&[b"ECHO", &value])).await;
    let header = format!("${MIB}\r\n");
    let reply = read_reply(&mut stream, header.len() + MIB + 2).await;
    assert!(reply.starts_with(header.as_bytes()));
}

#[tokio::test]
async fn an_unfinished_bulk_past_the_query_buffer_limit_closes_the_connection() {
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let mut stream = connect(port).await;
    send(&mut stream, b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$3000000\r\n").await;
    send(&mut stream, &vec![b'x'; MIB + 1]).await;
    // As in Redis, the client gets no reply.
    assert_eq!(read_to_close(&mut stream).await, b"");
    assert!(!exists(port, "k").await);
}

#[tokio::test]
async fn commands_queued_in_multi_count_against_the_query_buffer_limit() {
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let value = vec![b'x'; 400 * 1024];
    let set = request(&[b"SET", b"k", &value]);
    let mut stream = connect(port).await;
    send(&mut stream, &request(&[b"MULTI"])).await;
    assert_eq!(read_reply(&mut stream, 5).await, b"+OK\r\n");
    for _ in 0..2 {
        send(&mut stream, &set).await;
        assert_eq!(read_reply(&mut stream, 9).await, b"+QUEUED\r\n");
    }
    // The third would take the queue past the limit.
    send(&mut stream, &set).await;
    send(&mut stream, &request(&[b"EXEC"])).await;
    assert_eq!(read_to_close(&mut stream).await, b"");
    assert!(!exists(port, "k").await);
}

#[tokio::test]
async fn an_unfinished_bulk_counts_with_the_queued_commands() {
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let value = vec![b'x'; 400 * 1024];
    let mut stream = connect(port).await;
    send(&mut stream, &request(&[b"MULTI"])).await;
    assert_eq!(read_reply(&mut stream, 5).await, b"+OK\r\n");
    for _ in 0..2 {
        send(&mut stream, &request(&[b"SET", b"k", &value])).await;
        assert_eq!(read_reply(&mut stream, 9).await, b"+QUEUED\r\n");
    }
    // Under the limit alone, but not with the queue.
    send(&mut stream, b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$400000\r\n").await;
    send(&mut stream, &value[..300 * 1024]).await;
    assert_eq!(read_to_close(&mut stream).await, b"");
}

#[tokio::test]
async fn a_pipelined_transaction_past_the_limit_never_runs() {
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let value = vec![b'x'; 400 * 1024];
    let mut pipeline = request(&[b"MULTI"]);
    for _ in 0..3 {
        pipeline.extend_from_slice(&request(&[b"SET", b"k", &value]));
    }
    pipeline.extend_from_slice(&request(&[b"EXEC"]));
    let mut stream = connect(port).await;
    send(&mut stream, &pipeline).await;
    let replies = read_to_close(&mut stream).await;
    assert!(!replies.windows(2).any(|w| w == b"*3"), "{replies:?}");
    assert!(!exists(port, "k").await);
}

#[tokio::test]
async fn exec_and_discard_empty_the_queue() {
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let value = vec![b'x'; 400 * 1024];
    let set = request(&[b"SET", b"k", &value]);
    let mut stream = connect(port).await;
    for end in [&b"EXEC"[..], b"DISCARD", b"EXEC"] {
        send(&mut stream, &request(&[b"MULTI"])).await;
        assert_eq!(read_reply(&mut stream, 5).await, b"+OK\r\n");
        for _ in 0..2 {
            send(&mut stream, &set).await;
            assert_eq!(read_reply(&mut stream, 9).await, b"+QUEUED\r\n");
        }
        send(&mut stream, &request(&[end])).await;
        let expected: &[u8] = if end == b"EXEC" {
            b"*2\r\n+OK\r\n+OK\r\n"
        } else {
            b"+OK\r\n"
        };
        assert_eq!(read_reply(&mut stream, expected.len()).await, expected);
    }
}

#[tokio::test]
async fn config_get_reports_the_limits() {
    let port = common::start_server(None);
    let mut stream = connect(port).await;
    for (name, value) in [
        ("proto-max-bulk-len", "536870912"),
        ("client-query-buffer-limit", "1073741824"),
    ] {
        send(&mut stream, &request(&[b"CONFIG", b"GET", name.as_bytes()])).await;
        let expected = format!(
            "*2\r\n${}\r\n{name}\r\n${}\r\n{value}\r\n",
            name.len(),
            value.len()
        );
        assert_eq!(
            read_reply(&mut stream, expected.len()).await,
            expected.as_bytes()
        );
    }
}

#[tokio::test]
async fn a_client_that_does_not_read_is_closed_at_the_limit() {
    const GETS: usize = 64;
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let value = vec![b'x'; 900 * 1024];
    let mut stream = connect(port).await;
    send(&mut stream, &request(&[b"SET", b"k", &value])).await;
    assert_eq!(read_reply(&mut stream, 5).await, b"+OK\r\n");
    // Far more replies than the socket buffers hold, left unread.
    let reply_len = format!("${}\r\n", value.len()).len() + value.len() + 2;
    let mut gets = Vec::new();
    for _ in 0..GETS {
        gets.extend_from_slice(&request(&[b"GET", b"k"]));
    }
    send(&mut stream, &gets).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Sent on its own task: without I/O threads the server reads it only
    // once the replies are read.
    let (mut reader, mut writer) = stream.into_split();
    let sent = tokio::spawn(async move {
        let _ = writer
            .write_all(b"*3\r\n$3\r\nSET\r\n$1\r\nj\r\n$3000000\r\n")
            .await;
        let _ = writer.write_all(&vec![b'x'; MIB + 1]).await;
        writer
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let received = read_to_close(&mut reader).await.len();
    drop(sent.await.unwrap());
    if std::env::var("REDIS_RS_TEST_IO_THREADS").is_ok_and(|n| n != "1") {
        // The I/O thread reads while replies wait, so it sees the limit
        // and drops the replies still queued, as Redis frees the client.
        assert!(received < GETS * reply_len, "{received}");
    } else {
        // The command thread reads nothing until the replies are written.
        assert_eq!(received, GETS * reply_len);
    }
}
