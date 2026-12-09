//! Limits on what a client can make the server buffer, as Redis'
//! `proto-max-bulk-len` and `client-query-buffer-limit`.

mod common;

use std::time::Duration;

use common::{array, bulk, err, ok, simple, Client, Value};
use redis_rs::InputLimits;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const MIB: usize = 1024 * 1024;

fn limits(max_bulk_len: usize, query_buffer: usize) -> InputLimits {
    InputLimits {
        max_bulk_len,
        query_buffer,
    }
}

/// A value of `len` bytes, sent as one argument.
fn value(len: usize) -> String {
    "x".repeat(len)
}

/// Connect and write `bytes` in one go, ignoring a failure: the server may
/// close the connection before it has read them all.
async fn send_lossy(port: u16, bytes: &[u8]) -> Client {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let _ = stream.write_all(bytes).await;
    stream.into()
}

/// Check that the server closed `client` without sending anything more.
async fn expect_silent_close(client: &mut Client) {
    let (bytes, _) = client.read_to_close().await;
    assert_eq!(String::from_utf8_lossy(&bytes), "");
}

/// Check, on a new connection, that `key` was never set.
async fn expect_unset(port: u16, key: &str) {
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["GET", key]).await, Value::Null);
    client.finish().await;
}

/// Open a transaction and queue two SETs of 400 KiB.
async fn queue_two_sets(client: &mut Client, value: &str) {
    assert_eq!(client.call(&["MULTI"]).await, ok());
    for _ in 0..2 {
        assert_eq!(client.call(&["SET", "k", value]).await, simple("QUEUED"));
    }
}

#[tokio::test]
async fn a_bulk_over_the_limit_is_a_protocol_error() {
    let port = common::start_server_with_input_limits(limits(MIB, 4 * MIB));
    let mut client = Client::connect(port).await;
    // Rejected from the header alone, before the data arrives.
    let header = format!("*2\r\n$4\r\nECHO\r\n${}\r\n", MIB + 1);
    client.raw_write(header.as_bytes()).await;
    assert_eq!(
        client.reply().await,
        err("ERR Protocol error: invalid bulk length")
    );
    expect_silent_close(&mut client).await;
}

#[tokio::test]
async fn a_bulk_at_the_limit_is_accepted() {
    let port = common::start_server_with_input_limits(limits(MIB, 4 * MIB));
    let mut client = Client::connect(port).await;
    let value = value(MIB);
    assert_eq!(client.call(&["ECHO", &value]).await, bulk(&value));
    client.finish().await;
}

#[tokio::test]
async fn an_unfinished_bulk_past_the_query_buffer_limit_closes_the_connection() {
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let mut bytes = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$3000000\r\n".to_vec();
    bytes.resize(bytes.len() + MIB + 1, b'x');
    let mut client = send_lossy(port, &bytes).await;
    // As in Redis, the client gets no reply.
    expect_silent_close(&mut client).await;
    expect_unset(port, "k").await;
}

#[tokio::test]
async fn commands_queued_in_multi_count_against_the_query_buffer_limit() {
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let value = value(400 * 1024);
    let mut client = Client::connect(port).await;
    queue_two_sets(&mut client, &value).await;
    // The third would take the queue past the limit.
    client.send(&["SET", "k", &value]).await;
    expect_silent_close(&mut client).await;
    expect_unset(port, "k").await;
}

#[tokio::test]
async fn an_unfinished_bulk_counts_with_the_queued_commands() {
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let value = value(400 * 1024);
    let mut client = Client::connect(port).await;
    queue_two_sets(&mut client, &value).await;
    // Under the limit alone, but one byte past it with the queue (the
    // arguments of two `SET k <value>`), so it is all sent before the
    // server can close.
    let queued = 2 * ("SET".len() + "k".len() + value.len());
    let mut partial = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$400000\r\n".to_vec();
    partial.resize(MIB - queued + 1, b'x');
    client.raw_write(&partial).await;
    expect_silent_close(&mut client).await;
}

#[tokio::test]
async fn a_pipelined_transaction_past_the_limit_never_runs() {
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let value = value(400 * 1024);
    let set: &[&str] = &["SET", "k", &value];
    let mut pipeline = common::encode(&["MULTI"]);
    for _ in 0..3 {
        pipeline.extend(common::encode(set));
    }
    pipeline.extend(common::encode(&["EXEC"]));
    let mut client = send_lossy(port, &pipeline).await;
    let (replies, _) = client.read_to_close().await;
    assert!(!replies.windows(2).any(|w| w == b"*3"), "{replies:?}");
    expect_unset(port, "k").await;
}

#[tokio::test]
async fn exec_and_discard_empty_the_queue() {
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let value = value(400 * 1024);
    let mut client = Client::connect(port).await;
    for end in ["EXEC", "DISCARD", "EXEC"] {
        queue_two_sets(&mut client, &value).await;
        let expected = if end == "EXEC" {
            array(vec![ok(), ok()])
        } else {
            ok()
        };
        assert_eq!(client.call(&[end]).await, expected);
    }
    client.finish().await;
}

#[tokio::test]
async fn config_get_reports_the_limits() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    for (name, value) in [
        ("proto-max-bulk-len", "536870912"),
        ("client-query-buffer-limit", "1073741824"),
    ] {
        assert_eq!(
            client.call(&["CONFIG", "GET", name]).await,
            array(vec![bulk(name), bulk(value)])
        );
    }
    client.finish().await;
}

#[tokio::test]
async fn a_client_that_does_not_read_is_closed_at_the_limit() {
    const GETS: usize = 64;
    let port = common::start_server_with_input_limits(limits(4 * MIB, MIB));
    let value = value(900 * 1024);
    // A raw stream, as the test writes on one task while it reads on another.
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    stream
        .write_all(&common::encode(&["SET", "k", &value]))
        .await
        .unwrap();
    let mut reply = [0; 5];
    stream.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"+OK\r\n");
    // Far more replies than the socket buffers hold, left unread.
    let reply_len = format!("${}\r\n", value.len()).len() + value.len() + 2;
    let gets: Vec<u8> = (0..GETS)
        .flat_map(|_| common::encode(&["GET", "k"]))
        .collect();
    stream.write_all(&gets).await.unwrap();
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
    let mut received = 0;
    let read = tokio::time::timeout(Duration::from_secs(10), async {
        let mut buf = vec![0; 64 * 1024];
        while let Ok(n @ 1..) = reader.read(&mut buf).await {
            received += n;
        }
    });
    read.await.expect("the server should close the connection");
    drop(sent.await.unwrap());
    if std::env::var("REDIS_RS_TEST_IO_THREADS").is_ok_and(|n| n != "1") {
        // The I/O thread reads while replies wait, so it sees the limit
        // and drops the replies still queued, as Redis frees the client.
        assert!(received < GETS * reply_len, "{received}");
    } else {
        // The command thread reads nothing until the replies are written.
        assert_eq!(received, GETS * reply_len);
    }
    expect_unset(port, "j").await;
}

/// Poll `client` until `key` has a value, and return it.
async fn wait_for_key(client: &mut Client, key: &str) -> Value {
    for _ in 0..250 {
        let reply = client.call(&["GET", key]).await;
        if reply != Value::Null {
            return reply;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{key} never reached the replica");
}

#[tokio::test]
async fn a_replica_takes_more_from_its_leader_than_from_a_client() {
    let leader = common::start_server_with_input_limits(limits(4 * MIB, 8 * MIB));
    let replica = common::start_replica_with_input_limits(leader, limits(MIB, MIB));
    let mut writer = Client::connect(leader).await;
    let mut reader = Client::connect(replica).await;
    // Once the marker arrives, the replica is past its full resync, so the
    // large value comes in the replication stream, not the snapshot.
    assert_eq!(writer.call(&["SET", "marker", "1"]).await, ok());
    assert_eq!(wait_for_key(&mut reader, "marker").await, bulk("1"));
    let value = value(2 * MIB);
    assert_eq!(writer.call(&["SET", "k", &value]).await, ok());
    // As Redis exempts its master link, the replica applies a write that
    // its own clients could not send.
    assert_eq!(wait_for_key(&mut reader, "k").await, bulk(&value));
    writer.finish().await;
    reader.finish().await;
}

#[tokio::test]
async fn a_negative_argument_count_is_skipped_as_redis_does() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    // Redis reads any count of zero or below that fits a `long long` as an
    // empty request, and runs what follows.
    client
        .raw_write(b"*-5\r\n*-9223372036854775808\r\n*1\r\n$4\r\nPING\r\n")
        .await;
    assert_eq!(client.reply().await, simple("PONG"));
    client.finish().await;

    // A count below that, or with a leading zero, is still an error.
    for header in ["*-9223372036854775809\r\n", "*-0\r\n", "*-05\r\n"] {
        let mut client = Client::connect(port).await;
        client.raw_write(header.as_bytes()).await;
        assert_eq!(
            client.reply().await,
            err("ERR Protocol error: invalid multibulk length"),
            "{header:?}"
        );
        expect_silent_close(&mut client).await;
    }
}
