mod common;

use resp::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn build_command(parts: &[&str]) -> Value {
    Value::Array(parts.iter().map(|s| Value::Bulk(s.to_string())).collect())
}

async fn send_pipeline(stream: &mut TcpStream, commands: &[Value]) {
    for cmd in commands {
        stream.write_all(&cmd.encode()).await.unwrap();
    }
}

async fn send_raw(stream: &mut TcpStream, data: &str) {
    stream.write_all(data.as_bytes()).await.unwrap();
}

/// Read exactly `len` reply bytes, failing after 5s.
async fn read_exact_reply(stream: &mut TcpStream, len: usize) -> Vec<u8> {
    let mut reply = vec![0u8; len];
    tokio::time::timeout(
        tokio::time::Duration::from_secs(5),
        stream.read_exact(&mut reply),
    )
    .await
    .unwrap()
    .unwrap();
    reply
}

async fn read_response(stream: &mut TcpStream) -> String {
    // Wait a bit for responses to be written
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    let mut result = Vec::new();
    let mut buf = vec![0u8; 65536];

    // Read in a loop until no more data is immediately available
    loop {
        match tokio::time::timeout(
            tokio::time::Duration::from_millis(100),
            stream.read(&mut buf),
        )
        .await
        {
            Ok(Ok(n)) if n > 0 => {
                result.extend_from_slice(&buf[..n]);
                // If we got a full buffer, there might be more
                if n < buf.len() {
                    break;
                }
            }
            Ok(Ok(_) | Err(_)) | Err(_) => break,
        }
    }

    String::from_utf8_lossy(&result).to_string()
}

#[tokio::test]
async fn test_basic_pipelining() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let commands = vec![
        build_command(&["SET", "key1", "value1"]),
        build_command(&["SET", "key2", "value2"]),
        build_command(&["SET", "key3", "value3"]),
    ];

    send_pipeline(&mut stream, &commands).await;
    let response = read_response(&mut stream).await;

    assert_eq!(response.matches("+OK\r\n").count(), 3);
}

#[tokio::test]
async fn test_pipelined_get_responses() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let setup = vec![
        build_command(&["SET", "foo", "bar"]),
        build_command(&["SET", "baz", "qux"]),
    ];
    send_pipeline(&mut stream, &setup).await;
    let _ = read_response(&mut stream).await;

    let commands = vec![
        build_command(&["GET", "foo"]),
        build_command(&["GET", "baz"]),
        build_command(&["GET", "missing"]),
    ];

    send_pipeline(&mut stream, &commands).await;
    let response = read_response(&mut stream).await;

    assert!(response.contains("$3\r\nbar\r\n"));
    assert!(response.contains("$3\r\nqux\r\n"));
    assert!(response.contains("$-1\r\n")); // null for missing key
}

#[tokio::test]
async fn test_pipelining_preserves_order() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let commands = vec![
        build_command(&["SET", "num", "10"]),
        build_command(&["GET", "num"]),
        build_command(&["INCR", "num"]),
        build_command(&["GET", "num"]),
    ];

    send_pipeline(&mut stream, &commands).await;
    let response = read_response(&mut stream).await;

    let expected = "+OK\r\n$2\r\n10\r\n:11\r\n$2\r\n11\r\n";
    assert_eq!(response, expected);
}

#[tokio::test]
async fn test_partial_command_buffering() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let cmd = build_command(&["SET", "key", "value"]);
    let encoded = cmd.encode();
    let split_point = encoded.len() - 10;

    send_raw(
        &mut stream,
        &String::from_utf8_lossy(&encoded[..split_point]),
    )
    .await;
    tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;

    send_raw(
        &mut stream,
        &String::from_utf8_lossy(&encoded[split_point..]),
    )
    .await;

    let response = read_response(&mut stream).await;
    assert!(response.contains("+OK\r\n"));
}

#[tokio::test]
async fn test_mixed_commands_pipeline() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let commands = vec![
        build_command(&["PING"]),
        build_command(&["ECHO", "hello"]),
        build_command(&["SET", "x", "5"]),
        build_command(&["INCR", "x"]),
        build_command(&["PING"]),
    ];

    send_pipeline(&mut stream, &commands).await;
    let response = read_response(&mut stream).await;

    assert!(response.contains("+PONG\r\n"));
    assert!(response.contains("$5\r\nhello\r\n"));
    assert!(response.contains("+OK\r\n"));
    assert!(response.contains(":6\r\n"));
}

#[tokio::test]
async fn test_large_pipeline() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let commands: Vec<Value> = (0..100)
        .map(|i| build_command(&["SET", &format!("key{i}"), &format!("value{i}")]))
        .collect();

    send_pipeline(&mut stream, &commands).await;

    // Wait for all responses
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    let response = read_response(&mut stream).await;

    assert_eq!(response.matches("+OK\r\n").count(), 100);
}

#[tokio::test]
async fn test_error_in_pipeline() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let commands = vec![
        build_command(&["SET", "a", "1"]),
        build_command(&["INCR", "a"]),
        build_command(&["INCR", "a"]),
    ];

    send_pipeline(&mut stream, &commands).await;
    let response = read_response(&mut stream).await;

    assert!(response.contains("+OK\r\n"));
    assert!(response.contains(":2\r\n"));
    assert!(response.contains(":3\r\n"));
}

#[tokio::test]
async fn test_get_inside_transaction_is_queued() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let commands = vec![
        build_command(&["SET", "foo", "bar"]),
        build_command(&["MULTI"]),
        build_command(&["GET", "foo"]),
        build_command(&["GET", "missing"]),
        build_command(&["EXEC"]),
        build_command(&["get", "foo"]),
    ];
    send_pipeline(&mut stream, &commands).await;
    let response = read_response(&mut stream).await;

    assert_eq!(
        response,
        "+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n$3\r\nbar\r\n$-1\r\n$3\r\nbar\r\n"
    );
}

#[tokio::test]
async fn test_protocol_error_after_valid_commands() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    // A valid PING followed by bytes that are not RESP.
    send_raw(&mut stream, "*1\r\n$4\r\nPING\r\n?garbage\r\n").await;
    // The server closes the connection after the error, so read to EOF.
    let mut response = Vec::new();
    tokio::time::timeout(
        tokio::time::Duration::from_secs(5),
        stream.read_to_end(&mut response),
    )
    .await
    .unwrap()
    .unwrap();

    let response = String::from_utf8_lossy(&response);
    assert!(
        response.starts_with("+PONG\r\n-ERR Protocol error"),
        "{response:?}"
    );
}

#[tokio::test]
async fn test_empty_array_is_ignored() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    send_raw(&mut stream, "*0\r\n*1\r\n$4\r\nPING\r\n").await;
    let response = read_response(&mut stream).await;

    assert_eq!(response, "+PONG\r\n");
}

#[tokio::test]
async fn test_unknown_command_quotes_plain_args() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    send_pipeline(&mut stream, &[build_command(&["FOO", "a", "b"])]).await;
    let response = read_response(&mut stream).await;

    assert_eq!(
        response,
        "-ERR unknown command 'FOO', with args beginning with: 'a' 'b'\r\n"
    );
}

#[tokio::test]
async fn test_set_with_px_and_large_value() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    // Larger than one read buffer, so the request arrives in several reads.
    let value = "x".repeat(40_000);
    send_pipeline(
        &mut stream,
        &[
            build_command(&["SET", "big", &value, "PX", "60000"]),
            build_command(&["GET", "big"]),
        ],
    )
    .await;
    let expected = format!("+OK\r\n$40000\r\n{value}\r\n");
    assert_eq!(
        read_exact_reply(&mut stream, expected.len()).await,
        expected.as_bytes()
    );
}

#[tokio::test]
async fn test_subscribed_pipeline_keeps_reply_order() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    send_raw(&mut stream, "*2\r\n$9\r\nSUBSCRIBE\r\n$1\r\na\r\n").await;
    let subscribed = "*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n";
    assert_eq!(
        read_exact_reply(&mut stream, subscribed.len()).await,
        subscribed.as_bytes()
    );

    send_raw(
        &mut stream,
        "*1\r\n$4\r\nPING\r\n*2\r\n$9\r\nSUBSCRIBE\r\n$1\r\nb\r\n",
    )
    .await;
    let expected = "*2\r\n$4\r\npong\r\n$0\r\n\r\n*3\r\n$9\r\nsubscribe\r\n$1\r\nb\r\n:2\r\n";
    assert_eq!(
        read_exact_reply(&mut stream, expected.len()).await,
        expected.as_bytes()
    );
}

#[tokio::test]
async fn test_binary_and_shared_values_round_trip() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    // Non-UTF-8 value, then a value large enough to be sent by reference,
    // interleaved with small replies so the vectored write must keep order.
    let mut request = b"*3\r\n$3\r\nSET\r\n$3\r\nbin\r\n$3\r\n\xff\x00\xfe\r\n".to_vec();
    request.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nbin\r\n");
    let big = "b".repeat(2000);
    request.extend_from_slice(
        format!("*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n$2000\r\n{big}\r\n").as_bytes(),
    );
    request.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n*1\r\n$4\r\nPING\r\n");
    request.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n");
    stream.write_all(&request).await.unwrap();

    let mut expected = b"+OK\r\n$3\r\n\xff\x00\xfe\r\n+OK\r\n".to_vec();
    for reply in [
        format!("$2000\r\n{big}\r\n+PONG\r\n"),
        format!("$2000\r\n{big}\r\n"),
    ] {
        expected.extend_from_slice(reply.as_bytes());
    }
    assert_eq!(
        read_exact_reply(&mut stream, expected.len()).await,
        expected
    );
}

#[tokio::test]
async fn test_subscribe_inside_multi_is_rejected() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    send_raw(
        &mut stream,
        "*1\r\n$5\r\nMULTI\r\n*2\r\n$9\r\nSUBSCRIBE\r\n$1\r\na\r\n*1\r\n$4\r\nEXEC\r\n",
    )
    .await;
    let expected = "+OK\r\n-ERR Command not allowed inside a transaction\r\n*0\r\n";
    assert_eq!(
        read_exact_reply(&mut stream, expected.len()).await,
        expected.as_bytes()
    );
}

#[tokio::test]
async fn replies_before_a_blocking_command_are_not_held_back() {
    let port = common::start_server(None);
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    send_pipeline(
        &mut client,
        &[
            build_command(&["PING"]),
            build_command(&["BLPOP", "empty", "10"]),
        ],
    )
    .await;
    // PONG arrives while BLPOP is still waiting, well before its timeout.
    assert_eq!(read_exact_reply(&mut client, 7).await, b"+PONG\r\n");
}

#[tokio::test]
async fn blocking_commands_do_not_block_inside_exec() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let commands = vec![
        build_command(&["RPUSH", "l", "a"]),
        build_command(&["MULTI"]),
        build_command(&["BLPOP", "empty", "l", "0"]),
        build_command(&["BLPOP", "empty", "0"]),
        build_command(&["XREAD", "BLOCK", "0", "STREAMS", "s", "$"]),
        build_command(&["WAIT", "1", "0"]),
        build_command(&["EXEC"]),
    ];
    send_pipeline(&mut stream, &commands).await;
    let response = read_response(&mut stream).await;

    assert_eq!(
        response,
        ":1\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n\
         *4\r\n*2\r\n$1\r\nl\r\n$1\r\na\r\n*-1\r\n*-1\r\n:0\r\n"
    );
}

#[tokio::test]
async fn nested_multi_and_negative_blpop_timeout_are_rejected() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let commands = vec![
        build_command(&["BLPOP", "l", "-1"]),
        build_command(&["BLPOP", "l", "-inf"]),
        build_command(&["BLPOP", "l", "inf"]),
        build_command(&["BLPOP", "l", "1e20"]),
        build_command(&["MULTI"]),
        build_command(&["MULTI"]),
        build_command(&["DISCARD"]),
    ];
    send_pipeline(&mut stream, &commands).await;
    let response = read_response(&mut stream).await;

    assert_eq!(
        response,
        "-ERR timeout is negative\r\n-ERR timeout is negative\r\n\
         -ERR timeout is out of range\r\n-ERR timeout is out of range\r\n+OK\r\n-ERR MULTI calls can not be nested\r\n+OK\r\n"
    );
}

#[tokio::test]
async fn zadd_with_a_bad_score_changes_nothing() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let commands = vec![
        build_command(&["ZADD", "z", "1", "a", "bad", "b"]),
        build_command(&["TYPE", "z"]),
    ];
    send_pipeline(&mut stream, &commands).await;
    let response = read_response(&mut stream).await;

    assert!(response.starts_with('-'), "{response}");
    assert!(response.ends_with("\r\n+none\r\n"), "{response}");
}

#[tokio::test]
async fn zadd_rejects_a_nan_score() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    send_pipeline(&mut stream, &[build_command(&["ZADD", "z", "nan", "m"])]).await;
    assert_eq!(
        read_response(&mut stream).await,
        "-ERR value is not a valid float\r\n"
    );
}

#[tokio::test]
async fn test_xread_answers_each_stream_argument() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    send_pipeline(
        &mut stream,
        &[
            build_command(&["XADD", "s", "1-1", "f", "v"]),
            build_command(&["XADD", "s", "2-1", "f", "v"]),
            build_command(&["XREAD", "STREAMS", "s", "s", "0-0", "1-1"]),
        ],
    )
    .await;
    let entry = |id: &str| {
        format!(
            "*2\r\n${}\r\n{id}\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n",
            id.len()
        )
    };
    let expected = format!(
        "$3\r\n1-1\r\n$3\r\n2-1\r\n*2\r\n*2\r\n$1\r\ns\r\n*2\r\n{}{}*2\r\n$1\r\ns\r\n*1\r\n{}",
        entry("1-1"),
        entry("2-1"),
        entry("2-1")
    );
    assert_eq!(
        String::from_utf8(read_exact_reply(&mut stream, expected.len()).await).unwrap(),
        expected
    );
}

/// Block a client in `BLPOP k 0`, followed by `then`, and close it.
async fn close_while_blocked(port: u16, then: &[Value]) {
    let mut blocked = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    send_pipeline(&mut blocked, &[build_command(&["BLPOP", "k", "0"])]).await;
    send_pipeline(&mut blocked, then).await;
    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
    drop(blocked);
    // Long enough for the server to see the close.
    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
}

/// Push to `k` from a new client and pop it back: the value must still be
/// there, not taken by a `BLPOP` whose client is gone.
async fn push_then_pop(port: u16) -> String {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    send_pipeline(&mut stream, &[build_command(&["RPUSH", "k", "v"])]).await;
    let mut reply = read_exact_reply(&mut stream, ":1\r\n".len()).await;
    // Separately, so a waiter woken by the push would run first.
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    send_pipeline(&mut stream, &[build_command(&["LPOP", "k"])]).await;
    reply.extend(read_exact_reply(&mut stream, "$1\r\nv\r\n".len()).await);
    String::from_utf8(reply).unwrap()
}

#[tokio::test]
async fn test_blpop_of_a_closed_client_takes_nothing() {
    let port = common::start_server(None);
    close_while_blocked(port, &[]).await;
    assert_eq!(push_then_pop(port).await, ":1\r\n$1\r\nv\r\n");
}

#[tokio::test]
async fn test_blpop_behind_an_unread_reply_of_a_closed_client_takes_nothing() {
    let port = common::start_server(None);
    let mut setter = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    let value = "x".repeat(32 * 1024 * 1024);
    send_pipeline(&mut setter, &[build_command(&["SET", "big", &value])]).await;
    assert_eq!(read_exact_reply(&mut setter, 5).await, b"+OK\r\n");

    // A reply too large to write while the client does not read it, then
    // a blocked command: the close must still be seen behind both.
    let mut blocked = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    send_pipeline(
        &mut blocked,
        &[
            build_command(&["GET", "big"]),
            build_command(&["BLPOP", "k", "0"]),
        ],
    )
    .await;
    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
    let (_reader, writer) = blocked.into_split();
    drop(writer);
    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
    assert_eq!(push_then_pop(port).await, ":1\r\n$1\r\nv\r\n");
}

#[tokio::test]
async fn test_blpop_of_a_closed_client_with_pipelined_requests_takes_nothing() {
    let port = common::start_server(None);
    close_while_blocked(port, &[build_command(&["SET", "after", "1"])]).await;
    assert_eq!(push_then_pop(port).await, ":1\r\n$1\r\nv\r\n");

    // As in Redis, requests sent after the blocked one are not run.
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    send_pipeline(&mut stream, &[build_command(&["GET", "after"])]).await;
    assert_eq!(read_exact_reply(&mut stream, 5).await, b"$-1\r\n");
}

#[tokio::test]
async fn test_blpop_of_a_client_that_sends_much_and_closes_takes_nothing() {
    let port = common::start_server(None);
    let mut blocked = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    send_pipeline(&mut blocked, &[build_command(&["BLPOP", "k", "0"])]).await;
    // More than the server reads ahead of a blocked command, so a close
    // behind it cannot be seen; the server drops the client instead, as
    // Redis does past its query buffer limit.
    let value = "x".repeat(17 * 1024 * 1024);
    let (mut reader, mut writer) = blocked.into_split();
    let write = tokio::spawn(async move {
        let _ = writer
            .write_all(&build_command(&["SET", "big", &value]).encode())
            .await;
        drop(writer);
    });
    let mut buf = [0; 64];
    let closed = tokio::time::timeout(tokio::time::Duration::from_secs(5), reader.read(&mut buf))
        .await
        .expect("the server kept the client");
    assert!(matches!(closed, Ok(0) | Err(_)));
    write.await.unwrap();
    assert_eq!(push_then_pop(port).await, ":1\r\n$1\r\nv\r\n");
}

#[tokio::test]
async fn test_blpop_of_a_client_that_sends_garbage_and_closes_takes_nothing() {
    let port = common::start_server(None);
    // A malformed request after the blocked one must not hide the close.
    let mut blocked = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    send_pipeline(&mut blocked, &[build_command(&["BLPOP", "k", "0"])]).await;
    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
    send_raw(&mut blocked, "*x\r\n").await;
    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
    drop(blocked);
    tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
    assert_eq!(push_then_pop(port).await, ":1\r\n$1\r\nv\r\n");
}

#[tokio::test]
async fn test_xread_without_block_runs_before_a_half_close() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    send_pipeline(
        &mut stream,
        &[
            build_command(&["XREAD", "STREAMS", "missing", "0-0"]),
            build_command(&["SET", "after", "1"]),
        ],
    )
    .await;
    stream.shutdown().await.unwrap();
    let expected = "*-1\r\n+OK\r\n";
    assert_eq!(
        read_exact_reply(&mut stream, expected.len()).await,
        expected.as_bytes()
    );
}

#[tokio::test]
async fn test_requests_sent_before_a_half_close_are_run() {
    let port = common::start_server(None);
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    let writes: Vec<_> = (0..1000)
        .map(|i| build_command(&["SET", &format!("key{i}"), "v"]))
        .collect();
    send_pipeline(&mut stream, &writes).await;
    // The server sees the close while it still runs the requests, which
    // it must finish and answer.
    stream.shutdown().await.unwrap();
    assert_eq!(
        read_exact_reply(&mut stream, writes.len() * 5).await,
        "+OK\r\n".repeat(writes.len()).as_bytes()
    );
}
