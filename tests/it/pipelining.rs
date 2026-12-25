use crate::common;

use std::time::Duration;

use common::{bulk, encode, err, int, ok, simple, Client, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::sleep;

#[tokio::test]
async fn test_basic_pipelining() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["SET", "key1", "value1"],
            &["SET", "key2", "value2"],
            &["SET", "key3", "value3"],
        ])
        .await;
    client.expect_raw("+OK\r\n+OK\r\n+OK\r\n").await;
    client.finish().await;
}

#[tokio::test]
async fn test_pipelined_get_responses() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[&["SET", "foo", "bar"], &["SET", "baz", "qux"]])
        .await;
    client.expect_raw("+OK\r\n+OK\r\n").await;

    client
        .send_many(&[&["GET", "foo"], &["GET", "baz"], &["GET", "missing"]])
        .await;
    // Null for the missing key.
    client.expect_raw("$3\r\nbar\r\n$3\r\nqux\r\n$-1\r\n").await;
    client.finish().await;
}

#[tokio::test]
async fn test_pipelining_preserves_order() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["SET", "num", "10"],
            &["GET", "num"],
            &["INCR", "num"],
            &["GET", "num"],
        ])
        .await;
    client
        .expect_raw("+OK\r\n$2\r\n10\r\n:11\r\n$2\r\n11\r\n")
        .await;
    client.finish().await;
}

#[tokio::test]
async fn test_partial_command_buffering() {
    let mut client = Client::connect(common::start_server(None)).await;
    let encoded = encode(&["SET", "key", "value"]);
    let split_point = encoded.len() - 10;

    client.raw_write(&encoded[..split_point]).await;
    sleep(Duration::from_millis(10)).await;
    client.raw_write(&encoded[split_point..]).await;
    client.expect_raw("+OK\r\n").await;
    client.finish().await;
}

#[tokio::test]
async fn test_mixed_commands_pipeline() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["PING"],
            &["ECHO", "hello"],
            &["SET", "x", "5"],
            &["INCR", "x"],
            &["PING"],
        ])
        .await;
    client
        .expect_raw("+PONG\r\n$5\r\nhello\r\n+OK\r\n:6\r\n+PONG\r\n")
        .await;
    client.finish().await;
}

#[tokio::test]
async fn test_large_pipeline() {
    let mut client = Client::connect(common::start_server(None)).await;
    let burst: Vec<u8> = (0..100)
        .flat_map(|i| encode(&["SET", &format!("key{i}"), &format!("value{i}")]))
        .collect();
    client.raw_write(&burst).await;
    client.expect_raw("+OK\r\n".repeat(100)).await;
    client.finish().await;
}

#[tokio::test]
async fn test_error_in_pipeline() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[&["SET", "a", "1"], &["INCR", "a"], &["INCR", "a"]])
        .await;
    client.expect_raw("+OK\r\n:2\r\n:3\r\n").await;
    client.finish().await;
}

#[tokio::test]
async fn test_get_inside_transaction_is_queued() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["SET", "foo", "bar"],
            &["MULTI"],
            &["GET", "foo"],
            &["GET", "missing"],
            &["EXEC"],
            &["get", "foo"],
        ])
        .await;
    client
        .expect_raw("+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n$3\r\nbar\r\n$-1\r\n$3\r\nbar\r\n")
        .await;
    client.finish().await;
}

#[tokio::test]
async fn test_protocol_error_after_valid_commands() {
    let mut client = Client::connect(common::start_server(None)).await;
    // A valid PING followed by an inline command with unbalanced quotes.
    client.raw_write(b"*1\r\n$4\r\nPING\r\n\"garbage\r\n").await;
    // The server closes the connection after the error, so read to EOF.
    let (response, end) = client.read_to_close().await;
    end.unwrap();
    let response = String::from_utf8_lossy(&response);
    assert!(
        response.starts_with("+PONG\r\n-ERR Protocol error"),
        "{response:?}"
    );
}

#[tokio::test]
async fn inline_commands_run_as_in_redis() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .raw_write(b"PING\r\n\r\nSET k \"a b\"\nGET k\r\nECHO '\\'x'\r\n")
        .await;
    client
        .expect_raw("+PONG\r\n+OK\r\n$3\r\na b\r\n$2\r\n'x\r\n")
        .await;
    // Redis skips the two bytes after a bulk string unread, and runs what
    // follows as an inline command.
    client.raw_write(b"*1\r\n$4\r\nPINGXXX\r\n").await;
    client
        .expect_raw("+PONG\r\n-ERR unknown command 'X'\r\n")
        .await;
    client.finish().await;
}

#[tokio::test]
async fn an_inline_command_too_big_is_a_protocol_error() {
    let mut client = Client::connect(common::start_server(None)).await;
    client.raw_write(&vec![b'a'; 64 * 1024 + 1]).await;
    let (response, end) = client.read_to_close().await;
    end.unwrap();
    assert_eq!(response, b"-ERR Protocol error: too big inline request\r\n");
}

#[tokio::test]
async fn test_empty_array_is_ignored() {
    let mut client = Client::connect(common::start_server(None)).await;
    client.raw_write(b"*0\r\n*1\r\n$4\r\nPING\r\n").await;
    // Replies keep request order, so a reply to `*0` would come first.
    client.expect_raw("+PONG\r\n").await;
    client.finish().await;
}

#[tokio::test]
async fn test_unknown_command_quotes_plain_args() {
    let mut client = Client::connect(common::start_server(None)).await;
    client.send(&["FOO", "a", "b"]).await;
    client
        .expect_raw("-ERR unknown command 'FOO', with args beginning with: 'a' 'b' \r\n")
        .await;
    client.finish().await;
}

#[tokio::test]
async fn test_set_with_px_and_large_value() {
    let mut client = Client::connect(common::start_server(None)).await;
    // Larger than one read buffer, so the request arrives in several reads.
    let value = "x".repeat(40_000);
    client
        .send_many(&[&["SET", "big", &value, "PX", "60000"], &["GET", "big"]])
        .await;
    client
        .expect_raw(format!("+OK\r\n$40000\r\n{value}\r\n"))
        .await;
}

#[tokio::test]
async fn test_subscribed_pipeline_keeps_reply_order() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .raw_write(b"*2\r\n$9\r\nSUBSCRIBE\r\n$1\r\na\r\n")
        .await;
    client
        .expect_raw("*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n")
        .await;

    client
        .raw_write(b"*1\r\n$4\r\nPING\r\n*2\r\n$9\r\nSUBSCRIBE\r\n$1\r\nb\r\n")
        .await;
    client
        .expect_raw("*2\r\n$4\r\npong\r\n$0\r\n\r\n*3\r\n$9\r\nsubscribe\r\n$1\r\nb\r\n:2\r\n")
        .await;
}

#[tokio::test]
async fn test_binary_and_shared_values_round_trip() {
    let mut client = Client::connect(common::start_server(None)).await;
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
    client.raw_write(&request).await;

    let mut expected = b"+OK\r\n$3\r\n\xff\x00\xfe\r\n+OK\r\n".to_vec();
    for reply in [
        format!("$2000\r\n{big}\r\n+PONG\r\n"),
        format!("$2000\r\n{big}\r\n"),
    ] {
        expected.extend_from_slice(reply.as_bytes());
    }
    client.expect_raw(expected).await;
}

#[tokio::test]
async fn subscribe_inside_multi_runs_at_exec() {
    // As Redis 8.12: `EXEC` declares one reply per command, but
    // `SUBSCRIBE` adds one per channel, and the client stays subscribed,
    // so a `PING` after it in the transaction replies as a subscriber's.
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[&["MULTI"], &["SUBSCRIBE", "a", "b"], &["PING"], &["EXEC"]])
        .await;
    client
        .expect_raw(
            "+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n\
             *3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n\
             *3\r\n$9\r\nsubscribe\r\n$1\r\nb\r\n:2\r\n\
             *2\r\n$4\r\npong\r\n$0\r\n\r\n",
        )
        .await;
    client.send(&["GET", "x"]).await;
    client
        .expect_raw(
            "-ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / \
             RESET are allowed in this context\r\n",
        )
        .await;
    // Commands after `SUBSCRIBE` in the same transaction still run, and
    // `UNSUBSCRIBE` with no subscription replies with a nil channel.
    client
        .send_many(&[
            &["UNSUBSCRIBE", "a", "b"],
            &["MULTI"],
            &["UNSUBSCRIBE"],
            &["SUBSCRIBE", "c"],
            &["GET", "x"],
            &["EXEC"],
        ])
        .await;
    client
        .expect_raw(
            "*3\r\n$11\r\nunsubscribe\r\n$1\r\na\r\n:1\r\n\
             *3\r\n$11\r\nunsubscribe\r\n$1\r\nb\r\n:0\r\n\
             +OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n\
             *3\r\n$11\r\nunsubscribe\r\n$-1\r\n:0\r\n\
             *3\r\n$9\r\nsubscribe\r\n$1\r\nc\r\n:1\r\n$-1\r\n",
        )
        .await;
}

#[tokio::test]
async fn messages_a_subscribe_in_exec_lets_in_follow_its_reply() {
    // As Redis 8.12: after the whole `EXEC` reply, even past an
    // `UNSUBSCRIBE` later in it.
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    client
        .send_many(&[
            &["MULTI"],
            &["SUBSCRIBE", "a"],
            &["PUBLISH", "a", "x"],
            &["UNSUBSCRIBE", "a"],
            &["EXEC"],
        ])
        .await;
    client
        .expect_raw(
            "+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n\
             *3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n:1\r\n\
             *3\r\n$11\r\nunsubscribe\r\n$1\r\na\r\n:0\r\n\
             *3\r\n$7\r\nmessage\r\n$1\r\na\r\n$1\r\nx\r\n",
        )
        .await;
    // A subscription that outlives the `EXEC` delivers what others publish.
    client
        .send_many(&[
            &["MULTI"],
            &["SUBSCRIBE", "a"],
            &["PUBLISH", "a", "x"],
            &["EXEC"],
        ])
        .await;
    client
        .expect_raw(
            "+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n\
             *3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n:1\r\n\
             *3\r\n$7\r\nmessage\r\n$1\r\na\r\n$1\r\nx\r\n",
        )
        .await;
    let mut publisher = Client::connect(port).await;
    assert_eq!(publisher.call(&["PUBLISH", "a", "y"]).await, int(1));
    client
        .expect_raw("*3\r\n$7\r\nmessage\r\n$1\r\na\r\n$1\r\ny\r\n")
        .await;
}

#[tokio::test]
async fn client_reply_off_keeps_what_a_subscribe_in_exec_pushes() {
    // As Redis 8.12, which drops the `EXEC` reply but pushes the
    // subscription changes, then the messages.
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["CLIENT", "REPLY", "OFF"],
            &["MULTI"],
            &["SUBSCRIBE", "a"],
            &["PUBLISH", "a", "x"],
            &["UNSUBSCRIBE", "a"],
            &["EXEC"],
            &["CLIENT", "REPLY", "ON"],
        ])
        .await;
    client
        .expect_raw(
            "*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n\
             *3\r\n$11\r\nunsubscribe\r\n$1\r\na\r\n:0\r\n\
             *3\r\n$7\r\nmessage\r\n$1\r\na\r\n$1\r\nx\r\n+OK\r\n",
        )
        .await;
}

#[tokio::test]
async fn client_reply_off_keeps_an_unsubscribe_in_exec_from_no_channel() {
    // As Redis 8.12, which pushes the nil-channel reply.
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["CLIENT", "REPLY", "OFF"],
            &["MULTI"],
            &["UNSUBSCRIBE"],
            &["EXEC"],
            &["CLIENT", "REPLY", "ON"],
        ])
        .await;
    client
        .expect_raw("*3\r\n$11\r\nunsubscribe\r\n$-1\r\n:0\r\n+OK\r\n")
        .await;
}

#[tokio::test]
async fn client_reply_off_in_exec_drops_only_the_replies_after_it() {
    // As Redis 8.12, which checks the reply mode as each reply is added:
    // the array header and the reply before `OFF` are sent.
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["MULTI"],
            &["SET", "k", "v"],
            &["CLIENT", "REPLY", "OFF"],
            &["GET", "k"],
            &["EXEC"],
            &["CLIENT", "REPLY", "ON"],
        ])
        .await;
    client
        .expect_raw("+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n+OK\r\n+OK\r\n")
        .await;
}

#[tokio::test]
async fn client_reply_on_in_exec_sends_the_replies_after_it() {
    // As Redis 8.12: the header of an `EXEC` that starts silenced is
    // dropped, but the replies after `ON` in it are sent.
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["CLIENT", "REPLY", "OFF"],
            &["MULTI"],
            &["CLIENT", "REPLY", "ON"],
            &["GET", "k"],
            &["EXEC"],
        ])
        .await;
    client.expect_raw("+OK\r\n$-1\r\n").await;
}

#[tokio::test]
async fn client_reply_skip_in_exec_skips_the_command_after_exec() {
    // As Redis 8.12, where `SKIP` takes effect once the command running,
    // the `EXEC`, ends.
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["MULTI"],
            &["CLIENT", "REPLY", "SKIP"],
            &["PING"],
            &["EXEC"],
            &["PING", "a"],
            &["PING", "b"],
        ])
        .await;
    client
        .expect_raw("+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+PONG\r\n$1\r\nb\r\n")
        .await;
}

#[tokio::test]
async fn client_reply_on_ends_a_skip_and_replies() {
    // As Redis 8.12, where `ON` clears the skip it was to be skipped by.
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["CLIENT", "REPLY", "SKIP"],
            &["CLIENT", "REPLY", "ON"],
            &["PING", "x"],
        ])
        .await;
    client.expect_raw("+OK\r\n$1\r\nx\r\n").await;
}

#[tokio::test]
async fn client_reply_on_in_exec_keeps_a_skip_asked_before_it() {
    // As Redis 8.12, where `ON` does not clear a `SKIP` that is to take
    // effect once the `EXEC` ends.
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["MULTI"],
            &["CLIENT", "REPLY", "SKIP"],
            &["CLIENT", "REPLY", "ON"],
            &["PING"],
            &["EXEC"],
            &["PING", "a"],
            &["PING", "b"],
        ])
        .await;
    client
        .expect_raw("+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n+OK\r\n+PONG\r\n$1\r\nb\r\n")
        .await;
}

#[tokio::test]
async fn client_reply_off_drops_an_exec_that_fails() {
    // As Redis 8.12, which drops the `EXECABORT` and the null reply.
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let mut other = Client::connect(port).await;
    assert_eq!(client.call(&["WATCH", "k"]).await, ok());
    assert_eq!(other.call(&["SET", "k", "v"]).await, ok());
    client
        .send_many(&[
            &["CLIENT", "REPLY", "OFF"],
            &["MULTI"],
            &["GET", "k"],
            &["EXEC"],
            &["MULTI"],
            &["NOSUCH"],
            &["EXEC"],
            &["CLIENT", "REPLY", "ON"],
        ])
        .await;
    client.expect_raw("+OK\r\n").await;
}

#[tokio::test]
async fn commands_in_exec_see_the_subscriptions_made_before_them() {
    // As Redis 8.12, where `CLIENT INFO` shows the subscription made
    // earlier in the same `EXEC`, and its end.
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["MULTI"],
            &["SUBSCRIBE", "a"],
            &["CLIENT", "INFO"],
            &["UNSUBSCRIBE", "a"],
            &["CLIENT", "INFO"],
        ])
        .await;
    assert_eq!(
        client.replies(5).await,
        vec![
            ok(),
            simple("QUEUED"),
            simple("QUEUED"),
            simple("QUEUED"),
            simple("QUEUED")
        ]
    );
    let Value::Array(replies) = client.call(&["EXEC"]).await else {
        panic!("EXEC did not reply with an array");
    };
    let info = |reply: &Value| match reply {
        Value::Bulk(info) => info.clone(),
        other => panic!("CLIENT INFO replied {other:?}"),
    };
    let subscribed = info(&replies[1]);
    assert!(subscribed.contains(" sub=1 "), "{subscribed}");
    assert!(subscribed.contains(" flags=P"), "{subscribed}");
    let unsubscribed = info(&replies[3]);
    assert!(unsubscribed.contains(" sub=0 "), "{unsubscribed}");
    assert!(!unsubscribed.contains(" flags=P"), "{unsubscribed}");
}

#[tokio::test]
async fn replies_before_a_blocking_command_are_not_held_back() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[&["PING"], &["BLPOP", "empty", "10"]])
        .await;
    // PONG arrives while BLPOP is still waiting, well before its timeout.
    client.expect_raw("+PONG\r\n").await;
}

#[tokio::test]
async fn blocking_commands_do_not_block_inside_exec() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["RPUSH", "l", "a"],
            &["MULTI"],
            &["BLPOP", "empty", "l", "0"],
            &["BLPOP", "empty", "0"],
            &["XREAD", "BLOCK", "0", "STREAMS", "s", "$"],
            &["WAIT", "1", "0"],
            &["EXEC"],
        ])
        .await;
    client
        .expect_raw(
            ":1\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n\
             *4\r\n*2\r\n$1\r\nl\r\n$1\r\na\r\n*-1\r\n*-1\r\n:0\r\n",
        )
        .await;
    client.finish().await;
}

#[tokio::test]
async fn nested_multi_and_negative_blpop_timeout_are_rejected() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["BLPOP", "l", "-1"],
            &["BLPOP", "l", "-inf"],
            &["BLPOP", "l", "inf"],
            &["BLPOP", "l", "1e20"],
            &["MULTI"],
            &["MULTI"],
            &["DISCARD"],
        ])
        .await;
    client
        .expect_raw(
            "-ERR timeout is negative\r\n-ERR timeout is negative\r\n\
             -ERR timeout is out of range\r\n-ERR timeout is out of range\r\n\
             +OK\r\n-ERR MULTI calls can not be nested\r\n+OK\r\n",
        )
        .await;
    client.finish().await;
}

#[tokio::test]
async fn zadd_with_a_bad_score_changes_nothing() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[&["ZADD", "z", "1", "a", "bad", "b"], &["TYPE", "z"]])
        .await;
    let rejected = client.reply().await;
    assert!(rejected.is_error(), "{rejected:?}");
    assert_eq!(client.reply().await, simple("none"));
    client.finish().await;
}

#[tokio::test]
async fn zadd_rejects_a_nan_score() {
    let mut client = Client::connect(common::start_server(None)).await;
    assert_eq!(
        client.call(&["ZADD", "z", "nan", "m"]).await,
        err("ERR value is not a valid float")
    );
    client.finish().await;
}

#[tokio::test]
async fn test_xread_answers_each_stream_argument() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["XADD", "s", "1-1", "f", "v"],
            &["XADD", "s", "2-1", "f", "v"],
            &["XREAD", "STREAMS", "s", "s", "0-0", "1-1"],
        ])
        .await;
    let entry = |id: &str| {
        format!(
            "*2\r\n${}\r\n{id}\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n",
            id.len()
        )
    };
    client
        .expect_raw(format!(
            "$3\r\n1-1\r\n$3\r\n2-1\r\n*2\r\n*2\r\n$1\r\ns\r\n*2\r\n{}{}*2\r\n$1\r\ns\r\n*1\r\n{}",
            entry("1-1"),
            entry("2-1"),
            entry("2-1")
        ))
        .await;
}

/// Block a client in `BLPOP k 0`, followed by `then`, and close it.
async fn close_while_blocked(port: u16, then: &[&[&str]]) {
    let mut blocked = Client::connect(port).await;
    let mut observer = Client::connect(port).await;
    let id = blocked.id().await;
    blocked.send(&["BLPOP", "k", "0"]).await;
    blocked.send_many(then).await;
    observer.wait_until_blocked(id).await;
    observer.finish().await;
    drop(blocked);
    // Long enough for the server to see the close.
    sleep(Duration::from_millis(200)).await;
}

/// Push to `k` from a new client and pop it back: the value must still be
/// there, not taken by a `BLPOP` whose client is gone.
async fn push_then_pop(port: u16) {
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["RPUSH", "k", "v"]).await, int(1));
    // Separately, so a waiter woken by the push would run first.
    sleep(Duration::from_millis(100)).await;
    assert_eq!(client.call(&["LPOP", "k"]).await, bulk("v"));
}

#[tokio::test]
async fn test_blpop_of_a_closed_client_takes_nothing() {
    let port = common::start_server(None);
    close_while_blocked(port, &[]).await;
    push_then_pop(port).await;
}

#[tokio::test]
async fn requests_behind_an_unread_reply_still_run() {
    // As Redis 8.12, which reads and runs a normal client's requests
    // while its output waits for the socket, setting no limit on it.
    let port = common::start_server(None);
    let mut observer = Client::connect(port).await;
    let value = "x".repeat(32 * 1024 * 1024);
    assert_eq!(observer.call(&["SET", "big", &value]).await, ok());
    let mut client = Client::connect(port).await;
    client.send(&["GET", "big"]).await;
    // Sent apart, so the reply is waiting for the socket before it.
    sleep(Duration::from_millis(200)).await;
    client.send(&["SET", "after", "1"]).await;
    let mut ran = false;
    for _ in 0..100 {
        if observer.call(&["GET", "after"]).await == bulk("1") {
            ran = true;
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(ran, "the request behind the unread reply did not run");
    let mut expected = format!("${}\r\n", value.len()).into_bytes();
    expected.extend_from_slice(value.as_bytes());
    expected.extend_from_slice(b"\r\n+OK\r\n");
    // Compared without printing such a long value.
    assert!(client.read_exact(expected.len()).await == expected);
    client.finish().await;
}

#[tokio::test]
async fn test_blpop_behind_an_unread_reply_of_a_closed_client_takes_nothing() {
    let port = common::start_server(None);
    let mut setter = Client::connect(port).await;
    let value = "x".repeat(32 * 1024 * 1024);
    assert_eq!(setter.call(&["SET", "big", &value]).await, ok());

    // A reply too large to write while the client does not read it, then
    // a blocked command: the close must still be seen behind both.
    let mut blocked = Client::connect(port).await;
    blocked
        .send_many(&[&["GET", "big"], &["BLPOP", "k", "0"]])
        .await;
    // Kept as a sleep: the `BLPOP` waits behind a reply that cannot be
    // written, so it may never show as blocked.
    sleep(Duration::from_millis(200)).await;
    blocked.shutdown_write().await;
    // Long enough for the server to see the close.
    sleep(Duration::from_millis(200)).await;
    push_then_pop(port).await;
}

#[tokio::test]
async fn test_blpop_of_a_closed_client_with_pipelined_requests_takes_nothing() {
    let port = common::start_server(None);
    close_while_blocked(port, &[&["SET", "after", "1"]]).await;
    push_then_pop(port).await;

    // As in Redis, requests sent after the blocked one are not run.
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["GET", "after"]).await, Value::Null);
}

#[tokio::test]
async fn test_blpop_of_a_client_that_sends_much_and_closes_takes_nothing() {
    let port = common::start_server(None);
    // Raw halves: the write below must run while the close is awaited.
    let (mut reader, mut writer) = TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap()
        .into_split();
    writer
        .write_all(&encode(&["BLPOP", "k", "0"]))
        .await
        .unwrap();
    // More than the server reads ahead of the requests it runs. It reads
    // a blocked client on past that, up to its query buffer limit, as
    // Redis does, so the close behind these bytes is still seen. With I/O
    // threads one request is parsed ahead whole, so this covers only the
    // direct path; `input_limits` covers both.
    let value = "x".repeat(17 * 1024 * 1024);
    let write = tokio::spawn(async move {
        let _ = writer.write_all(&encode(&["SET", "big", &value])).await;
        drop(writer);
    });
    let mut buf = [0; 64];
    let closed = tokio::time::timeout(Duration::from_secs(5), reader.read(&mut buf))
        .await
        .expect("the server kept the client");
    assert!(matches!(closed, Ok(0) | Err(_)));
    write.await.unwrap();
    push_then_pop(port).await;
}

#[tokio::test]
async fn test_blpop_of_a_client_that_sends_garbage_and_closes_takes_nothing() {
    let port = common::start_server(None);
    // A malformed request after the blocked one must not hide the close.
    let mut blocked = Client::connect(port).await;
    let mut observer = Client::connect(port).await;
    let id = blocked.id().await;
    blocked.send(&["BLPOP", "k", "0"]).await;
    observer.wait_until_blocked(id).await;
    observer.finish().await;
    blocked.raw_write(b"*x\r\n").await;
    // Long enough for the server to read the malformed request, which
    // shows no sign of it while the client stays blocked.
    sleep(Duration::from_millis(200)).await;
    drop(blocked);
    // Long enough for the server to see the close.
    sleep(Duration::from_millis(200)).await;
    push_then_pop(port).await;
}

#[tokio::test]
async fn test_xread_without_block_runs_before_a_half_close() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["XREAD", "STREAMS", "missing", "0-0"],
            &["SET", "after", "1"],
        ])
        .await;
    client.shutdown_write().await;
    client.expect_raw("*-1\r\n+OK\r\n").await;
}

#[tokio::test]
async fn test_requests_sent_before_a_half_close_are_run() {
    let mut client = Client::connect(common::start_server(None)).await;
    let writes: Vec<u8> = (0..1000)
        .flat_map(|i| encode(&["SET", &format!("key{i}"), "v"]))
        .collect();
    client.raw_write(&writes).await;
    // The server sees the close while it still runs the requests, which
    // it must finish and answer.
    client.shutdown_write().await;
    client.expect_raw("+OK\r\n".repeat(1000)).await;
}
