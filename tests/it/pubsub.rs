//! Delivery of published messages, and Redis' output buffer limit for
//! subscribers: `client-output-buffer-limit pubsub 32mb 8mb 60`.

use crate::common;

use std::time::Duration;

use common::{array, bulk, err, int, Client};
use tokio::time::Instant;

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;

/// Subscribe a new client to `channel`.
async fn subscriber(port: u16, channel: &str) -> Client {
    subscribe(Client::connect(port).await, channel).await
}

/// Subscribe `client` to `channel`.
async fn subscribe(mut client: Client, channel: &str) -> Client {
    assert_eq!(
        client.call(&["SUBSCRIBE", channel]).await,
        array(vec![bulk("subscribe"), bulk(channel), int(1)])
    );
    client
}

/// A message as a subscriber receives it.
fn message(channel: &str, payload: &str) -> common::Value {
    array(vec![bulk("message"), bulk(channel), bulk(payload)])
}

/// Unsubscribe `client` from everything, then check that nothing else
/// arrived.
async fn finish_subscriber(mut client: Client, channel: &str) {
    assert_eq!(
        client.call(&["UNSUBSCRIBE"]).await,
        array(vec![bulk("unsubscribe"), bulk(channel), int(0)])
    );
    client.finish().await;
}

#[tokio::test]
async fn a_subscriber_that_falls_behind_loses_no_messages() {
    const COUNT: usize = 2000;
    let port = common::start_server(None);
    let sub = subscriber(port, "ch").await;
    let mut publisher = Client::connect(port).await;
    // Published in one batch, before the subscriber's task can forward
    // any, and far more than a small per-channel queue holds.
    let payloads: Vec<String> = (0..COUNT).map(|i| format!("{i:0>1000}")).collect();
    let commands: Vec<[&str; 3]> = payloads
        .iter()
        .map(|payload| ["PUBLISH", "ch", payload.as_str()])
        .collect();
    let commands: Vec<&[&str]> = commands.iter().map(<[&str; 3]>::as_slice).collect();
    publisher.send_many(&commands).await;
    for reply in publisher.replies(COUNT).await {
        assert_eq!(reply, int(1));
    }
    let mut sub = sub;
    for (i, payload) in payloads.iter().enumerate() {
        assert!(sub.reply().await == message("ch", payload), "message {i}");
    }
    finish_subscriber(sub, "ch").await;
    publisher.finish().await;
}

/// Bytes written to a client, and how long it has been idle, as another
/// client's `CLIENT LIST` shows them.
async fn net_out_and_idle(client: &mut Client, name: &str) -> (String, String) {
    let common::Value::Bulk(list) = client.call(&["CLIENT", "LIST"]).await else {
        panic!("CLIENT LIST is not a bulk reply");
    };
    let line = list
        .lines()
        .find(|line| line.split_whitespace().any(|f| f == format!("name={name}")))
        .unwrap_or_else(|| panic!("no client {name} in {list}"));
    let field = |key: &str| {
        line.split_whitespace()
            .find_map(|f| f.strip_prefix(key)?.strip_prefix('='))
            .unwrap_or_else(|| panic!("no {key} in {line}"))
            .to_owned()
    };
    (field("tot-net-out"), field("idle"))
}

#[tokio::test]
async fn messages_count_toward_the_bytes_written_to_a_subscriber() {
    let port = common::start_server(None);
    let mut sub = Client::connect(port).await;
    assert_eq!(sub.call(&["CLIENT", "SETNAME", "sub"]).await, common::ok());
    let mut sub = subscribe(sub, "ch").await;
    let mut publisher = Client::connect(port).await;
    // Idle long enough that a message must reset it, as in Redis.
    tokio::time::sleep(Duration::from_millis(2100)).await;
    for _ in 0..3 {
        assert_eq!(publisher.call(&["PUBLISH", "ch", "hello"]).await, int(1));
    }
    for _ in 0..3 {
        assert_eq!(sub.reply().await, message("ch", "hello"));
    }
    // As Redis 8.12 shows: 5 bytes for `+OK`, 31 for the subscription,
    // and 36 for each message.
    assert_eq!(
        net_out_and_idle(&mut publisher, "sub").await,
        ("144".to_owned(), "0".to_owned())
    );
    finish_subscriber(sub, "ch").await;
    publisher.finish().await;
}

#[tokio::test]
async fn a_subscriber_is_refused_other_commands_by_their_full_name() {
    let port = common::start_server(None);
    let mut sub = subscriber(port, "ch").await;
    let refused = |name: &str| {
        err(&format!(
            "ERR Can't execute '{name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / \
             RESET are allowed in this context"
        ))
    };
    assert_eq!(sub.call(&["GET", "k"]).await, refused("get"));
    assert_eq!(sub.call(&["client", "info"]).await, refused("client|info"));
    sub.call(&["UNSUBSCRIBE"]).await;
    sub.finish().await;
}

#[tokio::test]
async fn messages_published_before_unsubscribe_arrive_before_its_reply() {
    let port = common::start_server(None);
    let mut sub = subscriber(port, "ch").await;
    let mut publisher = Client::connect(port).await;
    assert_eq!(publisher.call(&["PUBLISH", "ch", "a"]).await, int(1));
    sub.send(&["UNSUBSCRIBE"]).await;
    assert_eq!(sub.reply().await, message("ch", "a"));
    assert_eq!(
        sub.reply().await,
        array(vec![bulk("unsubscribe"), bulk("ch"), int(0)])
    );
    sub.finish().await;
    publisher.finish().await;
}

#[tokio::test]
async fn a_subscriber_that_does_not_read_is_closed_at_the_hard_limit() {
    // As Redis' 32 MiB hard limit: past it, with what the sockets buffer,
    // the subscriber is closed, and later messages reach no one. A small
    // receive buffer keeps what the kernel holds small.
    const COUNT: usize = 48;
    let port = common::start_server(None);
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let mut sub = subscribe(stream.into(), "ch").await;
    let mut publisher = Client::connect(port).await;
    let payload = "x".repeat(MIB);
    let mut counts = Vec::new();
    for _ in 0..COUNT {
        match publisher.call(&["PUBLISH", "ch", &payload]).await {
            common::Value::Integer(n) => counts.push(n),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(counts.first(), Some(&1));
    assert_eq!(counts.last(), Some(&0), "{counts:?}");
    // Once one reached no one, none after did.
    let first_zero = counts.iter().position(|&n| n == 0).unwrap();
    assert!(counts[first_zero..].iter().all(|&n| n == 0), "{counts:?}");
    let (received, _) = sub.read_to_close().await;
    // Only what the sockets took before the close: the rest was dropped.
    assert!(received.len() < 32 * MIB, "{}", received.len());
    publisher.finish().await;
}

#[tokio::test]
async fn messages_held_in_exec_count_toward_the_limit_of_a_new_subscription() {
    // As Redis 8.12: the first message stays in the output across the
    // subscriptions, so the second takes it past the 32 MiB hard limit,
    // and the client is closed without the `EXEC` reply.
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let payload = "x".repeat(20 * MIB);
    client
        .send_many(&[
            &["MULTI"],
            &["SUBSCRIBE", "a"],
            &["PUBLISH", "a", &payload],
            &["UNSUBSCRIBE", "a"],
            &["SUBSCRIBE", "a"],
            &["PUBLISH", "a", &payload],
            &["EXEC"],
        ])
        .await;
    // The `QUEUED` replies read with `EXEC` may go with it.
    let (received, _) = client.read_to_close().await;
    assert!(received.len() < 20 * MIB, "{}", received.len());
}

#[tokio::test]
async fn replies_in_exec_count_toward_the_limit_of_a_subscription_it_ends() {
    // As Redis 8.12, which checks the limit as it adds the `GET` reply,
    // past the 32 MiB hard limit, before `UNSUBSCRIBE` ends the
    // subscription, and closes the client without the `EXEC` reply.
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let value = "x".repeat(33 * MIB);
    assert_eq!(client.call(&["SET", "big", &value]).await, common::ok());
    client
        .send_many(&[
            &["MULTI"],
            &["SUBSCRIBE", "a"],
            &["GET", "big"],
            &["UNSUBSCRIBE", "a"],
            &["EXEC"],
        ])
        .await;
    let (received, _) = client.read_to_close().await;
    assert!(received.len() < 33 * MIB, "{}", received.len());
}

#[tokio::test]
async fn replies_in_exec_before_a_subscribe_count_toward_its_limit() {
    // As Redis 8.12, which checks the limit as it adds the `EXEC` header,
    // once the `SUBSCRIBE` has run, against every reply of the `EXEC`, so
    // closes the client at once, without the `EXEC` reply.
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let value = "x".repeat(33 * MIB);
    assert_eq!(client.call(&["SET", "big", &value]).await, common::ok());
    let start = Instant::now();
    client
        .send_many(&[&["MULTI"], &["GET", "big"], &["SUBSCRIBE", "a"], &["EXEC"]])
        .await;
    let (received, _) = client.read_to_close().await;
    assert!(received.len() < 33 * MIB, "{}", received.len());
    assert!(start.elapsed() < Duration::from_secs(1));
}

#[tokio::test]
async fn replies_in_exec_before_a_subscribe_it_ends_are_not_held_to_its_limit() {
    // As Redis 8.12, which marks the client as a subscriber only after
    // the `SUBSCRIBE` replies, and finds it no longer is one as the
    // `EXEC` ends, so keeps it.
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let value = "x".repeat(33 * MIB);
    assert_eq!(client.call(&["SET", "big", &value]).await, common::ok());
    client
        .send_many(&[
            &["MULTI"],
            &["GET", "big"],
            &["SUBSCRIBE", "a"],
            &["UNSUBSCRIBE", "a"],
            &["EXEC"],
        ])
        .await;
    let queued = common::simple("QUEUED");
    assert_eq!(
        client.replies(4).await,
        [common::ok(), queued.clone(), queued.clone(), queued]
    );
    assert_eq!(
        client.reply().await,
        array(vec![
            bulk(&value),
            array(vec![bulk("subscribe"), bulk("a"), int(1)]),
            array(vec![bulk("unsubscribe"), bulk("a"), int(0)]),
        ])
    );
    client.finish().await;
}

/// Have a client not read the reply to `GET big`, of `33 MiB`, sent with
/// `commands`, which subscribe it, and return what it reads once it waits
/// `wait`: until the server closes it, which fails if it does not.
async fn read_after_reply_before_subscribe(commands: &[&[&str]], wait: Duration) -> Vec<u8> {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let value = "x".repeat(33 * MIB);
    assert_eq!(client.call(&["SET", "big", &value]).await, common::ok());
    client.send_many(commands).await;
    tokio::time::sleep(wait).await;
    client.read_to_close().await.0
}

#[tokio::test]
async fn a_reply_before_a_subscribe_sent_apart_counts_toward_its_limit() {
    // As Redis 8.12, which reads the `SUBSCRIBE` while the reply waits
    // for the socket, and counts that reply in full until it is written,
    // so `clientsCron` closes the client before it reads the reply.
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let value = "x".repeat(33 * MIB);
    assert_eq!(client.call(&["SET", "big", &value]).await, common::ok());
    client.send(&["GET", "big"]).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    client.send(&["SUBSCRIBE", "a"]).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (received, _) = client.read_to_close().await;
    assert!(received.len() < 33 * MIB, "{}", received.len());
}

#[tokio::test]
async fn a_reply_before_a_subscribe_in_the_batch_counts_toward_its_limit() {
    // As Redis 8.12, which has the reply in the output buffer as the
    // client subscribes, so `clientsCron` closes it.
    let received = read_after_reply_before_subscribe(
        &[&["GET", "big"], &["SUBSCRIBE", "a"]],
        Duration::from_millis(500),
    )
    .await;
    assert!(received.len() < 33 * MIB, "{}", received.len());
}

#[tokio::test]
async fn replies_of_an_exec_before_a_subscribe_count_toward_its_limit() {
    // As Redis 8.12, as above, though the `EXEC` that made the reply
    // ended before the client subscribed.
    let received = read_after_reply_before_subscribe(
        &[&["MULTI"], &["GET", "big"], &["EXEC"], &["SUBSCRIBE", "a"]],
        Duration::from_millis(500),
    )
    .await;
    assert!(received.len() < 33 * MIB, "{}", received.len());
}

#[tokio::test]
async fn replies_of_an_earlier_exec_count_toward_a_subscribe_in_a_later_one() {
    // As Redis 8.12, which checks the limit as it adds the header of the
    // second `EXEC`, so closes the client at once, without the replies.
    let received = read_after_reply_before_subscribe(
        &[
            &["MULTI"],
            &["GET", "big"],
            &["EXEC"],
            &["MULTI"],
            &["SUBSCRIBE", "b"],
            &["EXEC"],
        ],
        Duration::ZERO,
    )
    .await;
    assert!(received.len() < 33 * MIB, "{}", received.len());
}

#[tokio::test]
async fn replies_of_an_earlier_exec_in_the_batch_count_toward_the_limit() {
    // As Redis 8.12, where the first `EXEC` reply is still in the output
    // when the second adds its own, which takes it past the hard limit.
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let value = "x".repeat(20 * MIB);
    assert_eq!(client.call(&["SET", "p", &value]).await, common::ok());
    let transaction: [&[&str]; 5] = [
        &["MULTI"],
        &["SUBSCRIBE", "a"],
        &["GET", "p"],
        &["UNSUBSCRIBE", "a"],
        &["EXEC"],
    ];
    client.send_many(&[transaction, transaction].concat()).await;
    let (received, _) = client.read_to_close().await;
    assert!(received.len() < 20 * MIB, "{}", received.len());
}

#[tokio::test]
async fn replies_of_an_earlier_exec_count_toward_the_limit_after_hello_3() {
    // As above: the output a switch to RESP3 gives the client counts the
    // first `EXEC` reply still waiting to go out.
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let value = "x".repeat(20 * MIB);
    assert_eq!(client.call(&["SET", "p", &value]).await, common::ok());
    let transaction: [&[&str]; 5] = [
        &["MULTI"],
        &["SUBSCRIBE", "a"],
        &["GET", "p"],
        &["UNSUBSCRIBE", "a"],
        &["EXEC"],
    ];
    let hello: [&[&str]; 1] = [&["HELLO", "3"]];
    client
        .send_many(&[&transaction[..], &hello, &transaction].concat())
        .await;
    let (received, _) = client.read_to_close().await;
    assert!(received.len() < 20 * MIB, "{}", received.len());
}

#[tokio::test]
async fn unsubscribe_names_each_channel_without_a_subscription() {
    // As Redis 8.12, also inside `EXEC`.
    let mut client = Client::connect(common::start_server(None)).await;
    let replies = [
        array(vec![bulk("unsubscribe"), bulk("a"), int(0)]),
        array(vec![bulk("unsubscribe"), bulk("b"), int(0)]),
    ];
    client.send(&["UNSUBSCRIBE", "a", "b"]).await;
    assert_eq!(client.replies(2).await, replies);
    client
        .send_many(&[&["MULTI"], &["UNSUBSCRIBE", "a", "b"], &["EXEC"]])
        .await;
    assert_eq!(
        client.replies(2).await,
        [common::ok(), common::simple("QUEUED")]
    );
    client
        .expect_raw(
            "*1\r\n*3\r\n$11\r\nunsubscribe\r\n$1\r\na\r\n:0\r\n\
             *3\r\n$11\r\nunsubscribe\r\n$1\r\nb\r\n:0\r\n",
        )
        .await;
    client.finish().await;
}

#[tokio::test]
async fn replies_from_before_a_subscription_are_not_held_to_its_limit_at_once() {
    // As Redis 8.12, which marks the client as a subscriber only after
    // the `SUBSCRIBE` replies, and so checks the limit later, against
    // what the client has not read by then. Each reply counts until all
    // of it is written, so the replies are small enough for the socket to
    // take the first before that check, even from a client held up from
    // reading, and just enough of them to pass the hard limit. The
    // pipeline fits in one read. With I/O threads, replies from that read
    // reach the socket only after it, so a check at the `SUBSCRIBE` would
    // close the client; without, the socket takes some as they are made.
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let value = "x".repeat(64 * KIB);
    assert_eq!(client.call(&["SET", "p", &value]).await, common::ok());
    let reply = format!("${}\r\n{value}\r\n", value.len());
    let count = 32 * MIB / reply.len() + 1;
    let mut commands: Vec<&[&str]> = vec![&["GET", "p"]; count];
    commands.push(&["SUBSCRIBE", "a"]);
    client.send_many(&commands).await;
    for _ in 0..count {
        // Compared without printing such a long value.
        assert!(client.read_exact(reply.len()).await == reply.as_bytes());
    }
    assert_eq!(
        client.reply().await,
        array(vec![bulk("subscribe"), bulk("a"), int(1)])
    );
    client.send(&["UNSUBSCRIBE", "a"]).await;
    assert_eq!(
        client.reply().await,
        array(vec![bulk("unsubscribe"), bulk("a"), int(0)])
    );
    client.finish().await;
}

#[tokio::test]
async fn replies_from_before_a_subscription_it_does_not_read_close_it() {
    // As Redis 8.12, whose periodic check finds them still waiting. A
    // small receive buffer keeps what the kernel holds small.
    let port = common::start_server(None);
    let mut setter = Client::connect(port).await;
    let value = "x".repeat(20 * MIB);
    assert_eq!(setter.call(&["SET", "p", &value]).await, common::ok());
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let mut client = Client::from(stream);
    client
        .send_many(&[&["GET", "p"], &["GET", "p"], &["SUBSCRIBE", "a"]])
        .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let (received, _) = client.read_to_close().await;
    assert!(received.len() < 40 * MIB, "{}", received.len());
    setter.finish().await;
}

#[tokio::test]
async fn a_paused_subscriber_gets_the_messages_published_before() {
    // As Redis, which keeps writing to a paused client. A message the
    // socket did not take once waited for the pause to end. A small
    // receive buffer keeps what the kernel holds small.
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let mut client = subscribe(Client::from(stream), "a").await;
    let message = "x".repeat(6 * MIB);
    assert_eq!(admin.call(&["PUBLISH", "a", &message]).await, int(1));
    let paused = Instant::now();
    assert_eq!(
        admin.call(&["CLIENT", "PAUSE", "3000", "ALL"]).await,
        common::ok()
    );
    client.send(&["PING"]).await;
    assert_eq!(
        client.reply().await,
        array(vec![bulk("message"), bulk("a"), bulk(&message)])
    );
    assert!(paused.elapsed() < Duration::from_secs(2));
    assert_eq!(client.reply().await, array(vec![bulk("pong"), bulk("")]));
    admin.finish().await;
}

#[tokio::test]
async fn a_paused_subscriber_is_still_held_to_its_limit() {
    // As Redis, which checks the limit while clients are paused. The
    // pause starts inside the batch, after the replies before `PING`,
    // which then waits for it with them still unwritten.
    let port = common::start_server(None);
    let mut setter = Client::connect(port).await;
    let value = "x".repeat(20 * MIB);
    assert_eq!(setter.call(&["SET", "p", &value]).await, common::ok());
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let mut client = Client::from(stream);
    let start = Instant::now();
    client
        .send_many(&[
            &["MULTI"],
            &["GET", "p"],
            &["GET", "p"],
            &["CLIENT", "PAUSE", "10000", "ALL"],
            &["SUBSCRIBE", "a"],
            &["EXEC"],
            &["PING"],
        ])
        .await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let (received, _) = client.read_to_close().await;
    assert!(received.len() < 40 * MIB, "{}", received.len());
    assert!(start.elapsed() < Duration::from_secs(8));
}

#[tokio::test]
async fn a_client_that_unsubscribes_blocks_though_it_owes_output() {
    // As Redis, which runs the command and writes what is owed while it
    // blocks. Leaving subscribed mode in the batch once made the replies
    // before `BLPOP` wait for the socket, and it did not block until the
    // client read.
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let mut client = Client::from(stream);
    let id = client.id().await;
    let mut client = subscribe(client, "a").await;
    let message = "x".repeat(6 * MIB);
    assert_eq!(admin.call(&["PUBLISH", "a", &message]).await, int(1));
    client
        .send_many(&[&["UNSUBSCRIBE", "a"], &["BLPOP", "k", "0"]])
        .await;
    admin.wait_until_blocked(id).await;
    assert_eq!(admin.call(&["LPUSH", "k", "v"]).await, int(1));
    assert_eq!(
        client.reply().await,
        array(vec![bulk("message"), bulk("a"), bulk(&message)])
    );
    assert_eq!(
        client.reply().await,
        array(vec![bulk("unsubscribe"), bulk("a"), int(0)])
    );
    assert_eq!(client.reply().await, array(vec![bulk("k"), bulk("v")]));
    admin.finish().await;
    client.finish().await;
}

#[tokio::test]
async fn a_client_that_unsubscribes_and_syncs_gets_its_output_first() {
    // The sync writes past the connection's buffer, so what a subscriber
    // still owes must be written before it, or the two interleave.
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let mut client = subscribe(Client::from(stream), "a").await;
    let message = "x".repeat(6 * MIB);
    assert_eq!(admin.call(&["PUBLISH", "a", &message]).await, int(1));
    client
        .send_many(&[&["UNSUBSCRIBE", "a"], &["PSYNC", "?", "-1"]])
        .await;
    assert_eq!(
        client.reply().await,
        array(vec![bulk("message"), bulk("a"), bulk(&message)])
    );
    assert_eq!(
        client.reply().await,
        array(vec![bulk("unsubscribe"), bulk("a"), int(0)])
    );
    client.expect_raw("+FULLRESYNC ").await;
    admin.finish().await;
}

#[tokio::test]
async fn a_paused_subscriber_that_sends_too_much_is_closed_though_it_owes_output() {
    // As Redis 8.12: passing its query buffer limit closes it, though its
    // output waits for it to read. The limit takes the `PUBLISH` below,
    // and is far below what the server reads ahead of other requests.
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let port = common::start_server_with_input_limits(redis_rs::InputLimits {
        query_buffer: 8 * MIB,
        ..redis_rs::InputLimits::default()
    });
    let mut admin = Client::connect(port).await;
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let mut stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    stream
        .write_all(&common::encode(&["SUBSCRIBE", "a"]))
        .await
        .unwrap();
    let confirmation = b"*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n";
    let mut got = vec![0; confirmation.len()];
    stream.read_exact(&mut got).await.unwrap();
    assert_eq!(got, confirmation);
    let message = "x".repeat(6 * MIB);
    assert_eq!(admin.call(&["PUBLISH", "a", &message]).await, int(1));
    assert_eq!(
        admin.call(&["CLIENT", "PAUSE", "10000", "ALL"]).await,
        common::ok()
    );
    let pings = common::encode(&["PING"]).repeat(MIB);
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if stream.write_all(&pings).await.is_err() {
                break;
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "the server kept the connection open");
}

#[tokio::test]
async fn a_command_that_may_block_does_not_free_a_subscriber_from_its_limit() {
    // As Redis 8.12, which closes the client with the replies still
    // unwritten. `BLPOP` once had the replies before it written, waiting
    // until the client read them, and the limit was never checked. A
    // small receive buffer keeps what the kernel holds small.
    let port = common::start_server(None);
    let mut setter = Client::connect(port).await;
    let value = "x".repeat(20 * MIB);
    assert_eq!(setter.call(&["SET", "p", &value]).await, common::ok());
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let mut client = Client::from(stream);
    client
        .send_many(&[
            &["GET", "p"],
            &["GET", "p"],
            &["SUBSCRIBE", "a"],
            &["BLPOP", "k", "0"],
        ])
        .await;
    // Kept as a sleep: not reading for a while is the test, so the server
    // must close the client on its own rather than as it drains.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let (received, _) = client.read_to_close().await;
    assert!(received.len() < 40 * MIB, "{}", received.len());
    setter.finish().await;
}

#[tokio::test]
async fn a_subscriber_that_reads_is_not_closed() {
    // More than the hard limit in all, read as it arrives.
    const COUNT: usize = 48;
    let port = common::start_server(None);
    let mut sub = subscriber(port, "ch").await;
    let mut publisher = Client::connect(port).await;
    let payload = "y".repeat(MIB);
    for _ in 0..COUNT {
        assert_eq!(publisher.call(&["PUBLISH", "ch", &payload]).await, int(1));
        assert_eq!(sub.reply().await, message("ch", &payload));
    }
    finish_subscriber(sub, "ch").await;
    publisher.finish().await;
}

#[tokio::test]
async fn a_subscriber_that_does_not_read_is_still_served() {
    // As Redis keeps reading a client whose output waits: its requests
    // are run, and an UNSUBSCRIBE stops later messages, while what was
    // published before it waits for the socket. Below the soft limit, so
    // it is not closed, and more than the sockets hold.
    const COUNT: usize = 6;
    let port = common::start_server(None);
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let mut sub = subscribe(stream.into(), "ch").await;
    let mut publisher = Client::connect(port).await;
    let payload = "z".repeat(MIB);
    for _ in 0..COUNT {
        assert_eq!(publisher.call(&["PUBLISH", "ch", &payload]).await, int(1));
    }
    sub.send(&["PING"]).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    sub.send(&["UNSUBSCRIBE", "ch"]).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut late = 0;
    loop {
        match publisher.call(&["PUBLISH", "ch", "late"]).await {
            common::Value::Integer(0) => break,
            common::Value::Integer(1) => late += 1,
            other => panic!("{other:?}"),
        }
        assert!(Instant::now() < deadline, "UNSUBSCRIBE never ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for i in 0..COUNT {
        assert!(sub.reply().await == message("ch", &payload), "message {i}");
    }
    let mut pong = false;
    loop {
        let reply = sub.reply().await;
        if reply == array(vec![bulk("unsubscribe"), bulk("ch"), int(0)]) {
            break;
        }
        if reply == array(vec![bulk("pong"), bulk("")]) {
            assert!(!pong);
            pong = true;
        } else {
            assert!(reply == message("ch", "late"), "{reply:?}");
            late -= 1;
        }
    }
    assert!(pong);
    assert_eq!(late, 0);
    sub.finish().await;
    publisher.finish().await;
}
