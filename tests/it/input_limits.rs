//! Limits on what a client can make the server buffer, as Redis'
//! `proto-max-bulk-len` and `client-query-buffer-limit`.

use crate::common;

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
    // Sent on its own task, as the test reads on this one.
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
    // The server reads while replies wait, so it sees the limit and drops
    // the replies still queued, as Redis frees the client.
    assert!(received < GETS * reply_len, "{received}");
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

const NOAUTH: &str = "NOAUTH Authentication required.";

/// Start a server whose default user needs the password `pw`, and return
/// its port and a client that connected before the password was set, so
/// it needs no `AUTH`.
async fn start_with_password() -> (u16, Client) {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    assert_eq!(
        admin.call(&["ACL", "SETUSER", "default", ">pw"]).await,
        ok()
    );
    (port, admin)
}

/// Authenticate `client`, which `finish` needs, and finish it.
async fn finish_unauthenticated(mut client: Client) {
    assert_eq!(client.call(&["AUTH", "default", "pw"]).await, ok());
    client.finish().await;
}

/// The start of an `ECHO` request: everything up to its argument of `len` bytes.
fn echo_header(len: usize) -> String {
    format!("*2\r\n$4\r\nECHO\r\n${len}\r\n")
}

#[tokio::test]
async fn an_unauthenticated_client_is_held_to_redis_tighter_limits() {
    let (port, admin) = start_with_password().await;
    // Up to 16384 bytes per argument and 10 arguments, then NOAUTH.
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["ECHO", &value(16384)]).await, err(NOAUTH));
    assert_eq!(client.call(&["DEL"; 10]).await, err(NOAUTH));
    finish_unauthenticated(client).await;

    // Beyond that, an error from the header alone, and a close.
    for (header, error) in [
        (
            echo_header(16385),
            "ERR Protocol error: unauthenticated bulk length",
        ),
        (
            "*11\r\n".to_owned(),
            "ERR Protocol error: unauthenticated multibulk length",
        ),
    ] {
        let mut client = Client::connect(port).await;
        client.raw_write(header.as_bytes()).await;
        assert_eq!(client.reply().await, err(error), "{header:?}");
        expect_silent_close(&mut client).await;
    }

    // Requests before such a header are answered first, as in Redis.
    let mut client = Client::connect(port).await;
    let mut bytes = common::encode(&["PING"]);
    bytes.extend_from_slice(b"*11\r\n");
    client.raw_write(&bytes).await;
    assert_eq!(client.reply().await, err(NOAUTH));
    assert_eq!(
        client.reply().await,
        err("ERR Protocol error: unauthenticated multibulk length")
    );
    expect_silent_close(&mut client).await;

    // A negative count is still skipped, whatever its size.
    let mut client = Client::connect(port).await;
    client.raw_write(b"*-50\r\n").await;
    assert_eq!(client.call(&["PING"]).await, err(NOAUTH));
    finish_unauthenticated(client).await;
    admin.finish().await;
}

#[tokio::test]
async fn a_pipelined_auth_lifts_the_limits_for_the_requests_after_it() {
    let (port, admin) = start_with_password().await;
    let big = value(20000);
    let mut client = Client::connect(port).await;
    client
        .send_many(&[&["AUTH", "default", "pw"], &["ECHO", &big], &["ECHO"; 12]])
        .await;
    assert_eq!(client.reply().await, ok());
    assert_eq!(client.reply().await, bulk(&big));
    assert_eq!(
        client.reply().await,
        err("ERR wrong number of arguments for 'echo' command")
    );
    client.finish().await;

    // So does the password alone, which authenticates the default user.
    let mut client = Client::connect(port).await;
    client.send_many(&[&["AUTH", "pw"], &["ECHO", &big]]).await;
    assert_eq!(client.reply().await, ok());
    assert_eq!(client.reply().await, bulk(&big));
    client.finish().await;

    // A failed AUTH lifts nothing.
    let mut client = Client::connect(port).await;
    client
        .send_many(&[&["AUTH", "default", "wrong"], &["ECHO", &big]])
        .await;
    assert_eq!(
        client.reply().await,
        err("WRONGPASS invalid username-password pair or user is disabled.")
    );
    assert_eq!(
        client.reply().await,
        err("ERR Protocol error: unauthenticated bulk length")
    );
    expect_silent_close(&mut client).await;
    admin.finish().await;
}

#[tokio::test]
async fn an_unauthenticated_pipeline_past_one_mib_is_not_closed() {
    let (port, admin) = start_with_password().await;
    // As in Redis, the requests are read as they are answered, so many
    // small ones do not reach the 1 MiB limit together.
    let count = 80;
    let request = common::encode(&["ECHO", &value(16000)]);
    let mut client = Client::connect(port).await;
    client.raw_write(&request.repeat(count)).await;
    for _ in 0..count {
        assert_eq!(client.reply().await, err(NOAUTH));
    }
    finish_unauthenticated(client).await;
    admin.finish().await;
}

#[tokio::test]
async fn a_client_that_needed_no_password_keeps_the_general_limits() {
    let (_, mut admin) = start_with_password().await;
    let big = value(20000);
    assert_eq!(admin.call(&["ECHO", &big]).await, bulk(&big));
    assert_eq!(
        admin.call(&["ECHO"; 12]).await,
        err("ERR wrong number of arguments for 'echo' command")
    );
    admin.finish().await;
}

#[tokio::test]
async fn an_unauthenticated_client_sending_requests_fast_is_not_closed() {
    let (port, admin) = start_with_password().await;
    // 1.2 MB of requests, which arrive faster than they are answered one
    // at a time, while the replies are read: Redis answers them all. Much
    // smaller ones would make it close the client for the replies it
    // holds, which is another limit.
    let count = 600;
    let request = common::encode(&["ECHO", &value(2000)]);
    let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (mut read, mut write) = stream.into_split();
    let bytes = request.repeat(count);
    let writer = tokio::spawn(async move {
        write.write_all(&bytes).await.unwrap();
        write
    });
    let expected = format!("-{NOAUTH}\r\n").repeat(count);
    let mut got = vec![0; expected.len()];
    tokio::time::timeout(Duration::from_secs(30), read.read_exact(&mut got))
        .await
        .expect("all replies in time")
        .unwrap();
    assert!(got == expected.as_bytes(), "a reply differs");
    let client: Client = read.reunite(writer.await.unwrap()).unwrap().into();
    finish_unauthenticated(client).await;
    admin.finish().await;
}

/// The reply to a request from a client that has not authenticated.
const NOAUTH_REPLY: &[u8] = b"-NOAUTH Authentication required.\r\n";

#[tokio::test]
async fn an_unauthenticated_client_is_closed_once_its_replies_pass_16_kib() {
    let (port, admin) = start_with_password().await;
    let ping = common::encode(&["PING"]);
    // As in Redis, the replies to the requests of one read may fill its
    // 16384-byte reply buffer: 481 of these take 16354 bytes.
    let mut client = Client::connect(port).await;
    client.raw_write(&ping.repeat(481)).await;
    client.expect_raw(NOAUTH_REPLY.repeat(481)).await;
    finish_unauthenticated(client).await;

    // 1170 of them, in one write of 16380 bytes, pass it if the server
    // reads at least 482 at once, as it does unless the write is split.
    // The client is closed without the reply that passes it. Redis sends
    // none of the replies to that read; here the ones before it may
    // already be out, as each request of such a client is answered on
    // its own. A split write is answered in full, so it is tried again.
    let count = 1170;
    let mut closed = false;
    for _ in 0..5 {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream.write_all(&ping.repeat(count)).await.unwrap();
        let mut replies = Vec::new();
        while replies.len() < count * NOAUTH_REPLY.len() {
            let mut chunk = vec![0; 64 * 1024];
            let n = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut chunk))
                .await
                .expect("a reply or a close");
            match n {
                Ok(0) | Err(_) => {
                    closed = true;
                    break;
                }
                Ok(n) => replies.extend_from_slice(&chunk[..n]),
            }
        }
        assert!(
            replies
                .chunks(NOAUTH_REPLY.len())
                .all(|r| r == NOAUTH_REPLY),
            "{:?}",
            String::from_utf8_lossy(&replies)
        );
        if closed {
            break;
        }
    }
    assert!(closed, "every write was split");
    admin.finish().await;
}

#[tokio::test]
async fn unauthenticated_requests_read_apart_have_their_replies_counted_apart() {
    let (port, admin) = start_with_password().await;
    let ping = common::encode(&["PING"]);
    let mut client = Client::connect(port).await;
    // Each pipeline's replies are written before the next is read.
    for _ in 0..3 {
        client.raw_write(&ping.repeat(400)).await;
        client.expect_raw(NOAUTH_REPLY.repeat(400)).await;
    }
    finish_unauthenticated(client).await;
    admin.finish().await;
}

#[tokio::test]
async fn an_unauthenticated_flood_of_small_requests_is_closed() {
    let (port, admin) = start_with_password().await;
    // Redis closes the client at its first read: the replies to the
    // requests in it pass its reply buffer.
    let count = 100_000;
    let bytes = common::encode(&["PING"]).repeat(count);
    let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (mut read, mut write) = stream.into_split();
    // May fail once the server closes the connection.
    let writer = tokio::spawn(async move {
        let _ = write.write_all(&bytes).await;
    });
    let mut received = 0;
    let mut chunk = vec![0; 64 * 1024];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(10), read.read(&mut chunk))
            .await
            .expect("the server kept the connection open");
        match n {
            Ok(0) | Err(_) => break,
            Ok(n) => received += n,
        }
    }
    assert!(received < count * NOAUTH_REPLY.len(), "{received}");
    writer.await.unwrap();
    admin.finish().await;
}

#[tokio::test]
async fn a_pipelined_auth_lifts_the_output_limit_for_the_requests_after_it() {
    let (port, admin) = start_with_password().await;
    let mut bytes = common::encode(&["AUTH", "default", "pw"]);
    // 21000 bytes of replies, which Redis sends too.
    bytes.extend(common::encode(&["PING"]).repeat(3000));
    let mut client = Client::connect(port).await;
    client.raw_write(&bytes).await;
    assert_eq!(client.reply().await, ok());
    client.expect_raw(b"+PONG\r\n".repeat(3000)).await;
    client.finish().await;
    admin.finish().await;
}

#[tokio::test]
async fn an_unauthenticated_client_that_does_not_read_is_closed() {
    let (port, admin) = start_with_password().await;
    // Requests sent apart, each with fewer replies than one read may
    // hold, never read: as Redis keeps reading them, the replies pile up
    // behind the full socket until they pass 16 KiB, and it closes the
    // client. A small receive buffer keeps what the kernel holds small.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let mut stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let pings = common::encode(&["PING"]).repeat(50);
    let mut closed = false;
    for _ in 0..2000 {
        let write = tokio::time::timeout(Duration::from_secs(5), stream.write_all(&pings))
            .await
            .expect("the server stopped reading without closing the connection");
        if write.is_err() {
            closed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(closed, "the connection is still open");
    admin.finish().await;
}

#[tokio::test]
async fn an_unauthenticated_client_that_reads_its_replies_is_not_closed() {
    // Small pipelines in quick succession, the replies read as they come.
    // Redis runs all the requests of one read in one pass, so it keeps up,
    // the replies to one read stay small, and they are written before the
    // next: it is never closed, however long this goes on.
    //
    // A server that falls behind, as a loaded machine can make any server
    // do, reads several rounds at once, and past about ten of them Redis
    // too holds more than 16 KiB of replies to one read and closes the
    // client. So no more than `WINDOW` rounds go unanswered, whatever the
    // load: one read holds at most their 13600 reply bytes, under that
    // limit, yet near enough that a server counting them a quarter too high
    // closes the client.
    const ROUNDS: usize = 2000;
    const PER: usize = 50;
    const WINDOW: usize = 8;
    let (port, admin) = start_with_password().await;
    let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (mut read, mut write) = stream.into_split();
    let pings = common::encode(&["PING"]).repeat(PER);
    let reply = b"-NOAUTH Authentication required.\r\n";
    let round = PER * reply.len();
    // The reply bytes read so far.
    let (got, mut seen) = tokio::sync::watch::channel(0_usize);
    let reader = tokio::spawn(async move {
        let total = ROUNDS * round;
        let mut done = 0;
        let mut buf = vec![0; 64 * 1024];
        while done < total {
            let n = read.read(&mut buf).await.unwrap();
            assert!(n > 0, "closed with {} bytes of replies left", total - done);
            done += n;
            got.send_replace(done);
        }
    });
    for sent in 0..ROUNDS {
        // With this round, at most `WINDOW` wait for their replies.
        let answered = (sent + 1).saturating_sub(WINDOW) * round;
        // Drop the `Ref` at once: it holds the channel's lock, which the
        // reader needs to report more replies.
        let stopped = tokio::time::timeout(
            Duration::from_secs(10),
            seen.wait_for(|&done| done >= answered),
        )
        .await
        .expect("the server neither answered nor closed the connection")
        .is_err();
        if stopped {
            // The reader stopped: its panic says why.
            break;
        }
        write.write_all(&pings).await.unwrap();
        tokio::time::sleep(Duration::from_micros(200)).await;
    }
    tokio::time::timeout(Duration::from_secs(10), reader)
        .await
        .expect("the server neither answered nor closed the connection")
        .unwrap();
    admin.finish().await;
}

/// `SET`s sent behind a waiting command: 40 MiB of them, more than the
/// server reads ahead of the requests it runs and more than the socket
/// buffers on both ends hold besides, so the write completes only if the
/// server reads them. Many requests, not one, so each read of the I/O
/// threads ends a request and leaves the rest to be read ahead.
const SETS_PAST_READ_AHEAD: usize = 640;

/// Send [`SETS_PAST_READ_AHEAD`] pipelined `SET`s of 64 KiB from
/// `client`, failing if the server stops reading them or closes the
/// connection.
async fn send_past_read_ahead(client: &mut Client) {
    let value = value(64 * 1024);
    let set = common::encode(&["SET", "big", &value]);
    let sets = set.repeat(SETS_PAST_READ_AHEAD);
    tokio::time::timeout(Duration::from_secs(10), client.raw_write(&sets))
        .await
        .expect("the server stopped reading the client");
}

/// Read the replies to the `SET`s of [`send_past_read_ahead`].
async fn expect_sets_past_read_ahead(client: &mut Client) {
    for _ in 0..SETS_PAST_READ_AHEAD {
        assert_eq!(client.reply().await, ok());
    }
}

/// Pause writes from `admin`, and have `client` send a write the pause
/// holds, so the bytes it sends after arrive while it waits.
async fn hold_a_write(admin: &mut Client, client: &mut Client) {
    let id = client.id().await;
    assert_eq!(
        admin.call(&["CLIENT", "PAUSE", "20000", "WRITE"]).await,
        ok()
    );
    client.send(&["SET", "small", "1"]).await;
    admin.wait_until_blocked(id).await;
}

#[tokio::test]
async fn a_paused_client_is_read_past_the_read_ahead_up_to_its_limit() {
    // As Redis 8.12, which reads a paused client into its query buffer
    // and closes it only past `client-query-buffer-limit`.
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    let mut client = Client::connect(port).await;
    hold_a_write(&mut admin, &mut client).await;
    send_past_read_ahead(&mut client).await;
    assert_eq!(admin.call(&["CLIENT", "UNPAUSE"]).await, ok());
    assert_eq!(client.reply().await, ok());
    expect_sets_past_read_ahead(&mut client).await;
    client.finish().await;
    admin.finish().await;
}

#[tokio::test]
async fn a_blocked_client_is_read_past_the_read_ahead_up_to_its_limit() {
    let port = common::start_server(None);
    let mut pusher = Client::connect(port).await;
    let mut client = Client::connect(port).await;
    let id = client.id().await;
    client.send(&["BLPOP", "list", "0"]).await;
    pusher.wait_until_blocked(id).await;
    send_past_read_ahead(&mut client).await;
    assert_eq!(pusher.call(&["LPUSH", "list", "a"]).await, common::int(1));
    assert_eq!(client.reply().await, array(vec![bulk("list"), bulk("a")]));
    expect_sets_past_read_ahead(&mut client).await;
    client.finish().await;
    pusher.finish().await;
}

#[tokio::test]
async fn a_paused_client_past_its_query_buffer_limit_is_closed() {
    let port = common::start_server_with_input_limits(limits(8 * MIB, 4 * MIB));
    let mut admin = Client::connect(port).await;
    let mut client = Client::connect(port).await;
    hold_a_write(&mut admin, &mut client).await;
    // Raw bytes, as the server may close the connection before it has
    // read them all.
    let _ = client
        .try_raw_write(&common::encode(&["SET", "big", &value(6 * MIB)]))
        .await;
    // As in Redis, while it is still paused, and without a reply, even to
    // the write it held. The socket closes only once the command thread
    // has dropped the client, so unpausing now cannot run that write.
    expect_silent_close(&mut client).await;
    assert_eq!(admin.call(&["CLIENT", "UNPAUSE"]).await, ok());
    admin.finish().await;
    expect_unset(port, "small").await;
    expect_unset(port, "big").await;
}

#[tokio::test]
async fn an_unauthenticated_client_held_by_a_pause_is_closed_past_one_mib() {
    // As Redis, which holds its `AUTH` and closes it once its query buffer
    // passes 1 MiB, while it is still paused.
    let (port, mut admin) = start_with_password().await;
    assert_eq!(admin.call(&["CLIENT", "PAUSE", "20000", "ALL"]).await, ok());
    let mut client = Client::connect(port).await;
    let mut bytes = common::encode(&["AUTH", "default", "pw"]);
    bytes.extend(common::encode(&["PING"]).repeat(8 * MIB / 14));
    let _ = client.try_raw_write(&bytes).await;
    expect_silent_close(&mut client).await;
    // The admin is held too, so it is dropped without its last reply.
}

/// Starting at `before`, send `CONFIG SET proto-max-bulk-len <after>`,
/// `pings` PINGs, `SET k` of 1.5 MiB, `STRLEN k` and `QUIT`, all in one
/// write, and return everything the server sends until it closes.
async fn set_after_config_set(before: usize, after: &str, pings: usize) -> String {
    let port = common::start_server_with_input_limits(limits(before, 4 * MIB));
    let mut bytes = common::encode(&["CONFIG", "SET", "proto-max-bulk-len", after]);
    bytes.extend(common::encode(&["PING"]).repeat(pings));
    bytes.extend(common::encode(&["SET", "k", &value(3 * MIB / 2)]));
    bytes.extend(common::encode(&["STRLEN", "k"]));
    bytes.extend(common::encode(&["QUIT"]));
    let mut client = send_lossy(port, &bytes).await;
    let (replies, _) = client.read_to_close().await;
    String::from_utf8(replies).unwrap()
}

/// Redis 8.12's replies to `set_after_config_set`: the limit that
/// applies to the `SET` either takes it or closes the connection.
fn replies_after_config_set(pings: usize, set_taken: bool) -> String {
    let mut replies = "+OK\r\n".to_owned() + &"+PONG\r\n".repeat(pings);
    if set_taken {
        replies += "+OK\r\n:1572864\r\n+OK\r\n";
    } else {
        replies += "-ERR Protocol error: invalid bulk length\r\n";
    }
    replies
}

#[tokio::test]
async fn a_bulk_whose_header_was_read_keeps_the_limit_it_was_read_with() {
    // As Redis keeps the length it read for the argument still arriving,
    // a limit lowered meanwhile does not apply to it.
    assert_eq!(
        set_after_config_set(2 * MIB, "1mb", 0).await,
        replies_after_config_set(0, true)
    );
}

#[tokio::test]
async fn requests_parsed_ahead_with_config_set_keep_the_old_limit() {
    // Redis parses 16 requests ahead of the one it runs, so a `SET` among
    // them is held to the limit from before the `CONFIG SET`.
    assert_eq!(
        set_after_config_set(2 * MIB, "1mb", 14).await,
        replies_after_config_set(14, true)
    );
    assert_eq!(
        set_after_config_set(MIB, "2mb", 0).await,
        replies_after_config_set(0, false)
    );
    assert_eq!(
        set_after_config_set(MIB, "2mb", 14).await,
        replies_after_config_set(14, false)
    );
}

#[tokio::test]
async fn requests_past_the_lookahead_of_config_set_take_the_new_limit() {
    assert_eq!(
        set_after_config_set(2 * MIB, "1mb", 15).await,
        replies_after_config_set(15, false)
    );
    assert_eq!(
        set_after_config_set(MIB, "2mb", 15).await,
        replies_after_config_set(15, true)
    );
}

#[tokio::test]
async fn a_config_set_queued_in_multi_applies_past_the_lookahead_of_exec() {
    let port = common::start_server_with_input_limits(limits(2 * MIB, 4 * MIB));
    for (pings, set_taken) in [(12, true), (13, false)] {
        let mut bytes = common::encode(&["MULTI"]);
        bytes.extend(common::encode(&[
            "CONFIG",
            "SET",
            "proto-max-bulk-len",
            "1mb",
        ]));
        bytes.extend(common::encode(&["EXEC"]));
        bytes.extend(common::encode(&["PING"]).repeat(pings));
        bytes.extend(common::encode(&["SET", "k", &value(3 * MIB / 2)]));
        bytes.extend(common::encode(&["STRLEN", "k"]));
        bytes.extend(common::encode(&["QUIT"]));
        let mut client = send_lossy(port, &bytes).await;
        let (replies, _) = client.read_to_close().await;
        let mut expected =
            "+OK\r\n+QUEUED\r\n*1\r\n+OK\r\n".to_owned() + &"+PONG\r\n".repeat(pings);
        expected += if set_taken {
            "+OK\r\n:1572864\r\n+OK\r\n"
        } else {
            "-ERR Protocol error: invalid bulk length\r\n"
        };
        assert_eq!(String::from_utf8(replies).unwrap(), expected);
        let mut admin = Client::connect(port).await;
        assert_eq!(
            admin
                .call(&["CONFIG", "SET", "proto-max-bulk-len", "2mb"])
                .await,
            ok()
        );
        admin.finish().await;
    }
}

#[tokio::test]
async fn requests_past_the_lookahead_of_reset_get_the_unauthenticated_limits() {
    // `RESET` takes the client back to needing `AUTH`. Redis parsed the
    // requests within its lookahead before it ran, so they get `NOAUTH`;
    // it parses the next one after, held to the 16 KiB limit.
    let (port, admin) = start_with_password().await;
    for (pings, echo_parsed) in [(14, true), (15, false)] {
        let mut client = Client::connect(port).await;
        assert_eq!(client.call(&["AUTH", "default", "pw"]).await, ok());
        let mut bytes = common::encode(&["RESET"]);
        bytes.extend(common::encode(&["PING"]).repeat(pings));
        bytes.extend(common::encode(&["ECHO", &value(20 * 1024)]));
        bytes.extend(common::encode(&["QUIT"]));
        let _ = client.try_raw_write(&bytes).await;
        let (replies, _) = client.read_to_close().await;
        let noauth = "-NOAUTH Authentication required.\r\n";
        let mut expected = "+RESET\r\n".to_owned() + &noauth.repeat(pings);
        if echo_parsed {
            expected += noauth;
            expected += "+OK\r\n";
        } else {
            expected += "-ERR Protocol error: unauthenticated bulk length\r\n";
        }
        assert_eq!(String::from_utf8(replies).unwrap(), expected);
    }
    admin.finish().await;
}
