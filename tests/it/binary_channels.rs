//! Pub/sub channels and messages may be any bytes, as in Redis. The
//! replies are the bytes Redis 8.12 sent for the same commands.

use crate::common;

use common::Client;

/// A RESP request of `parts`, which may hold bytes that are not UTF-8.
fn request(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Send `parts` from `c` and check its reply.
async fn check(c: &mut Client, parts: &[&[u8]], expected: &[u8]) {
    c.raw_write(&request(parts)).await;
    c.expect_raw(expected).await;
}

#[tokio::test]
async fn channels_and_messages_may_be_any_bytes() {
    let port = common::start_server(None);
    let mut sub = Client::connect(port).await;
    let mut publisher = Client::connect(port).await;
    // Each name, NULs and all, is its own channel, and one named twice is
    // confirmed twice.
    check(
        &mut sub,
        &[b"SUBSCRIBE", b"\xff", b"c\x00\xfe", b"\xff"],
        b"*3\r\n$9\r\nsubscribe\r\n$1\r\n\xff\r\n:1\r\n*3\r\n$9\r\nsubscribe\r\n$3\r\nc\x00\xfe\r\n:2\r\n*3\r\n$9\r\nsubscribe\r\n$1\r\n\xff\r\n:2\r\n",
    )
    .await;
    check(
        &mut publisher,
        &[b"PUBLISH", b"\xff", b"\xfe\x00m"],
        b":1\r\n",
    )
    .await;
    sub.expect_raw(b"*3\r\n$7\r\nmessage\r\n$1\r\n\xff\r\n$3\r\n\xfe\x00m\r\n")
        .await;
    check(&mut publisher, &[b"PUBLISH", b"c\x00\xfe", b"x"], b":1\r\n").await;
    sub.expect_raw(b"*3\r\n$7\r\nmessage\r\n$3\r\nc\x00\xfe\r\n$1\r\nx\r\n")
        .await;
    // A channel name is not cut at a NUL.
    check(&mut publisher, &[b"PUBLISH", b"c", b"x"], b":0\r\n").await;
    check(&mut publisher, &[b"PUBLISH", b"plain", b"\x80"], b":0\r\n").await;
    check(
        &mut sub,
        &[b"UNSUBSCRIBE", b"\xff"],
        b"*3\r\n$11\r\nunsubscribe\r\n$1\r\n\xff\r\n:1\r\n",
    )
    .await;
    check(
        &mut sub,
        &[b"UNSUBSCRIBE"],
        b"*3\r\n$11\r\nunsubscribe\r\n$3\r\nc\x00\xfe\r\n:0\r\n",
    )
    .await;
    check(&mut publisher, &[b"PUBLISH", b"\xff", b"m"], b":0\r\n").await;
    sub.finish().await;
}

#[tokio::test]
async fn unsubscribe_without_a_subscription_names_channels_of_any_bytes() {
    let mut c = Client::connect(common::start_server(None)).await;
    check(
        &mut c,
        &[b"UNSUBSCRIBE", b"\xff", b"a"],
        b"*3\r\n$11\r\nunsubscribe\r\n$1\r\n\xff\r\n:0\r\n*3\r\n$11\r\nunsubscribe\r\n$1\r\na\r\n:0\r\n",
    )
    .await;
}
