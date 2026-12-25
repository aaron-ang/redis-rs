//! The indices of LRANGE and ZRANGE, which Redis reads as `string2ll`
//! does, before it looks the key up. The replies are the bytes Redis 8.12
//! sent.

use crate::common;

use common::Client;

const NOT_AN_INTEGER: &str = "-ERR value is not an integer or out of range\r\n";

#[tokio::test]
async fn range_indices_must_be_canonical_integers() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["RPUSH", "l", "a", "b", "c"],
            &["ZADD", "z", "1", "a", "2", "b", "3", "c"],
        ])
        .await;
    client.expect_raw(":3\r\n:3\r\n").await;

    for command in ["LRANGE", "ZRANGE"] {
        let key = if command == "LRANGE" { "l" } else { "z" };
        for (start, stop) in [
            ("x", "0"),
            ("+1", "2"),
            ("01", "2"),
            ("-0", "2"),
            (" 1", "2"),
            ("", "2"),
            ("1 ", "2"),
            ("1", "+2"),
            ("1", "02"),
            ("0", "-0"),
            ("9223372036854775808", "1"),
            ("-9223372036854775809", "1"),
        ] {
            client.send(&[command, key, start, stop]).await;
            client.expect_raw(NOT_AN_INTEGER).await;
        }
        client.send(&[command, key, "1", "2"]).await;
        client.expect_raw("*2\r\n$1\r\nb\r\n$1\r\nc\r\n").await;
        client
            .send(&[command, key, "-9223372036854775808", "9223372036854775807"])
            .await;
        client
            .expect_raw("*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n")
            .await;
    }
    client.finish().await;
}

#[tokio::test]
async fn range_indices_are_checked_before_the_key_type() {
    let mut client = Client::connect(common::start_server(None)).await;
    client.send(&["SET", "k", "v"]).await;
    client.expect_raw("+OK\r\n").await;
    for command in ["LRANGE", "ZRANGE"] {
        client.send(&[command, "k", "+1", "-1"]).await;
        client.expect_raw(NOT_AN_INTEGER).await;
        client.send(&[command, "k", "1", "-1"]).await;
        client
            .expect_raw("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
            .await;
        // A missing key is no exception, nor a key that is not UTF-8.
        client.send(&[command, "missing", "+1", "2"]).await;
        client.expect_raw(NOT_AN_INTEGER).await;
        let frame = [
            format!("*4\r\n${}\r\n{command}\r\n", command.len()).as_bytes(),
            b"$1\r\n\xff\r\n$1\r\nx\r\n$1\r\n0\r\n",
        ]
        .concat();
        client.raw_write(&frame).await;
        client.expect_raw(NOT_AN_INTEGER).await;
    }
    client.finish().await;
}
