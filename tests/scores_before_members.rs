//! ZADD and GEOADD read every score or coordinate before any member, as
//! Redis does, so a bad score in a later pair is reported before a member
//! this server cannot store. The replies are the bytes Redis 8.12 sent.

mod common;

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

#[tokio::test]
async fn zadd_reads_every_score_before_any_member() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .raw_write(&request(&[b"ZADD", b"z", b"1", b"\xff", b"abc", b"m"]))
        .await;
    client
        .expect_raw("-ERR value is not a valid float\r\n")
        .await;
    // Nothing was added.
    client.send(&["EXISTS", "z"]).await;
    client.expect_raw(":0\r\n").await;
}

#[tokio::test]
async fn geoadd_reads_every_coordinate_before_any_member() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .raw_write(&request(&[
            b"GEOADD", b"g", b"1", b"1", b"\xff", b"x", b"1", b"m",
        ]))
        .await;
    client
        .expect_raw("-ERR value is not a valid float\r\n")
        .await;
    client
        .raw_write(&request(&[
            b"GEOADD", b"g", b"1", b"1", b"\xff", b"1", b"100", b"m",
        ]))
        .await;
    client
        .expect_raw("-ERR invalid longitude,latitude pair 1.000000,100.000000\r\n")
        .await;
    client.send(&["EXISTS", "g"]).await;
    client.expect_raw(":0\r\n").await;
}
