//! Numeric arguments, read as Redis 8.12 reads them: integers as
//! `string2ll` does, floats as `string2d` does, which takes what `strtod`
//! takes, hexadecimal included, and timeouts in seconds as `string2ld`
//! does, in `long double`. The replies are the bytes Redis 8.12 sent.

use crate::common;

use common::{encode, Client};

const NOT_AN_INTEGER: &str = "-ERR value is not an integer or out of range\r\n";
const NOT_A_FLOAT: &str = "-ERR value is not a valid float\r\n";

#[tokio::test]
async fn scores_and_coordinates_are_read_as_strtod_reads_them() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["ZADD", "z", "0x10", "a", "4e-320", "b"],
            &["ZSCORE", "z", "a"],
            &["ZSCORE", "z", "b"],
            &["ZADD", "z", " 1", "c"],
            &["ZADD", "z", "1e400", "c"],
            &["ZADD", "z", "1e-400", "c"],
            &["ZADD", "z", "nan", "c"],
            &["GEOADD", "g", "0x10", "0x1p3", "m"],
            &["GEOPOS", "g", "m"],
            &[
                "GEOSEARCH",
                "g",
                "FROMLONLAT",
                "16",
                "8",
                "BYRADIUS",
                "0x1p3",
                "km",
            ],
        ])
        .await;
    client
        .expect_raw(
            [
                ":2\r\n",
                "$2\r\n16\r\n",
                "$6\r\n4e-320\r\n",
                NOT_A_FLOAT,
                NOT_A_FLOAT,
                NOT_A_FLOAT,
                NOT_A_FLOAT,
                ":1\r\n",
                "*1\r\n*2\r\n$16\r\n16.0000017285347\r\n$15\r\n7.9999994752256\r\n",
                "*1\r\n$1\r\nm\r\n",
            ]
            .concat(),
        )
        .await;
    client.finish().await;
}

#[tokio::test]
async fn geosearch_checks_its_center_and_radius_as_redis_does() {
    let mut client = Client::connect(common::start_server(None)).await;
    let search =
        |lon: &'static str, lat: &'static str, radius: &'static str, unit: &'static str| {
            [
                "GEOSEARCH",
                "g",
                "FROMLONLAT",
                lon,
                lat,
                "BYRADIUS",
                radius,
                unit,
            ]
        };
    client
        .send_many(&[
            &search("x", "0", "x", "km"),
            &search("1e-400", "0", "1", "km"),
            &search("200", "0", "x", "km"),
            &search("0", "-91", "1", "km"),
            &search("-inf", "0", "1", "km"),
            &search("0", "0", "x", "km"),
            &search("0", "0", "-1", "xx"),
            &search("0", "0", "1", "xx"),
        ])
        .await;
    client
        .expect_raw(
            [
                NOT_A_FLOAT,
                NOT_A_FLOAT,
                "-ERR invalid longitude,latitude pair 200.000000,0.000000\r\n",
                "-ERR invalid longitude,latitude pair 0.000000,-91.000000\r\n",
                "-ERR invalid longitude,latitude pair -inf,0.000000\r\n",
                "-ERR need numeric radius\r\n",
                "-ERR radius cannot be negative\r\n",
                "-ERR unsupported unit provided. please use M, KM, FT, MI\r\n",
            ]
            .concat(),
        )
        .await;
    client.finish().await;
}

#[tokio::test]
async fn blpop_reads_its_timeout_as_redis_does() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    for (timeout, reply) in [
        ("x", "-ERR timeout is not a float or out of range\r\n"),
        (" 1", "-ERR timeout is not a float or out of range\r\n"),
        ("nan", "-ERR timeout is not a float or out of range\r\n"),
        // Too small even for a `long double`.
        ("1e-5000", "-ERR timeout is not a float or out of range\r\n"),
        // Too large for a double, but not for a `long double`.
        ("1e400", "-ERR timeout is out of range\r\n"),
        ("inf", "-ERR timeout is out of range\r\n"),
        // Within an `i64` of milliseconds, but not once added to the time.
        ("9223372036854775.0", "-ERR timeout is out of range\r\n"),
        ("-1", "-ERR timeout is negative\r\n"),
        ("-inf", "-ERR timeout is negative\r\n"),
        ("-1e400", "-ERR timeout is negative\r\n"),
        // A quarter of a second's sixty-fourth: 4 ms, rounded up.
        ("0x0.01", "*-1\r\n"),
    ] {
        client.send(&["BLPOP", "missing", timeout]).await;
        client.expect_raw(reply).await;
    }

    // Rounded up to 0 ms, which waits until served.
    let mut pusher = Client::connect(port).await;
    let id = client.id().await;
    client.send(&["BLPOP", "l", "-0.0001"]).await;
    pusher.wait_until_blocked(id).await;
    pusher.send(&["RPUSH", "l", "a"]).await;
    pusher.expect_raw(":1\r\n").await;
    client.expect_raw("*2\r\n$1\r\nl\r\n$1\r\na\r\n").await;
    client.finish().await;
    pusher.finish().await;
}

#[tokio::test]
async fn wait_reads_its_arguments_as_redis_does() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send_many(&[
            &["WAIT", "+0", "0"],
            &["WAIT", "x", "0"],
            &["WAIT", "1.5", "0"],
            &["WAIT", "0", "01"],
            &["WAIT", "0", "-1"],
            &["WAIT", "0", "9223372036854775807"],
            &["WAIT", "-1", "0"],
        ])
        .await;
    client
        .expect_raw(
            [
                NOT_AN_INTEGER,
                NOT_AN_INTEGER,
                NOT_AN_INTEGER,
                "-ERR timeout is not an integer or out of range\r\n",
                "-ERR timeout is negative\r\n",
                "-ERR timeout is out of range\r\n",
                ":0\r\n",
            ]
            .concat(),
        )
        .await;
    client.finish().await;
}

#[tokio::test]
async fn psync_reads_its_offset_as_redis_does() {
    let port = common::start_server(None);
    for offset in ["+5", "05"] {
        let mut client = Client::connect(port).await;
        client.raw_write(&encode(&["PSYNC", "abc", offset])).await;
        client.expect_raw(NOT_AN_INTEGER).await;
        client.finish().await;
    }
}
