//! GEOSEARCH's reply order and the way it reads its arguments, as Redis'
//! `georadiusGeneric` does. The replies are the bytes Redis 8.12 sent.

mod common;

use common::Client;

/// Members around 0, 0, which a GEOSEARCH from there finds in an order
/// other than their scores': `sw`, `nw`, `se`, `c`, `ne`, `far`.
async fn members(client: &mut Client) {
    client
        .send(&[
            "GEOADD", "geo", "10", "10", "ne", "10", "-10", "se", "-10", "10", "nw", "-10", "-10",
            "sw", "0.5", "0.5", "c", "100", "0", "far",
        ])
        .await;
    client.expect_raw(":6\r\n").await;
}

#[tokio::test]
async fn members_come_in_the_order_redis_scans_its_geohash_boxes() {
    let mut client = Client::connect(common::start_server(None)).await;
    members(&mut client).await;

    // The box around the center first, then its neighbours to the north,
    // south, east, west, north-east, north-west, south-east and south-west,
    // each in score order.
    client
        .send(&[
            "GEOSEARCH",
            "geo",
            "FROMLONLAT",
            "0",
            "0",
            "BYRADIUS",
            "2000",
            "km",
        ])
        .await;
    client
        .expect_raw("*5\r\n$1\r\nc\r\n$2\r\nne\r\n$2\r\nse\r\n$2\r\nnw\r\n$2\r\nsw\r\n")
        .await;
    // Wider boxes, from a coarser step.
    client
        .send(&[
            "GEOSEARCH",
            "geo",
            "FROMLONLAT",
            "0",
            "0",
            "BYRADIUS",
            "15000",
            "km",
        ])
        .await;
    client
        .expect_raw(
            "*6\r\n$1\r\nc\r\n$2\r\nne\r\n$3\r\nfar\r\n$2\r\nse\r\n$2\r\nnw\r\n$2\r\nsw\r\n",
        )
        .await;
}

#[tokio::test]
async fn options_come_in_any_order_and_the_last_one_counts() {
    let mut client = Client::connect(common::start_server(None)).await;
    members(&mut client).await;

    client
        .send(&[
            "GEOSEARCH",
            "geo",
            "BYRADIUS",
            "2000",
            "km",
            "FROMLONLAT",
            "0",
            "0",
        ])
        .await;
    client
        .expect_raw("*5\r\n$1\r\nc\r\n$2\r\nne\r\n$2\r\nse\r\n$2\r\nnw\r\n$2\r\nsw\r\n")
        .await;
    client
        .send(&[
            "GEOSEARCH",
            "geo",
            "FROMLONLAT",
            "0",
            "0",
            "FROMLONLAT",
            "10",
            "10",
            "BYRADIUS",
            "2000",
            "km",
            "BYRADIUS",
            "1",
            "km",
        ])
        .await;
    client.expect_raw("*1\r\n$2\r\nne\r\n").await;
}

#[tokio::test]
async fn option_words_are_checked() {
    let mut client = Client::connect(common::start_server(None)).await;
    members(&mut client).await;

    for command in [
        &[
            "GEOSEARCH",
            "geo",
            "FOO",
            "0",
            "0",
            "BYRADIUS",
            "2000",
            "km",
        ][..],
        &[
            "GEOSEARCH",
            "geo",
            "FROMLONLAT",
            "0",
            "0",
            "BAR",
            "2000",
            "km",
        ],
        // BYRADIUS without its unit.
        &[
            "GEOSEARCH",
            "geo",
            "FROMLONLAT",
            "0",
            "0",
            "BYRADIUS",
            "2000",
        ],
    ] {
        client.send(command).await;
        client.expect_raw("-ERR syntax error\r\n").await;
    }

    // Named as sent.
    client
        .send(&[
            "geoSearch",
            "geo",
            "BYRADIUS",
            "1",
            "km",
            "BYRADIUS",
            "2",
            "km",
        ])
        .await;
    client
        .expect_raw(
            "-ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for geoSearch\r\n",
        )
        .await;
    client
        .send(&[
            "GeoSearch",
            "geo",
            "FROMLONLAT",
            "0",
            "0",
            "FROMLONLAT",
            "1",
            "1",
        ])
        .await;
    client
        .expect_raw("-ERR exactly one of BYRADIUS and BYBOX can be specified for GeoSearch\r\n")
        .await;
}

#[tokio::test]
async fn the_key_is_looked_up_before_the_arguments_are_read() {
    let mut client = Client::connect(common::start_server(None)).await;
    client.send(&["SET", "str", "v"]).await;
    client.expect_raw("+OK\r\n").await;

    for command in [
        &[
            "GEOSEARCH",
            "str",
            "FROMLONLAT",
            "x",
            "0",
            "BYRADIUS",
            "1",
            "km",
        ][..],
        &["GEOSEARCH", "str", "FOO", "1", "2", "3", "4", "5"],
    ] {
        client.send(command).await;
        client
            .expect_raw("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
            .await;
    }

    // A missing key still has its arguments read.
    client
        .send(&["GEOSEARCH", "missing", "FOO", "1", "2", "3", "4", "5"])
        .await;
    client.expect_raw("-ERR syntax error\r\n").await;
    client
        .send(&[
            "GEOSEARCH",
            "missing",
            "FROMLONLAT",
            "x",
            "0",
            "BYRADIUS",
            "1",
            "km",
        ])
        .await;
    client
        .expect_raw("-ERR value is not a valid float\r\n")
        .await;
    client
        .send(&[
            "GEOSEARCH",
            "missing",
            "FROMLONLAT",
            "0",
            "0",
            "BYRADIUS",
            "1",
            "km",
        ])
        .await;
    client.expect_raw("*0\r\n").await;
}

#[tokio::test]
async fn boxes_wrap_around_the_antimeridian() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send(&[
            "GEOADD", "am", "179.95", "0.01", "e1", "-179.95", "0.01", "w1", "179.99", "-0.01",
            "e2", "-179.99", "-0.01", "w2", "179.9", "0.02", "e3", "-179.9", "0.02", "w3",
        ])
        .await;
    client.expect_raw(":6\r\n").await;

    // From either side, the boxes on that side come first.
    client
        .send(&[
            "GEOSEARCH",
            "am",
            "FROMLONLAT",
            "179.97",
            "0",
            "BYRADIUS",
            "30",
            "km",
        ])
        .await;
    client
        .expect_raw(
            "*6\r\n$2\r\ne3\r\n$2\r\ne1\r\n$2\r\ne2\r\n$2\r\nw1\r\n$2\r\nw3\r\n$2\r\nw2\r\n",
        )
        .await;
    client
        .send(&[
            "GEOSEARCH",
            "am",
            "FROMLONLAT",
            "-179.97",
            "0",
            "BYRADIUS",
            "30",
            "km",
        ])
        .await;
    client
        .expect_raw(
            "*6\r\n$2\r\nw1\r\n$2\r\nw3\r\n$2\r\nw2\r\n$2\r\ne3\r\n$2\r\ne1\r\n$2\r\ne2\r\n",
        )
        .await;
}

#[tokio::test]
async fn options_not_run_yet_are_taken_only_where_redis_takes_them() {
    let mut client = Client::connect(common::start_server(None)).await;
    members(&mut client).await;

    for command in [
        // COUNT without its number.
        &[
            "GEOSEARCH",
            "geo",
            "FROMLONLAT",
            "0",
            "0",
            "BYRADIUS",
            "1",
            "km",
            "COUNT",
        ][..],
        // FROMMEMBER after FROMLONLAT.
        &[
            "GEOSEARCH",
            "geo",
            "FROMLONLAT",
            "0",
            "0",
            "FROMMEMBER",
            "c",
            "BYRADIUS",
            "1",
            "km",
        ],
        // BYBOX after BYRADIUS.
        &[
            "GEOSEARCH",
            "geo",
            "FROMLONLAT",
            "0",
            "0",
            "BYRADIUS",
            "1",
            "km",
            "BYBOX",
            "1",
            "1",
            "km",
        ],
    ] {
        client.send(command).await;
        client.expect_raw("-ERR syntax error\r\n").await;
    }
}
