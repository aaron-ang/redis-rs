//! Geo commands on sorted-set members whose scores are not geohashes, as
//! ZADD can store. The replies are the bytes Redis 8.12 sent.

use crate::common;

use common::Client;

/// Members `a` to `f` and `h` to `j`, whose scores are, in turn: +inf;
/// negative; 2^52, one past the largest geohash; the largest geohash;
/// negative but above -1; zero; fractional; negative zero; and the
/// largest score below 2^52.
async fn scores(client: &mut Client) {
    client
        .send(&[
            "ZADD",
            "g",
            "+inf",
            "a",
            "-1",
            "b",
            "4503599627370496",
            "c",
            "4503599627370495",
            "d",
            "-0.5",
            "e",
            "0",
            "f",
            "1.5",
            "h",
            "-0",
            "i",
            "4503599627370495.5",
            "j",
        ])
        .await;
    client.expect_raw(":9\r\n").await;
}

#[tokio::test]
async fn geopos_decodes_any_score_as_redis_does() {
    let mut client = Client::connect(common::start_server(None)).await;
    scores(&mut client).await;
    client
        .send(&["GEOPOS", "g", "a", "b", "c", "d", "e", "f", "h", "i", "j"])
        .await;
    client
        .expect_raw(concat!(
            "*9\r\n",
            "*2\r\n$3\r\n180\r\n$11\r\n85.05112878\r\n",
            "*2\r\n$19\r\n-179.99999731779099\r\n$18\r\n-85.05112751263943\r\n",
            "*2\r\n$19\r\n-179.99999731779099\r\n$11\r\n85.05112878\r\n",
            "*2\r\n$18\r\n179.99999731779099\r\n$17\r\n85.05112751263943\r\n",
            "*2\r\n$19\r\n-179.99999731779099\r\n$18\r\n-85.05112751263943\r\n",
            "*2\r\n$19\r\n-179.99999731779099\r\n$18\r\n-85.05112751263943\r\n",
            "*2\r\n$19\r\n-179.99999731779099\r\n$18\r\n-85.05112497791825\r\n",
            "*2\r\n$19\r\n-179.99999731779099\r\n$18\r\n-85.05112751263943\r\n",
            "*2\r\n$18\r\n179.99999731779099\r\n$17\r\n85.05112751263943\r\n",
        ))
        .await;
    client.finish().await;
}

#[tokio::test]
async fn geodist_decodes_any_score_as_redis_does() {
    let mut client = Client::connect(common::start_server(None)).await;
    scores(&mut client).await;
    client
        .send_many(&[
            &["GEODIST", "g", "a", "b", "km"],
            &["GEODIST", "g", "a", "c"],
        ])
        .await;
    client
        .expect_raw("$10\r\n18919.8446\r\n$6\r\n0.0257\r\n")
        .await;
    client.finish().await;
}

/// Redis searches the score ranges of geohash boxes, so a member whose
/// score is outside `0..2^52` is never found, wherever it decodes to.
#[tokio::test]
async fn geosearch_skips_scores_outside_the_geohash_range() {
    let mut client = Client::connect(common::start_server(None)).await;
    scores(&mut client).await;
    client
        .send_many(&[
            &[
                "GEOSEARCH",
                "g",
                "FROMLONLAT",
                "180",
                "85.05",
                "BYRADIUS",
                "100",
                "km",
            ],
            &[
                "GEOSEARCH",
                "g",
                "FROMLONLAT",
                "-180",
                "-85.05",
                "BYRADIUS",
                "100",
                "km",
            ],
        ])
        .await;
    client
        .expect_raw("*2\r\n$1\r\nd\r\n$1\r\nj\r\n*3\r\n$1\r\nf\r\n$1\r\ni\r\n$1\r\nh\r\n")
        .await;
    client.finish().await;
}
