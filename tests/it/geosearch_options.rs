//! GEOSEARCH's options and GEOSEARCHSTORE, as Redis' `georadiusGeneric`
//! runs them. The replies are the bytes Redis 8.12 sent, built without
//! fused multiply-adds as on x86-64, where the last digits of a coordinate
//! or a stored distance can otherwise differ.

use crate::common;

use std::time::Duration;

use common::{Client, Value};
use redis_rs::AppendFsync;
use tokio::time::sleep;

/// Send `command`, split on spaces, and expect `reply`'s bytes.
async fn expect(client: &mut Client, command: &str, reply: &str) {
    let parts: Vec<&str> = command.split(' ').collect();
    client.send(&parts).await;
    client.expect_raw(reply).await;
}

/// Run each `(command, reply)` in turn.
async fn expect_all(client: &mut Client, cases: &[(&str, &str)]) {
    for &(command, reply) in cases {
        expect(client, command, reply).await;
    }
}

/// A client of a new server with `geo`, members around 0, 0 (`c` nearest,
/// then `ne`, `se`, `nw` and `sw` at the same distance, and `far` out of
/// reach), and `Sicily`.
async fn client() -> Client {
    let mut client = Client::connect(common::start_server(None)).await;
    expect_all(
        &mut client,
        &[
            (
                "GEOADD geo 10 10 ne 10 -10 se -10 10 nw -10 -10 sw 0.5 0.5 c 100 0 far",
                ":6\r\n",
            ),
            (
                "GEOADD Sicily 13.361389 38.115556 Palermo 15.087269 37.502669 Catania",
                ":2\r\n",
            ),
        ],
    )
    .await;
    client
}

#[tokio::test]
async fn with_options_nest_each_member_as_redis_does() {
    let mut client = client().await;
    expect_all(
        &mut client,
        &[
            (
                "GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 200 km WITHDIST",
                "*2\r\n*2\r\n$7\r\nPalermo\r\n$8\r\n190.4424\r\n*2\r\n$7\r\nCatania\r\n$7\r\n56.4413\r\n",
            ),
            (
                "GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 200 km WITHHASH",
                "*2\r\n*2\r\n$7\r\nPalermo\r\n:3479099956230698\r\n*2\r\n$7\r\nCatania\r\n:3479447370796909\r\n",
            ),
            (
                "GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 200 km WITHCOORD",
                "*2\r\n*2\r\n$7\r\nPalermo\r\n*2\r\n$18\r\n13.361389338970184\r\n$16\r\n38.1155563954963\r\n\
                 *2\r\n$7\r\nCatania\r\n*2\r\n$18\r\n15.087267458438873\r\n$17\r\n37.50266842333162\r\n",
            ),
            // Always the distance, the hash and the coordinates, in that order.
            (
                "GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 200 km WITHCOORD WITHDIST WITHHASH ASC",
                "*2\r\n*4\r\n$7\r\nCatania\r\n$7\r\n56.4413\r\n:3479447370796909\r\n\
                 *2\r\n$18\r\n15.087267458438873\r\n$17\r\n37.50266842333162\r\n\
                 *4\r\n$7\r\nPalermo\r\n$8\r\n190.4424\r\n:3479099956230698\r\n\
                 *2\r\n$18\r\n13.361389338970184\r\n$16\r\n38.1155563954963\r\n",
            ),
            (
                "GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 200 km withhash withdist desc",
                "*2\r\n*3\r\n$7\r\nPalermo\r\n$8\r\n190.4424\r\n:3479099956230698\r\n\
                 *3\r\n$7\r\nCatania\r\n$7\r\n56.4413\r\n:3479447370796909\r\n",
            ),
        ],
    )
    .await;
}

/// Distances are in the search's unit, to four decimals.
#[tokio::test]
async fn distances_come_in_the_unit_of_the_search() {
    let mut client = client().await;
    expect_all(
        &mut client,
        &[
            (
                "GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 200000 m WITHDIST",
                "*2\r\n*2\r\n$7\r\nPalermo\r\n$11\r\n190442.4298\r\n*2\r\n$7\r\nCatania\r\n$10\r\n56441.2579\r\n",
            ),
            (
                "GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 124.3 mi WITHDIST",
                "*2\r\n*2\r\n$7\r\nPalermo\r\n$8\r\n118.3357\r\n*2\r\n$7\r\nCatania\r\n$7\r\n35.0711\r\n",
            ),
            (
                "GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 656200 FT WITHDIST",
                "*2\r\n*2\r\n$7\r\nPalermo\r\n$11\r\n624811.1215\r\n*2\r\n$7\r\nCatania\r\n$11\r\n185174.7305\r\n",
            ),
            (
                "GEOSEARCH geo FROMMEMBER ne BYBOX 2300 2300 km ASC WITHDIST",
                "*2\r\n*2\r\n$2\r\nne\r\n$6\r\n0.0000\r\n*2\r\n$1\r\nc\r\n$9\r\n1490.3175\r\n",
            ),
        ],
    )
    .await;
}

/// COUNT keeps the nearest, or with DESC the farthest; with ANY it stops
/// at the first it finds, in the order Redis scans, and only then sorts.
#[tokio::test]
async fn count_keeps_the_nearest_unless_with_any() {
    let mut client = client().await;
    expect(
        &mut client,
        "GEOADD line 0 0 p0 1 0 p1 2 0 p2 3 0 p3 4 0 p4 5 0 p5",
        ":6\r\n",
    )
    .await;
    expect_all(
        &mut client,
        &[
            (
                "GEOSEARCH line FROMLONLAT 2.9 0 BYRADIUS 400 km",
                "*6\r\n$2\r\np0\r\n$2\r\np1\r\n$2\r\np2\r\n$2\r\np3\r\n$2\r\np4\r\n$2\r\np5\r\n",
            ),
            (
                "GEOSEARCH line FROMLONLAT 2.9 0 BYRADIUS 400 km COUNT 3",
                "*3\r\n$2\r\np3\r\n$2\r\np2\r\n$2\r\np4\r\n",
            ),
            (
                "GEOSEARCH line FROMLONLAT 3 0 BYRADIUS 400 km COUNT 2 DESC",
                "*2\r\n$2\r\np0\r\n$2\r\np1\r\n",
            ),
            (
                "GEOSEARCH line FROMLONLAT 2.9 0 BYRADIUS 400 km COUNT 3 ANY",
                "*3\r\n$2\r\np0\r\n$2\r\np1\r\n$2\r\np2\r\n",
            ),
            (
                "GEOSEARCH line FROMLONLAT 2.9 0 BYRADIUS 400 km COUNT 3 ANY DESC",
                "*3\r\n$2\r\np0\r\n$2\r\np1\r\n$2\r\np2\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYRADIUS 2000 km COUNT 2 ANY DESC",
                "*2\r\n$2\r\nne\r\n$1\r\nc\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYRADIUS 2000 km COUNT 10 ANY",
                "*5\r\n$1\r\nc\r\n$2\r\nne\r\n$2\r\nse\r\n$2\r\nnw\r\n$2\r\nsw\r\n",
            ),
            // The last COUNT counts.
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYRADIUS 2000 km COUNT 3 COUNT 1",
                "*1\r\n$1\r\nc\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYRADIUS 2000 km DESC",
                "*5\r\n$2\r\nne\r\n$2\r\nse\r\n$2\r\nnw\r\n$2\r\nsw\r\n$1\r\nc\r\n",
            ),
        ],
    )
    .await;
}

/// Members at the same distance keep the order they were found in when
/// all are sorted, as glibc's merge sort keeps them, and come in the
/// order Redis' `pqsort` leaves them when only the first are.
#[tokio::test]
async fn ties_sort_as_redis_sorts_them() {
    let mut client = client().await;
    expect(
        &mut client,
        "GEOADD tie 10 10 t0 10 10 t1 10 10 t2 10 10 t3 10 10 t4 10 10 t5 10 10 t6 10 10 t7 \
         10 10 t8 10 10 t9 10.001 10 u0 10.001 10 u1 10.001 10 u2 9.999 10 v0 9.999 10 v1",
        ":15\r\n",
    )
    .await;
    expect_all(
        &mut client,
        &[
            (
                "GEOSEARCH tie FROMLONLAT 10.0004 10 BYRADIUS 1 km ASC",
                "*15\r\n$2\r\nt0\r\n$2\r\nt1\r\n$2\r\nt2\r\n$2\r\nt3\r\n$2\r\nt4\r\n$2\r\nt5\r\n\
                 $2\r\nt6\r\n$2\r\nt7\r\n$2\r\nt8\r\n$2\r\nt9\r\n$2\r\nu0\r\n$2\r\nu1\r\n$2\r\nu2\r\n\
                 $2\r\nv0\r\n$2\r\nv1\r\n",
            ),
            (
                "GEOSEARCH tie FROMLONLAT 10.0004 10 BYRADIUS 1 km DESC",
                "*15\r\n$2\r\nv0\r\n$2\r\nv1\r\n$2\r\nu0\r\n$2\r\nu1\r\n$2\r\nu2\r\n$2\r\nt0\r\n\
                 $2\r\nt1\r\n$2\r\nt2\r\n$2\r\nt3\r\n$2\r\nt4\r\n$2\r\nt5\r\n$2\r\nt6\r\n$2\r\nt7\r\n\
                 $2\r\nt8\r\n$2\r\nt9\r\n",
            ),
            (
                "GEOSEARCH tie FROMLONLAT 10.0004 10 BYRADIUS 1 km COUNT 7",
                "*7\r\n$2\r\nt7\r\n$2\r\nt9\r\n$2\r\nt0\r\n$2\r\nt1\r\n$2\r\nt2\r\n$2\r\nt3\r\n$2\r\nt4\r\n",
            ),
            (
                "GEOSEARCH tie FROMLONLAT 10.0004 10 BYRADIUS 1 km COUNT 12 DESC",
                "*12\r\n$2\r\nv0\r\n$2\r\nv1\r\n$2\r\nu2\r\n$2\r\nu0\r\n$2\r\nu1\r\n$2\r\nt2\r\n\
                 $2\r\nt4\r\n$2\r\nt5\r\n$2\r\nt6\r\n$2\r\nt7\r\n$2\r\nt8\r\n$2\r\nt9\r\n",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn frommember_and_bybox_search_as_redis_does() {
    let mut client = client().await;
    expect_all(
        &mut client,
        &[
            (
                "GEOSEARCH geo FROMMEMBER c BYRADIUS 2000 km ASC",
                "*5\r\n$1\r\nc\r\n$2\r\nne\r\n$2\r\nnw\r\n$2\r\nse\r\n$2\r\nsw\r\n",
            ),
            // The last FROMMEMBER counts.
            (
                "GEOSEARCH geo FROMMEMBER c FROMMEMBER ne BYRADIUS 1 km",
                "*1\r\n$2\r\nne\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYBOX 2300 1000 km",
                "*1\r\n$1\r\nc\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYBOX 2300 2300 km DESC WITHDIST",
                "*5\r\n*2\r\n$2\r\nne\r\n$9\r\n1568.9633\r\n*2\r\n$2\r\nse\r\n$9\r\n1568.9633\r\n\
                 *2\r\n$2\r\nnw\r\n$9\r\n1568.9633\r\n*2\r\n$2\r\nsw\r\n$9\r\n1568.9633\r\n\
                 *2\r\n$1\r\nc\r\n$7\r\n78.6483\r\n",
            ),
            (
                "GEOSEARCH geo FROMMEMBER nosuch BYRADIUS 1 km",
                "-ERR could not decode requested zset member\r\n",
            ),
            // A missing key has no members to look for.
            ("GEOSEARCH nosuch FROMMEMBER nosuch BYRADIUS 1 km", "*0\r\n"),
            (
                "GEOSEARCH nosuch FROMMEMBER nosuch BYBOX 1 1 km COUNT 1 ANY WITHDIST",
                "*0\r\n",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn option_errors_are_redis_errors() {
    let mut client = client().await;
    expect_all(
        &mut client,
        &[
            ("SET str x", "+OK\r\n"),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYRADIUS 1 km COUNT 0",
                "-ERR COUNT must be > 0\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYRADIUS 1 km COUNT -1",
                "-ERR COUNT must be > 0\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYRADIUS 1 km COUNT x",
                "-ERR value is not an integer or out of range\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYRADIUS 1 km ANY",
                "-ERR the ANY argument requires COUNT argument\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYBOX x 1 km",
                "-ERR need numeric width\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYBOX 1 x km",
                "-ERR need numeric height\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYBOX -1 1 km",
                "-ERR height or width cannot be negative\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYBOX 1 -1 km",
                "-ERR height or width cannot be negative\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYBOX 1 1 yd",
                "-ERR unsupported unit provided. please use M, KM, FT, MI\r\n",
            ),
            (
                "GEOSEARCH geo FROMLONLAT 0 0 BYBOX 1 1",
                "-ERR syntax error\r\n",
            ),
            // FROMLONLAT after FROMMEMBER, and BYRADIUS after BYBOX.
            (
                "GEOSEARCH geo FROMMEMBER c FROMLONLAT 0 0 BYRADIUS 1 km",
                "-ERR syntax error\r\n",
            ),
            (
                "GEOSEARCH geo FROMMEMBER c BYBOX 1 1 km BYRADIUS 1 km",
                "-ERR syntax error\r\n",
            ),
            // GEOSEARCHSTORE's options.
            (
                "GEOSEARCH geo FROMMEMBER c BYRADIUS 1 km STOREDIST",
                "-ERR syntax error\r\n",
            ),
            (
                "GEOSEARCH geo FROMMEMBER c BYRADIUS 1 km STORE dst",
                "-ERR syntax error\r\n",
            ),
            // The type is checked before the options, the member after.
            (
                "GEOSEARCH str FROMMEMBER c BYRADIUS 1 km bogus",
                "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
            ),
            (
                "GEOSEARCH geo FROMMEMBER nosuch BYRADIUS 1 km bogus",
                "-ERR could not decode requested zset member\r\n",
            ),
            (
                "GEOSEARCH geo WITHDIST COUNT 1 ANY ANY",
                "-ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for GEOSEARCH\r\n",
            ),
            (
                "GEOSEARCH geo FROMMEMBER c BYRADIUS 1 km COUNT 1 ANY ANY WITHDIST WITHDIST",
                "*1\r\n*2\r\n$1\r\nc\r\n$6\r\n0.0000\r\n",
            ),
        ],
    )
    .await;
}

/// GEOSEARCHSTORE refuses the WITH options before it looks for a center
/// and a shape.
#[tokio::test]
async fn geosearchstore_errors_are_redis_errors() {
    let mut client = client().await;
    expect_all(
        &mut client,
        &[
            ("SET str x", "+OK\r\n"),
            (
                "GEOSEARCHSTORE dst geo FROMMEMBER c BYRADIUS 1 km WITHHASH",
                "-ERR GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options\r\n",
            ),
            (
                "GEOSEARCHSTORE dst geo WITHDIST COUNT 1 x y",
                "-ERR syntax error\r\n",
            ),
            (
                "GEOSEARCHSTORE dst geo WITHCOORD COUNT 1 ANY ASC",
                "-ERR GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options\r\n",
            ),
            (
                "GeoSearchStore dst geo BYRADIUS 1 km ANY ASC",
                "-ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for GeoSearchStore\r\n",
            ),
            (
                "GEOSEARCHSTORE dst geo FROMMEMBER c BYRADIUS 1 km STORE x",
                "-ERR syntax error\r\n",
            ),
            (
                "GEOSEARCHSTORE dst str FROMMEMBER c BYRADIUS 1 km",
                "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
            ),
        ],
    )
    .await;
}

/// GEOSEARCHSTORE replaces the destination, whatever its type, with the
/// members found and their geohashes, or with STOREDIST their distances
/// in the search's unit, and deletes it if there are none.
#[tokio::test]
async fn geosearchstore_replaces_the_destination() {
    let mut client = client().await;
    expect_all(
        &mut client,
        &[
            ("SET str x", "+OK\r\n"),
            (
                "GEOSEARCHSTORE str geo FROMLONLAT 0 0 BYRADIUS 2000 km STOREDIST COUNT 3 DESC",
                ":3\r\n",
            ),
            (
                "ZRANGE str 0 -1 WITHSCORES",
                "*6\r\n$2\r\nne\r\n$17\r\n1568.963345996279\r\n$2\r\nnw\r\n$17\r\n1568.963345996279\r\n\
                 $2\r\nse\r\n$17\r\n1568.963345996279\r\n",
            ),
            (
                "GEOSEARCHSTORE dst geo FROMLONLAT 0 0 BYRADIUS 2000 km COUNT 2",
                ":2\r\n",
            ),
            (
                "ZRANGE dst 0 -1 WITHSCORES",
                "*4\r\n$1\r\nc\r\n$16\r\n3377730467152504\r\n$2\r\nne\r\n$16\r\n3386427883058495\r\n",
            ),
            (
                "GEOSEARCHSTORE dst geo FROMLONLAT 0 0 BYRADIUS 2000 mi STOREDIST",
                ":5\r\n",
            ),
            (
                "ZRANGE dst 0 -1 WITHSCORES",
                "*10\r\n$1\r\nc\r\n$18\r\n48.869904805176915\r\n$2\r\nne\r\n$17\r\n974.9110480049455\r\n\
                 $2\r\nnw\r\n$17\r\n974.9110480049455\r\n$2\r\nse\r\n$17\r\n974.9110480049455\r\n\
                 $2\r\nsw\r\n$17\r\n974.9110480049455\r\n",
            ),
            ("OBJECT ENCODING dst", "$8\r\nlistpack\r\n"),
            (
                "GEOSEARCHSTORE dst geo FROMLONLAT 0 0 BYRADIUS 1 km",
                ":0\r\n",
            ),
            ("EXISTS dst", ":0\r\n"),
            (
                "GEOSEARCHSTORE dst geo FROMLONLAT 0 0 BYRADIUS 2000 km",
                ":5\r\n",
            ),
            // A missing source, even with a missing member.
            (
                "GEOSEARCHSTORE dst nosuch FROMMEMBER nosuch BYRADIUS 1 km",
                ":0\r\n",
            ),
            ("EXISTS dst", ":0\r\n"),
            // The source may be the destination.
            ("GEOSEARCHSTORE geo geo FROMMEMBER c BYRADIUS 1 km", ":1\r\n"),
            (
                "ZRANGE geo 0 -1 WITHSCORES",
                "*2\r\n$1\r\nc\r\n$16\r\n3377730467152504\r\n",
            ),
        ],
    )
    .await;
}

/// A store of more members than a listpack holds is a tree, as in Redis.
#[tokio::test]
async fn geosearchstore_encodes_as_redis_does() {
    let mut client = Client::connect(common::start_server(None)).await;
    let mut geoadd = vec!["GEOADD".to_owned(), "big".to_owned()];
    for i in 0..200 {
        geoadd.push(format!("{}", 10.0 + f64::from(i) * 0.01));
        geoadd.push("40".to_owned());
        geoadd.push(format!("m{i}"));
    }
    let geoadd: Vec<&str> = geoadd.iter().map(String::as_str).collect();
    client.send(&geoadd).await;
    client.expect_raw(":200\r\n").await;
    expect_all(
        &mut client,
        &[
            (
                "GEOSEARCHSTORE e big FROMLONLAT 11 40 BYRADIUS 3000 km COUNT 128",
                ":128\r\n",
            ),
            ("OBJECT ENCODING e", "$8\r\nlistpack\r\n"),
            (
                "GEOSEARCHSTORE e big FROMLONLAT 11 40 BYRADIUS 3000 km COUNT 129",
                ":129\r\n",
            ),
            ("OBJECT ENCODING e", "$5\r\nbtree\r\n"),
        ],
    )
    .await;
}

/// The writes of a sequence of GEOSEARCHSTOREs, and the dataset they
/// leave, which a replica and a restart from the AOF must reach.
const STORES: &[(&str, &str)] = &[
    (
        "GEOADD geo 10 10 ne 10 -10 se -10 10 nw -10 -10 sw 0.5 0.5 c 100 0 far",
        ":6\r\n",
    ),
    (
        "GEOSEARCHSTORE d1 geo FROMLONLAT 0 0 BYRADIUS 2000 km COUNT 2 ANY",
        ":2\r\n",
    ),
    (
        "GEOSEARCHSTORE d2 geo FROMLONLAT 0 0 BYRADIUS 2000 km STOREDIST",
        ":5\r\n",
    ),
    ("SET d3 x", "+OK\r\n"),
    (
        "GEOSEARCHSTORE d3 geo FROMLONLAT 0 0 BYRADIUS 1 km",
        ":0\r\n",
    ),
    (
        "GEOSEARCHSTORE d4 nosuch FROMLONLAT 0 0 BYRADIUS 1 km",
        ":0\r\n",
    ),
];

/// What the stores leave.
const STORED: &[(&str, &str)] = &[
    (
        "ZRANGE d1 0 -1 WITHSCORES",
        "*4\r\n$1\r\nc\r\n$16\r\n3377730467152504\r\n$2\r\nne\r\n$16\r\n3386427883058495\r\n",
    ),
    (
        "ZRANGE d2 0 -1 WITHSCORES",
        "*10\r\n$1\r\nc\r\n$17\r\n78.64829259916341\r\n$2\r\nne\r\n$17\r\n1568.963345996279\r\n\
         $2\r\nnw\r\n$17\r\n1568.963345996279\r\n$2\r\nse\r\n$17\r\n1568.963345996279\r\n\
         $2\r\nsw\r\n$17\r\n1568.963345996279\r\n",
    ),
    ("EXISTS d3 d4", ":0\r\n"),
];

#[tokio::test]
async fn geosearchstore_reaches_the_replica_only_when_it_writes() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    wait_for(&mut leader, &mut replica, "warmup").await;

    expect_all(&mut leader, STORES).await;
    let offset = repl_offset(&mut leader).await;
    // Nothing to delete and nothing found: nothing to propagate.
    expect(
        &mut leader,
        "GEOSEARCHSTORE d4 nosuch FROMLONLAT 0 0 BYRADIUS 1 km",
        ":0\r\n",
    )
    .await;
    expect(
        &mut leader,
        "GEOSEARCHSTORE d3 geo FROMLONLAT 0 0 BYRADIUS 1 km",
        ":0\r\n",
    )
    .await;
    assert_eq!(repl_offset(&mut leader).await, offset);

    wait_for(&mut leader, &mut replica, "done").await;
    expect_all(&mut replica, STORED).await;
}

#[tokio::test]
async fn geosearchstore_replays_from_the_aof() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_with_aof_dir(None, dir.path().to_owned(), AppendFsync::Always);
    let mut client = Client::connect(port).await;
    expect_all(&mut client, STORES).await;
    client.finish().await;

    let mut restored = Client::connect(common::start_server_from_aof(dir.path().to_owned())).await;
    expect_all(&mut restored, STORED).await;
}

/// Set `key` on the leader until the replica has it.
async fn wait_for(leader: &mut Client, replica: &mut Client, key: &str) {
    for _ in 0..500 {
        expect(leader, &format!("SET {key} 1"), "+OK\r\n").await;
        sleep(Duration::from_millis(20)).await;
        if replica.call(&["GET", key]).await != Value::Null {
            return;
        }
    }
    panic!("{key} never reached the replica");
}

async fn repl_offset(leader: &mut Client) -> String {
    let Value::Bulk(info) = leader.call(&["INFO", "replication"]).await else {
        panic!("INFO is not a bulk string");
    };
    let line = info.lines().find(|l| l.starts_with("master_repl_offset:"));
    line.expect("master_repl_offset in INFO").to_owned()
}

/// As Redis compares option words and units with `strcasecmp`, they end at
/// a NUL byte; a member does not.
#[tokio::test]
async fn option_words_end_at_a_nul_byte() {
    let mut client = client().await;
    let cases: &[(&[&str], &str)] = &[
        (
            &[
                "GEOSEARCH",
                "geo",
                "FROMMEMBER\0x",
                "c",
                "BYRADIUS",
                "2000",
                "km\0zz",
                "WITHDIST\0q",
                "COUNT\0",
                "2",
                "ANY\0",
                "DESC\0",
            ],
            "*2\r\n*2\r\n$2\r\nne\r\n$9\r\n1490.3175\r\n*2\r\n$1\r\nc\r\n$6\r\n0.0000\r\n",
        ),
        (
            &[
                "GEOSEARCHSTORE",
                "dst",
                "geo",
                "FROMLONLAT",
                "0",
                "0",
                "BYBOX\0",
                "2300",
                "2300",
                "mi\0",
                "STOREDIST\0q",
                "COUNT",
                "2",
            ],
            ":2\r\n",
        ),
        (
            &["GEODIST", "geo", "c", "ne", "km\0x"],
            "$9\r\n1490.3175\r\n",
        ),
        (
            &[
                "GEOSEARCH",
                "geo",
                "FROMLONLAT",
                "0",
                "0",
                "BYRADIUS",
                "1",
                "km",
                "\0WITHDIST",
            ],
            "-ERR syntax error\r\n",
        ),
        (
            &[
                "GEOSEARCH",
                "geo",
                "FROMMEMBER",
                "c\0",
                "BYRADIUS",
                "1",
                "km",
            ],
            "-ERR could not decode requested zset member\r\n",
        ),
    ];
    for &(command, reply) in cases {
        client.send(command).await;
        client.expect_raw(reply).await;
    }
}
