//! Scores, coordinates and distances formatted as Redis formats them, and
//! `KEYS` patterns matched with Redis' rules. Every expected reply is what
//! Redis 8.12 sent.

mod common;

use common::{array, bulk, int, Client, Value};

#[tokio::test]
async fn scores_are_formatted_as_redis_does() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for (score, expected) in [
        ("1e20", "1e+20"),
        ("1e21", "1e+21"),
        ("1e15", "1000000000000000"),
        ("3.0", "3"),
        ("1234567.125", "1234567.125"),
        ("123456789012345678", "123456789012345680"),
        ("4611686018427387904", "4611686018427387904"),
        ("1.7976931348623157e308", "1.7976931348623157e+308"),
        ("0.000001", "0.000001"),
        ("0.0000001", "1e-7"),
        ("-1.5e-7", "-1.5e-7"),
        ("1e-300", "1e-300"),
        ("5e-324", "5e-324"),
        ("inf", "inf"),
        ("-inf", "-inf"),
    ] {
        let member = format!("m{score}");
        assert_eq!(c.call(&["ZADD", "z", score, &member]).await, int(1));
        assert_eq!(c.call(&["ZSCORE", "z", &member]).await, bulk(expected));
    }

    // INCR replies with the new score in the same form.
    assert_eq!(
        c.call(&["ZADD", "i", "INCR", "1e20", "m"]).await,
        bulk("1e+20")
    );
    assert_eq!(
        c.call(&["ZADD", "i", "INCR", "1e-7", "a"]).await,
        bulk("1e-7")
    );
    assert_eq!(
        c.call(&["ZADD", "i", "INCR", "1e-8", "a"]).await,
        bulk("1.0999999999999999e-7")
    );
    assert_eq!(
        c.call(&["ZADD", "i", "INCR", "0.30000000000000004", "b"])
            .await,
        bulk("0.30000000000000004")
    );
    assert_eq!(
        c.call(&["ZADD", "i", "INCR", "1e23", "c"]).await,
        bulk("99999999999999990000000")
    );
    assert_eq!(
        c.call(&["ZADD", "i", "INCR", "-0.0", "d"]).await,
        bulk("-0")
    );
    assert_eq!(c.call(&["ZADD", "i", "INCR", "0", "e"]).await, bulk("0"));
    c.finish().await;
}

#[tokio::test]
async fn geo_positions_and_distances_are_formatted_as_redis_does() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&[
            "GEOADD",
            "g",
            "13.361389",
            "38.115556",
            "Palermo",
            "15.087269",
            "37.502669",
            "Catania",
            "0",
            "0",
            "origin",
            "-180",
            "-85.05112878",
            "edge",
        ])
        .await,
        int(4)
    );
    assert_eq!(
        c.call(&["GEOPOS", "g", "Palermo", "origin", "edge", "missing"])
            .await,
        array(vec![
            array(vec![bulk("13.361389338970184"), bulk("38.1155563954963")]),
            // Redis on x86-64. Built for aarch64, where the compiler
            // fuses the decoding's multiply and add, it replies
            // 1.2673605796694755e-6 for the latitude.
            array(vec![
                bulk("2.682209014892578e-6"),
                bulk("1.2673605809254695e-6")
            ]),
            array(vec![
                bulk("-179.99999731779099"),
                bulk("-85.05112751263943")
            ]),
            Value::NullArray,
        ])
    );
    // Distances have four decimals.
    assert_eq!(
        c.call(&["GEODIST", "g", "Palermo", "Catania"]).await,
        bulk("166274.1516")
    );
    assert_eq!(
        c.call(&["GEODIST", "g", "Palermo", "Palermo"]).await,
        bulk("0.0000")
    );
    c.finish().await;
}

#[tokio::test]
async fn keys_matches_patterns_as_redis_does() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let keys = [
        "a",
        "b",
        "ab",
        "*x",
        "a?",
        "[x]",
        "A",
        "back\\slash",
        "h",
        "hello",
        "hallo",
        "hxllo",
        "",
    ];
    for key in keys {
        assert_eq!(c.call(&["SET", key, "1"]).await, common::ok());
    }
    for (pattern, expected) in [
        ("[^a]", &["A", "b", "h"][..]),
        // Only `*` itself lists the empty key.
        ("*", &keys[..]),
        (
            "**",
            &[
                "a",
                "b",
                "ab",
                "*x",
                "a?",
                "[x]",
                "A",
                "back\\slash",
                "h",
                "hello",
                "hallo",
                "hxllo",
            ],
        ),
        // `!` is not a negation.
        ("[!a]", &["a"]),
        ("\\*x", &["*x"]),
        ("\\[x\\]", &["[x]"]),
        ("a\\?", &["a?"]),
        ("a?", &["a?", "ab"]),
        ("[a-b]", &["a", "b"]),
        ("[b-a]", &["a", "b"]),
        ("h[^e]llo", &["hallo", "hxllo"]),
        ("back\\\\slash", &["back\\slash"]),
        ("\\a", &["a"]),
        // Case-sensitive.
        ("[A]", &["A"]),
        ("[", &[]),
        ("a[", &[]),
    ] {
        let Value::Array(found) = c.call(&["KEYS", pattern]).await else {
            panic!("KEYS {pattern} did not reply with an array");
        };
        let mut found: Vec<_> = found
            .into_iter()
            .map(|key| match key {
                Value::Bulk(key) => key,
                other => panic!("KEYS {pattern} replied with {other:?}"),
            })
            .collect();
        found.sort();
        let mut expected = expected.to_vec();
        expected.sort_unstable();
        assert_eq!(found, expected, "KEYS {pattern}");
    }
    c.finish().await;
}
