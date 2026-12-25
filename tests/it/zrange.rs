//! `ZRANGE` options. The replies are the bytes Redis 8.12 sent.

use crate::common;

use std::fmt::Write;

use common::Client;

const SYNTAX: &str = "-ERR syntax error\r\n";
const NOT_AN_INTEGER: &str = "-ERR value is not an integer or out of range\r\n";
const LIMIT_BY_RANK: &str =
    "-ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX\r\n";

async fn client() -> Client {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send(&[
            "ZADD",
            "z",
            "1",
            "a",
            "2.5",
            "b",
            "-3",
            "c",
            "1e20",
            "d",
            "inf",
            "e",
            "-inf",
            "f",
            "0.1",
            "g",
            "1.0000000000000002",
            "h",
        ])
        .await;
    client.expect_raw(":8\r\n").await;
    client
}

#[tokio::test]
async fn withscores_follows_each_member_with_its_score() {
    let mut client = client().await;
    let all = concat!(
        "*16\r\n$1\r\nf\r\n$4\r\n-inf\r\n$1\r\nc\r\n$2\r\n-3\r\n$1\r\ng\r\n$3\r\n0.1\r\n",
        "$1\r\na\r\n$1\r\n1\r\n$1\r\nh\r\n$18\r\n1.0000000000000002\r\n",
        "$1\r\nb\r\n$3\r\n2.5\r\n$1\r\nd\r\n$5\r\n1e+20\r\n$1\r\ne\r\n$3\r\ninf\r\n",
    );
    client.send(&["ZRANGE", "z", "0", "-1", "WITHSCORES"]).await;
    client.expect_raw(all).await;
    // Given twice, in any case, or with a NUL ending the word, as Redis'
    // `strcasecmp` reads it.
    client
        .send(&["ZRANGE", "z", "0", "-1", "withscores", "WITHSCORES"])
        .await;
    client.expect_raw(all).await;
    client
        .send(&["ZRANGE", "z", "0", "-1", "WITHSCORES\0junk"])
        .await;
    client.expect_raw(all).await;
    client.send(&["ZRANGE", "z", "1", "2", "WithScores"]).await;
    client
        .expect_raw("*4\r\n$1\r\nc\r\n$2\r\n-3\r\n$1\r\ng\r\n$3\r\n0.1\r\n")
        .await;
    client.send(&["ZRANGE", "z", "5", "2", "WITHSCORES"]).await;
    client.expect_raw("*0\r\n").await;
    client
        .send(&["ZRANGE", "missing", "0", "-1", "WITHSCORES"])
        .await;
    client.expect_raw("*0\r\n").await;

    client
        .send(&[
            "ZADD",
            "y",
            "0",
            "m",
            "3.14159265358979",
            "p",
            "1.5e-7",
            "q",
            "123456789012345678",
            "r",
        ])
        .await;
    client.expect_raw(":4\r\n").await;
    client.send(&["ZRANGE", "y", "0", "-1", "WITHSCORES"]).await;
    client
        .expect_raw(concat!(
            "*8\r\n$1\r\nm\r\n$1\r\n0\r\n$1\r\nq\r\n$6\r\n1.5e-7\r\n",
            "$1\r\np\r\n$16\r\n3.14159265358979\r\n$1\r\nr\r\n$18\r\n123456789012345680\r\n",
        ))
        .await;
    client.finish().await;
}

#[tokio::test]
async fn options_are_checked_before_the_indices_and_the_key() {
    let mut client = client().await;
    client.send(&["SET", "s", "v"]).await;
    client.expect_raw("+OK\r\n").await;
    for (args, reply) in [
        (
            &["s", "0", "-1", "WITHSCORES"][..],
            "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
        ),
        (&["s", "x", "1", "WITHSCORES"], NOT_AN_INTEGER),
        (&["z", "x", "1", "WITHSCORES"], NOT_AN_INTEGER),
        (&["z", "0", "1", "FOO"], SYNTAX),
        (&["z", "x", "1", "FOO"], SYNTAX),
        (&["z", "0", "1", "WITHSCORES", "FOO"], SYNTAX),
        // LIMIT reads its two numbers, then is refused for a range by
        // rank, unless the last count is -1, which sets no limit.
        (&["z", "0", "1", "LIMIT", "0", "1"], LIMIT_BY_RANK),
        (&["z", "0", "1", "LIMIT", "x", "1"], NOT_AN_INTEGER),
        (&["z", "0", "1", "LIMIT", "0", "x"], NOT_AN_INTEGER),
        (&["z", "x", "1", "LIMIT", "0", "1"], LIMIT_BY_RANK),
        (&["s", "x", "1", "LIMIT", "0", "1"], LIMIT_BY_RANK),
        (
            &["z", "0", "1", "LIMIT", "0", "1", "WITHSCORES"],
            LIMIT_BY_RANK,
        ),
        (&["z", "0", "1", "LIMIT", "0", "1", "FOO"], SYNTAX),
        (
            &["z", "0", "1", "LIMIT", "0", "-1", "WITHSCORES"],
            "*4\r\n$1\r\nf\r\n$4\r\n-inf\r\n$1\r\nc\r\n$2\r\n-3\r\n",
        ),
        (
            &["z", "0", "1", "LIMIT", "0", "1", "LIMIT", "5", "-1"],
            "*2\r\n$1\r\nf\r\n$1\r\nc\r\n",
        ),
        (
            &["z", "0", "1", "limit", "7", "-1"],
            "*2\r\n$1\r\nf\r\n$1\r\nc\r\n",
        ),
        (
            &["z", "0", "1", "LIMIT", "5", "-1", "LIMIT", "0", "1"],
            LIMIT_BY_RANK,
        ),
        (&["s", "x", "1", "LIMIT", "0", "-1"], NOT_AN_INTEGER),
        (
            &["s", "0", "1", "LIMIT", "0", "-1"],
            "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
        ),
        // A prefix of WITHSCORES is not it.
        (&["z", "0", "1", "WITHSCORE"], SYNTAX),
        // Without both numbers, LIMIT is an unknown word.
        (&["z", "0", "1", "LIMIT", "0"], SYNTAX),
        (&["z", "0", "1", "WITHSCORES", "LIMIT"], SYNTAX),
    ] {
        let mut command = vec!["ZRANGE"];
        command.extend(args);
        client.send(&command).await;
        client.expect_raw(reply).await;
    }
    client.finish().await;
}

const WRONGTYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const NOT_A_FLOAT: &str = "-ERR min or max is not a float\r\n";
const NOT_A_LEX_ITEM: &str = "-ERR min or max not valid string range item\r\n";

/// `words` as the RESP2 array of bulk strings Redis replies with.
fn array(words: &[&str]) -> String {
    let mut reply = format!("*{}\r\n", words.len());
    for word in words {
        write!(reply, "${}\r\n{word}\r\n", word.len()).unwrap();
    }
    reply
}

/// Send `ZRANGE` with each case's arguments and expect its reply.
async fn check(client: &mut Client, cases: &[(&[&str], String)]) {
    for (args, reply) in cases {
        let mut command = vec!["ZRANGE"];
        command.extend(*args);
        client.send(&command).await;
        client.expect_raw(reply).await;
    }
}

#[tokio::test]
async fn rev_ranks_from_the_last_member() {
    let mut client = client().await;
    let cases: &[(&[&str], String)] = &[
        (&["z", "0", "1", "REV"], array(&["e", "d"])),
        (
            &["z", "0", "-1", "REV", "WITHSCORES"],
            array(&[
                "e",
                "inf",
                "d",
                "1e+20",
                "b",
                "2.5",
                "h",
                "1.0000000000000002",
                "a",
                "1",
                "g",
                "0.1",
                "c",
                "-3",
                "f",
                "-inf",
            ]),
        ),
        (&["z", "-2", "-1", "rev"], array(&["c", "f"])),
        (&["z", "1", "0", "REV"], array(&[])),
        // REV may be given once.
        (&["z", "0", "1", "REV", "REV"], SYNTAX.into()),
        // A count of -1 sets no limit, so LIMIT passes for a range by rank.
        (
            &["z", "0", "1", "REV", "LIMIT", "3", "-1"],
            array(&["e", "d"]),
        ),
    ];
    check(&mut client, cases).await;
    client.finish().await;
}

#[tokio::test]
async fn byscore_takes_open_bounds_a_limit_and_rev() {
    let mut client = client().await;
    let cases: &[(&[&str], String)] = &[
        (
            &["z", "(1", "2.5", "BYSCORE", "WITHSCORES"],
            array(&["h", "1.0000000000000002", "b", "2.5"]),
        ),
        (
            &["z", "-inf", "+inf", "BYSCORE"],
            array(&["f", "c", "g", "a", "h", "b", "d", "e"]),
        ),
        (
            &["z", "(-inf", "(+inf", "byscore"],
            array(&["c", "g", "a", "h", "b", "d"]),
        ),
        // Reversed, the maximum comes first.
        (
            &["z", "2.5", "(1", "BYSCORE", "REV", "WITHSCORES"],
            array(&["b", "2.5", "h", "1.0000000000000002"]),
        ),
        (&["z", "(1", "2.5", "BYSCORE", "REV"], array(&[])),
        (
            &["z", "-inf", "+inf", "BYSCORE", "LIMIT", "2", "3"],
            array(&["g", "a", "h"]),
        ),
        (
            &[
                "z",
                "+inf",
                "-inf",
                "BYSCORE",
                "REV",
                "LIMIT",
                "1",
                "2",
                "WITHSCORES",
            ],
            array(&["d", "1e+20", "b", "2.5"]),
        ),
        // An offset past the end or below zero selects nothing; a negative
        // count sets no limit.
        (
            &["z", "-inf", "+inf", "BYSCORE", "LIMIT", "8", "1"],
            array(&[]),
        ),
        (
            &["z", "-inf", "+inf", "BYSCORE", "LIMIT", "-1", "1"],
            array(&[]),
        ),
        (
            &["z", "-inf", "+inf", "BYSCORE", "LIMIT", "0", "0"],
            array(&[]),
        ),
        (
            &["z", "-inf", "+inf", "BYSCORE", "LIMIT", "6", "-5"],
            array(&["d", "e"]),
        ),
        (&["z", "2", "1", "BYSCORE"], array(&[])),
        (&["z", "(1", "1", "BYSCORE"], array(&[])),
    ];
    check(&mut client, cases).await;
    client.finish().await;
}

#[tokio::test]
async fn score_bounds_read_as_strtod_does() {
    let mut client = client().await;
    let cases: &[(&[&str], String)] = &[
        // No digits read as 0, and an overflow as an infinity.
        (
            &["z", "", "1e999", "BYSCORE"],
            array(&["g", "a", "h", "b", "d", "e"]),
        ),
        // Hexadecimal, after a `(` with nothing else.
        (&["z", "(", "(0x1p1", "BYSCORE"], array(&["g", "a", "h"])),
        // Leading space, and a NUL ending the number.
        (
            &["z", " 1", "2.5\0junk", "BYSCORE"],
            array(&["a", "h", "b"]),
        ),
        (&["z", "nan", "1", "BYSCORE"], NOT_A_FLOAT.into()),
        (&["z", "1", "1x", "BYSCORE"], NOT_A_FLOAT.into()),
        (&["z", "1", "1 ", "BYSCORE"], NOT_A_FLOAT.into()),
        (&["z", "1", "(nan", "BYSCORE"], NOT_A_FLOAT.into()),
    ];
    check(&mut client, cases).await;
    client.finish().await;
}

#[tokio::test]
async fn bylex_ranges_members_of_equal_scores() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send(&[
            "ZADD", "l", "0", "a", "0", "b", "0", "c", "0", "d", "0", "e", "0", "f", "0", "g",
        ])
        .await;
    client.expect_raw(":7\r\n").await;
    let cases: &[(&[&str], String)] = &[
        (&["l", "[b", "(e", "BYLEX"], array(&["b", "c", "d"])),
        (
            &["l", "-", "+", "bylex", "LIMIT", "1", "2"],
            array(&["b", "c"]),
        ),
        (
            &["l", "+", "-", "BYLEX", "REV"],
            array(&["g", "f", "e", "d", "c", "b", "a"]),
        ),
        (
            &["l", "(e", "[b", "BYLEX", "REV", "LIMIT", "1", "5"],
            array(&["c", "b"]),
        ),
        (&["l", "[c", "[c", "BYLEX"], array(&["c"])),
        (&["l", "(c", "[c", "BYLEX"], array(&[])),
        (&["l", "[e", "[b", "BYLEX"], array(&[])),
        // `+` and `-` end at a NUL, as C strings.
        (
            &["l", "-", "+\0x", "BYLEX", "LIMIT", "5", "9"],
            array(&["f", "g"]),
        ),
        (&["l", "a", "+", "BYLEX"], NOT_A_LEX_ITEM.into()),
        (&["l", "-x", "+", "BYLEX"], NOT_A_LEX_ITEM.into()),
        (&["l", "", "+", "BYLEX"], NOT_A_LEX_ITEM.into()),
        (&["missing", "-", "+", "BYLEX"], array(&[])),
    ];
    check(&mut client, cases).await;
    client.finish().await;
}

/// With scores that differ, Redis' answer depends on how it searches:
/// a small set's listpack is walked from one end, a large set's B+ tree is
/// searched as if every member had the first member's score.
#[tokio::test]
async fn bylex_over_mixed_scores_searches_as_redis_does() {
    let mut client = Client::connect(common::start_server(None)).await;
    client
        .send(&[
            "ZADD", "small", "-1", "z", "0", "m000", "0", "m001", "1", "a",
        ])
        .await;
    client.expect_raw(":4\r\n").await;
    let mut add = vec![
        "ZADD".to_owned(),
        "big".into(),
        "-1".into(),
        "z".into(),
        "1".into(),
        "a".into(),
    ];
    let mut members = vec!["z".to_owned()];
    for i in 0..130 {
        add.extend(["0".to_owned(), format!("m{i:03}")]);
        members.push(format!("m{i:03}"));
    }
    members.push("a".into());
    let add: Vec<&str> = add.iter().map(String::as_str).collect();
    client.send(&add).await;
    client.expect_raw(":132\r\n").await;
    let members: Vec<&str> = members.iter().map(String::as_str).collect();
    let cases: &[(&[&str], String)] = &[
        // The listpack's last member, `a`, is below the minimum.
        (&["small", "(m000", "+", "BYLEX"], array(&[])),
        // Its first member, `z`, is past the maximum.
        (&["small", "-", "[m001", "BYLEX"], array(&[])),
        (&["small", "[m001", "-", "BYLEX", "REV"], array(&[])),
        // The tree search for (-1, "m127") lands on `z`, which is
        // within `+`, so every member follows.
        (&["big", "(m127", "+", "BYLEX"], array(&members)),
        (&["big", "[a", "[m001", "BYLEX"], array(&[])),
        (
            &["big", "[m002", "(m128", "BYLEX", "REV", "LIMIT", "1", "2"],
            array(&[]),
        ),
        (&["big", "[m128", "-", "BYLEX", "REV"], array(&[])),
    ];
    check(&mut client, cases).await;
    client.finish().await;
}

/// A member over 64 bytes makes even a small set a B+ tree in Redis, so
/// the same members, ranged by member, give another answer than a
/// listpack's walk.
#[tokio::test]
async fn bylex_over_a_small_btree_searches_as_redis_does() {
    let mut client = Client::connect(common::start_server(None)).await;
    let long = "x".repeat(65);
    client
        .send(&[
            "ZADD", "lp", "2", "c", "0", "m", "1", "b", "3", "a", "4", "y",
        ])
        .await;
    client.expect_raw(":5\r\n").await;
    client
        .send(&[
            "ZADD", "bt", "2", "c", "0", "m", "1", "b", "3", "a", "4", &long,
        ])
        .await;
    client.expect_raw(":5\r\n").await;
    let cases: &[(&[&str], String)] = &[
        (&["lp", "(m", "[c", "BYLEX"], array(&[])),
        (&["bt", "(m", "[c", "BYLEX"], array(&["b", "c", "a"])),
        (
            &["lp", "[m", "[a", "BYLEX", "REV"],
            array(&["a", "c", "b", "m"]),
        ),
        (&["bt", "[m", "[a", "BYLEX", "REV"], array(&["m"])),
        (&["lp", "(m", "+", "BYLEX"], array(&["y"])),
        (&["bt", "(m", "+", "BYLEX"], array(&["b", "c", "a", &long])),
    ];
    check(&mut client, cases).await;
    client.finish().await;
}

#[tokio::test]
async fn range_options_conflict_as_in_redis() {
    let mut client = client().await;
    client.send(&["SET", "s", "v"]).await;
    client.expect_raw("+OK\r\n").await;
    let cases: &[(&[&str], String)] = &[
        (&["z", "1", "2", "BYSCORE", "BYSCORE"], SYNTAX.into()),
        (&["z", "1", "2", "BYSCORE", "BYLEX"], SYNTAX.into()),
        (&["z", "1", "2", "BYLEX", "BYSCORE"], SYNTAX.into()),
        (
            &["z", "-", "+", "BYLEX", "WITHSCORES"],
            "-ERR syntax error, WITHSCORES not supported in combination with BYLEX\r\n".into(),
        ),
        // The conflicts come before the range, which comes before the key.
        (
            &["z", "x", "y", "WITHSCORES", "BYLEX"],
            "-ERR syntax error, WITHSCORES not supported in combination with BYLEX\r\n".into(),
        ),
        (&["s", "x", "1", "BYSCORE"], NOT_A_FLOAT.into()),
        (&["s", "0", "1", "BYSCORE"], WRONGTYPE.into()),
        (&["s", "x", "+", "BYLEX"], NOT_A_LEX_ITEM.into()),
        (&["s", "-", "+", "BYLEX"], WRONGTYPE.into()),
        (
            &["z", "1", "2", "BYSCORE", "LIMIT", "x", "1"],
            NOT_AN_INTEGER.into(),
        ),
    ];
    check(&mut client, cases).await;
    client.finish().await;
}
