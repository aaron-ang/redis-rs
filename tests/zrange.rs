//! `ZRANGE` options. The replies are the bytes Redis 8.12 sent.

mod common;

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
