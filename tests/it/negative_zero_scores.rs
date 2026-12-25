//! A score of -0, which Redis keeps only in its B+ tree encoding. A
//! listpack stores an integral score as an integer, so -0 becomes 0 in any
//! set Redis keeps as a listpack, or kept as one when the member arrived,
//! and in any set it rebuilds as one when it loads a file or a `RESTORE`
//! payload. The expected replies are the bytes Redis 8.12 sent.

use crate::common;

use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;

use common::{array, bulk, int, ok, simple, Client, Value};
use redis_rs::{AofWriter, AppendFsync, ProtectedAction};
use tempfile::tempdir;

/// A 65-byte member: one over `zset-max-listpack-value`, so a set holding
/// it is a B+ tree.
fn long_member() -> String {
    "x".repeat(65)
}

/// `ZADD key` of `count` members `m1`, `m2`, ..., each scored by its
/// number, after the pairs `first`.
fn zadd(key: &str, first: &[&str], count: usize) -> Vec<String> {
    let mut command = vec!["zadd".to_owned(), key.to_owned()];
    command.extend(first.iter().map(|&part| part.to_owned()));
    for i in 1..=count {
        command.push(i.to_string());
        command.push(format!("m{i}"));
    }
    command
}

/// Send each command and check its reply.
async fn check(c: &mut Client, steps: &[(Vec<String>, Value)]) {
    for (command, expected) in steps {
        let parts: Vec<&str> = command.iter().map(String::as_str).collect();
        assert_eq!(&c.call(&parts).await, expected, "{command:?}");
    }
}

/// A command of `parts`, owned so a step can hold a built member.
fn cmd(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|&part| part.to_owned()).collect()
}

/// A leader that lets every client run `DEBUG`, with an AOF in `dir`.
fn start_debug_server_with_aof(dir: PathBuf) -> u16 {
    common::start_server_with(None, move |config| {
        let (aof, _) =
            AofWriter::setup(&dir, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof.set(Some(Rc::new(aof)));
        config.dir = dir;
        config.enable_debug_command = ProtectedAction::Yes;
    })
}

/// Wait for the first `BGREWRITEAOF` to end.
async fn wait_for_rewrite(c: &mut Client) {
    for _ in 0..250 {
        let Value::Bulk(info) = c.call(&["info", "persistence"]).await else {
            panic!("INFO replies with a bulk string");
        };
        if info.contains("aof_rewrites:1") && info.contains("aof_rewrite_in_progress:0") {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the rewrite never ended");
}

/// The member `n`'s score in `key`, and the set's encoding.
fn score_and_encoding(key: &str, score: &str, encoding: &str) -> [(Vec<String>, Value); 2] {
    [
        (cmd(&["zscore", key, "n"]), bulk(score)),
        (cmd(&["object", "encoding", key]), bulk(encoding)),
    ]
}

#[tokio::test]
async fn a_listpack_stores_negative_zero_as_zero() {
    let mut c = Client::connect(common::start_server(None)).await;
    check(
        &mut c,
        &[
            (cmd(&["zadd", "a", "-0", "n"]), int(1)),
            (cmd(&["zscore", "a", "n"]), bulk("0")),
            (
                cmd(&["zrange", "a", "0", "-1", "withscores"]),
                array(vec![bulk("n"), bulk("0")]),
            ),
            (
                cmd(&["zrange", "a", "(-1", "1", "byscore", "withscores"]),
                array(vec![bulk("n"), bulk("0")]),
            ),
            // `INCR` replies with the score it computed, before the
            // listpack stores it.
            (cmd(&["zadd", "c", "incr", "-0", "n"]), bulk("-0")),
            (cmd(&["zscore", "c", "n"]), bulk("0")),
            // -0 equals 0, so nothing changes.
            (cmd(&["zadd", "m", "0", "n"]), int(1)),
            (cmd(&["zadd", "m", "ch", "-0", "n"]), int(0)),
            (cmd(&["zscore", "m", "n"]), bulk("0")),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_set_converted_from_a_listpack_keeps_the_zero_it_stored() {
    let mut c = Client::connect(common::start_server(None)).await;
    let long = long_member();
    let mut steps = vec![
        // Redis inserts the pairs one by one, into a listpack until the
        // long member converts it.
        (cmd(&["zadd", "e", "-0", "n", "1", &long]), int(2)),
        (cmd(&["zadd", "g", "-0", "n"]), int(1)),
        (zadd("g", &[], 128), int(128)),
    ];
    steps.extend(score_and_encoding("e", "0", "btree"));
    steps.extend(score_and_encoding("g", "0", "btree"));
    check(&mut c, &steps).await;
}

#[tokio::test]
async fn a_btree_keeps_negative_zero() {
    let mut c = Client::connect(common::start_server(None)).await;
    let long = long_member();
    let mut steps = vec![
        // A set that starts as a B+ tree, from the first member's length
        // or from the number of pairs.
        (cmd(&["zadd", "d", "1", &long, "-0", "n"]), int(2)),
        (
            cmd(&["zrange", "d", "0", "0", "withscores"]),
            array(vec![bulk("n"), bulk("-0")]),
        ),
        (zadd("f", &["-0", "n"], 129), int(130)),
        // An existing listpack converts before more pairs than it holds.
        (cmd(&["zadd", "f2", "5", "a"]), int(1)),
        (zadd("f2", &["-0", "n"], 129), int(130)),
        // One converted by its members.
        (zadd("h", &[], 129), int(129)),
        (cmd(&["zadd", "h", "-0", "n"]), int(1)),
        (cmd(&["zadd", "l", "1", "n"]), int(1)),
        (cmd(&["zadd", "l", "1", &long]), int(1)),
        (cmd(&["zadd", "l", "lt", "ch", "-0", "n"]), int(1)),
        // A B+ tree never converts back, however small it gets.
        (cmd(&["zadd", "k", "1", &long]), int(1)),
        (cmd(&["zadd", "k", "-0", "n"]), int(1)),
        (cmd(&["zrem", "k", &long]), int(1)),
        (cmd(&["copy", "k", "k2"]), int(1)),
        // -0 equals 0, so nothing changes here either.
        (cmd(&["zadd", "z", "1", &long, "0", "n"]), int(2)),
        (cmd(&["zadd", "z", "ch", "-0", "n"]), int(0)),
    ];
    for key in ["d", "f", "f2", "h", "l", "k", "k2"] {
        steps.extend(score_and_encoding(key, "-0", "btree"));
    }
    steps.extend(score_and_encoding("z", "0", "btree"));
    check(&mut c, &steps).await;
}

#[tokio::test]
async fn a_listpack_hashes_negative_zero_as_zero() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server_with_aof(dir.path().to_owned())).await;
    let long = long_member();
    check(
        &mut c,
        &[
            (cmd(&["zadd", "a", "-0", "n"]), int(1)),
            (
                cmd(&["debug", "digest-value", "a"]),
                array(vec![simple("4379d12ee6a940e40f41b791b65b9c701301aaa5")]),
            ),
            (cmd(&["zadd", "d", "1", &long, "-0", "n"]), int(2)),
            (
                cmd(&["debug", "digest-value", "d"]),
                array(vec![simple("fbdbb6ec4fd81c0d021949fca47bc3646e992615")]),
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn reloading_rebuilds_a_small_btree_as_a_listpack() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server_with_aof(dir.path().to_owned())).await;
    let long = long_member();
    let mut steps = vec![
        (cmd(&["zadd", "d", "1", &long, "-0", "n"]), int(2)),
        (zadd("h", &["-0", "n"], 129), int(130)),
        (cmd(&["zadd", "k", "1", &long]), int(1)),
        (cmd(&["zadd", "k", "-0", "n"]), int(1)),
        (cmd(&["zrem", "k", &long]), int(1)),
        // Replaying the commands builds the same sets.
        (cmd(&["debug", "loadaof"]), ok()),
    ];
    for key in ["d", "h", "k"] {
        steps.extend(score_and_encoding(key, "-0", "btree"));
    }
    // An RDB file holds the B+ trees as such, and loading one keeps a set
    // as a B+ tree only if it is too big for a listpack.
    steps.push((cmd(&["debug", "reload"]), ok()));
    steps.extend(score_and_encoding("d", "-0", "btree"));
    steps.extend(score_and_encoding("h", "-0", "btree"));
    steps.extend(score_and_encoding("k", "0", "listpack"));
    steps.extend([
        (cmd(&["zadd", "r", "1", &long]), int(1)),
        (cmd(&["zadd", "r", "-0", "n"]), int(1)),
        (cmd(&["zrem", "r", &long]), int(1)),
    ]);
    check(&mut c, &steps).await;

    // A rewritten AOF starts with an RDB file, so the same goes for it.
    assert_eq!(
        c.call(&["bgrewriteaof"]).await,
        simple("Background append only file rewriting started")
    );
    wait_for_rewrite(&mut c).await;
    let mut steps = vec![(cmd(&["debug", "loadaof"]), ok())];
    steps.extend(score_and_encoding("d", "-0", "btree"));
    steps.extend(score_and_encoding("r", "0", "listpack"));
    check(&mut c, &steps).await;
}

/// Redis 8.12's `DUMP` of a B+ tree holding only `n` at -0, after `ZADD s1
/// 1 <long>`, `ZADD s1 -0 n` and `ZREM s1 <long>`.
const SMALL_BTREE: &str = "0501016e000000000000008011005dff56244c959363";
/// Redis 8.12's `DUMP` of `ZADD s2 1 <long> -0 n`, a B+ tree.
const BIG_BTREE: &str =
    "0502c3094041017878e03400017878000000000000f03f016e00000000000000801100cde3ffbf732d8745";

/// A listpack payload as Redis 7.0 and earlier wrote one, with `n` at -0
/// and `m` at 1, each score as text, as Redis then stored -0. Made by
/// hand, as Redis 8.12 stores -0 as the integer 0 in a listpack.
const OLD_LISTPACK: &str = "1114140000000400816e02822d3003816d02813102ff1100bec3ccbf2191c898";
/// The same with a 65-byte member in place of `m`.
const OLD_LISTPACK_LONG: &str = "114055550000000400816e02822d3003e041787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787878787843813102ff11005c19148d84c40b3c";

/// A listpack payload made by hand, with a listpack as Redis 7.0 and
/// earlier wrote one: `n` at -0 as text and `m` at the integer 1, as their
/// `zzlInsertAt` stored them. Redis 8.12 keeps the listpack as it is, so
/// this is also its `DUMP` of the set it restores from this.
const OLD_LISTPACK_INT: &str = "1113130000000400816e02822d3003816d020101ff11007a648ff4e66c4bb8";

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

/// `RESTORE key 0 payload`, binary-safe.
async fn restore(c: &mut Client, key: &str, payload: &[u8]) -> Value {
    let mut out = b"*4\r\n$7\r\nRESTORE\r\n".to_vec();
    for part in [key.as_bytes(), b"0", payload] {
        out.extend(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend(b"\r\n");
    }
    c.raw_write(&out).await;
    c.reply().await
}

/// `DUMP key`, read raw, as the payload is not UTF-8.
async fn dump(c: &mut Client, key: &str) -> Vec<u8> {
    c.send(&["DUMP", key]).await;
    let header = c.read_until(b"\r\n").await;
    let len: usize = std::str::from_utf8(&header[1..header.len() - 2])
        .unwrap()
        .parse()
        .unwrap();
    let mut payload = c.read_exact(len + 2).await;
    payload.truncate(len);
    payload
}

#[tokio::test]
async fn restore_rebuilds_a_small_btree_as_a_listpack() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(restore(&mut c, "s1", &unhex(SMALL_BTREE)).await, ok());
    assert_eq!(restore(&mut c, "s2", &unhex(BIG_BTREE)).await, ok());
    let long = long_member();
    check(
        &mut c,
        &[
            (cmd(&["zadd", "k", "1", &long]), int(1)),
            (cmd(&["zadd", "k", "-0", "n"]), int(1)),
            (cmd(&["zrem", "k", &long]), int(1)),
        ],
    )
    .await;
    let payload = dump(&mut c, "k").await;
    assert_eq!(restore(&mut c, "k2", &payload).await, ok());
    let mut steps = Vec::new();
    steps.extend(score_and_encoding("s1", "0", "listpack"));
    steps.extend(score_and_encoding("s2", "-0", "btree"));
    steps.extend(score_and_encoding("k2", "0", "listpack"));
    check(&mut c, &steps).await;
}

#[tokio::test]
async fn restore_keeps_a_listpack_payload_as_it_is() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(restore(&mut c, "p", &unhex(OLD_LISTPACK)).await, ok());
    assert_eq!(restore(&mut c, "q", &unhex(OLD_LISTPACK_LONG)).await, ok());
    let mut steps = vec![(
        cmd(&["zrange", "p", "0", "-1", "withscores"]),
        array(vec![bulk("n"), bulk("-0"), bulk("m"), bulk("1")]),
    )];
    steps.extend(score_and_encoding("p", "-0", "listpack"));
    // A listpack payload converts only for its number of members, so this
    // one stays a listpack despite its long member, and stores the next -0
    // as 0.
    steps.extend(score_and_encoding("q", "-0", "listpack"));
    steps.extend([
        (cmd(&["zadd", "q", "-0", "o"]), int(1)),
        (cmd(&["zscore", "q", "o"]), bulk("0")),
    ]);
    check(&mut c, &steps).await;
}

/// A listpack keeps a score of -0 as the text it was loaded as, so the set
/// saves as that listpack: `DUMP` gives the payload back byte for byte,
/// and the -0 survives `RESTORE` of that and `DEBUG RELOAD`.
#[tokio::test]
async fn a_listpack_keeps_minus_zero_through_dump_and_reload() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server_with_aof(dir.path().to_owned())).await;
    let payload = unhex(OLD_LISTPACK_INT);
    assert_eq!(restore(&mut c, "p", &payload).await, ok());
    let dumped = dump(&mut c, "p").await;
    assert_eq!(dumped, payload);
    assert_eq!(restore(&mut c, "p2", &dumped).await, ok());
    let mut steps = vec![(
        cmd(&["zrange", "p", "0", "-1", "withscores"]),
        array(vec![bulk("n"), bulk("-0"), bulk("m"), bulk("1")]),
    )];
    steps.extend(score_and_encoding("p", "-0", "listpack"));
    steps.extend(score_and_encoding("p2", "-0", "listpack"));
    steps.push((cmd(&["debug", "reload"]), ok()));
    steps.extend(score_and_encoding("p", "-0", "listpack"));
    steps.extend(score_and_encoding("p2", "-0", "listpack"));
    check(&mut c, &steps).await;
    assert_eq!(dump(&mut c, "p").await, payload);
}
