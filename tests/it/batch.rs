//! Data commands in a batch are checked once for all, unless something is out
//! of the ordinary, such as a `MONITOR` client. These tests run the same
//! commands with and without one, and compare everything observable.

use std::fmt::Write;
use std::fs;
use std::rc::Rc;
use std::time::Duration;

use redis_rs::{AofWriter, AppendFsync};
use tokio::time;

use crate::common::*;

/// `setrange` is for the mark that ends each stream.
const EVENTS: &[&str] = &[
    "new",
    "overwritten",
    "type_changed",
    "keymiss",
    "expired",
    "del",
    "expire",
    "persist",
    "set",
    "append",
    "rpush",
    "setrange",
];

/// Replaces Unix times in milliseconds, which differ between runs.
fn without_times(text: &str) -> String {
    text.split("\r\n")
        .map(|word| {
            if word.len() == 13 && word.bytes().all(|b| b.is_ascii_digit()) {
                "<time>"
            } else {
                word
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

async fn info(client: &mut Client, section: &str) -> String {
    let Value::Bulk(info) = client.call(&["INFO", section]).await else {
        panic!("INFO is not a bulk string");
    };
    info
}

async fn counts(admin: &mut Client) -> String {
    let mut counts = String::new();
    for line in info(admin, "stats").await.lines() {
        let field = line.split(':').next().unwrap_or_default();
        if [
            "total_error_replies",
            "expired_keys",
            "keyspace_hits",
            "keyspace_misses",
        ]
        .contains(&field)
        {
            writeln!(counts, "{line}").unwrap();
        }
    }
    for line in info(admin, "commandstats").await.lines() {
        if line.starts_with("cmdstat_") && !line.starts_with("cmdstat_monitor") {
            let fields: Vec<&str> = line.split(',').filter(|f| !f.contains("usec")).collect();
            writeln!(counts, "{}", fields.join(",")).unwrap();
        }
    }
    for line in info(admin, "keyspace").await.lines() {
        let fields: Vec<&str> = line.split(',').filter(|f| !f.contains("ttl")).collect();
        writeln!(counts, "{}", fields.join(",")).unwrap();
    }
    counts + &info(admin, "errorstats").await
}

/// Run `batches` on a new server and return all that can be seen of them:
/// replies, tracking and keyspace messages, counts and the AOF.
async fn observe(batches: &[Vec<Vec<&str>>], together: bool) -> String {
    let dir = tempfile::tempdir().unwrap();
    let aof = dir.path().to_owned();
    let port = start_server_with_config(move |config| {
        let (aof, _) =
            AofWriter::setup(&aof, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof.set(Some(Rc::new(aof)));
        // So only a command that finds a key expired deletes it.
        config.active_expire.set_enabled(false);
    });
    let mut admin = Client::connect(port).await;
    let flags = ["CONFIG", "SET", "notify-keyspace-events", "AKEnocm"];
    assert_eq!(admin.call(&flags).await, ok());
    let mut events = Client::connect(port).await;
    for event in EVENTS {
        let channel = format!("__keyevent@0__:{event}");
        let subscribed = events.call(&["SUBSCRIBE", &channel]).await;
        assert!(matches!(subscribed, Value::Array(_)), "{subscribed:?}");
    }
    let mut tracker = Client::connect(port).await;
    tracker.send(&["HELLO", "3"]).await;
    tracker.read_until(b"modules\r\n*0\r\n").await;
    let on = ["CLIENT", "TRACKING", "ON", "BCAST"];
    assert_eq!(tracker.call(&on).await, ok());
    let mut monitor = Client::connect(port).await;
    if !together {
        assert_eq!(monitor.call(&["MONITOR"]).await, ok());
    }

    let mut seen = String::new();
    let mut client = Client::connect(port).await;
    for batch in batches {
        let commands: Vec<&[&str]> = batch.iter().map(Vec::as_slice).collect();
        client.send_many(&commands).await;
        client.send(&["ECHO", "end of batch"]).await;
        let replies = client.read_until(b"end of batch\r\n").await;
        writeln!(seen, "{}", String::from_utf8_lossy(&replies)).unwrap();
        // Lets the keys with a short expiry expire.
        time::sleep(Duration::from_millis(20)).await;
    }
    let Value::Bulk(own) = client.call(&["CLIENT", "INFO"]).await else {
        panic!("CLIENT INFO is not a bulk string");
    };
    for field in own.split_whitespace() {
        if ["tot-cmds=", "db=", "multi=", "watch="]
            .iter()
            .any(|name| field.starts_with(name))
        {
            writeln!(seen, "{field}").unwrap();
        }
    }
    seen += &counts(&mut admin).await;

    assert_eq!(admin.call(&["SETRANGE", "mark", "0", "x"]).await, int(1));
    let sent = events.read_until(b"\r\nmark\r\n").await;
    seen += &String::from_utf8_lossy(&sent);
    let sent = tracker.read_until(b"mark\r\n").await;
    seen += &String::from_utf8_lossy(&sent);

    let log = dir.path().join("appendonlydir/appendonly.aof.1.incr.aof");
    for _ in 0..500 {
        if fs::read(&log).unwrap().ends_with(b"\r\nx\r\n") {
            break;
        }
        time::sleep(Duration::from_millis(10)).await;
    }
    seen += &without_times(&String::from_utf8_lossy(&fs::read(&log).unwrap()));
    seen
}

async fn check(batches: &[Vec<Vec<&str>>]) {
    let (together, apart) = tokio::join!(observe(batches, true), observe(batches, false));
    pretty_eq(&together, &apart);
}

/// Fails with only the first line that differs, as the whole is long.
fn pretty_eq(together: &str, apart: &str) {
    for (i, (together, apart)) in together.lines().zip(apart.lines()).enumerate() {
        assert_eq!(together, apart, "line {i} of what was seen");
    }
    assert_eq!(together.lines().count(), apart.lines().count());
}

#[tokio::test]
async fn sets_and_gets_do_the_same_either_way() {
    let long = "v".repeat(1_000);
    let long = long.as_str();
    check(&[
        vec![
            vec!["SET", "short", "1"],
            vec!["set", "long", long],
            vec!["GET", "long"],
            vec!["Get", "short"],
            vec!["GET", "missing"],
            vec!["SET", "long", &long[..700]],
            vec!["SET", "long", &long[..700], "GET"],
            vec!["APPEND", "long", "more"],
            vec!["GET", "long"],
        ],
        vec![
            vec!["SET", "short", long, "NX"],
            vec!["SET", "new", long, "XX"],
            vec!["SET", "new", long, "NX", "GET"],
            vec!["SET", "short", "2", "IFEQ", "1"],
            vec!["GET", "short"],
        ],
    ])
    .await;
}

#[tokio::test]
async fn errors_do_the_same_either_way() {
    check(&[vec![
        vec!["RPUSH", "list", "a"],
        vec!["GET", "list"],
        vec!["SET", "list", "value", "GET"],
        vec!["SET", "k", "v", "NOPE"],
        vec!["SET", "k", "v", "EX", "0"],
        vec!["SET", "k", "v", "EX", "word"],
        vec!["SET", "k", "v", "NX", "XX"],
        vec!["SET", "k"],
        vec!["GET"],
        vec!["GET", "a", "b"],
        // A string may take the place of any type.
        vec!["SET", "list", "value"],
        vec!["GET", "list"],
    ]])
    .await;
}

#[tokio::test]
async fn expiries_do_the_same_either_way() {
    let long = "v".repeat(100);
    check(&[
        vec![
            vec!["SET", "read", &long, "PX", "5"],
            vec!["SET", "replaced", &long, "PX", "5"],
            vec!["SET", "kept", &long, "EX", "1000"],
            vec!["SET", "kept", "new", "KEEPTTL"],
            vec!["SET", "past", &long],
            vec!["SET", "past", &long, "PXAT", "1"],
            vec!["GET", "past"],
        ],
        vec![
            vec!["GET", "read"],
            vec!["SET", "replaced", "again"],
            vec!["GET", "replaced"],
            vec!["GET", "kept"],
            vec!["PERSIST", "kept"],
        ],
    ])
    .await;
}

#[tokio::test]
async fn states_that_a_batch_enters_apply_to_its_later_commands() {
    let long = "v".repeat(100);
    check(&[
        vec![
            vec!["SET", "a", &long],
            vec!["MULTI"],
            vec!["SET", "a", "queued"],
            vec!["GET", "a"],
            vec!["EXEC"],
            vec!["GET", "a"],
            vec!["WATCH", "a"],
            vec!["SET", "a", &long],
            vec!["MULTI"],
            vec!["GET", "a"],
            vec!["EXEC"],
        ],
        vec![
            vec!["CLIENT", "REPLY", "SKIP"],
            vec!["SET", "a", "skipped"],
            vec!["GET", "a"],
            vec!["CLIENT", "REPLY", "OFF"],
            vec!["SET", "a", "silent"],
            vec!["GET", "a"],
            vec!["CLIENT", "REPLY", "ON"],
            vec!["GET", "a"],
        ],
        vec![
            vec!["SET", "a", &long],
            vec!["SELECT", "1"],
            vec!["GET", "a"],
            vec!["SET", "a", "other database"],
            vec!["SELECT", "0"],
            vec!["GET", "a"],
            vec!["HELLO", "3"],
            vec!["GET", "missing"],
            vec!["GET", "a"],
            vec!["HELLO", "2"],
        ],
        vec![
            vec!["GET", "a"],
            vec!["ACL", "SETUSER", "default", "-set"],
            vec!["SET", "a", "refused"],
            vec!["GET", "a"],
            vec!["ACL", "SETUSER", "default", "+@all"],
            vec!["SET", "a", "allowed"],
            vec!["GET", "a"],
        ],
        vec![
            vec!["CONFIG", "SET", "maxmemory", "1"],
            vec!["SET", "a", &long],
            vec!["GET", "a"],
            vec!["CONFIG", "SET", "maxmemory", "0"],
            vec!["SET", "a", &long],
            vec!["GET", "a"],
        ],
    ])
    .await;
}

#[tokio::test]
async fn every_type_does_the_same_either_way() {
    check(&[
        vec![
            vec!["RPUSH", "list", "a", "b", "c"],
            vec!["LPOP", "list"],
            vec!["LRANGE", "list", "0", "-1"],
            vec!["BLPOP", "list", "0"],
            vec!["LLEN", "list"],
            vec!["ZADD", "scores", "1", "one", "2", "two"],
            vec!["ZRANGE", "scores", "0", "-1"],
            vec!["GEOADD", "places", "13.361389", "38.115556", "Palermo"],
            vec!["GEOPOS", "places", "Palermo"],
            vec!["XADD", "stream", "1-1", "field", "value"],
            vec!["XREAD", "STREAMS", "stream", "0"],
            vec!["XLEN", "stream"],
        ],
        vec![
            vec!["INCR", "count"],
            vec!["INCR", "list"],
            vec!["MSET", "a", "1", "b", "2"],
            vec!["MGET", "a", "b", "c"],
            vec!["EXPIRE", "a", "1000"],
            vec!["OBJECT", "ENCODING", "a"],
            vec!["DEL", "a", "missing"],
            vec!["DEL", "missing"],
            vec!["RENAME", "b", "c"],
            vec!["RENAME", "b", "c"],
            vec!["LPOP", "list", "1", "extra"],
            vec!["LLEN"],
            vec!["WAIT", "0", "0"],
            vec!["TYPE", "c"],
        ],
        vec![
            vec!["MULTI"],
            vec!["BLPOP", "nothing", "0"],
            vec!["XREAD", "BLOCK", "0", "STREAMS", "stream", "$"],
            vec!["WAIT", "1", "0"],
            vec!["INCR", "count"],
            vec!["EXEC"],
            vec!["INCR", "count"],
        ],
    ])
    .await;
}
