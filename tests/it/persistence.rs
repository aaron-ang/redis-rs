//! SAVE, BGSAVE, LASTSAVE, SHUTDOWN, TIME and ROLE, and the persistence
//! fields of INFO.

use crate::common;

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{array, bulk, err, int, ok, simple, Client, Value};
use redis_rs::Databases;
use tokio::net::TcpStream;
use tokio::time::{sleep, Instant};

const SYNTAX: &str = "ERR syntax error";
const IN_PROGRESS: &str = "ERR Background save already in progress";
const SHUTDOWN_FAILED: &str = "ERR Errors trying to SHUTDOWN. Check logs.";

fn now_secs() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    i64::try_from(now.as_secs()).unwrap()
}

/// Read `field` from the server's INFO.
async fn info_field(client: &mut Client, field: &str) -> String {
    let Value::Bulk(info) = client.call(&["INFO"]).await else {
        panic!("INFO is not a bulk string");
    };
    let prefix = format!("{field}:");
    let line = info.lines().find_map(|l| l.strip_prefix(&prefix));
    line.unwrap_or_else(|| panic!("{field} in INFO: {info}"))
        .to_owned()
}

async fn changes(client: &mut Client) -> i64 {
    info_field(client, "rdb_changes_since_last_save")
        .await
        .parse()
        .unwrap()
}

async fn wait_for_info(client: &mut Client, field: &str, value: &str) {
    let mut last = String::new();
    for _ in 0..250 {
        last = info_field(client, field).await;
        if last == value {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("{field} never became {value}, it is {last}");
}

async fn wait_for_reply(client: &mut Client, command: &[&str], expected: &Value) {
    let mut last = None;
    for _ in 0..250 {
        let reply = client.call(command).await;
        if &reply == expected {
            return;
        }
        last = Some(reply);
        sleep(Duration::from_millis(20)).await;
    }
    panic!("{command:?} never replied {expected:?}, it replies {last:?}");
}

async fn client_id(client: &mut Client) -> i64 {
    let Value::Integer(id) = client.call(&["CLIENT", "ID"]).await else {
        panic!("no client ID");
    };
    id
}

/// Poll, as `observer`, until the client with `id` shows as blocked.
async fn until_blocked(observer: &mut Client, id: i64) {
    let id = id.to_string();
    for _ in 0..250 {
        let Value::Bulk(line) = observer.call(&["CLIENT", "LIST", "ID", &id]).await else {
            panic!("CLIENT LIST is not a bulk string");
        };
        let flags = line.split(' ').find_map(|f| f.strip_prefix("flags="));
        if flags.is_some_and(|f| f.contains('b')) {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("client {id} never blocked");
}

/// The string at `key` in database 0 of the RDB file in `dir`.
fn saved_string(dir: &Path, key: &str) -> Option<String> {
    let dbs = Databases::from_path(Some(dir), Some("dump.rdb"), 16, true).unwrap();
    dbs.db(0)
        .with_string(key.as_bytes(), |v| {
            v.map(|v| String::from_utf8_lossy(v).into_owned())
        })
        .unwrap()
}

/// Connect to `leader_port` as a replica that never acknowledges, and
/// return the connection once the leader has accepted it.
async fn fake_replica(leader_port: u16) -> Client {
    let mut replica = Client::connect(leader_port).await;
    replica
        .send_many(&[
            &["PING"],
            &["REPLCONF", "listening-port", "7777"],
            &["REPLCONF", "capa", "psync2"],
            &["PSYNC", "?", "-1"],
        ])
        .await;
    replica.read_until(b"FULLRESYNC").await;
    replica
}

/// Whether the server on `port` has stopped listening.
async fn wait_until_gone(port: u16) {
    for _ in 0..250 {
        if TcpStream::connect(("127.0.0.1", port)).await.is_err() {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("the server on {port} still listens");
}

/// Send SHUTDOWN with `flags`, and check that the server closes the
/// connection without a reply and stops listening.
async fn shut_down(port: u16, flags: &[&str]) {
    let mut client = Client::connect(port).await;
    let mut command = vec!["SHUTDOWN"];
    command.extend(flags);
    client.send(&command).await;
    let (read, _) = client.read_to_close().await;
    assert_eq!(String::from_utf8_lossy(&read), "");
    wait_until_gone(port).await;
}

/// A successful SHUTDOWN closes every connection, as the process exit
/// does, even where the server's tasks keep running after `serve`.
#[tokio::test]
async fn shutdown_closes_connections_where_tasks_keep_running() {
    let port = common::start_server_kept_running();
    let mut other = Client::connect(port).await;
    assert_eq!(other.call(&["PING"]).await, simple("PONG"));
    shut_down(port, &["NOW"]).await;
    let (read, _) = other.read_to_close().await;
    assert_eq!(String::from_utf8_lossy(&read), "");
}

#[tokio::test]
async fn time_replies_the_seconds_and_microseconds() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let before = now_secs();
    let Value::Array(parts) = client.call(&["TIME"]).await else {
        panic!("TIME is not an array");
    };
    let [Value::Bulk(secs), Value::Bulk(micros)] = &parts[..] else {
        panic!("TIME is not two bulk strings: {parts:?}");
    };
    let secs: i64 = secs.parse().unwrap();
    let micros: i64 = micros.parse().unwrap();
    assert!((before..=now_secs()).contains(&secs), "{secs}");
    assert!((0..1_000_000).contains(&micros), "{micros}");
    assert_eq!(
        client.call(&["TIME", "x"]).await,
        err("ERR wrong number of arguments for 'time' command")
    );
    client.finish().await;
}

#[tokio::test]
async fn lastsave_starts_at_the_startup_time() {
    let before = now_secs();
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let Value::Integer(lastsave) = client.call(&["LASTSAVE"]).await else {
        panic!("LASTSAVE is not an integer");
    };
    assert!((before..=now_secs()).contains(&lastsave), "{lastsave}");
    assert_eq!(
        info_field(&mut client, "rdb_last_save_time").await,
        lastsave.to_string()
    );
    assert_eq!(info_field(&mut client, "rdb_bgsave_in_progress").await, "0");
    assert_eq!(
        info_field(&mut client, "rdb_last_bgsave_status").await,
        "ok"
    );
    assert_eq!(
        info_field(&mut client, "rdb_last_bgsave_time_sec").await,
        "-1"
    );
    assert_eq!(
        info_field(&mut client, "rdb_current_bgsave_time_sec").await,
        "-1"
    );
    assert_eq!(info_field(&mut client, "rdb_saves").await, "0");
    assert_eq!(info_field(&mut client, "aof_enabled").await, "0");
    client.finish().await;
}

/// Each write counts its changes as Redis 8.12 does, as read from it
/// running the same commands.
#[tokio::test]
async fn writes_count_their_changes_as_redis_does() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let commands: &[(&[&str], i64)] = &[
        (&["SET", "a", "1"], 1),
        (&["SET", "b", "2"], 2),
        (&["DEL", "a", "b", "nosuch"], 4),
        (&["DEL", "nosuch"], 4),
        (&["UNLINK", "nosuch"], 4),
        (&["RPUSH", "l", "x", "y", "z"], 7),
        (&["LPUSH", "l", "w"], 8),
        (&["LPOP", "l", "2"], 10),
        (&["LPOP", "l"], 11),
        (&["LPOP", "nosuch"], 11),
        (&["ZADD", "z", "1", "m", "2", "n"], 13),
        (&["ZADD", "z", "1", "m"], 13),
        (&["ZADD", "z", "CH", "3", "m"], 14),
        (&["ZADD", "z", "5", "n", "6", "o"], 16),
        (&["ZREM", "z", "m", "nosuch"], 17),
        (&["ZREM", "z", "nosuch"], 17),
        (&["SET", "k", "v"], 18),
        (&["EXPIRE", "k", "100"], 19),
        (&["EXPIRE", "nosuch", "100"], 19),
        (&["PERSIST", "k"], 20),
        (&["PERSIST", "k"], 20),
        (&["PEXPIREAT", "k", "1"], 21),
        (&["INCR", "n"], 22),
        (&["XADD", "s", "*", "f", "v"], 23),
        (&["XADD", "s", "*", "f", "v"], 24),
        (&["XTRIM", "s", "MAXLEN", "0"], 26),
        (&["XTRIM", "s", "MAXLEN", "0"], 26),
        (&["XADD", "s", "MAXLEN", "0", "*", "f", "v"], 27),
        (&["XCFGSET", "s", "IDMP-DURATION", "200"], 28),
        (&["XCFGSET", "s", "IDMP-DURATION", "200"], 28),
        (&["GEOADD", "g", "13.36", "38.11", "p"], 29),
        (&["GEOADD", "g", "13.36", "38.11", "p"], 29),
        (&["SET", "past", "v"], 30),
        (&["SET", "past", "v", "PXAT", "1000"], 31),
        (&["SET", "gone", "v", "PXAT", "1000"], 31),
        (&["MOVE", "n", "1"], 32),
        (&["MOVE", "nosuch", "1"], 32),
        (&["SWAPDB", "0", "1"], 33),
        (&["SWAPDB", "0", "1"], 34),
        (&["SELECT", "1"], 34),
        (&["SET", "f1", "1"], 35),
        (&["FLUSHDB"], 37),
        (&["FLUSHDB"], 37),
        (&["SELECT", "0"], 37),
        (&["FLUSHALL"], 41),
        (&["FLUSHALL"], 41),
        (&["RPUSH", "bl", "a"], 42),
        (&["BLPOP", "bl", "0"], 43),
        (&["BLPOP", "bl", "0.01"], 43),
        (&["SET", "r", "1"], 44),
        (&["RENAME", "r", "r2"], 45),
        (&["RENAME", "r2", "r2"], 45),
        (&["RENAMENX", "r2", "a"], 46),
        (&["SET", "b", "1"], 47),
        (&["RENAMENX", "a", "b"], 47),
        (&["COPY", "a", "c"], 48),
        (&["COPY", "a", "c"], 48),
        (&["RPUSH", "sl", "3", "1", "2"], 51),
        (&["SORT", "sl", "STORE", "sd"], 54),
        (&["SORT", "nosuch", "STORE", "sd"], 55),
        (&["SORT", "nosuch", "STORE", "sd"], 55),
    ];
    for &(command, expected) in commands {
        let reply = client.call(command).await;
        assert!(!reply.is_error(), "{command:?}: {reply:?}");
        assert_eq!(changes(&mut client).await, expected, "after {command:?}");
    }
    client.finish().await;
}

/// GEOSEARCHSTORE counts each member it stores, or one for the
/// destination it deletes, as Redis 8.12 does, checked against it.
#[tokio::test]
async fn geosearchstore_counts_its_changes_as_redis_does() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let search = |source, radius| {
        [
            "GEOSEARCHSTORE",
            "gd",
            source,
            "FROMLONLAT",
            "15",
            "37",
            "BYRADIUS",
            radius,
            "km",
        ]
    };
    let mut storedist = search("gs", "200").to_vec();
    storedist.push("STOREDIST");
    let commands: &[(&[&str], i64)] = &[
        (
            &[
                "GEOADD",
                "gs",
                "13.361389",
                "38.115556",
                "Palermo",
                "15.087269",
                "37.502669",
                "Catania",
            ],
            2,
        ),
        (&search("gs", "200"), 4),
        (&storedist, 6),
        // Nothing found deletes the destination, once.
        (&search("gs", "1"), 7),
        (&search("gs", "1"), 7),
        (&search("nosuch", "1"), 7),
        (&search("gs", "100"), 8),
        // So does a missing source.
        (&search("nosuch", "1"), 9),
    ];
    for &(command, expected) in commands {
        let reply = client.call(command).await;
        assert!(!reply.is_error(), "{command:?}: {reply:?}");
        assert_eq!(changes(&mut client).await, expected, "after {command:?}");
    }
    client.finish().await;
}

/// The string commands count as Redis 8.12 counts, checked against it.
#[tokio::test]
async fn string_writes_count_their_changes_as_redis_does() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let commands: &[(&[&str], i64)] = &[
        (&["SET", "s", "v", "NX"], 1),
        (&["SET", "s", "v", "NX"], 1),
        (&["SET", "s", "w", "XX"], 2),
        (&["SET", "nosuch", "w", "XX"], 2),
        (&["SET", "s", "x", "GET"], 3),
        (&["SET", "s", "y", "EX", "100"], 4),
        (&["SET", "s", "z", "KEEPTTL"], 5),
        (&["SET", "s", "q", "IFEQ", "z"], 6),
        (&["SET", "s", "q", "IFEQ", "nomatch"], 6),
        (&["SETEX", "se", "100", "v"], 7),
        (&["PSETEX", "se", "100000", "v"], 8),
        (&["SETNX", "se", "v"], 8),
        (&["SETNX", "sn", "v"], 9),
        (&["SETRANGE", "sn", "1", "ab"], 10),
        (&["SETRANGE", "sn", "0", ""], 10),
        (&["SETRANGE", "nosuch", "0", ""], 10),
        (&["APPEND", "sn", "cd"], 11),
        (&["APPEND", "ap", ""], 12),
        (&["GETDEL", "ap"], 13),
        (&["GETDEL", "nosuch"], 13),
        (&["GETEX", "sn"], 13),
        (&["GETEX", "sn", "EX", "100"], 14),
        (&["GETEX", "sn", "PERSIST"], 15),
        (&["GETEX", "sn", "PERSIST"], 15),
        (&["GETEX", "nosuch", "EX", "100"], 15),
        (&["GETEX", "sn", "PXAT", "1000"], 16),
        (&["GETSET", "gs", "v"], 17),
        (&["GETSET", "gs", "w"], 18),
        (&["INCRBY", "i", "5"], 19),
        (&["DECR", "i"], 20),
        (&["DECRBY", "i", "2"], 21),
        (&["INCRBYFLOAT", "f", "1.5"], 22),
        (&["MSET", "m1", "1", "m2", "2"], 24),
        (&["MSETNX", "m3", "1", "m4", "2"], 26),
        (&["MSETNX", "m3", "1", "m5", "2"], 26),
        (&["MSETEX", "2", "x1", "1", "x2", "2", "EX", "100"], 28),
        (
            &["MSETEX", "2", "x1", "1", "x9", "2", "NX", "EX", "100"],
            28,
        ),
        (&["LCS", "m1", "m2"], 28),
        (&["STRLEN", "m1"], 28),
        (&["GETRANGE", "m1", "0", "-1"], 28),
        (&["SUBSTR", "m1", "0", "-1"], 28),
        (&["INCREX", "ie", "BYINT", "1", "EX", "100"], 29),
    ];
    for &(command, expected) in commands {
        let reply = client.call(command).await;
        assert!(!reply.is_error(), "{command:?}: {reply:?}");
        assert_eq!(changes(&mut client).await, expected, "after {command:?}");
    }
    client.finish().await;
}

/// A pop served to a blocked `BLPOP` counts as a change, as in Redis.
#[tokio::test]
async fn a_pop_served_to_a_blocked_client_counts() {
    let port = common::start_server(None);
    let mut blocked = Client::connect(port).await;
    let mut client = Client::connect(port).await;
    let id = client_id(&mut blocked).await;
    blocked.send(&["BLPOP", "l", "0"]).await;
    until_blocked(&mut client, id).await;
    assert_eq!(client.call(&["RPUSH", "l", "a"]).await, int(1));
    assert_eq!(blocked.reply().await, array(vec![bulk("l"), bulk("a")]));
    assert_eq!(changes(&mut client).await, 2);
    client.finish().await;
}

/// A replica counts the writes it applies from its leader.
#[tokio::test]
async fn a_replica_counts_the_writes_it_applies() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    assert_eq!(leader.call(&["RPUSH", "l", "a", "b"]).await, int(2));
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    wait_for_reply(&mut replica, &["GET", "k"], &bulk("v")).await;
    assert_eq!(changes(&mut replica).await, 3);
    replica.finish().await;
}

/// Whether `haystack` holds `needle`.
fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

/// `SAVE` LZF-compresses a string as Redis 8.12 does with `rdbcompression`
/// on, its default: 300 `a`s as the 12 bytes Redis writes, after the LZF
/// marker and both lengths. With it off, the string is saved as is. Either
/// file loads back.
#[tokio::test]
async fn save_compresses_strings_as_rdbcompression_says() {
    const COMPRESSED: &[u8] = b"\xc3\x0c\x41\x2c\x01aa\xe0\xff\x00\xe0\x17\x00\x01aa";
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().to_owned());
    let mut client = Client::connect(port).await;
    let value = "a".repeat(300);
    assert_eq!(client.call(&["SET", "k", &value]).await, ok());
    let plain = [&b"\x41\x2c"[..], value.as_bytes()].concat();
    for (setting, saved, absent) in [("yes", COMPRESSED, &plain[..]), ("no", &plain, COMPRESSED)] {
        assert_eq!(
            client
                .call(&["CONFIG", "SET", "rdbcompression", setting])
                .await,
            ok()
        );
        assert_eq!(client.call(&["SAVE"]).await, ok());
        let file = std::fs::read(dir.path().join("dump.rdb")).unwrap();
        assert!(contains(&file, saved), "{setting}");
        assert!(!contains(&file, absent), "{setting}");
        let restarted = common::start_server_from_rdb(dir.path().to_owned());
        let mut restarted = Client::connect(restarted).await;
        assert_eq!(restarted.call(&["GET", "k"]).await, bulk(&value));
    }
    client.finish().await;
}

#[tokio::test]
async fn save_writes_the_dataset_and_resets_the_changes() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().to_owned());
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(changes(&mut client).await, 1);
    let before = now_secs();
    assert_eq!(client.call(&["SAVE"]).await, ok());
    assert_eq!(saved_string(dir.path(), "k").as_deref(), Some("v"));
    assert_eq!(changes(&mut client).await, 0);
    let Value::Integer(lastsave) = client.call(&["LASTSAVE"]).await else {
        panic!("LASTSAVE is not an integer");
    };
    assert!(lastsave >= before, "{lastsave}");
    assert_eq!(info_field(&mut client, "rdb_saves").await, "1");
    assert_eq!(
        info_field(&mut client, "rdb_last_bgsave_status").await,
        "ok"
    );
    // No temporary file is left behind.
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(names, ["dump.rdb"]);

    // A server started from the file has the dataset.
    let restarted = common::start_server_from_rdb(dir.path().to_owned());
    let mut restarted = Client::connect(restarted).await;
    assert_eq!(restarted.call(&["GET", "k"]).await, bulk("v"));
    client.finish().await;
}

#[tokio::test]
async fn save_fails_when_the_file_cannot_be_written() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().join("missing"));
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(client.call(&["SAVE"]).await, err("ERR"));
    assert_eq!(changes(&mut client).await, 1);
    assert_eq!(info_field(&mut client, "rdb_saves").await, "1");
    client.finish().await;
}

#[tokio::test]
async fn bgsave_saves_in_the_background() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().to_owned());
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(
        client.call(&["BGSAVE"]).await,
        simple("Background saving started")
    );
    wait_for_info(&mut client, "rdb_bgsave_in_progress", "0").await;
    assert_eq!(saved_string(dir.path(), "k").as_deref(), Some("v"));
    assert_eq!(
        info_field(&mut client, "rdb_last_bgsave_status").await,
        "ok"
    );
    // In whole seconds of the clock, as Redis counts.
    let took = info_field(&mut client, "rdb_last_bgsave_time_sec").await;
    assert!(took.parse::<u64>().is_ok(), "{took}");
    assert_eq!(changes(&mut client).await, 0);
    assert_eq!(info_field(&mut client, "rdb_saves").await, "1");
    client.finish().await;
}

#[tokio::test]
async fn bgsave_takes_only_schedule() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    for args in [
        &["BGSAVE", "CANCEL"][..],
        &["BGSAVE", "foo"],
        &["BGSAVE", "SCHEDULE", "x"],
    ] {
        assert_eq!(client.call(args).await, err(SYNTAX), "{args:?}");
    }
    assert_eq!(info_field(&mut client, "rdb_saves").await, "0");
    client.finish().await;
}

/// While a BGSAVE runs, another, or a SAVE, is refused, and writes made
/// meanwhile still count once it ends.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn a_running_bgsave_refuses_saves() {
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let guard = hold.lock().unwrap();
    let port = common::start_server_with(None, {
        let dir = dir.path().to_owned();
        let hold = Arc::clone(&hold);
        move |config| {
            config.dir = dir;
            config.persistence.hold_saves(hold);
        }
    });
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(
        client.call(&["BGSAVE", "SCHEDULE"]).await,
        simple("Background saving started")
    );
    assert_eq!(client.call(&["BGSAVE"]).await, err(IN_PROGRESS));
    assert_eq!(client.call(&["BGSAVE", "SCHEDULE"]).await, err(IN_PROGRESS));
    assert_eq!(client.call(&["SAVE"]).await, err(IN_PROGRESS));
    assert_eq!(info_field(&mut client, "rdb_bgsave_in_progress").await, "1");
    let current: i64 = info_field(&mut client, "rdb_current_bgsave_time_sec")
        .await
        .parse()
        .unwrap();
    assert!(current >= 0, "{current}");
    assert_eq!(client.call(&["SET", "k", "w"]).await, ok());
    drop(guard);
    wait_for_info(&mut client, "rdb_bgsave_in_progress", "0").await;
    // The snapshot is the dataset when BGSAVE ran.
    assert_eq!(saved_string(dir.path(), "k").as_deref(), Some("v"));
    assert_eq!(changes(&mut client).await, 1);
    assert_eq!(info_field(&mut client, "rdb_saves").await, "1");
    client.finish().await;
}

#[tokio::test]
async fn a_failed_bgsave_reports_its_status() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().join("missing"));
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(
        client.call(&["BGSAVE"]).await,
        simple("Background saving started")
    );
    wait_for_info(&mut client, "rdb_last_bgsave_status", "err").await;
    assert_eq!(info_field(&mut client, "rdb_bgsave_in_progress").await, "0");
    assert_eq!(changes(&mut client).await, 1);
    client.finish().await;
}

/// As Redis' `shared.bgsaveerr`.
const BGSAVE_ERROR: &str = "MISCONF Redis is configured to save RDB snapshots, but it's \
    currently unable to persist to disk. Commands that may modify the data set are disabled, \
    because this instance is configured to report errors during writes if RDB snapshotting \
    fails (stop-writes-on-bgsave-error option). Please check the Redis logs for details about \
    the RDB error.";

/// While the last BGSAVE failed and a `save` rule is set, writes and
/// PING are refused, as Redis' `stop-writes-on-bgsave-error` refuses them,
/// until a save works or the setting or the rules are taken away.
#[tokio::test]
async fn a_failed_bgsave_stops_writes_while_save_rules_are_set() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    let port = common::start_server_in(None, missing.clone());
    let mut client = Client::connect(port).await;
    assert_eq!(
        client.call(&["BGSAVE"]).await,
        simple("Background saving started")
    );
    wait_for_info(&mut client, "rdb_last_bgsave_status", "err").await;
    // Without a `save` rule, as the test servers start, writes go on.
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());

    assert_eq!(
        client.call(&["CONFIG", "SET", "save", "3600 1"]).await,
        ok()
    );
    for command in [
        &["SET", "k", "v"][..],
        &["DEL", "k"],
        &["FLUSHALL"],
        &["PING"],
        &["PING", "x"],
    ] {
        assert_eq!(client.call(command).await, err(BGSAVE_ERROR), "{command:?}");
    }
    assert_eq!(client.call(&["GET", "k"]).await, bulk("v"));
    assert_eq!(
        client
            .call(&["CONFIG", "GET", "stop-writes-on-bgsave-error"])
            .await,
        array(vec![bulk("stop-writes-on-bgsave-error"), bulk("yes")])
    );
    // A write refused in a transaction discards it; reads queue.
    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["GET", "k"]).await, simple("QUEUED"));
    assert_eq!(client.call(&["SET", "k", "w"]).await, err(BGSAVE_ERROR));
    assert_eq!(
        client.call(&["EXEC"]).await,
        err("EXECABORT Transaction discarded because of previous errors.")
    );
    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["GET", "k"]).await, simple("QUEUED"));
    assert_eq!(client.call(&["EXEC"]).await, array(vec![bulk("v")]));
    // Subscribed, PING is refused too.
    let mut subscriber = Client::connect(port).await;
    subscriber.call(&["SUBSCRIBE", "ch"]).await;
    assert_eq!(subscriber.call(&["PING"]).await, err(BGSAVE_ERROR));
    subscriber.call(&["UNSUBSCRIBE"]).await;
    subscriber.finish().await;

    for (setting, off, on) in [
        ("stop-writes-on-bgsave-error", "no", "yes"),
        ("save", "", "3600 1"),
    ] {
        assert_eq!(client.call(&["CONFIG", "SET", setting, off]).await, ok());
        assert_eq!(client.call(&["SET", "k", "w"]).await, ok(), "{setting}");
        assert_eq!(client.call(&["CONFIG", "SET", setting, on]).await, ok());
        assert_eq!(client.call(&["SET", "k", "w"]).await, err(BGSAVE_ERROR));
    }

    // A save that works lets writes through again.
    std::fs::create_dir(&missing).unwrap();
    assert_eq!(
        client.call(&["BGSAVE"]).await,
        simple("Background saving started")
    );
    wait_for_info(&mut client, "rdb_last_bgsave_status", "ok").await;
    assert_eq!(client.call(&["SET", "k", "x"]).await, ok());
    assert_eq!(client.call(&["PING"]).await, simple("PONG"));
    client.finish().await;
}

/// As Redis' `processCommand` panics its master client's write while
/// `writeCommandsDeniedByDiskError` gives the RDB error: a replica whose
/// last `BGSAVE` failed, with a `save` rule, exits on its leader's write,
/// unless `replica-ignore-disk-write-errors` is set.
#[tokio::test]
async fn a_replica_whose_bgsave_failed_exits_on_its_leaders_write() {
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    // The full sync writes its snapshot there; the BGSAVE after fails once
    // it is gone.
    let missing = dir.path().join("missing");
    std::fs::create_dir(&missing).unwrap();
    let (replica, served) = common::start_replica_in_watched(leader_port, missing.clone());
    let mut reader = Client::connect(replica).await;
    assert_eq!(leader.call(&["SET", "a", "1"]).await, ok());
    wait_for_key(&mut reader, "a", "1").await;
    std::fs::remove_dir_all(&missing).unwrap();
    assert_eq!(
        reader.call(&["BGSAVE"]).await,
        simple("Background saving started")
    );
    wait_for_info(&mut reader, "rdb_last_bgsave_status", "err").await;
    for setting in [
        &["save", "3600 1"][..],
        &["replica-ignore-disk-write-errors", "yes"],
    ] {
        let mut command = vec!["CONFIG", "SET"];
        command.extend_from_slice(setting);
        assert_eq!(reader.call(&command).await, ok());
    }
    assert_eq!(reader.call(&["PING"]).await, err(BGSAVE_ERROR));

    // Ignored, the write is applied.
    assert_eq!(leader.call(&["SET", "b", "2"]).await, ok());
    wait_for_key(&mut reader, "b", "2").await;

    assert_eq!(
        reader
            .call(&["CONFIG", "SET", "replica-ignore-disk-write-errors", "no"])
            .await,
        ok()
    );
    assert_eq!(leader.call(&["SET", "c", "3"]).await, ok());
    let (_, end) = reader.read_to_close().await;
    assert!(end.is_ok(), "{end:?}");
    assert_eq!(
        served.await.unwrap(),
        Err("Replica was unable to write command to disk.".to_owned())
    );
    leader.finish().await;
}

/// Wait until `reader`, a replica, shows `value` for `key`.
async fn wait_for_key(reader: &mut Client, key: &str, value: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while reader.call(&["GET", key]).await != bulk(value) {
        assert!(Instant::now() < deadline, "the replica never applied {key}");
        sleep(Duration::from_millis(20)).await;
    }
}

/// Inside a transaction, BGSAVE is scheduled, and runs after it, as in
/// Redis. SAVE and SHUTDOWN are refused there.
#[tokio::test]
async fn bgsave_in_a_transaction_is_scheduled() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().to_owned());
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["SET", "k", "v"]).await, simple("QUEUED"));
    assert_eq!(client.call(&["BGSAVE"]).await, simple("QUEUED"));
    assert_eq!(
        client.call(&["EXEC"]).await,
        array(vec![ok(), simple("Background saving scheduled")])
    );
    wait_for_info(&mut client, "rdb_saves", "1").await;
    wait_for_info(&mut client, "rdb_bgsave_in_progress", "0").await;
    assert_eq!(saved_string(dir.path(), "k").as_deref(), Some("v"));

    for command in ["SAVE", "SHUTDOWN"] {
        assert_eq!(client.call(&["MULTI"]).await, ok());
        assert_eq!(
            client.call(&[command]).await,
            err("ERR Command not allowed inside a transaction")
        );
        assert_eq!(
            client.call(&["EXEC"]).await,
            err("EXECABORT Transaction discarded because of previous errors.")
        );
    }
    client.finish().await;
}

/// A leader that sends its replicas no periodic `PING`, which would move
/// the offset between two reads of it.
fn leader_without_pings() -> u16 {
    common::start_server_with(None, |config| {
        config.replication = std::rc::Rc::new(
            redis_rs::ReplicationHub::default().with_ping_period(Duration::from_secs(3600)),
        );
    })
}

#[tokio::test]
async fn role_on_a_leader_lists_its_online_replicas() {
    let port = leader_without_pings();
    let mut client = Client::connect(port).await;
    assert_eq!(
        client.call(&["ROLE"]).await,
        array(vec![bulk("master"), int(0), array(vec![])])
    );
    let replica_port = common::start_server(Some(port));
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(client.call(&["WAIT", "1", "5000"]).await, int(1));
    let offset: i64 = info_field(&mut client, "master_repl_offset")
        .await
        .parse()
        .unwrap();
    assert!(offset > 0);
    // The `GETACK` of `WAIT` moved the offset past what the replica's reply
    // to it counts, until its next acknowledgement.
    let expected = array(vec![
        bulk("master"),
        int(offset),
        array(vec![array(vec![
            bulk("127.0.0.1"),
            bulk(&replica_port.to_string()),
            bulk(&offset.to_string()),
        ])]),
    ]);
    wait_for_reply(&mut client, &["ROLE"], &expected).await;
    client.finish().await;
}

/// A replica announced with `REPLCONF listening-port` is listed with that
/// port once its snapshot is sent, and with the offset it acknowledged.
#[tokio::test]
async fn role_lists_the_port_a_replica_announced() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let _replica = fake_replica(port).await;
    let expected = array(vec![
        bulk("master"),
        int(0),
        array(vec![array(vec![
            bulk("127.0.0.1"),
            bulk("7777"),
            bulk("0"),
        ])]),
    ]);
    wait_for_reply(&mut client, &["ROLE"], &expected).await;
    assert_eq!(
        client.call(&["REPLCONF", "listening-port", "x"]).await,
        err("ERR value is not an integer or out of range")
    );
    assert_eq!(
        client.call(&["REPLCONF", "listening-port"]).await,
        err(SYNTAX)
    );
    let long = "a".repeat(256);
    assert_eq!(
        client.call(&["REPLCONF", "ip-address", &long]).await,
        err("ERR REPLCONF ip-address provided by replica instance is too long: 256 bytes")
    );
    client.finish().await;
}

#[tokio::test]
async fn role_on_a_replica_reports_its_leader_and_link() {
    let leader_port = leader_without_pings();
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    wait_for_reply(&mut replica, &["GET", "k"], &bulk("v")).await;
    let offset: i64 = info_field(&mut replica, "master_repl_offset")
        .await
        .parse()
        .unwrap();
    assert_eq!(
        replica.call(&["ROLE"]).await,
        array(vec![
            bulk("slave"),
            bulk("127.0.0.1"),
            int(i64::from(leader_port)),
            bulk("connected"),
            int(offset),
        ])
    );
    replica.finish().await;
}

#[tokio::test]
async fn role_on_a_replica_without_a_link_has_no_offset() {
    // A leader that never answers: the listener is kept, so no other test
    // takes its port, and never accepts.
    let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_port = dead.local_addr().unwrap().port();
    let replica_port = common::start_server(Some(dead_port));
    let mut replica = Client::connect(replica_port).await;
    let Value::Array(role) = replica.call(&["ROLE"]).await else {
        panic!("ROLE is not an array");
    };
    assert_eq!(role.len(), 5, "{role:?}");
    assert_eq!(role[0], bulk("slave"));
    assert_eq!(role[1], bulk("127.0.0.1"));
    assert_eq!(role[2], int(i64::from(dead_port)));
    assert!(
        [bulk("connect"), bulk("connecting"), bulk("handshake")].contains(&role[3]),
        "{role:?}"
    );
    assert_eq!(role[4], int(-1));
    replica.finish().await;
    drop(dead);
}

/// ROLE follows `REPLICAOF` at runtime, as in Redis.
#[tokio::test]
async fn role_follows_replicaof_at_runtime() {
    let leader_port = common::start_server(None);
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    assert_eq!(
        client
            .call(&["REPLICAOF", "127.0.0.1", &leader_port.to_string()])
            .await,
        ok()
    );
    wait_for_info(&mut client, "master_link_status", "up").await;
    let Value::Array(role) = client.call(&["ROLE"]).await else {
        panic!("ROLE is not an array");
    };
    assert_eq!(
        role[..4],
        [
            bulk("slave"),
            bulk("127.0.0.1"),
            int(i64::from(leader_port)),
            bulk("connected"),
        ]
    );
    assert_eq!(client.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    let Value::Array(role) = client.call(&["ROLE"]).await else {
        panic!("ROLE is not an array");
    };
    assert_eq!(role[0], bulk("master"));
    assert_eq!(role[2], array(vec![]));
    client.finish().await;
}

#[tokio::test]
async fn save_on_a_replica_writes_its_dataset() {
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let replica_port = common::start_server_in(Some(leader_port), dir.path().to_owned());
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    wait_for_reply(&mut replica, &["GET", "k"], &bulk("v")).await;
    assert_eq!(replica.call(&["SAVE"]).await, ok());
    assert_eq!(saved_string(dir.path(), "k").as_deref(), Some("v"));
    assert_eq!(changes(&mut replica).await, 0);
    assert_eq!(
        replica.call(&["BGSAVE"]).await,
        simple("Background saving started")
    );
    wait_for_info(&mut replica, "rdb_bgsave_in_progress", "0").await;
    assert_eq!(
        info_field(&mut replica, "rdb_last_bgsave_status").await,
        "ok"
    );
    replica.finish().await;
}

#[tokio::test]
async fn shutdown_rejects_bad_flags() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    assert_eq!(
        client.call(&["SHUTDOWN", "ABORT"]).await,
        err("ERR No shutdown in progress.")
    );
    for args in [
        &["SHUTDOWN", "ABORT", "NOW"][..],
        &["SHUTDOWN", "NOW", "ABORT"],
        &["SHUTDOWN", "NOSAVE", "SAVE"],
        &["SHUTDOWN", "foo"],
        &["SHUTDOWN", "NOW", "foo"],
    ] {
        assert_eq!(client.call(args).await, err(SYNTAX), "{args:?}");
    }
    client.finish().await;
}

/// Without `save` rules, as here, SHUTDOWN saves only when told to.
#[tokio::test]
async fn shutdown_closes_the_server_and_saves_only_if_told() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().to_owned());
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    shut_down(port, &[]).await;
    assert!(!dir.path().join("dump.rdb").exists());

    let port = common::start_server_in(None, dir.path().to_owned());
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    shut_down(port, &["NOSAVE", "NOW"]).await;
    assert!(!dir.path().join("dump.rdb").exists());

    let port = common::start_server_in(None, dir.path().to_owned());
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    shut_down(port, &["save", "now", "force"]).await;
    assert_eq!(saved_string(dir.path(), "k").as_deref(), Some("v"));
}

/// With a `save` rule set, SHUTDOWN saves unless told not to, as Redis'
/// `prepareForShutdown` does.
#[tokio::test]
async fn shutdown_saves_when_a_save_rule_is_set() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().to_owned());
    let mut client = Client::connect(port).await;
    assert_eq!(
        client.call(&["CONFIG", "SET", "save", "3600 1"]).await,
        ok()
    );
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    shut_down(port, &["NOSAVE", "NOW"]).await;
    assert!(!dir.path().join("dump.rdb").exists());

    let port = common::start_server_in(None, dir.path().to_owned());
    let mut client = Client::connect(port).await;
    assert_eq!(
        client.call(&["CONFIG", "SET", "save", "3600 1"]).await,
        ok()
    );
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    shut_down(port, &[]).await;
    assert_eq!(saved_string(dir.path(), "k").as_deref(), Some("v"));
}

/// A `save` rule starts a `BGSAVE` once it has as many changes as it asks
/// for and more than its seconds have passed since the last save, as
/// Redis' `serverCron` does.
#[tokio::test]
async fn a_save_rule_starts_a_bgsave_once_it_is_met() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().to_owned());
    let mut client = Client::connect(port).await;
    let Value::Integer(started) = client.call(&["LASTSAVE"]).await else {
        panic!("LASTSAVE is not an integer");
    };
    assert_eq!(client.call(&["CONFIG", "SET", "save", "1 2"]).await, ok());
    assert_eq!(client.call(&["SET", "a", "1"]).await, ok());
    // The seconds pass, but one change is not enough.
    sleep(Duration::from_millis(2100)).await;
    assert_eq!(changes(&mut client).await, 1);
    assert!(!dir.path().join("dump.rdb").exists());

    assert_eq!(client.call(&["SET", "b", "2"]).await, ok());
    wait_for_info(&mut client, "rdb_changes_since_last_save", "0").await;
    wait_for_info(&mut client, "rdb_bgsave_in_progress", "0").await;
    assert_eq!(saved_string(dir.path(), "b").as_deref(), Some("2"));
    assert_eq!(info_field(&mut client, "rdb_saves").await, "1");
    let Value::Integer(lastsave) = client.call(&["LASTSAVE"]).await else {
        panic!("LASTSAVE is not an integer");
    };
    assert!(lastsave > started, "{lastsave} {started}");

    // Without rules, no save starts.
    assert_eq!(client.call(&["CONFIG", "SET", "save", ""]).await, ok());
    assert_eq!(client.call(&["SET", "c", "3"]).await, ok());
    assert_eq!(client.call(&["SET", "d", "4"]).await, ok());
    sleep(Duration::from_millis(2100)).await;
    assert_eq!(changes(&mut client).await, 2);
    assert_eq!(info_field(&mut client, "rdb_saves").await, "1");
    client.finish().await;
}

/// With a `save` rule set, FLUSHALL saves the empty dataset, as Redis'
/// `flushAllDataAndResetRDB` does; without one it saves nothing.
#[tokio::test]
async fn flushall_saves_when_a_save_rule_is_set() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().to_owned());
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(client.call(&["FLUSHALL"]).await, ok());
    assert!(!dir.path().join("dump.rdb").exists());
    assert_eq!(changes(&mut client).await, 2);

    assert_eq!(
        client.call(&["CONFIG", "SET", "save", "3600 1"]).await,
        ok()
    );
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(client.call(&["SAVE"]).await, ok());
    assert_eq!(saved_string(dir.path(), "k").as_deref(), Some("v"));
    assert_eq!(client.call(&["SET", "k2", "v"]).await, ok());
    assert_eq!(client.call(&["FLUSHALL", "ASYNC"]).await, ok());
    assert_eq!(saved_string(dir.path(), "k"), None);
    assert_eq!(changes(&mut client).await, 0);
    client.finish().await;
}

/// A replica with a `save` rule saves when it applies its leader's
/// FLUSHALL, as Redis' replicas do.
#[tokio::test]
async fn a_replica_saves_on_its_leaders_flushall() {
    let dir = tempfile::tempdir().unwrap();
    let leader = common::start_server(None);
    let replica = common::start_server_in(Some(leader), dir.path().to_owned());
    let mut replica = Client::connect(replica).await;
    assert_eq!(
        replica.call(&["CONFIG", "SET", "save", "3600 1"]).await,
        ok()
    );
    let mut leader = Client::connect(leader).await;
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    // Written by the full sync, before the SET.
    std::fs::remove_file(dir.path().join("dump.rdb")).unwrap();
    assert_eq!(leader.call(&["FLUSHALL"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert!(dir.path().join("dump.rdb").exists());
    assert_eq!(saved_string(dir.path(), "k"), None);
    leader.finish().await;
    replica.finish().await;
}

/// A failed save stops SHUTDOWN, unless FORCE.
#[tokio::test]
async fn shutdown_stays_up_if_its_save_fails() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().join("missing"));
    let mut client = Client::connect(port).await;
    assert_eq!(
        client.call(&["SHUTDOWN", "SAVE"]).await,
        err(SHUTDOWN_FAILED)
    );
    assert_eq!(client.call(&["PING"]).await, simple("PONG"));
    assert_eq!(
        client.call(&["SHUTDOWN", "ABORT"]).await,
        err("ERR No shutdown in progress.")
    );
    shut_down(port, &["SAVE", "FORCE"]).await;
}

/// A SHUTDOWN that fails after fsyncing the AOF, as when its save fails,
/// counts the writes it fsynced, even with `appendfsync no`, so WAITAOF
/// sees them once the server goes on.
#[tokio::test]
async fn a_failed_shutdown_counts_the_aof_it_fsynced() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    let port = common::start_server_with(None, move |config| {
        let (aof, _) = redis_rs::AofWriter::setup(
            &path,
            "appendonlydir",
            "appendonly.aof",
            redis_rs::AppendFsync::No,
        )
        .unwrap();
        config.aof.set(Some(std::rc::Rc::new(aof)));
        config.dir = path.join("missing");
    });
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(
        client.call(&["WAITAOF", "1", "0", "100"]).await,
        array(vec![int(0), int(0)])
    );
    assert_eq!(
        client.call(&["SHUTDOWN", "SAVE", "NOW"]).await,
        err(SHUTDOWN_FAILED)
    );
    assert_eq!(
        client.call(&["WAITAOF", "1", "0", "100"]).await,
        array(vec![int(1), int(0)])
    );
    client.finish().await;
}

/// `shutdown-timeout` reads and changes as in Redis, within its range.
#[tokio::test]
async fn config_set_changes_the_shutdown_timeout() {
    let port = common::start_server_with(None, |_| {});
    let mut client = Client::connect(port).await;
    assert_eq!(
        client.call(&["CONFIG", "GET", "shutdown-timeout"]).await,
        array(vec![bulk("shutdown-timeout"), bulk("10")])
    );
    assert_eq!(
        client
            .call(&["CONFIG", "SET", "shutdown-timeout", "-1"])
            .await,
        err(
            "ERR CONFIG SET failed (possibly related to argument 'shutdown-timeout') - \
             argument must be between 0 and 2147483647 inclusive"
        )
    );
    assert_eq!(
        client
            .call(&["CONFIG", "SET", "shutdown-timeout", "0"])
            .await,
        ok()
    );
    assert_eq!(
        client.call(&["CONFIG", "GET", "shutdown-timeout"]).await,
        array(vec![bulk("shutdown-timeout"), bulk("0")])
    );
}

/// SHUTDOWN waits for a replica that lags, with writes paused, until the
/// shutdown timeout passes. SHUTDOWN ABORT ends the wait.
#[tokio::test]
async fn shutdown_waits_for_lagging_replicas() {
    let port = common::start_server_with(None, |config| {
        config.shutdown.set_timeout(Duration::from_secs(60));
    });
    let mut replica = fake_replica(port).await;
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    let mut shutdown = Client::connect(port).await;
    let id = client_id(&mut shutdown).await;
    shutdown.send(&["SHUTDOWN"]).await;
    until_blocked(&mut client, id).await;
    // The replica is asked to acknowledge.
    replica.read_until(b"GETACK").await;
    // Writes wait; reads do not.
    let mut writer = Client::connect(port).await;
    let writer_id = client_id(&mut writer).await;
    writer.send(&["SET", "k", "w"]).await;
    until_blocked(&mut client, writer_id).await;
    assert_eq!(client.call(&["GET", "k"]).await, bulk("v"));
    // A second SHUTDOWN joins the first.
    let mut second = Client::connect(port).await;
    let id = client_id(&mut second).await;
    second.send(&["SHUTDOWN", "NOSAVE"]).await;
    until_blocked(&mut client, id).await;
    // `CLIENT UNBLOCK` does not end the wait, as in Redis.
    assert_eq!(
        client.call(&["CLIENT", "UNBLOCK", &id.to_string()]).await,
        int(0)
    );
    assert!(writer.try_read().is_err());
    assert_eq!(client.call(&["SHUTDOWN", "ABORT"]).await, ok());
    assert_eq!(shutdown.reply().await, err(SHUTDOWN_FAILED));
    assert_eq!(second.reply().await, err(SHUTDOWN_FAILED));
    assert_eq!(writer.reply().await, ok());
    assert_eq!(
        client.call(&["SHUTDOWN", "ABORT"]).await,
        err("ERR No shutdown in progress.")
    );
    client.finish().await;
}

#[tokio::test]
async fn a_replica_waiting_to_shut_down_keeps_its_leaders_offset() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server_with(Some(leader_port), |config| {
        config.shutdown.set_timeout(Duration::from_secs(60));
    });
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    // So the replica that never acknowledges lags.
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    let offset = info_field(&mut leader, "master_repl_offset").await;
    wait_for_info(&mut replica, "master_repl_offset", &offset).await;
    let _downstream = fake_replica(replica_port).await;
    let mut shutdown = Client::connect(replica_port).await;
    let id = client_id(&mut shutdown).await;
    shutdown.send(&["SHUTDOWN"]).await;
    until_blocked(&mut replica, id).await;
    assert_eq!(replica.call(&["SHUTDOWN", "ABORT"]).await, ok());
    assert_eq!(shutdown.reply().await, err(SHUTDOWN_FAILED));
    // No `GETACK` of its own went into its stream, so a write reaches it
    // at the leader's offset.
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    let offset = info_field(&mut leader, "master_repl_offset").await;
    wait_for_info(&mut replica, "master_repl_offset", &offset).await;
    leader.finish().await;
}

#[tokio::test]
async fn shutdown_gives_up_on_lagging_replicas_after_its_timeout() {
    let port = common::start_server_with(None, |config| {
        config.shutdown.set_timeout(Duration::from_millis(500));
    });
    let _replica = fake_replica(port).await;
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    let start = Instant::now();
    shut_down(port, &[]).await;
    assert!(
        start.elapsed() >= Duration::from_millis(400),
        "{:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn shutdown_now_does_not_wait_for_replicas() {
    let port = common::start_server_with(None, |config| {
        config.shutdown.set_timeout(Duration::from_secs(60));
    });
    let _replica = fake_replica(port).await;
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    shut_down(port, &["NOW"]).await;
}

/// A replica that keeps up gets every write before its leader exits.
#[tokio::test]
async fn shutdown_lets_replicas_catch_up() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    wait_for_info(&mut leader, "connected_slaves", "1").await;
    let start = Instant::now();
    leader.send_many(&[&["SET", "k", "v"], &["SHUTDOWN"]]).await;
    let (read, _) = leader.read_to_close().await;
    // With I/O threads, the reply may still be queued when the server
    // exits, as Redis may not write it either.
    let read = String::from_utf8_lossy(&read);
    assert!(read == "+OK\r\n" || read.is_empty(), "{read}");
    assert!(start.elapsed() < Duration::from_secs(5));
    assert_eq!(replica.call(&["GET", "k"]).await, bulk("v"));
    replica.finish().await;
}

/// With the AOF on, its writes are on disk once SHUTDOWN closes the server.
#[tokio::test]
async fn shutdown_with_the_aof_on_keeps_every_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    let port = common::start_server_with(None, move |config| {
        let (aof, _) = redis_rs::AofWriter::setup(
            &path,
            "appendonlydir",
            "appendonly.aof",
            redis_rs::AppendFsync::EverySec,
        )
        .unwrap();
        config.aof.set(Some(std::rc::Rc::new(aof)));
    });
    let mut client = Client::connect(port).await;
    assert_eq!(info_field(&mut client, "aof_enabled").await, "1");
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    shut_down(port, &[]).await;
    let restarted = common::start_server_from_aof(dir.path().to_owned());
    let mut restarted = Client::connect(restarted).await;
    assert_eq!(restarted.call(&["GET", "k"]).await, bulk("v"));
    // As in Redis, the AOF's writes count as changes since the last save.
    assert_eq!(changes(&mut restarted).await, 1);
    restarted.finish().await;
}

/// A replica whose AOF is being started from its leader's snapshot has no
/// AOF that holds its dataset yet, so SHUTDOWN refuses, unless FORCE, as
/// Redis does while it writes the initial AOF.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn shutdown_refuses_while_the_aof_is_being_started() {
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let leader_port = common::start_server(None);
    let guard = hold.lock().unwrap();
    let replica_port = common::start_replica_with_aof_restart_held(
        leader_port,
        dir.path().to_owned(),
        Arc::clone(&hold),
    );
    let mut replica = Client::connect(replica_port).await;
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "1").await;
    assert_eq!(
        replica.call(&["SHUTDOWN", "NOW"]).await,
        err(SHUTDOWN_FAILED)
    );
    assert_eq!(replica.call(&["PING"]).await, simple("PONG"));
    let manifest = dir.path().join("appendonlydir/appendonly.aof.manifest");
    let before = std::fs::read(&manifest).unwrap();
    shut_down(replica_port, &["NOW", "FORCE"]).await;
    // The restart, stopped by the shutdown, names no files once let go.
    drop(guard);
    sleep(Duration::from_millis(300)).await;
    assert_eq!(std::fs::read(&manifest).unwrap(), before);
}

/// Nor once the start has failed, until one succeeds, as Redis keeps
/// refusing until its initial AOF rewrite is retried and works.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn shutdown_refuses_after_the_aof_failed_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let leader_port = common::start_server(None);
    let guard = hold.lock().unwrap();
    let replica_port = common::start_replica_with_aof_restart_held(
        leader_port,
        dir.path().to_owned(),
        Arc::clone(&hold),
    );
    let mut replica = Client::connect(replica_port).await;
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "1").await;
    // A file in the directory's place, so the restart cannot write its base
    // file there, whatever the test's privileges.
    let aof_dir = dir.path().join("appendonlydir");
    let moved = dir.path().join("moved");
    std::fs::rename(&aof_dir, &moved).unwrap();
    std::fs::write(&aof_dir, b"").unwrap();
    drop(guard);
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "0").await;
    assert_eq!(
        replica.call(&["SHUTDOWN", "NOW"]).await,
        err(SHUTDOWN_FAILED)
    );
    assert_eq!(replica.call(&["PING"]).await, simple("PONG"));
    std::fs::remove_file(&aof_dir).unwrap();
    std::fs::rename(&moved, &aof_dir).unwrap();
    shut_down(replica_port, &["NOW", "FORCE"]).await;
}
