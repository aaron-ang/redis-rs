//! `RENAME`, `RENAMENX`, `COPY`, `SCAN` and `OBJECT`, as Redis 8.12
//! replies to them.

use crate::common;

use std::collections::HashSet;
use std::fs;
use std::time::Duration;

use common::{array, bulk, encode, err, int, ok, simple, Client, Value};
use tokio::time::sleep;

#[tokio::test]
async fn rename_and_renamenx_move_a_key() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["RENAME", "nokey", "a"]).await,
        err("ERR no such key")
    );
    assert_eq!(
        c.call(&["RENAMENX", "nokey", "a"]).await,
        err("ERR no such key")
    );
    assert_eq!(c.call(&["SET", "a", "1"]).await, ok());
    assert_eq!(c.call(&["RENAME", "a", "a"]).await, ok());
    assert_eq!(c.call(&["RENAMENX", "a", "a"]).await, int(0));
    assert_eq!(c.call(&["RENAME", "a", "b"]).await, ok());
    assert_eq!(c.call(&["GET", "a"]).await, Value::Null);
    assert_eq!(c.call(&["GET", "b"]).await, bulk("1"));

    // RENAME replaces whatever the destination held, of any type.
    assert_eq!(c.call(&["RPUSH", "l", "x"]).await, int(1));
    assert_eq!(c.call(&["RENAME", "b", "l"]).await, ok());
    assert_eq!(c.call(&["GET", "l"]).await, bulk("1"));
    assert_eq!(c.call(&["SET", "b", "2"]).await, ok());
    assert_eq!(c.call(&["RENAMENX", "b", "l"]).await, int(0));
    assert_eq!(c.call(&["RENAMENX", "b", "c"]).await, int(1));
    assert_eq!(c.call(&["KEYS", "*"]).await.sorted(), keys(&["c", "l"]));
    assert_eq!(
        c.call(&["RENAME", "c"]).await,
        err("ERR wrong number of arguments for 'rename' command")
    );
    c.finish().await;
}

/// `COPY ... DB` writes to another database, with the expiry, waking a
/// reader blocked there and touching its watchers, and the same key name
/// is no conflict across databases.
#[tokio::test]
async fn copy_reaches_another_database() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "s", "v", "PX", "100000"]).await, ok());
    assert_eq!(c.call(&["COPY", "s", "s", "DB", "1"]).await, int(1));
    assert_eq!(c.call(&["COPY", "s", "s", "DB", "1"]).await, int(0));
    assert_eq!(
        c.call(&["COPY", "s", "s", "DB", "1", "REPLACE"]).await,
        int(1)
    );
    assert_eq!(
        c.call(&["COPY", "s", "s", "DB", "0"]).await,
        err("ERR source and destination objects are the same")
    );

    let mut other = Client::connect(port).await;
    assert_eq!(other.call(&["SELECT", "1"]).await, ok());
    assert_eq!(other.call(&["GET", "s"]).await, bulk("v"));
    let Value::Integer(ttl) = other.call(&["PTTL", "s"]).await else {
        panic!("PTTL gave no integer");
    };
    assert!(ttl > 0 && ttl <= 100_000, "{ttl}");
    // Copied back from database 1 under a new name.
    assert_eq!(other.call(&["COPY", "s", "t", "DB", "0"]).await, int(1));
    assert_eq!(c.call(&["GET", "t"]).await, bulk("v"));

    // A watcher in database 1 sees the copy, as `EXEC` fails.
    assert_eq!(other.call(&["WATCH", "w"]).await, ok());
    assert_eq!(other.call(&["MULTI"]).await, ok());
    assert_eq!(other.call(&["GET", "w"]).await, simple("QUEUED"));
    assert_eq!(c.call(&["COPY", "s", "w", "DB", "1"]).await, int(1));
    assert_eq!(other.call(&["EXEC"]).await, Value::NullArray);

    // A reader blocked in database 1 is served by a list copied there.
    let other_id = other.id().await;
    other.send(&["BLPOP", "l", "0"]).await;
    assert_eq!(c.call(&["RPUSH", "l", "a"]).await, int(1));
    c.wait_until_blocked(other_id).await;
    assert_eq!(c.call(&["COPY", "l", "l", "DB", "1"]).await, int(1));
    assert_eq!(other.reply().await, array(vec![bulk("l"), bulk("a")]));
    assert_eq!(c.call(&["LLEN", "l"]).await, int(1));
    c.finish().await;
}

#[tokio::test]
async fn copy_duplicates_a_key() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["COPY", "nokey", "a"]).await, int(0));
    assert_eq!(c.call(&["RPUSH", "l", "a", "b"]).await, int(2));
    assert_eq!(
        c.call(&["COPY", "l", "l"]).await,
        err("ERR source and destination objects are the same")
    );
    assert_eq!(c.call(&["COPY", "l", "m"]).await, int(1));
    assert_eq!(c.call(&["COPY", "l", "m"]).await, int(0));
    // The copy is its own value.
    assert_eq!(c.call(&["RPUSH", "m", "c"]).await, int(3));
    assert_eq!(c.call(&["LLEN", "l"]).await, int(2));
    assert_eq!(c.call(&["SET", "s", "v"]).await, ok());
    assert_eq!(c.call(&["COPY", "s", "m", "replace"]).await, int(1));
    assert_eq!(c.call(&["GET", "m"]).await, bulk("v"));
    assert_eq!(
        c.call(&["COPY", "s", "n", "DB", "0", "REPLACE"]).await,
        int(1)
    );
    assert_eq!(
        c.call(&["COPY", "s", "n", "foo"]).await,
        err("ERR syntax error")
    );
    assert_eq!(
        c.call(&["COPY", "s", "n", "db", "x"]).await,
        err("ERR value is not an integer or out of range")
    );
    assert_eq!(
        c.call(&["COPY", "s", "n", "db", "16"]).await,
        err("ERR DB index is out of range")
    );
    // Each index is checked as it is read, before the options after it.
    assert_eq!(
        c.call(&["COPY", "s", "n", "db", "16", "bogus"]).await,
        err("ERR DB index is out of range")
    );
    c.finish().await;
}

#[tokio::test]
async fn rename_and_copy_keep_the_ttl() {
    let mut c = Client::connect(common::start_server(None)).await;
    // A distant expiry, so no pause of the test can end it.
    let at = "4102444800000";
    assert_eq!(c.call(&["SET", "a", "1", "PXAT", at]).await, ok());
    assert_eq!(c.call(&["COPY", "a", "b"]).await, int(1));
    assert_eq!(c.call(&["RENAME", "a", "c"]).await, ok());
    // A key without a TTL renamed onto one with a TTL loses it.
    assert_eq!(c.call(&["SET", "d", "1"]).await, ok());
    assert_eq!(c.call(&["SET", "e", "1", "PXAT", at]).await, ok());
    assert_eq!(c.call(&["RENAME", "d", "e"]).await, ok());
    let at = int(at.parse().unwrap());
    assert_eq!(c.call(&["PEXPIRETIME", "b"]).await, at);
    assert_eq!(c.call(&["PEXPIRETIME", "c"]).await, at);
    assert_eq!(c.call(&["PTTL", "e"]).await, int(-1));

    // An expired key is no source, and no destination in the way.
    assert_eq!(c.call(&["SET", "f", "1", "PX", "1"]).await, ok());
    assert_eq!(c.call(&["SET", "g", "1", "PX", "1"]).await, ok());
    sleep(Duration::from_millis(10)).await;
    assert_eq!(c.call(&["RENAME", "f", "h"]).await, err("ERR no such key"));
    assert_eq!(c.call(&["COPY", "f", "h"]).await, int(0));
    assert_eq!(c.call(&["RENAMENX", "e", "g"]).await, int(1));
    assert_eq!(c.call(&["COPY", "g", "f"]).await, int(1));

    // The expiry a key takes along still ends it. Long enough that the
    // copy and rename run first, and checked only after the wait.
    assert_eq!(c.call(&["SET", "x", "1", "PX", "1000"]).await, ok());
    assert_eq!(c.call(&["COPY", "x", "z"]).await, int(1));
    assert_eq!(c.call(&["RENAME", "x", "y"]).await, ok());
    sleep(Duration::from_millis(1200)).await;
    assert_eq!(c.call(&["EXISTS", "y", "z"]).await, int(0));
    c.finish().await;
}

#[tokio::test]
async fn a_key_moved_or_copied_onto_a_watched_one_aborts_exec() {
    let port = common::start_server(None);
    let mut a = Client::connect(port).await;
    let mut b = Client::connect(port).await;
    for (command, watched) in [
        (&["RENAME", "src", "dst"][..], "src"),
        (&["RENAME", "src", "dst"], "dst"),
        (&["RENAMENX", "src", "dst"], "src"),
        (&["COPY", "src", "dst"], "dst"),
    ] {
        b.call(&["DEL", "src", "dst"]).await;
        assert_eq!(b.call(&["SET", "src", "v"]).await, ok());
        assert_eq!(a.call(&["WATCH", watched]).await, ok());
        assert_eq!(a.call(&["MULTI"]).await, ok());
        assert_eq!(a.call(&["SET", "x", "1"]).await, simple("QUEUED"));
        assert_ne!(b.call(command).await, int(0), "{command:?}");
        assert_eq!(a.call(&["EXEC"]).await, Value::NullArray, "{command:?}");
    }

    // A COPY that copies nothing leaves the watch alone.
    assert_eq!(b.call(&["SET", "dst", "v"]).await, ok());
    assert_eq!(a.call(&["WATCH", "src", "dst"]).await, ok());
    assert_eq!(a.call(&["MULTI"]).await, ok());
    assert_eq!(a.call(&["SET", "x", "1"]).await, simple("QUEUED"));
    assert_eq!(b.call(&["COPY", "src", "dst"]).await, int(0));
    assert_eq!(a.call(&["EXEC"]).await, array(vec![ok()]));
    a.finish().await;
    b.finish().await;
}

#[tokio::test]
async fn rename_and_copy_work_inside_multi() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["MULTI"]).await, ok());
    for command in [
        &["SET", "a", "1"][..],
        &["COPY", "a", "b"],
        &["RENAME", "a", "c"],
        &["RENAMENX", "b", "c"],
        &["RENAME", "a", "d"],
    ] {
        assert_eq!(c.call(command).await, simple("QUEUED"));
    }
    assert_eq!(
        c.call(&["EXEC"]).await,
        array(vec![ok(), int(1), ok(), int(0), err("ERR no such key")])
    );
    assert_eq!(c.call(&["KEYS", "*"]).await.sorted(), keys(&["b", "c"]));
    c.finish().await;
}

#[tokio::test]
async fn a_list_moved_or_copied_serves_a_blocked_blpop() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for command in [&["RENAME", "src", "dst"][..], &["COPY", "src", "dst"]] {
        let mut blocked = Client::connect(port).await;
        let id = blocked.id().await;
        blocked.send(&["BLPOP", "dst", "0"]).await;
        assert_eq!(c.call(&["RPUSH", "src", "a", "b"]).await, int(2));
        c.wait_until_blocked(id).await;
        assert_ne!(c.call(command).await, int(0));
        assert_eq!(blocked.reply().await, array(vec![bulk("dst"), bulk("a")]));
        assert_eq!(
            c.call(&["LRANGE", "dst", "0", "-1"]).await,
            array(vec![bulk("b")])
        );
        c.call(&["DEL", "src", "dst"]).await;
    }
    c.finish().await;
}

#[tokio::test]
async fn a_stream_moved_or_copied_serves_a_blocked_xread() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for command in [&["RENAME", "src", "dst"][..], &["COPY", "src", "dst"]] {
        let mut blocked = Client::connect(port).await;
        let id = blocked.id().await;
        blocked
            .send(&["XREAD", "BLOCK", "0", "STREAMS", "dst", "$"])
            .await;
        assert_eq!(c.call(&["XADD", "src", "1-1", "f", "v"]).await, bulk("1-1"));
        c.wait_until_blocked(id).await;
        assert_ne!(c.call(command).await, int(0));
        let entry = array(vec![bulk("1-1"), array(vec![bulk("f"), bulk("v")])]);
        assert_eq!(
            blocked.reply().await,
            array(vec![array(vec![bulk("dst"), array(vec![entry])])])
        );
        c.call(&["DEL", "src", "dst"]).await;
    }
    c.finish().await;
}

/// A stream renamed or copied keeps its IDMP IIDs, which still expire.
/// The expiry seen here is the one an `XADD` applies; the store's tests
/// show the moved and copied streams are visited by the IDMP cron too.
#[tokio::test]
async fn a_stream_moved_or_copied_keeps_and_expires_its_iids() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["XADD", "src", "1-1", "f", "v"]).await, bulk("1-1"));
    assert_eq!(
        c.call(&["XCFGSET", "src", "IDMP-DURATION", "1"]).await,
        ok()
    );
    let add = |key: &'static str| ["XADD", key, "IDMP", "p", "i", "*", "f", "v"];
    let Value::Bulk(id) = c.call(&add("src")).await else {
        panic!("XADD gave no ID");
    };
    assert_eq!(c.call(&["COPY", "src", "cp"]).await, int(1));
    assert_eq!(c.call(&["RENAME", "src", "mv"]).await, ok());
    for key in ["cp", "mv"] {
        assert_eq!(c.call(&add(key)).await, bulk(&id), "{key}");
    }
    sleep(Duration::from_millis(2500)).await;
    for key in ["cp", "mv"] {
        assert_ne!(c.call(&add(key)).await, bulk(&id), "{key}");
    }
    c.finish().await;
}

#[tokio::test]
async fn a_replica_rejects_rename_and_copy() {
    let leader_port = common::start_server(None);
    let mut replica = Client::connect(common::start_server(Some(leader_port))).await;
    let readonly = err("READONLY You can't write against a read only replica.");
    for command in [
        &["RENAME", "a", "b"][..],
        &["RENAMENX", "a", "b"],
        &["COPY", "a", "b"],
    ] {
        assert_eq!(replica.call(command).await, readonly, "{command:?}");
    }
    assert_eq!(replica.call(&["MULTI"]).await, ok());
    assert_eq!(replica.call(&["COPY", "a", "b"]).await, readonly);
    assert_eq!(
        replica.call(&["EXEC"]).await,
        err("EXECABORT Transaction discarded because of previous errors.")
    );
    replica.finish().await;
}

/// The writes, checking the replies, and the frames that should reach
/// replicas and the AOF for them: only those that changed a key.
async fn run_writes(c: &mut Client) -> Vec<u8> {
    let commands: &[(&[&str], Value)] = &[
        (&["SET", "a", "1"], ok()),
        (&["RPUSH", "l", "x"], int(1)),
        (&["RENAME", "nokey", "b"], err("ERR no such key")),
        (&["RENAME", "a", "a"], ok()),
        (&["RENAMENX", "a", "a"], int(0)),
        (&["RENAMENX", "a", "l"], int(0)),
        (&["COPY", "nokey", "b"], int(0)),
        (&["COPY", "a", "l"], int(0)),
        (&["COPY", "a", "b"], int(1)),
        (&["COPY", "a", "l", "REPLACE"], int(1)),
        (&["RENAME", "a", "c"], ok()),
        (&["RENAMENX", "c", "d"], int(1)),
        (&["COPY", "b", "b", "DB", "1"], int(1)),
        (&["COPY", "b", "b", "DB", "1"], int(0)),
        (&["SELECT", "1"], ok()),
        (&["COPY", "b", "e", "DB", "0"], int(1)),
        (&["SELECT", "0"], ok()),
        (&["SET", "end", "1"], ok()),
    ];
    for (command, reply) in commands {
        assert_eq!(&c.call(command).await, reply, "{command:?}");
    }
    let mut expected = Vec::new();
    for frame in [
        &["SET", "a", "1"][..],
        &["RPUSH", "l", "x"],
        &["COPY", "a", "b"],
        &["COPY", "a", "l", "REPLACE"],
        &["RENAME", "a", "c"],
        &["RENAMENX", "c", "d"],
        &["COPY", "b", "b", "DB", "1"],
        // Each write goes after a `SELECT` of the database it ran in.
        &["SELECT", "1"],
        &["COPY", "b", "e", "DB", "0"],
        &["SELECT", "0"],
        &["SET", "end", "1"],
    ] {
        expected.extend(encode(frame));
    }
    expected
}

/// The final keys of [`run_writes`].
async fn check_written(c: &mut Client) {
    assert_eq!(
        c.call(&["KEYS", "*"]).await.sorted(),
        keys(&["b", "d", "e", "end", "l"])
    );
    for key in ["b", "d", "e", "l"] {
        assert_eq!(c.call(&["GET", key]).await, bulk("1"), "{key}");
    }
    assert_eq!(c.call(&["SELECT", "1"]).await, ok());
    assert_eq!(c.call(&["KEYS", "*"]).await, keys(&["b"]));
    assert_eq!(c.call(&["GET", "b"]).await, bulk("1"));
    assert_eq!(c.call(&["SELECT", "0"]).await, ok());
}

/// Poll a replica until it reports its link to the leader up, which it
/// does once it has synced.
async fn wait_for_link_up(replica: &mut Client) {
    for _ in 0..250 {
        let Value::Bulk(info) = replica.call(&["INFO", "replication"]).await else {
            panic!("INFO is not a bulk string");
        };
        if info.lines().any(|line| line == "master_link_status:up") {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("the replica never synced");
}

#[tokio::test]
async fn rename_and_copy_reach_replicas_only_when_they_change_a_key() {
    let leader_port = common::start_server(None);
    let mut fake = Client::connect(leader_port).await;
    fake.send_many(&[
        &["PING"],
        &["REPLCONF", "listening-port", "1"],
        &["REPLCONF", "capa", "psync2"],
        &["PSYNC", "?", "-1"],
    ])
    .await;
    fake.read_until(b"FULLRESYNC").await;
    let mut replica = Client::connect(common::start_server(Some(leader_port))).await;
    // Synced first, so the writes reach it in the stream, not a snapshot.
    wait_for_link_up(&mut replica).await;
    let mut c = Client::connect(leader_port).await;
    // The first write marks the end of the snapshot in the stream.
    assert_eq!(c.call(&["SET", "sync", "1"]).await, ok());
    fake.read_until(&encode(&["SET", "sync", "1"])).await;
    assert_eq!(c.call(&["DEL", "sync"]).await, int(1));
    fake.read_until(&encode(&["DEL", "sync"])).await;

    let expected = run_writes(&mut c).await;
    fake.expect_raw(&expected).await;
    for _ in 0..100 {
        if replica.call(&["GET", "end"]).await != Value::Null {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    check_written(&mut replica).await;
    c.finish().await;
}

#[tokio::test]
async fn rename_and_copy_replay_from_the_aof() {
    let mut c = Client::connect(common::start_server(None)).await;
    let frames = run_writes(&mut c).await;
    c.finish().await;

    let dir = tempfile::tempdir().unwrap();
    let aof_dir = dir.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    fs::write(aof_dir.join("appendonly.aof.1.incr.aof"), frames).unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        "file appendonly.aof.1.incr.aof seq 1 type i\n",
    )
    .unwrap();
    let mut restored = Client::connect(common::start_server_from_aof(dir.path().to_owned())).await;
    check_written(&mut restored).await;
    restored.finish().await;
}

#[tokio::test]
async fn scan_replies_and_errors() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["SCAN", "0"]).await,
        array(vec![bulk("0"), array(vec![])])
    );
    for (args, error) in [
        (&["-1"][..], "ERR invalid cursor"),
        (&["abc"], "ERR invalid cursor"),
        (&["18446744073709551616"], "ERR invalid cursor"),
        (&["0", "COUNT", "0"], "ERR syntax error"),
        (&["0", "COUNT"], "ERR syntax error"),
        (
            &["0", "COUNT", "x"],
            "ERR value is not an integer or out of range",
        ),
        (&["0", "FOO", "1"], "ERR syntax error"),
        (
            &["0", "NOVALUES"],
            "ERR NOVALUES option can only be used in HSCAN",
        ),
    ] {
        let mut command = vec!["SCAN"];
        command.extend(args);
        assert_eq!(c.call(&command).await, err(error), "{args:?}");
    }
    // As C's `strtoull`, which Redis falls back to.
    for cursor in ["+0", " 0", "-0"] {
        assert_eq!(
            c.call(&["SCAN", cursor]).await,
            array(vec![bulk("0"), array(vec![])]),
            "{cursor:?}"
        );
    }
    // A cursor ends at a NUL, as the C string Redis parses does, but a
    // count is read whole.
    assert_eq!(
        c.call(&["SCAN", "0\0extra"]).await,
        array(vec![bulk("0"), array(vec![])])
    );
    assert_eq!(c.call(&["SCAN", "\0"]).await, err("ERR invalid cursor"));
    let not_an_integer = err("ERR value is not an integer or out of range");
    assert_eq!(
        c.call(&["SCAN", "0", "COUNT", "5\0x"]).await,
        not_an_integer
    );
    // A count that is not even UTF-8.
    c.raw_write(b"*4\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nCOUNT\r\n$1\r\n\xff\r\n")
        .await;
    assert_eq!(c.reply().await, not_an_integer);

    assert_eq!(c.call(&["SET", "s1", "v"]).await, ok());
    assert_eq!(c.call(&["SET", "s2", "v", "PX", "1"]).await, ok());
    assert_eq!(c.call(&["RPUSH", "l1", "v"]).await, int(1));
    assert_eq!(c.call(&["ZADD", "z1", "1", "m"]).await, int(1));
    assert_eq!(c.call(&["XADD", "x1", "1-1", "f", "v"]).await, bulk("1-1"));
    sleep(Duration::from_millis(10)).await;
    let scan = |options: &'static [&'static str]| {
        let mut command = vec!["SCAN", "0", "COUNT", "100"];
        command.extend(options);
        command
    };
    for (options, expected) in [
        (&[][..], &["l1", "s1", "x1", "z1"][..]),
        (&["MATCH", "*1"], &["l1", "s1", "x1", "z1"]),
        (&["MATCH", "s*"], &["s1"]),
        (&["TYPE", "STRING"], &["s1"]),
        // A type ends at a NUL, as Redis compares it as a C string.
        (&["TYPE", "string\0extra"], &["s1"]),
        (&["TYPE", "list"], &["l1"]),
        (&["TYPE", "zset"], &["z1"]),
        (&["TYPE", "stream"], &["x1"]),
        (&["TYPE", "hash"], &[]),
        (&["TYPE", "foo"], &[]),
        (&["MATCH", "x*", "TYPE", "list"], &[]),
    ] {
        let Value::Array(reply) = c.call(&scan(options)).await else {
            panic!("SCAN gave no array");
        };
        assert_eq!(reply[0], bulk("0"), "{options:?}");
        assert_eq!(reply[1].clone().sorted(), keys(expected), "{options:?}");
    }
    c.finish().await;
}

/// Every key there for the whole scan is returned once, whatever is added
/// or removed meanwhile, as the keyspace grows and shrinks.
#[tokio::test]
async fn scan_returns_every_key_kept_while_others_come_and_go() {
    let mut c = Client::connect(common::start_server(None)).await;
    // Deleting every `gone` key takes the keyspace well below the size at
    // which its shards merge, and the new keys then grow it past where it
    // started, so shards split again.
    let kept: Vec<String> = (0..500).map(|i| format!("kept:{i}")).collect();
    for key in &kept {
        c.send(&["SET", key, "v"]).await;
    }
    c.replies(kept.len()).await;
    for i in 0..4400 {
        c.send(&["SET", &format!("gone:{i}"), "v"]).await;
    }
    c.replies(4400).await;

    let mut seen = Vec::new();
    let mut cursor = "0".to_owned();
    let mut round = 0;
    loop {
        let Value::Array(reply) = c.call(&["SCAN", &cursor, "COUNT", "20"]).await else {
            panic!("SCAN gave no array");
        };
        let [Value::Bulk(next), Value::Array(found)] = &reply[..] else {
            panic!("unexpected SCAN reply {reply:?}");
        };
        seen.extend(found.iter().map(|key| match key {
            Value::Bulk(key) => key.clone(),
            other => panic!("unexpected key {other:?}"),
        }));
        // Shrink the keyspace, then grow it past where it started.
        let batch = if round < 40 {
            (0..110)
                .map(|i| format!("gone:{}", round * 110 + i))
                .collect::<Vec<_>>()
        } else if round < 80 {
            (0..150).map(|i| format!("new:{round}:{i}")).collect()
        } else {
            Vec::new()
        };
        for key in &batch {
            if round < 40 {
                c.send(&["DEL", key]).await;
            } else {
                c.send(&["SET", key, "v"]).await;
            }
        }
        c.replies(batch.len()).await;
        round += 1;
        cursor.clone_from(next);
        if cursor == "0" {
            break;
        }
    }
    // Still running once the keyspace has shrunk and grown again.
    assert!(round > 80, "the scan ended before the keyspace changed");
    let unique: HashSet<&String> = seen.iter().collect();
    for key in &kept {
        assert!(unique.contains(key), "{key} was never returned");
    }
    let repeated = seen.len() - unique.len();
    assert_eq!(repeated, 0, "{repeated} keys were returned twice");
    c.finish().await;
}

#[tokio::test]
async fn object_replies_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["SET", "i", "12345"]).await, ok());
    assert_eq!(c.call(&["SET", "s", "hello"]).await, ok());
    assert_eq!(c.call(&["SET", "r", &"x".repeat(45)]).await, ok());
    assert_eq!(c.call(&["RPUSH", "l", "a"]).await, int(1));
    assert_eq!(c.call(&["ZADD", "z", "1", "a"]).await, int(1));
    assert_eq!(c.call(&["XADD", "x", "1-1", "f", "v"]).await, bulk("1-1"));
    for (key, encoding) in [
        ("i", "int"),
        ("s", "embstr"),
        ("r", "raw"),
        ("l", "listpack"),
        ("z", "listpack"),
        ("x", "stream"),
    ] {
        assert_eq!(c.call(&["OBJECT", "ENCODING", key]).await, bulk(encoding));
    }
    // Past a listpack's limits, as Redis converts.
    let long = "m".repeat(65);
    assert_eq!(c.call(&["ZADD", "z", "2", &long]).await, int(1));
    assert_eq!(c.call(&["OBJECT", "ENCODING", "z"]).await, bulk("btree"));
    assert_eq!(c.call(&["RPUSH", "l", &"x".repeat(9000)]).await, int(2));
    assert_eq!(
        c.call(&["OBJECT", "ENCODING", "l"]).await,
        bulk("quicklist")
    );
    assert_eq!(c.call(&["OBJECT", "encoding", "nokey"]).await, Value::Null);
    assert_eq!(c.call(&["OBJECT", "REFCOUNT", "i"]).await, int(1));
    assert_eq!(c.call(&["OBJECT", "REFCOUNT", "nokey"]).await, Value::Null);
    // The LRU clock may tick between the two; the store's tests check the
    // exact idle time with a clock they set.
    assert!(matches!(
        c.call(&["OBJECT", "IDLETIME", "s"]).await,
        Value::Integer(idle) if idle >= 0
    ));
    assert_eq!(c.call(&["OBJECT", "IDLETIME", "nokey"]).await, Value::Null);
    assert_eq!(c.call(&["OBJECT", "FREQ", "nokey"]).await, Value::Null);
    assert!(matches!(
        c.call(&["OBJECT", "FREQ", "s"]).await,
        Value::Error(e) if e.starts_with("ERR An LFU maxmemory policy is not selected")
    ));
    assert_eq!(
        c.call(&["OBJECT", "FOO", "s"]).await,
        err("ERR unknown subcommand 'FOO'. Try OBJECT HELP.")
    );
    assert_eq!(
        c.call(&["OBJECT", "ENCODING"]).await,
        err("ERR wrong number of arguments for 'object|encoding' command")
    );
    let Value::Array(help) = c.call(&["OBJECT", "HELP"]).await else {
        panic!("OBJECT HELP gave no array");
    };
    assert_eq!(help.len(), 15);
    assert_eq!(help[14], simple("    Print this help."));

    // A raw string stays raw when renamed, as in Redis, however short it
    // would now fit.
    assert_eq!(c.call(&["RENAME", "r", "a"]).await, ok());
    assert_eq!(c.call(&["OBJECT", "ENCODING", "a"]).await, bulk("raw"));
    c.finish().await;
}

/// The keys, as `KEYS` or `SCAN` reply with them once sorted.
fn keys(keys: &[&str]) -> Value {
    array(keys.iter().map(|key| bulk(key)).collect())
}

trait ValueExt {
    fn sorted(self) -> Value;
}

impl ValueExt for Value {
    /// The array with its items sorted.
    fn sorted(self) -> Value {
        match self {
            Value::Array(mut items) => {
                items.sort_by_key(|item| format!("{item:?}"));
                Value::Array(items)
            }
            other => other,
        }
    }
}
