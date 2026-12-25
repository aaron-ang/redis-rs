//! The keyspace expiry commands: `EXPIRE`, `PEXPIRE`, `EXPIREAT` and
//! `PEXPIREAT` with their options, `TTL`, `PTTL`, `EXPIRETIME`,
//! `PEXPIRETIME`, `PERSIST`, `TOUCH`, `UNLINK` and `RANDOMKEY`. As in
//! Redis, a relative time propagates as `PEXPIREAT`, a time that has
//! passed deletes the key and propagates as `DEL`, and a command that
//! changed nothing does not propagate. The expected frames are what Redis
//! 8.12 sent its replicas.

use crate::common;

use std::fs;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{array, bulk, encode, int, ok, simple, Client, Value};
use redis_rs::{AofReplayer, AofSink, AofWriter, AppendFsync, Databases};
use tempfile::tempdir;
use tokio::time::{sleep, Instant};

/// Connect to `leader_port` as a replica and return the connection once the
/// leader has accepted it.
async fn fake_replica(leader_port: u16) -> Client {
    let mut replica = Client::connect(leader_port).await;
    replica
        .send_many(&[
            &["PING"],
            &["REPLCONF", "listening-port", "1"],
            &["REPLCONF", "capa", "psync2"],
            &["PSYNC", "?", "-1"],
        ])
        .await;
    replica.read_until(b"FULLRESYNC").await;
    replica
}

/// The time `key` expires at, in Unix milliseconds, as `PEXPIRETIME` says.
async fn pexpiretime(c: &mut Client, key: &str) -> String {
    let Value::Integer(at) = c.call(&["PEXPIRETIME", key]).await else {
        panic!("PEXPIRETIME did not reply an integer");
    };
    assert!(at > 0, "{key} has no expiry: {at}");
    at.to_string()
}

/// Run the expiry commands, checking the replies, and return the frames
/// the leader should propagate for them, in order.
async fn run_writes(c: &mut Client) -> Vec<u8> {
    let mut expected = Vec::new();
    let mut frame = |parts: &[&str]| expected.extend(encode(parts));

    assert_eq!(c.call(&["SET", "k", "v"]).await, ok());
    frame(&["SET", "k", "v"]);
    assert_eq!(c.call(&["EXPIRE", "k", "100"]).await, int(1));
    frame(&["PEXPIREAT", "k", &pexpiretime(c, "k").await]);
    // Ruled out by its option, or with no key: nothing to send.
    assert_eq!(c.call(&["EXPIRE", "k", "1000", "NX"]).await, int(0));
    assert_eq!(c.call(&["PEXPIRE", "k", "1000000", "lt"]).await, int(0));
    assert_eq!(c.call(&["EXPIRE", "nokey", "10"]).await, int(0));
    // The options go along as sent.
    assert_eq!(c.call(&["PEXPIRE", "k", "200000", "gt"]).await, int(1));
    frame(&["PEXPIREAT", "k", &pexpiretime(c, "k").await, "gt"]);
    assert_eq!(c.call(&["EXPIREAT", "k", "4102444800"]).await, int(1));
    frame(&["PEXPIREAT", "k", "4102444800000"]);
    // A `PEXPIREAT` goes as received.
    assert_eq!(
        c.call(&["pexpireat", "k", "4102444800001", "XX"]).await,
        int(1)
    );
    frame(&["pexpireat", "k", "4102444800001", "XX"]);
    // Reads send nothing.
    let Value::Integer(ttl) = c.call(&["TTL", "k"]).await else {
        panic!("TTL did not reply an integer");
    };
    assert!(ttl > 0, "{ttl}");
    assert_eq!(c.call(&["TOUCH", "k", "nokey"]).await, int(1));
    // The leader test holds a key written before these.
    let picked = c.call(&["RANDOMKEY"]).await;
    assert!(picked == bulk("k") || picked == bulk("start"), "{picked:?}");
    assert_eq!(c.call(&["PERSIST", "k"]).await, int(1));
    frame(&["PERSIST", "k"]);
    assert_eq!(c.call(&["PERSIST", "k"]).await, int(0));
    assert_eq!(c.call(&["PERSIST", "nokey"]).await, int(0));
    // A time that has passed deletes the key.
    assert_eq!(c.call(&["EXPIRE", "k", "-1"]).await, int(1));
    frame(&["DEL", "k"]);
    assert_eq!(c.call(&["SET", "a", "v"]).await, ok());
    frame(&["SET", "a", "v"]);
    assert_eq!(c.call(&["PEXPIREAT", "a", "0", "LT"]).await, int(1));
    frame(&["DEL", "a"]);
    assert_eq!(c.call(&["SET", "u", "v"]).await, ok());
    frame(&["SET", "u", "v"]);
    assert_eq!(c.call(&["UNLINK", "u", "nokey"]).await, int(1));
    frame(&["UNLINK", "u", "nokey"]);
    assert_eq!(c.call(&["UNLINK", "u"]).await, int(0));
    assert_eq!(c.call(&["SET", "end", "1"]).await, ok());
    frame(&["SET", "end", "1"]);
    expected
}

#[tokio::test]
async fn expiry_writes_propagate_as_redis_sends_them() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut c = Client::connect(leader_port).await;

    // The first write marks the end of the snapshot in the stream.
    assert_eq!(c.call(&["SET", "start", "1"]).await, ok());
    replica.read_until(&encode(&["SET", "start", "1"])).await;
    let expected = run_writes(&mut c).await;
    replica.expect_raw(&expected).await;

    // Inside a transaction, wrapped in `MULTI` and `EXEC`.
    assert_eq!(c.call(&["SET", "m", "v"]).await, ok());
    assert_eq!(c.call(&["MULTI"]).await, ok());
    for command in [
        &["EXPIREAT", "m", "4102444800"][..],
        &["PEXPIRETIME", "m"],
        &["EXPIRE", "m", "0"],
        &["TTL", "m"],
    ] {
        assert_eq!(c.call(command).await, simple("QUEUED"));
    }
    assert_eq!(
        c.call(&["EXEC"]).await,
        array(vec![int(1), int(4_102_444_800_000), int(1), int(-2)])
    );
    let mut expected = encode(&["SET", "m", "v"]);
    for frame in [
        &["MULTI"][..],
        &["PEXPIREAT", "m", "4102444800000"],
        &["DEL", "m"],
        &["EXEC"],
    ] {
        expected.extend(encode(frame));
    }
    replica.expect_raw(&expected).await;
    c.finish().await;
}

/// Reads that find an expired key drop it, and send its `DEL`.
#[tokio::test]
async fn reads_of_an_expired_key_send_its_del() {
    let leader_port = common::start_server_without_active_expiry(None);
    let mut replica = fake_replica(leader_port).await;
    let mut c = Client::connect(leader_port).await;

    for key in ["t", "x", "r"] {
        assert_eq!(c.call(&["SET", key, "v", "PX", "50"]).await, ok());
    }
    assert_eq!(c.call(&["SET", "sync", "1"]).await, ok());
    replica.read_until(&encode(&["SET", "sync", "1"])).await;
    sleep(Duration::from_millis(100)).await;

    assert_eq!(c.call(&["TTL", "t"]).await, int(-2));
    assert_eq!(c.call(&["TOUCH", "x"]).await, int(0));
    // Only `r` is left, and it has expired.
    assert_eq!(c.call(&["RANDOMKEY"]).await, bulk("sync"));
    assert_eq!(c.call(&["DEL", "sync"]).await, int(1));
    assert_eq!(c.call(&["RANDOMKEY"]).await, Value::Null);
    let mut expected = Vec::new();
    for frame in [
        &["DEL", "t"][..],
        &["DEL", "x"],
        &["DEL", "sync"],
        &["DEL", "r"],
    ] {
        expected.extend(encode(frame));
    }
    // `RANDOMKEY` may or may not pick `r` before `sync`.
    let mut got = replica.read_exact(expected.len()).await;
    let r = encode(&["DEL", "r"]);
    if let Some(at) = got.windows(r.len()).position(|w| w == r) {
        let r_frame: Vec<u8> = got.drain(at..at + r.len()).collect();
        got.extend(r_frame);
    }
    assert_eq!(
        String::from_utf8_lossy(&got),
        String::from_utf8_lossy(&expected)
    );
    c.finish().await;
}

/// Collects what the server writes to its AOF.
#[derive(Clone, Default)]
struct SharedSink(Arc<Mutex<Vec<u8>>>);

impl Write for SharedSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl AofSink for SharedSink {
    fn sync_data(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn expiry_writes_reach_the_aof_as_redis_writes_them() {
    let sink = SharedSink::default();
    let port = common::start_server_with_aof({
        let sink = sink.clone();
        move || AofWriter::with_sink(sink, AppendFsync::Always)
    });
    let mut c = Client::connect(port).await;
    // As in Redis, the AOF selects the database before its first write.
    let mut expected = encode(&["SELECT", "0"]);
    expected.extend(run_writes(&mut c).await);

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let written = sink.0.lock().unwrap().clone();
        if written.len() >= expected.len() || Instant::now() > deadline {
            assert_eq!(
                String::from_utf8_lossy(&written),
                String::from_utf8_lossy(&expected)
            );
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    c.finish().await;
}

/// Replaying stores an expiry as the leader set it, even one that has
/// passed, and applies options and `PERSIST` and `UNLINK`.
#[test]
fn replay_applies_expiry_writes() {
    let tmp = tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    let incr = "appendonly.aof.1.incr.aof";
    let file: Vec<u8> = [
        &["SET", "past", "v"][..],
        &["PEXPIREAT", "past", "1"],
        &["SET", "kept", "v"],
        &["PEXPIREAT", "kept", "4102444800000"],
        &["PEXPIREAT", "kept", "4102444900000", "LT"],
        &["SET", "persisted", "v"],
        &["EXPIRE", "persisted", "100"],
        &["PERSIST", "persisted"],
        &["SET", "gone", "v"],
        &["UNLINK", "gone"],
    ]
    .iter()
    .flat_map(|parts| encode(parts))
    .collect();
    fs::write(aof_dir.join(incr), file).unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        format!("file {incr} seq 1 type i\n"),
    )
    .unwrap();
    let (_writer, commands) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    let dbs = std::rc::Rc::new(Databases::default());
    AofReplayer::new(std::rc::Rc::clone(&dbs))
        .replay(&commands)
        .unwrap();
    let store = dbs.db(0);
    assert_eq!(store.expiry(b"kept"), Some(Some(4_102_444_800_000)));
    assert_eq!(store.expiry(b"persisted"), Some(None));
    assert_eq!(store.expiry(b"gone"), None);
    // Kept until now, and dropped as expired once read.
    assert_eq!(store.db_size(), 3);
    assert_eq!(store.expiry(b"past"), None);
    assert_eq!(store.db_size(), 2);
}

async fn leader_and_replica() -> (Client, Client) {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    for attempt in 0.. {
        assert!(attempt < 100, "replica never finished its handshake");
        assert_eq!(leader.call(&["SET", "warmup", "1"]).await, ok());
        sleep(Duration::from_millis(20)).await;
        if replica.call(&["GET", "warmup"]).await != Value::Null {
            break;
        }
    }
    (leader, replica)
}

/// Poll the replica until `command` replies `expected`.
async fn wait_for(replica: &mut Client, command: &[&str], expected: &Value) {
    for _ in 0..100 {
        if &replica.call(command).await == expected {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("{command:?} never replied {expected:?}");
}

#[tokio::test]
async fn a_replica_applies_expiry_writes_and_refuses_them_from_clients() {
    let (mut leader, mut replica) = leader_and_replica().await;

    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(leader.call(&["EXPIREAT", "k", "4102444800"]).await, int(1));
    wait_for(&mut replica, &["EXPIRETIME", "k"], &int(4_102_444_800)).await;
    assert_eq!(leader.call(&["PERSIST", "k"]).await, int(1));
    wait_for(&mut replica, &["TTL", "k"], &int(-1)).await;
    assert_eq!(leader.call(&["EXPIRE", "k", "-1"]).await, int(1));
    wait_for(&mut replica, &["EXISTS", "k"], &int(0)).await;
    assert_eq!(leader.call(&["SET", "u", "v"]).await, ok());
    assert_eq!(leader.call(&["UNLINK", "u"]).await, int(1));
    wait_for(&mut replica, &["EXISTS", "u"], &int(0)).await;

    let readonly = Value::Error("READONLY You can't write against a read only replica.".into());
    assert_eq!(leader.call(&["SET", "w", "v"]).await, ok());
    wait_for(&mut replica, &["EXISTS", "w"], &int(1)).await;
    for command in [
        &["EXPIRE", "w", "10"][..],
        &["PEXPIRE", "w", "10"],
        &["EXPIREAT", "w", "10"],
        &["PEXPIREAT", "w", "10"],
        &["PERSIST", "w"],
        &["UNLINK", "w"],
    ] {
        assert_eq!(replica.call(command).await, readonly, "{command:?}");
    }
    assert_eq!(replica.call(&["TTL", "w"]).await, int(-1));
    assert_eq!(replica.call(&["TOUCH", "w"]).await, int(1));
    assert!(!replica.call(&["RANDOMKEY"]).await.is_error());
}

#[tokio::test]
async fn expiry_changes_break_a_watch() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut other = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "k", "v"]).await, ok());

    // Each watch is broken by the other client's write, but not by its
    // reads or by a `PERSIST` of a key without an expiry.
    for (write, broken) in [
        (&["TTL", "k"][..], false),
        (&["TOUCH", "k"], false),
        (&["PERSIST", "k"], false),
        (&["EXPIRE", "k", "100", "XX"], false),
        (&["EXPIRE", "k", "100"], true),
        (&["EXPIRE", "k", "100"], true),
        (&["PERSIST", "k"], true),
        (&["EXPIRE", "k", "-1"], true),
    ] {
        assert_eq!(c.call(&["WATCH", "k"]).await, ok());
        other.call(write).await;
        assert_eq!(c.call(&["MULTI"]).await, ok());
        assert_eq!(c.call(&["PING"]).await, simple("QUEUED"));
        let expected = if broken {
            Value::NullArray
        } else {
            array(vec![simple("PONG")])
        };
        assert_eq!(c.call(&["EXEC"]).await, expected, "{write:?}");
    }
}

/// As Redis' `commandTimeSnapshot`, a transaction runs at one time, the
/// time its `EXEC` began: relative expiry times all count from it, and a
/// key live when the transaction began stays live to its end.
#[tokio::test]
async fn a_transaction_runs_at_one_time() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    // Keys for the filler to list, so the transaction takes a few
    // milliseconds.
    let fill: Vec<String> = (0..2000).map(|i| format!("fill{i}")).collect();
    let sets: Vec<Vec<&str>> = fill.iter().map(|key| vec!["SET", key, "v"]).collect();
    let sets: Vec<&[&str]> = sets.iter().map(Vec::as_slice).collect();
    c.send_many(&sets).await;
    c.replies(sets.len()).await;

    let filler = 100;
    let mut commands: Vec<&[&str]> = vec![
        &["MULTI"],
        &["SET", "a", "v", "PX", "1"],
        &["SET", "t", "v", "PX", "100000"],
    ];
    commands.extend(std::iter::repeat_n(&["KEYS", "*"][..], filler));
    commands.extend([
        &["GET", "a"][..],
        &["PTTL", "t"],
        &["PEXPIRE", "t", "50000"],
        &["PTTL", "t"],
        &["EXEC"],
    ]);
    c.send_many(&commands).await;
    let replies = c.replies(commands.len()).await;
    let Value::Array(results) = replies.last().unwrap() else {
        panic!("EXEC did not reply an array: {:?}", replies.last());
    };
    assert_eq!(results.len(), filler + 6);
    assert_eq!(
        results[filler + 2..],
        [bulk("v"), int(100_000), int(1), int(50_000)]
    );

    sleep(Duration::from_millis(5)).await;
    assert_eq!(c.call(&["GET", "a"]).await, Value::Null);
}
