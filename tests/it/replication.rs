use crate::common;

use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{array, bulk, encode, int, ok, proxy, simple, Client, Value};
use redis_rs::{AofSink, AofWriter, AppendFsync, ProtectedAction, ReplicationHub};
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::{Notify, Semaphore};
use tokio::time::{sleep, timeout, Instant};

const RDB: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/redis-8.12-all-types.rdb"
));

/// How many times the `wait_for_*` helpers poll, `POLL_INTERVAL` apart,
/// before they give up: long enough to ride out the stalls of a heavily
/// loaded machine, since they return as soon as the state is reached.
const POLLS: usize = 500;
const POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Poll the replica until `key` has a value, so tests do not race the
/// replication stream.
async fn wait_for_key(replica: &mut Client, key: &str) -> Value {
    for _ in 0..POLLS {
        let reply = replica.call(&["GET", key]).await;
        if reply != Value::Null {
            return reply;
        }
        sleep(POLL_INTERVAL).await;
    }
    panic!("{key} never reached the replica");
}

/// Accept the replica's connection to a fake leader on `leader` and send,
/// in one write, a full resync at offset 100 with the fixture snapshot,
/// then `stream` and a `GETACK`. Return the connection once the replica
/// has acknowledged everything in `stream`.
async fn full_resync(leader: &TcpListener, stream: &[u8]) -> Client {
    let mut conn = Client::from(leader.accept().await.unwrap().0);
    // With the newlines a Redis leader sends to keep the link alive while
    // it prepares the snapshot.
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n\n+FULLRESYNC 0123 100\r\n\n\n".to_vec();
    burst.extend(format!("${}\r\n", RDB.len()).as_bytes());
    burst.extend(RDB);
    burst.extend(stream);
    burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.raw_write(&burst).await;

    // Unprompted ACKs may arrive around it, with other offsets.
    let offset = (100 + stream.len()).to_string();
    conn.read_until(&common::ack(&offset)).await;
    conn
}

/// A leader that sends its whole handshake, snapshot and first commands in
/// one write, so the replica must keep every byte it has buffered.
#[tokio::test]
async fn replica_keeps_bytes_buffered_with_the_handshake() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));

    let mut stream = encode(&["SET", "foo", "bar"]);
    stream.extend(b"*0\r\n"); // Empty arrays still count towards the offset.
    let _conn = full_resync(&leader, &stream).await;

    let mut replica = Client::connect(replica_port).await;
    assert_eq!(replica.call(&["GET", "foo"]).await, bulk("bar"));
    // Loaded from the leader's snapshot.
    assert_eq!(replica.call(&["GET", "str"]).await, bulk("hello"));
}

/// Start a leader and a replica, and return connections to both once the
/// replica has finished its handshake.
async fn leader_and_replica() -> (Client, Client) {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    // TODO(#129): this gives the handshake only about 2 s (100 tries 20 ms apart), which a loaded
    // full run can exceed: `a_long_pipeline_of_writes_keeps_the_replica` flaked here with "replica
    // never finished its handshake". Fix: a longer deadline.
    // Wait until the replica has synced: a write reaches it either in the
    // snapshot or in the stream that follows.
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

/// A stream entry as XRANGE returns it.
fn entry(id: &str, field: &str, value: &str) -> Value {
    array(vec![bulk(id), array(vec![bulk(field), bulk(value)])])
}

/// A replica that connects after the leader has data starts with it, from
/// the leader's snapshot.
#[tokio::test]
async fn a_new_replica_loads_the_leaders_data() {
    let leader_port = common::start_server_without_active_expiry(None);
    let mut leader = Client::connect(leader_port).await;
    for command in [
        &["SET", "s", "v", "PX", "100000"][..],
        &["SET", "gone", "v", "PX", "1"],
        &["RPUSH", "l", "a", "b"],
        &["ZADD", "z", "1.5", "m"],
        &["XADD", "x", "1-1", "f", "v"],
        &["XADD", "x", "2-0", "g", "w"],
    ] {
        let reply = leader.call(command).await;
        assert!(!reply.is_error(), "{reply:?}");
    }
    // Let `gone` expire.
    sleep(Duration::from_millis(5)).await;

    let replica_port = common::start_server(Some(leader_port));
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(wait_for_key(&mut replica, "s").await, bulk("v"));
    assert_eq!(
        replica.call(&["LRANGE", "l", "0", "-1"]).await,
        array(vec![bulk("a"), bulk("b")])
    );
    assert_eq!(replica.call(&["ZSCORE", "z", "m"]).await, bulk("1.5"));
    assert_eq!(
        replica.call(&["XRANGE", "x", "-", "+"]).await,
        array(vec![entry("1-1", "f", "v"), entry("2-0", "g", "w")])
    );
    // Sent with its expiry, so the replica hides it but counts it.
    assert_eq!(replica.call(&["GET", "gone"]).await, Value::Null);
    assert_eq!(replica.call(&["DBSIZE"]).await, int(5));

    // Writes after the snapshot follow it.
    assert_eq!(leader.call(&["SET", "after", "1"]).await, ok());
    assert_eq!(wait_for_key(&mut replica, "after").await, bulk("1"));
}

#[tokio::test]
async fn wait_counts_a_replica_that_applied_the_write() {
    let (mut leader, mut replica) = leader_and_replica().await;
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "2000"]).await, int(1));
    assert_eq!(wait_for_key(&mut replica, "k").await, bulk("v"));
}

#[tokio::test]
async fn an_inline_write_reaches_the_replica_as_resp() {
    let (mut leader, mut replica) = leader_and_replica().await;
    leader.raw_write(b"SET k \"a b\"\r\n").await;
    leader.expect_raw("+OK\r\n").await;
    assert_eq!(wait_for_key(&mut replica, "k").await, bulk("a b"));
}

#[tokio::test]
async fn wait_times_out_with_the_replicas_that_caught_up() {
    let (mut leader, _replica) = leader_and_replica().await;
    // Let unprompted ACKs arrive: they must not count as extra replicas.
    sleep(Duration::from_millis(1200)).await;
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "2", "300"]).await, int(1));
}

async fn repl_offset(leader: &mut Client) -> String {
    let Value::Bulk(info) = leader.call(&["INFO", "replication"]).await else {
        panic!("INFO is not a bulk string");
    };
    let line = info.lines().find(|l| l.starts_with("master_repl_offset:"));
    line.expect("master_repl_offset in INFO").to_owned()
}

#[tokio::test]
async fn blpop_propagates_only_the_pop() {
    let (mut leader, mut replica) = leader_and_replica().await;

    let before = repl_offset(&mut leader).await;
    assert_eq!(leader.call(&["BLPOP", "l", "0.05"]).await, Value::NullArray);
    assert_eq!(
        repl_offset(&mut leader).await,
        before,
        "timed-out BLPOP propagated"
    );

    assert_eq!(leader.call(&["RPUSH", "l", "a", "b"]).await, int(2));
    assert_eq!(
        leader.call(&["BLPOP", "l", "1"]).await,
        array(vec![bulk("l"), bulk("a")])
    );
    assert_eq!(leader.call(&["SET", "done", "1"]).await, ok());
    wait_for_key(&mut replica, "done").await;
    assert_eq!(
        replica.call(&["LRANGE", "l", "0", "-1"]).await,
        array(vec![bulk("b")])
    );
}

#[tokio::test]
async fn xadd_propagates_the_generated_id_and_not_failures() {
    let (mut leader, mut replica) = leader_and_replica().await;

    let Value::Bulk(id) = leader.call(&["XADD", "s", "*", "f", "v"]).await else {
        panic!("no generated ID");
    };
    let before = repl_offset(&mut leader).await;
    let failed = leader.call(&["XADD", "s", "0-1", "f", "v"]).await;
    assert!(failed.is_error(), "{failed:?}");
    assert_eq!(
        repl_offset(&mut leader).await,
        before,
        "failed XADD propagated"
    );

    assert_eq!(leader.call(&["SET", "done", "1"]).await, ok());
    wait_for_key(&mut replica, "done").await;
    assert_eq!(
        replica.call(&["XRANGE", "s", "-", "+"]).await,
        array(vec![entry(&id, "f", "v")])
    );
}

/// As in Redis, an approximate trim propagates as the exact trim to what it
/// left, so a replica ends up with the same entries, and a write that
/// changed nothing does not propagate.
#[tokio::test]
async fn stream_trims_propagate_as_exact_trims() {
    let leader_port = common::start_server(None);
    let mut fake = fake_replica(leader_port).await;
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(leader.call(&["SET", "warmup", "1"]).await, ok());
    wait_for_key(&mut replica, "warmup").await;

    let reply = leader
        .call(&["XADD", "s", "NOMKSTREAM", "1", "f", "v"])
        .await;
    assert_eq!(reply, Value::Null);
    // More entries than a chunk holds, so `~` can remove a whole one.
    let ids: Vec<String> = (1..=130).map(|i| i.to_string()).collect();
    let adds: Vec<[&str; 5]> = ids.iter().map(|id| ["XADD", "s", id, "f", "v"]).collect();
    let adds: Vec<&[&str]> = adds.iter().map(|add| &add[..]).collect();
    leader.send_many(&adds).await;
    leader.replies(adds.len()).await;
    let add = [
        "XADD", "s", "MAXLEN", "~", "3", "LIMIT", "500", "131", "f", "v",
    ];
    assert_eq!(leader.call(&add).await, bulk("131-0"));
    // `~` removed only the first chunk, and an exact trim to what is left
    // removes nothing and is not propagated.
    assert_eq!(leader.call(&["XTRIM", "s", "MAXLEN", "31"]).await, int(0));
    assert_eq!(leader.call(&["SET", "mid", "1"]).await, ok());
    wait_for_key(&mut replica, "mid").await;
    let all = ["XRANGE", "s", "-", "+"];
    let kept: Vec<Value> = (101..=131)
        .map(|i| entry(&format!("{i}-0"), "f", "v"))
        .collect();
    assert_eq!(leader.call(&all).await, array(kept.clone()));
    assert_eq!(replica.call(&all).await, array(kept));
    let trim = ["XTRIM", "s", "MINID", "~", "999"];
    assert_eq!(leader.call(&trim).await, int(31));
    assert_eq!(
        leader.call(&["XADD", "s", "200", "f", "v"]).await,
        bulk("200-0")
    );
    assert_eq!(leader.call(&["SET", "done", "1"]).await, ok());

    let mut expected = encode(&["XADD", "s", "130-0", "f", "v"]);
    for frame in [
        &[
            "XADD", "s", "MAXLEN", "=", "31", "LIMIT", "500", "131-0", "f", "v",
        ][..],
        &["SET", "mid", "1"],
        &["XTRIM", "s", "MINID", "=", "131-1"],
        &["XADD", "s", "200-0", "f", "v"],
        &["SET", "done", "1"],
    ] {
        expected.extend(encode(frame));
    }
    fake.read_until(&expected).await;

    wait_for_key(&mut replica, "done").await;
    let on_leader = leader.call(&all).await;
    assert_eq!(on_leader, array(vec![entry("200-0", "f", "v")]));
    assert_eq!(replica.call(&all).await, on_leader);
}

#[tokio::test]
async fn a_long_pipeline_of_writes_keeps_the_replica() {
    let (mut leader, mut replica) = leader_and_replica().await;

    // One batch of writes runs without yielding, so the replica cannot
    // drain its queue until the batch is done.
    let burst: Vec<u8> = (0..100)
        .flat_map(|i| encode(&["SET", &format!("k{i}"), "v"]))
        .collect();
    leader.raw_write(&burst).await;
    leader.expect_raw("+OK\r\n".repeat(100)).await;

    assert_eq!(wait_for_key(&mut replica, "k99").await, bulk("v"));
    assert_eq!(leader.call(&["SET", "after", "1"]).await, ok());
    assert_eq!(wait_for_key(&mut replica, "after").await, bulk("1"));
}

#[tokio::test]
async fn flushall_reaches_the_replica() {
    let (mut leader, mut replica) = leader_and_replica().await;
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    wait_for_key(&mut replica, "k").await;

    assert_eq!(leader.call(&["FLUSHALL"]).await, ok());
    assert_eq!(leader.call(&["SET", "after", "1"]).await, ok());
    wait_for_key(&mut replica, "after").await;
    assert_eq!(replica.call(&["GET", "k"]).await, Value::Null);
}

#[tokio::test]
async fn flushall_async_reaches_the_replica() {
    let (mut leader, mut replica) = leader_and_replica().await;
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    wait_for_key(&mut replica, "k").await;

    assert_eq!(leader.call(&["FLUSHALL", "ASYNC"]).await, ok());
    assert_eq!(leader.call(&["SET", "after", "1"]).await, ok());
    wait_for_key(&mut replica, "after").await;
    assert_eq!(replica.call(&["GET", "k"]).await, Value::Null);
}

#[tokio::test]
async fn a_replica_rejects_client_writes() {
    let (_leader, mut replica) = leader_and_replica().await;
    let readonly = Value::Error("READONLY You can't write against a read only replica.".into());
    assert_eq!(replica.call(&["SET", "k", "v"]).await, readonly);
    assert_eq!(replica.call(&["GET", "k"]).await, Value::Null);

    // Inside MULTI the write is rejected as it is queued, and EXEC aborts.
    assert_eq!(replica.call(&["MULTI"]).await, ok());
    assert_eq!(replica.call(&["SET", "k", "v"]).await, readonly);
    assert_eq!(replica.call(&["GET", "k"]).await, simple("QUEUED"));
    assert_eq!(
        replica.call(&["EXEC"]).await,
        Value::Error("EXECABORT Transaction discarded because of previous errors.".into())
    );
}

/// A leader whose client flushed from database 1: the replica must still
/// flush database 0.
#[tokio::test]
async fn flushall_from_another_database_reaches_the_replica() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));

    let mut stream = encode(&["SET", "foo", "bar"]);
    stream.extend(encode(&["SELECT", "1"]));
    stream.extend(encode(&["FLUSHALL"]));
    let _conn = full_resync(&leader, &stream).await;

    let mut replica = Client::connect(replica_port).await;
    assert_eq!(replica.call(&["GET", "foo"]).await, Value::Null);
    assert_eq!(replica.call(&["DBSIZE"]).await, int(0));
}

#[tokio::test]
async fn set_with_a_relative_ttl_propagates_an_absolute_one() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut client = Client::connect(leader_port).await;
    for ttl in [
        &["PX", "0"][..],
        &["PX", "-1"],
        &["PXAT", "0"],
        &["PX", "9223372036854775807"],
    ] {
        let command = [&["SET", "k", "v"][..], ttl].concat();
        assert_eq!(
            client.call(&command).await,
            Value::Error("ERR invalid expire time in 'set' command".into())
        );
    }
    assert_eq!(client.call(&["SET", "k", "v", "PX", "100000"]).await, ok());
    replica
        .read_until(b"*5\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n$4\r\nPXAT\r\n$13\r\n")
        .await;
}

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

#[tokio::test]
async fn the_stream_counts_toward_the_bytes_written_to_a_replica() {
    let leader_port = common::start_server(None);
    let mut replica = Client::connect(leader_port).await;
    // One step at a time, as Redis refuses a `PSYNC` behind unsent replies.
    assert_eq!(replica.call(&["PING"]).await, simple("PONG"));
    for capa in [["listening-port", "1"], ["capa", "psync2"]] {
        assert_eq!(replica.call(&["REPLCONF", capa[0], capa[1]]).await, ok());
    }
    replica.send(&["PSYNC", "?", "-1"]).await;
    replica.read_until(b"FULLRESYNC").await;
    let mut client = Client::connect(leader_port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    let mut stream = encode(&["SELECT", "0"]);
    stream.extend(encode(&["SET", "k", "v"]));
    replica.read_until(&stream).await;
    let Value::Bulk(list) = client.call(&["CLIENT", "LIST"]).await else {
        panic!("CLIENT LIST is not a bulk reply");
    };
    let line = list
        .lines()
        .find(|line| line.contains(" flags=S "))
        .unwrap_or_else(|| panic!("no replica in {list}"));
    // As Redis 8.12 counts: the handshake's replies and the stream, but
    // not FULLRESYNC or the snapshot.
    let net_out = line
        .split_whitespace()
        .find_map(|f| f.strip_prefix("tot-net-out="));
    assert_eq!(net_out, Some("67"), "{line}");
}

#[tokio::test]
async fn a_key_dropped_on_expiry_propagates_a_del_first() {
    let leader_port = common::start_server_without_active_expiry(None);
    let mut replica = fake_replica(leader_port).await;
    let mut client = Client::connect(leader_port).await;

    assert_eq!(client.call(&["SET", "k", "10", "PX", "50"]).await, ok());
    assert_eq!(client.call(&["SET", "g", "1", "PX", "50"]).await, ok());
    sleep(Duration::from_millis(100)).await;
    assert_eq!(client.call(&["RPUSH", "k", "a"]).await, int(1));
    let mut expected = encode(&["DEL", "k"]);
    expected.extend(encode(&["RPUSH", "k", "a"]));
    replica.read_until(&expected).await;

    // A read that drops an expired key propagates its DEL too.
    assert_eq!(client.call(&["GET", "g"]).await, Value::Null);
    replica.read_until(&encode(&["DEL", "g"])).await;
}

/// The `DEL` goes out even when the command that dropped the key fails,
/// and before a blocking command waits.
#[tokio::test]
async fn an_expiry_del_is_sent_for_a_failed_or_blocked_command() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut client = Client::connect(leader_port).await;

    assert_eq!(client.call(&["SET", "s", "v", "PX", "1"]).await, ok());
    assert_eq!(client.call(&["SET", "t", "v"]).await, ok());
    sleep(Duration::from_millis(5)).await;
    // As in Redis, BLPOP looks up `s`, dropping it, before it fails on `t`.
    let failed = client.call(&["BLPOP", "s", "t", "0"]).await;
    assert!(failed.is_error(), "{failed:?}");
    replica.read_until(&encode(&["DEL", "s"])).await;

    assert_eq!(client.call(&["SET", "l", "v", "PX", "1"]).await, ok());
    sleep(Duration::from_millis(5)).await;
    client.send(&["BLPOP", "l", "0"]).await;
    replica.read_until(&encode(&["DEL", "l"])).await;

    let mut reader = Client::connect(leader_port).await;
    assert_eq!(reader.call(&["SET", "x", "v", "PX", "1"]).await, ok());
    sleep(Duration::from_millis(5)).await;
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "x", "0"])
        .await;
    replica.read_until(&encode(&["DEL", "x"])).await;
}

/// A `SET` with an expiry already past deletes the list a push made ready
/// for a blocked `BLPOP`, as in Redis, and the client stays blocked. (The
/// store's tests cover a ready key that has expired when it is served.)
#[tokio::test]
async fn set_with_a_past_expiry_deletes_a_list_made_ready_for_blpop() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut blocked = Client::connect(leader_port).await;
    let mut writer = Client::connect(leader_port).await;

    let id = blocked.id().await;
    blocked.send(&["BLPOP", "k", "0"]).await;
    // Let the BLPOP block before the writer runs.
    writer.wait_until_blocked(id).await;
    // EXEC runs both writes before the blocked client resumes.
    writer
        .send_many(&[
            &["MULTI"],
            &["RPUSH", "k", "v"],
            &["SET", "k", "v", "PXAT", "1"],
            &["EXEC"],
        ])
        .await;
    assert_eq!(
        writer.replies(4).await,
        [
            ok(),
            simple("QUEUED"),
            simple("QUEUED"),
            array(vec![int(1), ok()])
        ]
    );

    // As Redis' `MULTI` selects no database, the first `SELECT` goes
    // inside the block.
    let mut expected = encode(&["MULTI"]);
    expected.extend(encode(&["SELECT", "0"]));
    for frame in [&["RPUSH", "k", "v"][..], &["DEL", "k"], &["EXEC"]] {
        expected.extend(encode(frame));
    }
    replica.read_until(&expected).await;
    // The element went with the key, so the client stays blocked, and
    // nothing more is sent.
    sleep(Duration::from_millis(100)).await;
    assert!(blocked.try_read().is_err(), "BLPOP replied");
    assert!(replica.try_read().is_err(), "more was sent");
    writer.finish().await;
}

/// A client served while blocked waits in `WAIT` for its own pop, though
/// the client whose push served it sent that pop.
#[tokio::test]
async fn wait_after_a_served_blpop_covers_its_pop() {
    let leader_port = common::start_server(None);
    // Never acknowledges anything.
    let _replica = fake_replica(leader_port).await;
    let mut blocked = Client::connect(leader_port).await;
    let mut writer = Client::connect(leader_port).await;

    let id = blocked.id().await;
    blocked.send(&["BLPOP", "k", "0"]).await;
    writer.wait_until_blocked(id).await;
    assert_eq!(writer.call(&["RPUSH", "k", "a"]).await, int(1));
    assert_eq!(blocked.reply().await, array(vec![bulk("k"), bulk("a")]));
    assert_eq!(blocked.call(&["WAIT", "1", "100"]).await, int(0));
    blocked.finish().await;
    writer.finish().await;
}

/// The client whose push served a blocked `BLPOP` waits in `WAIT` for its
/// own write only, not for the pop sent after it for the other client.
#[tokio::test]
async fn wait_after_a_push_does_not_cover_the_pops_it_caused() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut blocked = Client::connect(leader_port).await;
    let mut writer = Client::connect(leader_port).await;

    let id = blocked.id().await;
    blocked.send(&["BLPOP", "k", "0"]).await;
    writer.wait_until_blocked(id).await;
    let before = repl_offset(&mut writer).await;
    let before: usize = before["master_repl_offset:".len()..].parse().unwrap();
    let push = encode(&["RPUSH", "k", "a"]);
    assert_eq!(writer.call(&["RPUSH", "k", "a"]).await, int(1));
    assert_eq!(blocked.reply().await, array(vec![bulk("k"), bulk("a")]));

    // Acknowledges the push, after the `SELECT` the first write after a
    // full resync needs, not the pop after it.
    let select = encode(&["SELECT", "0"]);
    let acked = (before + select.len() + push.len()).to_string();
    replica
        .raw_write(&encode(&["REPLCONF", "ACK", &acked]))
        .await;
    assert_eq!(writer.call(&["WAIT", "1", "2000"]).await, int(1));
    assert_eq!(blocked.call(&["WAIT", "1", "100"]).await, int(0));
    blocked.finish().await;
    writer.finish().await;
}

/// A replica's `REPLCONF ACK` offset is read as Redis' `string2ll` reads
/// it, so `+5` is no offset at all.
#[tokio::test]
async fn ack_offsets_are_read_as_redis_reads_them() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut writer = Client::connect(leader_port).await;
    assert_eq!(writer.call(&["SET", "k", "v"]).await, ok());
    let offset = repl_offset(&mut writer).await;
    let offset = &offset["master_repl_offset:".len()..];

    replica
        .raw_write(&encode(&["REPLCONF", "ACK", &format!("+{offset}")]))
        .await;
    // Long enough for the ACK to arrive, had it been read.
    assert_eq!(writer.call(&["WAIT", "1", "500"]).await, int(0));
    replica
        .raw_write(&encode(&["REPLCONF", "ACK", offset]))
        .await;
    assert_eq!(writer.call(&["WAIT", "1", "2000"]).await, int(1));
    writer.finish().await;
}

/// Blocked `BLPOP`s are served once a transaction ends, oldest first, with
/// what their keys hold then, as in Redis: `B`, woken by `x` mid-way, does
/// not take the element meant for `A`. Each pop reaches the replica as an
/// `LPOP` right after the transaction's `MULTI`/`EXEC` block, apart from it,
/// as Redis serves blocked clients once `EXEC` has run.
#[tokio::test]
async fn blocked_clients_are_served_in_order_once_a_transaction_ends() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut a = Client::connect(leader_port).await;
    let mut b = Client::connect(leader_port).await;
    let mut writer = Client::connect(leader_port).await;
    let (a_id, b_id) = (a.id().await, b.id().await);

    a.send(&["BLPOP", "k", "0"]).await;
    writer.wait_until_blocked(a_id).await;
    b.send(&["BLPOP", "x", "k", "0"]).await;
    writer.wait_until_blocked(b_id).await;
    writer
        .send_many(&[
            &["MULTI"],
            &["RPUSH", "x", "v"],
            &["LPOP", "x"],
            &["RPUSH", "k", "a", "b"],
            &["EXEC"],
        ])
        .await;
    assert_eq!(
        writer.replies(5).await,
        [
            ok(),
            simple("QUEUED"),
            simple("QUEUED"),
            simple("QUEUED"),
            array(vec![int(1), bulk("v"), int(2)])
        ]
    );

    assert_eq!(a.reply().await, array(vec![bulk("k"), bulk("a")]));
    assert_eq!(b.reply().await, array(vec![bulk("k"), bulk("b")]));

    let expected = [
        encode(&["MULTI"]),
        encode(&["SELECT", "0"]),
        encode(&["RPUSH", "x", "v"]),
        encode(&["LPOP", "x"]),
        encode(&["RPUSH", "k", "a", "b"]),
        encode(&["EXEC"]),
        encode(&["LPOP", "k"]),
        encode(&["LPOP", "k"]),
    ]
    .concat();
    replica.read_until(&expected).await;
    for client in [a, b, writer] {
        client.finish().await;
    }
}

/// Run `commands` in one transaction on `client` and return the replies
/// to its `EXEC`.
async fn transaction(client: &mut Client, commands: &[&[&str]]) -> Value {
    assert_eq!(client.call(&["MULTI"]).await, ok());
    for command in commands {
        assert_eq!(client.call(command).await, simple("QUEUED"));
    }
    client.call(&["EXEC"]).await
}

/// As in Redis, a transaction reaches replicas inside `MULTI` and `EXEC`
/// when it propagates more than one command, with the `DEL` of a key found
/// expired inside, and the offset `WAIT` uses counts the wrap. One command
/// goes alone, and a transaction that only reads sends nothing.
#[tokio::test]
async fn exec_propagates_its_writes_inside_multi_and_exec() {
    let leader_port = common::start_server_without_active_expiry(None);
    let mut replica = fake_replica(leader_port).await;
    let mut client = Client::connect(leader_port).await;

    assert_eq!(client.call(&["SET", "e", "v", "PX", "1"]).await, ok());
    assert_eq!(client.call(&["SET", "a", "0"]).await, ok());
    sleep(Duration::from_millis(5)).await;
    replica.read_until(&encode(&["SET", "a", "0"])).await;
    let before = repl_offset(&mut client).await;

    let replies = transaction(
        &mut client,
        &[
            &["GET", "e"],
            &["SET", "a", "1"],
            &["GET", "a"],
            &["INCR", "c"],
        ],
    )
    .await;
    assert_eq!(replies, array(vec![Value::Null, ok(), bulk("1"), int(1)]));
    let expected = [
        encode(&["MULTI"]),
        encode(&["DEL", "e"]),
        encode(&["SET", "a", "1"]),
        encode(&["INCR", "c"]),
        encode(&["EXEC"]),
    ]
    .concat();
    assert_eq!(replica.read_exact(expected.len()).await, expected);
    let offset = |line: &str| -> usize { line.split(':').nth(1).unwrap().parse().unwrap() };
    assert_eq!(
        offset(&repl_offset(&mut client).await),
        offset(&before) + expected.len()
    );

    let replies = transaction(&mut client, &[&["GET", "a"], &["GET", "missing"]]).await;
    assert_eq!(replies, array(vec![bulk("1"), Value::Null]));
    let replies = transaction(&mut client, &[&["GET", "a"], &["SET", "b", "1"]]).await;
    assert_eq!(replies, array(vec![bulk("1"), ok()]));
    let expected = encode(&["SET", "b", "1"]);
    assert_eq!(replica.read_exact(expected.len()).await, expected);
    client.finish().await;
}

/// Stream writes in a transaction go out inside `MULTI` and `EXEC` as they
/// do alone: with the generated ID and an approximate trim made exact, and
/// an `XTRIM` that removed nothing left out.
#[tokio::test]
async fn stream_writes_in_exec_propagate_rewritten_inside_the_wrap() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut client = Client::connect(leader_port).await;
    assert_eq!(client.call(&["SET", "sync", "1"]).await, ok());
    replica.read_until(&encode(&["SET", "sync", "1"])).await;

    let replies = transaction(
        &mut client,
        &[
            &["XADD", "s", "4", "f", "v"],
            &["XADD", "s", "MAXLEN", "1", "5", "f", "v"],
            &["XTRIM", "s", "MAXLEN", "1"],
            &["XTRIM", "s", "MINID", "~", "999"],
        ],
    )
    .await;
    assert_eq!(
        replies,
        array(vec![bulk("4-0"), bulk("5-0"), int(0), int(1)])
    );
    let expected = [
        encode(&["MULTI"]),
        encode(&["XADD", "s", "4-0", "f", "v"]),
        encode(&["XADD", "s", "MAXLEN", "1", "5-0", "f", "v"]),
        encode(&["XTRIM", "s", "MINID", "=", "5-1"]),
        encode(&["EXEC"]),
    ]
    .concat();
    assert_eq!(
        String::from_utf8_lossy(&replica.read_exact(expected.len()).await),
        String::from_utf8_lossy(&expected)
    );
    client.finish().await;
}

/// A command in a transaction that drops several expired keys sends a
/// `DEL` for each, inside `MULTI` and `EXEC`, as Redis does.
#[tokio::test]
async fn expired_keys_dropped_in_exec_send_a_del_each_inside_the_wrap() {
    let leader_port = common::start_server_without_active_expiry(None);
    let mut replica = fake_replica(leader_port).await;
    let mut client = Client::connect(leader_port).await;

    assert_eq!(client.call(&["SET", "e1", "v", "PX", "1"]).await, ok());
    assert_eq!(client.call(&["SET", "e2", "v", "PX", "1"]).await, ok());
    assert_eq!(client.call(&["SET", "sync", "1"]).await, ok());
    sleep(Duration::from_millis(5)).await;
    replica.read_until(&encode(&["SET", "sync", "1"])).await;

    let replies = transaction(&mut client, &[&["KEYS", "e*"]]).await;
    assert_eq!(replies, array(vec![array(vec![])]));
    // The keys are dropped in no set order.
    let wrapped = |first: &str, second: &str| {
        [
            encode(&["MULTI"]),
            encode(&["DEL", first]),
            encode(&["DEL", second]),
            encode(&["EXEC"]),
        ]
        .concat()
    };
    let (one, other) = (wrapped("e1", "e2"), wrapped("e2", "e1"));
    let sent = replica.read_exact(one.len()).await;
    assert!(
        sent == one || sent == other,
        "{:?}",
        String::from_utf8_lossy(&sent)
    );
    client.finish().await;
}

/// A real replica applies a transaction the leader sends inside `MULTI`
/// and `EXEC`, and acknowledges the offset after it, wrap included.
#[tokio::test]
async fn a_replica_applies_a_wrapped_transaction() {
    let (mut leader, mut replica) = leader_and_replica().await;
    let replies = transaction(
        &mut leader,
        &[&["SET", "t1", "x"], &["GET", "t1"], &["RPUSH", "t2", "y"]],
    )
    .await;
    assert_eq!(replies, array(vec![ok(), bulk("x"), int(1)]));
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(wait_for_key(&mut replica, "t1").await, bulk("x"));
    assert_eq!(
        replica.call(&["LRANGE", "t2", "0", "-1"]).await,
        array(vec![bulk("y")])
    );
    leader.finish().await;
    replica.finish().await;
}

/// A transaction run while a snapshot encodes reaches a replica that
/// joins that snapshot afterwards still inside `MULTI` and `EXEC`, from
/// the writes kept for joiners.
#[tokio::test]
// The lock is what holds up the leader's encoding, on another thread.
#[allow(clippy::await_holding_lock)]
async fn a_replica_joining_a_snapshot_gets_a_transaction_wrapped() {
    let hold = Arc::new(Mutex::new(()));
    let encoding_held = hold.lock().unwrap();
    let leader_port = common::start_server_with_encoding_held(Arc::clone(&hold));
    let mut client = Client::connect(leader_port).await;
    let mut first = fake_replica(leader_port).await;

    let replies = transaction(&mut client, &[&["SET", "a", "1"], &["SET", "b", "2"]]).await;
    assert_eq!(replies, array(vec![ok(), ok()]));
    let mut joiner = fake_replica(leader_port).await;
    assert_eq!(info_field(&mut client, "connected_slaves").await, "2");
    drop(encoding_held);

    let expected = [
        encode(&["MULTI"]),
        encode(&["SELECT", "0"]),
        encode(&["SET", "a", "1"]),
        encode(&["SET", "b", "2"]),
        encode(&["EXEC"]),
    ]
    .concat();
    first.read_until(&expected).await;
    joiner.read_until(&expected).await;
    assert_eq!(info_field(&mut client, "rdb_saves").await, "1");
    client.finish().await;
}

/// An AOF whose writes wait while `gate` is held, stalling the server's
/// command thread, and count how many have started.
#[derive(Clone, Default)]
struct GatedSink {
    gate: Arc<Mutex<()>>,
    writes: Arc<AtomicUsize>,
    bytes: Arc<Mutex<Vec<u8>>>,
}

impl Write for GatedSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        drop(self.gate.lock().unwrap());
        self.bytes.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl AofSink for GatedSink {
    fn sync_data(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Clients served from one key that have gone before reading their
/// replies leave the list as it was, in order, on the leader and on its
/// replica. The leader is stalled in an AOF write while a push arrives and
/// they close, so it serves them before it sees them go, and puts their
/// elements back, unless it already knows they are gone and serves no one.
#[tokio::test]
// The lock is what holds up the leader, on another thread.
#[allow(clippy::await_holding_lock)]
async fn elements_of_served_clients_that_are_gone_go_back_in_order() {
    let sink = GatedSink::default();
    let leader_port = common::start_server_with_aof({
        let sink = sink.clone();
        move || AofWriter::with_sink(sink, AppendFsync::No)
    });
    let replica_port = common::start_server(Some(leader_port));
    let mut stream = fake_replica(leader_port).await;
    let mut writer = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(writer.call(&["SET", "warmup", "1"]).await, ok());
    wait_for_key(&mut replica, "warmup").await;

    let mut waiters = Vec::new();
    for _ in 0..3 {
        let mut waiter = Client::connect(leader_port).await;
        let id = waiter.id().await;
        waiter.send(&["BLPOP", "k", "0"]).await;
        writer.wait_until_blocked(id).await;
        waiters.push(waiter);
    }

    let mut pusher = Client::connect(leader_port).await;
    assert_eq!(pusher.call(&["PING"]).await, simple("PONG"));
    let held = sink.gate.lock().unwrap();
    let started = sink.writes.load(Ordering::SeqCst);
    writer.send(&["SET", "g", "1"]).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while sink.writes.load(Ordering::SeqCst) == started {
        assert!(Instant::now() < deadline, "the SET never reached the AOF");
        sleep(Duration::from_millis(5)).await;
    }
    // While the server waits on the AOF, the push arrives, then the
    // waiters close: it runs the push before it finds them gone.
    pusher.send(&["RPUSH", "k", "a", "b", "c", "d"]).await;
    sleep(Duration::from_millis(50)).await;
    drop(waiters);
    sleep(Duration::from_millis(50)).await;
    drop(held);
    assert_eq!(writer.reply().await, ok());
    assert_eq!(pusher.reply().await, int(4));

    // Written after every element went back: the waiters, served by the
    // push, ran before the server read anything else.
    assert_eq!(writer.call(&["SET", "after", "1"]).await, ok());
    wait_for_key(&mut replica, "after").await;
    let list = writer.call(&["LRANGE", "k", "0", "-1"]).await;
    assert_eq!(replica.call(&["LRANGE", "k", "0", "-1"]).await, list);
    let Value::Array(elements) = &list else {
        panic!("{list:?}");
    };
    let mut in_order = ["a", "b", "c", "d"].map(bulk).into_iter();
    let io_threads = std::env::var("REDIS_RS_TEST_IO_THREADS").map_or(1, |n| n.parse().unwrap());
    if io_threads <= 1 {
        assert_eq!(elements, &in_order.collect::<Vec<_>>());
        // They went back in the order they were served, each one behind
        // those before it, and joined one change, so each is sent once,
        // to the AOF as to the replica.
        let mut returns = encode(&["LPOP", "k"]).repeat(3);
        returns.extend(encode(&["LPUSH", "k", "c", "b", "a"]));
        returns.extend(encode(&["SET", "after", "1"]));
        let aof = sink.bytes.lock().unwrap().clone();
        assert!(
            aof.windows(returns.len()).any(|w| w == returns),
            "{}",
            String::from_utf8_lossy(&aof)
        );
        stream.read_until(&returns).await;
    } else {
        // News of a close crosses from an I/O thread, so a client may take
        // its element before the server knows it is gone; the reply is
        // lost, as in Redis. The elements put back keep their order.
        assert!(
            elements.iter().all(|e| in_order.any(|p| p == *e)),
            "{list:?}"
        );
        assert_eq!(elements.last(), Some(&bulk("d")));
    }
    for client in [writer, pusher, replica] {
        client.finish().await;
    }
}

/// The element of a served client that has gone goes back into a list
/// with an expiry that the pop emptied, with that expiry, on the leader
/// and on its replica, even after a write to another key. The leader is
/// stalled in an AOF write, as above, while the push arrives and the
/// client closes.
#[tokio::test]
// The lock is what holds up the leader, on another thread.
#[allow(clippy::await_holding_lock)]
async fn the_element_of_a_gone_client_goes_back_with_its_lists_expiry() {
    let sink = GatedSink::default();
    let leader_port = common::start_server_with_aof({
        let sink = sink.clone();
        move || AofWriter::with_sink(sink, AppendFsync::No)
    });
    let replica_port = common::start_server(Some(leader_port));
    let mut writer = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(writer.call(&["SET", "warmup", "1"]).await, ok());
    wait_for_key(&mut replica, "warmup").await;

    let mut waiter = Client::connect(leader_port).await;
    let id = waiter.id().await;
    waiter.send(&["BLPOP", "k", "0"]).await;
    writer.wait_until_blocked(id).await;

    let mut pusher = Client::connect(leader_port).await;
    let mut other = Client::connect(leader_port).await;
    assert_eq!(pusher.call(&["PING"]).await, simple("PONG"));
    assert_eq!(other.call(&["PING"]).await, simple("PONG"));
    let held = sink.gate.lock().unwrap();
    let started = sink.writes.load(Ordering::SeqCst);
    writer.send(&["SET", "g", "1"]).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while sink.writes.load(Ordering::SeqCst) == started {
        assert!(Instant::now() < deadline, "the SET never reached the AOF");
        sleep(Duration::from_millis(5)).await;
    }
    pusher
        .send_many(&[
            &["MULTI"],
            &["RPUSH", "k", "a"],
            &["PEXPIRE", "k", "100000"],
            &["EXEC"],
        ])
        .await;
    other.send(&["SET", "other", "1"]).await;
    sleep(Duration::from_millis(50)).await;
    drop(waiter);
    sleep(Duration::from_millis(50)).await;
    drop(held);
    assert_eq!(writer.reply().await, ok());
    assert_eq!(
        pusher.replies(4).await,
        [
            ok(),
            simple("QUEUED"),
            simple("QUEUED"),
            Value::Array(vec![int(1), int(1)])
        ]
    );
    assert_eq!(other.reply().await, ok());

    assert_eq!(writer.call(&["SET", "after", "1"]).await, ok());
    wait_for_key(&mut replica, "after").await;
    let list = writer.call(&["LRANGE", "k", "0", "-1"]).await;
    assert_eq!(replica.call(&["LRANGE", "k", "0", "-1"]).await, list);
    let io_threads = std::env::var("REDIS_RS_TEST_IO_THREADS").map_or(1, |n| n.parse().unwrap());
    // News of a close crosses from an I/O thread, so the client may take
    // its element first, as above.
    if io_threads <= 1 || list != Value::Array(vec![]) {
        assert_eq!(list, Value::Array(vec![bulk("a")]));
        for client in [&mut writer, &mut replica] {
            let Value::Integer(ttl) = client.call(&["PTTL", "k"]).await else {
                panic!("PTTL is not an integer");
            };
            assert!((1..=100_000).contains(&ttl), "{ttl}");
        }
    }
    if io_threads <= 1 {
        // It was served, and went back with the list's expiry.
        let aof = sink.bytes.lock().unwrap().clone();
        let find = |from: usize, bytes: &[u8]| {
            aof[from..]
                .windows(bytes.len())
                .position(|w| w == bytes)
                .map_or_else(
                    || panic!("{}", String::from_utf8_lossy(&aof)),
                    |at| from + at + bytes.len(),
                )
        };
        let popped = find(0, &encode(&["LPOP", "k"]));
        // Other writes may come between, then a `PEXPIREAT k` of some time.
        let mut returned = encode(&["MULTI"]);
        returned.extend(encode(&["LPUSH", "k", "a"]));
        returned.extend(b"*3\r\n$9\r\nPEXPIREAT\r\n$1\r\nk\r\n");
        find(popped, &returned);
    }
    for client in [writer, pusher, other, replica] {
        client.finish().await;
    }
}

#[tokio::test]
async fn del_removes_keys_and_reaches_the_replica() {
    let (mut leader, mut replica) = leader_and_replica().await;
    assert_eq!(leader.call(&["SET", "a", "1"]).await, ok());
    assert_eq!(leader.call(&["RPUSH", "b", "x"]).await, int(1));
    assert_eq!(leader.call(&["DEL", "a", "b", "missing"]).await, int(2));
    assert_eq!(leader.call(&["SET", "after", "1"]).await, ok());
    wait_for_key(&mut replica, "after").await;
    assert_eq!(replica.call(&["GET", "a"]).await, Value::Null);
    assert_eq!(replica.call(&["TYPE", "b"]).await, simple("none"));
}

const SHORT_REPL_TIMEOUT: Duration = Duration::from_millis(300);

/// A replication timeout for tests whose link must last, through a sync or
/// while it is kept alive. Under heavy load, a test's thread or a server's
/// can be held up for more than a second, so the timeout, less the time
/// between the signs of life that keep the link, must be longer than that.
const LOADED_REPL_TIMEOUT: Duration = Duration::from_secs(2);

#[tokio::test]
async fn a_replica_that_stops_reading_its_snapshot_is_dropped() {
    let leader_port = common::start_server_with_repl_timeout(SHORT_REPL_TIMEOUT);
    let mut leader = Client::connect(leader_port).await;
    // Far more than the leader's I/O queue and the kernel's buffers hold.
    let value = "x".repeat(4 * 1024 * 1024);
    let keys = 16;
    for i in 0..keys {
        assert_eq!(leader.call(&["SET", &format!("k{i}"), &value]).await, ok());
    }

    let mut replica = Client::connect(leader_port).await;
    replica.send(&["PSYNC", "?", "-1"]).await;
    // Registered before it is sent; dropped once the snapshot stalls for
    // the timeout. Nothing more is read until then.
    replica.read_until(b"FULLRESYNC").await;
    wait_for_replicas(&mut leader, 0).await;
    // Only what was already on its way arrives before the close.
    assert!(replica.read_to_close().await.0.len() < keys * value.len());
}

/// The leader encodes a full resync's snapshot off the command thread, so
/// it serves other clients while the snapshot is still being written.
#[tokio::test]
async fn clients_are_served_while_a_snapshot_encodes() {
    let leader_port = common::start_server(None);
    let mut client = Client::connect(leader_port).await;
    // Enough elements that encoding them takes far longer than a PING.
    let items: Vec<String> = (0..10_000).map(|i| format!("item{i}")).collect();
    let push: Vec<&str> = ["RPUSH", "big"]
        .into_iter()
        .chain(items.iter().map(String::as_str))
        .collect();
    for i in 1..=200 {
        assert_eq!(client.call(&push).await, int(i * 10_000));
    }

    let mut replica = Client::connect(leader_port).await;
    replica.send(&["PSYNC", "?", "-1"]).await;
    // FULLRESYNC comes at once; the snapshot follows once it is encoded.
    replica.read_until(b"FULLRESYNC").await;
    replica.read_until(b"\r\n").await;
    let start = Instant::now();
    assert_eq!(client.call(&["PING"]).await, simple("PONG"));
    let ping = start.elapsed();
    // Encoding takes far longer than the PING, so none of the snapshot
    // has reached the replica yet.
    let early = replica.try_read();
    assert!(
        matches!(&early, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "the snapshot was encoded before the PING was served ({ping:?}): {early:?}"
    );
    // Encoding so many elements may take a while on a loaded machine.
    replica
        .read_until_within(b"$", Duration::from_secs(30))
        .await;
}

#[tokio::test]
async fn a_replica_that_never_acknowledges_is_dropped() {
    let leader_port = common::start_server_with_repl_timeout(SHORT_REPL_TIMEOUT);
    let mut replica = fake_replica(leader_port).await;
    let start = Instant::now();
    let _ = replica.read_to_close().await;
    // Closed by the timeout, not at once.
    assert!(start.elapsed() >= SHORT_REPL_TIMEOUT / 2);
}

#[tokio::test]
async fn a_replica_that_acknowledges_is_kept() {
    // Well over the second between acknowledgements.
    let repl_timeout = Duration::from_secs(3);
    let leader_port = common::start_server_with_repl_timeout(repl_timeout);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(leader.call(&["SET", "a", "1"]).await, ok());
    wait_for_key(&mut replica, "a").await;
    // Longer than the timeout: its acknowledgements keep it.
    sleep(repl_timeout * 2).await;
    assert_eq!(leader.call(&["SET", "b", "2"]).await, ok());
    assert_eq!(wait_for_key(&mut replica, "b").await, bulk("2"));
}

/// The leader reads a replica's acknowledgements even while a write to it
/// waits on a full socket, so `WAIT` counts the replica.
#[tokio::test]
async fn wait_counts_an_ack_sent_while_a_write_to_the_replica_waits() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut client = Client::connect(leader_port).await;
    // Far more than the leader's I/O queue and the kernel's buffers hold,
    // and the replica reads none of it.
    let value = "x".repeat(4 * 1024 * 1024);
    for i in 0..16 {
        assert_eq!(client.call(&["SET", &format!("k{i}"), &value]).await, ok());
    }
    let offset = repl_offset(&mut client).await;
    let offset = offset.trim_start_matches("master_repl_offset:");
    replica.send(&["REPLCONF", "ACK", offset]).await;
    assert_eq!(client.call(&["WAIT", "1", "2000"]).await, int(1));
}

/// A replica that sends only the newlines a Redis replica sends while it
/// loads a snapshot is alive, like one that acknowledges.
#[tokio::test]
async fn a_replica_that_sends_only_newlines_is_kept() {
    let leader_port = common::start_server_with_repl_timeout(LOADED_REPL_TIMEOUT);
    let mut replica = fake_replica(leader_port).await;
    let mut client = Client::connect(leader_port).await;
    let start = Instant::now();
    while start.elapsed() < LOADED_REPL_TIMEOUT * 2 {
        sleep(Duration::from_millis(100)).await;
        // Last just before the write, so the write has a whole timeout to
        // reach the replica.
        replica.raw_write(b"\n").await;
    }
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    replica.read_until(&encode(&["SET", "k", "v"])).await;
}

/// A replica that keeps taking a long write but sends nothing is dropped
/// after the timeout, not once the write is done.
#[tokio::test]
async fn a_silent_replica_is_dropped_during_a_long_write() {
    // Long enough that the replica takes something within each piece's
    // timeout.
    let repl_timeout = Duration::from_secs(1);
    let leader_port = common::start_server_with_repl_timeout(repl_timeout);
    let mut replica = fake_replica(leader_port).await;
    let mut client = Client::connect(leader_port).await;
    let value = "x".repeat(32 * 1024 * 1024);
    assert_eq!(client.call(&["SET", "k", &value]).await, ok());
    // Slow enough that the write would take far longer than the test.
    let start = Instant::now();
    loop {
        let read = replica.read_some(Duration::from_secs(10)).await;
        if matches!(read, Ok(0) | Err(_)) {
            break;
        }
        sleep(Duration::from_millis(5)).await;
    }
    assert!(
        start.elapsed() < repl_timeout * 5,
        "dropped only after {:?}",
        start.elapsed()
    );
}

/// Read `field` from the leader's INFO.
async fn info_field(leader: &mut Client, field: &str) -> String {
    let Value::Bulk(info) = leader.call(&["INFO"]).await else {
        panic!("INFO is not a bulk string");
    };
    let prefix = format!("{field}:");
    let line = info.lines().find_map(|l| l.strip_prefix(&prefix));
    line.unwrap_or_else(|| panic!("{field} in INFO: {info}"))
        .to_owned()
}

/// Replicas that ask for a full resync while a snapshot is being encoded
/// share it, as Redis shares one `BGSAVE`, and each still gets every write
/// made after the snapshot was taken.
#[tokio::test]
// The lock is what holds up the leader's encoding, on another thread.
#[allow(clippy::await_holding_lock)]
async fn replicas_syncing_at_once_share_one_snapshot() {
    let hold = Arc::new(Mutex::new(()));
    let encoding_held = hold.lock().unwrap();
    let leader_port = common::start_server_with_encoding_held(Arc::clone(&hold));
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["RPUSH", "l", "a", "b"]).await, int(2));

    let count: i64 = 3;
    let mut ports = Vec::new();
    for i in 0..count {
        ports.push(common::start_server(Some(leader_port)));
        // Wait until the leader has the replica, so each write below lands
        // after some replicas joined the snapshot and before others did.
        for attempt in 0.. {
            assert!(attempt < 250, "replica {i} never asked for a resync");
            if info_field(&mut leader, "connected_slaves").await == (i + 1).to_string() {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(leader.call(&["SET", &format!("k{i}"), "v"]).await, ok());
    }
    drop(encoding_held);

    for port in ports {
        let mut replica = Client::connect(port).await;
        for i in 0..count {
            assert_eq!(
                wait_for_key(&mut replica, &format!("k{i}")).await,
                bulk("v")
            );
        }
        assert_eq!(
            replica.call(&["LRANGE", "l", "0", "-1"]).await,
            array(vec![bulk("a"), bulk("b")])
        );
        replica.finish().await;
    }
    assert_eq!(info_field(&mut leader, "rdb_saves").await, "1");
    // Each acknowledges the leader's offset, so each counted from the
    // snapshot's offset and missed no write.
    assert_eq!(leader.call(&["SET", "last", "v"]).await, ok());
    assert_eq!(
        leader.call(&["WAIT", &count.to_string(), "5000"]).await,
        int(count)
    );
    leader.finish().await;
}

/// The `master_link_status` a replica reports in `INFO`.
async fn link_status(replica: &mut Client) -> String {
    let Value::Bulk(info) = replica.call(&["INFO", "replication"]).await else {
        panic!("INFO is not a bulk string");
    };
    let line = info.lines().find(|l| l.starts_with("master_link_status:"));
    line.expect("master_link_status in INFO").to_owned()
}

/// Poll the replica until it reports `status` in `INFO`.
async fn wait_for_link_status(replica: &mut Client, status: &str) {
    for _ in 0..POLLS {
        if link_status(replica).await == status {
            return;
        }
        sleep(POLL_INTERVAL).await;
    }
    panic!("the replica never reported {status}");
}

/// A replica whose leader closes the link reconnects, asks to continue from
/// its offset with the replication ID it was given, and goes on without
/// reloading on `CONTINUE`. It serves reads and reports the link down in
/// between.
#[tokio::test]
async fn a_replica_reconnects_and_continues_from_its_offset() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut replica = Client::connect(replica_port).await;

    let first = encode(&["SET", "foo", "bar"]);
    let conn = full_resync(&leader, &first).await;
    assert_eq!(replica.call(&["GET", "foo"]).await, bulk("bar"));
    assert_eq!(link_status(&mut replica).await, "master_link_status:up");

    drop(conn);
    wait_for_link_status(&mut replica, "master_link_status:down").await;
    assert_eq!(replica.call(&["GET", "foo"]).await, bulk("bar"));

    let (conn, _) = timeout(Duration::from_secs(5), leader.accept())
        .await
        .expect("the replica reconnects")
        .unwrap();
    let mut conn = Client::from(conn);
    // The GETACK that `full_resync` sent counts too.
    let offset = 100 + first.len() + encode(&["REPLCONF", "GETACK", "*"]).len();
    let second = encode(&["SET", "baz", "qux"]);
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n+CONTINUE 0123\r\n".to_vec();
    burst.extend(&second);
    burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.raw_write(&burst).await;
    // Like Redis, it asks for the first byte it does not have.
    conn.read_until(&encode(&["PSYNC", "0123", &(offset + 1).to_string()]))
        .await;
    let ack = (offset + second.len()).to_string();
    conn.read_until(&common::ack(&ack)).await;

    assert_eq!(replica.call(&["GET", "baz"]).await, bulk("qux"));
    // Kept, as `CONTINUE` does not reload the snapshot.
    assert_eq!(replica.call(&["GET", "foo"]).await, bulk("bar"));
    assert_eq!(link_status(&mut replica).await, "master_link_status:up");
    replica.finish().await;
}

/// A replica that cannot load the snapshot of a full resync drops the link
/// and, a second later, asks for another full resync rather than to
/// continue the stream it had before, which that snapshot replaced.
#[tokio::test]
async fn a_replica_retries_a_snapshot_it_cannot_load() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut replica = Client::connect(replica_port).await;
    drop(full_resync(&leader, &encode(&["SET", "foo", "bar"])).await);
    wait_for_link_status(&mut replica, "master_link_status:down").await;

    let accept = timeout(Duration::from_secs(5), leader.accept());
    let mut conn = Client::from(accept.await.expect("the replica reconnects").unwrap().0);
    conn.raw_write(b"+PONG\r\n+OK\r\n+OK\r\n+FULLRESYNC 4567 500\r\n$9\r\nnot a rdb")
        .await;
    let _ = conn.read_to_close().await;

    let accept = timeout(Duration::from_secs(5), leader.accept());
    let mut conn = Client::from(accept.await.expect("the replica retries").unwrap().0);
    conn.raw_write(b"+PONG\r\n+OK\r\n+OK\r\n").await;
    conn.read_until(&encode(&["PSYNC", "?", "-1"])).await;
    drop(conn);
    // The next attempt is accepted as a full resync, and loads.
    let conn = full_resync(&leader, &encode(&["SET", "baz", "qux"])).await;
    assert_eq!(replica.call(&["GET", "baz"]).await, bulk("qux"));
    assert_eq!(link_status(&mut replica).await, "master_link_status:up");
    drop(conn);
    replica.finish().await;
}

/// A replica whose leader accepts the connection but never answers gives up
/// after the replication timeout and connects again.
#[tokio::test]
async fn a_replica_retries_a_leader_that_stalls() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_port = leader.local_addr().unwrap().port();
    let replica_port = common::start_replica_with_repl_timeout(leader_port, SHORT_REPL_TIMEOUT);
    let mut stalled = Client::from(leader.accept().await.unwrap().0);
    stalled.read_until(&encode(&["PING"])).await;
    let (retried, _) = timeout(Duration::from_secs(5), leader.accept())
        .await
        .expect("the replica gives up and connects again")
        .unwrap();
    Client::from(retried).read_until(&encode(&["PING"])).await;
    // The stalled connection was closed, after nothing more.
    let (rest, end) = stalled.read_to_close().await;
    assert!(rest.is_empty() && end.is_ok(), "{rest:?} {end:?}");
    Client::connect(replica_port).await.finish().await;
}

/// `CONFIG SET repl-timeout` applies to a replica's link already waiting
/// on its leader, as Redis' cron reads the setting each time.
#[tokio::test]
async fn a_replica_takes_a_new_repl_timeout_while_it_waits() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_port = leader.local_addr().unwrap().port();
    let replica_port = common::start_server(Some(leader_port));
    let mut stalled = Client::from(leader.accept().await.unwrap().0);
    stalled.read_until(&encode(&["PING"])).await;
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(
        replica.call(&["CONFIG", "SET", "repl-timeout", "1"]).await,
        ok()
    );
    let (retried, _) = timeout(Duration::from_secs(5), leader.accept())
        .await
        .expect("the replica gives up after the new timeout")
        .unwrap();
    Client::from(retried).read_until(&encode(&["PING"])).await;
    replica.finish().await;
}

/// A replica waiting for its snapshot is sent newlines while it encodes,
/// so it does not mistake a slow snapshot for a stalled leader.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn a_replica_waiting_for_its_snapshot_hears_newlines() {
    let hold = Arc::new(Mutex::new(()));
    let encoding_held = hold.lock().unwrap();
    let leader_port = common::start_server_with_encoding_held(Arc::clone(&hold));
    let mut replica = fake_replica(leader_port).await;
    replica.read_until(b"\r\n").await;
    // The snapshot cannot be encoded yet, so the first byte to come is a
    // keepalive newline, a second after the FULLRESYNC.
    assert_eq!(replica.read_until(b"\n").await, b"\n");
    drop(encoding_held);

    let before_rdb = replica.read_until(b"$").await;
    assert!(
        before_rdb[..before_rdb.len() - 1]
            .iter()
            .all(|&b| b == b'\n'),
        "only newlines may come before the snapshot: {:?}",
        String::from_utf8_lossy(&before_rdb)
    );
    Client::connect(leader_port).await.finish().await;
}

/// A command from the leader that fails on the replica is skipped, as in
/// Redis, rather than breaking the link: a resync would only replay it.
#[tokio::test]
async fn a_replica_skips_a_command_that_fails() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut stream = Vec::new();
    for command in [
        &["INCR", "n"][..],
        &["NOSUCHCOMMAND"],
        // Not an integer, in the leader's snapshot.
        &["INCR", "str"],
        &["INCR", "n"],
    ] {
        stream.extend(encode(command));
    }
    let _conn = full_resync(&leader, &stream).await;

    let mut replica = Client::connect(replica_port).await;
    assert_eq!(replica.call(&["GET", "n"]).await, bulk("2"));
    assert_eq!(link_status(&mut replica).await, "master_link_status:up");
    replica.finish().await;
}

/// A replica whose link to a real leader breaks, as when the leader drops
/// it for queueing too much, reconnects and catches up, so writes made
/// during the outage reach it. It continues from the leader's backlog;
/// `a_replica_beyond_the_leaders_backlog_resyncs_in_full` covers a full
/// resync.
#[tokio::test]
async fn a_replica_resyncs_after_its_link_breaks() {
    let leader_port = common::start_server(None);
    let cut = Arc::new(Notify::new());
    let gate = Arc::new(Semaphore::new(1));
    let proxy_port = proxy(leader_port, Arc::clone(&cut), Arc::clone(&gate)).await;
    let replica_port = common::start_server(Some(proxy_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    assert_eq!(wait_for_key(&mut replica, "before").await, bulk("1"));

    // The replica connects again at once, so it is held at the gate.
    cut.notify_waiters();
    wait_for_link_status(&mut replica, "master_link_status:down").await;
    assert_eq!(leader.call(&["SET", "during", "2"]).await, ok());
    assert_eq!(leader.call(&["DEL", "before"]).await, int(1));
    gate.add_permits(1);

    wait_for_link_status(&mut replica, "master_link_status:up").await;
    assert_eq!(wait_for_key(&mut replica, "during").await, bulk("2"));
    assert_eq!(replica.call(&["GET", "before"]).await, Value::Null);
    // The stream after the resync reaches it too.
    assert_eq!(leader.call(&["SET", "after", "3"]).await, ok());
    assert_eq!(wait_for_key(&mut replica, "after").await, bulk("3"));
    leader.finish().await;
    replica.finish().await;
}

/// The smallest backlog a leader keeps, as Redis raises a smaller
/// `repl-backlog-size` to it.
const BACKLOG_MIN: usize = 16 * 1024;

/// A write more than a `BACKLOG_MIN` backlog keeps, with the whole chunks
/// it keeps beyond that.
const BEYOND_BACKLOG: usize = 256 * 1024;

/// A leader keeps a backlog from its first replica on, as Redis does, so a
/// replica whose link breaks continues from it: no new snapshot, the
/// writes made meanwhile, the same replication ID, and `WAIT` counts it
/// once it acknowledges the continued stream. `INFO` reports the backlog.
#[tokio::test]
async fn a_replica_continues_from_the_leaders_backlog() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(info_field(&mut leader, "repl_backlog_active").await, "0");
    assert_eq!(
        info_field(&mut leader, "repl_backlog_first_byte_offset").await,
        "0"
    );
    assert_eq!(
        info_field(&mut leader, "repl_backlog_size").await,
        "1048576"
    );
    assert_eq!(
        leader.call(&["CONFIG", "GET", "repl-backlog-size"]).await,
        array(vec![bulk("repl-backlog-size"), bulk("1048576")])
    );
    assert_eq!(
        leader.call(&["CONFIG", "GET", "repl-backlog-ttl"]).await,
        array(vec![bulk("repl-backlog-ttl"), bulk("3600")])
    );
    assert_eq!(leader.call(&["SET", "unsynced", "1"]).await, ok());
    let start = info_field(&mut leader, "master_repl_offset").await;
    let replid = info_field(&mut leader, "master_replid").await;

    let cut = Arc::new(Notify::new());
    let gate = Arc::new(Semaphore::new(1));
    let proxy_port = proxy(leader_port, Arc::clone(&cut), Arc::clone(&gate)).await;
    let mut replica = Client::connect(common::start_server(Some(proxy_port))).await;
    wait_for_link_status(&mut replica, "master_link_status:up").await;
    // Begun at the offset of the first replica's snapshot, under the ID
    // the leader had.
    assert_eq!(info_field(&mut leader, "repl_backlog_active").await, "1");
    let first: usize = start.parse().unwrap();
    assert_eq!(
        info_field(&mut leader, "repl_backlog_first_byte_offset").await,
        (first + 1).to_string()
    );
    assert_eq!(info_field(&mut leader, "master_replid").await, replid);
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    assert_eq!(wait_for_key(&mut replica, "before").await, bulk("1"));

    cut.notify_waiters();
    wait_for_link_status(&mut replica, "master_link_status:down").await;
    wait_for_replicas(&mut leader, 0).await;
    assert_eq!(leader.call(&["SET", "during", "2"]).await, ok());
    assert_eq!(leader.call(&["DEL", "before"]).await, int(1));
    gate.add_permits(1);

    wait_for_link_status(&mut replica, "master_link_status:up").await;
    assert_eq!(wait_for_key(&mut replica, "during").await, bulk("2"));
    assert_eq!(replica.call(&["GET", "before"]).await, Value::Null);
    assert_eq!(replica.call(&["GET", "unsynced"]).await, bulk("1"));
    // Continued, so the leader took no second snapshot.
    assert_eq!(info_field(&mut leader, "rdb_saves").await, "1");
    assert_eq!(info_field(&mut replica, "master_replid").await, replid);
    let offset: usize = info_field(&mut leader, "master_repl_offset")
        .await
        .parse()
        .unwrap();
    let histlen: usize = info_field(&mut leader, "repl_backlog_histlen")
        .await
        .parse()
        .unwrap();
    assert_eq!(first + histlen, offset);

    assert_eq!(leader.call(&["SET", "after", "3"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(replica.call(&["GET", "after"]).await, bulk("3"));
    let offset = info_field(&mut leader, "master_repl_offset").await;
    wait_for_info(&mut replica, "master_repl_offset", &offset).await;
    leader.finish().await;
    replica.finish().await;
}

/// A replica that falls further behind than the leader's backlog keeps
/// resyncs in full, takes the writes made meanwhile from the new
/// snapshot, and goes on with the stream after it.
#[tokio::test]
async fn a_replica_beyond_the_leaders_backlog_resyncs_in_full() {
    let leader_port = common::start_server_with_backlog(BACKLOG_MIN);
    let cut = Arc::new(Notify::new());
    // The first connection goes through; the reconnect waits for a permit.
    let gate = Arc::new(Semaphore::new(1));
    let proxy_port = proxy(leader_port, Arc::clone(&cut), Arc::clone(&gate)).await;
    let mut replica = Client::connect(common::start_server(Some(proxy_port))).await;
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    assert_eq!(wait_for_key(&mut replica, "before").await, bulk("1"));
    assert_eq!(
        info_field(&mut leader, "repl_backlog_size").await,
        BACKLOG_MIN.to_string()
    );

    cut.notify_waiters();
    wait_for_link_status(&mut replica, "master_link_status:down").await;
    let big = "x".repeat(BEYOND_BACKLOG);
    assert_eq!(leader.call(&["SET", "during", &big]).await, ok());
    assert_eq!(leader.call(&["DEL", "before"]).await, int(1));
    gate.add_permits(1);

    wait_for_link_status(&mut replica, "master_link_status:up").await;
    assert_eq!(wait_for_key(&mut replica, "during").await, bulk(&big));
    assert_eq!(replica.call(&["GET", "before"]).await, Value::Null);
    assert_eq!(info_field(&mut leader, "rdb_saves").await, "2");
    assert_eq!(leader.call(&["SET", "after", "3"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(replica.call(&["GET", "after"]).await, bulk("3"));
    leader.finish().await;
    replica.finish().await;
}

/// Poll the leader until `INFO` reports `count` connected replicas.
async fn wait_for_replicas(leader: &mut Client, count: usize) {
    for _ in 0..POLLS {
        if info_field(leader, "connected_slaves").await == count.to_string() {
            return;
        }
        sleep(POLL_INTERVAL).await;
    }
    panic!("the leader never had {count} replicas");
}

/// A replica that reconnects too far behind for the leader's backlog while
/// the leader encodes a snapshot for another joins that encoding rather than starting its own, keeps serving
/// its old data until it arrives, and then follows the stream like the
/// other replica.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn a_reconnecting_replica_joins_a_snapshot_being_encoded() {
    let hold = Arc::new(Mutex::new(()));
    let leader_port = common::start_server_with_hub(None, {
        let hold = Arc::clone(&hold);
        move || {
            let hub = ReplicationHub::default().with_encoding_held(hold);
            let ttl = hub.backlog_ttl();
            hub.with_backlog(BACKLOG_MIN, ttl)
        }
    });
    let mut leader = Client::connect(leader_port).await;
    let cut = Arc::new(Notify::new());
    // The first connection goes through; the reconnect waits for a permit.
    let gate = Arc::new(Semaphore::new(1));
    let proxy_port = proxy(leader_port, Arc::clone(&cut), Arc::clone(&gate)).await;
    let mut first = Client::connect(common::start_server(Some(proxy_port))).await;
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    assert_eq!(wait_for_key(&mut first, "before").await, bulk("1"));

    let encoding_held = hold.lock().unwrap();
    let mut second = Client::connect(common::start_server(Some(leader_port))).await;
    wait_for_replicas(&mut leader, 2).await;
    cut.notify_waiters();
    wait_for_link_status(&mut first, "master_link_status:down").await;
    // Once the leader has dropped the first replica, let it back in while
    // the second's snapshot encodes.
    wait_for_replicas(&mut leader, 1).await;
    // More than the backlog keeps, so the first cannot continue.
    let during = "2".repeat(BEYOND_BACKLOG);
    assert_eq!(leader.call(&["SET", "during", &during]).await, ok());
    gate.add_permits(1);
    wait_for_replicas(&mut leader, 2).await;
    assert_eq!(first.call(&["GET", "before"]).await, bulk("1"));
    assert_eq!(link_status(&mut first).await, "master_link_status:down");
    drop(encoding_held);

    for replica in [&mut first, &mut second] {
        wait_for_link_status(replica, "master_link_status:up").await;
        assert_eq!(wait_for_key(replica, "during").await, bulk(&during));
        assert_eq!(replica.call(&["GET", "before"]).await, bulk("1"));
    }
    // One snapshot for the first sync, and one shared by both resyncs.
    assert_eq!(info_field(&mut leader, "rdb_saves").await, "2");
    assert_eq!(leader.call(&["SET", "after", "3"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "2", "5000"]).await, int(2));
    leader.finish().await;
    first.finish().await;
    second.finish().await;
}

/// Poll `server` until `field` in its `INFO` is `value`.
async fn wait_for_info(server: &mut Client, field: &str, value: &str) {
    for _ in 0..POLLS {
        if info_field(server, field).await == value {
            return;
        }
        sleep(POLL_INTERVAL).await;
    }
    let last = info_field(server, field).await;
    panic!("{field} never became {value}, it is {last}");
}

/// A replica passes its leader's stream on to its own replicas, which then
/// share its replication ID and offset, as in Redis. `INFO` on each reports
/// the ID and offset of the stream it has applied.
#[tokio::test]
async fn a_replica_passes_its_leaders_stream_to_its_replicas() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    let replica_port = common::start_server(Some(leader_port));
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(wait_for_key(&mut replica, "before").await, bulk("1"));
    let mut sub = Client::connect(common::start_server(Some(replica_port))).await;
    assert_eq!(wait_for_key(&mut sub, "before").await, bulk("1"));

    assert_eq!(leader.call(&["SET", "after", "2"]).await, ok());
    assert_eq!(leader.call(&["RPUSH", "l", "a", "b"]).await, int(2));
    assert_eq!(leader.call(&["DEL", "before"]).await, int(1));
    // Sent as a `MULTI` ... `EXEC` block, which goes on as it came and
    // counts in the offsets compared below.
    assert_eq!(leader.call(&["MULTI"]).await, ok());
    assert_eq!(leader.call(&["SET", "t1", "x"]).await, simple("QUEUED"));
    assert_eq!(leader.call(&["SET", "t2", "y"]).await, simple("QUEUED"));
    assert_eq!(leader.call(&["EXEC"]).await, array(vec![ok(), ok()]));
    assert_eq!(wait_for_key(&mut sub, "t2").await, bulk("y"));
    assert_eq!(sub.call(&["GET", "t1"]).await, bulk("x"));
    assert_eq!(sub.call(&["GET", "after"]).await, bulk("2"));
    assert_eq!(
        sub.call(&["LRANGE", "l", "0", "-1"]).await,
        array(vec![bulk("a"), bulk("b")])
    );
    assert_eq!(sub.call(&["GET", "before"]).await, Value::Null);

    let replid = info_field(&mut leader, "master_replid").await;
    let offset = info_field(&mut leader, "master_repl_offset").await;
    for server in [&mut replica, &mut sub] {
        wait_for_info(server, "master_repl_offset", &offset).await;
        assert_eq!(info_field(server, "master_replid").await, replid);
    }
    assert_eq!(info_field(&mut replica, "connected_slaves").await, "1");
    // As in Redis: a replica has no writes of its own to wait for.
    let wait = replica.call(&["WAIT", "1", "100"]).await;
    assert!(
        matches!(&wait, Value::Error(e) if e.starts_with("ERR WAIT cannot be used with replica")),
        "{wait:?}"
    );
    // The leader counts its own replica, not its replica's.
    assert_eq!(leader.call(&["WAIT", "2", "300"]).await, int(1));
    leader.finish().await;
    replica.finish().await;
    sub.finish().await;
}

/// A replica's replica whose link breaks continues from the replica's
/// backlog, without a new snapshot, and gets the writes made meanwhile.
#[tokio::test]
async fn a_replicas_replica_continues_from_its_backlog() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let cut = Arc::new(Notify::new());
    // The first connection goes through; the reconnect waits for a permit.
    let gate = Arc::new(Semaphore::new(1));
    let proxy_port = proxy(replica_port, Arc::clone(&cut), Arc::clone(&gate)).await;
    let mut replica = Client::connect(replica_port).await;
    // Linked first, so the one permitted connection is not refused.
    wait_for_link_status(&mut replica, "master_link_status:up").await;
    let mut sub = Client::connect(common::start_server(Some(proxy_port))).await;
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    assert_eq!(wait_for_key(&mut sub, "before").await, bulk("1"));
    assert_eq!(info_field(&mut replica, "rdb_saves").await, "1");

    cut.notify_waiters();
    wait_for_link_status(&mut sub, "master_link_status:down").await;
    assert_eq!(leader.call(&["SET", "during", "2"]).await, ok());
    assert_eq!(leader.call(&["DEL", "before"]).await, int(1));
    // Once the replica has both writes, so they must come from its
    // backlog, let its replica back in.
    let offset = info_field(&mut leader, "master_repl_offset").await;
    wait_for_info(&mut replica, "master_repl_offset", &offset).await;
    gate.add_permits(1);

    wait_for_link_status(&mut sub, "master_link_status:up").await;
    assert_eq!(wait_for_key(&mut sub, "during").await, bulk("2"));
    // Continued, so the replica took no second snapshot.
    assert_eq!(info_field(&mut replica, "rdb_saves").await, "1");
    assert_eq!(leader.call(&["SET", "after", "3"]).await, ok());
    assert_eq!(wait_for_key(&mut sub, "after").await, bulk("3"));
    // Applied before `after`, so gone by now.
    assert_eq!(sub.call(&["GET", "before"]).await, Value::Null);
    let offset = info_field(&mut leader, "master_repl_offset").await;
    wait_for_info(&mut sub, "master_repl_offset", &offset).await;
    leader.finish().await;
    replica.finish().await;
    sub.finish().await;
}

/// A replica that resyncs in full with its leader drops its own replicas,
/// so they resync with it too and do not keep a dataset it replaced.
#[tokio::test]
async fn a_replicas_full_resync_makes_its_replicas_resync() {
    let leader_port = common::start_server_with_backlog(BACKLOG_MIN);
    let cut = Arc::new(Notify::new());
    // The first connection goes through; the reconnect waits for a permit.
    let gate = Arc::new(Semaphore::new(1));
    let proxy_port = proxy(leader_port, Arc::clone(&cut), Arc::clone(&gate)).await;
    let replica_port = common::start_server(Some(proxy_port));
    let mut sub = Client::connect(common::start_server(Some(replica_port))).await;
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    assert_eq!(wait_for_key(&mut sub, "before").await, bulk("1"));

    cut.notify_waiters();
    wait_for_link_status(&mut replica, "master_link_status:down").await;
    // More than the leader's backlog keeps, so the replica resyncs in full.
    assert_eq!(
        leader
            .call(&["SET", "during", &"2".repeat(BEYOND_BACKLOG)])
            .await,
        ok()
    );
    assert_eq!(leader.call(&["DEL", "before"]).await, int(1));
    // After both writes, so the new snapshot's offset is past the end of
    // the replica's replica's stream.
    gate.add_permits(1);

    wait_for_link_status(&mut replica, "master_link_status:up").await;
    assert_eq!(
        wait_for_key(&mut sub, "during").await,
        bulk(&"2".repeat(BEYOND_BACKLOG))
    );
    assert_eq!(sub.call(&["GET", "before"]).await, Value::Null);
    // Its old stream ended before the new snapshot's offset, so it could
    // not continue, and took a second snapshot.
    wait_for_info(&mut replica, "rdb_saves", "2").await;
    assert_eq!(leader.call(&["SET", "after", "3"]).await, ok());
    assert_eq!(wait_for_key(&mut sub, "after").await, bulk("3"));
    let offset = info_field(&mut leader, "master_repl_offset").await;
    wait_for_info(&mut sub, "master_repl_offset", &offset).await;
    leader.finish().await;
    replica.finish().await;
    sub.finish().await;
}

/// When its leader continues under a new replication ID, a replica drops
/// its own replicas so they learn it. They continue under the old ID, up
/// to where it ended, without a new snapshot.
#[tokio::test]
async fn a_replicas_replicas_learn_a_new_replication_id() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut replica = Client::connect(replica_port).await;
    let conn = full_resync(&leader, &encode(&["SET", "foo", "bar"])).await;
    let mut sub = Client::connect(common::start_server(Some(replica_port))).await;
    assert_eq!(wait_for_key(&mut sub, "foo").await, bulk("bar"));
    assert_eq!(info_field(&mut sub, "master_replid").await, "0123");
    let offset = info_field(&mut replica, "master_repl_offset").await;
    wait_for_info(&mut sub, "master_repl_offset", &offset).await;

    drop(conn);
    let (conn, _) = timeout(Duration::from_secs(5), leader.accept())
        .await
        .expect("the replica reconnects")
        .unwrap();
    let mut conn = Client::from(conn);
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n+CONTINUE 4567\r\n".to_vec();
    burst.extend(encode(&["SET", "baz", "qux"]));
    conn.raw_write(&burst).await;

    wait_for_info(&mut replica, "master_replid", "4567").await;
    wait_for_info(&mut sub, "master_replid", "4567").await;
    assert_eq!(wait_for_key(&mut sub, "baz").await, bulk("qux"));
    assert_eq!(info_field(&mut replica, "rdb_saves").await, "1");
    replica.finish().await;
    sub.finish().await;
}

/// A replica refuses `PSYNC` while it has no synced link to its leader, as
/// Redis does, and serves it once the link is up, under its leader's ID.
#[tokio::test]
async fn a_replica_serves_psync_only_with_its_link_up() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut sub = Client::connect(replica_port).await;
    assert_eq!(
        sub.call(&["PSYNC", "?", "-1"]).await,
        Value::Error("NOMASTERLINK Can't SYNC while not connected with my master".to_owned())
    );
    sub.finish().await;

    let _conn = full_resync(&leader, &encode(&["SET", "foo", "bar"])).await;
    let mut sub = Client::connect(replica_port).await;
    sub.send(&["PSYNC", "?", "-1"]).await;
    let offset =
        100 + encode(&["SET", "foo", "bar"]).len() + encode(&["REPLCONF", "GETACK", "*"]).len();
    sub.expect_raw(format!("+FULLRESYNC 0123 {offset}\r\n"))
        .await;
}

/// A replica's replica that syncs while the leader's stream is in another
/// database starts in that database, which the snapshot records, as Redis'
/// `repl-stream-db` does: the leader's `SELECT` came before the snapshot.
#[tokio::test]
async fn a_replicas_replica_starts_in_the_streams_database() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut stream = encode(&["SELECT", "1"]);
    stream.extend(encode(&["SET", "in1", "x"]));
    let mut conn = full_resync(&leader, &stream).await;
    let mut sub = Client::connect(common::start_server(Some(replica_port))).await;
    assert_eq!(wait_for_key(&mut sub, "str").await, bulk("hello"));

    let mut more = encode(&["SET", "also1", "x"]);
    more.extend(encode(&["SELECT", "0"]));
    more.extend(encode(&["SET", "in0", "y"]));
    conn.raw_write(&more).await;
    assert_eq!(wait_for_key(&mut sub, "in0").await, bulk("y"));
    for key in ["in1", "also1"] {
        assert_eq!(sub.call(&["GET", key]).await, Value::Null, "{key}");
    }
    sub.finish().await;
}

/// The `PING` a leader sends into an idle replication stream.
const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

/// A short `repl-ping-replica-period` for tests.
const SHORT_PING_PERIOD: Duration = Duration::from_millis(100);

/// Start a leader that pings its replicas every `SHORT_PING_PERIOD`.
fn start_pinging_leader() -> u16 {
    common::start_server_with_hub(None, || {
        ReplicationHub::default().with_ping_period(SHORT_PING_PERIOD)
    })
}

/// Read a full resync's snapshot from a fake replica that has read
/// `FULLRESYNC`: the rest of that line, the newlines sent while the
/// snapshot encodes, and the snapshot. Return the offset it was taken at.
async fn read_snapshot(replica: &mut Client) -> usize {
    let line = String::from_utf8(replica.read_until(b"\r\n").await).unwrap();
    let offset = line.split_whitespace().last().unwrap().parse().unwrap();
    replica.read_until(b"$").await;
    let len = String::from_utf8(replica.read_until(b"\r\n").await).unwrap();
    replica.read_exact(len.trim_end().parse().unwrap()).await;
    offset
}

/// `field` from a server's `INFO`, as a number.
async fn info_number(server: &mut Client, field: &str) -> usize {
    info_field(server, field).await.parse().unwrap()
}

/// A leader whose stream carries nothing pings its replicas every
/// `repl-ping-replica-period`, as Redis does. The `PING` goes into the
/// stream, so it counts in the offset.
#[tokio::test]
async fn a_leader_pings_an_idle_replica() {
    let leader_port = start_pinging_leader();
    let mut replica = fake_replica(leader_port).await;
    let start = read_snapshot(&mut replica).await;
    replica.expect_raw(PING).await;
    replica.expect_raw(PING).await;

    let mut leader = Client::connect(leader_port).await;
    let offset = info_number(&mut leader, "master_repl_offset").await;
    assert!(offset >= start + 2 * PING.len(), "{start} {offset}");
    assert_eq!((offset - start) % PING.len(), 0, "{start} {offset}");
    leader.finish().await;

    // Redis' default, in seconds.
    let mut other = Client::connect(common::start_server(None)).await;
    assert_eq!(
        other
            .call(&["CONFIG", "GET", "repl-ping-replica-period"])
            .await,
        array(vec![bulk("repl-ping-replica-period"), bulk("10")])
    );
    other.finish().await;
}

/// `CONFIG GET repl-timeout` reports the replication timeout in seconds:
/// Redis' default, or the one the server was given.
#[tokio::test]
async fn config_get_reports_the_repl_timeout() {
    let mut default = Client::connect(common::start_server(None)).await;
    assert_eq!(
        default.call(&["CONFIG", "GET", "repl-timeout"]).await,
        array(vec![bulk("repl-timeout"), bulk("60")])
    );
    default.finish().await;

    let port = common::start_server_with_repl_timeout(Duration::from_secs(5));
    let mut set = Client::connect(port).await;
    assert_eq!(
        set.call(&["CONFIG", "GET", "REPL-TIMEOUT"]).await,
        // As Redis echoes a name without glob characters as given.
        array(vec![bulk("REPL-TIMEOUT"), bulk("5")])
    );
    set.finish().await;
}

/// A synced replica whose leader goes silent without closing the link, as
/// over a half-open connection, drops it once nothing has arrived for the
/// replication timeout, and connects again.
#[tokio::test]
async fn a_replica_drops_a_leader_that_goes_silent() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_port = leader.local_addr().unwrap().port();
    // Long enough that the checks below fit well inside it, and that the
    // pings keep the link up through a held-up test thread.
    let repl_timeout = LOADED_REPL_TIMEOUT;
    let replica_port = common::start_replica_with_repl_timeout(leader_port, repl_timeout);
    let mut replica = Client::connect(replica_port).await;
    let mut silent = full_resync(&leader, &encode(&["SET", "foo", "bar"])).await;
    // The timeout runs from the last bytes received, so pings keep the
    // link up well past it.
    let mut last_sent = Instant::now();
    for _ in 0..6 {
        sleep(repl_timeout / 4).await;
        // Taken before the write, as the replica can read the ping, and
        // so start its timeout, before the write returns.
        last_sent = Instant::now();
        silent.raw_write(PING).await;
    }
    assert_eq!(link_status(&mut replica).await, "master_link_status:up");
    let last_io: u64 = info_field(&mut replica, "master_last_io_seconds_ago")
        .await
        .parse()
        .unwrap();
    assert!(last_io < repl_timeout.as_secs(), "{last_io}");

    let (retried, _) = timeout(Duration::from_secs(5), leader.accept())
        .await
        .expect("the replica drops the silent leader and connects again")
        .unwrap();
    let silence = last_sent.elapsed();
    assert!(silence >= repl_timeout, "{silence:?}");
    Client::from(retried).read_until(&encode(&["PING"])).await;
    // The silent link was closed rather than left open.
    let (_, end) = silent.read_to_close().await;
    assert!(end.is_ok(), "{end:?}");
    wait_for_link_status(&mut replica, "master_link_status:down").await;
    assert_eq!(
        info_field(&mut replica, "master_last_io_seconds_ago").await,
        "-1"
    );
    assert_eq!(replica.call(&["GET", "foo"]).await, bulk("bar"));
    replica.finish().await;
}

/// An idle link stays up well past the replica's replication timeout, as
/// the leader's pings keep it alive. The replica applies them, so its
/// offset moves on with the leader's.
#[tokio::test]
async fn an_idle_link_is_kept_by_the_leaders_pings() {
    let repl_timeout = LOADED_REPL_TIMEOUT;
    let leader_port = start_pinging_leader();
    let replica_port = common::start_replica_with_repl_timeout(leader_port, repl_timeout);
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(leader.call(&["SET", "a", "1"]).await, ok());
    wait_for_key(&mut replica, "a").await;
    let synced = info_number(&mut replica, "master_repl_offset").await;

    // A reconnect would leave the link down for a second, which this sees.
    let idle = Instant::now();
    while idle.elapsed() < repl_timeout * 2 {
        assert_eq!(link_status(&mut replica).await, "master_link_status:up");
        sleep(Duration::from_millis(50)).await;
    }
    // Whole seconds, so after a stall the pings not yet read may leave it
    // at 1, though still within the timeout.
    let ago = info_number(&mut replica, "master_last_io_seconds_ago").await;
    assert!(ago < repl_timeout.as_secs().try_into().unwrap(), "{ago}");
    assert_eq!(info_field(&mut leader, "rdb_saves").await, "1");
    let offset = info_number(&mut replica, "master_repl_offset").await;
    assert!(offset > synced, "{synced} {offset}");
    assert_eq!((offset - synced) % PING.len(), 0, "{synced} {offset}");

    assert_eq!(leader.call(&["SET", "b", "2"]).await, ok());
    assert_eq!(wait_for_key(&mut replica, "b").await, bulk("2"));
    leader.finish().await;
    replica.finish().await;
}

/// A replica of a replica gets the leader's pings, passed on as they came,
/// and none from the replica in between, so offsets agree along the chain,
/// as in Redis.
#[tokio::test]
async fn a_chained_replica_relays_the_leaders_pings() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_port = leader.local_addr().unwrap().port();
    // Short, so it would send pings of its own well within the test.
    let replica_port = common::start_server_with_hub(Some(leader_port), || {
        ReplicationHub::default().with_ping_period(Duration::from_millis(50))
    });
    let mut conn = full_resync(&leader, &encode(&["SET", "foo", "bar"])).await;
    let mut sub = fake_replica(replica_port).await;
    let start = read_snapshot(&mut sub).await;

    conn.raw_write(PING).await;
    sub.expect_raw(PING).await;
    sleep(Duration::from_millis(300)).await;
    let more = sub.try_read();
    assert!(
        matches!(&more, Err(e) if e.kind() == io::ErrorKind::WouldBlock),
        "the replica sent more than its leader's PING: {more:?}"
    );
    conn.raw_write(PING).await;
    sub.expect_raw(PING).await;

    let mut replica = Client::connect(replica_port).await;
    let offset = (start + 2 * PING.len()).to_string();
    wait_for_info(&mut replica, "master_repl_offset", &offset).await;
    replica.finish().await;
}

/// A replica whose leader stops reading and then goes silent drops the
/// link even while an acknowledgement waits on a full socket.
#[tokio::test]
async fn a_replica_drops_a_leader_that_stops_reading() {
    // A small receive buffer, so the acknowledgements fill it, and the
    // replica's send buffer, after a small part of the burst below. With
    // the kernel's own sizing, it could take most of the burst, which the
    // replica would then have to read and acknowledge before it stalls.
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(64 * 1024).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let leader = socket.listen(16).unwrap();
    let leader_port = leader.local_addr().unwrap().port();
    let replica_port = common::start_replica_with_repl_timeout(leader_port, LOADED_REPL_TIMEOUT);
    let mut conn = full_resync(&leader, &encode(&["SET", "foo", "bar"])).await;
    // Far more acknowledgements than the socket buffers hold, none read.
    let burst = encode(&["REPLCONF", "GETACK", "*"]).repeat(1_000_000);
    // Held open, so the replica drops the link because the leader is
    // silent, not because it closed.
    let stalled = tokio::spawn(async move {
        let _ = conn.try_raw_write(&burst).await;
        std::future::pending::<()>().await;
    });

    let (retried, _) = timeout(Duration::from_secs(20), leader.accept())
        .await
        .expect("the replica drops the leader and connects again")
        .unwrap();
    Client::from(retried).read_until(&encode(&["PING"])).await;
    stalled.abort();
    Client::connect(replica_port).await.finish().await;
}

/// A replica with an AOF goes on reading, applying and acknowledging its
/// leader's stream while its AOF restarts after a full resync, as a Redis
/// replica does while its AOF rewrite runs in a child. Held past the
/// leader's `repl-timeout`, the restart neither gets the replica dropped
/// nor loses or repeats a write: the new AOF is the snapshot followed by
/// exactly the writes applied after it, so it replays to the leader's
/// dataset. A replica of the replica may sync from it meanwhile.
#[tokio::test]
// The lock is what holds up the replica's restart, on another thread.
#[allow(clippy::await_holding_lock)]
async fn a_replica_keeps_its_link_while_its_aof_restarts() {
    let repl_timeout = Duration::from_secs(2);
    let leader_port = common::start_server_with_repl_timeout(repl_timeout);
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    assert_eq!(leader.call(&["RPUSH", "l", "a", "b"]).await, int(2));

    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let restart_held = hold.lock().unwrap();
    let replica_port = common::start_replica_with_aof_restart_held(
        leader_port,
        dir.path().to_owned(),
        Arc::clone(&hold),
    );
    let mut replica = Client::connect(replica_port).await;
    // The snapshot is loaded, so the restart has begun, and waits.
    assert_eq!(wait_for_key(&mut replica, "before").await, bulk("1"));
    assert_eq!(leader.call(&["SET", "during", "2"]).await, ok());
    assert_eq!(leader.call(&["DEL", "before"]).await, int(1));
    assert_eq!(leader.call(&["RPUSH", "l", "c"]).await, int(3));
    assert_eq!(wait_for_key(&mut replica, "during").await, bulk("2"));
    let mut sub = Client::connect(common::start_server(Some(replica_port))).await;
    assert_eq!(wait_for_key(&mut sub, "during").await, bulk("2"));

    sleep(repl_timeout * 2).await;
    assert_eq!(leader.call(&["MULTI"]).await, ok());
    assert_eq!(leader.call(&["SET", "t1", "x"]).await, simple("QUEUED"));
    assert_eq!(leader.call(&["SET", "t2", "y"]).await, simple("QUEUED"));
    assert_eq!(leader.call(&["EXEC"]).await, array(vec![ok(), ok()]));
    assert_eq!(wait_for_key(&mut replica, "t2").await, bulk("y"));
    // It acknowledges the leader's whole stream while still restarting.
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(
        info_field(&mut replica, "aof_rewrite_in_progress").await,
        "1"
    );
    drop(restart_held);

    assert_eq!(leader.call(&["SET", "after", "3"]).await, ok());
    assert_eq!(wait_for_key(&mut replica, "after").await, bulk("3"));
    assert_eq!(wait_for_key(&mut sub, "after").await, bulk("3"));
    // Kept all along: no second snapshot, no second replica.
    assert_eq!(info_field(&mut leader, "rdb_saves").await, "1");
    assert_eq!(info_field(&mut leader, "connected_slaves").await, "1");

    // The last write was logged as it was applied, and the restart ends
    // off the command thread.
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "0").await;
    let mut restored = Client::connect(common::start_server_from_aof(dir.path().to_owned())).await;
    for server in [&mut leader, &mut restored] {
        let mut keys = server.call(&["KEYS", "*"]).await;
        if let Value::Array(keys) = &mut keys {
            keys.sort_by_key(|key| format!("{key:?}"));
        }
        let expected = ["after", "during", "l", "t1", "t2"];
        assert_eq!(keys, array(expected.iter().map(|k| bulk(k)).collect()));
        for (key, value) in [("during", "2"), ("t1", "x"), ("t2", "y"), ("after", "3")] {
            assert_eq!(server.call(&["GET", key]).await, bulk(value), "{key}");
        }
        assert_eq!(
            server.call(&["LRANGE", "l", "0", "-1"]).await,
            array(vec![bulk("a"), bulk("b"), bulk("c")])
        );
    }
    leader.finish().await;
    replica.finish().await;
    sub.finish().await;
    restored.finish().await;
}

/// A replica whose link breaks while its AOF restarts still finishes the
/// restart, with the writes it applied meanwhile, so its AOF matches its
/// dataset and offset, and the next sync continues from there.
#[tokio::test]
// The lock is what holds up the replica's restart, on another thread.
#[allow(clippy::await_holding_lock)]
async fn a_replica_continues_after_its_link_breaks_during_its_aof_restart() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let restart_held = hold.lock().unwrap();
    let replica_port = common::start_replica_with_aof_restart_held(
        leader.local_addr().unwrap().port(),
        dir.path().to_owned(),
        Arc::clone(&hold),
    );
    let first = encode(&["SET", "foo", "bar"]);
    // Acknowledged while the restart waits.
    let synced = timeout(Duration::from_secs(5), full_resync(&leader, &first)).await;
    drop(synced.expect("the replica syncs"));
    // The link is down, and the restart still waits.
    let mut replica = Client::connect(replica_port).await;
    wait_for_link_status(&mut replica, "master_link_status:down").await;
    assert_eq!(
        info_field(&mut replica, "aof_rewrite_in_progress").await,
        "1"
    );
    drop(restart_held);

    let (conn, _) = timeout(Duration::from_secs(5), leader.accept())
        .await
        .expect("the replica reconnects")
        .unwrap();
    let mut conn = Client::from(conn);
    let offset = 100 + first.len() + encode(&["REPLCONF", "GETACK", "*"]).len();
    let second = encode(&["SET", "baz", "qux"]);
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n+CONTINUE\r\n".to_vec();
    burst.extend(&second);
    conn.raw_write(&burst).await;
    conn.read_until(&encode(&["PSYNC", "0123", &(offset + 1).to_string()]))
        .await;

    assert_eq!(wait_for_key(&mut replica, "baz").await, bulk("qux"));
    assert_eq!(
        info_field(&mut replica, "aof_rewrite_in_progress").await,
        "0"
    );
    let mut restored = Client::connect(common::start_server_from_aof(dir.path().to_owned())).await;
    for server in [&mut replica, &mut restored] {
        for (key, value) in [("foo", "bar"), ("baz", "qux"), ("str", "hello")] {
            assert_eq!(server.call(&["GET", key]).await, bulk(value), "{key}");
        }
    }
    replica.finish().await;
    restored.finish().await;
}

/// A replica queues a `MULTI` block from its leader until its `EXEC`, as a
/// Redis replica does. When the link drops inside the block, clients see
/// none of it, and the replica asks to continue from just before its
/// `MULTI`, so the leader sends the whole block again.
#[tokio::test]
async fn a_transaction_cut_short_applies_only_once_resent_whole() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut replica = Client::connect(replica_port).await;
    let first = encode(&["SET", "a", "1"]);
    let mut conn = full_resync(&leader, &first).await;
    // The GETACK that `full_resync` sent counts too.
    let before = 100 + first.len() + encode(&["REPLCONF", "GETACK", "*"]).len();

    let block = [
        encode(&["MULTI"]),
        encode(&["SET", "t1", "x"]),
        encode(&["RPUSH", "t2", "y"]),
        // ZADDs go as received, options included, and apply in order.
        encode(&["ZADD", "z", "1", "a"]),
        encode(&["ZADD", "z", "XX", "GT", "CH", "5", "a"]),
        encode(&["ZADD", "z", "NX", "9", "a", "2", "b"]),
        encode(&["EXEC"]),
    ]
    .concat();
    let exec_len = encode(&["EXEC"]).len();
    conn.raw_write(&block[..block.len() - exec_len]).await;
    // Once the replica has seen the close, it has read all that came first.
    drop(conn);
    wait_for_link_status(&mut replica, "master_link_status:down").await;
    for key in ["t1", "t2", "z"] {
        assert_eq!(replica.call(&["TYPE", key]).await, simple("none"), "{key}");
    }
    assert_eq!(
        info_field(&mut replica, "master_repl_offset").await,
        before.to_string()
    );

    let (conn, _) = timeout(Duration::from_secs(5), leader.accept())
        .await
        .expect("the replica reconnects")
        .unwrap();
    let mut conn = Client::from(conn);
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n+CONTINUE 0123\r\n".to_vec();
    burst.extend(&block);
    burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.raw_write(&burst).await;
    conn.read_until(&encode(&["PSYNC", "0123", &(before + 1).to_string()]))
        .await;
    let ack = (before + block.len()).to_string();
    conn.read_until(&common::ack(&ack)).await;
    assert_eq!(replica.call(&["GET", "t1"]).await, bulk("x"));
    assert_eq!(
        replica.call(&["LRANGE", "t2", "0", "-1"]).await,
        array(vec![bulk("y")])
    );
    assert_eq!(replica.call(&["ZSCORE", "z", "a"]).await, bulk("5"));
    assert_eq!(replica.call(&["ZSCORE", "z", "b"]).await, bulk("2"));
    replica.finish().await;
}

/// While a block is open, a replica acknowledges, reports and passes on
/// only the stream up to its `MULTI`, as a Redis replica's applied offset
/// stays there. Its replicas then never sync inside a transaction: one
/// that syncs meanwhile starts before the block, and all get the whole
/// block once its `EXEC` arrives, with offsets that match along the chain.
/// A block with an unknown command is discarded at `EXEC`, as Redis
/// discards a transaction that failed to queue, and a block that ends in
/// `DISCARD` applies nothing. Both are still passed on.
#[tokio::test]
async fn a_replicas_replicas_get_a_transaction_only_once_it_ends() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut replica = Client::connect(replica_port).await;
    let first = encode(&["SET", "foo", "bar"]);
    let mut conn = full_resync(&leader, &first).await;
    let before = 100 + first.len() + encode(&["REPLCONF", "GETACK", "*"]).len();
    let mut sub = Client::connect(common::start_server(Some(replica_port))).await;
    assert_eq!(wait_for_key(&mut sub, "foo").await, bulk("bar"));

    // The `WATCH`, refused inside a block without failing it, shows on a
    // monitor that the replica has read the start of the block. The ACK
    // with the offset before the block, which the write ahead of it makes
    // no earlier one carries, comes each second.
    let mut monitor = Client::connect(replica_port).await;
    assert_eq!(monitor.call(&["MONITOR"]).await, ok());
    let mut start = encode(&["SET", "marker", "1"]);
    let open = (before + start.len()).to_string();
    start.extend(encode(&["MULTI"]));
    start.extend(encode(&["SET", "t1", "x"]));
    start.extend(encode(&["WATCH", "t1"]));
    conn.raw_write(&start).await;
    monitor.read_until(b"\"WATCH\" \"t1\"").await;
    conn.read_until(&common::ack(&open)).await;
    assert_eq!(replica.call(&["TYPE", "t1"]).await, simple("none"));
    assert_eq!(info_field(&mut replica, "master_repl_offset").await, open);
    let mut late = Client::connect(common::start_server(Some(replica_port))).await;
    assert_eq!(wait_for_key(&mut late, "marker").await, bulk("1"));
    assert_eq!(info_field(&mut late, "master_repl_offset").await, open);
    assert_eq!(late.call(&["TYPE", "t1"]).await, simple("none"));

    let mut rest = Vec::new();
    for parts in [
        &["SET", "t2", "y"][..],
        // Applied at `EXEC`, and still in effect after it.
        &["SELECT", "1"],
        &["EXEC"],
        &["SET", "in1", "x"],
        &["SELECT", "0"],
        // Fails to queue, so its block changes nothing anywhere.
        &["MULTI"],
        &["SET", "t3", "z"],
        &["NOSUCHCOMMAND"],
        &["EXEC"],
        &["MULTI"],
        &["SET", "t4", "w"],
        &["DISCARD"],
        // A malformed `EXEC` ends its block unapplied, and a malformed
        // `MULTI` opens none.
        &["MULTI"],
        &["SET", "t5", "v"],
        &["EXEC", "extra"],
        &["MULTI", "extra"],
        &["SET", "t6", "v"],
        // A wrong number of arguments, or a command Redis never queues,
        // fails the whole block.
        &["MULTI"],
        &["SET", "t7"],
        &["SET", "t8", "v"],
        &["EXEC"],
        &["MULTI"],
        &["SET", "t9", "v"],
        &["PSYNC", "?", "-1"],
        &["EXEC"],
        &["SET", "after", "1"],
    ] {
        rest.extend(encode(parts));
    }
    conn.raw_write(&rest).await;
    let end = (before + start.len() + rest.len()).to_string();
    for server in [&mut replica, &mut sub, &mut late] {
        assert_eq!(wait_for_key(server, "after").await, bulk("1"));
        assert_eq!(server.call(&["GET", "t1"]).await, bulk("x"));
        assert_eq!(server.call(&["GET", "t2"]).await, bulk("y"));
        assert_eq!(server.call(&["GET", "t6"]).await, bulk("v"));
        for key in ["in1", "t3", "t4", "t5", "t7", "t8", "t9"] {
            assert_eq!(server.call(&["TYPE", key]).await, simple("none"), "{key}");
        }
        wait_for_info(server, "master_repl_offset", &end).await;
    }
    replica.finish().await;
    sub.finish().await;
    late.finish().await;
}

/// A `GETACK` inside a block from the leader is queued, as Redis queues
/// it, and answered when `EXEC` runs the block, with the offset before the
/// `MULTI`, where Redis' master client's applied offset stays until the
/// block ends. A block that ends in `DISCARD`, or that `EXEC` discards
/// because a command failed to queue, never answers it, as Redis never
/// runs it.
#[tokio::test]
async fn a_replica_answers_a_getack_inside_a_block_only_if_the_block_runs() {
    // Many, so the ACKs sent each second cannot make up the count.
    const GETACKS: usize = 100;
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut conn = full_resync(&leader, &[]).await;
    let getack = encode(&["REPLCONF", "GETACK", "*"]);

    let mut stream = Vec::new();
    let mut before_block = Vec::new();
    for (marker, failing, end) in [
        ("exec", None, "EXEC"),
        ("discard", None, "DISCARD"),
        ("aborted", Some("NOSUCHCOMMAND"), "EXEC"),
    ] {
        // A write ahead of each block gives it an offset of its own.
        stream.extend(encode(&["SET", marker, "1"]));
        before_block.push(100 + getack.len() + stream.len());
        stream.extend(encode(&["MULTI"]));
        stream.extend(failing.map_or_default(|name| encode(&[name])));
        stream.extend(getack.repeat(GETACKS));
        stream.extend(encode(&[end]));
    }
    stream.extend(encode(&["SET", "after", "1"]));
    let end = 100 + getack.len() + stream.len();
    stream.extend(&getack);
    conn.raw_write(&stream).await;
    let acks = conn.read_until(&common::ack(&end.to_string())).await;

    let count = |offset: usize| {
        let needle = common::ack(&offset.to_string());
        acks.windows(needle.len()).filter(|w| *w == needle).count()
    };
    let [exec, discard, aborted] = before_block[..] else {
        unreachable!("three blocks")
    };
    assert!(count(exec) >= GETACKS, "{} ACKs at EXEC", count(exec));
    assert!(
        count(discard) < GETACKS,
        "{} ACKs at DISCARD",
        count(discard)
    );
    assert!(
        count(aborted) < GETACKS,
        "{} ACKs at an aborted EXEC",
        count(aborted)
    );
}

/// With `appendfsync always`, a `GETACK` inside a block acknowledges, as
/// fsynced too, no further than the block's `MULTI`, as Redis' fsynced
/// offset moves past the block only after its `EXEC`. The block is still
/// fsynced: the next ACK covers it.
#[tokio::test]
async fn a_getack_inside_a_block_acknowledges_the_fsync_of_the_block_after_it() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let replica_port = common::start_server_with_aof_dir(
        Some(leader.local_addr().unwrap().port()),
        dir.path().to_owned(),
        AppendFsync::Always,
    );
    let mut conn = full_resync(&leader, &[]).await;
    let mut replica = Client::connect(replica_port).await;
    // Until the AOF restart of the full resync ends, nothing counts as
    // fsynced.
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "0").await;

    let getack = encode(&["REPLCONF", "GETACK", "*"]);
    let open = 100 + getack.len();
    let mut stream = encode(&["MULTI"]);
    stream.extend(encode(&["SET", "t", "1"]));
    stream.extend(&getack);
    stream.extend(encode(&["EXEC"]));
    let end = open + stream.len();
    stream.extend(&getack);
    conn.raw_write(&stream).await;
    let fack = |offset: usize| {
        let offset = offset.to_string();
        let mut frame = common::ack(&offset);
        frame.extend(&encode(&["FACK", &offset])[4..]);
        frame
    };
    // The ACKs sent each second may carry the first before the block is
    // even read: only the second shows the block fsynced.
    conn.read_until(&fack(open)).await;
    conn.read_until(&fack(end)).await;
}

/// After a stall longer than the replication timeout, a replica reads what
/// its leader sent meanwhile before it checks the timeout, as a Redis
/// replica's event loop reads before its cron checks it, so it keeps a
/// leader that pinged through the stall. The ACKs due by then go out
/// first, and their sends do not end the link either.
#[tokio::test]
async fn a_replica_keeps_a_leader_that_pinged_through_a_stall() {
    // Each stall leaves about three ACKs due, and each of those ended the
    // link half the time when the timeout won.
    const STALLS: usize = 3;
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server_with_config(|config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut replica = Client::connect(replica_port).await;
    let leader_port = leader.local_addr().unwrap().port().to_string();
    assert_eq!(
        replica
            .call(&["REPLICAOF", "127.0.0.1", &leader_port])
            .await,
        ok()
    );
    let mut conn = full_resync(&leader, &[]).await;
    // The leader pings throughout, on a task of its own, so the link only
    // goes silent while the replica stalls.
    let stop = Arc::new(Notify::new());
    let pinger = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move {
            let ping = encode(&["PING"]);
            let mut offset = 100 + encode(&["REPLCONF", "GETACK", "*"]).len();
            let mut ticks = tokio::time::interval(Duration::from_millis(100));
            loop {
                tokio::select! {
                    () = stop.notified() => return (conn, offset),
                    _ = ticks.tick() => {
                        conn.raw_write(&ping).await;
                        offset += ping.len();
                    }
                }
            }
        }
    });
    // Above the 1s minimum, so a loaded machine that holds up the pinger
    // or the replica for a second outside a stall does not end the link.
    assert_eq!(
        replica.call(&["CONFIG", "SET", "repl-timeout", "2"]).await,
        ok()
    );
    for _ in 0..STALLS {
        // The whole server stops, its link to the leader too, for longer
        // than the timeout. The reply comes after it, so it may take
        // longer than most on a loaded machine.
        replica.send(&["DEBUG", "SLEEP", "3"]).await;
        replica
            .read_until_within(b"+OK\r\n", Duration::from_secs(30))
            .await;
        assert_eq!(link_status(&mut replica).await, "master_link_status:up");
    }
    stop.notify_one();
    let (mut conn, offset) = pinger.await.unwrap();
    // Only a link still up acknowledges every ping.
    conn.raw_write(&encode(&["REPLCONF", "GETACK", "*"])).await;
    conn.read_until(&common::ack(&offset.to_string())).await;
}

/// A list keeps its quicklist nodes through the snapshot of a full resync,
/// as Redis saves each node: two packed nodes that would fit one listpack
/// together still make a quicklist on the replica, as on the leader.
#[tokio::test]
async fn a_quicklist_reaches_a_replica_as_a_quicklist() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let (big, a, b) = ("x".repeat(9000), "a".repeat(4090), "b".repeat(4084));
    assert_eq!(leader.call(&["RPUSH", "l", &big, &a]).await, int(2));
    assert_eq!(leader.call(&["RPUSH", "l", &b]).await, int(3));
    assert_eq!(leader.call(&["LPOP", "l"]).await, bulk(&big));
    let quicklist = bulk("quicklist");
    assert_eq!(leader.call(&["OBJECT", "ENCODING", "l"]).await, quicklist);

    // Started after the writes, so it gets the list in the snapshot.
    let mut replica = Client::connect(common::start_server(Some(leader_port))).await;
    wait_for_link_status(&mut replica, "master_link_status:up").await;
    assert_eq!(
        replica.call(&["LRANGE", "l", "0", "-1"]).await,
        array(vec![bulk(&a), bulk(&b)])
    );
    assert_eq!(replica.call(&["OBJECT", "ENCODING", "l"]).await, quicklist);
    leader.finish().await;
}

/// A command from the leader with the wrong number of arguments is refused
/// before it runs, as Redis' `processCommand` refuses its master client's:
/// neither applied, nor logged to the replica's AOF. It is still passed on
/// to the replica's own replicas, as Redis passes on its master's stream.
#[tokio::test]
async fn a_replica_neither_applies_nor_logs_a_command_of_the_wrong_arity() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let replica_port = common::start_server_with_aof_dir(
        Some(leader.local_addr().unwrap().port()),
        dir.path().to_owned(),
        AppendFsync::Always,
    );
    let synced = timeout(Duration::from_secs(5), full_resync(&leader, &[])).await;
    let mut conn = synced.expect("the replica syncs");
    let mut sub = fake_replica(replica_port).await;

    let mut stream = encode(&["INCR", "n", "extra"]);
    stream.extend(encode(&["SET", "lone"]));
    stream.extend(encode(&["SET", "applied-marker", "1"]));
    stream.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.raw_write(&stream).await;
    // Past the GETACK `full_resync` sent, and up to this one. With
    // `appendfsync always`, the AOF is written before the ACK goes out.
    let offset = 100 + stream.len();
    conn.read_until(&common::ack(&offset.to_string())).await;
    sub.read_until(&stream).await;

    let mut replica = Client::connect(replica_port).await;
    assert_eq!(replica.call(&["GET", "applied-marker"]).await, bulk("1"));
    assert_eq!(replica.call(&["GET", "n"]).await, Value::Null);
    // The AOF restart after the full resync may still remove old files.
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "0").await;
    let mut logged = Vec::new();
    for file in std::fs::read_dir(dir.path().join("appendonlydir")).unwrap() {
        logged.extend(std::fs::read(file.unwrap().path()).unwrap());
    }
    let has = |needle: &[u8]| logged.windows(needle.len()).any(|w| w == needle);
    assert!(has(b"applied-marker"));
    assert!(!has(b"extra"));
    assert!(!has(b"lone"));
    replica.finish().await;
}

/// The `omem` `CLIENT LIST` shows for the only replica.
async fn replica_omem(client: &mut Client) -> usize {
    let Value::Bulk(list) = client.call(&["CLIENT", "LIST", "TYPE", "replica"]).await else {
        panic!("CLIENT LIST failed");
    };
    let field = list.split(' ').find_map(|f| f.strip_prefix("omem="));
    field.expect("no replica listed").parse().unwrap()
}

/// As Redis counts the replication buffer a replica has yet to take in its
/// `omem`, the stream queued for a replica that stopped reading shows there,
/// and in `MEMORY STATS`' `clients.slaves`.
#[tokio::test]
async fn a_replica_that_stops_reading_shows_its_queued_stream_in_omem() {
    const VALUE: usize = 1024 * 1024;
    const WRITES: usize = 48;
    let leader_port = common::start_server(None);
    // Reads no more, so the stream piles up on the leader once the
    // sockets' buffers are full.
    let _replica = fake_replica(leader_port).await;
    let mut client = Client::connect(leader_port).await;
    let value = "x".repeat(VALUE);
    for i in 0..WRITES {
        assert_eq!(client.call(&["SET", &format!("k{i}"), &value]).await, ok());
    }
    // The replica never reads, so its socket's buffers do not grow to take
    // anywhere near half of it.
    let omem = replica_omem(&mut client).await;
    assert!(omem >= VALUE * WRITES / 2, "omem={omem}");
    let Value::Array(stats) = client.call(&["MEMORY", "STATS"]).await else {
        panic!("MEMORY STATS failed");
    };
    let slaves = stats
        .iter()
        .position(|field| *field == bulk("clients.slaves"))
        .map(|i| stats[i + 1].clone());
    let Some(Value::Integer(slaves)) = slaves else {
        panic!("no clients.slaves");
    };
    assert!(
        usize::try_from(slaves).unwrap() >= omem,
        "clients.slaves={slaves}"
    );
}

/// `master_repl_offset` from `INFO replication`.
async fn offset(client: &mut Client) -> u64 {
    let line = repl_offset(client).await;
    line.trim_start_matches("master_repl_offset:")
        .trim()
        .parse()
        .expect("an offset")
}

/// As Redis postpones its master client like any other: a replica paused
/// for writes applies, passes on and acknowledges none of its leader's
/// stream until the pause ends, while its clients still read.
#[tokio::test]
async fn a_replica_paused_for_writes_holds_its_leaders_stream() {
    let (mut leader, mut replica) = leader_and_replica().await;
    // So the stream's `SELECT`, which a pause of writes does not hold,
    // goes before the pause.
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    let before = offset(&mut replica).await;
    assert_eq!(
        replica.call(&["CLIENT", "PAUSE", "20000", "WRITE"]).await,
        ok()
    );
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "300"]).await, int(0));
    assert_eq!(replica.call(&["GET", "k"]).await, Value::Null);
    assert_eq!(offset(&mut replica).await, before);

    assert_eq!(replica.call(&["CLIENT", "UNPAUSE"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(replica.call(&["GET", "k"]).await, bulk("v"));
    leader.finish().await;
    replica.finish().await;
}

/// A replica paused for every command holds its leader's stream too, and
/// catches up once the pause times out. Timed out, as `CLIENT UNPAUSE`
/// waits for the pause too.
#[tokio::test]
async fn a_replica_paused_for_all_commands_catches_up_once_the_pause_ends() {
    let (mut leader, mut replica) = leader_and_replica().await;
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(
        replica.call(&["CLIENT", "PAUSE", "3000", "ALL"]).await,
        ok()
    );
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "300"]).await, int(0));
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(replica.call(&["GET", "k"]).await, bulk("v"));
    leader.finish().await;
    replica.finish().await;
}

/// As Redis' `beforeSleep`, a leader paused for writes holds the `GETACK`
/// of `WAIT` and `WAITAOF`, which would move its offset, and sends one for
/// them all once the pause ends.
#[tokio::test]
async fn a_leader_paused_for_writes_sends_one_getack_once_the_pause_ends() {
    // `REPLCONF GETACK *`.
    const GETACK: u64 = 37;
    let (mut leader, replica) = leader_and_replica().await;
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    let before = offset(&mut leader).await;
    assert_eq!(
        leader.call(&["CLIENT", "PAUSE", "20000", "WRITE"]).await,
        ok()
    );
    // More replicas than there are, so each asks for acknowledgements.
    assert_eq!(leader.call(&["WAIT", "2", "100"]).await, int(1));
    let waitaof = leader.call(&["WAITAOF", "0", "2", "100"]).await;
    assert!(!waitaof.is_error(), "{waitaof:?}");
    assert_eq!(leader.call(&["WAIT", "2", "100"]).await, int(1));
    assert_eq!(offset(&mut leader).await, before);

    assert_eq!(leader.call(&["CLIENT", "UNPAUSE"]).await, ok());
    for attempt in 0.. {
        assert!(attempt < 100, "the GETACK never went out");
        if offset(&mut leader).await == before + GETACK {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    // One, not one for each.
    sleep(Duration::from_millis(200)).await;
    assert_eq!(offset(&mut leader).await, before + GETACK);
    leader.finish().await;
    replica.finish().await;
}

/// As a Redis replica counts the ACKs it sends its leader in its master
/// client's `tot-net-out`, and nothing of the handshake before the sync,
/// as that client starts with the sync.
#[tokio::test]
async fn a_replicas_acks_count_as_its_master_clients_output() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut conn = Client::from(leader.accept().await.unwrap().0);
    // The handshake's replies, which the replica reads one at a time.
    conn.raw_write(b"+PONG\r\n+OK\r\n+OK\r\n").await;
    conn.read_until(&encode(&["PSYNC", "?", "-1"])).await;
    let mut burst = format!("+FULLRESYNC 0123 100\r\n${}\r\n", RDB.len()).into_bytes();
    burst.extend(RDB);
    burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.raw_write(&burst).await;
    // Every byte the replica sent since the sync, up to the first ACK
    // past the `GETACK`, so with its answer: ACKs of offset 100 or 137,
    // all of one length.
    let ack = encode(&["REPLCONF", "ACK", "100"]).len();
    let read = conn.read_until(&common::ack("137")).await.len();
    assert_eq!(read % ack, 0, "only ACKs since the sync");

    let mut replica = Client::connect(replica_port).await;
    let line = master_client(&mut replica)
        .await
        .expect("the link is listed");
    let out: usize = client_field(&line, "tot-net-out").parse().unwrap();
    // Those, and any unprompted ACK sent since.
    assert!(
        out >= read && out.is_multiple_of(ack),
        "tot-net-out={out}, read {read}"
    );
    replica.finish().await;
}

/// The value of `name` in a `CLIENT LIST` line.
fn client_field<'a>(line: &'a str, name: &str) -> &'a str {
    let prefix = format!("{name}=");
    line.split(' ')
        .find_map(|field| field.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("{name} in {line}"))
}

/// The replica's `CLIENT LIST TYPE MASTER`, a line or none.
async fn master_client(replica: &mut Client) -> Option<String> {
    let Value::Bulk(list) = replica.call(&["CLIENT", "LIST", "TYPE", "MASTER"]).await else {
        panic!("CLIENT LIST is not a bulk string");
    };
    let mut lines = list.lines().map(str::to_owned);
    let line = lines.next();
    assert!(lines.next().is_none(), "one link: {list}");
    line
}

/// As Redis lists its master client: a replica's synced link to its leader
/// is a client of type `master`, flagged `M`, running as no user, which
/// counts in `connected_clients` but not as a connection received.
#[tokio::test]
async fn a_replicas_leader_link_is_listed_as_its_master_client() {
    let (mut leader, mut replica) = leader_and_replica().await;
    assert_eq!(leader.call(&["SELECT", "3"]).await, ok());
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    let line = master_client(&mut replica)
        .await
        .expect("the link is listed");
    assert_eq!(client_field(&line, "flags"), "M");
    assert_eq!(client_field(&line, "user"), "(superuser)");
    assert_eq!(client_field(&line, "db"), "3");
    // The `GETACK` of the `WAIT`.
    assert_eq!(client_field(&line, "cmd"), "replconf");
    let leader_port = leader.peer_port().to_string();
    assert!(
        client_field(&line, "addr").ends_with(&format!(":{leader_port}")),
        "{line}"
    );
    assert!(client_field(&line, "tot-cmds").parse::<u64>().unwrap() >= 3);
    let id = client_field(&line, "id");
    let Value::Bulk(by_id) = replica.call(&["CLIENT", "LIST", "ID", id]).await else {
        panic!("CLIENT LIST ID is not a bulk string");
    };
    assert_eq!(by_id.lines().count(), 1, "{by_id}");
    assert_eq!(info_number(&mut replica, "connected_clients").await, 2);
    assert_eq!(
        info_number(&mut replica, "total_connections_received").await,
        1
    );
    // Not the default user's, so `USER` does not reach it.
    assert_eq!(
        replica
            .call(&["CLIENT", "KILL", "USER", "default", "SKIPME", "yes"])
            .await,
        int(0)
    );
    assert!(master_client(&mut replica).await.is_some());
    leader.finish().await;
    replica.finish().await;
}

/// As in Redis, `CLIENT KILL TYPE MASTER` drops the link, which connects
/// again at once and continues the stream, as the same client.
#[tokio::test]
async fn killing_the_master_client_reconnects_as_the_same_client() {
    let (mut leader, mut replica) = leader_and_replica().await;
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    let line = master_client(&mut replica)
        .await
        .expect("the link is listed");
    let id = client_field(&line, "id").to_owned();
    let laddr = client_field(&line, "laddr").to_owned();
    let replid = info_field(&mut replica, "master_replid").await;
    assert_eq!(
        replica.call(&["CLIENT", "KILL", "TYPE", "MASTER"]).await,
        int(1)
    );
    let start = Instant::now();
    let line = loop {
        assert!(start.elapsed() < Duration::from_secs(5), "never relinked");
        if let Some(line) = master_client(&mut replica).await {
            if client_field(&line, "laddr") != laddr {
                break line;
            }
        }
        sleep(Duration::from_millis(10)).await;
    };
    // Sooner than the second a failed attempt waits.
    assert!(start.elapsed() < Duration::from_millis(900));
    assert_eq!(client_field(&line, "id"), id);
    assert_eq!(info_field(&mut replica, "master_replid").await, replid);
    assert_eq!(leader.call(&["SET", "after", "1"]).await, ok());
    assert_eq!(wait_for_key(&mut replica, "after").await, bulk("1"));
    leader.finish().await;
    replica.finish().await;
}

/// `slave_read_repl_offset`, `slave_repl_offset` and `master_repl_offset`
/// from one `INFO replication`.
async fn replica_offsets(replica: &mut Client) -> (u64, u64, u64) {
    let Value::Bulk(info) = replica.call(&["INFO", "replication"]).await else {
        panic!("INFO is not a bulk string");
    };
    let field = |name: &str| -> u64 {
        let prefix = format!("{name}:");
        let value = info.lines().find_map(|l| l.strip_prefix(&prefix));
        value
            .unwrap_or_else(|| panic!("{name} in {info}"))
            .parse()
            .unwrap()
    };
    (
        field("slave_read_repl_offset"),
        field("slave_repl_offset"),
        field("master_repl_offset"),
    )
}

/// As Redis' master client's `read_reploff` and `reploff`: what a paused
/// replica reads of its leader's stream moves on, and what it applies
/// does not until the pause ends.
#[tokio::test]
async fn a_paused_replica_reports_the_offset_read_past_the_one_applied() {
    let (mut leader, mut replica) = leader_and_replica().await;
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    // Once the replica has read all the leader sent, `WAIT`'s `GETACK`
    // among it.
    let sent = info_number(&mut leader, "master_repl_offset").await as u64;
    let start = Instant::now();
    while replica_offsets(&mut replica).await != (sent, sent, sent) {
        assert!(start.elapsed() < Duration::from_secs(5), "never caught up");
        sleep(Duration::from_millis(10)).await;
    }
    let offset = sent;
    assert_eq!(
        replica.call(&["CLIENT", "PAUSE", "20000", "WRITE"]).await,
        ok()
    );
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    let sent = info_number(&mut leader, "master_repl_offset").await as u64;
    let start = Instant::now();
    while replica_offsets(&mut replica).await != (sent, offset, offset) {
        assert!(start.elapsed() < Duration::from_secs(5), "never read");
        sleep(Duration::from_millis(10)).await;
    }
    let line = master_client(&mut replica)
        .await
        .expect("the link is listed");
    assert_eq!(client_field(&line, "flags"), "Mb");
    assert_eq!(client_field(&line, "cmd"), "set");
    assert_eq!(replica.call(&["CLIENT", "UNPAUSE"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    let sent = info_number(&mut leader, "master_repl_offset").await as u64;
    let start = Instant::now();
    while replica_offsets(&mut replica).await != (sent, sent, sent) {
        assert!(start.elapsed() < Duration::from_secs(5), "never applied");
        sleep(Duration::from_millis(10)).await;
    }
    leader.finish().await;
    replica.finish().await;
}

/// Without a synced link, a replica reports 1 for both offsets, as Redis
/// without a master client, or the offset it has reached, if the next
/// link may continue from it, as Redis' cached master's.
#[tokio::test]
async fn a_replica_without_a_link_reports_its_cached_offsets_or_one() {
    // A leader that never answers, so the link stays in its handshake.
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_port = silent.local_addr().unwrap().port();
    let replica_port = common::start_server(Some(silent_port));
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(replica_offsets(&mut replica).await, (1, 1, 0));
    assert_eq!(
        info_field(&mut replica, "master_sync_in_progress").await,
        "0"
    );
    assert!(master_client(&mut replica).await.is_none());

    // A leader made a replica may continue its own stream.
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let offset = info_number(&mut leader, "master_repl_offset").await as u64;
    let port = silent_port.to_string();
    assert_eq!(leader.call(&["REPLICAOF", "127.0.0.1", &port]).await, ok());
    assert_eq!(replica_offsets(&mut leader).await, (offset, offset, offset));
    assert_ne!(offset, 1);
    // That cached client took the next ID, as Redis' does, though it is
    // not listed.
    let mut next = Client::connect(leader_port).await;
    assert_eq!(next.id().await, 3);
    assert!(master_client(&mut leader).await.is_none());
    next.finish().await;
    replica.finish().await;
    leader.finish().await;
}

/// The fields of a replica's `INFO replication` about its link, in order:
/// those after `role` and before `connected_slaves`.
async fn link_fields(replica: &mut Client) -> Vec<(String, String)> {
    let Value::Bulk(info) = replica.call(&["INFO", "replication"]).await else {
        panic!("INFO is not a bulk string");
    };
    info.lines()
        .skip_while(|l| !l.starts_with("role:"))
        .skip(1)
        .take_while(|l| !l.starts_with("connected_slaves:"))
        .map(|l| {
            let (name, value) = l.split_once(':').expect("a field");
            (name.to_owned(), value.to_owned())
        })
        .collect()
}

/// The names of `fields`, and the value of the one named `name`.
fn names(fields: &[(String, String)]) -> Vec<&str> {
    fields.iter().map(|(name, _)| name.as_str()).collect()
}

fn value<'a>(fields: &'a [(String, String)], name: &str) -> &'a str {
    let found = fields.iter().find(|(n, _)| n == name);
    &found.unwrap_or_else(|| panic!("{name} in {fields:?}")).1
}

/// Whether `seconds`, a count of seconds since something the test just
/// did, is no more than a loaded machine may take past it.
fn recent(seconds: &str) -> bool {
    (0..=5).contains(&seconds.parse::<i64>().unwrap())
}

/// Poll the replica until `done` holds for its link's fields, and return
/// them.
async fn wait_for_link_fields(
    replica: &mut Client,
    done: impl Fn(&[(String, String)]) -> bool,
) -> Vec<(String, String)> {
    for _ in 0..POLLS {
        let fields = link_fields(replica).await;
        if done(&fields) {
            return fields;
        }
        sleep(POLL_INTERVAL).await;
    }
    panic!("never reached: {:?}", link_fields(replica).await);
}

/// The fields every replica reports first, and those of its sync attempts
/// that follow them, as Redis 8.12 orders them.
const LINK_FIELDS: [&str; 11] = [
    "master_host",
    "master_port",
    "master_link_status",
    "master_last_io_seconds_ago",
    "master_sync_in_progress",
    "slave_read_repl_offset",
    "slave_repl_offset",
    "replica_full_sync_buffer_size",
    "replica_full_sync_buffer_peak",
    "master_current_sync_attempts",
    "master_total_sync_attempts",
];

/// The fields every replica reports last, after those of its link, as
/// Redis 8.12 orders them.
const REPLICA_FIELDS: [&str; 4] = [
    "total_disconnect_time_sec",
    "slave_priority",
    "slave_read_only",
    "replica_announced",
];

const TRANSFER_FIELDS: [&str; 5] = [
    "master_sync_total_bytes",
    "master_sync_read_bytes",
    "master_sync_left_bytes",
    "master_sync_perc",
    "master_sync_last_io_seconds_ago",
];

/// As Redis 8.12: a replica counts each attempt to connect to its leader,
/// reports the progress of the snapshot only while it comes, with a length
/// of -1 until the leader sends it, says how long its synced link has been
/// up, and, once one went down, how long ago, starting its count of
/// attempts again.
#[tokio::test]
async fn a_replica_reports_its_sync_attempts_and_the_snapshot_coming() {
    // A leader that drops each connection at once, so the first attempts
    // fail. It holds its port until it stands in for the real one, so no
    // other socket can take it meanwhile.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let refusing = tokio::spawn(async move {
        tokio::pin!(stopped);
        loop {
            tokio::select! {
                // Cancelling an accept leaves its connection queued.
                accepted = listener.accept() => drop(accepted.unwrap()),
                _ = &mut stopped => return listener,
            }
        }
    });
    let replica_port = common::start_server(Some(port));
    let mut replica = Client::connect(replica_port).await;
    let mut expected = LINK_FIELDS.to_vec();
    expected.push("master_link_down_since_seconds");
    expected.extend(REPLICA_FIELDS);
    let fields = wait_for_link_fields(&mut replica, |f| {
        value(f, "master_total_sync_attempts")
            .parse::<u64>()
            .unwrap()
            >= 2
    })
    .await;
    assert_eq!(names(&fields), expected);
    let attempts = value(&fields, "master_total_sync_attempts");
    assert_eq!(value(&fields, "master_current_sync_attempts"), attempts);
    assert_eq!(value(&fields, "replica_full_sync_buffer_size"), "0");
    assert_eq!(value(&fields, "replica_full_sync_buffer_peak"), "0");
    // No link has gone down, as none has synced.
    assert_eq!(value(&fields, "master_link_down_since_seconds"), "-1");

    stop.send(()).unwrap();
    let leader = refusing.await.unwrap();
    let mut conn = Client::from(leader.accept().await.unwrap().0);
    conn.raw_write(b"+PONG\r\n+OK\r\n+OK\r\n+FULLRESYNC 0123 100\r\n")
        .await;
    let fields =
        wait_for_link_fields(&mut replica, |f| value(f, "master_sync_in_progress") == "1").await;
    let attempts = value(&fields, "master_total_sync_attempts").to_owned();
    assert_eq!(value(&fields, "master_current_sync_attempts"), attempts);
    let mut expected = LINK_FIELDS.to_vec();
    expected.extend(TRANSFER_FIELDS);
    expected.push("master_link_down_since_seconds");
    expected.extend(REPLICA_FIELDS);
    assert_eq!(names(&fields), expected);
    for (name, before_length) in [
        ("master_sync_total_bytes", "-1"),
        ("master_sync_read_bytes", "0"),
        ("master_sync_left_bytes", "-1"),
        // Redis divides by the -1 too.
        ("master_sync_perc", "-0.00"),
    ] {
        assert_eq!(value(&fields, name), before_length, "{name}");
    }
    assert!(recent(value(&fields, "master_sync_last_io_seconds_ago")));

    let half = RDB.len() / 2;
    let mut first = format!("${}\r\n", RDB.len()).into_bytes();
    first.extend(&RDB[..half]);
    conn.raw_write(&first).await;
    let read = half.to_string();
    let fields =
        wait_for_link_fields(&mut replica, |f| value(f, "master_sync_read_bytes") == read).await;
    assert_eq!(names(&fields), expected);
    let total = RDB.len().to_string();
    let left = (RDB.len() - half).to_string();
    let share = |n: usize| f64::from(u32::try_from(n).unwrap());
    let perc = format!("{:.2}", share(half) / share(RDB.len()) * 100.0);
    assert_eq!(value(&fields, "master_sync_total_bytes"), total);
    assert_eq!(value(&fields, "master_sync_left_bytes"), left);
    assert_eq!(value(&fields, "master_sync_perc"), perc);

    conn.raw_write(&RDB[half..]).await;
    let fields =
        wait_for_link_fields(&mut replica, |f| value(f, "master_link_status") == "up").await;
    let mut expected = LINK_FIELDS.to_vec();
    expected.extend(["master_link_up_since_seconds", "master_client_io_thread"]);
    expected.extend(REPLICA_FIELDS);
    assert_eq!(names(&fields), expected);
    assert_eq!(value(&fields, "master_sync_in_progress"), "0");
    assert!(recent(value(&fields, "master_link_up_since_seconds")));
    assert_eq!(value(&fields, "master_client_io_thread"), "0");
    assert_eq!(value(&fields, "master_current_sync_attempts"), attempts);
    assert_eq!(value(&fields, "master_total_sync_attempts"), attempts);

    // The replica connects again at once, its count of attempts started
    // again from that one, and the link down since then.
    drop(conn);
    let _again = leader.accept().await.unwrap();
    let total: u64 = attempts.parse::<u64>().unwrap() + 1;
    let fields = wait_for_link_fields(&mut replica, |f| {
        value(f, "master_total_sync_attempts") == total.to_string()
    })
    .await;
    let mut expected = LINK_FIELDS.to_vec();
    expected.push("master_link_down_since_seconds");
    expected.extend(REPLICA_FIELDS);
    assert_eq!(names(&fields), expected);
    assert_eq!(value(&fields, "master_current_sync_attempts"), "1");
    assert!(recent(value(&fields, "master_link_down_since_seconds")));
    replica.finish().await;
}

/// As Redis keeps `repl_down_since` when a replica moves to another
/// leader, and forgets it once the replica is a leader: a link that went
/// down stays down since then, and each leader's attempts are counted
/// from none.
#[tokio::test]
async fn a_replica_keeps_when_its_link_went_down_until_it_leads() {
    let (leader, mut replica) = leader_and_replica().await;
    let fields = link_fields(&mut replica).await;
    assert_eq!(value(&fields, "master_link_status"), "up");
    assert_eq!(value(&fields, "master_total_sync_attempts"), "1");
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_port = silent.local_addr().unwrap().port().to_string();
    assert_eq!(
        replica
            .call(&["REPLICAOF", "127.0.0.1", &silent_port])
            .await,
        ok()
    );
    let _conn = silent.accept().await.unwrap();
    let fields = wait_for_link_fields(&mut replica, |f| {
        value(f, "master_total_sync_attempts") == "1"
    })
    .await;
    assert_eq!(value(&fields, "master_current_sync_attempts"), "1");
    assert!(recent(value(&fields, "master_link_down_since_seconds")));

    assert_eq!(replica.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    assert_eq!(
        replica
            .call(&["REPLICAOF", "127.0.0.1", &silent_port])
            .await,
        ok()
    );
    let _conn = silent.accept().await.unwrap();
    let fields = wait_for_link_fields(&mut replica, |f| {
        value(f, "master_total_sync_attempts") == "1"
    })
    .await;
    assert_eq!(value(&fields, "master_link_down_since_seconds"), "-1");
    leader.finish().await;
    replica.finish().await;
}

/// As Redis 8.12: a replica reports what Sentinel reads to choose one to
/// promote, which `CONFIG SET` changes under either name, after the fields
/// of its link. A leader reports none of them.
#[tokio::test]
async fn a_replica_reports_its_priority_read_only_and_announced() {
    let (mut leader, mut replica) = leader_and_replica().await;
    let fields = link_fields(&mut replica).await;
    let tail: Vec<&str> = names(&fields).split_off(fields.len() - REPLICA_FIELDS.len());
    assert_eq!(tail, REPLICA_FIELDS);
    for (name, default) in [
        ("total_disconnect_time_sec", "0"),
        ("slave_priority", "100"),
        ("slave_read_only", "1"),
        ("replica_announced", "1"),
    ] {
        assert_eq!(value(&fields, name), default, "{name}");
    }
    for (name, setting) in [
        ("slave-priority", "7"),
        ("slave-read-only", "no"),
        ("replica-announced", "no"),
    ] {
        assert_eq!(replica.call(&["CONFIG", "SET", name, setting]).await, ok());
    }
    let fields = link_fields(&mut replica).await;
    assert_eq!(value(&fields, "slave_priority"), "7");
    assert_eq!(value(&fields, "slave_read_only"), "0");
    assert_eq!(value(&fields, "replica_announced"), "0");
    assert_eq!(
        replica.call(&["CONFIG", "GET", "replica-priority"]).await,
        array(vec![bulk("replica-priority"), bulk("7")])
    );
    assert_eq!(
        replica.call(&["CONFIG", "GET", "replica-read-only"]).await,
        array(vec![bulk("replica-read-only"), bulk("no")])
    );
    let Value::Bulk(info) = leader.call(&["INFO", "replication"]).await else {
        panic!("INFO is not a bulk string");
    };
    for name in REPLICA_FIELDS {
        assert!(!info.contains(name), "{name} on a leader: {info}");
    }
    leader.finish().await;
    replica.finish().await;
}

/// As Redis 8.12's `total_disconnect_time_sec`: the time since the synced
/// link went down while it is, and once a link is synced again, the time
/// from the disconnection to then, which is kept, though the server led
/// meanwhile.
#[tokio::test]
async fn a_replica_counts_its_time_without_a_link() {
    // Long enough for the Unix time in seconds to move on by two.
    const DOWN: Duration = Duration::from_millis(2200);
    let leader_port = common::start_server(None);
    let mut replica = Client::connect(common::start_server(Some(leader_port))).await;
    wait_for_link_fields(&mut replica, |f| value(f, "master_link_status") == "up").await;
    let leader_port = leader_port.to_string();
    let seconds = |fields: &[(String, String)], name| value(fields, name).parse::<i64>().unwrap();
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_port = silent.local_addr().unwrap().port().to_string();
    let other = ["REPLICAOF", "127.0.0.1", &silent_port];
    let started = Instant::now();
    assert_eq!(replica.call(&other).await, ok());
    let _conn = silent.accept().await.unwrap();
    sleep(DOWN).await;
    let fields = link_fields(&mut replica).await;
    let down = seconds(&fields, "master_link_down_since_seconds");
    assert!(down >= 2, "{fields:?}");
    assert_eq!(seconds(&fields, "total_disconnect_time_sec"), down);

    let back = ["REPLICAOF", "127.0.0.1", &leader_port];
    assert_eq!(replica.call(&back).await, ok());
    let fields =
        wait_for_link_fields(&mut replica, |f| value(f, "master_link_status") == "up").await;
    let first = seconds(&fields, "total_disconnect_time_sec");
    // No more than the test has taken, whatever a loaded machine adds.
    let elapsed = i64::try_from(started.elapsed().as_secs()).unwrap();
    assert!((down..=elapsed + 1).contains(&first), "{fields:?}");
    sleep(DOWN).await;
    let fields = link_fields(&mut replica).await;
    assert_eq!(seconds(&fields, "total_disconnect_time_sec"), first);

    assert_eq!(replica.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    sleep(DOWN).await;
    assert_eq!(replica.call(&back).await, ok());
    let fields =
        wait_for_link_fields(&mut replica, |f| value(f, "master_link_status") == "up").await;
    assert!(
        seconds(&fields, "total_disconnect_time_sec") >= first + 2,
        "{fields:?}"
    );
    replica.finish().await;
}
