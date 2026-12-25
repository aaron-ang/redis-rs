//! Writes from a leader or the AOF to keys that have expired by the local
//! clock but are still present. As in Redis, such writes find the key as
//! the leader did, rather than as missing: a replica waits for the
//! leader's `DEL`, and loading the AOF never expires a key.

use crate::common;

use std::fs;
use std::rc::Rc;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{array, bulk, encode, int, simple, Client, Value};
use redis_rs::{AofReplayer, AofWriter, AppendFsync, Databases, ExpiryMode, Store};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::time::sleep;

/// How long the keys live once the test has built them.
const TTL: Duration = Duration::from_millis(200);

/// The writes the leader or the AOF applies once the keys have expired.
const WRITES: &[&[&str]] = &[
    &["XADD", "s", "3-1", "f", "c"],
    &["XTRIM", "t", "MAXLEN", "=", "1"],
    &["RPUSH", "l", "b"],
    &["INCR", "n"],
];

/// The type byte of each value as the snapshot writes it.
const TYPE_STRING: u8 = 0;
const TYPE_LIST_QUICKLIST_2: u8 = 18;
const TYPE_STREAM: u8 = 15;

/// The RDB opcode that sets the next key's expiry, in milliseconds.
const EXPIRETIME_MS: u8 = 0xfc;

/// The opcode and time that give a key in an RDB snapshot the expiry `at`.
fn expiry_marker(at: SystemTime) -> Vec<u8> {
    let ms = u64::try_from(at.duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap();
    let mut marker = vec![EXPIRETIME_MS];
    marker.extend(ms.to_le_bytes());
    marker
}

/// An RDB snapshot holding the stream `s` with entries `1-1` and `2-1`, the
/// stream `t` with `1-1`, `2-1` and `3-1`, the list `l` holding `a`, and
/// the string `n` holding `5`, each expiring at `at`.
fn expiring_rdb(at: SystemTime) -> Vec<u8> {
    let store = Store::default();
    for (key, ids) in [("s", &["1-1", "2-1"][..]), ("t", &["1-1", "2-1", "3-1"])] {
        for id in ids {
            let fields = vec![(b"f"[..].into(), b"v"[..].into())];
            store
                .xadd_with(
                    key.as_bytes(),
                    id.parse().unwrap(),
                    fields,
                    false,
                    None,
                    None,
                )
                .unwrap();
        }
    }
    store.rpush(b"l", &["a"]).unwrap();
    store.set(b"n", Arc::from(&b"5"[..]), None);
    let mut rdb = store.snapshot().into_rdb(&AtomicBool::new(false)).unwrap();

    // The store gives no other way to set an expiry on a list or a stream,
    // so every key gets its expiry the same way. Each key is written as its
    // type, a length byte and its name, which must occur once.
    for (value_type, key) in [
        (TYPE_STREAM, b's'),
        (TYPE_STREAM, b't'),
        (TYPE_LIST_QUICKLIST_2, b'l'),
        (TYPE_STRING, b'n'),
    ] {
        let record = [value_type, 1, key];
        let found: Vec<usize> = rdb
            .windows(record.len())
            .enumerate()
            .filter_map(|(i, w)| (w == record).then_some(i))
            .collect();
        let [start] = found[..] else {
            panic!(
                "{} found {} times in the snapshot",
                key as char,
                found.len()
            );
        };
        rdb.splice(start..start, expiry_marker(at));
    }
    rdb
}

/// Send `rdb` as a full resync at offset 100 from the fake leader
/// `leader`, then `stream`, and return the connection once the replica has
/// loaded the snapshot and applied `stream`: it acknowledges no offset
/// before it has loaded the snapshot.
async fn resync(leader: &TcpListener, rdb: &[u8], stream: &[u8]) -> Client {
    let mut conn = Client::from(leader.accept().await.unwrap().0);
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n+FULLRESYNC 0123 100\r\n".to_vec();
    burst.extend(format!("${}\r\n", rdb.len()).as_bytes());
    burst.extend(rdb);
    burst.extend(stream);
    burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.raw_write(&burst).await;
    // Unprompted ACKs may arrive around it, with other offsets.
    let offset = (100 + stream.len()).to_string();
    conn.read_until(&common::ack(&offset)).await;
    conn
}

/// Connect to `port` as a replica and return the snapshot it sends.
async fn snapshot_of(port: u16) -> Vec<u8> {
    let mut conn = Client::connect(port).await;
    conn.send_many(&[
        &["PING"],
        &["REPLCONF", "listening-port", "1"],
        &["REPLCONF", "capa", "psync2"],
        &["PSYNC", "?", "-1"],
    ])
    .await;
    conn.read_until(b"FULLRESYNC").await;
    conn.read_until(b"\r\n").await;
    // Newlines may come first, to keep the link alive.
    conn.read_until(b"$").await;
    let len = conn.read_until(b"\r\n").await;
    let len = std::str::from_utf8(&len[..len.len() - 2]).unwrap();
    conn.read_exact(len.parse().unwrap()).await
}

/// Check that `rdb` holds the keys of [`expiring_rdb`] with [`WRITES`]
/// applied, each still expiring at `at`. It loads them without their
/// expiry into a new replica and reads them back.
async fn assert_writes_applied(mut rdb: Vec<u8>, at: SystemTime) {
    // The writes kept each key's expiry.
    let marker = expiry_marker(at);
    let mut kept = 0;
    while let Some(start) = rdb.windows(marker.len()).position(|w| w == marker) {
        rdb.drain(start..start + marker.len());
        kept += 1;
    }
    assert_eq!(kept, 4);

    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let _conn = resync(&leader, &rdb, &[]).await;
    let mut client = Client::connect(port).await;
    let entry = |id: &str, value: &str| array(vec![bulk(id), array(vec![bulk("f"), bulk(value)])]);
    // Appended to the stream, not to a new one.
    assert_eq!(
        client.call(&["XRANGE", "s", "-", "+"]).await,
        array(vec![
            entry("1-1", "v"),
            entry("2-1", "v"),
            entry("3-1", "c")
        ])
    );
    // Trimmed, rather than skipped as missing.
    assert_eq!(
        client.call(&["XRANGE", "t", "-", "+"]).await,
        array(vec![entry("3-1", "v")])
    );
    assert_eq!(
        client.call(&["LRANGE", "l", "0", "-1"]).await,
        array(vec![bulk("a"), bulk("b")])
    );
    assert_eq!(client.call(&["GET", "n"]).await, bulk("6"));
    client.finish().await;
}

/// Wait until `at` has passed, with a margin for clock granularity.
async fn sleep_past(at: SystemTime) {
    let left = at.duration_since(SystemTime::now()).unwrap_or_default();
    sleep(left + Duration::from_millis(20)).await;
}

/// A replica applies its leader's writes to keys that expired by its own
/// clock but whose `DEL` has not arrived, as the leader applied them.
#[tokio::test]
async fn a_replica_applies_leader_writes_to_expired_keys() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let at = SystemTime::now() + TTL;
    let mut conn = resync(&leader, &expiring_rdb(at), &[]).await;

    // Expired by the replica's clock, so hidden from its clients, but kept.
    sleep_past(at).await;
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(replica.call(&["GET", "n"]).await, Value::Null);
    assert_eq!(replica.call(&["DBSIZE"]).await, int(4));

    // The offset counts the first `GETACK` and the writes, but not the
    // `GETACK` being answered.
    let getack = encode(&["REPLCONF", "GETACK", "*"]);
    let mut stream: Vec<u8> = WRITES.iter().flat_map(|w| encode(w)).collect();
    let offset = (100 + getack.len() + stream.len()).to_string();
    stream.extend(&getack);
    conn.raw_write(&stream).await;
    conn.read_until(&common::ack(&offset)).await;

    // Still hidden from clients, and still there until the leader's `DEL`.
    assert_eq!(replica.call(&["GET", "n"]).await, Value::Null);
    assert_eq!(replica.call(&["TYPE", "s"]).await, simple("none"));
    assert_eq!(replica.call(&["DBSIZE"]).await, int(4));
    replica.finish().await;

    assert_writes_applied(snapshot_of(replica_port).await, at).await;
}

/// Send the leader's `writes` together, so the replica applies them in one
/// batch.
async fn leader_sends(conn: &mut Client, writes: &[&[&str]]) {
    let stream: Vec<u8> = writes.iter().flat_map(|w| encode(w)).collect();
    conn.raw_write(&stream).await;
}

/// A replica's blocked `XREAD` on a stream that expired by the replica's
/// clock, but whose `DEL` has not arrived, runs again right after the
/// leader appends to that stream. Redis looks the stream up as the
/// leader's client after each of its commands, so it still counts, and
/// the read runs against the keyspace that command left, even when the
/// rest of the batch changes it before the reader would otherwise run.
#[tokio::test]
async fn a_replica_xread_reruns_for_a_leader_append_to_an_expired_stream() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let at = SystemTime::now() + TTL;
    let mut conn = resync(&leader, &expiring_rdb(at), &[]).await;
    sleep_past(at).await;
    let wrongtype =
        common::err("WRONGTYPE Operation against a key holding the wrong kind of value");

    // `x` holds a string when the append ends, so the read fails, though
    // the batch deletes `x` again. A read that ran only after the batch
    // would find `s` hidden and `x` missing, and keep waiting.
    let mut reader = Client::connect(replica_port).await;
    let mut observer = Client::connect(replica_port).await;
    let id = reader.id().await;
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "x", "0", "0"])
        .await;
    // Let the read block: `s` is hidden and `x` is missing.
    observer.wait_until_blocked(id).await;
    leader_sends(
        &mut conn,
        &[
            &["SET", "x", "v"],
            &["XADD", "s", "3-1", "f", "c"],
            &["DEL", "x"],
        ],
    )
    .await;
    let reply = tokio::time::timeout(Duration::from_secs(5), reader.reply())
        .await
        .expect("the blocked XREAD did not run again");
    assert_eq!(reply, wrongtype);

    // `y` is still missing when the append ends, so the read keeps
    // waiting, and a string set later wakes no one. Once the leader's
    // `DEL`s arrive and the stream is created again, the read returns it.
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "t", "y", "0", "0"])
        .await;
    observer.wait_until_blocked(id).await;
    leader_sends(
        &mut conn,
        &[&["XADD", "t", "4-1", "f", "c"], &["SET", "y", "v"]],
    )
    .await;
    // Kept: it lets the replica apply this append on its own, and the
    // read stay blocked through it, before the next one arrives.
    sleep(Duration::from_millis(50)).await;
    leader_sends(
        &mut conn,
        &[&["DEL", "y", "t"], &["XADD", "t", "5-1", "f", "d"]],
    )
    .await;
    let entry = array(vec![bulk("5-1"), array(vec![bulk("f"), bulk("d")])]);
    assert_eq!(
        reader.reply().await,
        array(vec![array(vec![bulk("t"), array(vec![entry])])])
    );
    reader.finish().await;
    observer.finish().await;
}

/// Loading the AOF applies its writes to keys that have expired since they
/// were written, as they applied live. Redis expires nothing while loading,
/// since the file holds a `DEL` for each key that expired live; this file
/// has none.
#[tokio::test]
async fn aof_replay_applies_writes_to_expired_keys() {
    let tmp = tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    let incr = "appendonly.aof.1.incr.aof";
    let commands: Vec<u8> = WRITES.iter().flat_map(|w| encode(w)).collect();
    fs::write(aof_dir.join(incr), commands).unwrap();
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

    // The keys of an RDB preamble, which the server loads first.
    let at = SystemTime::now() + TTL;
    let dbs = Rc::new(Databases::default());
    dbs.load_rdb(&expiring_rdb(at)).unwrap();
    sleep_past(at).await;

    let mode = dbs.set_expiry_mode(ExpiryMode::Drop);
    AofReplayer::new(Rc::clone(&dbs)).replay(&commands).unwrap();
    // Replay puts back the mode it found.
    assert_eq!(dbs.set_expiry_mode(mode), ExpiryMode::Drop);
    let rdb = dbs.snapshot().into_rdb(&AtomicBool::new(false)).unwrap();
    let store = dbs.db(0);
    assert_writes_applied(rdb, at).await;

    // Once loaded, a key accessed after its expiry is dropped as usual.
    store.set_expiry_mode(ExpiryMode::Drop);
    assert_eq!(store.type_(b"n"), "none");
    assert_eq!(store.db_size(), 3);
}
