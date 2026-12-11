//! `XADD ... IDMP` and `IDMPAUTO`, and `XCFGSET`, as Redis 8.12 has them.

mod common;

use std::fs;
use std::time::Duration;

use common::{array, bulk, encode, err, int, ok, Client, Value};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::time::sleep;

const IDMP_RDB: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/redis-8.12-idmp.rdb"
));

const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

async fn xlen(c: &mut Client, key: &str) -> Value {
    c.call(&["XLEN", key]).await
}

fn id_of(reply: Value) -> String {
    match reply {
        Value::Bulk(id) => id,
        other => panic!("not an ID: {other:?}"),
    }
}

#[tokio::test]
async fn a_retried_xadd_returns_the_first_entry() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;

    let first = id_of(
        c.call(&["XADD", "s", "IDMP", "p", "i", "*", "f", "v"])
            .await,
    );
    // The fields need not match, and the trim does not run.
    let retry = c
        .call(&["XADD", "s", "idmp", "p", "i", "MAXLEN", "0", "*", "f", "w"])
        .await;
    assert_eq!(retry, bulk(&first));
    assert_eq!(xlen(&mut c, "s").await, int(1));

    // IIDs are per producer.
    let other = id_of(
        c.call(&["XADD", "s", "IDMP", "q", "i", "*", "f", "v"])
            .await,
    );
    assert_ne!(other, first);
    assert_eq!(xlen(&mut c, "s").await, int(2));

    // IDMPAUTO derives the IID from the pairs, in any order.
    let auto = id_of(
        c.call(&["XADD", "s", "IDMPAUTO", "p", "*", "a", "1", "b", "2"])
            .await,
    );
    let again = c
        .call(&["XADD", "s", "IDMPAUTO", "p", "*", "b", "2", "a", "1"])
        .await;
    assert_eq!(again, bulk(&auto));
    let changed = c
        .call(&["XADD", "s", "IDMPAUTO", "p", "*", "a", "2", "b", "1"])
        .await;
    assert_ne!(changed, bulk(&auto));
    assert_eq!(xlen(&mut c, "s").await, int(4));
    c.finish().await;
}

#[tokio::test]
async fn xadd_idmp_errors_match_redis() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "str", "v"]).await, ok());
    let cases: &[(&[&str], Value)] = &[
        (
            &["XADD", "s", "IDMP", "p", "i", "1-1", "f", "v"],
            err("ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs"),
        ),
        (
            &["XADD", "s", "IDMP", "", "i", "*", "f", "v"],
            err("ERR syntax error, IDMP requires a non-empty producer ID"),
        ),
        (
            &[
                "XADD", "s", "IDMP", "p", "i", "IDMPAUTO", "p", "*", "f", "v",
            ],
            err("ERR syntax error, IDMP/IDMPAUTO specified multiple times"),
        ),
        (
            &["XADD", "s", "IDMP", "p", "i", "*", "f"],
            err("ERR wrong number of arguments for 'xadd' command"),
        ),
        (
            &["XADD", "s", "IDMP", "p"],
            err("ERR wrong number of arguments for 'xadd' command"),
        ),
        (
            &["XADD", "str", "IDMP", "p", "i", "*", "f", "v"],
            err(WRONGTYPE),
        ),
        (
            &[
                "XADD",
                "none",
                "NOMKSTREAM",
                "IDMP",
                "p",
                "i",
                "*",
                "f",
                "v",
            ],
            Value::Null,
        ),
    ];
    for (command, expected) in cases {
        assert_eq!(c.call(command).await, *expected, "{command:?}");
    }
    assert_eq!(c.call(&["EXISTS", "s", "none"]).await, int(0));
    c.finish().await;
}

#[tokio::test]
async fn xcfgset_matches_redis() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "str", "v"]).await, ok());
    // The key is looked up before the parameters are read.
    assert_eq!(
        c.call(&["XCFGSET", "none", "IDMP-DURATION", "0"]).await,
        err("ERR no such key")
    );
    assert_eq!(c.call(&["XCFGSET", "str"]).await, err(WRONGTYPE));
    c.call(&["XADD", "s", "1-1", "f", "v"]).await;
    let cases: &[(&[&str], &str)] = &[
        (&[], "ERR At least one parameter must be specified"),
        (&["IDMP-DURATION"], "ERR syntax error"),
        (&["FOO", "1"], "ERR syntax error"),
        (
            &["IDMP-DURATION", "0"],
            "ERR IDMP-DURATION must be between 1 and 86400 seconds",
        ),
        (
            &["IDMP-DURATION", "86401"],
            "ERR IDMP-DURATION must be between 1 and 86400 seconds",
        ),
        (
            &["IDMP-DURATION", "01"],
            "ERR value is not an integer or out of range",
        ),
        (
            &["IDMP-MAXSIZE", "10001"],
            "ERR IDMP-MAXSIZE must be between 1 and 10000 entries",
        ),
        (
            &["IDMP-MAXSIZE", "2", "idmp-maxsize", "2"],
            "ERR IDMP-MAXSIZE specified multiple times",
        ),
        (
            &["IDMP-DURATION", "5", "IDMP-DURATION", "6"],
            "ERR IDMP-DURATION specified multiple times",
        ),
    ];
    for (params, expected) in cases {
        let command: Vec<&str> = ["XCFGSET", "s"].iter().chain(*params).copied().collect();
        assert_eq!(c.call(&command).await, err(expected), "{params:?}");
    }

    // A producer keeps at most IDMP-MAXSIZE IIDs, dropping its oldest.
    assert_eq!(c.call(&["XCFGSET", "s", "idmp-maxsize", "2"]).await, ok());
    let mut ids = Vec::new();
    for iid in ["a", "b", "c"] {
        ids.push(id_of(
            c.call(&["XADD", "s", "IDMP", "p", iid, "*", "f", "v"])
                .await,
        ));
    }
    let retry = |iid| ["XADD", "s", "IDMP", "p", iid, "*", "f", "v"];
    assert_eq!(c.call(&retry("c")).await, bulk(&ids[2]));
    assert_eq!(c.call(&retry("b")).await, bulk(&ids[1]));
    assert_eq!(xlen(&mut c, "s").await, int(4));
    // Setting the same value keeps the IIDs; a new one drops them.
    assert_eq!(c.call(&["XCFGSET", "s", "IDMP-MAXSIZE", "2"]).await, ok());
    assert_eq!(c.call(&retry("c")).await, bulk(&ids[2]));
    assert_eq!(c.call(&["XCFGSET", "s", "IDMP-DURATION", "50"]).await, ok());
    assert_ne!(c.call(&retry("c")).await, bulk(&ids[2]));
    assert_eq!(xlen(&mut c, "s").await, int(5));

    assert_eq!(
        c.call(&["CONFIG", "GET", "stream-idmp-duration"]).await,
        array(vec![bulk("stream-idmp-duration"), bulk("100")])
    );
    c.finish().await;
}

#[tokio::test]
async fn iids_expire_after_the_duration() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    c.call(&["XADD", "s", "1-1", "f", "v"]).await;
    assert_eq!(c.call(&["XCFGSET", "s", "IDMP-DURATION", "1"]).await, ok());
    let first = id_of(
        c.call(&["XADD", "s", "IDMP", "p", "i", "*", "f", "v"])
            .await,
    );
    sleep(Duration::from_millis(1100)).await;
    let later = c
        .call(&["XADD", "s", "IDMP", "p", "i", "*", "f", "v"])
        .await;
    assert_ne!(later, bulk(&first));
    assert_eq!(xlen(&mut c, "s").await, int(3));
    c.finish().await;
}

/// As in Redis' cron, expired IIDs are freed every second even from a
/// stream no one writes, so a replica's snapshot no longer holds them.
#[tokio::test]
async fn an_idle_stream_frees_expired_iids() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    c.call(&["XADD", "s", "1-1", "f", "v"]).await;
    assert_eq!(c.call(&["XCFGSET", "s", "IDMP-DURATION", "1"]).await, ok());
    c.call(&["XADD", "s", "IDMP", "p", "idle-iid", "*", "f", "v"])
        .await;
    // The IID expires after a second, and the cron passes a second later
    // at most. Each try is a new replica, which gets a new snapshot.
    sleep(Duration::from_millis(1000)).await;
    for attempt in 0.. {
        assert!(attempt < 20, "the snapshot still holds the expired IID");
        let mut replica = fake_replica(port).await;
        replica.read_until(b"\r\n").await;
        let header = replica.read_until(b"\r\n").await;
        let len: usize = std::str::from_utf8(&header[1..header.len() - 2])
            .unwrap()
            .parse()
            .unwrap();
        let rdb = replica.read_exact(len).await;
        if !rdb.windows(b"idle-iid".len()).any(|w| w == b"idle-iid") {
            break;
        }
        sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(xlen(&mut c, "s").await, int(2));
    c.finish().await;
}

/// As in Redis, neither a duplicate nor `XCFGSET` counts as a change for
/// `WATCH`.
#[tokio::test]
async fn a_duplicate_and_xcfgset_leave_watch_alone() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut other = Client::connect(port).await;
    other
        .call(&["XADD", "s", "IDMP", "p", "i", "*", "f", "v"])
        .await;
    assert_eq!(c.call(&["WATCH", "s"]).await, ok());
    other
        .call(&["XADD", "s", "IDMP", "p", "i", "*", "f", "v"])
        .await;
    assert_eq!(
        other.call(&["XCFGSET", "s", "IDMP-MAXSIZE", "5"]).await,
        ok()
    );
    assert_eq!(c.call(&["MULTI"]).await, ok());
    c.call(&["XLEN", "s"]).await;
    assert_eq!(c.call(&["EXEC"]).await, array(vec![int(1)]));
    c.finish().await;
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

/// A new entry propagates with its ID and the IDMP options, so replicas
/// record the IID too. A duplicate, and an `XCFGSET` that changed nothing,
/// do not propagate.
#[tokio::test]
async fn idmp_writes_propagate_as_appended() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut c = Client::connect(leader_port).await;

    let id = id_of(
        c.call(&["XADD", "s", "IDMP", "p", "i", "*", "f", "v"])
            .await,
    );
    replica
        .read_until(&encode(&["XADD", "s", "IDMP", "p", "i", &id, "f", "v"]))
        .await;
    let auto = id_of(c.call(&["XADD", "s", "IDMPAUTO", "p", "*", "f", "v"]).await);
    replica
        .read_until(&encode(&["XADD", "s", "IDMPAUTO", "p", &auto, "f", "v"]))
        .await;

    c.call(&["XADD", "s", "IDMP", "p", "i", "*", "f", "v"])
        .await;
    // A transaction holding only a duplicate changes nothing, so, like
    // any other that writes nothing, it sends nothing.
    c.call(&["MULTI"]).await;
    c.call(&["XADD", "s", "IDMP", "p", "i", "*", "f", "v"])
        .await;
    assert_eq!(c.call(&["EXEC"]).await, Value::Array(vec![bulk(&id)]));
    c.call(&["XCFGSET", "s", "IDMP-MAXSIZE", "100"]).await;
    c.call(&["XCFGSET", "s", "IDMP-MAXSIZE", "7"]).await;
    // The next frame is the change, not the duplicate or the no-op.
    let next = encode(&["XCFGSET", "s", "IDMP-MAXSIZE", "7"]);
    let got = replica.read_exact(next.len()).await;
    assert_eq!(
        String::from_utf8_lossy(&got),
        String::from_utf8_lossy(&next)
    );
}

/// Accept the replica's connection to a fake leader on `leader` and send a
/// full resync with `rdb` as the snapshot, then `stream` and a `GETACK`.
/// Return the connection once the replica has acknowledged `stream`.
async fn full_resync(leader: &TcpListener, rdb: &[u8], stream: &[u8]) -> Client {
    let mut conn = Client::from(leader.accept().await.unwrap().0);
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n+FULLRESYNC 0123 100\r\n".to_vec();
    burst.extend(format!("${}\r\n", rdb.len()).as_bytes());
    burst.extend(rdb);
    burst.extend(stream);
    burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.raw_write(&burst).await;
    let offset = (100 + stream.len()).to_string();
    conn.read_until(&encode(&["REPLCONF", "ACK", &offset]))
        .await;
    conn
}

/// A replica loads the IIDs of a Redis snapshot, applies a new entry with
/// its leader's ID even for an IID it still tracks, which then maps to the
/// new entry, and ignores a duplicate, which a Redis leader sends with `*`.
/// The fixture's IIDs expire after a second, by the time of the entries
/// the leader sends, but a duplicate the leader sends is ignored even if
/// its IID expired here first.
#[tokio::test]
async fn a_replica_keeps_the_leaders_iids() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut stream = Vec::new();
    for command in [
        // Tracked in the snapshot.
        &["XADD", "s", "IDMP", "p1", "i1", "*", "f", "v"][..],
        &["XADD", "s", "IDMPAUTO", "p2", "*", "a", "1", "b", "2"],
        // A new entry for i2, tracked at 4000000000000-2.
        &["XADD", "s", "IDMP", "p1", "i2", "4000000000500-0", "f", "v"],
        // Later than a second after the old entry, but not the new one.
        &["XADD", "s", "IDMP", "p3", "x", "4000000001200-0", "f", "v"],
        &["XADD", "s", "IDMP", "p1", "i2", "*", "f", "v"],
        &["XADD", "s", "IDMP", "p3", "x", "*", "f", "v"],
        // Expired here, as it was stamped with the clock when the fixture
        // was made, but still found by a leader whose cron had not yet
        // expired it.
        &["XADD", "s", "IDMP", "old", "i0", "*", "f", "v"],
    ] {
        stream.extend(encode(command));
    }
    let _conn = full_resync(&leader, IDMP_RDB, &stream).await;

    let mut replica = Client::connect(replica_port).await;
    assert_eq!(xlen(&mut replica, "s").await, int(8));
    let entry = |id| array(vec![bulk(id), array(vec![bulk("f"), bulk("v")])]);
    assert_eq!(
        replica.call(&["XRANGE", "s", "4000000000001", "+"]).await,
        array(vec![entry("4000000000500-0"), entry("4000000001200-0")])
    );
}

/// A replica's own replica gets the IIDs in its snapshot, and the
/// leader's stream relayed as it came, so both ignore the same duplicates.
#[tokio::test]
async fn a_chained_replica_keeps_the_same_iids() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let stream = encode(&["XADD", "s", "IDMP", "p3", "x", "4000000000002-0", "f", "v"]);
    let mut conn = full_resync(&leader, IDMP_RDB, &stream).await;
    let chained_port = common::start_server(Some(replica_port));
    let mut chained = Client::connect(chained_port).await;
    for attempt in 0.. {
        assert!(attempt < 100, "the chained replica never synced");
        if xlen(&mut chained, "s").await == int(7) {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }

    // Duplicates as a Redis leader sends them: from the leader's snapshot,
    // and from its stream.
    let mut more = encode(&["XADD", "s", "IDMP", "p1", "i1", "*", "f", "v"]);
    more.extend(encode(&["XADD", "s", "IDMP", "p3", "x", "*", "f", "v"]));
    more.extend(encode(&["SET", "done", "1"]));
    conn.raw_write(&more).await;
    let mut replica = Client::connect(replica_port).await;
    for client in [&mut replica, &mut chained] {
        for attempt in 0.. {
            assert!(attempt < 100, "the stream never arrived");
            if client.call(&["GET", "done"]).await != Value::Null {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(xlen(client, "s").await, int(7));
    }
}

/// The AOF replays a new entry with its ID and records the IID, so a
/// duplicate written by Redis, with `*`, is ignored, however long ago the
/// file was written. IIDs expire by the time of the entries replayed, but
/// a duplicate is ignored even then: Redis expires nothing while loading,
/// and wrote it only because it found the IID.
#[test]
fn the_aof_replays_iids() {
    let tmp = tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    let incr = "appendonly.aof.1.incr.aof";
    let mut aof = encode(&["XADD", "s", "IDMP", "p", "i", "5-1", "f", "v"]);
    aof.extend(encode(&["XADD", "s", "IDMP", "p", "i", "*", "f", "v"]));
    aof.extend(encode(&["XADD", "s", "IDMPAUTO", "p", "6-1", "f", "v"]));
    aof.extend(encode(&["XADD", "s", "IDMPAUTO", "p", "*", "f", "v"]));
    // 100 seconds after `5-1`, its IID has expired.
    aof.extend(encode(&[
        "XADD", "s", "IDMP", "p", "j", "100005-1", "f", "v",
    ]));
    aof.extend(encode(&["XADD", "s", "IDMP", "p", "i", "*", "f", "v"]));
    fs::write(aof_dir.join(incr), aof).unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        format!("file {incr} seq 1 type i\n"),
    )
    .unwrap();

    let (_writer, commands) = redis_rs::AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        redis_rs::AppendFsync::No,
    )
    .unwrap();
    let dbs = std::rc::Rc::new(redis_rs::Databases::default());
    redis_rs::AofReplayer::new(std::rc::Rc::clone(&dbs))
        .replay(&commands)
        .unwrap();
    let store = dbs.db(0);
    assert_eq!(store.xlen("s").unwrap(), 3);
}
