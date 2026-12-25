//! Multiple databases as in Redis: `SELECT`, `SWAPDB`, `MOVE`, `FLUSHDB`
//! and how they reach watchers, blocked clients, replicas and the AOF.

use crate::common;

use std::{fs, path::Path, time::Duration};

use tempfile::tempdir;
use tokio::time::sleep;

use common::{array, bulk, err, int, ok, simple, Client, Value};

use redis_rs::{AofWriter, AppendFsync};

const INVALID_DB: &str = "ERR DB index is out of range";

fn frame(parts: &[&str]) -> Vec<u8> {
    common::encode(parts)
}

fn frames(commands: &[&[&str]]) -> Vec<u8> {
    commands.iter().flat_map(|parts| frame(parts)).collect()
}

/// Start a leader logging every write to an AOF in `dir`.
fn start_with_aof(dir: &Path) -> u16 {
    let dir = dir.to_owned();
    common::start_server_with_aof(move || {
        AofWriter::setup(&dir, "appendonlydir", "appendonly.aof", AppendFsync::Always)
            .unwrap()
            .0
    })
}

fn aof_contents(dir: &Path) -> Vec<u8> {
    fs::read(dir.join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap()
}

/// Wait until `client`, in its selected database, sees `key` as `value`.
async fn wait_for(client: &mut Client, key: &str, value: &Value) {
    for _ in 0..250 {
        if client.call(&["GET", key]).await == *value {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("{key} never became {value:?}");
}

/// Connect a stand-in replica to the leader on `port` and read up to the
/// end of the snapshot it is sent.
async fn fake_replica(port: u16) -> Client {
    let mut replica = Client::connect(port).await;
    replica
        .send_many(&[
            &["PING"],
            &["REPLCONF", "listening-port", "1"],
            &["REPLCONF", "capa", "psync2"],
            &["PSYNC", "?", "-1"],
        ])
        .await;
    replica.read_until(b"FULLRESYNC").await;
    replica.read_until(b"\r\n").await;
    // The snapshot, `$<len>\r\n` and as many bytes, with no trailing CRLF,
    // after any `\n` keepalives sent while it was encoded.
    let header = replica.read_until(b"\r\n").await;
    let header = std::str::from_utf8(&header)
        .unwrap()
        .trim_start_matches('\n');
    let len = header[1..header.len() - 2].parse().unwrap();
    replica.read_exact(len).await;
    replica
}

/// Run a one-write transaction on `client` and return the `EXEC` reply.
async fn exec(client: &mut Client) -> Value {
    client.send_many(&[&["MULTI"], &["SET", "x", "1"]]).await;
    assert_eq!(client.replies(2).await, [ok(), simple("QUEUED")]);
    client.call(&["EXEC"]).await
}

#[tokio::test]
async fn select_checks_the_index_as_redis_does() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["SELECT", "15"]).await, ok());
    assert_eq!(client.call(&["SELECT", "16"]).await, err(INVALID_DB));
    assert_eq!(client.call(&["SELECT", "-1"]).await, err(INVALID_DB));
    assert_eq!(
        client.call(&["SELECT", "x"]).await,
        err("ERR value is not an integer or out of range")
    );
    assert_eq!(
        client.call(&["SELECT", "2147483648"]).await,
        err("ERR value is out of range, value must between -2147483648 and 2147483647")
    );
    assert_eq!(
        client.call(&["CONFIG", "GET", "databases"]).await,
        array(vec![bulk("databases"), bulk("16")])
    );
    client.finish().await;
}

#[tokio::test]
async fn each_database_has_its_own_keys() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["SET", "a", "0"]).await, ok());
    assert_eq!(client.call(&["SELECT", "1"]).await, ok());
    assert_eq!(client.call(&["GET", "a"]).await, Value::Null);
    assert_eq!(client.call(&["SET", "b", "1"]).await, ok());
    assert_eq!(client.call(&["SET", "c", "1"]).await, ok());
    assert_eq!(client.call(&["DBSIZE"]).await, int(2));
    assert_eq!(client.call(&["KEYS", "a*"]).await, array(vec![]));

    // Another connection starts in database 0.
    let mut other = Client::connect(port).await;
    assert_eq!(other.call(&["DBSIZE"]).await, int(1));
    assert_eq!(other.call(&["KEYS", "*"]).await, array(vec![bulk("a")]));

    let Value::Bulk(info) = other.call(&["INFO", "keyspace"]).await else {
        panic!("INFO is not a bulk string");
    };
    assert!(
        info.contains("# Keyspace\r\ndb0:keys=1,expires=0,avg_ttl=0,subexpiry=0\r\ndb1:keys=2,expires=0,avg_ttl=0,subexpiry=0"),
        "{info}"
    );
    let Value::Bulk(info) = other.call(&["INFO", "replication"]).await else {
        panic!("INFO is not a bulk string");
    };
    assert!(!info.contains("Keyspace"), "{info}");
    client.finish().await;
    other.finish().await;
}

#[tokio::test]
async fn flushdb_empties_only_the_selected_database() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["SET", "a", "0"]).await, ok());
    assert_eq!(client.call(&["SELECT", "1"]).await, ok());
    assert_eq!(client.call(&["SET", "b", "1"]).await, ok());
    assert_eq!(client.call(&["FLUSHDB", "ASYNC"]).await, ok());
    assert_eq!(client.call(&["DBSIZE"]).await, int(0));
    assert_eq!(client.call(&["SET", "b", "1"]).await, ok());
    assert_eq!(client.call(&["FLUSHDB", "SYNC"]).await, ok());
    assert_eq!(client.call(&["FLUSHDB"]).await, ok());
    assert_eq!(
        client.call(&["FLUSHDB", "LAZY"]).await,
        err("ERR syntax error")
    );
    assert_eq!(client.call(&["SELECT", "0"]).await, ok());
    assert_eq!(client.call(&["GET", "a"]).await, bulk("0"));

    // FLUSHALL empties every database.
    assert_eq!(client.call(&["SELECT", "2"]).await, ok());
    assert_eq!(client.call(&["SET", "c", "2"]).await, ok());
    assert_eq!(client.call(&["FLUSHALL"]).await, ok());
    assert_eq!(client.call(&["DBSIZE"]).await, int(0));
    assert_eq!(client.call(&["SELECT", "0"]).await, ok());
    assert_eq!(client.call(&["DBSIZE"]).await, int(0));
    client.finish().await;
}

#[tokio::test]
async fn swapdb_swaps_two_databases_for_every_client() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let mut other = Client::connect(port).await;

    assert_eq!(client.call(&["SET", "a", "0"]).await, ok());
    assert_eq!(other.call(&["SELECT", "1"]).await, ok());
    assert_eq!(other.call(&["SET", "b", "1"]).await, ok());
    assert_eq!(client.call(&["SWAPDB", "0", "1"]).await, ok());
    assert_eq!(client.call(&["GET", "b"]).await, bulk("1"));
    assert_eq!(client.call(&["GET", "a"]).await, Value::Null);
    assert_eq!(other.call(&["GET", "a"]).await, bulk("0"));
    assert_eq!(client.call(&["SWAPDB", "1", "1"]).await, ok());

    assert_eq!(client.call(&["SWAPDB", "0", "16"]).await, err(INVALID_DB));
    assert_eq!(
        client.call(&["SWAPDB", "x", "1"]).await,
        err("ERR invalid first DB index")
    );
    assert_eq!(
        client.call(&["SWAPDB", "0", "x"]).await,
        err("ERR invalid second DB index")
    );
    client.finish().await;
    other.finish().await;
}

#[tokio::test]
async fn move_moves_a_key_only_when_the_target_lacks_it() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["SET", "a", "0"]).await, ok());
    assert_eq!(client.call(&["SET", "b", "0"]).await, ok());
    assert_eq!(client.call(&["MOVE", "a", "1"]).await, int(1));
    assert_eq!(client.call(&["GET", "a"]).await, Value::Null);
    assert_eq!(client.call(&["MOVE", "a", "1"]).await, int(0));
    assert_eq!(
        client.call(&["MOVE", "b", "0"]).await,
        err("ERR source and destination objects are the same")
    );
    assert_eq!(client.call(&["MOVE", "b", "16"]).await, err(INVALID_DB));

    assert_eq!(client.call(&["SELECT", "1"]).await, ok());
    assert_eq!(client.call(&["GET", "a"]).await, bulk("0"));
    assert_eq!(client.call(&["SET", "b", "1"]).await, ok());
    assert_eq!(client.call(&["MOVE", "b", "0"]).await, int(0));
    assert_eq!(client.call(&["GET", "b"]).await, bulk("1"));

    // An expired key is not there to move.
    assert_eq!(client.call(&["SET", "e", "1", "PX", "20"]).await, ok());
    sleep(Duration::from_millis(50)).await;
    assert_eq!(client.call(&["MOVE", "e", "0"]).await, int(0));
    client.finish().await;
}

#[tokio::test]
async fn watch_tracks_a_key_in_the_database_it_was_watched_in() {
    let port = common::start_server(None);
    let mut a = Client::connect(port).await;
    let mut b = Client::connect(port).await;

    assert_eq!(a.call(&["SELECT", "1"]).await, ok());
    assert_eq!(a.call(&["WATCH", "k"]).await, ok());
    // Selecting another database keeps the watch on database 1.
    assert_eq!(a.call(&["SELECT", "0"]).await, ok());
    assert_eq!(b.call(&["SET", "k", "0"]).await, ok());
    a.send_many(&[&["MULTI"], &["SET", "x", "1"], &["EXEC"]])
        .await;
    assert_eq!(
        a.replies(3).await,
        [ok(), simple("QUEUED"), array(vec![ok()])]
    );

    assert_eq!(a.call(&["WATCH", "k"]).await, ok());
    assert_eq!(b.call(&["SELECT", "1"]).await, ok());
    assert_eq!(b.call(&["SET", "k", "1"]).await, ok());
    a.send_many(&[&["MULTI"], &["SET", "x", "2"]]).await;
    assert_eq!(a.replies(2).await, [ok(), simple("QUEUED")]);
    assert_eq!(a.call(&["EXEC"]).await, array(vec![ok()]));

    assert_eq!(a.call(&["WATCH", "k"]).await, ok());
    assert_eq!(b.call(&["SELECT", "0"]).await, ok());
    assert_eq!(b.call(&["SET", "k", "2"]).await, ok());
    a.send_many(&[&["MULTI"], &["SET", "x", "3"]]).await;
    assert_eq!(a.replies(2).await, [ok(), simple("QUEUED")]);
    assert_eq!(a.call(&["EXEC"]).await, Value::NullArray);
    a.finish().await;
    b.finish().await;
}

#[tokio::test]
async fn swapdb_flushdb_and_move_touch_watched_keys() {
    let port = common::start_server(None);
    let mut a = Client::connect(port).await;
    let mut b = Client::connect(port).await;

    // SWAPDB touches a watched key that exists in either database.
    assert_eq!(b.call(&["SELECT", "1"]).await, ok());
    assert_eq!(b.call(&["SET", "k", "1"]).await, ok());
    assert_eq!(a.call(&["WATCH", "k"]).await, ok());
    assert_eq!(b.call(&["SWAPDB", "0", "1"]).await, ok());
    assert_eq!(exec(&mut a).await, Value::NullArray);

    // FLUSHDB touches a watched key it removes, and only in its database.
    assert_eq!(a.call(&["WATCH", "k"]).await, ok());
    assert_eq!(b.call(&["FLUSHDB"]).await, ok());
    assert_eq!(exec(&mut a).await, array(vec![ok()]));
    assert_eq!(a.call(&["WATCH", "k"]).await, ok());
    assert_eq!(b.call(&["SELECT", "0"]).await, ok());
    assert_eq!(b.call(&["FLUSHDB", "ASYNC"]).await, ok());
    assert_eq!(exec(&mut a).await, Value::NullArray);

    // MOVE touches the key in both databases.
    assert_eq!(b.call(&["SET", "k", "1"]).await, ok());
    assert_eq!(a.call(&["SELECT", "1"]).await, ok());
    assert_eq!(a.call(&["WATCH", "k"]).await, ok());
    assert_eq!(b.call(&["MOVE", "k", "1"]).await, int(1));
    assert_eq!(exec(&mut a).await, Value::NullArray);
    assert_eq!(b.call(&["SET", "k", "2"]).await, ok());
    assert_eq!(a.call(&["SELECT", "0"]).await, ok());
    assert_eq!(a.call(&["WATCH", "k"]).await, ok());
    assert_eq!(b.call(&["MOVE", "k", "2"]).await, int(1));
    assert_eq!(exec(&mut a).await, Value::NullArray);

    // SWAPDB touches a key watched in the second database too.
    assert_eq!(b.call(&["SET", "s", "1"]).await, ok());
    assert_eq!(a.call(&["SELECT", "3"]).await, ok());
    assert_eq!(a.call(&["WATCH", "s"]).await, ok());
    assert_eq!(b.call(&["SWAPDB", "0", "3"]).await, ok());
    assert_eq!(exec(&mut a).await, Value::NullArray);
    a.finish().await;
    b.finish().await;
}

#[tokio::test]
async fn swapdb_and_move_wake_an_xread_blocked_in_the_target() {
    let port = common::start_server(None);
    let mut blocked = Client::connect(port).await;
    let mut client = Client::connect(port).await;

    assert_eq!(blocked.call(&["SELECT", "1"]).await, ok());
    let id = blocked.id().await;
    blocked
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "0-0"])
        .await;
    client.wait_until_blocked(id).await;
    assert_eq!(
        client.call(&["XADD", "s", "1-1", "f", "v"]).await,
        bulk("1-1")
    );
    sleep(Duration::from_millis(50)).await;
    assert!(blocked.try_read().is_err());
    assert_eq!(client.call(&["SWAPDB", "0", "1"]).await, ok());
    let entry = |id: &str| array(vec![bulk(id), array(vec![bulk("f"), bulk("v")])]);
    let served = |key: &str, id: &str| array(vec![array(vec![bulk(key), array(vec![entry(id)])])]);
    assert_eq!(blocked.reply().await, served("s", "1-1"));

    blocked
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "t", "0-0"])
        .await;
    client.wait_until_blocked(id).await;
    assert_eq!(
        client.call(&["XADD", "t", "2-1", "f", "v"]).await,
        bulk("2-1")
    );
    sleep(Duration::from_millis(50)).await;
    assert!(blocked.try_read().is_err());
    assert_eq!(client.call(&["MOVE", "t", "1"]).await, int(1));
    assert_eq!(blocked.reply().await, served("t", "2-1"));
    blocked.finish().await;
    client.finish().await;
}

#[tokio::test]
async fn swapdb_and_move_wake_a_client_blocked_in_the_target() {
    let port = common::start_server(None);
    let mut blocked = Client::connect(port).await;
    let mut client = Client::connect(port).await;

    assert_eq!(blocked.call(&["SELECT", "1"]).await, ok());
    let id = blocked.id().await;
    blocked.send(&["BLPOP", "l", "0"]).await;
    client.wait_until_blocked(id).await;
    // A push in another database leaves it blocked.
    assert_eq!(client.call(&["RPUSH", "l", "a", "b"]).await, int(2));
    sleep(Duration::from_millis(50)).await;
    assert!(blocked.try_read().is_err());
    assert_eq!(client.call(&["SWAPDB", "0", "1"]).await, ok());
    assert_eq!(blocked.reply().await, array(vec![bulk("l"), bulk("a")]));

    blocked.send(&["BLPOP", "m", "0"]).await;
    client.wait_until_blocked(id).await;
    assert_eq!(client.call(&["RPUSH", "m", "c"]).await, int(1));
    assert_eq!(client.call(&["MOVE", "m", "1"]).await, int(1));
    assert_eq!(blocked.reply().await, array(vec![bulk("m"), bulk("c")]));
    blocked.finish().await;
    client.finish().await;
}

#[tokio::test]
async fn exec_runs_queued_commands_in_the_database_selected_before_each() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;

    client
        .send_many(&[
            &["MULTI"],
            &["SET", "a", "0"],
            &["SELECT", "1"],
            &["SET", "a", "1"],
            &["EXEC"],
        ])
        .await;
    assert_eq!(
        client.replies(5).await,
        [
            ok(),
            simple("QUEUED"),
            simple("QUEUED"),
            simple("QUEUED"),
            array(vec![ok(), ok(), ok()]),
        ]
    );
    // The SELECT in the transaction stays in effect after it.
    assert_eq!(client.call(&["GET", "a"]).await, bulk("1"));
    assert_eq!(client.call(&["SELECT", "0"]).await, ok());
    assert_eq!(client.call(&["GET", "a"]).await, bulk("0"));
    client.finish().await;
}

#[tokio::test]
async fn replicas_get_a_select_before_writes_in_another_database() {
    let port = common::start_server_without_active_expiry(None);
    let mut replica = fake_replica(port).await;
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["SET", "a", "0"]).await, ok());
    assert_eq!(client.call(&["SELECT", "1"]).await, ok());
    assert_eq!(client.call(&["SET", "b", "1"]).await, ok());
    assert_eq!(client.call(&["MOVE", "b", "2"]).await, int(1));
    // A key not moved is not propagated.
    assert_eq!(client.call(&["MOVE", "b", "2"]).await, int(0));
    assert_eq!(client.call(&["SWAPDB", "1", "2"]).await, ok());
    assert_eq!(client.call(&["FLUSHDB", "ASYNC"]).await, ok());
    assert_eq!(client.call(&["SELECT", "0"]).await, ok());
    assert_eq!(client.call(&["SET", "c", "0"]).await, ok());
    replica
        .expect_raw(frames(&[
            &["SELECT", "0"],
            &["SET", "a", "0"],
            &["SELECT", "1"],
            &["SET", "b", "1"],
            &["MOVE", "b", "2"],
            &["SWAPDB", "1", "2"],
            &["FLUSHDB", "ASYNC"],
            &["SELECT", "0"],
            &["SET", "c", "0"],
        ]))
        .await;

    // A pop served in another database goes out in that database, and
    // so does the DEL of an expired key in MOVE's destination.
    let mut blocked = Client::connect(port).await;
    assert_eq!(blocked.call(&["SELECT", "1"]).await, ok());
    let id = blocked.id().await;
    blocked.send(&["BLPOP", "m", "0"]).await;
    client.wait_until_blocked(id).await;
    assert_eq!(client.call(&["RPUSH", "m", "x"]).await, int(1));
    assert_eq!(client.call(&["MOVE", "m", "1"]).await, int(1));
    assert_eq!(blocked.reply().await, array(vec![bulk("m"), bulk("x")]));
    assert_eq!(blocked.call(&["SET", "e", "1", "PX", "20"]).await, ok());
    sleep(Duration::from_millis(50)).await;
    assert_eq!(client.call(&["SET", "e", "0"]).await, ok());
    assert_eq!(client.call(&["MOVE", "e", "1"]).await, int(1));
    replica
        .expect_raw(frames(&[
            &["RPUSH", "m", "x"],
            &["MOVE", "m", "1"],
            &["SELECT", "1"],
            &["LPOP", "m"],
        ]))
        .await;
    // The SET's absolute expiry is not known here: it must only be a bulk
    // string of digits as long as its length line says.
    replica
        .expect_raw(b"*5\r\n$3\r\nSET\r\n$1\r\ne\r\n$1\r\n1\r\n$4\r\nPXAT\r\n")
        .await;
    let line = replica.read_until(b"\r\n").await;
    let len: usize = std::str::from_utf8(&line[..line.len() - 2])
        .ok()
        .and_then(|l| l.strip_prefix('$'))
        .and_then(|l| l.parse().ok())
        .unwrap_or_else(|| panic!("bad length line {:?}", String::from_utf8_lossy(&line)));
    let at = replica.read_exact(len + 2).await;
    assert!(
        at.ends_with(b"\r\n") && at[..len].iter().all(u8::is_ascii_digit),
        "bad PXAT {:?}",
        String::from_utf8_lossy(&at)
    );
    replica
        .expect_raw(frames(&[
            &["SELECT", "0"],
            &["SET", "e", "0"],
            &["SELECT", "1"],
            &["DEL", "e"],
            &["SELECT", "0"],
            &["MOVE", "e", "1"],
        ]))
        .await;
    blocked.finish().await;

    // A transaction across databases carries its SELECTs inside.
    client
        .send_many(&[
            &["MULTI"],
            &["SET", "d", "0"],
            &["SELECT", "3"],
            &["SET", "d", "3"],
            &["EXEC"],
        ])
        .await;
    client.replies(5).await;
    replica
        .expect_raw(frames(&[
            &["MULTI"],
            &["SET", "d", "0"],
            &["SELECT", "3"],
            &["SET", "d", "3"],
            &["EXEC"],
        ]))
        .await;
    client.finish().await;
}

#[tokio::test]
async fn a_replica_follows_selects_and_gets_every_database_in_a_full_sync() {
    let leader = common::start_server(None);
    let mut client = Client::connect(leader).await;
    assert_eq!(client.call(&["SELECT", "2"]).await, ok());
    assert_eq!(client.call(&["SET", "before", "2"]).await, ok());

    let replica_port = common::start_server(Some(leader));
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(replica.call(&["SELECT", "2"]).await, ok());
    wait_for(&mut replica, "before", &bulk("2")).await;

    assert_eq!(client.call(&["SET", "after", "2"]).await, ok());
    assert_eq!(client.call(&["SELECT", "5"]).await, ok());
    assert_eq!(client.call(&["SET", "five", "5"]).await, ok());
    assert_eq!(client.call(&["SWAPDB", "2", "3"]).await, ok());
    assert_eq!(client.call(&["MOVE", "five", "4"]).await, int(1));
    assert_eq!(client.call(&["SELECT", "6"]).await, ok());
    assert_eq!(client.call(&["SET", "done", "1"]).await, ok());

    assert_eq!(replica.call(&["SELECT", "6"]).await, ok());
    wait_for(&mut replica, "done", &bulk("1")).await;
    assert_eq!(replica.call(&["SELECT", "3"]).await, ok());
    assert_eq!(replica.call(&["GET", "after"]).await, bulk("2"));
    assert_eq!(replica.call(&["SELECT", "4"]).await, ok());
    assert_eq!(replica.call(&["GET", "five"]).await, bulk("5"));
    assert_eq!(replica.call(&["SELECT", "2"]).await, ok());
    assert_eq!(replica.call(&["DBSIZE"]).await, int(0));

    // Writes to any database are refused on a replica.
    for write in [&["SWAPDB", "0", "1"][..], &["MOVE", "k", "1"], &["FLUSHDB"]] {
        assert_eq!(
            replica.call(write).await,
            err("READONLY You can't write against a read only replica.")
        );
    }
    client.finish().await;
    replica.finish().await;
}

#[tokio::test]
async fn the_aof_selects_each_database_and_replays_into_it() {
    let tmp = tempdir().unwrap();
    let port = start_with_aof(tmp.path());
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["SET", "a", "0"]).await, ok());
    assert_eq!(client.call(&["SELECT", "1"]).await, ok());
    assert_eq!(client.call(&["SET", "b", "1"]).await, ok());
    assert_eq!(client.call(&["SET", "gone", "1"]).await, ok());
    assert_eq!(client.call(&["MOVE", "b", "2"]).await, int(1));
    assert_eq!(client.call(&["FLUSHDB"]).await, ok());
    assert_eq!(client.call(&["SWAPDB", "2", "3"]).await, ok());
    client
        .send_many(&[
            &["MULTI"],
            &["SET", "c", "1"],
            &["SELECT", "4"],
            &["SET", "c", "4"],
            &["EXEC"],
        ])
        .await;
    client.replies(5).await;
    client.finish().await;

    assert_eq!(
        aof_contents(tmp.path()),
        frames(&[
            &["SELECT", "0"],
            &["SET", "a", "0"],
            &["SELECT", "1"],
            &["SET", "b", "1"],
            &["SET", "gone", "1"],
            &["MOVE", "b", "2"],
            &["FLUSHDB"],
            &["SWAPDB", "2", "3"],
            &["MULTI"],
            &["SET", "c", "1"],
            &["SELECT", "4"],
            &["SET", "c", "4"],
            &["EXEC"],
        ])
    );

    let port = common::start_server_from_aof(tmp.path().to_owned());
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["GET", "a"]).await, bulk("0"));
    assert_eq!(client.call(&["SELECT", "1"]).await, ok());
    assert_eq!(client.call(&["KEYS", "*"]).await, array(vec![bulk("c")]));
    assert_eq!(client.call(&["SELECT", "3"]).await, ok());
    assert_eq!(client.call(&["GET", "b"]).await, bulk("1"));
    assert_eq!(client.call(&["SELECT", "4"]).await, ok());
    assert_eq!(client.call(&["GET", "c"]).await, bulk("4"));
    client.finish().await;
}
