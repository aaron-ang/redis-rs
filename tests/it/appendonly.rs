//! `CONFIG SET appendonly`, as Redis 8.12 turns the AOF on and off while
//! the server runs: on, its first rewrite writes the dataset as the base,
//! and the writes made meanwhile follow it; off, the AOF stops growing.

use crate::common;

use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{bulk, Client, Value};
use redis_rs::{AofWriter, AppendFsync};
use tokio::time::sleep;

const OK: &[u8] = b"+OK\r\n";

/// Start a leader in `dir` with the AOF off, whose AOF, once turned on,
/// holds up each restart until `hold`, if given, is free.
fn start_in(dir: &Path, hold: Option<Arc<Mutex<()>>>) -> u16 {
    let dir = dir.to_owned();
    common::start_server_with(None, move |config| {
        config.dir = dir;
        if let Some(hold) = hold {
            config.aof.hold_restarts(hold);
        }
    })
}

/// Send `parts` and check the reply is exactly `expected`.
async fn expect(conn: &mut Client, parts: &[&str], expected: &[u8]) {
    conn.send(parts).await;
    conn.expect_raw(expected).await;
}

/// `INFO`, as its lines.
async fn info(conn: &mut Client) -> String {
    let Value::Bulk(info) = conn.call(&["INFO"]).await else {
        panic!("INFO is not a bulk string");
    };
    info
}

/// The value of `field` in `INFO`, if it is there.
async fn info_field(conn: &mut Client, field: &str) -> Option<String> {
    let prefix = format!("{field}:");
    info(conn)
        .await
        .lines()
        .find_map(|line| line.strip_prefix(&prefix).map(str::to_owned))
}

/// Poll `INFO` until `field` is `value`.
async fn wait_for_info(conn: &mut Client, field: &str, value: &str) {
    for _ in 0..500 {
        if info_field(conn, field).await.as_deref() == Some(value) {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("{field} never became {value}");
}

/// The manifest in `dir`/`appendonlydir`.
fn manifest(dir: &Path) -> String {
    fs::read_to_string(dir.join("appendonlydir/appendonly.aof.manifest")).unwrap()
}

/// The names of the files in `dir`, sorted.
fn files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// A server started from the AOF in `dir`.
async fn restored(dir: &Path) -> Client {
    Client::connect(common::start_server_from_aof(PathBuf::from(dir))).await
}

/// Turned on, the AOF's first rewrite writes the dataset as its base, and
/// the writes made while it runs follow it in the incr file, as Redis'
/// rewrite in `AOF_WAIT_REWRITE` does with its temporary incr file. Until
/// it ends, no manifest names a file.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn appendonly_yes_starts_the_aof_from_the_dataset() {
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let guard = hold.lock().unwrap();
    let mut conn = Client::connect(start_in(dir.path(), Some(Arc::clone(&hold)))).await;
    expect(&mut conn, &["SET", "a", "1"], OK).await;
    expect(&mut conn, &["SELECT", "3"], OK).await;
    expect(&mut conn, &["SET", "b", "2"], OK).await;
    expect(
        &mut conn,
        &["CONFIG", "GET", "appendonly"],
        b"*2\r\n$10\r\nappendonly\r\n$2\r\nno\r\n",
    )
    .await;
    assert_eq!(info_field(&mut conn, "aof_enabled").await.unwrap(), "0");

    expect(&mut conn, &["CONFIG", "SET", "appendonly", "yes"], OK).await;
    expect(
        &mut conn,
        &["CONFIG", "GET", "appendonly"],
        b"*2\r\n$10\r\nappendonly\r\n$3\r\nyes\r\n",
    )
    .await;
    assert_eq!(info_field(&mut conn, "aof_enabled").await.unwrap(), "1");
    assert_eq!(
        info_field(&mut conn, "aof_rewrite_in_progress")
            .await
            .unwrap(),
        "1"
    );
    // Written meanwhile, after the snapshot the base holds.
    expect(&mut conn, &["SET", "b", "22"], OK).await;
    expect(&mut conn, &["SET", "c", "3"], OK).await;
    assert!(!dir
        .path()
        .join("appendonlydir/appendonly.aof.manifest")
        .exists());

    drop(guard);
    wait_for_info(&mut conn, "aof_rewrite_in_progress", "0").await;
    assert_eq!(
        manifest(dir.path()),
        "file appendonly.aof.1.base.rdb seq 1 type b\n\
         file appendonly.aof.1.incr.aof seq 1 type i\n"
    );
    assert_eq!(info_field(&mut conn, "aof_rewrites").await.unwrap(), "1");
    assert_eq!(
        info_field(&mut conn, "aof_last_bgrewrite_status")
            .await
            .unwrap(),
        "ok"
    );
    expect(&mut conn, &["SET", "d", "4"], OK).await;

    let mut loaded = restored(dir.path()).await;
    assert_eq!(loaded.call(&["GET", "a"]).await, bulk("1"));
    expect(&mut loaded, &["SELECT", "3"], OK).await;
    assert_eq!(loaded.call(&["GET", "b"]).await, bulk("22"));
    assert_eq!(loaded.call(&["GET", "c"]).await, bulk("3"));
    assert_eq!(loaded.call(&["GET", "d"]).await, bulk("4"));
}

/// Turned off, the AOF keeps what it holds and takes no more writes, and
/// the fields of its size leave `INFO`. Turned on again, it starts afresh
/// from the dataset, replacing the files it wrote before.
#[tokio::test]
async fn appendonly_no_stops_the_aof_and_yes_starts_it_afresh() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    let mut conn = Client::connect(common::start_server_with(None, move |config| {
        let (aof, _) = AofWriter::setup(
            &path,
            "appendonlydir",
            "appendonly.aof",
            AppendFsync::EverySec,
        )
        .unwrap();
        config.aof.set(Some(Rc::new(aof)));
        config.dir = path;
    }))
    .await;
    expect(&mut conn, &["SET", "a", "1"], OK).await;
    assert!(info_field(&mut conn, "aof_current_size").await.is_some());

    expect(&mut conn, &["CONFIG", "SET", "appendonly", "no"], OK).await;
    assert_eq!(info_field(&mut conn, "aof_enabled").await.unwrap(), "0");
    assert_eq!(info_field(&mut conn, "aof_current_size").await, None);
    expect(
        &mut conn,
        &["WAITAOF", "1", "0", "0"],
        b"-ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.\r\n",
    )
    .await;
    // A value it already has changes nothing.
    expect(&mut conn, &["CONFIG", "SET", "appendonly", "no"], OK).await;
    expect(&mut conn, &["SET", "b", "2"], OK).await;
    {
        let mut loaded = restored(dir.path()).await;
        assert_eq!(loaded.call(&["GET", "a"]).await, bulk("1"));
        assert_eq!(loaded.call(&["GET", "b"]).await, Value::Null);
    }

    expect(&mut conn, &["CONFIG", "SET", "appendonly", "yes"], OK).await;
    wait_for_info(&mut conn, "aof_rewrite_in_progress", "0").await;
    assert_eq!(
        manifest(dir.path()),
        "file appendonly.aof.2.base.rdb seq 2 type b\n\
         file appendonly.aof.2.incr.aof seq 2 type i\n"
    );
    assert_eq!(
        files(&dir.path().join("appendonlydir")),
        [
            "appendonly.aof.2.base.rdb",
            "appendonly.aof.2.incr.aof",
            "appendonly.aof.manifest"
        ]
    );
    expect(&mut conn, &["SET", "c", "3"], OK).await;
    let mut loaded = restored(dir.path()).await;
    for (key, value) in [("a", "1"), ("b", "2"), ("c", "3")] {
        assert_eq!(loaded.call(&["GET", key]).await, bulk(value));
    }
}

/// Inside a transaction, the first rewrite waits for it to end, as in
/// Redis, which schedules it.
#[tokio::test]
async fn appendonly_yes_in_a_transaction_schedules_the_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start_in(dir.path(), None)).await;
    expect(&mut conn, &["SET", "a", "1"], OK).await;
    // In one batch, so the cron cannot start the rewrite before `INFO`.
    conn.send_many(&[
        &["MULTI"],
        &["CONFIG", "SET", "appendonly", "yes"],
        &["EXEC"],
        &["INFO", "persistence"],
    ])
    .await;
    let replies = conn.replies(4).await;
    assert_eq!(replies[2], Value::Array(vec![common::ok()]));
    let Value::Bulk(info) = &replies[3] else {
        panic!("INFO replied {:?}", replies[3]);
    };
    assert!(info.contains("aof_enabled:1\r\n"), "{info}");
    assert!(info.contains("aof_rewrite_scheduled:1\r\n"), "{info}");
    assert!(info.contains("aof_rewrite_in_progress:0\r\n"), "{info}");

    wait_for_info(&mut conn, "aof_rewrites", "1").await;
    wait_for_info(&mut conn, "aof_rewrite_in_progress", "0").await;
    let mut loaded = restored(dir.path()).await;
    assert_eq!(loaded.call(&["GET", "a"]).await, bulk("1"));
}

/// An AOF whose first rewrite cannot begin stays off, as Redis words it,
/// and so does every other setting of the same `CONFIG SET`, which Redis
/// puts back.
#[tokio::test]
async fn appendonly_yes_fails_when_the_aof_cannot_be_written() {
    let dir = tempfile::tempdir().unwrap();
    // A file where the AOF directory goes.
    fs::write(dir.path().join("appendonlydir"), b"").unwrap();
    let mut conn = Client::connect(start_in(dir.path(), None)).await;
    expect(
        &mut conn,
        &["CONFIG", "SET", "repl-timeout", "99", "appendonly", "yes"],
        b"-ERR CONFIG SET failed (possibly related to argument 'appendonly') - \
          Unable to turn on AOF. Check server logs.\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["CONFIG", "GET", "appendonly"],
        b"*2\r\n$10\r\nappendonly\r\n$2\r\nno\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["CONFIG", "GET", "repl-timeout"],
        b"*2\r\n$12\r\nrepl-timeout\r\n$2\r\n60\r\n",
    )
    .await;
    // A setting given after it is put back too.
    expect(
        &mut conn,
        &["CONFIG", "SET", "appendonly", "yes", "hz", "77"],
        b"-ERR CONFIG SET failed (possibly related to argument 'appendonly') - \
          Unable to turn on AOF. Check server logs.\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["CONFIG", "GET", "hz"],
        b"*2\r\n$2\r\nhz\r\n$2\r\n10\r\n",
    )
    .await;
    assert_eq!(info_field(&mut conn, "aof_enabled").await.unwrap(), "0");
    assert_eq!(
        info_field(&mut conn, "aof_last_bgrewrite_status")
            .await
            .unwrap(),
        "err"
    );
    // As Redis, whose temporary incr file failing to open is not counted
    // among the failures in a row.
    assert_eq!(
        info_field(&mut conn, "aof_rewrites_consecutive_failures")
            .await
            .unwrap(),
        "0"
    );
    expect(&mut conn, &["SET", "a", "1"], OK).await;
}

/// While the first rewrite runs, the AOF holds no dataset, so `SHUTDOWN`
/// refuses unless forced, as Redis does while it writes the initial AOF.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn shutdown_refuses_while_the_aof_is_turned_on() {
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let guard = hold.lock().unwrap();
    let mut conn = Client::connect(start_in(dir.path(), Some(Arc::clone(&hold)))).await;
    expect(&mut conn, &["CONFIG", "SET", "appendonly", "yes"], OK).await;
    expect(
        &mut conn,
        &["SHUTDOWN", "NOW"],
        b"-ERR Errors trying to SHUTDOWN. Check logs.\r\n",
    )
    .await;
    drop(guard);
    wait_for_info(&mut conn, "aof_rewrite_in_progress", "0").await;
    conn.send(&["SHUTDOWN", "NOW"]).await;
    let (bytes, _) = conn.read_to_close().await;
    assert!(bytes.is_empty(), "{bytes:?}");
}

/// A replica turned on logs the leader's writes from then on, after the
/// dataset it had.
#[tokio::test]
async fn a_replica_turned_on_logs_the_leaders_writes() {
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    expect(&mut leader, &["SET", "a", "1"], OK).await;
    let replica_port = common::start_server_in(Some(leader_port), dir.path().to_owned());
    let mut replica = Client::connect(replica_port).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    expect(&mut replica, &["CONFIG", "SET", "appendonly", "yes"], OK).await;
    wait_for_info(&mut replica, "aof_rewrites", "1").await;
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "0").await;

    expect(&mut leader, &["SET", "b", "2"], OK).await;
    for _ in 0..500 {
        if replica.call(&["GET", "b"]).await == bulk("2") {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    let mut loaded = restored(dir.path()).await;
    assert_eq!(loaded.call(&["GET", "a"]).await, bulk("1"));
    assert_eq!(loaded.call(&["GET", "b"]).await, bulk("2"));
}

/// `appendonly no` while a replica's AOF restarts after a full resync
/// stops the restart but not replication, as Redis' `stopAppendOnly`
/// kills its rewrite child: the link stays, with no new sync.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn appendonly_no_during_a_replicas_restart_keeps_the_link() {
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    expect(&mut leader, &["SET", "a", "1"], OK).await;
    let hold = Arc::new(Mutex::new(()));
    let guard = hold.lock().unwrap();
    let replica_port = common::start_replica_with_aof_restart_held(
        leader_port,
        dir.path().to_owned(),
        Arc::clone(&hold),
    );
    let mut replica = Client::connect(replica_port).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    assert_eq!(
        info_field(&mut replica, "aof_rewrite_in_progress")
            .await
            .unwrap(),
        "1"
    );
    let connections = info_field(&mut leader, "total_connections_received").await;

    expect(&mut replica, &["CONFIG", "SET", "appendonly", "no"], OK).await;
    drop(guard);
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "0").await;
    // Longer than a follower waits before it connects again.
    sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        info_field(&mut leader, "total_connections_received").await,
        connections
    );
    assert_eq!(
        info_field(&mut replica, "master_link_status")
            .await
            .unwrap(),
        "up"
    );
    expect(&mut leader, &["SET", "b", "2"], OK).await;
    expect(&mut leader, &["WAIT", "1", "5000"], b":1\r\n").await;
    assert_eq!(replica.call(&["GET", "b"]).await, bulk("2"));
}

/// A full resync while the first rewrite of an AOF a replica turned on
/// runs goes ahead, as Redis kills that rewrite: the new leader's
/// snapshot is loaded at once, and the AOF restarts from it once the
/// cancelled rewrite ends, with no second sync.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn a_full_resync_during_the_first_rewrite_restarts_the_aof() {
    let dir = tempfile::tempdir().unwrap();
    let first_port = common::start_server(None);
    let mut first = Client::connect(first_port).await;
    expect(&mut first, &["SET", "first", "1"], OK).await;
    let second_port = common::start_server(None);
    let mut second = Client::connect(second_port).await;
    expect(&mut second, &["SET", "second", "2"], OK).await;
    let hold = Arc::new(Mutex::new(()));
    let path = dir.path().to_owned();
    let replica_hold = Arc::clone(&hold);
    let replica_port = common::start_server_with(Some(first_port), move |config| {
        config.dir = path;
        config.aof.hold_restarts(replica_hold);
    });
    let mut replica = Client::connect(replica_port).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;

    let guard = hold.lock().unwrap();
    expect(&mut replica, &["CONFIG", "SET", "appendonly", "yes"], OK).await;
    assert_eq!(
        info_field(&mut replica, "aof_rewrite_in_progress")
            .await
            .unwrap(),
        "1"
    );
    let connections: u64 = info_field(&mut second, "total_connections_received")
        .await
        .unwrap()
        .parse()
        .unwrap();
    let port = second_port.to_string();
    expect(&mut replica, &["REPLICAOF", "127.0.0.1", &port], OK).await;
    // Synced while the first rewrite is still held.
    let mut synced = false;
    for _ in 0..500 {
        if replica.call(&["GET", "second"]).await == bulk("2") {
            synced = true;
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(synced, "the full resync waited for the first rewrite");
    drop(guard);
    wait_for_info(&mut replica, "master_link_status", "up").await;
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "0").await;
    // Longer than a follower waits before it connects again.
    sleep(Duration::from_millis(1500)).await;
    let now: u64 = info_field(&mut second, "total_connections_received")
        .await
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(now, connections + 1);
    expect(&mut second, &["SET", "after", "3"], OK).await;
    expect(&mut second, &["WAIT", "1", "5000"], b":1\r\n").await;

    let mut loaded = restored(dir.path()).await;
    assert_eq!(loaded.call(&["GET", "first"]).await, Value::Null);
    assert_eq!(loaded.call(&["GET", "second"]).await, bulk("2"));
    assert_eq!(loaded.call(&["GET", "after"]).await, bulk("3"));
}
