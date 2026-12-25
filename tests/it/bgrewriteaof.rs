//! `BGREWRITEAOF` and automatic AOF rewrites.

use crate::common;

use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{array, bulk, err, int, simple, Client, Value};
use redis_rs::{AofWriter, AppendFsync, ReplicationHub};
use tokio::time::sleep;

const STARTED: &str = "Background append only file rewriting started";
const SCHEDULED: &str = "Background append only file rewriting scheduled";

/// Start a leader with an AOF in `dir`/`appendonlydir`, fsynced as `fsync`
/// says, whose rewrites each wait until `hold` is free.
fn start_held(dir: &Path, fsync: AppendFsync, hold: Arc<Mutex<()>>) -> u16 {
    let dir = dir.to_owned();
    common::start_server_with_config(move |config| {
        let (aof, _) = AofWriter::setup(&dir, "appendonlydir", "appendonly.aof", fsync).unwrap();
        config.aof.set(Some(Rc::new(aof.with_restart_held(hold))));
    })
}

/// The value of `field` in `INFO`.
async fn info_field(conn: &mut Client, field: &str) -> String {
    let Value::Bulk(info) = conn.call(&["INFO"]).await else {
        panic!("INFO is not a bulk string");
    };
    let prefix = format!("{field}:");
    let line = info.lines().find_map(|l| l.strip_prefix(&prefix));
    line.unwrap_or_else(|| panic!("{field} in INFO: {info}"))
        .to_owned()
}

/// Poll `INFO` until `field` is `value`.
async fn wait_for_info(conn: &mut Client, field: &str, value: &str) {
    for _ in 0..500 {
        if info_field(conn, field).await == value {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("{field} never became {value}");
}

/// Wait until `n` rewrites have started and none is in progress.
async fn wait_for_rewrites(conn: &mut Client, n: u64) {
    wait_for_info(conn, "aof_rewrites", &n.to_string()).await;
    wait_for_info(conn, "aof_rewrite_in_progress", "0").await;
}

fn manifest(dir: &Path) -> String {
    fs::read_to_string(dir.join("appendonlydir/appendonly.aof.manifest")).unwrap()
}

/// Copy the AOF directory in `dir` to a new directory, as a crash would
/// leave it: every write fsynced so far is in the files.
fn copy_aof(dir: &Path) -> tempfile::TempDir {
    let copy = tempfile::tempdir().unwrap();
    let to = copy.path().join("appendonlydir");
    fs::create_dir(&to).unwrap();
    for entry in fs::read_dir(dir.join("appendonlydir")).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }
    copy
}

/// The names of the files in the AOF directory in `dir`.
fn files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir.join("appendonlydir"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// Connect to a server loaded from the AOF in `dir`.
async fn load(dir: PathBuf) -> Client {
    Client::connect(common::start_server_from_aof(dir)).await
}

#[tokio::test]
async fn bgrewriteaof_writes_a_new_base_and_incr_that_load_every_write() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_with_aof_dir(None, dir.path().to_owned(), AppendFsync::Always);
    let mut conn = Client::connect(port).await;
    assert_eq!(conn.call(&["SET", "a", "1"]).await, simple("OK"));
    assert_eq!(conn.call(&["SELECT", "1"]).await, simple("OK"));
    assert_eq!(conn.call(&["SET", "b", "2"]).await, simple("OK"));

    let asked = std::time::Instant::now();
    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(STARTED));
    wait_for_rewrites(&mut conn, 1).await;
    // The rewrite ran within this wait, however long its fsyncs took on
    // a loaded disk.
    let waited = asked.elapsed().as_secs();
    assert_eq!(
        manifest(dir.path()),
        "file appendonly.aof.2.base.rdb seq 2 type b\n\
         file appendonly.aof.2.incr.aof seq 2 type i\n"
    );
    assert_eq!(
        files(dir.path()),
        [
            "appendonly.aof.2.base.rdb",
            "appendonly.aof.2.incr.aof",
            "appendonly.aof.manifest"
        ]
    );
    assert_eq!(
        info_field(&mut conn, "aof_last_bgrewrite_status").await,
        "ok"
    );
    let took: u64 = info_field(&mut conn, "aof_last_rewrite_time_sec")
        .await
        .parse()
        .unwrap();
    assert!(
        took <= waited,
        "{took}s for a rewrite done within {waited}s"
    );
    // Writes after the rewrite go to the new incr file, in database 1.
    assert_eq!(conn.call(&["SET", "c", "3"]).await, simple("OK"));

    let copy = copy_aof(dir.path());
    let mut loaded = load(copy.path().to_owned()).await;
    assert_eq!(loaded.call(&["GET", "a"]).await, bulk("1"));
    assert_eq!(loaded.call(&["SELECT", "1"]).await, simple("OK"));
    assert_eq!(loaded.call(&["GET", "b"]).await, bulk("2"));
    assert_eq!(loaded.call(&["GET", "c"]).await, bulk("3"));
}

#[tokio::test]
// The lock is what holds up the rewrite, on another thread.
#[allow(clippy::await_holding_lock)]
async fn a_second_bgrewriteaof_while_one_runs_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let rewrite_held = hold.lock().unwrap();
    let port = start_held(dir.path(), AppendFsync::EverySec, Arc::clone(&hold));
    let mut conn = Client::connect(port).await;

    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(STARTED));
    assert_eq!(
        conn.call(&["BGREWRITEAOF"]).await,
        err("ERR Background append only file rewriting already in progress")
    );
    assert_eq!(info_field(&mut conn, "aof_rewrite_in_progress").await, "1");
    assert_ne!(
        info_field(&mut conn, "aof_current_rewrite_time_sec").await,
        "-1"
    );
    drop(rewrite_held);
    wait_for_rewrites(&mut conn, 1).await;
    assert_eq!(
        info_field(&mut conn, "aof_current_rewrite_time_sec").await,
        "-1"
    );
}

#[tokio::test]
async fn bgrewriteaof_in_a_transaction_is_scheduled_until_it_ends() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_with_aof_dir(None, dir.path().to_owned(), AppendFsync::No);
    let mut conn = Client::connect(port).await;
    assert_eq!(conn.call(&["MULTI"]).await, simple("OK"));
    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple("QUEUED"));
    assert_eq!(conn.call(&["EXEC"]).await, array(vec![simple(SCHEDULED)]));
    wait_for_rewrites(&mut conn, 1).await;
    assert_eq!(info_field(&mut conn, "aof_rewrite_scheduled").await, "0");
    assert!(manifest(dir.path()).starts_with("file appendonly.aof.2.base.rdb"));
}

/// As Redis' rewrite waits for its RDB child, one asked for while a
/// snapshot for replicas encodes starts once it is done.
#[tokio::test]
// The lock is what holds up the leader's encoding, on another thread.
#[allow(clippy::await_holding_lock)]
async fn bgrewriteaof_is_scheduled_while_a_snapshot_encodes() {
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let encoding_held = hold.lock().unwrap();
    let (path, encoding) = (dir.path().to_owned(), Arc::clone(&hold));
    let port = common::start_server_with_config(move |config| {
        config.replication = Rc::new(ReplicationHub::default().with_encoding_held(encoding));
        let (aof, _) =
            AofWriter::setup(&path, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof.set(Some(Rc::new(aof)));
    });
    let mut conn = Client::connect(port).await;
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

    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(SCHEDULED));
    assert_eq!(info_field(&mut conn, "aof_rewrite_scheduled").await, "1");
    assert_eq!(info_field(&mut conn, "aof_pending_rewrite").await, "1");
    // Asked for again, it is still only scheduled.
    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(SCHEDULED));
    sleep(Duration::from_millis(300)).await;
    assert_eq!(info_field(&mut conn, "aof_rewrites").await, "0");

    drop(encoding_held);
    wait_for_rewrites(&mut conn, 1).await;
    assert_eq!(info_field(&mut conn, "aof_rewrite_scheduled").await, "0");
}

/// With the AOF off, as in Redis, the rewrite writes a base and a
/// manifest naming it alone, which a server started with the AOF on
/// loads, adding an incr file after it.
#[tokio::test]
async fn bgrewriteaof_without_the_aof_writes_a_base_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    let port = common::start_server_with_config(move |config| config.dir = path);
    let mut conn = Client::connect(port).await;
    assert_eq!(conn.call(&["SET", "a", "1"]).await, simple("OK"));
    assert_eq!(info_field(&mut conn, "aof_enabled").await, "0");

    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(STARTED));
    wait_for_rewrites(&mut conn, 1).await;
    assert_eq!(
        manifest(dir.path()),
        "file appendonly.aof.1.base.rdb seq 1 type b\n"
    );
    // A second rewrite replaces the first's base.
    assert_eq!(conn.call(&["SET", "b", "2"]).await, simple("OK"));
    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(STARTED));
    wait_for_rewrites(&mut conn, 2).await;
    assert_eq!(
        files(dir.path()),
        ["appendonly.aof.2.base.rdb", "appendonly.aof.manifest"]
    );

    let mut loaded = load(dir.path().to_owned()).await;
    assert_eq!(loaded.call(&["GET", "a"]).await, bulk("1"));
    assert_eq!(loaded.call(&["GET", "b"]).await, bulk("2"));
    assert_eq!(
        manifest(dir.path()),
        "file appendonly.aof.2.base.rdb seq 2 type b\n\
         file appendonly.aof.3.incr.aof seq 3 type i\n"
    );
}

/// A leader that crashes while its rewrite runs, with `appendfsync
/// always`, loses no write it acknowledged: those made before the rewrite
/// are in the old files, and those made during it in the new incr file,
/// which the manifest names after them before any write goes to it.
#[tokio::test]
// The lock is what holds up the rewrite, on another thread.
#[allow(clippy::await_holding_lock)]
async fn a_crash_mid_rewrite_loses_no_acknowledged_write() {
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let rewrite_held = hold.lock().unwrap();
    let port = start_held(dir.path(), AppendFsync::Always, Arc::clone(&hold));
    let mut conn = Client::connect(port).await;
    assert_eq!(conn.call(&["SET", "before", "1"]).await, simple("OK"));
    assert_eq!(conn.call(&["RPUSH", "list", "a"]).await, int(1));

    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(STARTED));
    assert_eq!(conn.call(&["SET", "during", "2"]).await, simple("OK"));
    assert_eq!(conn.call(&["SELECT", "2"]).await, simple("OK"));
    assert_eq!(conn.call(&["RPUSH", "list", "b"]).await, int(1));
    assert_eq!(
        manifest(dir.path()),
        "file appendonly.aof.1.incr.aof seq 1 type i\n\
         file appendonly.aof.2.incr.aof seq 2 type i\n"
    );
    // The crash: the files as they are now.
    let crashed = copy_aof(dir.path());

    drop(rewrite_held);
    wait_for_rewrites(&mut conn, 1).await;
    assert_eq!(conn.call(&["SET", "after", "3"]).await, simple("OK"));
    let rewritten = copy_aof(dir.path());

    for (copy, after) in [(&crashed, Value::Null), (&rewritten, bulk("3"))] {
        let mut loaded = load(copy.path().to_owned()).await;
        assert_eq!(loaded.call(&["GET", "before"]).await, bulk("1"));
        assert_eq!(loaded.call(&["GET", "during"]).await, bulk("2"));
        assert_eq!(
            loaded.call(&["LRANGE", "list", "0", "-1"]).await,
            array(vec![bulk("a")])
        );
        assert_eq!(loaded.call(&["SELECT", "2"]).await, simple("OK"));
        assert_eq!(
            loaded.call(&["LRANGE", "list", "0", "-1"]).await,
            array(vec![bulk("b")])
        );
        assert_eq!(loaded.call(&["GET", "after"]).await, after);
    }
}

/// `WAITAOF` counts the writes fsynced to the old incr file before a
/// rewrite, to the new one while it runs, and after it, as the manifest
/// names every one of them throughout.
#[tokio::test]
// The lock is what holds up the rewrite, on another thread.
#[allow(clippy::await_holding_lock)]
async fn waitaof_counts_writes_during_and_after_a_rewrite() {
    for fsync in [AppendFsync::Always, AppendFsync::EverySec] {
        let dir = tempfile::tempdir().unwrap();
        let hold = Arc::new(Mutex::new(()));
        let rewrite_held = hold.lock().unwrap();
        let port = start_held(dir.path(), fsync, Arc::clone(&hold));
        let mut conn = Client::connect(port).await;
        let counted = array(vec![int(1), int(0)]);

        assert_eq!(conn.call(&["SET", "a", "1"]).await, simple("OK"));
        assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(STARTED));
        // Fsynced before the new incr file took over.
        assert_eq!(conn.call(&["WAITAOF", "1", "0", "5000"]).await, counted);
        assert_eq!(conn.call(&["SET", "b", "2"]).await, simple("OK"));
        assert_eq!(conn.call(&["WAITAOF", "1", "0", "5000"]).await, counted);

        drop(rewrite_held);
        wait_for_rewrites(&mut conn, 1).await;
        assert_eq!(conn.call(&["WAITAOF", "1", "0", "5000"]).await, counted);
        assert_eq!(conn.call(&["SET", "c", "3"]).await, simple("OK"));
        assert_eq!(conn.call(&["WAITAOF", "1", "0", "5000"]).await, counted);
    }
}

/// A rewrite that fails leaves the manifest naming every incr file, so
/// nothing written meanwhile is lost; the next one replaces them all.
#[tokio::test]
async fn a_failed_rewrite_keeps_every_incr_file_until_the_next() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_with_aof_dir(None, dir.path().to_owned(), AppendFsync::Always);
    let mut conn = Client::connect(port).await;
    assert_eq!(conn.call(&["SET", "a", "1"]).await, simple("OK"));
    // The base cannot replace a directory.
    let blocker = dir.path().join("appendonlydir/appendonly.aof.2.base.rdb");
    fs::create_dir(&blocker).unwrap();

    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(STARTED));
    wait_for_rewrites(&mut conn, 1).await;
    assert_eq!(
        info_field(&mut conn, "aof_last_bgrewrite_status").await,
        "err"
    );
    assert_eq!(
        info_field(&mut conn, "aof_rewrites_consecutive_failures").await,
        "1"
    );
    assert_eq!(conn.call(&["SET", "b", "2"]).await, simple("OK"));
    assert_eq!(
        manifest(dir.path()),
        "file appendonly.aof.1.incr.aof seq 1 type i\n\
         file appendonly.aof.2.incr.aof seq 2 type i\n"
    );
    let failed = copy_aof(dir.path());
    let mut loaded = load(failed.path().to_owned()).await;
    assert_eq!(loaded.call(&["GET", "a"]).await, bulk("1"));
    assert_eq!(loaded.call(&["GET", "b"]).await, bulk("2"));

    fs::remove_dir(&blocker).unwrap();
    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(STARTED));
    wait_for_rewrites(&mut conn, 2).await;
    assert_eq!(
        info_field(&mut conn, "aof_last_bgrewrite_status").await,
        "ok"
    );
    assert_eq!(
        info_field(&mut conn, "aof_rewrites_consecutive_failures").await,
        "0"
    );
    assert_eq!(
        files(dir.path()),
        [
            "appendonly.aof.3.base.rdb",
            "appendonly.aof.3.incr.aof",
            "appendonly.aof.manifest"
        ]
    );
    assert_eq!(conn.call(&["SET", "c", "3"]).await, simple("OK"));
    let mut loaded = load(dir.path().to_owned()).await;
    for (key, value) in [("a", "1"), ("b", "2"), ("c", "3")] {
        assert_eq!(loaded.call(&["GET", key]).await, bulk(value));
    }
}

#[tokio::test]
async fn info_reports_the_aof_fields_as_redis_does() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_with_aof_dir(None, dir.path().to_owned(), AppendFsync::No);
    let mut conn = Client::connect(port).await;
    for (field, value) in [
        ("aof_enabled", "1"),
        ("aof_rewrite_in_progress", "0"),
        ("aof_rewrite_scheduled", "0"),
        ("aof_last_rewrite_time_sec", "-1"),
        ("aof_current_rewrite_time_sec", "-1"),
        ("aof_last_bgrewrite_status", "ok"),
        ("aof_rewrites", "0"),
        ("aof_rewrites_consecutive_failures", "0"),
        ("aof_last_write_status", "ok"),
        ("aof_current_size", "0"),
        ("aof_base_size", "0"),
        ("aof_pending_rewrite", "0"),
        ("aof_buffer_length", "0"),
    ] {
        assert_eq!(info_field(&mut conn, field).await, value, "{field}");
    }
    assert_eq!(conn.call(&["SET", "a", "1"]).await, simple("OK"));
    // `SELECT 0`, then the `SET`.
    let written = "*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n";
    assert_eq!(
        info_field(&mut conn, "aof_current_size").await,
        written.len().to_string()
    );
    assert_eq!(info_field(&mut conn, "aof_base_size").await, "0");
    for (name, value) in [
        ("auto-aof-rewrite-percentage", "100"),
        ("auto-aof-rewrite-min-size", "67108864"),
    ] {
        assert_eq!(
            conn.call(&["CONFIG", "GET", name]).await,
            array(vec![bulk(name), bulk(value)])
        );
    }
}

/// As Redis' cron, a rewrite starts once the AOF grew by
/// `auto-aof-rewrite-percentage` since the last, past
/// `auto-aof-rewrite-min-size`, and its base size is where the next
/// growth counts from.
#[tokio::test]
async fn the_aof_is_rewritten_once_it_grows_enough() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    let port = common::start_server_with_config(move |config| {
        let (aof, _) =
            AofWriter::setup(&path, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof.set(Some(Rc::new(aof)));
        config.live.set_auto_aof_rewrite_min_size(100);
    });
    let mut conn = Client::connect(port).await;
    // Under the minimum size, nothing starts.
    assert_eq!(conn.call(&["SET", "a", "1"]).await, simple("OK"));
    sleep(Duration::from_millis(300)).await;
    assert_eq!(info_field(&mut conn, "aof_rewrites").await, "0");

    let value = "x".repeat(200);
    assert_eq!(conn.call(&["SET", "b", &value]).await, simple("OK"));
    wait_for_rewrites(&mut conn, 1).await;
    let base: u64 = info_field(&mut conn, "aof_base_size")
        .await
        .parse()
        .unwrap();
    assert_eq!(
        info_field(&mut conn, "aof_current_size").await,
        base.to_string()
    );
    // Not doubled since: no second rewrite.
    assert_eq!(conn.call(&["SET", "c", "1"]).await, simple("OK"));
    sleep(Duration::from_millis(300)).await;
    assert_eq!(info_field(&mut conn, "aof_rewrites").await, "1");
}

/// A full resync that lands while the replica's rewrite runs cancels it
/// and waits for it to end, then restarts the AOF from the new dataset, so
/// the rewrite of the old dataset never replaces the restart's manifest.
#[tokio::test]
// The lock is what holds up the rewrite and the restart, on another thread.
#[allow(clippy::await_holding_lock)]
async fn a_full_resync_during_a_rewrite_waits_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let first = common::start_server(None);
    let mut first_leader = Client::connect(first).await;
    assert_eq!(first_leader.call(&["SET", "old", "1"]).await, simple("OK"));
    let second = common::start_server(None);
    let mut second_leader = Client::connect(second).await;
    assert_eq!(second_leader.call(&["SET", "new", "2"]).await, simple("OK"));
    let hold = Arc::new(Mutex::new(()));
    let port = common::start_replica_with_aof_restart_held(
        first,
        dir.path().to_owned(),
        Arc::clone(&hold),
    );
    let mut replica = Client::connect(port).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "0").await;

    let rewrite_held = hold.lock().unwrap();
    assert_eq!(replica.call(&["BGREWRITEAOF"]).await, simple(STARTED));
    let second_port = second.to_string();
    assert_eq!(
        replica
            .call(&["REPLICAOF", "127.0.0.1", &second_port])
            .await,
        simple("OK")
    );
    // The snapshot is loaded, but the link stays down until the AOF
    // restarts from it, after the rewrite.
    for _ in 0..250 {
        if replica.call(&["GET", "new"]).await == bulk("2") {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(replica.call(&["GET", "new"]).await, bulk("2"));
    assert_eq!(info_field(&mut replica, "master_link_status").await, "down");
    drop(rewrite_held);
    wait_for_info(&mut replica, "master_link_status", "up").await;
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "0").await;
    // The rewrite was cancelled, which is not a failure.
    for (field, value) in [
        ("aof_last_bgrewrite_status", "ok"),
        ("aof_rewrites_consecutive_failures", "0"),
    ] {
        assert_eq!(info_field(&mut replica, field).await, value, "{field}");
    }
    assert_eq!(
        second_leader.call(&["SET", "streamed", "3"]).await,
        simple("OK")
    );
    assert_eq!(second_leader.call(&["WAIT", "1", "5000"]).await, int(1));
    // One full resync, not one more after the restart failed.
    assert_eq!(info_field(&mut second_leader, "rdb_saves").await, "1");

    let copy = copy_aof(dir.path());
    let mut loaded = load(copy.path().to_owned()).await;
    assert_eq!(loaded.call(&["GET", "old"]).await, Value::Null);
    assert_eq!(loaded.call(&["GET", "new"]).await, bulk("2"));
    assert_eq!(loaded.call(&["GET", "streamed"]).await, bulk("3"));
}

/// A replica promoted after loading a full resync's snapshot, while its
/// AOF still holds the dataset the snapshot replaced, counts no write as
/// fsynced for `WAITAOF` until the AOF restarts from the new dataset: a
/// crash before then would load the old dataset under the new writes.
#[tokio::test]
// The lock is what holds up the rewrite and the restart, on another thread.
#[allow(clippy::await_holding_lock)]
async fn a_replica_promoted_with_a_stale_aof_counts_no_write_until_it_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let first = common::start_server(None);
    let mut first_leader = Client::connect(first).await;
    assert_eq!(first_leader.call(&["SET", "old", "1"]).await, simple("OK"));
    let second = common::start_server(None);
    let mut second_leader = Client::connect(second).await;
    assert_eq!(second_leader.call(&["SET", "new", "2"]).await, simple("OK"));
    let hold = Arc::new(Mutex::new(()));
    let port = common::start_replica_with_aof_restart_held(
        first,
        dir.path().to_owned(),
        Arc::clone(&hold),
    );
    let mut replica = Client::connect(port).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "0").await;

    // A rewrite held up keeps the AOF from restarting after the resync.
    let rewrite_held = hold.lock().unwrap();
    assert_eq!(replica.call(&["BGREWRITEAOF"]).await, simple(STARTED));
    let second_port = second.to_string();
    assert_eq!(
        replica
            .call(&["REPLICAOF", "127.0.0.1", &second_port])
            .await,
        simple("OK")
    );
    for _ in 0..250 {
        if replica.call(&["GET", "new"]).await == bulk("2") {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(replica.call(&["GET", "new"]).await, bulk("2"));
    assert_eq!(
        replica.call(&["REPLICAOF", "NO", "ONE"]).await,
        simple("OK")
    );
    assert_eq!(replica.call(&["SET", "promoted", "4"]).await, simple("OK"));
    assert_eq!(
        replica.call(&["WAITAOF", "1", "0", "300"]).await,
        array(vec![int(0), int(0)])
    );

    // Once the rewrite ends, the AOF restarts from the new dataset.
    drop(rewrite_held);
    assert_eq!(
        replica.call(&["WAITAOF", "1", "0", "10000"]).await,
        array(vec![int(1), int(0)])
    );
    let copy = copy_aof(dir.path());
    let mut loaded = load(copy.path().to_owned()).await;
    assert_eq!(loaded.call(&["GET", "old"]).await, Value::Null);
    assert_eq!(loaded.call(&["GET", "new"]).await, bulk("2"));
    assert_eq!(loaded.call(&["GET", "promoted"]).await, bulk("4"));
}

/// A server whose AOF rewrites wait for `rewrite_hold` and whose
/// `BGSAVE`s wait for `save_hold`, saving into `dir`.
fn start_with_both_held(
    dir: &Path,
    rewrite_hold: Arc<Mutex<()>>,
    save_hold: Arc<Mutex<()>>,
) -> u16 {
    let dir = dir.to_owned();
    common::start_server_with_config(move |config| {
        let (aof, _) =
            AofWriter::setup(&dir, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config
            .aof
            .set(Some(Rc::new(aof.with_restart_held(rewrite_hold))));
        config.persistence.hold_saves(save_hold);
        config.dir = dir;
    })
}

/// As Redis' rewrite waits for its RDB child, one asked for while a
/// `BGSAVE` runs is scheduled and starts once the save is done.
#[tokio::test]
// The lock is what holds up the save, on another thread.
#[allow(clippy::await_holding_lock)]
async fn bgrewriteaof_is_scheduled_while_a_bgsave_runs() {
    let dir = tempfile::tempdir().unwrap();
    let saves = Arc::new(Mutex::new(()));
    let save_held = saves.lock().unwrap();
    let port = start_with_both_held(dir.path(), Arc::default(), Arc::clone(&saves));
    let mut conn = Client::connect(port).await;

    assert_eq!(
        conn.call(&["BGSAVE"]).await,
        simple("Background saving started")
    );
    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(SCHEDULED));
    assert_eq!(info_field(&mut conn, "aof_rewrite_scheduled").await, "1");
    sleep(Duration::from_millis(300)).await;
    assert_eq!(info_field(&mut conn, "aof_rewrites").await, "0");

    drop(save_held);
    wait_for_rewrites(&mut conn, 1).await;
    assert_eq!(info_field(&mut conn, "aof_rewrite_scheduled").await, "0");
    assert_eq!(info_field(&mut conn, "rdb_last_bgsave_status").await, "ok");
}

/// As in Redis, a `BGSAVE` while the AOF is rewritten is refused unless
/// scheduled, and a scheduled one starts once the rewrite is done.
#[tokio::test]
// The lock is what holds up the rewrite, on another thread.
#[allow(clippy::await_holding_lock)]
async fn bgsave_waits_for_a_running_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let rewrites = Arc::new(Mutex::new(()));
    let rewrite_held = rewrites.lock().unwrap();
    let port = start_with_both_held(dir.path(), Arc::clone(&rewrites), Arc::default());
    let mut conn = Client::connect(port).await;

    assert_eq!(conn.call(&["BGREWRITEAOF"]).await, simple(STARTED));
    assert_eq!(
        conn.call(&["BGSAVE"]).await,
        err(
            "ERR Another child process is active (AOF?): can't BGSAVE right now. \
             Use BGSAVE SCHEDULE in order to schedule a BGSAVE whenever possible."
        )
    );
    assert_eq!(
        conn.call(&["BGSAVE", "SCHEDULE"]).await,
        simple("Background saving scheduled")
    );
    sleep(Duration::from_millis(300)).await;
    assert_eq!(info_field(&mut conn, "rdb_bgsave_in_progress").await, "0");
    assert_eq!(info_field(&mut conn, "rdb_saves").await, "0");

    drop(rewrite_held);
    wait_for_rewrites(&mut conn, 1).await;
    wait_for_info(&mut conn, "rdb_saves", "1").await;
    wait_for_info(&mut conn, "rdb_bgsave_in_progress", "0").await;
    assert!(dir.path().join("dump.rdb").exists());
}

/// A replica's link killed while the AOF restart after its full resync
/// runs waits for the restart, which lets the next link continue the
/// stream, so it takes up the same master client, at once, rather than
/// pull another snapshot.
#[tokio::test]
// The lock is what holds up the restart, on another thread.
#[allow(clippy::await_holding_lock)]
async fn a_master_client_killed_during_the_aof_restart_continues_once_it_ends() {
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "k", "1"]).await, simple("OK"));
    let hold = Arc::new(Mutex::new(()));
    let restart_held = hold.lock().unwrap();
    let port = common::start_replica_with_aof_restart_held(
        leader_port,
        dir.path().to_owned(),
        Arc::clone(&hold),
    );
    let mut replica = Client::connect(port).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    let Value::Bulk(line) = replica.call(&["CLIENT", "LIST", "TYPE", "MASTER"]).await else {
        panic!("CLIENT LIST is not a bulk string");
    };
    let id = line.split(' ').next().unwrap().to_owned();
    assert!(id.starts_with("id="), "{line}");
    assert_eq!(
        replica.call(&["CLIENT", "KILL", "TYPE", "MASTER"]).await,
        int(1)
    );
    wait_for_info(&mut replica, "master_link_status", "down").await;
    assert_eq!(
        info_field(&mut replica, "aof_rewrite_in_progress").await,
        "1"
    );
    drop(restart_held);
    // Timed from the end of the restart, whose writes and fsyncs may take
    // a while on a loaded disk.
    wait_for_info(&mut replica, "aof_rewrite_in_progress", "0").await;
    let restarted = std::time::Instant::now();
    wait_for_info(&mut replica, "master_link_status", "up").await;
    // Sooner than the second a failed attempt waits.
    assert!(restarted.elapsed() < Duration::from_millis(900));
    let Value::Bulk(line) = replica.call(&["CLIENT", "LIST", "TYPE", "MASTER"]).await else {
        panic!("CLIENT LIST is not a bulk string");
    };
    assert!(line.starts_with(&format!("{id} ")), "{line}");
    assert_eq!(info_field(&mut leader, "rdb_saves").await, "1");
}
