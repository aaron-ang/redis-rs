//! How a replica loads the snapshot of a full sync, as Redis 8.12's
//! `repl-diskless-load` says: through its RDB file by default, or as it
//! arrives.

mod common;

use std::path::Path;
use std::time::Duration;

use common::{encode, int, ok, Client, Value};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout, Instant};

const RDB: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/redis-8.12-all-types.rdb"
));

/// The handshake a fake leader answers, up to a full resync's reply.
const FULLRESYNC: &[u8] = b"+PONG\r\n+OK\r\n+OK\r\n+FULLRESYNC 0123 100\r\n";

/// Accept the replica's connection to the fake leader on `leader`, and
/// send a full resync with the fixture snapshot, then a `GETACK`. Return
/// the connection once the replica has loaded it and acknowledged.
async fn full_resync(leader: &TcpListener) -> Client {
    let mut conn = accept(leader).await;
    let mut burst = FULLRESYNC.to_vec();
    burst.extend(format!("${}\r\n", RDB.len()).as_bytes());
    burst.extend(RDB);
    burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.raw_write(&burst).await;
    conn.read_until(&common::ack("100")).await;
    conn
}

/// Accept the replica's next connection to the fake leader on `leader`.
async fn accept(leader: &TcpListener) -> Client {
    let accept = timeout(Duration::from_secs(10), leader.accept());
    Client::from(accept.await.expect("the replica connects").unwrap().0)
}

/// The names of the files in `dir`, sorted.
fn files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// Whether `name` is the temporary file Redis receives a snapshot in:
/// `temp-<unix time>.<pid>.rdb`.
fn is_receiving(name: &str) -> bool {
    let Some(middle) = name
        .strip_prefix("temp-")
        .and_then(|rest| rest.strip_suffix(".rdb"))
    else {
        return false;
    };
    let pid = std::process::id().to_string();
    middle.split_once('.').is_some_and(|(time, id)| {
        !time.is_empty() && time.bytes().all(|b| b.is_ascii_digit()) && id == pid
    })
}

/// The value of `name` in the `INFO` `section` of `c`, or an empty string
/// if it shows none.
async fn field(c: &mut Client, section: &str, name: &str) -> String {
    let Value::Bulk(info) = c.call(&["INFO", section]).await else {
        panic!("INFO is a bulk string");
    };
    let prefix = format!("{name}:");
    info.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_default()
        .to_owned()
}

async fn dbsize(c: &mut Client) -> Value {
    c.call(&["DBSIZE"]).await
}

/// A replica in a directory of its own, of a fake leader, with `settings`
/// set before it syncs.
async fn replica(settings: &[(&str, &str)]) -> (TcpListener, tempfile::TempDir, Client) {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(
        Some(leader.local_addr().unwrap().port()),
        dir.path().to_path_buf(),
    );
    let mut c = Client::connect(port).await;
    for (name, value) in settings {
        assert_eq!(c.call(&["CONFIG", "SET", name, value]).await, ok());
    }
    (leader, dir, c)
}

/// By default a replica writes its leader's snapshot to its RDB file,
/// byte for byte, and loads it from there, as Redis does with
/// `repl-diskless-load disabled`.
#[tokio::test]
async fn a_replica_writes_the_leaders_snapshot_to_its_rdb_file() {
    let (leader, dir, mut c) = replica(&[]).await;
    let _conn = full_resync(&leader).await;
    assert_eq!(files(dir.path()), ["dump.rdb"]);
    assert_eq!(std::fs::read(dir.path().join("dump.rdb")).unwrap(), RDB);
    assert_eq!(c.call(&["GET", "str"]).await, common::bulk("hello"));
    assert_eq!(
        c.call(&["CONFIG", "GET", "repl-diskless-load"]).await,
        common::array(vec![
            common::bulk("repl-diskless-load"),
            common::bulk("disabled")
        ])
    );
    c.finish().await;
}

/// With `rdb-del-sync-files` on, a replica without `save` rules removes
/// the RDB file once it has loaded it, and one with `save` rules keeps
/// it.
#[tokio::test]
async fn rdb_del_sync_files_removes_the_snapshot_without_save_rules() {
    let (leader, dir, mut c) = replica(&[("rdb-del-sync-files", "yes")]).await;
    let conn = full_resync(&leader).await;
    assert_eq!(files(dir.path()), Vec::<String>::new());
    assert_eq!(c.call(&["GET", "str"]).await, common::bulk("hello"));

    assert_eq!(c.call(&["CONFIG", "SET", "save", "3600 1"]).await, ok());
    drop(conn);
    let _conn = full_resync(&leader).await;
    assert_eq!(files(dir.path()), ["dump.rdb"]);
    c.finish().await;
}

/// What a replica in `mode` keeps of a full sync whose transfer the
/// leader cuts halfway, after a first that loaded: the files in its
/// directory after the first, while the second is under way, and after
/// it, its `DBSIZE` before and after, and its changes since the last save
/// after the first.
struct Cut {
    first: Vec<String>,
    changes: String,
    during: Vec<String>,
    after: Vec<String>,
    before: Value,
    left: Value,
}

async fn cut_transfer(mode: &str) -> Cut {
    let (leader, dir, mut c) = replica(&[("repl-diskless-load", mode)]).await;
    let conn = full_resync(&leader).await;
    let first = files(dir.path());
    let before = dbsize(&mut c).await;
    let changes = field(&mut c, "persistence", "rdb_changes_since_last_save").await;
    drop(conn);

    let mut conn = accept(&leader).await;
    let mut burst = FULLRESYNC.to_vec();
    burst.extend(format!("${}\r\n", RDB.len()).as_bytes());
    burst.extend(&RDB[..RDB.len() / 2]);
    conn.raw_write(&burst).await;
    // Under way once the replica has read the half sent: one that
    // receives the snapshot to disk has written it to a temporary file, and
    // one that flushes its dataset first has flushed it.
    let half = (RDB.len() / 2).to_string();
    let start = Instant::now();
    while field(&mut c, "replication", "master_sync_read_bytes").await != half {
        assert!(start.elapsed() < Duration::from_secs(10), "never read");
        sleep(Duration::from_millis(20)).await;
    }
    let during = files(dir.path());
    drop(conn);
    // Down once the replica has seen the cut.
    let start = Instant::now();
    while field(&mut c, "replication", "master_link_status").await != "down"
        || field(&mut c, "replication", "master_sync_in_progress").await != "0"
    {
        assert!(start.elapsed() < Duration::from_secs(10), "never down");
        sleep(Duration::from_millis(20)).await;
    }
    let left = dbsize(&mut c).await;
    let after = files(dir.path());
    c.finish().await;
    Cut {
        first,
        changes,
        during,
        after,
        before,
        left,
    }
}

/// `disabled`: the transfer is written to a temporary file, removed once
/// it is cut, and the dataset stays as it was.
#[tokio::test]
async fn a_cut_transfer_to_disk_keeps_the_dataset() {
    let cut = cut_transfer("disabled").await;
    assert_eq!(cut.first, ["dump.rdb"]);
    assert_eq!(cut.changes, "0");
    assert_eq!(cut.during.len(), 2, "{:?}", cut.during);
    assert_eq!(cut.during[0], "dump.rdb");
    assert!(is_receiving(&cut.during[1]), "{:?}", cut.during);
    assert_eq!(cut.after, ["dump.rdb"]);
    assert_ne!(cut.before, int(0));
    assert_eq!(cut.left, cut.before);
}

/// `flushdb`: the dataset is flushed before the snapshot is read, so a
/// cut transfer leaves it empty, and no file is written.
#[tokio::test]
async fn a_cut_flushdb_transfer_leaves_the_dataset_empty() {
    let cut = cut_transfer("flushdb").await;
    assert_eq!(cut.first, Vec::<String>::new());
    // Counted, as Redis does after a load it saved nothing of.
    assert_eq!(cut.changes, "1");
    assert_eq!(cut.during, Vec::<String>::new());
    assert_eq!(cut.after, Vec::<String>::new());
    assert_ne!(cut.before, int(0));
    assert_eq!(cut.left, int(0));
}

/// `swapdb`: the snapshot replaces the dataset only once it has loaded,
/// so a cut transfer keeps it, and no file is written.
#[tokio::test]
async fn a_cut_swapdb_transfer_keeps_the_dataset() {
    let cut = cut_transfer("swapdb").await;
    assert_eq!(cut.first, Vec::<String>::new());
    // Counted, as Redis does after a load it saved nothing of.
    assert_eq!(cut.changes, "1");
    assert_eq!(cut.during, Vec::<String>::new());
    assert_eq!(cut.after, Vec::<String>::new());
    assert_ne!(cut.before, int(0));
    assert_eq!(cut.left, cut.before);
}

/// `on-empty-db`: the first sync, onto an empty dataset, loads as it
/// arrives, and the next, onto the dataset it loaded, goes through a
/// temporary file, as `disabled` does.
#[tokio::test]
async fn on_empty_db_loads_as_it_arrives_only_onto_an_empty_dataset() {
    let cut = cut_transfer("on-empty-db").await;
    assert_eq!(cut.first, Vec::<String>::new());
    // Counted, as Redis does after a load it saved nothing of.
    assert_eq!(cut.changes, "1");
    assert_eq!(cut.during.len(), 1, "{:?}", cut.during);
    assert!(is_receiving(&cut.during[0]), "{:?}", cut.during);
    assert_eq!(cut.after, Vec::<String>::new());
    assert_ne!(cut.before, int(0));
    assert_eq!(cut.left, cut.before);
}
