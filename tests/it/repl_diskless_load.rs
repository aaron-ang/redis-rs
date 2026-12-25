//! How a replica loads the snapshot of a full sync, as Redis 8.12's
//! `repl-diskless-load` says: through its RDB file by default, or as it
//! arrives.

use crate::common;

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
/// after the first. While it is under way: its `INFO` `loading` and
/// `async_loading`, and its replies to `GET str`, from the first sync's
/// dataset, and to `REPLICAOF`, refused while a load is asynchronous.
struct Cut {
    first: Vec<String>,
    changes: String,
    during: Vec<String>,
    after: Vec<String>,
    before: Value,
    left: Value,
    loading: (String, String),
    get: Value,
    replicaof: Option<Value>,
}

/// Accept the replica's next connection to the fake leader on `leader`,
/// and send a full resync with half the fixture snapshot. Return the
/// connection once the replica `c` reports it has read that half: one
/// that receives the snapshot to disk has written it to a temporary file,
/// and one that flushes its dataset first has flushed it.
async fn send_half(leader: &TcpListener, c: &mut Client) -> Client {
    let mut conn = accept(leader).await;
    let mut burst = FULLRESYNC.to_vec();
    burst.extend(format!("${}\r\n", RDB.len()).as_bytes());
    burst.extend(&RDB[..RDB.len() / 2]);
    conn.raw_write(&burst).await;
    let half = (RDB.len() / 2).to_string();
    let start = Instant::now();
    while field(c, "replication", "master_sync_read_bytes").await != half {
        assert!(start.elapsed() < Duration::from_secs(10), "never read");
        sleep(Duration::from_millis(20)).await;
    }
    conn
}

/// `INFO` persistence's `loading` and `async_loading` of `c`.
async fn loading_state(c: &mut Client) -> (String, String) {
    (
        field(c, "persistence", "loading").await,
        field(c, "persistence", "async_loading").await,
    )
}

/// The `-LOADING` error.
fn loading_error() -> Value {
    common::err("LOADING Redis is loading the dataset in memory")
}

async fn cut_transfer(mode: &str) -> Cut {
    let (leader, dir, mut c) = replica(&[("repl-diskless-load", mode)]).await;
    let conn = full_resync(&leader).await;
    let first = files(dir.path());
    let before = dbsize(&mut c).await;
    let changes = field(&mut c, "persistence", "rdb_changes_since_last_save").await;
    drop(conn);

    let conn = send_half(&leader, &mut c).await;
    let during = files(dir.path());
    let loading = loading_state(&mut c).await;
    let get = c.call(&["GET", "str"]).await;
    // Only while a load refuses it, which would otherwise follow a leader
    // that is not there.
    let replicaof = if loading == ("0".into(), "0".into()) {
        None
    } else {
        Some(c.call(&["REPLICAOF", "127.0.0.1", "1"]).await)
    };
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
        loading,
        get,
        replicaof,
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
    // Not loading until all of it has arrived, as in Redis.
    assert_eq!(cut.loading, ("0".into(), "0".into()));
    assert_eq!(cut.get, common::bulk("hello"));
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
    // Loading from the flush, as in Redis.
    assert_eq!(cut.loading, ("1".into(), "0".into()));
    assert_eq!(cut.get, loading_error());
    assert_eq!(cut.replicaof, Some(loading_error()));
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
    // Loading asynchronously, serving the old dataset, as Redis does with
    // a snapshot of the same history: the first sync's replication ID.
    assert_eq!(cut.loading, ("0".into(), "1".into()));
    assert_eq!(cut.get, common::bulk("hello"));
    assert_eq!(cut.replicaof, Some(loading_error()));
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
    assert_eq!(cut.loading, ("0".into(), "0".into()));
    assert_eq!(cut.get, common::bulk("hello"));
}

/// The first sync of a replica in `mode`, cut halfway, while it loads as
/// it arrives: its `INFO` `loading` and `async_loading`, and its reply to
/// `GET`.
async fn first_sync_while_loading(mode: &str) -> ((String, String), Value) {
    let (leader, _dir, mut c) = replica(&[("repl-diskless-load", mode)]).await;
    let conn = send_half(&leader, &mut c).await;
    let state = loading_state(&mut c).await;
    let get = c.call(&["GET", "str"]).await;
    drop(conn);
    c.finish().await;
    (state, get)
}

/// A swap of a snapshot of another history, as a first sync's, refuses
/// clients while it loads, as Redis' does: its old dataset is of no use.
#[tokio::test]
async fn a_swapdb_load_of_another_history_refuses_clients() {
    let (state, get) = first_sync_while_loading("swapdb").await;
    assert_eq!(state, ("1".into(), "0".into()));
    assert_eq!(get, loading_error());
}

/// `on-empty-db` onto an empty dataset loads as `flushdb` does.
#[tokio::test]
async fn on_empty_db_loading_onto_an_empty_dataset_refuses_clients() {
    let (state, get) = first_sync_while_loading("on-empty-db").await;
    assert_eq!(state, ("1".into(), "0".into()));
    assert_eq!(get, loading_error());
}

/// `disabled`: loading from the file once all of it has arrived, slowed
/// by `key-load-delay`, refuses clients, and `INFO` shows how far it has
/// got, as Redis does; then the snapshot serves them.
#[tokio::test]
async fn a_load_from_the_rdb_file_refuses_clients_until_loaded() {
    let (leader, _dir, mut c) = replica(&[
        ("key-load-delay", "200000"),
        ("loading-process-events-interval-bytes", "1024"),
    ])
    .await;
    let mut conn = accept(&leader).await;
    let mut burst = FULLRESYNC.to_vec();
    burst.extend(format!("${}\r\n", RDB.len()).as_bytes());
    burst.extend(RDB);
    conn.raw_write(&burst).await;
    // Pipelined, so both are served at the same yield. Polled until the
    // first yield of the load, with later ones still to come, each after
    // a key's delay.
    let start = Instant::now();
    let (info, get) = loop {
        c.send_many(&[&["INFO", "persistence"], &["GET", "str"]])
            .await;
        let [Value::Bulk(info), get] = <[Value; 2]>::try_from(c.replies(2).await).unwrap() else {
            panic!("INFO is a bulk string");
        };
        if info.contains("loading:1\r\n") {
            break (info, get);
        }
        assert!(start.elapsed() < Duration::from_secs(10), "never loading");
        sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(get, loading_error());
    assert!(
        info.contains(&format!("loading_total_bytes:{}\r\n", RDB.len())),
        "{info}"
    );
    while field(&mut c, "persistence", "loading").await != "0" {
        assert!(start.elapsed() < Duration::from_secs(30), "never loaded");
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(c.call(&["GET", "str"]).await, common::bulk("hello"));
    assert_eq!(
        field(&mut c, "persistence", "loading_total_bytes").await,
        ""
    );
    drop(conn);
    c.finish().await;
}

/// A replica run as the binary, of a fake leader, so its exit status and
/// what it logs can be seen.
struct Binary {
    server: common::binary::Server,
    leader: TcpListener,
    output: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    readers: Vec<std::thread::JoinHandle<()>>,
    _dir: tempfile::TempDir,
}

impl Binary {
    /// Start the binary as a replica, with `--repl-diskless-load mode`.
    async fn start(mode: &str) -> Self {
        use std::io::Read;
        use std::process::{Command, Stdio};
        let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_redis-rs"))
            .args(["--port", "0", "--save", "", "--repl-diskless-load", mode])
            .arg("--replicaof")
            .arg(format!("127.0.0.1 {}", leader.local_addr().unwrap().port()))
            .arg("--dir")
            .arg(dir.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // TODO(#129): both pipes append their chunks to one buffer, so a stdout chunk can land
        // inside a stderr line and break a `contains` check on a whole log line;
        // `a_replica_exits_on_a_snapshot_with_a_bad_checksum` flaked so under IO=4. Fix: keep one
        // buffer per stream.
        // Both streams, read as they come, so neither pipe fills.
        let output: std::sync::Arc<std::sync::Mutex<Vec<u8>>> = std::sync::Arc::default();
        let pipes: [Box<dyn Read + Send>; 2] = [
            Box::new(child.stdout.take().unwrap()),
            Box::new(child.stderr.take().unwrap()),
        ];
        let readers = pipes
            .into_iter()
            .map(|mut pipe| {
                let output = std::sync::Arc::clone(&output);
                std::thread::spawn(move || {
                    let mut chunk = [0; 4096];
                    while let Ok(n @ 1..) = pipe.read(&mut chunk) {
                        output.lock().unwrap().extend_from_slice(&chunk[..n]);
                    }
                })
            })
            .collect();
        Self {
            server: common::binary::Server::from(child),
            leader,
            output,
            readers,
            _dir: dir,
        }
    }

    /// Send a full resync with `rdb` as its snapshot, on the replica's
    /// next connection.
    async fn full_resync(&self, rdb: &[u8]) -> Client {
        let mut conn = accept(&self.leader).await;
        let mut burst = FULLRESYNC.to_vec();
        burst.extend(format!("${}\r\n", rdb.len()).as_bytes());
        burst.extend(rdb);
        conn.raw_write(&burst).await;
        conn
    }

    /// The status the replica exits with, once it has, and all it logged
    /// read.
    async fn exit_code(&mut self) -> Option<i32> {
        let start = Instant::now();
        loop {
            if let Some(status) = self.server.0.try_wait().unwrap() {
                for reader in self.readers.drain(..) {
                    reader.join().unwrap();
                }
                return status.code();
            }
            assert!(start.elapsed() < Duration::from_secs(10), "never exited");
            sleep(Duration::from_millis(20)).await;
        }
    }

    /// What the replica has logged so far.
    fn output(&self) -> String {
        String::from_utf8_lossy(&self.output.lock().unwrap()).into_owned()
    }
}

/// The fixture with its checksum's last byte flipped.
fn bad_checksum() -> Vec<u8> {
    let mut rdb = RDB.to_vec();
    *rdb.last_mut().unwrap() ^= 0xff;
    rdb
}

/// The fixture with its first key, `str`, of type 100, which no Redis
/// has.
fn unknown_type() -> Vec<u8> {
    let mut rdb = RDB.to_vec();
    // After `SELECTDB 0`, `RESIZEDB` and the key's `FREQ`.
    assert_eq!(rdb[85], 0xf9);
    assert_eq!(&rdb[87..92], b"\x00\x03str");
    rdb[87] = 100;
    rdb
}

/// As Redis 8.12 does, a replica whose leader's snapshot fails its
/// checksum exits with status 1, however it loads it.
#[tokio::test]
async fn a_replica_exits_on_a_snapshot_with_a_bad_checksum() {
    for mode in ["disabled", "on-empty-db", "swapdb", "flushdb"] {
        let mut replica = Binary::start(mode).await;
        let _conn = replica.full_resync(&bad_checksum()).await;
        assert_eq!(replica.exit_code().await, Some(1), "{mode}");
        let output = replica.output();
        for line in [
            // As Redis' logs, byte for byte.
            "Wrong RDB checksum expected: (d4d13e90f59a35c4) but got (2bd13e90f59a35c4). \
                Aborting now.",
            "Terminating server after rdb file reading failure.",
        ] {
            assert!(output.contains(line), "{mode}: {output}");
        }
        assert!(!output.contains("Guru Meditation"), "{mode}: {output}");
    }
}

/// As Redis 8.12 does, a replica that fails to load its leader's
/// snapshot from its RDB file exits with status 1, whatever the error.
#[tokio::test]
async fn a_replica_exits_on_a_snapshot_it_cannot_load_from_disk() {
    let mut replica = Binary::start("disabled").await;
    let _conn = replica.full_resync(&unknown_type()).await;
    assert_eq!(replica.exit_code().await, Some(1));
    let output = replica.output();
    assert!(
        output.contains("Terminating server after rdb file reading failure."),
        "{output}"
    );
}

/// As Redis 8.12 does, a replica that fails to load a snapshot as it
/// arrives, other than on a bad checksum, syncs again: Redis blames a
/// broken connection for such an error.
#[tokio::test]
async fn a_replica_syncs_again_after_a_snapshot_it_cannot_load_as_it_arrives() {
    for mode in ["on-empty-db", "swapdb", "flushdb"] {
        let mut replica = Binary::start(mode).await;
        let _conn = replica.full_resync(&unknown_type()).await;
        let _again = accept(&replica.leader).await;
        assert_eq!(replica.server.0.try_wait().unwrap(), None, "{mode}");
    }
}

/// While it loads its leader's snapshot, from its RDB file or as it
/// arrives, a replica sends the leader newlines, at most one a second, as
/// Redis' `rdbLoadProgressCallback` does, and counts them in none of
/// `INFO stats`' bytes, as Redis writes them past its clients.
#[tokio::test]
async fn a_replica_sends_newlines_while_it_loads_the_snapshot() {
    let rdb = keys_past_the_interval().await;
    for mode in ["disabled", "on-empty-db"] {
        let (leader, _dir, mut c) = replica(&[
            ("repl-diskless-load", mode),
            // Two seconds for the keys, each loaded past the interval, so
            // the load yields far more often than once a second.
            ("key-load-delay", "50000"),
            ("loading-process-events-interval-bytes", "1024"),
        ])
        .await;
        let mut conn = accept(&leader).await;
        let mut burst = FULLRESYNC.to_vec();
        burst.extend(format!("${}\r\n", rdb.len()).as_bytes());
        burst.extend(&rdb);
        burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
        let start = Instant::now();
        conn.raw_write(&burst).await;
        let ack = common::ack("100");
        let frame = encode(&["REPLCONF", "ACK", "100"]);
        let received = conn.read_until(&ack).await;
        let elapsed = start.elapsed();
        let psync = b"PSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n";
        let at = received
            .windows(psync.len())
            .position(|w| w == psync)
            .expect("no PSYNC")
            + psync.len();
        // Up to the acknowledgement's array header.
        let newlines = &received[at..received.len() - ack.len() - b"*3\r\n".len()];
        assert!(
            !newlines.is_empty() && newlines.iter().all(|&b| b == b'\n'),
            "{mode}: {newlines:?}"
        );
        // One in each second the load touched, at most.
        assert!(
            newlines.len() as u64 <= elapsed.as_secs() + 2,
            "{mode}: {} newlines in {elapsed:?}",
            newlines.len()
        );
        // The replies to `CONFIG SET`, then acknowledgements only, all as
        // long as the first, of offset 100, so none of the newlines, which
        // are fewer than an acknowledgement's bytes.
        let Value::Bulk(info) = c.call(&["INFO", "stats"]).await else {
            panic!("INFO is a bulk string");
        };
        let output: usize = info
            .lines()
            .find_map(|line| line.strip_prefix("total_net_output_bytes:"))
            .unwrap()
            .parse::<usize>()
            .unwrap()
            - 3 * "+OK\r\n".len();
        assert!(newlines.len() < frame.len());
        assert!(
            output > 0 && output.is_multiple_of(frame.len()),
            "{mode}: {output} bytes written"
        );
        drop(conn);
        c.finish().await;
    }
}

/// The keys [`fill_past_the_interval`] sets.
const KEYS_PAST_THE_INTERVAL: i64 = 40;

/// Set [`KEYS_PAST_THE_INTERVAL`] keys on `c`, with `rdbcompression` off,
/// each of a value longer than the `loading-process-events-interval-bytes`
/// of 1024 the tests set, so a load of their snapshot yields after each.
async fn fill_past_the_interval(c: &mut Client) {
    assert_eq!(
        c.call(&["CONFIG", "SET", "rdbcompression", "no"]).await,
        ok()
    );
    let value = "x".repeat(2048);
    for i in 0..KEYS_PAST_THE_INTERVAL {
        let key = format!("k{i}");
        assert_eq!(c.call(&["SET", &key, &value]).await, ok());
    }
}

/// The snapshot of the keys [`fill_past_the_interval`] sets, as a server
/// saves it.
async fn keys_past_the_interval() -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_in(None, dir.path().to_path_buf());
    let mut c = Client::connect(port).await;
    fill_past_the_interval(&mut c).await;
    assert_eq!(c.call(&["SAVE"]).await, ok());
    c.finish().await;
    std::fs::read(dir.path().join("dump.rdb")).unwrap()
}

/// A leader keeps a replica that takes longer than `repl-timeout` to load
/// its snapshot, from its RDB file or as it arrives, as the newlines the
/// replica sends meanwhile keep the link alive, as in Redis. Without them
/// the leader would drop it, and it would connect again.
#[tokio::test]
async fn a_leader_keeps_a_replica_that_loads_for_longer_than_the_timeout() {
    for mode in ["disabled", "on-empty-db"] {
        let leader_port = common::start_server(None);
        let mut leader = Client::connect(leader_port).await;
        // Newlines go once in each second the load yields in, so up to a
        // second and a yield apart.
        assert_eq!(
            leader.call(&["CONFIG", "SET", "repl-timeout", "2"]).await,
            ok()
        );
        fill_past_the_interval(&mut leader).await;
        let replica_port = common::start_server(None);
        let mut c = Client::connect(replica_port).await;
        for (name, value) in [
            ("repl-diskless-load", mode),
            // Four seconds for the keys.
            ("key-load-delay", "100000"),
            ("loading-process-events-interval-bytes", "1024"),
        ] {
            assert_eq!(c.call(&["CONFIG", "SET", name, value]).await, ok());
        }
        let port = leader_port.to_string();
        assert_eq!(c.call(&["REPLICAOF", "127.0.0.1", &port]).await, ok());
        let start = Instant::now();
        while field(&mut c, "replication", "master_link_status").await != "up" {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "{mode}: never up"
            );
            sleep(Duration::from_millis(20)).await;
        }
        assert!(
            start.elapsed() > Duration::from_secs(3),
            "{mode}: loaded too soon"
        );
        // Long enough for a replica the leader dropped to have seen the
        // cut and connected again.
        sleep(Duration::from_secs(2)).await;
        // This client's connection and the replica's one.
        assert_eq!(
            field(&mut leader, "stats", "total_connections_received").await,
            "2",
            "{mode}"
        );
        assert_eq!(
            field(&mut c, "replication", "master_link_status").await,
            "up",
            "{mode}"
        );
        assert_eq!(dbsize(&mut c).await, int(KEYS_PAST_THE_INTERVAL), "{mode}");
        leader.finish().await;
        c.finish().await;
    }
}

/// Without a diskless load, a replica sends no newline while the snapshot
/// is written to its temporary file, as Redis' `readSyncBulkPayload` does
/// not: only its load sends them.
#[tokio::test]
async fn a_replica_sends_no_newline_while_the_snapshot_arrives_to_disk() {
    // Half the fixture is past the interval, where a load would send one.
    let (leader, _dir, mut c) = replica(&[("loading-process-events-interval-bytes", "1024")]).await;
    let mut conn = send_half(&leader, &mut c).await;
    conn.read_until(b"PSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n").await;
    // Long enough for a newline sent as the half arrived to come.
    let sent = conn.read_up_to(1, Duration::from_millis(2500)).await;
    assert!(sent.is_empty(), "{sent:?}");
    drop(conn);
    c.finish().await;
}
