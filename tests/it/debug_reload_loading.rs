//! `DEBUG RELOAD` and `DEBUG LOADAOF` load as Redis 8.12's `rdbLoad` and
//! `loadAppendOnlyFiles` do: other clients see `loading:1` and are
//! refused with `-LOADING` but for the commands flagged `loading`, and a
//! `CONFIG SET appendonly` made meanwhile takes effect once the load ends.
//!
//! Each load is held by the test at its first step that serves clients
//! (see `Loading::hold`), so it is seen in progress whatever the speed of
//! the machine.

use crate::common;

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{array, bulk, err, int, ok, simple, Client, Value};
use redis_rs::{ProtectedAction, ReplicationHub};
use tokio::time::sleep;

/// Keys in each dataset loaded: enough for the load to serve clients.
const KEYS: i64 = 2000;

fn loading_error() -> Value {
    err("LOADING Redis is loading the dataset in memory")
}

/// Start a server, a replica of the server on `leader_port` if given,
/// that lets every client run `DEBUG`, with its files in `dir`, whose
/// loads wait at each step that serves clients while `hold` is held.
fn start_held(leader_port: Option<u16>, dir: &Path, hold: &Arc<Mutex<()>>) -> u16 {
    let (dir, hold) = (dir.to_owned(), Arc::clone(hold));
    common::start_server_with(leader_port, move |config| {
        config.dir = dir;
        config.enable_debug_command = ProtectedAction::Yes;
        config.loading.hold(hold);
    })
}

/// The value of `name` in `INFO`, or `""` if it is not there.
async fn field(c: &mut Client, name: &str) -> String {
    let Value::Bulk(info) = c.call(&["INFO"]).await else {
        panic!("INFO is a bulk string");
    };
    let prefix = format!("{name}:");
    info.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_default()
        .to_owned()
}

/// Poll `INFO` until `name` is `value`.
async fn wait_for(c: &mut Client, name: &str, value: &str) {
    let start = Instant::now();
    while field(c, name).await != value {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "{name} never became {value}"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

/// Fill the dataset with [`KEYS`] keys and have loads serve clients
/// after each KiB they read, as often as Redis allows.
async fn populate(c: &mut Client) {
    assert_eq!(
        c.call(&["DEBUG", "POPULATE", &KEYS.to_string()]).await,
        ok()
    );
    assert_eq!(
        c.call(&[
            "CONFIG",
            "SET",
            "loading-process-events-interval-bytes",
            "1024"
        ])
        .await,
        ok()
    );
}

/// While another client loads, commands without the `loading` flag are
/// refused, alone or queued, as are other loads, and those with it run.
async fn check_refused_while_loading(c: &mut Client) {
    assert_eq!(c.call(&["PING"]).await, loading_error());
    assert_eq!(c.call(&["GET", "key:1"]).await, loading_error());
    assert_eq!(c.call(&["SET", "a", "b"]).await, loading_error());
    assert_eq!(c.call(&["DEBUG", "RELOAD"]).await, loading_error());
    assert_eq!(c.call(&["DEBUG", "LOADAOF"]).await, loading_error());
    assert_eq!(c.call(&["ECHO", "served"]).await, bulk("served"));
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(c.call(&["GET", "key:1"]).await, loading_error());
    assert_eq!(
        c.call(&["EXEC"]).await,
        err("EXECABORT Transaction discarded because of previous errors.")
    );
    assert_eq!(field(c, "loading").await, "1");
    assert_eq!(field(c, "async_loading").await, "0");
}

fn appendonly(value: &str) -> Value {
    array(vec![bulk("appendonly"), bulk(value)])
}

/// `DEBUG RELOAD` loads the RDB file as a load at startup does, showing
/// its progress in `INFO`, and an `appendonly yes` set meanwhile only
/// turns the AOF on, with its first rewrite, once it has loaded.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn debug_reload_loads_and_defers_appendonly_yes() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let port = start_held(None, dir.path(), &gate);
    let mut reloader = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    populate(&mut reloader).await;

    let held = gate.lock().unwrap();
    reloader.send(&["DEBUG", "RELOAD"]).await;
    wait_for(&mut c, "loading", "1").await;
    check_refused_while_loading(&mut c).await;
    // Saved before it loads, so the file loaded is whole.
    let size = std::fs::metadata(dir.path().join("dump.rdb"))
        .unwrap()
        .len();
    assert_eq!(field(&mut c, "loading_total_bytes").await, size.to_string());
    let loaded: u64 = field(&mut c, "loading_loaded_bytes").await.parse().unwrap();
    assert!(loaded > 0 && loaded < size, "{loaded} of {size}");

    assert_eq!(c.call(&["CONFIG", "SET", "appendonly", "yes"]).await, ok());
    assert_eq!(
        c.call(&["CONFIG", "GET", "appendonly"]).await,
        appendonly("yes")
    );
    assert_eq!(field(&mut c, "aof_enabled").await, "0");
    assert_eq!(field(&mut c, "aof_rewrite_in_progress").await, "0");
    assert_eq!(field(&mut c, "aof_rewrite_scheduled").await, "0");
    assert_eq!(field(&mut c, "loading").await, "1", "loaded while held");

    drop(held);
    assert_eq!(reloader.reply().await, ok());
    assert_eq!(field(&mut c, "loading").await, "0");
    assert_eq!(field(&mut c, "loading_total_bytes").await, "");
    assert_eq!(c.call(&["DBSIZE"]).await, int(KEYS));
    assert_eq!(c.call(&["GET", "key:1"]).await, bulk("value:1"));
    assert_eq!(field(&mut c, "aof_enabled").await, "1");
    wait_for(&mut c, "aof_rewrite_in_progress", "0").await;
    assert_eq!(field(&mut c, "aof_last_bgrewrite_status").await, "ok");
    // The rewrite wrote the dataset reloaded, which `DEBUG LOADAOF`
    // loads back.
    assert_eq!(c.call(&["DEBUG", "LOADAOF"]).await, ok());
    assert_eq!(c.call(&["DBSIZE"]).await, int(KEYS));
}

/// `DEBUG LOADAOF` loads the AOF as a load at startup does, and an
/// `appendonly no` set meanwhile only turns the AOF off once it has
/// loaded.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn debug_loadaof_loads_and_defers_appendonly_no() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let port = start_held(None, dir.path(), &gate);
    let mut reloader = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    populate(&mut reloader).await;
    // The dataset goes to the AOF's base, then writes to its incr file.
    assert_eq!(c.call(&["CONFIG", "SET", "appendonly", "yes"]).await, ok());
    wait_for(&mut c, "aof_rewrite_in_progress", "0").await;
    assert_eq!(c.call(&["SET", "after", "rewrite"]).await, ok());

    let held = gate.lock().unwrap();
    reloader.send(&["DEBUG", "LOADAOF"]).await;
    wait_for(&mut c, "loading", "1").await;
    check_refused_while_loading(&mut c).await;
    assert_eq!(c.call(&["CONFIG", "SET", "appendonly", "no"]).await, ok());
    assert_eq!(
        c.call(&["CONFIG", "GET", "appendonly"]).await,
        appendonly("no")
    );
    assert_eq!(field(&mut c, "aof_enabled").await, "1");
    assert_eq!(field(&mut c, "loading").await, "1", "loaded while held");

    drop(held);
    assert_eq!(reloader.reply().await, ok());
    assert_eq!(field(&mut c, "loading").await, "0");
    assert_eq!(field(&mut c, "aof_enabled").await, "0");
    assert_eq!(c.call(&["DBSIZE"]).await, int(KEYS + 1));
    assert_eq!(c.call(&["GET", "after"]).await, bulk("rewrite"));
}

/// A reader blocked on a key the AOF's base holds is not served by a
/// command run while the AOF replays, from half a dataset: here it would
/// pop from a list the replay then renames away.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn a_load_serves_no_blocked_reader_before_it_ends() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let port = start_held(None, dir.path(), &gate);
    let mut reloader = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    let mut reader = Client::connect(port).await;
    // In the base, small enough that its read serves no client, so the
    // load is held where the replay starts, the base installed.
    assert_eq!(c.call(&["RPUSH", "l", "a", "b"]).await, int(2));
    assert_eq!(c.call(&["CONFIG", "SET", "appendonly", "yes"]).await, ok());
    wait_for(&mut c, "aof_rewrite_in_progress", "0").await;
    assert_eq!(c.call(&["RENAME", "l", "m"]).await, ok());
    reader.send(&["BLPOP", "l", "0"]).await;
    wait_for(&mut c, "blocked_clients", "1").await;

    let held = gate.lock().unwrap();
    reloader.send(&["DEBUG", "LOADAOF"]).await;
    wait_for(&mut c, "loading", "1").await;
    assert_eq!(field(&mut c, "blocked_clients").await, "1");
    drop(held);
    assert_eq!(reloader.reply().await, ok());
    assert_eq!(
        c.call(&["LRANGE", "m", "0", "-1"]).await,
        array(vec![bulk("a"), bulk("b")])
    );
    assert_eq!(field(&mut c, "blocked_clients").await, "1");
}

/// As [`a_load_serves_no_blocked_reader_before_it_ends`], with an
/// `XREAD`, woken by the base it would read from, which the replay then
/// deletes.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn a_load_wakes_no_xread_before_it_ends() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let port = start_held(None, dir.path(), &gate);
    let mut reloader = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    let mut reader = Client::connect(port).await;
    assert_eq!(c.call(&["XADD", "s", "1-1", "f", "v"]).await, bulk("1-1"));
    assert_eq!(c.call(&["CONFIG", "SET", "appendonly", "yes"]).await, ok());
    wait_for(&mut c, "aof_rewrite_in_progress", "0").await;
    assert_eq!(c.call(&["DEL", "s"]).await, int(1));
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "0-0"])
        .await;
    wait_for(&mut c, "blocked_clients", "1").await;

    let held = gate.lock().unwrap();
    reloader.send(&["DEBUG", "LOADAOF"]).await;
    wait_for(&mut c, "loading", "1").await;
    drop(held);
    assert_eq!(reloader.reply().await, ok());
    assert_eq!(c.call(&["EXISTS", "s"]).await, int(0));
    assert_eq!(field(&mut c, "blocked_clients").await, "1");
    // What it reads is only what came after the load.
    assert_eq!(c.call(&["XADD", "s", "2-1", "f", "w"]).await, bulk("2-1"));
    assert_eq!(
        reader.reply().await,
        array(vec![array(vec![
            bulk("s"),
            array(vec![array(vec![
                bulk("2-1"),
                array(vec![bulk("f"), bulk("w")])
            ])])
        ])])
    );
}

/// Set back to what it was while a load runs, `appendonly` changes
/// nothing once it ends.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn appendonly_set_back_while_loading_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let port = start_held(None, dir.path(), &gate);
    let mut reloader = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    populate(&mut reloader).await;

    let held = gate.lock().unwrap();
    reloader.send(&["DEBUG", "RELOAD"]).await;
    wait_for(&mut c, "loading", "1").await;
    assert_eq!(c.call(&["CONFIG", "SET", "appendonly", "yes"]).await, ok());
    assert_eq!(c.call(&["CONFIG", "SET", "appendonly", "no"]).await, ok());
    drop(held);
    assert_eq!(reloader.reply().await, ok());
    assert_eq!(field(&mut c, "aof_enabled").await, "0");
    assert_eq!(field(&mut c, "aof_rewrite_in_progress").await, "0");
    assert!(!dir.path().join("appendonlydir").exists());
}

/// A load that fails leaves an `appendonly` set meanwhile to the next
/// load that succeeds, as Redis applies it only once a load succeeds.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn a_failed_reload_leaves_appendonly_to_the_next() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let port = start_held(None, dir.path(), &gate);
    let mut reloader = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    populate(&mut reloader).await;
    assert_eq!(reloader.call(&["SAVE"]).await, ok());

    // Loaded over the dataset without `MERGE`, every key is a duplicate.
    let held = gate.lock().unwrap();
    reloader
        .send(&["DEBUG", "RELOAD", "NOSAVE", "NOFLUSH"])
        .await;
    wait_for(&mut c, "loading", "1").await;
    assert_eq!(c.call(&["CONFIG", "SET", "appendonly", "yes"]).await, ok());
    drop(held);
    assert_eq!(
        reloader.reply().await,
        err("ERR Error trying to load the RDB dump, check server logs.")
    );
    assert_eq!(field(&mut c, "aof_enabled").await, "0");
    assert_eq!(
        c.call(&["CONFIG", "GET", "appendonly"]).await,
        appendonly("yes")
    );

    assert_eq!(c.call(&["DEBUG", "RELOAD"]).await, ok());
    assert_eq!(field(&mut c, "aof_enabled").await, "1");
    wait_for(&mut c, "aof_rewrite_in_progress", "0").await;
}

/// Inside a transaction, `DEBUG RELOAD` serves no other client, so none
/// runs inside it, and an `appendonly` it follows took effect at once.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn debug_reload_in_a_transaction_serves_no_client() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let port = start_held(None, dir.path(), &gate);
    let mut c = Client::connect(port).await;
    populate(&mut c).await;
    // Held, a load that served clients would never end.
    let _held = gate.lock().unwrap();
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(c.call(&["DEBUG", "RELOAD"]).await, simple("QUEUED"));
    assert_eq!(c.call(&["DBSIZE"]).await, simple("QUEUED"));
    let exec = tokio::time::timeout(Duration::from_secs(60), c.call(&["EXEC"]));
    assert_eq!(
        exec.await.expect("EXEC never ended"),
        array(vec![ok(), int(KEYS)])
    );
}

/// A replica's link applies nothing the leader sends while a `DEBUG
/// RELOAD` loads, which would load over it, and applies it once loaded.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn a_replica_applies_the_stream_once_reloaded() {
    // No `PING` in the test's time, which would move the offsets it
    // waits for.
    let leader_port = common::start_server_with_hub(None, || {
        ReplicationHub::default().with_ping_period(Duration::from_secs(3600))
    });
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "key:1", "old"]).await, ok());
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let port = start_held(Some(leader_port), dir.path(), &gate);
    let mut reloader = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    wait_for(&mut c, "master_link_status", "up").await;
    wait_for(&mut leader, "connected_slaves", "1").await;
    // Saved with the leader's keys: a write applied before the load
    // ended would be a duplicate of the key loaded.
    assert_eq!(
        reloader
            .call(&[
                "CONFIG",
                "SET",
                "loading-process-events-interval-bytes",
                "1024"
            ])
            .await,
        ok()
    );
    // Values that do not compress, so the file takes many KiB.
    let pairs: Vec<String> = (0..KEYS)
        .flat_map(|i| [format!("k:{i}"), format!("{:x}", i * 2_654_435_761)])
        .collect();
    let mut mset = vec!["MSET"];
    mset.extend(pairs.iter().map(String::as_str));
    assert_eq!(leader.call(&mset).await, ok());
    let applied = field(&mut leader, "master_repl_offset").await;
    wait_for(&mut c, "slave_repl_offset", &applied).await;

    let held = gate.lock().unwrap();
    reloader.send(&["DEBUG", "RELOAD"]).await;
    wait_for(&mut c, "loading", "1").await;
    assert_eq!(leader.call(&["SET", "key:1", "new"]).await, ok());
    let sent = field(&mut leader, "master_repl_offset").await;
    // Read, but not applied.
    wait_for(&mut c, "slave_read_repl_offset", &sent).await;
    assert_eq!(field(&mut c, "slave_repl_offset").await, applied);
    assert_eq!(field(&mut c, "loading").await, "1", "loaded while held");

    drop(held);
    assert_eq!(reloader.reply().await, ok());
    wait_for(&mut c, "slave_repl_offset", &sent).await;
    assert_eq!(c.call(&["GET", "key:1"]).await, bulk("new"));
    assert_eq!(c.call(&["DBSIZE"]).await, int(KEYS + 1));
}

/// A `CLIENT KILL` of the client whose `DEBUG RELOAD` loads closes it
/// only once the load ends, as Redis' `protectClient` defers it, so the
/// dataset is loaded whole; the client is sent no reply.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn a_client_killed_while_it_reloads_is_closed_once_loaded() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let port = start_held(None, dir.path(), &gate);
    let mut reloader = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    populate(&mut reloader).await;
    let id = reloader.id().await.to_string();

    let held = gate.lock().unwrap();
    reloader.send(&["DEBUG", "RELOAD"]).await;
    reloader.send(&["SET", "after", "kill"]).await;
    wait_for(&mut c, "loading", "1").await;
    assert_eq!(c.call(&["CLIENT", "KILL", "ID", &id]).await, int(1));
    assert_eq!(field(&mut c, "loading").await, "1", "loaded while held");
    drop(held);
    // No reply, and a close (or a reset, for the unread `SET`), not a
    // timeout.
    assert_eq!(reloader.read_to_close().await.0, b"");
    // With I/O threads, the thread that owns the socket may close it as
    // soon as the client is killed, before the load has ended.
    wait_for(&mut c, "loading", "0").await;
    assert_eq!(c.call(&["DBSIZE"]).await, int(KEYS));
    assert_eq!(c.call(&["EXISTS", "after"]).await, int(0));
}

/// A full sync whose snapshot comes while a `DEBUG RELOAD` loads waits
/// for it to end, rather than loading over it, and then loads.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn a_full_sync_waits_for_the_reload() {
    let leader_dir = tempfile::tempdir().unwrap();
    let leader_port = start_held(None, leader_dir.path(), &Arc::new(Mutex::new(())));
    let mut leader = Client::connect(leader_port).await;
    populate(&mut leader).await;
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let port = start_held(Some(leader_port), dir.path(), &gate);
    let mut reloader = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    wait_for(&mut c, "master_link_status", "up").await;
    assert_eq!(c.call(&["DBSIZE"]).await, int(KEYS));
    assert_eq!(
        c.call(&[
            "CONFIG",
            "SET",
            "loading-process-events-interval-bytes",
            "1024"
        ])
        .await,
        ok()
    );

    let held = gate.lock().unwrap();
    reloader.send(&["DEBUG", "RELOAD"]).await;
    wait_for(&mut c, "loading", "1").await;
    // A new history, which the replica can only join by a full sync.
    assert_eq!(leader.call(&["DEBUG", "CHANGE-REPL-ID"]).await, ok());
    assert_eq!(leader.call(&["SET", "after", "sync"]).await, ok());
    // Each side drops a link it has not heard from for two seconds.
    for side in [&mut leader, &mut c] {
        assert_eq!(
            side.call(&["CONFIG", "SET", "repl-timeout", "2"]).await,
            ok()
        );
    }
    assert_eq!(c.call(&["CLIENT", "KILL", "TYPE", "master"]).await, int(1));
    wait_for(&mut c, "master_sync_in_progress", "1").await;
    wait_for(&mut c, "master_sync_left_bytes", "0").await;
    // Received whole, the snapshot waits for the reload, the link kept
    // by the replica's newlines past either side's timeout.
    sleep(Duration::from_secs(5)).await;
    assert_eq!(field(&mut c, "master_sync_in_progress").await, "1");
    assert_eq!(field(&mut c, "loading").await, "1", "loaded while held");
    assert_eq!(field(&mut leader, "connected_slaves").await, "1");

    drop(held);
    assert_eq!(reloader.reply().await, ok());
    wait_for(&mut c, "master_link_status", "up").await;
    wait_for(&mut c, "loading", "0").await;
    assert_eq!(c.call(&["DBSIZE"]).await, int(KEYS + 1));
    assert_eq!(c.call(&["GET", "after"]).await, bulk("sync"));
}
