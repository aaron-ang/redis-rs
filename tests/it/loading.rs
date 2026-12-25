//! The real binary while it loads its dataset at start-up: it refuses
//! commands without the `loading` flag, as Redis does.

use crate::common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use common::binary::{free_port, start_without_aof, try_spawn_loading, Server};
use common::{array, bulk, err, int, ok, simple, Client, Value};
use tokio::time::sleep;

/// Keys in each dataset loaded, and the microseconds loading each takes.
const KEYS: &str = "2000";
const DELAY: &str = "1000";

fn loading_error() -> Value {
    err("LOADING Redis is loading the dataset in memory")
}

/// Start the binary with `--dir dir` and `args`, slowed to load a key
/// every [`DELAY`], and connect to it as soon as it accepts connections,
/// while it may still be loading.
async fn start_loading(dir: &Path, args: &[&str]) -> (Server, Client) {
    for _ in 0..5 {
        let port = free_port();
        let mut command = Command::new(env!("CARGO_BIN_EXE_redis-rs"));
        command
            .args(["--port", &port.to_string(), "--dir"])
            .arg(dir)
            .args(["--key-load-delay", DELAY])
            .args(["--loading-process-events-interval-bytes", "1024"])
            .args(args);
        if let Some(started) = try_spawn_loading(port, command, dir).await {
            return started;
        }
    }
    panic!("every port tried was taken before the server could bind it");
}

/// The value of `name` in `INFO persistence`.
async fn field(c: &mut Client, name: &str) -> String {
    let Value::Bulk(info) = c.call(&["INFO", "persistence"]).await else {
        panic!("INFO is a bulk string");
    };
    let prefix = format!("{name}:");
    info.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_default()
        .to_owned()
}

async fn wait_loaded(c: &mut Client) {
    let start = Instant::now();
    while field(c, "loading").await != "0" {
        assert!(start.elapsed() < Duration::from_secs(60), "never loaded");
        sleep(Duration::from_millis(20)).await;
    }
}

/// A directory with a `dump.rdb` of [`KEYS`] keys.
async fn saved() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let (_server, mut c) = start_without_aof(dir.path(), &["--enable-debug-command", "yes"]).await;
    assert_eq!(c.call(&["DEBUG", "POPULATE", KEYS]).await, ok());
    assert_eq!(c.call(&["SAVE"]).await, ok());
    dir
}

fn dump(dir: &Path) -> PathBuf {
    dir.join("dump.rdb")
}

/// While it loads its RDB file, the server refuses commands without the
/// `loading` flag, serves those with it, shows how far it has got in
/// `INFO`, and refuses a transaction with a refused command queued, all
/// as Redis does. Then it serves the dataset.
#[tokio::test]
async fn the_rdb_file_loading_refuses_commands_until_loaded() {
    let dir = saved().await;
    let size = std::fs::metadata(dump(dir.path())).unwrap().len();
    let (_server, mut c) = start_loading(dir.path(), &[]).await;

    assert_eq!(c.call(&["PING"]).await, loading_error());
    assert_eq!(c.call(&["GET", "key:1"]).await, loading_error());
    assert_eq!(c.call(&["SET", "a", "b"]).await, loading_error());
    assert_eq!(
        c.call(&["CONFIG", "GET", "key-load-delay"]).await,
        array(vec![bulk("key-load-delay"), bulk(DELAY)])
    );
    // Errors found before the state is checked come first.
    assert_eq!(
        c.call(&["GET"]).await,
        err("ERR wrong number of arguments for 'get' command")
    );

    let Value::Bulk(info) = c.call(&["INFO", "persistence"]).await else {
        panic!("INFO is a bulk string");
    };
    let fields: Vec<&str> = info
        .lines()
        .filter_map(|line| line.split_once(':').map(|(name, _)| name))
        .collect();
    assert_eq!(fields[..2], ["loading", "async_loading"]);
    assert_eq!(
        fields[fields.len() - 6..],
        [
            "loading_start_time",
            "loading_total_bytes",
            "loading_rdb_used_mem",
            "loading_loaded_bytes",
            "loading_loaded_perc",
            "loading_eta_seconds",
        ]
    );
    assert!(info.contains("\r\nloading:1\r\n"), "{info}");
    assert!(info.contains("\r\nasync_loading:0\r\n"), "{info}");
    assert!(
        info.contains(&format!("\r\nloading_total_bytes:{size}\r\n")),
        "{info}"
    );

    // A transaction of commands allowed while loading runs.
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(c.call(&["CONFIG", "GET", "dir"]).await, simple("QUEUED"));
    let Value::Array(replies) = c.call(&["EXEC"]).await else {
        panic!("EXEC replies with an array");
    };
    assert_eq!(replies.len(), 1);
    // One with a refused command queued is discarded.
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(c.call(&["GET", "key:1"]).await, loading_error());
    assert_eq!(
        c.call(&["EXEC"]).await,
        err("EXECABORT Transaction discarded because of previous errors.")
    );
    assert_eq!(field(&mut c, "loading").await, "1", "loaded too soon");

    wait_loaded(&mut c).await;
    assert_eq!(field(&mut c, "loading_total_bytes").await, "");
    assert_eq!(c.call(&["DBSIZE"]).await, int(KEYS.parse().unwrap()));
    assert_eq!(c.call(&["GET", "key:1"]).await, bulk("value:1"));
}

/// Loading the AOF, its RDB base and then its commands, refuses commands
/// as loading an RDB file does.
#[tokio::test]
async fn the_aof_loading_refuses_commands_until_loaded() {
    let dir = tempfile::tempdir().unwrap();
    {
        let (_server, mut c) = start_without_aof(
            dir.path(),
            &["--appendonly", "yes", "--enable-debug-command", "yes"],
        )
        .await;
        assert_eq!(c.call(&["DEBUG", "POPULATE", KEYS]).await, ok());
        assert_eq!(
            c.call(&["BGREWRITEAOF"]).await,
            simple("Background append only file rewriting started")
        );
        let start = Instant::now();
        while field(&mut c, "aof_rewrite_in_progress").await != "0" {
            assert!(start.elapsed() < Duration::from_secs(10), "never rewrote");
            sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(c.call(&["SET", "after", "rewrite"]).await, ok());
    }
    let (_server, mut c) = start_loading(dir.path(), &["--appendonly", "yes"]).await;
    assert_eq!(c.call(&["GET", "after"]).await, loading_error());
    assert_eq!(field(&mut c, "loading").await, "1");

    wait_loaded(&mut c).await;
    let keys: i64 = KEYS.parse().unwrap();
    assert_eq!(c.call(&["DBSIZE"]).await, int(keys + 1));
    assert_eq!(c.call(&["GET", "after"]).await, bulk("rewrite"));
    // The AOF loaded is the one written to, offsets and all.
    assert_eq!(c.call(&["SET", "more", "writes"]).await, ok());
    assert_eq!(
        c.call(&["WAITAOF", "1", "0", "0"]).await,
        array(vec![int(1), int(0)])
    );
}

/// A client that tracks keys while the server loads is not sent the
/// invalidation of a flush once it has loaded, as Redis' startup load
/// flushes nothing.
#[tokio::test]
async fn tracking_while_loading_is_not_invalidated_by_the_load() {
    let dir = saved().await;
    let (_server, mut c) = start_loading(dir.path(), &[]).await;
    c.send(&["HELLO", "3"]).await;
    c.read_until(b"modules\r\n*0\r\n").await;
    c.send(&["CLIENT", "TRACKING", "ON"]).await;
    c.expect_raw("+OK\r\n").await;
    // Refused until loaded; then a push sent on the load would come first.
    let mut refused = 0;
    let start = Instant::now();
    loop {
        c.send(&["PING"]).await;
        let line = c.read_until(b"\r\n").await;
        if line == b"+PONG\r\n" {
            break;
        }
        assert_eq!(
            String::from_utf8_lossy(&line),
            "-LOADING Redis is loading the dataset in memory\r\n"
        );
        refused += 1;
        assert!(start.elapsed() < Duration::from_secs(60), "never loaded");
        sleep(Duration::from_millis(20)).await;
    }
    assert!(refused > 0, "loaded too soon");
}

/// `SHUTDOWN SAVE` while loading exits without saving the partial
/// dataset over the file it loads from, as Redis does.
#[tokio::test]
async fn shutdown_while_loading_does_not_save() {
    let dir = saved().await;
    let before = std::fs::read(dump(dir.path())).unwrap();
    let (mut server, mut c) = start_loading(dir.path(), &[]).await;
    assert_eq!(field(&mut c, "loading").await, "1");
    c.send(&["SHUTDOWN", "SAVE"]).await;
    let start = Instant::now();
    let status = loop {
        if let Some(status) = server.0.try_wait().unwrap() {
            break status;
        }
        assert!(start.elapsed() < Duration::from_secs(10), "never exited");
        sleep(Duration::from_millis(20)).await;
    };
    assert!(status.success(), "{status}");
    assert_eq!(std::fs::read(dump(dir.path())).unwrap(), before);
}

/// The settings that slow loading down are hidden, as in Redis: a
/// pattern does not match them, while their names do.
#[tokio::test]
async fn the_loading_settings_are_hidden() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let Value::Array(all) = c.call(&["CONFIG", "GET", "*"]).await else {
        panic!("CONFIG GET replies with an array");
    };
    for name in ["key-load-delay", "loading-process-events-interval-bytes"] {
        assert!(!all.contains(&bulk(name)), "{name} matched");
    }
    assert_eq!(
        c.call(&["CONFIG", "GET", "key-load-delay"]).await,
        array(vec![bulk("key-load-delay"), bulk("0")])
    );
    assert_eq!(
        c.call(&["CONFIG", "GET", "loading-process-events-interval-bytes"])
            .await,
        array(vec![
            bulk("loading-process-events-interval-bytes"),
            bulk("524288")
        ])
    );
    assert_eq!(
        c.call(&["CONFIG", "SET", "loading-process-events-interval-bytes", "1023"])
            .await,
        err(
            "ERR CONFIG SET failed (possibly related to argument 'loading-process-events-interval-bytes') - argument must be between 1024 and 2147483647 inclusive"
        )
    );
}

/// `CONFIG SET appendonly yes` while the RDB file loads at startup only
/// turns the AOF on, with its first rewrite, once it has loaded, as
/// Redis applies it then.
#[tokio::test]
async fn appendonly_yes_while_loading_takes_effect_once_loaded() {
    let dir = saved().await;
    let (_server, mut c) = start_loading(dir.path(), &[]).await;
    assert_eq!(c.call(&["CONFIG", "SET", "appendonly", "yes"]).await, ok());
    assert_eq!(
        c.call(&["CONFIG", "GET", "appendonly"]).await,
        array(vec![bulk("appendonly"), bulk("yes")])
    );
    assert_eq!(field(&mut c, "aof_enabled").await, "0");
    assert_eq!(field(&mut c, "loading").await, "1", "loaded too soon");

    wait_loaded(&mut c).await;
    assert_eq!(field(&mut c, "aof_enabled").await, "1");
    let start = Instant::now();
    while field(&mut c, "aof_rewrite_in_progress").await != "0" {
        assert!(start.elapsed() < Duration::from_secs(10), "never rewrote");
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(field(&mut c, "aof_last_bgrewrite_status").await, "ok");
    assert_eq!(c.call(&["DBSIZE"]).await, int(KEYS.parse().unwrap()));
}

/// `CONFIG SET appendonly no` while the AOF loads at startup turns the
/// AOF off once it has loaded, rather than being lost to the load.
#[tokio::test]
async fn appendonly_no_while_loading_the_aof_takes_effect_once_loaded() {
    let dir = tempfile::tempdir().unwrap();
    {
        let (_server, mut c) = start_without_aof(
            dir.path(),
            &["--appendonly", "yes", "--enable-debug-command", "yes"],
        )
        .await;
        assert_eq!(c.call(&["DEBUG", "POPULATE", KEYS]).await, ok());
        assert_eq!(
            c.call(&["BGREWRITEAOF"]).await,
            simple("Background append only file rewriting started")
        );
        let start = Instant::now();
        while field(&mut c, "aof_rewrite_in_progress").await != "0" {
            assert!(start.elapsed() < Duration::from_secs(10), "never rewrote");
            sleep(Duration::from_millis(20)).await;
        }
    }
    let (_server, mut c) = start_loading(dir.path(), &["--appendonly", "yes"]).await;
    assert_eq!(c.call(&["CONFIG", "SET", "appendonly", "no"]).await, ok());
    assert_eq!(field(&mut c, "loading").await, "1", "loaded too soon");

    wait_loaded(&mut c).await;
    assert_eq!(field(&mut c, "aof_enabled").await, "0");
    assert_eq!(
        c.call(&["CONFIG", "GET", "appendonly"]).await,
        array(vec![bulk("appendonly"), bulk("no")])
    );
    assert_eq!(c.call(&["DBSIZE"]).await, int(KEYS.parse().unwrap()));
}
