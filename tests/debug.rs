//! `DEBUG` and `MODULE`, and the options that guard them. The expected
//! replies, digests included, are what Redis 8.12 sent for the same
//! commands and dataset.

mod common;

use std::path::PathBuf;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{array, bulk, err, int, ok, simple, Client, Value};
use redis_rs::{AofWriter, AppendFsync, ProtectedAction};
use tempfile::tempdir;

const DEBUG_REFUSED: &str = "ERR DEBUG command not allowed. If the enable-debug-command option is set to \"local\", you can run it from a local connection, otherwise you need to set this option in the configuration file, and then restart the server.";
const MODULE_REFUSED: &str = "ERR MODULE command not allowed. If the enable-module-command option is set to \"local\", you can run it from a local connection, otherwise you need to set this option in the configuration file, and then restart the server.";

/// A leader that lets every client run `DEBUG`, saving RDB files in `dir`.
fn start_debug_server(dir: PathBuf) -> u16 {
    common::start_server_with(None, move |config| {
        config.dir = dir;
        config.enable_debug_command = ProtectedAction::Yes;
    })
}

/// Send each command and check its reply.
async fn check(c: &mut Client, steps: &[(&[&str], Value)]) {
    for (command, expected) in steps {
        assert_eq!(&c.call(command).await, expected, "{command:?}");
    }
}

/// The dataset the digests were taken of in Redis.
async fn load_dataset(c: &mut Client) {
    let commands: &[&[&str]] = &[
        &["set", "k", "1"],
        &["set", "str", "hello"],
        &["rpush", "l", "a", "b", "c", "12", "-5"],
        &[
            "zadd", "z", "1.5", "m", "2", "n", "-3", "o", "1e20", "p", "0.1", "q",
        ],
        &["xadd", "s", "1-1", "f", "v", "g", "w"],
        &["xadd", "s", "2-0", "a", "b"],
        &["pexpire", "str", "1000000"],
        &["select", "3"],
        &["set", "other", "x"],
        &["select", "0"],
    ];
    for command in commands {
        c.call(command).await;
    }
}

const DATASET_DIGEST: &str = "dc0e67f1fdd046e3bcf55997609f45c95872968d";

#[tokio::test]
async fn debug_and_module_writes_are_refused_by_default() {
    let mut c = Client::connect(common::start_server(None)).await;
    check(
        &mut c,
        &[
            (
                &["config", "get", "enable-debug-command"],
                array(vec![bulk("enable-debug-command"), bulk("no")]),
            ),
            (
                &["config", "get", "enable-module-command"],
                array(vec![bulk("enable-module-command"), bulk("no")]),
            ),
            (&["debug", "help"], err(DEBUG_REFUSED)),
            (&["debug", "sleep", "0"], err(DEBUG_REFUSED)),
            // The arity check comes first, as in Redis.
            (
                &["debug"],
                err("ERR wrong number of arguments for 'debug' command"),
            ),
            // Listing and help are not guarded.
            (&["module", "list"], array(vec![])),
            (&["module", "load", "/x.so"], err(MODULE_REFUSED)),
            (&["module", "loadex", "/x.so"], err(MODULE_REFUSED)),
            (&["module", "unload", "x"], err(MODULE_REFUSED)),
            (
                &["module", "unload"],
                err("ERR wrong number of arguments for 'module|unload' command"),
            ),
            (
                &["module", "foo"],
                err("ERR unknown subcommand 'foo'. Try MODULE HELP."),
            ),
        ],
    )
    .await;
    // Refused as an unknown command is: the transaction is aborted.
    check(
        &mut c,
        &[
            (&["multi"], ok()),
            (&["set", "a", "1"], simple("QUEUED")),
            (&["debug", "sleep", "0"], err(DEBUG_REFUSED)),
            (
                &["exec"],
                err("EXECABORT Transaction discarded because of previous errors."),
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn local_lets_a_loopback_client_run_them() {
    let port = common::start_server_with(None, |config| {
        config.enable_debug_command = ProtectedAction::Local;
        config.enable_module_command = ProtectedAction::Local;
    });
    let mut c = Client::connect(port).await;
    check(
        &mut c,
        &[
            (
                &["config", "get", "enable-debug-command"],
                array(vec![bulk("enable-debug-command"), bulk("local")]),
            ),
            (&["debug", "set-active-expire", "1"], ok()),
            (
                &["module", "load", "/x.so"],
                err("ERR Error loading the extension. Please check the server logs."),
            ),
            (
                &["module", "loadex", "/x.so", "CONFIG", "a", "b"],
                err("ERR Error loading the extension. Please check the server logs."),
            ),
            (
                &["module", "unload", "x"],
                err("ERR Error unloading module: no such module with that name"),
            ),
        ],
    )
    .await;
    let Value::Array(help) = c.call(&["module", "help"]).await else {
        panic!("MODULE HELP replies with an array");
    };
    assert_eq!(help.len(), 11);
    assert_eq!(
        help[0],
        simple("MODULE <subcommand> [<arg> [value] [opt] ...]. Subcommands are:")
    );
}

#[tokio::test]
async fn digests_are_redis_digests() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server(dir.path().to_owned())).await;
    check(
        &mut c,
        &[
            (&["debug", "digest"], simple(&"0".repeat(40))),
            (&["debug", "digest-value"], array(vec![])),
        ],
    )
    .await;
    load_dataset(&mut c).await;
    check(
        &mut c,
        &[
            (&["debug", "digest"], simple(DATASET_DIGEST)),
            (
                &["debug", "digest-value", "k", "str", "l", "z", "s", "nokey"],
                array(
                    [
                        "b4fc66738120fba0b5aa500ab5c2bf89cea1c5da",
                        "d037c4eb8a8b36b602fbced4000daeab0714c1e3",
                        "ce238eff222d1fb123ec39d25c536172f5ef950d",
                        "d31315d40a87765c003c7478f9d9754ef7080b90",
                        "8bbcdc2dcdcccbe66e5b51ba9c4583ae2a3b96a4",
                        "0000000000000000000000000000000000000000",
                    ]
                    .into_iter()
                    .map(simple)
                    .collect(),
                ),
            ),
            (&["select", "3"], ok()),
            (
                &["debug", "digest-value", "other"],
                array(vec![simple("e1c099d36d86ec50b7f83540e7e59065055be33d")]),
            ),
        ],
    )
    .await;
    // A key that is not UTF-8 is absent, not the key its lossy decoding
    // names.
    assert_eq!(c.call(&["set", "\u{fffd}", "v"]).await, ok());
    c.raw_write(b"*3\r\n$5\r\ndebug\r\n$12\r\ndigest-value\r\n$1\r\n\xff\r\n")
        .await;
    assert_eq!(
        c.reply().await,
        array(vec![simple("0000000000000000000000000000000000000000")])
    );
}

/// A `DEBUG OBJECT` reply with its address and LRU fields, which vary,
/// cut out.
async fn debug_object(c: &mut Client, key: &str) -> String {
    let Value::String(reply) = c.call(&["debug", "object", key]).await else {
        panic!("DEBUG OBJECT {key} replies with a status");
    };
    let (address, rest) = reply.split_once(" refcount:").unwrap();
    assert!(address.starts_with("Value at:0x"), "{reply}");
    let (head, lru) = rest.split_once(" lru:").unwrap();
    let (_, tail) = lru.split_once(" lru_seconds_idle:").unwrap();
    let tail = tail.split_once(' ').map_or("", |(_, extra)| extra);
    format!("refcount:{head} {tail}").trim_end().to_owned()
}

#[tokio::test]
async fn debug_object_shows_encodings_and_quicklist_nodes() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server(dir.path().to_owned())).await;
    let elements: Vec<String> = (0..2000).map(|i| format!("element-{i}")).collect();
    let mut rpush = vec!["rpush", "ql"];
    rpush.extend(elements.iter().map(String::as_str));
    c.call(&rpush).await;
    let large = "x".repeat(9000);
    c.call(&["rpush", "big", "a", &large, "b"]).await;
    c.call(&["set", "s", "hello"]).await;
    c.call(&["set", "n", "12345"]).await;
    assert_eq!(
        debug_object(&mut c, "ql").await,
        // Redis' serialized length is smaller, as it compresses with LZF.
        "refcount:1 encoding:quicklist serializedlength:26931 ql_nodes:4 ql_avg_node:500.00 ql_listpack_max:-2 ql_compressed:0 ql_uncompressed_size:26918"
    );
    assert_eq!(
        debug_object(&mut c, "big").await,
        "refcount:1 encoding:quicklist serializedlength:9028 ql_nodes:3 ql_avg_node:1.00 ql_listpack_max:-2 ql_compressed:0 ql_uncompressed_size:9020"
    );
    assert_eq!(
        debug_object(&mut c, "s").await,
        "refcount:1 encoding:embstr serializedlength:6"
    );
    assert_eq!(
        debug_object(&mut c, "n").await,
        "refcount:1 encoding:int serializedlength:3"
    );
    check(
        &mut c,
        &[
            (&["debug", "object", "nokey"], err("ERR no such key")),
            (&["debug", "listpack", "nokey"], err("ERR no such key")),
            (
                &["debug", "listpack", "ql"],
                err("ERR Not a listpack encoded object."),
            ),
            (
                &["debug", "quicklist", "s"],
                err("ERR Not a quicklist encoded object."),
            ),
            (
                &["debug", "quicklist", "ql", "1"],
                simple("Quicklist structure printed on stdout"),
            ),
            (&["zadd", "z", "1", "a"], int(1)),
            (
                &["debug", "listpack", "z"],
                simple("Listpack structure printed on stdout"),
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn reload_saves_and_loads_the_rdb_file_back() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server(dir.path().to_owned())).await;
    load_dataset(&mut c).await;
    check(
        &mut c,
        &[
            (&["debug", "reload"], ok()),
            (&["debug", "digest"], simple(DATASET_DIGEST)),
            (
                &["debug", "reload", "bogus"],
                err("ERR DEBUG RELOAD only supports the MERGE, NOFLUSH and NOSAVE options."),
            ),
            // Loaded over the dataset, a key in both is an error unless
            // MERGE lets the file's value win.
            (&["set", "k", "2"], ok()),
            (&["set", "extra", "e"], ok()),
            (
                &["debug", "reload", "nosave", "noflush"],
                err("ERR Error trying to load the RDB dump, check server logs."),
            ),
            (&["debug", "reload", "NOSAVE", "NOFLUSH", "MERGE"], ok()),
            (&["get", "k"], bulk("1")),
            (&["get", "extra"], bulk("e")),
            // Without NOFLUSH, the dataset is the file's alone.
            (&["debug", "reload", "nosave"], ok()),
            (&["exists", "extra"], int(0)),
            (&["debug", "digest"], simple(DATASET_DIGEST)),
        ],
    )
    .await;
    assert!(dir.path().join("dump.rdb").exists());
    // With no file to load, the dataset is emptied all the same.
    std::fs::remove_file(dir.path().join("dump.rdb")).unwrap();
    check(
        &mut c,
        &[
            (
                &["debug", "reload", "nosave"],
                err("ERR Error trying to load the RDB dump, check server logs."),
            ),
            (&["dbsize"], int(0)),
        ],
    )
    .await;
}

#[tokio::test]
async fn loadaof_reloads_the_aof_files() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_owned();
    let port = common::start_server_with(None, move |config| {
        let (aof, _) =
            AofWriter::setup(&path, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof = Some(Rc::new(aof));
        config.appendonly = true;
        config.dir = path;
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = Client::connect(port).await;
    load_dataset(&mut c).await;
    check(
        &mut c,
        &[
            (&["debug", "loadaof"], ok()),
            (&["debug", "digest"], simple(DATASET_DIGEST)),
            // The AOF goes on from there.
            (&["set", "after", "1"], ok()),
            (&["debug", "loadaof"], ok()),
            (&["get", "after"], bulk("1")),
        ],
    )
    .await;
}

#[tokio::test]
async fn loadaof_reloads_a_rewritten_aof() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_owned();
    let port = common::start_server_with(None, move |config| {
        let (aof, _) =
            AofWriter::setup(&path, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof = Some(Rc::new(aof));
        config.appendonly = true;
        config.dir = path;
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = Client::connect(port).await;
    load_dataset(&mut c).await;
    assert_eq!(
        c.call(&["bgrewriteaof"]).await,
        simple("Background append only file rewriting started")
    );
    let mut tries = 0;
    loop {
        let Value::Bulk(info) = c.call(&["info", "persistence"]).await else {
            panic!("INFO replies with a bulk string");
        };
        if info.contains("aof_rewrites:1") && info.contains("aof_rewrite_in_progress:0") {
            break;
        }
        tries += 1;
        assert!(tries < 250, "the rewrite never ended");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The base the rewrite wrote, then its incr file.
    check(
        &mut c,
        &[
            (&["set", "after", "1"], ok()),
            (&["debug", "loadaof"], ok()),
            (&["get", "after"], bulk("1")),
            (&["del", "after"], int(1)),
            (&["debug", "digest"], simple(DATASET_DIGEST)),
        ],
    )
    .await;
}

#[tokio::test]
// The lock is what holds up the rewrite, on another thread.
#[allow(clippy::await_holding_lock)]
async fn loadaof_is_refused_while_a_rewrite_runs() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_owned();
    let hold = Arc::new(Mutex::new(()));
    let rewrite_held = hold.lock().unwrap();
    let gate = Arc::clone(&hold);
    let port = common::start_server_with(None, move |config| {
        let (aof, _) =
            AofWriter::setup(&path, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof = Some(Rc::new(aof.with_restart_held(gate)));
        config.appendonly = true;
        config.dir = path;
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = Client::connect(port).await;
    load_dataset(&mut c).await;
    assert_eq!(
        c.call(&["bgrewriteaof"]).await,
        simple("Background append only file rewriting started")
    );
    // The dataset stays.
    check(
        &mut c,
        &[
            (
                &["debug", "loadaof"],
                err("ERR Error trying to load the AOF files, check server logs."),
            ),
            (&["debug", "digest"], simple(DATASET_DIGEST)),
        ],
    )
    .await;
    drop(rewrite_held);
}

/// In a transaction, `LOADAOF` after a write is refused: the write's
/// frame waits for `EXEC` to end, so the files lack it.
#[tokio::test]
async fn loadaof_after_a_write_in_a_transaction_is_refused() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_owned();
    let port = common::start_server_with(None, move |config| {
        let (aof, _) =
            AofWriter::setup(&path, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof = Some(Rc::new(aof));
        config.appendonly = true;
        config.dir = path;
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = Client::connect(port).await;
    check(
        &mut c,
        &[
            (&["multi"], ok()),
            (&["set", "x", "1"], simple("QUEUED")),
            (&["debug", "loadaof"], simple("QUEUED")),
            (
                &["exec"],
                array(vec![
                    ok(),
                    err("ERR Error trying to load the AOF files, check server logs."),
                ]),
            ),
            (&["get", "x"], bulk("1")),
            // With no write before it, it runs.
            (&["multi"], ok()),
            (&["debug", "loadaof"], simple("QUEUED")),
            (&["get", "x"], simple("QUEUED")),
            (&["exec"], array(vec![ok(), bulk("1")])),
        ],
    )
    .await;
}

#[tokio::test]
async fn loadaof_without_aof_files_empties_the_dataset() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server(dir.path().to_owned())).await;
    check(
        &mut c,
        &[
            (&["set", "k", "v"], ok()),
            (
                &["debug", "loadaof"],
                err("ERR Error trying to load the AOF files, check server logs."),
            ),
            (&["dbsize"], int(0)),
        ],
    )
    .await;
}

#[tokio::test]
async fn populate_adds_the_keys_redis_does() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server(dir.path().to_owned())).await;
    check(
        &mut c,
        &[
            (&["set", "key:1", "mine"], ok()),
            (&["debug", "populate", "3"], ok()),
            (&["dbsize"], int(3)),
            (&["get", "key:0"], bulk("value:0")),
            // A key that exists is left alone.
            (&["get", "key:1"], bulk("mine")),
            (&["debug", "populate", "2", "p", "10"], ok()),
            (&["get", "p:1"], bulk("value:1\0\0\0")),
            (&["debug", "populate", "1", "q", "3"], ok()),
            (&["get", "q:0"], bulk("val")),
            (&["debug", "populate", "0"], ok()),
            (
                &["debug", "populate", "-1"],
                err("ERR value is out of range, must be positive"),
            ),
            (
                &["debug", "populate", "x"],
                err("ERR value is out of range, must be positive"),
            ),
            (
                &["debug", "populate", "1", "p", "-1"],
                err("ERR value is out of range, must be positive"),
            ),
            // Unlike Redis, which tries to allocate the value and aborts
            // when it cannot, a size past `proto-max-bulk-len` is refused.
            (
                &["debug", "populate", "1", "big", "536870913"],
                err("ERR string exceeds maximum allowed size (proto-max-bulk-len)"),
            ),
            (
                &["debug", "populate", "1", "big", "9223372036854775807"],
                err("ERR string exceeds maximum allowed size (proto-max-bulk-len)"),
            ),
            (&["exists", "big:0"], int(0)),
            // As Redis formats the prefix as a C string, it ends at a NUL.
            (&["debug", "populate", "1", "nul\0cut"], ok()),
            (&["exists", "nul:0"], int(1)),
        ],
    )
    .await;
}

#[tokio::test]
async fn small_subcommands_reply_as_redis() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server(dir.path().to_owned())).await;
    let unknown = |name: &str| {
        err(&format!(
            "ERR unknown subcommand or wrong number of arguments for '{name}'. Try DEBUG HELP."
        ))
    };
    check(
        &mut c,
        &[
            (&["debug", "protocol", "string"], bulk("Hello World")),
            (&["debug", "protocol", "integer"], int(12345)),
            (&["debug", "protocol", "double"], bulk("3.141")),
            (&["debug", "protocol", "bignum"], bulk("1234567999999999999999999999999999999")),
            (&["debug", "protocol", "null"], Value::Null),
            (&["debug", "protocol", "array"], array(vec![int(0), int(1), int(2)])),
            (&["debug", "protocol", "SET"], array(vec![int(0), int(1), int(2)])),
            (
                &["debug", "protocol", "map"],
                array(vec![int(0), int(0), int(1), int(1), int(2), int(0)]),
            ),
            (&["debug", "protocol", "attrib"], bulk("Some real reply following the attribute")),
            (&["debug", "protocol", "push"], err("ERR RESP2 is not supported by this command")),
            (&["debug", "protocol", "true"], int(1)),
            (&["debug", "protocol", "false"], int(0)),
            (&["debug", "protocol", "verbatim"], bulk("This is a verbatim\nstring")),
            (
                &["debug", "protocol", "bogus"],
                err("ERR Wrong protocol type name. Please use one of the following: string|integer|double|bignum|null|array|set|map|attrib|push|verbatim|true|false"),
            ),
            (&["debug", "error", "MYERR some\r\nthing"], err("MYERR some  thing")),
            (&["debug", "log", "hello"], ok()),
            (&["debug", "leak", "x"], ok()),
            (&["debug", "set-active-expire", "0"], ok()),
            (&["debug", "sleep", "0"], ok()),
            (&["debug", "sleep", "x"], ok()),
            (&["debug", "sleep", "-1"], ok()),
            (&["debug", "quicklist-packed-threshold", "5gb"], err("ERR argument must be a memory value bigger than 1 and smaller than 4gb")),
            (&["debug", "quicklist-packed-threshold", "x"], err("ERR argument must be a memory value bigger than 1 and smaller than 4gb")),
            (&["debug", "nope"], unknown("nope")),
            (&["debug", "object"], unknown("object")),
            (&["debug", "digest", "k"], unknown("digest")),
            (&["debug", "help", "x"], unknown("help")),
            // Left out: it crashes Redis.
            (&["debug", "segfault"], unknown("segfault")),
        ],
    )
    .await;
    let Value::Array(help) = c.call(&["debug", "help"]).await else {
        panic!("DEBUG HELP replies with an array");
    };
    assert_eq!(
        help.first(),
        Some(&simple(
            "DEBUG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:"
        ))
    );
    assert_eq!(help.last(), Some(&simple("    Print this help.")));
}

#[tokio::test]
async fn sleep_stops_the_whole_server() {
    let dir = tempdir().unwrap();
    let port = start_debug_server(dir.path().to_owned());
    let mut sleeper = Client::connect(port).await;
    let mut other = Client::connect(port).await;
    other.call(&["ping"]).await;
    // The sleep runs between two `INCR`s. The other client's `INCR`, sent
    // meanwhile, reads 3 if it waited for the sleep. It reads 1 if it
    // reached the server before the sleeper's commands, and 2 if it ran
    // between them, as when they arrive in two reads, or as on a server
    // that sleeps without stopping. Those attempts are made again.
    for _ in 0..5 {
        other.call(&["del", "n"]).await;
        let start = Instant::now();
        sleeper
            .send_many(&[&["incr", "n"], &["debug", "sleep", "0.3"], &["incr", "n"]])
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let read = other.call(&["incr", "n"]).await;
        let waited = start.elapsed();
        let replies = sleeper.replies(3).await;
        if read != int(3) {
            continue;
        }
        assert!(waited >= Duration::from_millis(300));
        assert_eq!(replies, vec![int(1), ok(), int(2)]);
        return;
    }
    panic!("the other client's command never waited for the sleep");
}

#[tokio::test]
async fn change_repl_id_starts_a_new_replication_id() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server(dir.path().to_owned())).await;
    let replid = |info: Value| {
        let Value::Bulk(info) = info else {
            panic!("INFO replies with a bulk string");
        };
        info.lines()
            .find_map(|line| line.strip_prefix("master_replid:"))
            .unwrap()
            .to_owned()
    };
    let before = replid(c.call(&["info", "replication"]).await);
    assert_eq!(c.call(&["debug", "change-repl-id"]).await, ok());
    let after = replid(c.call(&["info", "replication"]).await);
    assert_ne!(before, after);
    assert_eq!(after.len(), 40);
}

/// Block a client on `BLPOP l 0`, then run `reload` in a transaction
/// followed by `LRANGE l 0 -1`, which must see the `a` it loaded: the
/// blocked client is served once the whole transaction has run, as in
/// Redis, and takes it then.
async fn reload_in_a_transaction(port: u16, reload: &[&str]) {
    let mut c = Client::connect(port).await;
    let mut waiter = Client::connect(port).await;
    let id = waiter.id().await;
    waiter.send(&["blpop", "l", "0"]).await;
    c.wait_until_blocked(id).await;
    check(
        &mut c,
        &[
            (&["multi"], ok()),
            (reload, simple("QUEUED")),
            (&["lrange", "l", "0", "-1"], simple("QUEUED")),
            (&["exec"], array(vec![ok(), array(vec![bulk("a")])])),
        ],
    )
    .await;
    assert_eq!(
        waiter.reply().await,
        array(vec![bulk("l"), bulk("a")]),
        "{reload:?}"
    );
    assert_eq!(c.call(&["exists", "l"]).await, int(0), "{reload:?}");
}

#[tokio::test]
async fn a_reload_in_a_transaction_serves_blocked_clients_after_it() {
    for reload in [
        &["debug", "reload", "nosave"][..],
        &["debug", "reload", "nosave", "noflush", "merge"][..],
    ] {
        let dir = tempdir().unwrap();
        let port = start_debug_server(dir.path().to_owned());
        let mut c = Client::connect(port).await;
        assert_eq!(c.call(&["rpush", "l", "a"]).await, int(1));
        assert_eq!(c.call(&["debug", "reload"]).await, ok());
        assert_eq!(c.call(&["del", "l"]).await, int(1));
        reload_in_a_transaction(port, reload).await;
    }
}

/// Outside a transaction, a reload serves the clients blocked on keys it
/// loads once it has run.
#[tokio::test]
async fn a_reload_serves_blocked_clients() {
    let dir = tempdir().unwrap();
    let port = start_debug_server(dir.path().to_owned());
    let mut c = Client::connect(port).await;
    let mut waiter = Client::connect(port).await;
    assert_eq!(c.call(&["rpush", "l", "a"]).await, int(1));
    assert_eq!(c.call(&["debug", "reload"]).await, ok());
    assert_eq!(c.call(&["del", "l"]).await, int(1));
    let id = waiter.id().await;
    waiter.send(&["blpop", "l", "0"]).await;
    c.wait_until_blocked(id).await;
    assert_eq!(c.call(&["debug", "reload", "nosave"]).await, ok());
    assert_eq!(waiter.reply().await, array(vec![bulk("l"), bulk("a")]));
    assert_eq!(c.call(&["exists", "l"]).await, int(0));
}

#[tokio::test]
async fn a_loadaof_in_a_transaction_serves_blocked_clients_after_it() {
    // The RDB file of a server that holds `l = [a]`, as the AOF's base.
    let saved = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server(saved.path().to_owned())).await;
    assert_eq!(c.call(&["rpush", "l", "a"]).await, int(1));
    assert_eq!(c.call(&["debug", "reload"]).await, ok());
    let rdb = std::fs::read(saved.path().join("dump.rdb")).unwrap();

    let dir = tempdir().unwrap();
    let aof_dir = dir.path().join("appendonlydir");
    std::fs::create_dir(&aof_dir).unwrap();
    std::fs::write(aof_dir.join("appendonly.aof.1.base.rdb"), rdb).unwrap();
    std::fs::write(aof_dir.join("appendonly.aof.1.incr.aof"), b"").unwrap();
    std::fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        "file appendonly.aof.1.base.rdb seq 1 type b\n\
         file appendonly.aof.1.incr.aof seq 1 type i\n",
    )
    .unwrap();
    let path = dir.path().to_owned();
    // The server starts empty: it does not load the AOF it sets up.
    let port = common::start_server_with(None, move |config| {
        let (aof, _) =
            AofWriter::setup(&path, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof = Some(Rc::new(aof));
        config.appendonly = true;
        config.dir = path;
        config.enable_debug_command = ProtectedAction::Yes;
    });
    reload_in_a_transaction(port, &["debug", "loadaof"]).await;
}

#[tokio::test]
async fn a_merge_modifies_only_the_watched_keys_it_loads() {
    let dir = tempdir().unwrap();
    let port = start_debug_server(dir.path().to_owned());
    let mut c = Client::connect(port).await;
    check(
        &mut c,
        &[
            (&["set", "loaded", "1"], ok()),
            (&["debug", "reload"], ok()),
            (&["set", "untouched", "u"], ok()),
            (&["watch", "untouched"], ok()),
            (&["debug", "reload", "nosave", "noflush", "merge"], ok()),
            (&["multi"], ok()),
            (&["ping"], simple("QUEUED")),
            (&["exec"], array(vec![simple("PONG")])),
            (&["watch", "loaded"], ok()),
            (&["debug", "reload", "nosave", "noflush", "merge"], ok()),
            (&["multi"], ok()),
            (&["ping"], simple("QUEUED")),
            (&["exec"], Value::NullArray),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_merge_keeps_the_idle_time_of_the_keys_it_does_not_load() {
    let dir = tempdir().unwrap();
    let port = start_debug_server(dir.path().to_owned());
    let mut c = Client::connect(port).await;
    check(
        &mut c,
        &[
            (&["set", "loaded", "1"], ok()),
            (&["debug", "reload"], ok()),
            (&["set", "untouched", "u"], ok()),
        ],
    )
    .await;
    tokio::time::sleep(Duration::from_millis(2100)).await;
    check(
        &mut c,
        &[(&["debug", "reload", "nosave", "noflush", "merge"], ok())],
    )
    .await;
    // The LRU clock can tick to the next second between the reload and
    // this read.
    let Value::Integer(loaded) = c.call(&["object", "idletime", "loaded"]).await else {
        panic!("OBJECT IDLETIME replies with an integer");
    };
    assert!(loaded <= 1, "{loaded}");
    let Value::Integer(idle) = c.call(&["object", "idletime", "untouched"]).await else {
        panic!("OBJECT IDLETIME replies with an integer");
    };
    assert!(idle >= 2, "{idle}");
}

#[tokio::test]
async fn a_refusal_comes_before_a_client_pause() {
    let port = common::start_server(None);
    let mut pauser = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    // As in Redis, the pause holds even `CLIENT UNPAUSE`: it ends alone.
    assert_eq!(pauser.call(&["client", "pause", "3000", "all"]).await, ok());
    let refused = tokio::time::timeout(Duration::from_secs(1), async {
        (
            c.call(&["debug", "help"]).await,
            c.call(&["module", "load", "/x.so"]).await,
        )
    })
    .await
    .expect("the refusals do not wait for the pause");
    assert_eq!(refused, (err(DEBUG_REFUSED), err(MODULE_REFUSED)));
}

#[tokio::test]
async fn sleep_whose_microseconds_overflow_replies_at_once() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server(dir.path().to_owned())).await;
    // 1e13 seconds is past `i64::MAX` microseconds, but fits a `Duration`.
    for seconds in ["1e13", "1e100"] {
        let reply =
            tokio::time::timeout(Duration::from_secs(2), c.call(&["debug", "sleep", seconds]))
                .await
                .unwrap_or_else(|_| panic!("DEBUG SLEEP {seconds} replies at once"));
        assert_eq!(reply, ok());
    }
    assert_eq!(c.call(&["ping"]).await, simple("PONG"));
}

#[tokio::test]
async fn command_info_shows_the_module_subcommands() {
    let mut c = Client::connect(common::start_server(None)).await;
    for sub in ["help", "list", "load", "loadex", "unload"] {
        let name = format!("module|{sub}");
        let Value::Array(info) = c.call(&["command", "info", &name]).await else {
            panic!("COMMAND INFO replies with an array");
        };
        let Some(Value::Array(fields)) = info.first() else {
            panic!("{name} has no COMMAND INFO: {info:?}");
        };
        assert_eq!(fields.first(), Some(&bulk(&name)));
    }
}
