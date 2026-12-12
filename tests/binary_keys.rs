//! Keys may be any bytes, as in Redis, and keep them through RDB files,
//! the AOF and replication. The keys here come from an RDB file Redis 8.12
//! saved, as tests/fixtures/make-binary-keys-rdb.sh writes it, and from
//! `DEBUG POPULATE`. The replies and digests are the bytes Redis 8.12 sent
//! for the same commands.

mod common;

use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;

use common::binary::{free_port, try_spawn, Server};
use common::Client;
use redis_rs::{AofWriter, AppendFsync, Config, Databases, ProtectedAction};
use tempfile::tempdir;
use tokio::time::sleep;

/// A RESP request of `parts`, which may hold bytes that are not UTF-8.
fn request(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Send each request and check its reply.
async fn check(c: &mut Client, steps: &[(&[&[u8]], &[u8])]) {
    for (parts, expected) in steps {
        c.raw_write(&request(parts)).await;
        c.expect_raw(expected).await;
    }
}

/// The RDB file Redis 8.12 saved of a dataset whose keys are not UTF-8.
const REDIS_RDB: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/redis-8.12-binary-keys.rdb"
));

/// Write the RDB file from Redis to `dir` and load it into `config`, which
/// saves its own RDB files there too and lets every client run `DEBUG`.
fn load_redis_rdb(config: &mut Config, dir: &Path) {
    std::fs::write(dir.join("dump.rdb"), REDIS_RDB).unwrap();
    config.dbs = Databases::from_path(Some(dir), Some("dump.rdb"), 16, true).unwrap();
    config.dir = dir.to_owned();
    config.enable_debug_command = ProtectedAction::Yes;
}

/// A leader that starts with the dataset of the RDB file from Redis.
fn start_loaded_server(dir: PathBuf) -> u16 {
    common::start_server_with(None, move |config| load_redis_rdb(config, &dir))
}

/// What Redis 8.12 replied to `DEBUG DIGEST` for the dataset.
const DATASET_DIGEST: &[u8] = b"+d1a99fce1067f53dc9559086cf2c8eac4e74732a\r\n";

/// The keys of database 0 of the dataset.
const KEYS: [&[u8]; 6] = [
    b"\xff",
    b"\xfe\x00l",
    b"\x80z",
    b"\xffs",
    b"\xfft",
    &[0xff; 30],
];

/// What Redis 8.12 replied to `DEBUG DIGEST-VALUE` with [`KEYS`].
const VALUE_DIGESTS: &[u8] = b"*6\r\n+d79ee9fe5d5ad902d7f6620efc3b07b75ddd742f\r\n+d404d12248210de311f191212043431cb0acba7a\r\n+55b22a2d85d3adfd2cac2b794dd8556ba8529cbb\r\n+2ed9a7a81688084b1f7eae33456ef7727d357031\r\n+3f602442be8c56263adbf5b83195d35669d0f146\r\n+09413d4d1d4054827e66e423e3ba5c817b49561c\r\n";

/// Check the dataset is the one in the RDB file from Redis, key bytes and
/// all, leaving database 0 selected.
async fn check_dataset(c: &mut Client) {
    let digest_values = [&[&b"DEBUG"[..], b"DIGEST-VALUE"][..], &KEYS].concat();
    let long_key = [&b"$30\r\n"[..], &[0xff; 30], b"\r\n"].concat();
    check(
        c,
        &[
            (&[b"DBSIZE"], b":6\r\n"),
            (&[b"DEBUG", b"DIGEST"], DATASET_DIGEST),
            (&digest_values, VALUE_DIGESTS),
            (&[b"KEYS", b"\xff"], b"*1\r\n$1\r\n\xff\r\n"),
            (
                &[b"KEYS", b"\xff\xff*"],
                &[&b"*1\r\n"[..], &long_key].concat(),
            ),
            (
                &[b"SCAN", b"0", b"MATCH", b"\x80*", b"COUNT", b"1000"],
                b"*2\r\n$1\r\n0\r\n*1\r\n$2\r\n\x80z\r\n",
            ),
            (
                &[
                    b"SCAN", b"0", b"MATCH", b"\xff?", b"COUNT", b"1000", b"TYPE", b"stream",
                ],
                b"*2\r\n$1\r\n0\r\n*1\r\n$2\r\n\xffs\r\n",
            ),
            (
                &[
                    b"SCAN", b"0", b"MATCH", b"\xfe*", b"COUNT", b"1000", b"TYPE", b"list",
                ],
                b"*2\r\n$1\r\n0\r\n*1\r\n$3\r\n\xfe\x00l\r\n",
            ),
            (
                &[
                    b"SCAN", b"0", b"MATCH", b"\xff?", b"COUNT", b"1000", b"TYPE", b"string",
                ],
                b"*2\r\n$1\r\n0\r\n*1\r\n$2\r\n\xfft\r\n",
            ),
            (&[b"SELECT", b"1"], b"+OK\r\n"),
            (&[b"RANDOMKEY"], b"$2\r\n\xfe\xff\r\n"),
            (&[b"KEYS", b"*"], b"*1\r\n$2\r\n\xfe\xff\r\n"),
            (&[b"SELECT", b"0"], b"+OK\r\n"),
        ],
    )
    .await;
}

#[tokio::test]
async fn an_rdb_file_from_redis_keeps_key_bytes() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_loaded_server(dir.path().to_owned())).await;
    check_dataset(&mut c).await;
}

#[tokio::test]
async fn an_rdb_reload_keeps_key_bytes() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_loaded_server(dir.path().to_owned())).await;
    check(&mut c, &[(&[b"DEBUG", b"RELOAD"], b"+OK\r\n")]).await;
    check_dataset(&mut c).await;
}

#[tokio::test]
async fn an_aof_rewrite_keeps_key_bytes() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_owned();
    let port = common::start_server_with(None, move |config| {
        load_redis_rdb(config, &path);
        let (aof, _) =
            AofWriter::setup(&path, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof.set(Some(Rc::new(aof)));
    });
    let mut c = Client::connect(port).await;
    check(
        &mut c,
        &[(
            &[b"BGREWRITEAOF"],
            b"+Background append only file rewriting started\r\n",
        )],
    )
    .await;
    for attempt in 0.. {
        assert!(attempt < 250, "the rewrite never finished");
        c.raw_write(&request(&[b"DEBUG", b"LOADAOF"])).await;
        if c.read_until(b"\r\n").await == b"+OK\r\n" {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    check_dataset(&mut c).await;
}

#[tokio::test]
async fn a_replica_gets_key_bytes() {
    let dir = tempdir().unwrap();
    let leader_port = start_loaded_server(dir.path().to_owned());
    let replica_port = common::start_server_with(Some(leader_port), |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut replica = Client::connect(replica_port).await;
    for attempt in 0.. {
        assert!(attempt < 250, "the replica never synced");
        if replica.call(&["DBSIZE"]).await == common::int(6) {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    check_dataset(&mut replica).await;
}

#[tokio::test]
async fn populated_keys_of_any_bytes_notify_sort_and_digest() {
    let port = common::start_server_with(None, |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = Client::connect(port).await;
    let mut events = Client::connect(port).await;
    check(
        &mut c,
        &[
            (&[b"SELECT", b"2"], b"+OK\r\n"),
            (
                &[b"CONFIG", b"SET", b"notify-keyspace-events", b"KEn"],
                b"+OK\r\n",
            ),
        ],
    )
    .await;
    check(
        &mut events,
        &[(
            &[
                b"SUBSCRIBE",
                b"__keyspace@2__:\xff:0",
                b"__keyspace@2__:\xff:1",
                b"__keyevent@2__:new",
            ],
            b"*3\r\n$9\r\nsubscribe\r\n$18\r\n__keyspace@2__:\xff:0\r\n:1\r\n*3\r\n$9\r\nsubscribe\r\n$18\r\n__keyspace@2__:\xff:1\r\n:2\r\n*3\r\n$9\r\nsubscribe\r\n$18\r\n__keyevent@2__:new\r\n:3\r\n",
        )],
    )
    .await;
    // The prefix ends at its first NUL.
    check(
        &mut c,
        &[(&[b"DEBUG", b"POPULATE", b"2", b"\xff\x00x"], b"+OK\r\n")],
    )
    .await;
    for n in *b"01" {
        events
            .expect_raw(
                [
                    &b"*3\r\n$7\r\nmessage\r\n$18\r\n__keyspace@2__:\xff:"[..],
                    &[n],
                    b"\r\n$3\r\nnew\r\n*3\r\n$7\r\nmessage\r\n$18\r\n__keyevent@2__:new\r\n$3\r\n\xff:",
                    &[n],
                    b"\r\n",
                ]
                .concat(),
            )
            .await;
    }
    check(
        &mut c,
        &[
            (&[b"KEYS", b"\xff:0"], b"*1\r\n$3\r\n\xff:0\r\n"),
            (&[b"KEYS", b"\xff:1"], b"*1\r\n$3\r\n\xff:1\r\n"),
            (&[b"RPUSH", b"l", b"1", b"0"], b":2\r\n"),
            (
                &[
                    b"SORT", b"l", b"BY", b"\xff:*", b"ALPHA", b"GET", b"\xff:*", b"GET", b"#",
                ],
                b"*4\r\n$7\r\nvalue:0\r\n$1\r\n0\r\n$7\r\nvalue:1\r\n$1\r\n1\r\n",
            ),
            (
                &[b"DEBUG", b"DIGEST-VALUE", b"\xff:0", b"\xff:1"],
                b"*2\r\n+c15f34c747bf411833c10208c03e1da1bb7da7cf\r\n+ec4b7bec343ec862c8bd5dd8feab05ec1e9e6703\r\n",
            ),
        ],
    )
    .await;
}

/// Wait until database `db` of `c`'s server holds `count` keys, leaving
/// database 0 selected.
async fn wait_for_keys(c: &mut Client, db: &str, count: i64, what: &str) {
    for attempt in 0.. {
        assert!(attempt < 250, "{what}");
        c.call(&["SELECT", db]).await;
        let size = c.call(&["DBSIZE"]).await;
        c.call(&["SELECT", "0"]).await;
        if size == common::int(count) {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

/// The binary, with `--dir dir` and `args`, its port, and a client.
async fn start_binary(dir: &Path, args: &[&str]) -> (Server, u16, Client) {
    for _ in 0..5 {
        let port = free_port();
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_redis-rs"));
        command
            .args(["--port", &port.to_string(), "--dir"])
            .arg(dir)
            .args(args);
        if let Some((server, client)) = try_spawn(port, command, dir).await {
            return (server, port, client);
        }
    }
    panic!("every port tried was taken before the server could bind it");
}

// Eviction reads the memory the binary's allocator counts, so this test
// runs the binary itself.
#[tokio::test]
async fn evicted_keys_of_any_bytes_leave_replicas_and_the_aof() {
    let leader_dir = tempdir().unwrap();
    std::fs::write(leader_dir.path().join("dump.rdb"), REDIS_RDB).unwrap();
    let debug = ["--enable-debug-command", "yes"];
    let (_leader_server, leader_port, mut leader) = start_binary(
        leader_dir.path(),
        &[&debug[..], &["--maxmemory-policy", "allkeys-random"]].concat(),
    )
    .await;
    check_dataset(&mut leader).await;
    // The AOF starts from the dataset.
    check(
        &mut leader,
        &[(&[b"CONFIG", b"SET", b"appendonly", b"yes"], b"+OK\r\n")],
    )
    .await;
    for attempt in 0.. {
        assert!(attempt < 250, "the rewrite never finished");
        leader.raw_write(&request(&[b"DEBUG", b"LOADAOF"])).await;
        if leader.read_until(b"\r\n").await == b"+OK\r\n" {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    check_dataset(&mut leader).await;
    let replica_dir = tempdir().unwrap();
    let leader_arg = format!("127.0.0.1 {leader_port}");
    let (_replica_server, _, mut replica) = start_binary(
        replica_dir.path(),
        &[&debug[..], &["--replicaof", &leader_arg]].concat(),
    )
    .await;
    wait_for_keys(&mut replica, "0", 6, "the replica never synced").await;
    check_dataset(&mut replica).await;
    // Each eviction is propagated as a deletion of the key's bytes.
    check(
        &mut leader,
        &[(&[b"CONFIG", b"SET", b"maxmemory", b"1"], b"+OK\r\n")],
    )
    .await;
    for db in ["0", "1"] {
        wait_for_keys(&mut leader, db, 0, "the leader never evicted").await;
        wait_for_keys(&mut replica, db, 0, "the replica kept keys").await;
    }
    check(
        &mut leader,
        &[
            (&[b"CONFIG", b"SET", b"maxmemory", b"0"], b"+OK\r\n"),
            (&[b"DEBUG", b"LOADAOF"], b"+OK\r\n"),
            (&[b"DBSIZE"], b":0\r\n"),
            (&[b"SELECT", b"1"], b"+OK\r\n"),
            (&[b"DBSIZE"], b":0\r\n"),
        ],
    )
    .await;
}
