//! Keys may be any bytes, as in Redis, and keep them through RDB files,
//! the AOF and replication. The keys here come from commands, from an RDB
//! file Redis 8.12 saved, as tests/fixtures/make-binary-keys-rdb.sh writes
//! it, and from `DEBUG POPULATE`. The replies and digests are the bytes
//! Redis 8.12 sent for the same commands.

use crate::common;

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

/// Commands of each type, each run on an empty keyspace, with keys that
/// are not UTF-8, and what Redis 8.12 replied to each.
#[allow(clippy::type_complexity)]
const COMMANDS: &[(&str, &[(&[&[u8]], &[u8])])] = &[
    (
        "strings",
        &[
            (&[b"SET", b"\xff\x00k", b"v"], b"+OK\r\n"),
            (&[b"GET", b"\xff\x00k"], b"$1\r\nv\r\n"),
            (&[b"EXISTS", b"\xff\x00k", b"\xfe\x80"], b":1\r\n"),
            (&[b"TYPE", b"\xff\x00k"], b"+string\r\n"),
            (&[b"STRLEN", b"\xff\x00k"], b":1\r\n"),
            (&[b"APPEND", b"\xff\x00k", b"w"], b":2\r\n"),
            (&[b"GETRANGE", b"\xff\x00k", b"0", b"-1"], b"$2\r\nvw\r\n"),
            (&[b"SUBSTR", b"\xff\x00k", b"0", b"0"], b"$1\r\nv\r\n"),
            (&[b"SETRANGE", b"\xff\x00k", b"1", b"\xff"], b":2\r\n"),
            (&[b"GET", b"\xff\x00k"], b"$2\r\nv\xff\r\n"),
            (&[b"GETSET", b"\xff\x00k", b"1"], b"$2\r\nv\xff\r\n"),
            (&[b"INCR", b"\xff\x00k"], b":2\r\n"),
            (&[b"INCRBY", b"\xff\x00k", b"2"], b":4\r\n"),
            (&[b"DECR", b"\xff\x00k"], b":3\r\n"),
            (&[b"DECRBY", b"\xff\x00k", b"2"], b":1\r\n"),
            (&[b"INCRBYFLOAT", b"\xff\x00k", b"1.5"], b"$3\r\n2.5\r\n"),
            (&[b"GETDEL", b"\xff\x00k"], b"$3\r\n2.5\r\n"),
            (&[b"SETNX", b"\xfe\x80", b"x"], b":1\r\n"),
            (&[b"SETEX", b"\xff\x00k", b"100", b"y"], b"+OK\r\n"),
            (&[b"PSETEX", b"\xc3", b"100000", b"z"], b"+OK\r\n"),
            (&[b"MSET", b"\xff\x00k", b"1", b"\xfe\x80", b"2"], b"+OK\r\n"),
            (&[b"MGET", b"\xff\x00k", b"\xfe\x80", b"\xc3"], b"*3\r\n$1\r\n1\r\n$1\r\n2\r\n$1\r\nz\r\n"),
            (&[b"MSETNX", b"\xff\x00k", b"3", b"\xfd", b"4"], b":0\r\n"),
            (&[b"MSETEX", b"2", b"\xff\x00k", b"5", b"\xfe\x80", b"6", b"KEEPTTL"], b":1\r\n"),
            (&[b"GETEX", b"\xff\x00k", b"PERSIST"], b"$1\r\n5\r\n"),
            (&[b"TTL", b"\xff\x00k"], b":-1\r\n"),
            (&[b"LCS", b"\xff\x00k", b"\xfe\x80"], b"$0\r\n\r\n"),
            (&[b"DELEX", b"\xff\x00k"], b":1\r\n"),
            (&[b"DIGEST", b"\xfe\x80"], b"$16\r\nb564a48862bc4a0d\r\n"),
            (&[b"INCREX", b"\xfb", b"BYINT", b"1"], b"*2\r\n:1\r\n:1\r\n"),
            (&[b"INCREX", b"\xfb", b"BYFLOAT", b"1.5"], b"*2\r\n$3\r\n2.5\r\n$3\r\n1.5\r\n"),
            (&[b"DEL", b"\xff\x00k", b"\xfe\x80", b"\xc3"], b":2\r\n"),
            (&[b"SET", b"\xff\x00k", b"v", b"GET"], b"$-1\r\n"),
            (&[b"SET", b"\xff\x00k", b"w", b"NX"], b"$-1\r\n"),
            (&[b"UNLINK", b"\xff\x00k"], b":1\r\n"),
            (&[b"TOUCH", b"\xff\x00k", b"\xfe\x80"], b":0\r\n"),
        ],
    ),
    (
        "expiry",
        &[
            (&[b"SET", b"\xff\x00k", b"v"], b"+OK\r\n"),
            (&[b"EXPIREAT", b"\xff\x00k", b"4102444800"], b":1\r\n"),
            (&[b"EXPIRETIME", b"\xff\x00k"], b":4102444800\r\n"),
            (&[b"PERSIST", b"\xff\x00k"], b":1\r\n"),
            (&[b"TTL", b"\xff\x00k"], b":-1\r\n"),
            (&[b"PEXPIREAT", b"\xff\x00k", b"4102444800000"], b":1\r\n"),
            (&[b"PEXPIRETIME", b"\xff\x00k"], b":4102444800000\r\n"),
            (&[b"PTTL", b"\xfe\x80"], b":-2\r\n"),
            (&[b"EXPIRE", b"\xff\x00k", b"-1"], b":1\r\n"),
            (&[b"EXISTS", b"\xff\x00k"], b":0\r\n"),
        ],
    ),
    (
        "keyspace",
        &[
            (&[b"SET", b"\xff\x00k", b"v"], b"+OK\r\n"),
            (&[b"RENAME", b"\xff\x00k", b"\xfe\x80"], b"+OK\r\n"),
            (&[b"GET", b"\xfe\x80"], b"$1\r\nv\r\n"),
            (&[b"RENAMENX", b"\xfe\x80", b"\xff\x00k"], b":1\r\n"),
            (&[b"COPY", b"\xff\x00k", b"\xfe\x80"], b":1\r\n"),
            (&[b"COPY", b"\xff\x00k", b"\xc3", b"DB", b"1"], b":1\r\n"),
            (&[b"MOVE", b"\xff\x00k", b"2"], b":1\r\n"),
            (&[b"SELECT", b"2"], b"+OK\r\n"),
            (&[b"KEYS", b"*"], b"*1\r\n$3\r\n\xff\x00k\r\n"),
            (&[b"RANDOMKEY"], b"$3\r\n\xff\x00k\r\n"),
            (&[b"SELECT", b"1"], b"+OK\r\n"),
            (&[b"SCAN", b"0"], b"*2\r\n$1\r\n0\r\n*1\r\n$1\r\n\xc3\r\n"),
            (&[b"SELECT", b"0"], b"+OK\r\n"),
            (&[b"DBSIZE"], b":1\r\n"),
            (&[b"OBJECT", b"ENCODING", b"\xfe\x80"], b"$6\r\nembstr\r\n"),
            (&[b"OBJECT", b"REFCOUNT", b"\xfe\x80"], b":1\r\n"),
            (&[b"OBJECT", b"ENCODING", b"\xff\x00k"], b"$-1\r\n"),
            (&[b"RENAME", b"\xff\x00k", b"\xfe\x80"], b"-ERR no such key\r\n"),
            (&[b"MEMORY", b"USAGE", b"\xff\x00k"], b"$-1\r\n"),
        ],
    ),
    (
        "lists",
        &[
            (&[b"RPUSH", b"\xff\x00k", b"a", b"b"], b":2\r\n"),
            (&[b"LPUSH", b"\xff\x00k", b"z"], b":3\r\n"),
            (&[b"LRANGE", b"\xff\x00k", b"0", b"-1"], b"*3\r\n$1\r\nz\r\n$1\r\na\r\n$1\r\nb\r\n"),
            (&[b"LLEN", b"\xff\x00k"], b":3\r\n"),
            (&[b"LPOP", b"\xff\x00k"], b"$1\r\nz\r\n"),
            (&[b"BLPOP", b"\xfe\x80", b"\xff\x00k", b"0"], b"*2\r\n$3\r\n\xff\x00k\r\n$1\r\na\r\n"),
            (&[b"SORT", b"\xff\x00k", b"ALPHA", b"STORE", b"\xfe\x80"], b":1\r\n"),
            (&[b"LRANGE", b"\xfe\x80", b"0", b"-1"], b"*1\r\n$1\r\nb\r\n"),
            (&[b"SORT_RO", b"\xfe\x80", b"ALPHA"], b"*1\r\n$1\r\nb\r\n"),
            (&[b"TYPE", b"\xff\x00k"], b"+list\r\n"),
            (&[b"SET", b"\xfa1", b"9"], b"+OK\r\n"),
            (&[b"SORT", b"\xfe\x80", b"BY", b"\xfa*", b"GET", b"\xfa*", b"GET", b"#"], b"*2\r\n$-1\r\n$1\r\nb\r\n"),
        ],
    ),
    (
        "sorted_sets",
        &[
            (&[b"ZADD", b"\xff\x00k", b"1", b"m", b"2", b"n"], b":2\r\n"),
            (&[b"ZCARD", b"\xff\x00k"], b":2\r\n"),
            (&[b"ZSCORE", b"\xff\x00k", b"m"], b"$1\r\n1\r\n"),
            (&[b"ZRANK", b"\xff\x00k", b"n"], b":1\r\n"),
            (&[b"ZRANGE", b"\xff\x00k", b"0", b"-1", b"WITHSCORES"], b"*4\r\n$1\r\nm\r\n$1\r\n1\r\n$1\r\nn\r\n$1\r\n2\r\n"),
            (&[b"ZREM", b"\xff\x00k", b"m"], b":1\r\n"),
            (&[b"TYPE", b"\xff\x00k"], b"+zset\r\n"),
            (&[b"GEOADD", b"\xfe\x80", b"13.361389", b"38.115556", b"p", b"15.087269", b"37.502669", b"q"], b":2\r\n"),
            (&[b"GEODIST", b"\xfe\x80", b"p", b"q"], b"$11\r\n166274.1516\r\n"),
            (&[b"GEOSEARCH", b"\xfe\x80", b"FROMMEMBER", b"p", b"BYRADIUS", b"200", b"km", b"ASC"], b"*2\r\n$1\r\np\r\n$1\r\nq\r\n"),
            (&[b"GEOSEARCHSTORE", b"\xc3", b"\xfe\x80", b"FROMMEMBER", b"p", b"BYRADIUS", b"200", b"km"], b":2\r\n"),
            (&[b"ZRANGE", b"\xc3", b"0", b"-1"], b"*2\r\n$1\r\np\r\n$1\r\nq\r\n"),
        ],
    ),
    (
        "streams",
        &[
            (&[b"XADD", b"\xff\x00k", b"1-1", b"f", b"v"], b"$3\r\n1-1\r\n"),
            (&[b"XLEN", b"\xff\x00k"], b":1\r\n"),
            (&[b"XRANGE", b"\xff\x00k", b"-", b"+"], b"*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n"),
            (&[b"XREVRANGE", b"\xff\x00k", b"+", b"-"], b"*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n"),
            (&[b"XREAD", b"STREAMS", b"\xff\x00k", b"\xfe\x80", b"0", b"0"], b"*1\r\n*2\r\n$3\r\n\xff\x00k\r\n*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n"),
            (&[b"XTRIM", b"\xff\x00k", b"MAXLEN", b"1"], b":0\r\n"),
            (&[b"XCFGSET", b"\xff\x00k", b"IDMP-DURATION", b"100"], b"+OK\r\n"),
            (&[b"TYPE", b"\xff\x00k"], b"+stream\r\n"),
            (&[b"XREAD", b"BLOCK", b"10", b"STREAMS", b"\xfe\x80", b"$"], b"*-1\r\n"),
        ],
    ),
    (
        "dump",
        &[
            (&[b"SET", b"\xff\x00k", b"v"], b"+OK\r\n"),
            (&[b"DUMP", b"\xff\x00k"], b"$13\r\n\x00\x01v\x11\x00\x06\xb2\xd9&\xf53\xc8r\r\n"),
            (&[b"RESTORE", b"\xfe\x80", b"0", b"\x00\x01v\x11\x00\x06\xb2\xd9&\xf53\xc8r"], b"+OK\r\n"),
            (&[b"GET", b"\xfe\x80"], b"$1\r\nv\r\n"),
            (&[b"DEBUG", b"DIGEST-VALUE", b"\xff\x00k", b"\xfe\x80"], b"*2\r\n+d79ee9fe5d5ad902d7f6620efc3b07b75ddd742f\r\n+d79ee9fe5d5ad902d7f6620efc3b07b75ddd742f\r\n"),
            (&[b"OBJECT", b"FREQ", b"\xff\x00k"], b"-ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.\r\n"),
            (&[b"RESTORE", b"\xfe\x80", b"0", b"\x00\x01v\x11\x00\x06\xb2\xd9&\xf53\xc8r"], b"-BUSYKEY Target key name already exists.\r\n"),
        ],
    ),
];

#[tokio::test]
async fn commands_take_keys_of_any_bytes() {
    let mut c = Client::connect(common::start_server_with(None, |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    }))
    .await;
    for (group, steps) in COMMANDS {
        eprintln!("{group}");
        check(&mut c, &[(&[b"FLUSHALL"], b"+OK\r\n")]).await;
        check(&mut c, steps).await;
    }
}

#[tokio::test]
async fn keys_of_any_bytes_notify_unblock_and_watch() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut events = Client::connect(port).await;
    check(
        &mut c,
        &[(
            &[b"CONFIG", b"SET", b"notify-keyspace-events", b"KEA"],
            b"+OK\r\n",
        )],
    )
    .await;
    check(
        &mut events,
        &[(
            &[
                b"SUBSCRIBE",
                b"__keyspace@0__:\xff\x00k",
                b"__keyevent@0__:expired",
            ],
            b"*3\r\n$9\r\nsubscribe\r\n$18\r\n__keyspace@0__:\xff\x00k\r\n:1\r\n*3\r\n$9\r\nsubscribe\r\n$22\r\n__keyevent@0__:expired\r\n:2\r\n",
        )],
    )
    .await;
    check(
        &mut c,
        &[(&[b"SET", b"\xff\x00k", b"v", b"PX", b"20"], b"+OK\r\n")],
    )
    .await;
    events
        .expect_raw(b"*3\r\n$7\r\nmessage\r\n$18\r\n__keyspace@0__:\xff\x00k\r\n$3\r\nset\r\n*3\r\n$7\r\nmessage\r\n$18\r\n__keyspace@0__:\xff\x00k\r\n$6\r\nexpire\r\n*3\r\n$7\r\nmessage\r\n$18\r\n__keyspace@0__:\xff\x00k\r\n$7\r\nexpired\r\n*3\r\n$7\r\nmessage\r\n$22\r\n__keyevent@0__:expired\r\n$3\r\n\xff\x00k\r\n")
        .await;
    // Blocked clients are served the key they waited on.
    let mut blocked = Client::connect(port).await;
    let id = blocked.id().await;
    blocked
        .raw_write(&request(&[b"BLPOP", b"\xff\x00k", b"0"]))
        .await;
    c.wait_until_blocked(id).await;
    check(&mut c, &[(&[b"RPUSH", b"\xff\x00k", b"q"], b":1\r\n")]).await;
    blocked
        .expect_raw(b"*2\r\n$3\r\n\xff\x00k\r\n$1\r\nq\r\n")
        .await;
    blocked
        .raw_write(&request(&[
            b"XREAD",
            b"BLOCK",
            b"0",
            b"STREAMS",
            b"\xfe\x80",
            b"$",
        ]))
        .await;
    c.wait_until_blocked(id).await;
    check(
        &mut c,
        &[(
            &[b"XADD", b"\xfe\x80", b"1-1", b"f", b"v"],
            b"$3\r\n1-1\r\n",
        )],
    )
    .await;
    blocked
        .expect_raw(
            b"*1\r\n*2\r\n$2\r\n\xfe\x80\r\n*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n",
        )
        .await;
    // A write to a watched key aborts the transaction.
    check(&mut blocked, &[(&[b"WATCH", b"\xfe\x80"], b"+OK\r\n")]).await;
    check(&mut c, &[(&[b"DEL", b"\xfe\x80"], b":1\r\n")]).await;
    check(
        &mut blocked,
        &[
            (&[b"MULTI"], b"+OK\r\n"),
            (&[b"GET", b"\xfe\x80"], b"+QUEUED\r\n"),
            (&[b"EXEC"], b"*-1\r\n"),
        ],
    )
    .await;
    // MONITOR quotes the key's bytes.
    let mut monitor = Client::connect(port).await;
    check(&mut monitor, &[(&[b"MONITOR"], b"+OK\r\n")]).await;
    check(&mut c, &[(&[b"SET", b"\xff\x00k", b"m"], b"+OK\r\n")]).await;
    let line = monitor.read_until(b"\r\n").await;
    let quoted = b"] \"SET\" \"\\xff\\x00k\" \"m\"\r\n";
    assert!(line.ends_with(quoted), "{}", line.escape_ascii());
}

#[tokio::test]
async fn acl_dryrun_names_a_key_of_any_bytes() {
    let mut c = Client::connect(common::start_server(None)).await;
    check(
        &mut c,
        &[
            (
                &[b"ACL", b"SETUSER", b"u", b"on", b"nopass", b"+@all", b"~a*"],
                b"+OK\r\n",
            ),
            (
                &[b"ACL", b"DRYRUN", b"u", b"GET", b"\xff\x00k"],
                b"$49\r\nUser u has no permissions to access the '\xff\x00k' key\r\n",
            ),
            (&[b"ACL", b"DRYRUN", b"u", b"GET", b"a\xff"], b"+OK\r\n"),
            (
                &[b"ACL", b"SETUSER", b"u", b"resetkeys", b"~\xff*"],
                b"+OK\r\n",
            ),
            (&[b"ACL", b"DRYRUN", b"u", b"GET", b"\xff\x00k"], b"+OK\r\n"),
            (
                &[b"ACL", b"DRYRUN", b"u", b"GET", b"\xfe\x80"],
                b"$48\r\nUser u has no permissions to access the '\xfe\x80' key\r\n",
            ),
            (
                &[b"ACL", b"SETUSER", b"u", b"resetchannels", b"&a*"],
                b"+OK\r\n",
            ),
            (
                &[b"ACL", b"DRYRUN", b"u", b"PUBLISH", b"\xff\x00c", b"m"],
                b"$53\r\nUser u has no permissions to access the '\xff\x00c' channel\r\n",
            ),
        ],
    )
    .await;
}

/// Write the dataset of the RDB file from Redis with commands, as
/// tests/fixtures/make-binary-keys-rdb.sh does, leaving database 0
/// selected.
async fn write_dataset(c: &mut Client) {
    let long_key = [0xff; 30];
    check(
        c,
        &[
            (&[b"SET", b"\xff", b"v"], b"+OK\r\n"),
            (&[b"RPUSH", b"\xfe\x00l", b"a", b"\xff"], b":2\r\n"),
            (&[b"ZADD", b"\x80z", b"1", b"m"], b":1\r\n"),
            (&[b"XADD", b"\xffs", b"1-1", b"f", b"v"], b"$3\r\n1-1\r\n"),
            (
                &[b"SET", b"\xfft", b"t", b"PXAT", b"4102444800000"],
                b"+OK\r\n",
            ),
            (&[b"SET", &long_key, b"long"], b"+OK\r\n"),
            (&[b"SELECT", b"1"], b"+OK\r\n"),
            (&[b"SET", b"\xfe\xff", b"one"], b"+OK\r\n"),
            (&[b"SELECT", b"0"], b"+OK\r\n"),
        ],
    )
    .await;
}

#[tokio::test]
async fn commands_write_keys_of_any_bytes_to_replicas_and_the_aof() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_owned();
    let leader_port = common::start_server_with(None, move |config| {
        let (aof, _) =
            AofWriter::setup(&path, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof.set(Some(Rc::new(aof)));
        config.dir = path;
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut leader = Client::connect(leader_port).await;
    let replica_port = common::start_server_with(Some(leader_port), |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut replica = Client::connect(replica_port).await;
    // The writes after this reach the replica in its stream.
    leader.call(&["SET", "synced", "1"]).await;
    for attempt in 0.. {
        assert!(attempt < 250, "the replica never synced");
        if replica.call(&["EXISTS", "synced"]).await == common::int(1) {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    leader.call(&["DEL", "synced"]).await;
    write_dataset(&mut leader).await;
    // A key that expires on the leader is deleted on the replica, and in
    // the AOF, by its bytes.
    check(
        &mut leader,
        &[(&[b"SET", b"\xfe\xfe", b"v", b"PX", b"500"], b"+OK\r\n")],
    )
    .await;
    wait_for_keys(&mut replica, "0", 7, "the replica never got the key").await;
    wait_for_keys(&mut leader, "0", 6, "the key never expired").await;
    wait_for_keys(&mut replica, "0", 6, "the replica kept the key").await;
    wait_for_keys(&mut replica, "1", 1, "the replica never synced").await;
    check_dataset(&mut replica).await;
    check(&mut leader, &[(&[b"DEBUG", b"LOADAOF"], b"+OK\r\n")]).await;
    check_dataset(&mut leader).await;
}
