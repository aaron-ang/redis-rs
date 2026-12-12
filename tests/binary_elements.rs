//! List elements may be any bytes, as in Redis, and keep them through RDB
//! files, the AOF and replication. The replies and digests are the bytes
//! Redis 8.12 sent for the same commands.

mod common;

use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;

use common::Client;
use redis_rs::{AofWriter, AppendFsync, Databases, ProtectedAction};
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

/// An element larger than a listpack node holds, so Redis keeps it in a
/// plain node of its own.
fn large() -> Vec<u8> {
    vec![0xfe; 10_000]
}

/// A small list, which Redis saves as one listpack node, a large one,
/// which it saves as several, and one with a plain node, all with
/// elements that are not UTF-8, as
/// tests/fixtures/make-binary-elements-rdb.sh writes them.
async fn load_dataset(c: &mut Client) {
    let large = large();
    check(
        c,
        &[
            (&[b"RPUSH", b"small", b"\xff", b"\x80a", b"12"], b":3\r\n"),
            // An element pushed and popped again, so the AOF and
            // replication carry an `LPOP` of a list of such elements.
            (&[b"LPUSH", b"small", b"\xfe"], b":4\r\n"),
            (&[b"LPOP", b"small"], b"$1\r\n\xfe\r\n"),
            (&[b"RPUSH", b"plain", &large, b"\xff"], b":2\r\n"),
        ],
    )
    .await;
    load_big(c).await;
}

/// Write the large list of `load_dataset`.
async fn load_big(c: &mut Client) {
    let elements: Vec<Vec<u8>> = (0..500)
        .map(|i| [&[0xff; 20][..], i.to_string().as_bytes()].concat())
        .collect();
    let mut parts: Vec<&[u8]> = vec![b"RPUSH", b"big"];
    parts.extend(elements.iter().map(Vec::as_slice));
    c.raw_write(&request(&parts)).await;
    c.expect_raw(":500\r\n").await;
}

/// What Redis 8.12 replied to `DEBUG DIGEST` for the dataset above.
const DATASET_DIGEST: &[u8] = b"+a24bd6fc814913ed19fc047a79daa22a9018dfad\r\n";

/// What Redis 8.12 replied to `DEBUG DIGEST-VALUE small big plain`.
const VALUE_DIGESTS: &[u8] = b"*3\r\n+4b966f7bb2dcb8e7962d7644b909a9763c8769d0\r\n+b1fc721cfa6a0d0833d5a1c3ce7c5be3503de1d4\r\n+a521253f497a0885d2081c6e1521712a9b4e8f9a\r\n";

/// Check the dataset is the one `load_dataset` wrote, element bytes and
/// all.
async fn check_dataset(c: &mut Client) {
    check(
        c,
        &[
            (&[b"DEBUG", b"DIGEST"], DATASET_DIGEST),
            (
                &[b"DEBUG", b"DIGEST-VALUE", b"small", b"big", b"plain"],
                VALUE_DIGESTS,
            ),
            (
                &[b"LRANGE", b"small", b"0", b"-1"],
                b"*3\r\n$1\r\n\xff\r\n$2\r\n\x80a\r\n$2\r\n12\r\n",
            ),
            (
                &[b"LRANGE", b"big", b"0", b"1"],
                b"*2\r\n$21\r\n\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff0\r\n$21\r\n\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff1\r\n",
            ),
            (&[b"LRANGE", b"plain", b"1", b"1"], b"*1\r\n$1\r\n\xff\r\n"),
            (&[b"OBJECT", b"ENCODING", b"small"], b"$8\r\nlistpack\r\n"),
            (&[b"OBJECT", b"ENCODING", b"big"], b"$9\r\nquicklist\r\n"),
            (&[b"OBJECT", b"ENCODING", b"plain"], b"$9\r\nquicklist\r\n"),
        ],
    )
    .await;
}

/// A leader that lets every client run `DEBUG`, saving RDB files in `dir`.
fn start_debug_server(dir: PathBuf) -> u16 {
    common::start_server_with(None, move |config| {
        config.dir = dir;
        config.enable_debug_command = ProtectedAction::Yes;
    })
}

#[tokio::test]
async fn list_commands_take_elements_of_any_bytes() {
    let mut c = Client::connect(common::start_server(None)).await;
    check(
        &mut c,
        &[
            (&[b"RPUSH", b"l", b"\xff", b"a", b"\x80"], b":3\r\n"),
            (&[b"LPUSH", b"l", b"\xfe\x00"], b":4\r\n"),
            (
                &[b"LRANGE", b"l", b"0", b"-1"],
                b"*4\r\n$2\r\n\xfe\x00\r\n$1\r\n\xff\r\n$1\r\na\r\n$1\r\n\x80\r\n",
            ),
            (&[b"LPOP", b"l"], b"$2\r\n\xfe\x00\r\n"),
            (&[b"LPOP", b"l", b"2"], b"*2\r\n$1\r\n\xff\r\n$1\r\na\r\n"),
            (&[b"LLEN", b"l"], b":1\r\n"),
            (&[b"BLPOP", b"l", b"0"], b"*2\r\n$1\r\nl\r\n$1\r\n\x80\r\n"),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_blocked_blpop_is_served_the_bytes_pushed() {
    let port = common::start_server(None);
    let mut blocked = Client::connect(port).await;
    let mut pusher = Client::connect(port).await;
    let id = blocked.id().await;
    blocked.raw_write(&request(&[b"BLPOP", b"l", b"0"])).await;
    pusher.wait_until_blocked(id).await;
    check(&mut pusher, &[(&[b"RPUSH", b"l", b"\xff\x00"], b":1\r\n")]).await;
    blocked
        .expect_raw(b"*2\r\n$1\r\nl\r\n$2\r\n\xff\x00\r\n")
        .await;
}

#[tokio::test]
async fn sort_stores_elements_of_any_bytes() {
    let mut c = Client::connect(common::start_server(None)).await;
    check(
        &mut c,
        &[
            (&[b"ZADD", b"z", b"1", b"\xff", b"2", b"a"], b":2\r\n"),
            (
                &[b"SORT", b"z", b"BY", b"nosort", b"STORE", b"dst"],
                b":2\r\n",
            ),
            (
                &[b"LRANGE", b"dst", b"0", b"-1"],
                b"*2\r\n$1\r\n\xff\r\n$1\r\na\r\n",
            ),
            // The elements `#` names.
            (
                &[
                    b"SORT", b"z", b"BY", b"nosort", b"GET", b"#", b"STORE", b"dst",
                ],
                b":2\r\n",
            ),
            (
                &[b"LRANGE", b"dst", b"0", b"-1"],
                b"*2\r\n$1\r\n\xff\r\n$1\r\na\r\n",
            ),
            // The strings `GET` finds, among them.
            (&[b"ZADD", b"y", b"1", b"a", b"2", b"b"], b":2\r\n"),
            (&[b"SET", b"w_a", b"\x81"], b"+OK\r\n"),
            (&[b"SET", b"w_b", b"plain"], b"+OK\r\n"),
            (
                &[
                    b"SORT", b"y", b"BY", b"nosort", b"GET", b"w_*", b"GET", b"#", b"STORE", b"dst",
                ],
                b":4\r\n",
            ),
            (
                &[b"LRANGE", b"dst", b"0", b"-1"],
                b"*4\r\n$1\r\n\x81\r\n$1\r\na\r\n$5\r\nplain\r\n$1\r\nb\r\n",
            ),
            // A string not found is stored as an empty element.
            (&[b"RPUSH", b"n", b"3", b"1", b"2"], b":3\r\n"),
            (&[b"SET", b"v_1", b"\xff1"], b"+OK\r\n"),
            (
                &[b"SORT", b"n", b"GET", b"v_*", b"STORE", b"dst"],
                b":3\r\n",
            ),
            (
                &[b"LRANGE", b"dst", b"0", b"-1"],
                b"*3\r\n$2\r\n\xff1\r\n$0\r\n\r\n$0\r\n\r\n",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn an_rdb_reload_keeps_element_bytes() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server(dir.path().to_owned())).await;
    load_dataset(&mut c).await;
    check_dataset(&mut c).await;
    check(&mut c, &[(&[b"DEBUG", b"RELOAD"], b"+OK\r\n")]).await;
    check_dataset(&mut c).await;
}

/// The same dataset, from the RDB file Redis 8.12 saved of it.
const REDIS_RDB: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/redis-8.12-binary-elements.rdb"
));

#[tokio::test]
async fn an_rdb_file_from_redis_keeps_element_bytes() {
    let dir = tempdir().unwrap();
    std::fs::write(dir.path().join("dump.rdb"), REDIS_RDB).unwrap();
    let path = dir.path().to_owned();
    let port = common::start_server_with(None, move |config| {
        config.dbs = Databases::from_path(Some(&path), Some("dump.rdb"), 16, true).unwrap();
        config.dir = path;
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = Client::connect(port).await;
    check_dataset(&mut c).await;
}

#[tokio::test]
async fn an_aof_replay_keeps_element_bytes() {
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
    check(&mut c, &[(&[b"DEBUG", b"LOADAOF"], b"+OK\r\n")]).await;
    check_dataset(&mut c).await;
    // And after a rewrite, from the base file the rewrite wrote.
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
async fn a_replica_gets_element_bytes() {
    let leader_port = common::start_server_with(None, |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut leader = Client::connect(leader_port).await;
    // The small list reaches the replica in its snapshot, the rest in the
    // stream after it.
    check(
        &mut leader,
        &[(&[b"RPUSH", b"small", b"\xff", b"\x80a", b"12"], b":3\r\n")],
    )
    .await;
    let replica_port = common::start_server_with(Some(leader_port), |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut replica = Client::connect(replica_port).await;
    for attempt in 0.. {
        assert!(attempt < 250, "the replica never synced");
        if replica.call(&["EXISTS", "small"]).await == common::int(1) {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    let large = large();
    check(
        &mut leader,
        &[
            (&[b"LPUSH", b"small", b"\xfe"], b":4\r\n"),
            (&[b"LPOP", b"small"], b"$1\r\n\xfe\r\n"),
            (&[b"RPUSH", b"plain", &large, b"\xff"], b":2\r\n"),
        ],
    )
    .await;
    load_big(&mut leader).await;
    for attempt in 0.. {
        assert!(attempt < 250, "the writes never reached the replica");
        if replica.call(&["EXISTS", "big"]).await == common::int(1) {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    check_dataset(&mut replica).await;
}
