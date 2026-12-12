//! Sorted-set and geo members may be any bytes, as in Redis, and keep them
//! through RDB files, the AOF and replication. The replies and digests are
//! the bytes Redis 8.12 sent for the same commands.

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

/// A small sorted set, which Redis saves as a listpack, a large one, which
/// it saves as a skiplist, and a geo set, all with members that are not
/// UTF-8, as tests/fixtures/make-binary-members-rdb.sh writes them.
async fn load_dataset(c: &mut Client) {
    check(
        c,
        &[
            (
                &[b"ZADD", b"small", b"1", b"\xff", b"2", b"\x80a"],
                b":2\r\n",
            ),
            (ADD_GONE, b":1\r\n"),
            (REMOVE_GONE, b":1\r\n"),
            (
                &[b"GEOADD", b"g", b"13.361389", b"38.115556", b"\xffP"],
                b":1\r\n",
            ),
        ],
    )
    .await;
    load_big(c).await;
}

/// A member added and removed again, so the AOF and replication carry a
/// `ZREM` of bytes that are not UTF-8.
const ADD_GONE: &[&[u8]] = &[b"ZADD", b"small", b"3", b"\xfe"];
const REMOVE_GONE: &[&[u8]] = &[b"ZREM", b"small", b"\xfe"];

/// What Redis 8.12 replied to `DEBUG DIGEST` for the dataset above.
const DATASET_DIGEST: &[u8] = b"+5dc81018a3940edd5f02df3c459d0a727d6f740c\r\n";

/// What Redis 8.12 replied to `DEBUG DIGEST-VALUE small big g`.
const VALUE_DIGESTS: &[u8] = b"*3\r\n+4d3a2fd98b562793939889a8bb38fc8b9d8a09ad\r\n+12df9d2e54e90845e057edb28d272ccd9c67b084\r\n+a346ac55ab3ab7be665d853868d71255e283440b\r\n";

/// Check the dataset is the one `load_dataset` wrote, member bytes and all.
async fn check_dataset(c: &mut Client) {
    check(
        c,
        &[
            (&[b"DEBUG", b"DIGEST"], DATASET_DIGEST),
            (
                &[b"DEBUG", b"DIGEST-VALUE", b"small", b"big", b"g"],
                VALUE_DIGESTS,
            ),
            (
                &[b"ZRANGE", b"small", b"0", b"-1"],
                b"*2\r\n$1\r\n\xff\r\n$2\r\n\x80a\r\n",
            ),
            (
                &[b"ZRANGE", b"big", b"0", b"2"],
                b"*3\r\n$2\r\n\xff0\r\n$2\r\n\xff1\r\n$2\r\n\xff2\r\n",
            ),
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
async fn sorted_set_commands_take_members_of_any_bytes() {
    let mut c = Client::connect(common::start_server(None)).await;
    check(
        &mut c,
        &[
            (
                &[b"ZADD", b"z", b"1", b"\xff", b"2", b"a", b"1", b"\xfe\x00"],
                b":3\r\n",
            ),
            // Equal scores order their members by bytes.
            (
                &[b"ZRANGE", b"z", b"0", b"-1", b"WITHSCORES"],
                b"*6\r\n$2\r\n\xfe\x00\r\n$1\r\n1\r\n$1\r\n\xff\r\n$1\r\n1\r\n$1\r\na\r\n$1\r\n2\r\n",
            ),
            (&[b"ZSCORE", b"z", b"\xff"], b"$1\r\n1\r\n"),
            (&[b"ZRANK", b"z", b"\xff"], b":1\r\n"),
            (&[b"ZREM", b"z", b"\xfe\x00", b"\xfe"], b":1\r\n"),
            (
                &[b"SORT", b"z", b"BY", b"nosort"],
                b"*2\r\n$1\r\n\xff\r\n$1\r\na\r\n",
            ),
            // A range by member compares bytes, bounds included.
            (
                &[b"ZADD", b"l", b"0", b"\xff", b"0", b"a", b"0", b"\x80", b"0", b"\xff\x00"],
                b":4\r\n",
            ),
            (
                &[b"ZRANGE", b"l", b"(\x80", b"[\xff\x00", b"BYLEX"],
                b"*2\r\n$1\r\n\xff\r\n$2\r\n\xff\x00\r\n",
            ),
            (
                &[b"ZRANGE", b"l", b"+", b"[\x80", b"BYLEX", b"REV"],
                b"*3\r\n$2\r\n\xff\x00\r\n$1\r\n\xff\r\n$1\r\n\x80\r\n",
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn geo_commands_take_members_of_any_bytes() {
    let mut c = Client::connect(common::start_server(None)).await;
    check(
        &mut c,
        &[
            (
                &[
                    b"GEOADD",
                    b"g",
                    b"13.361389",
                    b"38.115556",
                    b"\xffP",
                    b"15.087269",
                    b"37.502669",
                    b"C",
                ],
                b":2\r\n",
            ),
            (
                &[b"GEODIST", b"g", b"\xffP", b"C"],
                b"$11\r\n166274.1516\r\n",
            ),
            (
                &[
                    b"GEOSEARCH",
                    b"g",
                    b"FROMLONLAT",
                    b"15",
                    b"37",
                    b"BYRADIUS",
                    b"200",
                    b"km",
                ],
                b"*2\r\n$2\r\n\xffP\r\n$1\r\nC\r\n",
            ),
        ],
    )
    .await;
    // The same coordinates tests/replies.rs checks for a UTF-8 member.
    check(
        &mut c,
        &[(
            &[b"GEOPOS", b"g", b"\xffP"],
            b"*1\r\n*2\r\n$18\r\n13.361389338970184\r\n$16\r\n38.1155563954963\r\n",
        )],
    )
    .await;
}

#[tokio::test]
async fn an_rdb_reload_keeps_member_bytes() {
    let dir = tempdir().unwrap();
    let mut c = Client::connect(start_debug_server(dir.path().to_owned())).await;
    load_dataset(&mut c).await;
    check_dataset(&mut c).await;
    check(&mut c, &[(&[b"DEBUG", b"RELOAD"], b"+OK\r\n")]).await;
    check_dataset(&mut c).await;
}

/// The same dataset, from the RDB file Redis 8.12 saved of it, which holds
/// the small sets as listpacks.
const REDIS_RDB: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/redis-8.12-binary-members.rdb"
));

#[tokio::test]
async fn an_rdb_file_from_redis_keeps_member_bytes() {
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
async fn an_aof_replay_keeps_member_bytes() {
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
async fn a_replica_gets_member_bytes() {
    let leader_port = common::start_server_with(None, |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut leader = Client::connect(leader_port).await;
    // The small set reaches the replica in its snapshot, the rest in the
    // stream after it.
    check(
        &mut leader,
        &[(
            &[b"ZADD", b"small", b"1", b"\xff", b"2", b"\x80a"],
            b":2\r\n",
        )],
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
    check(
        &mut leader,
        &[
            (ADD_GONE, b":1\r\n"),
            (REMOVE_GONE, b":1\r\n"),
            (
                &[b"GEOADD", b"g", b"13.361389", b"38.115556", b"\xffP"],
                b":1\r\n",
            ),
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

/// Write the large sorted set of `load_dataset`.
async fn load_big(c: &mut Client) {
    let members: Vec<(Vec<u8>, Vec<u8>)> = (0..200)
        .map(|i| {
            (
                i.to_string().into_bytes(),
                [&b"\xff"[..], i.to_string().as_bytes()].concat(),
            )
        })
        .collect();
    let mut parts: Vec<&[u8]> = vec![b"ZADD", b"big"];
    for (score, member) in &members {
        parts.push(score);
        parts.push(member);
    }
    c.raw_write(&request(&parts)).await;
    c.expect_raw(":200\r\n").await;
}
