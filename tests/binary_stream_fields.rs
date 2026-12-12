//! Stream fields and values may be any bytes, as in Redis, and keep them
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

/// The value of entry `i` of the large stream.
fn big_value(i: usize) -> Vec<u8> {
    [&[0xfe; 20][..], i.to_string().as_bytes()].concat()
}

/// A small stream whose entries have fields other than their node's
/// first, a stream trimmed to its last entry, and a large stream of
/// several nodes whose entries share their node's fields, all with fields
/// and values that are not UTF-8, as
/// tests/fixtures/make-binary-stream-fields-rdb.sh writes them.
async fn load_dataset(c: &mut Client) {
    load_small(c).await;
    load_big(c).await;
}

/// Write the small and the trimmed streams of `load_dataset`.
async fn load_small(c: &mut Client) {
    check(
        c,
        &[
            (
                &[b"XADD", b"small", b"1-1", b"\xff", b"v"],
                b"$3\r\n1-1\r\n",
            ),
            (
                &[b"XADD", b"small", b"1-2", b"f", b"\xff"],
                b"$3\r\n1-2\r\n",
            ),
            (
                &[b"XADD", b"small", b"1-3", b"\x80a", b"\xfe", b"\xff", b"12"],
                b"$3\r\n1-3\r\n",
            ),
            (
                &[b"XADD", b"trimmed", b"1-1", b"\xff", b"a"],
                b"$3\r\n1-1\r\n",
            ),
            (
                &[b"XADD", b"trimmed", b"MAXLEN", b"1", b"1-2", b"\xfe", b"b"],
                b"$3\r\n1-2\r\n",
            ),
        ],
    )
    .await;
}

/// Write the large stream of `load_dataset`, in one pipeline.
async fn load_big(c: &mut Client) {
    let mut requests = Vec::new();
    let mut replies = Vec::new();
    for i in 0..300 {
        let id = format!("{}-1", i + 1);
        requests.extend(request(&[
            b"XADD",
            b"big",
            id.as_bytes(),
            b"\xff",
            &big_value(i),
            b"n",
            i.to_string().as_bytes(),
        ]));
        replies.extend(format!("${}\r\n{id}\r\n", id.len()).into_bytes());
    }
    c.raw_write(&requests).await;
    c.expect_raw(replies).await;
}

/// What Redis 8.12 replied to `DEBUG DIGEST` for the dataset above.
const DATASET_DIGEST: &[u8] = b"+46b38bffa95da3576cddd7633e191d2e3f60a0cf\r\n";

/// What Redis 8.12 replied to `DEBUG DIGEST-VALUE small big trimmed`.
const VALUE_DIGESTS: &[u8] = b"*3\r\n+5d93898e4a5749751a79081ad1f9e71b92e93308\r\n+60170917cd156848e2c4657703a15a2866c65002\r\n+879919b25aeb6231e8e58500f10ec9875e2ba804\r\n";

/// Check the dataset is the one `load_dataset` wrote, field and value
/// bytes and all.
async fn check_dataset(c: &mut Client) {
    check(
        c,
        &[
            (&[b"DEBUG", b"DIGEST"], DATASET_DIGEST),
            (
                &[b"DEBUG", b"DIGEST-VALUE", b"small", b"big", b"trimmed"],
                VALUE_DIGESTS,
            ),
            (
                &[b"XRANGE", b"small", b"-", b"+"],
                b"*3\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\n\xff\r\n$1\r\nv\r\n*2\r\n$3\r\n1-2\r\n*2\r\n$1\r\nf\r\n$1\r\n\xff\r\n*2\r\n$3\r\n1-3\r\n*4\r\n$2\r\n\x80a\r\n$1\r\n\xfe\r\n$1\r\n\xff\r\n$2\r\n12\r\n",
            ),
            (
                &[b"XRANGE", b"big", b"300", b"+"],
                b"*1\r\n*2\r\n$5\r\n300-1\r\n*4\r\n$1\r\n\xff\r\n$23\r\n\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe299\r\n$1\r\nn\r\n$3\r\n299\r\n",
            ),
            (
                &[b"XRANGE", b"trimmed", b"-", b"+"],
                b"*1\r\n*2\r\n$3\r\n1-2\r\n*2\r\n$1\r\n\xfe\r\n$1\r\nb\r\n",
            ),
            (&[b"XLEN", b"big"], b":300\r\n"),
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

/// Send `parts` and return its reply, a bulk string.
async fn bulk_reply(c: &mut Client, parts: &[&[u8]]) -> Vec<u8> {
    c.raw_write(&request(parts)).await;
    let mut reply = c.read_until(b"\r\n").await;
    assert_eq!(reply[0], b'$', "{:?}", reply.escape_ascii().to_string());
    reply.extend(c.read_until(b"\r\n").await);
    reply
}

#[tokio::test]
async fn stream_commands_take_fields_and_values_of_any_bytes() {
    let mut c = Client::connect(common::start_server(None)).await;
    load_small(&mut c).await;
    check(
        &mut c,
        &[
            (
                &[b"XREVRANGE", b"small", b"+", b"-", b"COUNT", b"2"],
                b"*2\r\n*2\r\n$3\r\n1-3\r\n*4\r\n$2\r\n\x80a\r\n$1\r\n\xfe\r\n$1\r\n\xff\r\n$2\r\n12\r\n*2\r\n$3\r\n1-2\r\n*2\r\n$1\r\nf\r\n$1\r\n\xff\r\n",
            ),
            (
                &[b"XREAD", b"STREAMS", b"small", b"1-2"],
                b"*1\r\n*2\r\n$5\r\nsmall\r\n*1\r\n*2\r\n$3\r\n1-3\r\n*4\r\n$2\r\n\x80a\r\n$1\r\n\xfe\r\n$1\r\n\xff\r\n$2\r\n12\r\n",
            ),
            // `MAXSIZE` counts the bytes of the fields and values.
            (
                &[b"XREAD", b"MAXSIZE", b"10", b"STREAMS", b"small", b"0"],
                b"*1\r\n*2\r\n$5\r\nsmall\r\n*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\n\xff\r\n$1\r\nv\r\n",
            ),
            // Options and IDs are read as C strings, so bytes after a NUL
            // do not count, whatever they are.
            (
                &[
                    b"XADD", b"s", b"MAXLEN\x00\xff", b"=\x00\xff", b"1", b"9-1\x00\xff", b"\xfe",
                    b"\xfe",
                ],
                b"$3\r\n9-1\r\n",
            ),
            (
                &[b"XADD", b"s", b"\xff", b"f", b"v"],
                b"-ERR Invalid stream ID specified as stream command argument\r\n",
            ),
            (
                &[b"XADD", b"s", b"MINID", b"\xff", b"*", b"f", b"v"],
                b"-ERR Invalid stream ID specified as stream command argument\r\n",
            ),
            (
                &[b"XADD", b"s", b"MAXLEN", b"\xff", b"*", b"f", b"v"],
                b"-ERR value is not an integer or out of range\r\n",
            ),
            (
                &[b"XTRIM", b"s", b"MAXLEN", b"\xff"],
                b"-ERR value is not an integer or out of range\r\n",
            ),
            (&[b"XTRIM", b"s", b"\xff", b"1"], b"-ERR syntax error\r\n"),
            (
                &[b"XADD", b"s", b"IDMP", b"\xffp", b"\xfei", b"20-1", b"f", b"v"],
                b"-ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs\r\n",
            ),
        ],
    )
    .await;
    // A producer and an IID of any bytes deduplicate, as do the fields and
    // values `IDMPAUTO` derives its IID from.
    let first = bulk_reply(
        &mut c,
        &[b"XADD", b"s", b"IDMP", b"\xffp", b"\xfei", b"*", b"f", b"v"],
    )
    .await;
    let again = bulk_reply(
        &mut c,
        &[b"XADD", b"s", b"IDMP", b"\xffp", b"\xfei", b"*", b"g", b"w"],
    )
    .await;
    assert_eq!(first, again);
    let first = bulk_reply(
        &mut c,
        &[b"XADD", b"s", b"IDMPAUTO", b"\xffq", b"*", b"\xff", b"\xff"],
    )
    .await;
    let again = bulk_reply(
        &mut c,
        &[b"XADD", b"s", b"IDMPAUTO", b"\xffq", b"*", b"\xff", b"\xff"],
    )
    .await;
    assert_eq!(first, again);
    // `*` and a NUL is `*`, however long.
    let star = [&b"*\0"[..], &[0xff; 200]].concat();
    bulk_reply(&mut c, &[b"XADD", b"s", &star, b"f", b"v"]).await;
    check(&mut c, &[(&[b"XLEN", b"s"], b":4\r\n")]).await;
}

#[tokio::test]
async fn a_blocked_xread_is_served_the_bytes_added() {
    let port = common::start_server(None);
    let mut blocked = Client::connect(port).await;
    let mut writer = Client::connect(port).await;
    let id = blocked.id().await;
    blocked
        .raw_write(&request(&[
            b"XREAD", b"BLOCK", b"0", b"STREAMS", b"s", b"$",
        ]))
        .await;
    writer.wait_until_blocked(id).await;
    check(
        &mut writer,
        &[(
            &[b"XADD", b"s", b"1-1", b"\xff\x00", b"\x80"],
            b"$3\r\n1-1\r\n",
        )],
    )
    .await;
    blocked
        .expect_raw(b"*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$2\r\n\xff\x00\r\n$1\r\n\x80\r\n")
        .await;
}

#[tokio::test]
async fn an_rdb_reload_keeps_field_and_value_bytes() {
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
    "/tests/fixtures/redis-8.12-binary-stream-fields.rdb"
));

#[tokio::test]
async fn an_rdb_file_from_redis_keeps_field_and_value_bytes() {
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
async fn an_aof_replay_keeps_field_and_value_bytes() {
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
async fn a_replica_gets_field_and_value_bytes() {
    let leader_port = common::start_server_with(None, |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut leader = Client::connect(leader_port).await;
    // The small streams reach the replica in its snapshot, the large one
    // in the stream after it.
    load_small(&mut leader).await;
    let replica_port = common::start_server_with(Some(leader_port), |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut replica = Client::connect(replica_port).await;
    for attempt in 0.. {
        assert!(attempt < 250, "the replica never synced");
        if replica.call(&["EXISTS", "trimmed"]).await == common::int(1) {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    load_big(&mut leader).await;
    for attempt in 0.. {
        assert!(attempt < 250, "the writes never reached the replica");
        if replica.call(&["XLEN", "big"]).await == common::int(300) {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    check_dataset(&mut replica).await;
}
