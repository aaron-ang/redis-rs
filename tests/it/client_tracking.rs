//! Client-side caching: `CLIENT TRACKING` and the invalidation messages
//! it sends, as pushes in RESP3 or on `__redis__:invalidate` to a RESP2
//! subscriber it redirects to. Messages are checked byte for byte, as
//! Redis 8.12 sends them.

use crate::common;

use std::{fmt::Write, rc::Rc, time::Duration};

use common::Client;
use redis_rs::{AofWriter, AppendFsync, ProtectedAction};
use tempfile::tempdir;

/// A client that has switched to RESP3.
async fn resp3(port: u16) -> Client {
    let mut c = Client::connect(port).await;
    c.send(&["HELLO", "3"]).await;
    c.read_until(b"modules\r\n*0\r\n").await;
    c
}

/// Send `parts` and check the reply is `expected`, byte for byte.
async fn check(c: &mut Client, parts: &[&str], expected: &str) {
    c.send(parts).await;
    c.expect_raw(expected).await;
}

/// The keys of an invalidation message, as an array of bulk strings.
fn keys(keys: &[&str]) -> String {
    let mut out = format!("*{}\r\n", keys.len());
    for key in keys {
        write!(out, "${}\r\n{key}\r\n", key.len()).unwrap();
    }
    out
}

/// The push that invalidates `keys`.
fn push(k: &[&str]) -> String {
    format!(">2\r\n$10\r\ninvalidate\r\n{}", keys(k))
}

/// The message a RESP2 subscriber gets on `__redis__:invalidate`.
fn message(k: &[&str]) -> String {
    format!(
        "*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n{}",
        keys(k)
    )
}

/// The `INFO` section `section`.
async fn info(c: &mut Client, section: &str) -> String {
    c.send(&["INFO", section]).await;
    String::from_utf8(c.read_until(b"\r\n\r\n").await).unwrap()
}

/// Turn tracking on for `t`, redirected to client `id`.
async fn redirect(t: &mut Client, id: i64) {
    let id = id.to_string();
    check(t, &["CLIENT", "TRACKING", "on", "REDIRECT", &id], "+OK\r\n").await;
}

const FLUSHED: &str = ">2\r\n$10\r\ninvalidate\r\n_\r\n";

#[tokio::test]
async fn a_read_key_is_invalidated_once_when_another_client_writes_it() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    let mut w = Client::connect(port).await;
    check(&mut c, &["CLIENT", "TRACKING", "on"], "+OK\r\n").await;
    // A key read while missing is tracked too.
    check(&mut c, &["GET", "k"], "_\r\n").await;
    check(&mut w, &["SET", "k", "v"], "+OK\r\n").await;
    c.expect_raw(push(&["k"])).await;
    // Once invalidated, it is no longer tracked until read again.
    check(&mut w, &["SET", "k", "v2"], "+OK\r\n").await;
    check(&mut c, &["PING"], "+PONG\r\n").await;
    check(&mut c, &["GET", "k"], "$2\r\nv2\r\n").await;
    // A write that changes nothing invalidates nothing.
    check(&mut w, &["SET", "k", "x", "NX"], "$-1\r\n").await;
    check(&mut w, &["DEL", "missing"], ":0\r\n").await;
    check(&mut c, &["PING"], "+PONG\r\n").await;
    check(&mut w, &["DEL", "k"], ":1\r\n").await;
    c.expect_raw(push(&["k"])).await;
    c.finish().await;
}

#[tokio::test]
async fn reads_of_any_kind_track_their_keys() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    let mut w = Client::connect(port).await;
    check(&mut w, &["LPUSH", "l", "x"], ":1\r\n").await;
    check(&mut c, &["CLIENT", "TRACKING", "on"], "+OK\r\n").await;
    check(&mut c, &["EXISTS", "e"], ":0\r\n").await;
    check(&mut c, &["TYPE", "t"], "+none\r\n").await;
    check(&mut c, &["MGET", "m1", "m2"], "*2\r\n_\r\n_\r\n").await;
    // A read that fails is still a read.
    check(
        &mut c,
        &["GET", "l"],
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    )
    .await;
    check(
        &mut w,
        &["MSET", "e", "1", "t", "1", "m1", "1", "m2", "1", "l", "1"],
        "+OK\r\n",
    )
    .await;
    c.expect_raw(
        [
            push(&["e"]),
            push(&["t"]),
            push(&["m1"]),
            push(&["m2"]),
            push(&["l"]),
        ]
        .concat(),
    )
    .await;
    c.finish().await;
}

#[tokio::test]
async fn its_own_write_is_invalidated_after_the_reply() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    check(&mut c, &["CLIENT", "TRACKING", "on"], "+OK\r\n").await;
    check(&mut c, &["GET", "k"], "_\r\n").await;
    c.send_many(&[&["SET", "k", "v"], &["PING"]]).await;
    c.expect_raw(format!("+OK\r\n{}+PONG\r\n", push(&["k"])))
        .await;
    // In a transaction, after the `EXEC` reply.
    check(&mut c, &["GET", "k"], "$1\r\nv\r\n").await;
    c.send_many(&[&["MULTI"], &["SET", "k", "w"], &["EXEC"], &["PING"]])
        .await;
    c.expect_raw(format!(
        "+OK\r\n+QUEUED\r\n*1\r\n+OK\r\n{}+PONG\r\n",
        push(&["k"])
    ))
    .await;
    c.finish().await;
}

#[tokio::test]
async fn noloop_skips_its_own_writes() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    let mut w = Client::connect(port).await;
    check(&mut c, &["CLIENT", "TRACKING", "on", "NOLOOP"], "+OK\r\n").await;
    check(&mut c, &["GET", "k"], "_\r\n").await;
    check(&mut c, &["SET", "k", "v"], "+OK\r\n").await;
    check(&mut c, &["PING"], "+PONG\r\n").await;
    check(&mut c, &["GET", "k"], "$1\r\nv\r\n").await;
    check(&mut w, &["SET", "k", "w"], "+OK\r\n").await;
    c.expect_raw(push(&["k"])).await;
    c.finish().await;
}

#[tokio::test]
async fn a_flush_invalidates_everything_before_its_own_reply() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    let mut other = resp3(port).await;
    check(&mut c, &["CLIENT", "TRACKING", "on"], "+OK\r\n").await;
    check(
        &mut other,
        &["CLIENT", "TRACKING", "on", "BCAST"],
        "+OK\r\n",
    )
    .await;
    check(&mut c, &["FLUSHALL"], &format!("{FLUSHED}+OK\r\n")).await;
    other.expect_raw(FLUSHED).await;
    // Even a database with nothing in it.
    check(&mut c, &["SELECT", "5"], "+OK\r\n").await;
    check(&mut c, &["FLUSHDB"], &format!("{FLUSHED}+OK\r\n")).await;
    other.expect_raw(FLUSHED).await;
    c.finish().await;
    other.finish().await;
}

#[tokio::test]
async fn debug_loadaof_invalidates_everything_once() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_owned();
    let port = common::start_server_with(None, move |config| {
        let (aof, _) =
            AofWriter::setup(&path, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof.set(Some(Rc::new(aof)));
        config.dir = path;
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = resp3(port).await;
    check(&mut c, &["CLIENT", "TRACKING", "on"], "+OK\r\n").await;
    check(&mut c, &["SET", "k", "1"], "+OK\r\n").await;
    check(
        &mut c,
        &["BGREWRITEAOF"],
        "+Background append only file rewriting started\r\n",
    )
    .await;
    let mut rewritten = false;
    for _ in 0..100 {
        let info = info(&mut c, "persistence").await;
        if info.contains("aof_rewrites:1") && info.contains("aof_rewrite_in_progress:0") {
            rewritten = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(rewritten, "the AOF rewrite did not finish");
    // The flush before it loads, but not the base it loads too.
    check(&mut c, &["DEBUG", "LOADAOF"], &format!("{FLUSHED}+OK\r\n")).await;
    check(&mut c, &["PING"], "+PONG\r\n").await;
    c.finish().await;
}

#[tokio::test]
async fn a_key_that_expires_is_invalidated() {
    let port = common::start_server_without_active_expiry(None);
    let mut c = resp3(port).await;
    let mut n = resp3(port).await;
    check(&mut c, &["CLIENT", "TRACKING", "on"], "+OK\r\n").await;
    check(&mut n, &["CLIENT", "TRACKING", "on", "NOLOOP"], "+OK\r\n").await;
    check(&mut c, &["SET", "k", "v", "PX", "30"], "+OK\r\n").await;
    check(&mut c, &["GET", "k"], "$1\r\nv\r\n").await;
    check(&mut n, &["SET", "j", "v", "PX", "30"], "+OK\r\n").await;
    check(&mut n, &["GET", "j"], "$1\r\nv\r\n").await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    // Found expired by its own read: invalidated before the reply.
    check(&mut c, &["GET", "k"], &format!("{}_\r\n", push(&["k"]))).await;
    // Unless it skips its own changes.
    check(&mut n, &["GET", "j"], "_\r\n").await;
    c.finish().await;
    n.finish().await;
}

#[tokio::test]
async fn optin_tracks_only_after_caching_yes_and_optout_skips_after_caching_no() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    let mut w = Client::connect(port).await;
    check(&mut c, &["CLIENT", "TRACKING", "on", "OPTIN"], "+OK\r\n").await;
    check(&mut c, &["GET", "a"], "_\r\n").await;
    check(&mut c, &["CLIENT", "CACHING", "YES"], "+OK\r\n").await;
    check(&mut c, &["GET", "b"], "_\r\n").await;
    // Only for the command after it.
    check(&mut c, &["GET", "c"], "_\r\n").await;
    check(&mut w, &["MSET", "a", "1", "b", "1", "c", "1"], "+OK\r\n").await;
    c.expect_raw(push(&["b"])).await;
    check(&mut c, &["CLIENT", "TRACKING", "off"], "+OK\r\n").await;
    check(&mut c, &["CLIENT", "TRACKING", "on", "OPTOUT"], "+OK\r\n").await;
    check(&mut c, &["CLIENT", "CACHING", "NO"], "+OK\r\n").await;
    check(&mut c, &["GET", "a"], "$1\r\n1\r\n").await;
    check(&mut c, &["GET", "b"], "$1\r\n1\r\n").await;
    check(&mut w, &["MSET", "a", "2", "b", "2"], "+OK\r\n").await;
    c.expect_raw(push(&["b"])).await;
    c.finish().await;
}

#[tokio::test]
async fn bcast_sends_a_batch_of_keys_for_each_prefix() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    let mut w = Client::connect(port).await;
    check(
        &mut c,
        &[
            "CLIENT", "TRACKING", "on", "BCAST", "PREFIX", "b", "PREFIX", "a",
        ],
        "+OK\r\n",
    )
    .await;
    check(
        &mut w,
        &["MSET", "b2", "1", "a2", "1", "c", "1", "a1", "1"],
        "+OK\r\n",
    )
    .await;
    c.expect_raw([push(&["a1", "a2"]), push(&["b2"])].concat())
        .await;
    // Its own writes, after every reply of the batch.
    c.send_many(&[&["SET", "a3", "1"], &["PING"]]).await;
    c.expect_raw(format!("+OK\r\n+PONG\r\n{}", push(&["a3"])))
        .await;
    check(&mut c, &["CLIENT", "TRACKING", "off"], "+OK\r\n").await;
    // Without a prefix, every key; with NOLOOP, not its own.
    check(
        &mut c,
        &["CLIENT", "TRACKING", "on", "BCAST", "NOLOOP"],
        "+OK\r\n",
    )
    .await;
    check(&mut c, &["SET", "x", "1"], "+OK\r\n").await;
    check(&mut c, &["PING"], "+PONG\r\n").await;
    check(&mut w, &["SET", "y", "1"], "+OK\r\n").await;
    c.expect_raw(push(&["y"])).await;
    c.finish().await;
}

#[tokio::test]
async fn redirect_sends_to_another_client() {
    let port = common::start_server(None);
    let mut t = Client::connect(port).await;
    let mut sub = Client::connect(port).await;
    let mut r3 = resp3(port).await;
    let mut quiet = Client::connect(port).await;
    let mut w = Client::connect(port).await;
    let sub_id = sub.id().await;
    let r3_id = r3.id().await;
    let quiet_id = quiet.id().await;
    check(
        &mut sub,
        &["SUBSCRIBE", "x"],
        "*3\r\n$9\r\nsubscribe\r\n$1\r\nx\r\n:1\r\n",
    )
    .await;
    // A RESP2 subscriber gets a message on `__redis__:invalidate`.
    redirect(&mut t, sub_id).await;
    check(&mut t, &["CLIENT", "GETREDIR"], &format!(":{sub_id}\r\n")).await;
    check(&mut t, &["GET", "k"], "$-1\r\n").await;
    check(&mut w, &["SET", "k", "1"], "+OK\r\n").await;
    sub.expect_raw(message(&["k"])).await;
    // A flush sends the tracking client's null.
    check(&mut w, &["FLUSHALL"], "+OK\r\n").await;
    sub.expect_raw("*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n$-1\r\n")
        .await;
    // A RESP3 client gets a push, subscribed or not.
    redirect(&mut t, r3_id).await;
    check(&mut t, &["GET", "k"], "$-1\r\n").await;
    check(&mut w, &["SET", "k", "2"], "+OK\r\n").await;
    r3.expect_raw(push(&["k"])).await;
    // A RESP2 client that is not subscribed gets nothing.
    redirect(&mut t, quiet_id).await;
    check(&mut t, &["GET", "k"], "$1\r\n2\r\n").await;
    check(&mut w, &["SET", "k", "3"], "+OK\r\n").await;
    check(&mut quiet, &["PING"], "+PONG\r\n").await;
    t.finish().await;
    r3.finish().await;
    quiet.finish().await;
}

#[tokio::test]
async fn a_redirect_to_a_client_gone_is_reported_broken() {
    let port = common::start_server(None);
    let mut t = resp3(port).await;
    let mut gone = Client::connect(port).await;
    let mut w = Client::connect(port).await;
    let id = gone.id().await;
    let redirect = id.to_string();
    check(
        &mut t,
        &["CLIENT", "TRACKING", "on", "REDIRECT", &redirect],
        "+OK\r\n",
    )
    .await;
    check(&mut t, &["GET", "k"], "_\r\n").await;
    drop(gone);
    // Until the server has seen it close.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let common::Value::Bulk(list) = w.call(&["CLIENT", "LIST", "ID", &redirect]).await else {
            panic!("CLIENT LIST did not reply with a bulk string");
        };
        if list.is_empty() {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{list}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    check(&mut w, &["SET", "k", "1"], "+OK\r\n").await;
    t.expect_raw(format!(">2\r\n$21\r\ntracking-redir-broken\r\n:{id}\r\n"))
        .await;
    check(
        &mut t,
        &["CLIENT", "TRACKINGINFO"],
        &format!(
            "%3\r\n$5\r\nflags\r\n~2\r\n$2\r\non\r\n$15\r\nbroken_redirect\r\n$8\r\nredirect\r\n\
             :{id}\r\n$8\r\nprefixes\r\n*0\r\n"
        ),
    )
    .await;
    w.send(&["CLIENT", "LIST", "ID", &t.id().await.to_string()])
        .await;
    let list = w.read_until(b"\n\r\n").await;
    let list = String::from_utf8(list).unwrap();
    assert!(list.contains(" flags=tR "), "{list}");
    t.finish().await;
}

#[tokio::test]
async fn a_resp2_client_without_redirect_is_sent_nothing_until_resp3() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut w = Client::connect(port).await;
    check(&mut c, &["CLIENT", "TRACKING", "on"], "+OK\r\n").await;
    check(&mut c, &["GET", "k"], "$-1\r\n").await;
    check(&mut w, &["SET", "k", "1"], "+OK\r\n").await;
    check(&mut c, &["PING"], "+PONG\r\n").await;
    c.send(&["HELLO", "3"]).await;
    c.read_until(b"modules\r\n*0\r\n").await;
    check(&mut c, &["GET", "k"], "$1\r\n1\r\n").await;
    check(&mut w, &["SET", "k", "2"], "+OK\r\n").await;
    c.expect_raw(push(&["k"])).await;
    c.finish().await;
}

#[tokio::test]
async fn the_table_is_held_to_tracking_table_max_keys() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    check(
        &mut c,
        &["CONFIG", "GET", "tracking-table-max-keys"],
        "%1\r\n$23\r\ntracking-table-max-keys\r\n$7\r\n1000000\r\n",
    )
    .await;
    check(
        &mut c,
        &["CONFIG", "SET", "tracking-table-max-keys", "-1"],
        "-ERR CONFIG SET failed (possibly related to argument 'tracking-table-max-keys') - \
         argument must be between 0 and 9223372036854775807 inclusive\r\n",
    )
    .await;
    check(
        &mut c,
        &["CONFIG", "SET", "tracking-table-max-keys", "2"],
        "+OK\r\n",
    )
    .await;
    check(&mut c, &["CLIENT", "TRACKING", "on"], "+OK\r\n").await;
    check(&mut c, &["GET", "k1"], "_\r\n").await;
    check(&mut c, &["GET", "k2"], "_\r\n").await;
    check(&mut c, &["GET", "k3"], "_\r\n").await;
    // One key is invalidated to make room, after the reply.
    let evicted = c.read_until(b"\r\n$2\r\n").await;
    assert_eq!(evicted, b">2\r\n$10\r\ninvalidate\r\n*1\r\n$2\r\n");
    let key = String::from_utf8(c.read_exact(4).await).unwrap();
    assert!(
        ["k1\r\n", "k2\r\n", "k3\r\n"].contains(&key.as_str()),
        "{key}"
    );
    c.send(&["INFO", "stats"]).await;
    let info = String::from_utf8(c.read_until(b"\r\n\r\n").await).unwrap();
    assert!(info.contains("\r\ntracking_total_keys:2\r\n"), "{info}");
    c.finish().await;
}

#[tokio::test]
async fn info_counts_tracking_clients_keys_and_prefixes() {
    let port = common::start_server(None);
    let mut a = Client::connect(port).await;
    let mut b = Client::connect(port).await;
    let mut w = Client::connect(port).await;
    check(&mut a, &["CLIENT", "TRACKING", "on"], "+OK\r\n").await;
    check(&mut b, &["CLIENT", "TRACKING", "on"], "+OK\r\n").await;
    check(&mut a, &["MGET", "x", "y"], "*2\r\n$-1\r\n$-1\r\n").await;
    check(&mut b, &["GET", "x"], "$-1\r\n").await;
    let clients = info(&mut w, "clients").await;
    assert!(
        clients.contains("\r\nblocked_clients:0\r\ntracking_clients:2\r\npubsub_clients:0\r\n"),
        "{clients}"
    );
    let stats = info(&mut w, "stats").await;
    assert!(
        stats.contains(
            "\r\ntracking_total_keys:2\r\ntracking_total_items:3\r\ntracking_total_prefixes:0\r\n"
        ),
        "{stats}"
    );
    check(&mut b, &["CLIENT", "TRACKING", "off"], "+OK\r\n").await;
    check(
        &mut b,
        &[
            "CLIENT", "TRACKING", "on", "BCAST", "PREFIX", "p", "PREFIX", "q",
        ],
        "+OK\r\n",
    )
    .await;
    check(&mut a, &["CLIENT", "TRACKING", "off"], "+OK\r\n").await;
    let clients = info(&mut w, "clients").await;
    assert!(clients.contains("\r\ntracking_clients:1\r\n"), "{clients}");
    let stats = info(&mut w, "stats").await;
    assert!(
        stats.contains("\r\ntracking_total_prefixes:2\r\n"),
        "{stats}"
    );
}

/// Poll until `INFO`'s `section` holds the line `line`.
async fn wait_for_info(c: &mut Client, section: &str, line: &str) {
    for _ in 0..250 {
        if info(c, section).await.lines().any(|l| l == line) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("INFO {section} never had {line}");
}

/// On a writable replica, the leader's push to a tracked list invalidates
/// it once, as in Redis: the pop the replica then makes for its client's
/// `BLPOP` finds the key no longer tracked.
#[tokio::test]
async fn a_replicas_pop_for_its_leaders_push_invalidates_once() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut blocked = Client::connect(replica_port).await;
    let mut c = resp3(replica_port).await;
    wait_for_info(&mut c, "replication", "master_link_status:up").await;
    check(
        &mut c,
        &["CONFIG", "SET", "replica-read-only", "no"],
        "+OK\r\n",
    )
    .await;
    check(&mut c, &["CLIENT", "TRACKING", "on"], "+OK\r\n").await;
    check(&mut c, &["LRANGE", "q", "0", "-1"], "*0\r\n").await;
    blocked.send(&["BLPOP", "q", "5"]).await;
    wait_for_info(&mut c, "clients", "blocked_clients:1").await;
    check(&mut leader, &["RPUSH", "q", "a", "b"], ":2\r\n").await;
    blocked.expect_raw("*2\r\n$1\r\nq\r\n$1\r\na\r\n").await;
    c.expect_raw(push(&["q"])).await;
    check(&mut c, &["LRANGE", "q", "0", "-1"], "*1\r\n$1\r\nb\r\n").await;
    blocked.finish().await;
    c.finish().await;
    leader.finish().await;
}
