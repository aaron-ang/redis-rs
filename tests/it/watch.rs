use crate::common;

use std::time::Duration;

use common::{array, bulk, err, int, ok, simple, Client, Value};
use tokio::time::sleep;

#[tokio::test]
async fn exec_aborts_when_watched_key_is_modified_by_another_client() {
    let port = common::start_server(None);
    let mut a = Client::connect(port).await;
    let mut b = Client::connect(port).await;

    assert_eq!(a.call(&["SET", "k", "1"]).await, ok());
    a.send_many(&[&["WATCH", "k"], &["MULTI"], &["SET", "k", "from-a"]])
        .await;
    assert_eq!(a.replies(3).await, [ok(), ok(), simple("QUEUED")]);

    // Client B modifies k — should dirty client A's watch.
    assert_eq!(b.call(&["SET", "k", "from-b"]).await, ok());

    assert_eq!(a.call(&["EXEC"]).await, Value::NullArray);
    assert_eq!(a.call(&["GET", "k"]).await, bulk("from-b"));
}

#[tokio::test]
async fn a_subscribed_clients_refused_exec_drops_its_watches() {
    let port = common::start_server(None);
    let mut a = Client::connect(port).await;
    let mut b = Client::connect(port).await;

    assert_eq!(a.call(&["WATCH", "k"]).await, ok());
    let reply = a.call(&["SUBSCRIBE", "ch"]).await;
    assert_eq!(reply, array(vec![bulk("subscribe"), bulk("ch"), int(1)]));
    // As Redis' `execCommandAbort`, which discards the transaction.
    let Value::Error(e) = a.call(&["EXEC"]).await else {
        panic!("EXEC in subscribed mode did not fail");
    };
    assert!(e.starts_with("EXECABORT "), "{e}");
    let reply = a.call(&["UNSUBSCRIBE"]).await;
    assert_eq!(reply, array(vec![bulk("unsubscribe"), bulk("ch"), int(0)]));
    assert_eq!(b.call(&["SET", "k", "from-b"]).await, ok());
    a.send_many(&[&["MULTI"], &["GET", "k"], &["EXEC"]]).await;
    assert_eq!(
        a.replies(3).await,
        [ok(), simple("QUEUED"), array(vec![bulk("from-b")])]
    );
}

#[tokio::test]
async fn exec_commits_when_watched_key_is_unchanged() {
    let port = common::start_server(None);
    let mut a = Client::connect(port).await;

    assert_eq!(a.call(&["SET", "k", "1"]).await, ok());
    a.send_many(&[
        &["WATCH", "k"],
        &["MULTI"],
        &["SET", "k", "committed"],
        &["EXEC"],
    ])
    .await;
    assert_eq!(
        a.replies(4).await,
        [ok(), ok(), simple("QUEUED"), array(vec![ok()])]
    );
    assert_eq!(a.call(&["GET", "k"]).await, bulk("committed"));
}

#[tokio::test]
async fn exec_aborts_when_watched_key_is_modified_by_blpop() {
    let port = common::start_server(None);
    let mut a = Client::connect(port).await;
    let mut b = Client::connect(port).await;

    assert_eq!(a.call(&["RPUSH", "q", "first"]).await, int(1));
    a.send_many(&[&["WATCH", "q"], &["MULTI"], &["RPUSH", "q", "from-a"]])
        .await;
    assert_eq!(a.replies(3).await, [ok(), ok(), simple("QUEUED")]);

    // Client B BLPOPs the list — this mutates q and must fire watchers.
    assert_eq!(
        b.call(&["BLPOP", "q", "0"]).await,
        array(vec![bulk("q"), bulk("first")])
    );

    assert_eq!(a.call(&["EXEC"]).await, Value::NullArray);
}

#[tokio::test]
async fn flushall_aborts_exec_only_for_keys_that_existed() {
    let port = common::start_server(None);
    let mut a = Client::connect(port).await;
    let mut b = Client::connect(port).await;

    a.send_many(&[
        &["SET", "k", "1"],
        &["WATCH", "k"],
        &["MULTI"],
        &["SET", "k", "2"],
    ])
    .await;
    assert_eq!(a.replies(4).await, [ok(), ok(), ok(), simple("QUEUED")]);
    assert_eq!(b.call(&["FLUSHALL", "FOO"]).await, err("ERR syntax error"));
    assert_eq!(b.call(&["FLUSHALL", "SYNC"]).await, ok());
    assert_eq!(a.call(&["EXEC"]).await, Value::NullArray);

    a.send_many(&[&["WATCH", "missing"], &["MULTI"], &["SET", "missing", "1"]])
        .await;
    assert_eq!(a.replies(3).await, [ok(), ok(), simple("QUEUED")]);
    assert_eq!(b.call(&["FLUSHALL"]).await, ok());
    assert_eq!(a.call(&["EXEC"]).await, array(vec![ok()]));
    a.finish().await;
    b.finish().await;
}

/// `SET` with an expiry already past deletes the key, as Redis does, and
/// so touches a watch only when the key existed.
#[tokio::test]
async fn set_with_a_past_expiry_aborts_exec_only_for_keys_that_existed() {
    let port = common::start_server(None);
    let mut a = Client::connect(port).await;
    let mut b = Client::connect(port).await;

    a.send_many(&[&["WATCH", "missing"], &["MULTI"], &["PING"]])
        .await;
    assert_eq!(a.replies(3).await, [ok(), ok(), simple("QUEUED")]);
    assert_eq!(b.call(&["SET", "missing", "v", "PXAT", "1"]).await, ok());
    assert_eq!(a.call(&["EXEC"]).await, array(vec![simple("PONG")]));

    a.send_many(&[&["SET", "k", "1"], &["WATCH", "k"], &["MULTI"], &["PING"]])
        .await;
    assert_eq!(a.replies(4).await, [ok(), ok(), ok(), simple("QUEUED")]);
    assert_eq!(b.call(&["SET", "k", "v", "PXAT", "1"]).await, ok());
    assert_eq!(a.call(&["EXEC"]).await, Value::NullArray);
    assert_eq!(b.call(&["EXISTS", "k", "missing"]).await, int(0));
    a.finish().await;
    b.finish().await;
}

/// Poll `c` with `command` until it replies `want`, so a test does not
/// race the replication stream.
async fn wait_for(c: &mut Client, command: &[&str], want: &Value) {
    for _ in 0..100 {
        if c.call(command).await == *want {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("{command:?} never replied {want:?}");
}

/// As Redis' `watchForKey` flags a key that had already expired, a
/// replica watching such a key does not count the leader's `DEL` of it as
/// a change, but does count the key being set again after it.
#[tokio::test]
async fn a_replica_watching_an_expired_key_ignores_its_cleanup() {
    let leader_port = common::start_server_without_active_expiry(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    for key in ["k", "j"] {
        assert_eq!(leader.call(&["SET", key, "v", "PX", "100"]).await, ok());
    }
    assert_eq!(leader.call(&["SET", "synced", "1"]).await, ok());
    wait_for(&mut replica, &["GET", "synced"], &bulk("1")).await;
    sleep(Duration::from_millis(200)).await;

    // The replica still holds both, hidden, until the leader drops them.
    assert_eq!(replica.call(&["DBSIZE"]).await, int(3));
    assert_eq!(replica.call(&["WATCH", "k"]).await, ok());
    assert_eq!(leader.call(&["GET", "k"]).await, Value::Null);
    wait_for(&mut replica, &["DBSIZE"], &int(2)).await;
    replica.send_many(&[&["MULTI"], &["PING"], &["EXEC"]]).await;
    assert_eq!(
        replica.replies(3).await,
        [ok(), simple("QUEUED"), array(vec![simple("PONG")])]
    );

    // Set again once dropped, the key has changed under the watch.
    assert_eq!(replica.call(&["WATCH", "j"]).await, ok());
    assert_eq!(leader.call(&["GET", "j"]).await, Value::Null);
    assert_eq!(leader.call(&["SET", "j", "again"]).await, ok());
    wait_for(&mut replica, &["GET", "j"], &bulk("again")).await;
    replica.send_many(&[&["MULTI"], &["PING"], &["EXEC"]]).await;
    assert_eq!(
        replica.replies(3).await,
        [ok(), simple("QUEUED"), Value::NullArray]
    );
    leader.finish().await;
    replica.finish().await;
}

/// As Redis' `touchAllWatchedKeysInDb`, an absent watched key that
/// `SWAPDB` replaces with an expired one is flagged as expired, so neither
/// dropping it nor flushing it later counts as a change.
#[tokio::test]
async fn swapping_in_an_expired_key_then_dropping_or_flushing_it_is_no_change() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut admin = Client::connect(port).await;
    assert_eq!(admin.call(&["SELECT", "1"]).await, ok());
    for key in ["k", "j"] {
        assert_eq!(admin.call(&["SET", key, "v", "PX", "100"]).await, ok());
    }
    sleep(Duration::from_millis(200)).await;

    assert_eq!(c.call(&["WATCH", "k"]).await, ok());
    assert_eq!(admin.call(&["SWAPDB", "0", "1"]).await, ok());
    assert_eq!(admin.call(&["SELECT", "0"]).await, ok());
    assert_eq!(admin.call(&["GET", "k"]).await, Value::Null);
    c.send_many(&[&["MULTI"], &["PING"], &["EXEC"]]).await;
    assert_eq!(
        c.replies(3).await,
        [ok(), simple("QUEUED"), array(vec![simple("PONG")])]
    );

    // Swap the expired `j` out of database 0 before watching it there.
    assert_eq!(admin.call(&["SWAPDB", "0", "1"]).await, ok());
    assert_eq!(c.call(&["WATCH", "j"]).await, ok());
    assert_eq!(admin.call(&["SWAPDB", "0", "1"]).await, ok());
    assert_eq!(admin.call(&["FLUSHALL"]).await, ok());
    c.send_many(&[&["MULTI"], &["PING"], &["EXEC"]]).await;
    assert_eq!(
        c.replies(3).await,
        [ok(), simple("QUEUED"), array(vec![simple("PONG")])]
    );
    c.finish().await;
}

/// As Redis' `isWatchedKeyExpired`, `EXEC` aborts if a watched key that
/// was live when watched has expired since, even if nothing dropped it.
#[tokio::test]
async fn exec_aborts_when_a_watched_key_expired_since() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    // Long enough that the key is surely live when watched.
    assert_eq!(c.call(&["SET", "k", "v", "PX", "500"]).await, ok());
    assert_eq!(c.call(&["WATCH", "k"]).await, ok());
    sleep(Duration::from_millis(600)).await;
    c.send_many(&[&["MULTI"], &["PING"], &["EXEC"]]).await;
    assert_eq!(
        c.replies(3).await,
        [ok(), simple("QUEUED"), Value::NullArray]
    );
    c.finish().await;
}

#[tokio::test]
async fn a_paused_leader_watching_an_expired_key_ignores_its_cleanup() {
    let port = common::start_server_without_active_expiry(None);
    let mut c = Client::connect(port).await;
    let mut admin = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "k", "v", "PX", "100"]).await, ok());
    sleep(Duration::from_millis(200)).await;

    // While writes are paused, the expired key is held, not dropped.
    assert_eq!(
        admin.call(&["CLIENT", "PAUSE", "10000", "WRITE"]).await,
        ok()
    );
    assert_eq!(c.call(&["WATCH", "k"]).await, ok());
    assert_eq!(c.call(&["DBSIZE"]).await, int(1));
    assert_eq!(admin.call(&["CLIENT", "UNPAUSE"]).await, ok());

    // Dropping it now is no change to the watched key.
    assert_eq!(admin.call(&["GET", "k"]).await, Value::Null);
    assert_eq!(admin.call(&["DBSIZE"]).await, int(0));
    c.send_many(&[&["MULTI"], &["PING"], &["EXEC"]]).await;
    assert_eq!(
        c.replies(3).await,
        [ok(), simple("QUEUED"), array(vec![simple("PONG")])]
    );
    c.finish().await;
}

#[tokio::test]
async fn deleting_a_key_watched_after_it_expired_is_no_change() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut admin = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "k", "v", "PX", "100"]).await, ok());
    sleep(Duration::from_millis(200)).await;
    assert_eq!(
        admin.call(&["CLIENT", "PAUSE", "10000", "WRITE"]).await,
        ok()
    );
    assert_eq!(c.call(&["WATCH", "k"]).await, ok());
    assert_eq!(admin.call(&["CLIENT", "UNPAUSE"]).await, ok());

    // As Redis, `DEL` drops the expired key first, and then finds nothing.
    assert_eq!(admin.call(&["DEL", "k"]).await, int(0));
    c.send_many(&[&["MULTI"], &["PING"], &["EXEC"]]).await;
    assert_eq!(
        c.replies(3).await,
        [ok(), simple("QUEUED"), array(vec![simple("PONG")])]
    );
    c.finish().await;
}

/// A key named twice, in one `WATCH` or two, is watched once: a change
/// still aborts `EXEC`, and after it nothing is left watched.
#[tokio::test]
async fn a_key_watched_twice_is_watched_once() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut other = Client::connect(port).await;
    assert_eq!(c.call(&["WATCH", "k", "k"]).await, ok());
    assert_eq!(c.call(&["WATCH", "k"]).await, ok());
    assert_eq!(other.call(&["SET", "k", "1"]).await, ok());
    c.send_many(&[&["MULTI"], &["PING"], &["EXEC"]]).await;
    assert_eq!(
        c.replies(3).await,
        [ok(), simple("QUEUED"), Value::NullArray]
    );
    assert_eq!(other.call(&["SET", "k", "2"]).await, ok());
    c.send_many(&[&["MULTI"], &["PING"], &["EXEC"]]).await;
    assert_eq!(
        c.replies(3).await,
        [ok(), simple("QUEUED"), array(vec![simple("PONG")])]
    );
    c.finish().await;
}
