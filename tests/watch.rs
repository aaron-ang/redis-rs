mod common;

use common::{array, bulk, err, int, ok, simple, Client, Value};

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
