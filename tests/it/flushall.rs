use crate::common;

use common::{err, int, ok, Client, Value};

/// Fill the keyspace with a list and a sorted set large enough to be freed
/// in the background, plus more keys than the background threshold.
async fn fill(client: &mut Client) {
    let elements: Vec<String> = (0..200).map(|i| i.to_string()).collect();
    let mut rpush = vec!["RPUSH", "list"];
    rpush.extend(elements.iter().map(String::as_str));
    assert_eq!(client.call(&rpush).await, int(200));
    for element in &elements {
        assert_eq!(client.call(&["ZADD", "zset", "1", element]).await, int(1));
        let key = format!("key:{element}");
        assert_eq!(client.call(&["SET", &key, "v"]).await, ok());
    }
    assert_eq!(client.call(&["DBSIZE"]).await, int(202));
}

#[tokio::test]
async fn flushall_async_empties_the_keyspace() {
    let mut client = Client::connect(common::start_server(None)).await;

    fill(&mut client).await;
    assert_eq!(client.call(&["FLUSHALL", "ASYNC"]).await, ok());
    assert_eq!(client.call(&["DBSIZE"]).await, int(0));
    assert_eq!(client.call(&["LLEN", "list"]).await, int(0));
    assert_eq!(client.call(&["GET", "key:0"]).await, Value::Null);

    // The server keeps working after the hand-off.
    assert_eq!(client.call(&["RPUSH", "list", "a"]).await, int(1));
    assert_eq!(client.call(&["DBSIZE"]).await, int(1));
}

#[tokio::test]
async fn flushall_sync_and_default_empty_the_keyspace() {
    let mut client = Client::connect(common::start_server(None)).await;

    for mode in [
        &["FLUSHALL", "sync"][..],
        &["FLUSHALL"][..],
        &["flushall", "Async"][..],
    ] {
        fill(&mut client).await;
        assert_eq!(client.call(mode).await, ok());
        assert_eq!(client.call(&["DBSIZE"]).await, int(0));
    }
}

#[tokio::test]
async fn flushall_rejects_unknown_arguments() {
    let mut client = Client::connect(common::start_server(None)).await;

    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    let syntax = err("ERR syntax error");
    assert_eq!(client.call(&["FLUSHALL", "LATER"]).await, syntax);
    assert_eq!(client.call(&["FLUSHALL", "ASYNC", "SYNC"]).await, syntax);
    // A rejected flush leaves the keyspace alone.
    assert_eq!(client.call(&["DBSIZE"]).await, int(1));
}
