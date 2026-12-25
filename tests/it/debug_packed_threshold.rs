//! `DEBUG QUICKLIST-PACKED-THRESHOLD`, on its own: the threshold is
//! process-wide, as in Redis, so it would change other tests' lists. The
//! expected nodes are what Redis 8.12 reported for the same commands.

use crate::common;

use common::{ok, Client, Value};
use redis_rs::ProtectedAction;

/// The quicklist fields of `DEBUG OBJECT key`.
async fn quicklist(c: &mut Client, key: &str) -> String {
    let Value::String(reply) = c.call(&["debug", "object", key]).await else {
        panic!("DEBUG OBJECT replies with a status");
    };
    reply[reply.find("ql_nodes").unwrap()..].to_owned()
}

#[tokio::test]
async fn elements_from_the_threshold_get_plain_nodes() {
    let port = common::start_server_with(None, |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["debug", "quicklist-packed-threshold", "100"])
            .await,
        ok()
    );
    let element = "a".repeat(99);
    let mut rpush = vec!["rpush", "q"];
    rpush.extend([element.as_str(); 100]);
    c.call(&rpush).await;
    c.call(&["rpush", "q", &"y".repeat(150), "z"]).await;
    c.call(&["rpush", "q", &"w".repeat(100)]).await;
    let packed_threshold_set = quicklist(&mut c, "q").await;
    // 0 restores the default.
    assert_eq!(
        c.call(&["debug", "quicklist-packed-threshold", "0"]).await,
        ok()
    );
    c.call(&["rpush", "q", &"v".repeat(150)]).await;
    assert_eq!(
        packed_threshold_set,
        "ql_nodes:5 ql_avg_node:20.60 ql_listpack_max:-2 ql_compressed:0 ql_uncompressed_size:10474"
    );
    assert_eq!(
        quicklist(&mut c, "q").await,
        "ql_nodes:6 ql_avg_node:17.33 ql_listpack_max:-2 ql_compressed:0 ql_uncompressed_size:10635"
    );
}
