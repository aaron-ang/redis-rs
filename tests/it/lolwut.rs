//! `LOLWUT`, which replies Redis' computer art as one bulk string.

use crate::common;

use common::{bulk, err, Client, Value};

#[tokio::test]
async fn lolwut_replies_the_art_of_the_version_asked_for() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    client.send(&["LOLWUT", "VERSION", "7"]).await;
    client.expect_raw("$18\r\nRedis ver. 8.12.0\n\r\n").await;
    assert_eq!(
        client.call(&["LOLWUT", "VERSION", "five"]).await,
        err("ERR value is not an integer or out of range")
    );
    for (args, ending) in [
        (
            &["LOLWUT"][..],
            "for the original Italian output. Redis ver. 8.12.0\n",
        ),
        (
            &["LOLWUT", "VERSION", "5", "20"][..],
            "1968. Redis ver. 8.12.0\n",
        ),
        (
            &["LOLWUT", "VERSION", "6", "20", "5"][..],
            "hikikomori. Redis ver. 8.12.0\n",
        ),
    ] {
        let Value::Bulk(art) = client.call(args).await else {
            panic!("{args:?} did not reply with a bulk string");
        };
        assert!(art.ends_with(ending), "{art}");
    }
    assert_eq!(client.call(&["ECHO", "x"]).await, bulk("x"));
    client.finish().await;
}
