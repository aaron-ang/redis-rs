//! Errors for a command with the wrong number of arguments, or one that
//! does not exist, worded as Redis words them.

mod common;

use common::{array, bulk, err, int, ok, simple, Client, Value};

fn arity(name: &str) -> Value {
    err(&format!(
        "ERR wrong number of arguments for '{name}' command"
    ))
}

fn exec_abort() -> Value {
    err("EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command")
}

#[tokio::test]
async fn arity_errors_name_the_command() {
    let mut c = Client::connect(common::start_server(None)).await;
    // The name is lowercase, however it was sent.
    for (command, name) in [
        (&["xAdd", "s"][..], "xadd"),
        (&["GET"], "get"),
        (&["GET", "a", "b"], "get"),
        (&["BLPOP", "a"], "blpop"),
        (&["LPOP", "a", "1", "2"], "lpop"),
        (&["PING", "a", "b"], "ping"),
        (&["MULTI", "x"], "multi"),
        (&["XADD", "s", "0-0", "f", "v", "x"], "xadd"),
        (&["CONFIG"], "config"),
        (&["EXISTS"], "exists"),
        (&["XLEN"], "xlen"),
        (&["XLEN", "a", "b"], "xlen"),
    ] {
        assert_eq!(c.call(command).await, arity(name), "{command:?}");
    }
    c.finish().await;
}

#[tokio::test]
async fn arity_errors_name_the_subcommand() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["config", "GET"]).await, arity("config|get"));
    assert_eq!(c.call(&["ACL", "whoami", "x"]).await, arity("acl|whoami"));
    assert_eq!(c.call(&["ACL", "GETUSER"]).await, arity("acl|getuser"));
    assert_eq!(
        c.call(&["CONFIG", "foo", "bar"]).await,
        err("ERR unknown subcommand 'foo'. Try CONFIG HELP.")
    );
    assert_eq!(
        c.call(&["acl", "foo"]).await,
        err("ERR unknown subcommand 'foo'. Try ACL HELP.")
    );
    // A Redis subcommand not implemented here is checked, then refused.
    assert_eq!(c.call(&["CONFIG", "set", "a"]).await, arity("config|set"));
    assert_eq!(
        c.call(&["CONFIG", "set", "a", "b"]).await,
        err("ERR Unsupported CONFIG subcommand: SET")
    );
    assert_eq!(
        c.call(&["CONFIG", "RESETSTAT"]).await,
        err("ERR Unsupported CONFIG subcommand: RESETSTAT")
    );
    c.finish().await;
}

#[tokio::test]
async fn unknown_command_quotes_args_only_when_there_are_some() {
    let mut c = Client::connect(common::start_server(None)).await;
    c.send(&["foo"]).await;
    c.expect_raw("-ERR unknown command 'foo'\r\n").await;
    // At most 128 bytes of arguments are quoted, and each at most that long.
    let long = "x".repeat(200);
    c.send(&["Foo", "a", &long, "b"]).await;
    let quoted = format!("'a' '{}' ", &long[..124]);
    c.expect_raw(format!(
        "-ERR unknown command 'Foo', with args beginning with: {quoted}\r\n"
    ))
    .await;
    // A cut never splits a character, and line breaks become spaces.
    let wide = format!("{}é", "y".repeat(127));
    c.send(&["foo", &wide]).await;
    c.expect_raw(format!(
        "-ERR unknown command 'foo', with args beginning with: '{}' \r\n",
        &wide[..127]
    ))
    .await;
    let name = format!("a\r\nb{}", "z".repeat(200));
    c.send(&[&name]).await;
    c.expect_raw(format!(
        "-ERR unknown command 'a  b{}'\r\n",
        "z".repeat(124)
    ))
    .await;
    c.finish().await;
}

#[tokio::test]
async fn rejected_commands_abort_the_transaction() {
    let mut c = Client::connect(common::start_server(None)).await;
    for (bad, reply) in [
        (&["GET"][..], arity("get")),
        (
            &["NOSUCH", "a"],
            err("ERR unknown command 'NOSUCH', with args beginning with: 'a' "),
        ),
    ] {
        assert_eq!(c.call(&["MULTI"]).await, ok());
        assert_eq!(c.call(&["SET", "k", "v"]).await, simple("QUEUED"));
        assert_eq!(c.call(bad).await, reply);
        assert_eq!(
            c.call(&["EXEC"]).await,
            err("EXECABORT Transaction discarded because of previous errors.")
        );
    }
    // Nothing queued ran.
    assert_eq!(c.call(&["GET", "k"]).await, Value::Null);
    c.finish().await;
}

#[tokio::test]
async fn malformed_exec_discards_the_transaction() {
    let mut c = Client::connect(common::start_server(None)).await;
    let abort = exec_abort();
    assert_eq!(c.call(&["EXEC", "x"]).await, abort);
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(c.call(&["SET", "k", "v"]).await, simple("QUEUED"));
    assert_eq!(c.call(&["EXEC", "x"]).await, abort);
    // The transaction is gone, and its command did not run.
    assert_eq!(c.call(&["EXEC"]).await, err("ERR EXEC without MULTI"));
    assert_eq!(c.call(&["GET", "k"]).await, Value::Null);
    assert_eq!(c.call(&["PING"]).await, simple("PONG"));
    c.finish().await;
}

#[tokio::test]
async fn malformed_exec_keeps_a_subscription() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["SUBSCRIBE", "ch"]).await,
        array(vec![bulk("subscribe"), bulk("ch"), int(1)])
    );
    assert_eq!(c.call(&["EXEC", "x"]).await, exec_abort());
    let mut publisher = Client::connect(port).await;
    assert_eq!(publisher.call(&["PUBLISH", "ch", "hi"]).await, int(1));
    assert_eq!(
        c.reply().await,
        array(vec![bulk("message"), bulk("ch"), bulk("hi")])
    );
    publisher.finish().await;
    // Still subscribed, so PING replies in the subscribed form.
    assert_eq!(c.call(&["PING"]).await, array(vec![bulk("pong"), bulk("")]));
}

#[tokio::test]
async fn malformed_exec_empties_the_queue() {
    // Two rounds of queued commands together pass the query buffer limit,
    // so the second round is refused unless the first was let go.
    let port = common::start_server_with_input_limits(redis_rs::InputLimits {
        max_bulk_len: 4 * 1024 * 1024,
        query_buffer: 1024 * 1024,
    });
    let value = "x".repeat(400 * 1024);
    let mut c = Client::connect(port).await;
    for _ in 0..2 {
        assert_eq!(c.call(&["MULTI"]).await, ok());
        for _ in 0..2 {
            assert_eq!(c.call(&["SET", "k", &value]).await, simple("QUEUED"));
        }
        assert_eq!(c.call(&["EXEC", "x"]).await, exec_abort());
    }
    c.finish().await;
}
