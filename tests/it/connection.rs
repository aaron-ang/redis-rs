//! Connection commands: `CLIENT`, `HELLO`, `RESET` and `QUIT`, with the
//! replies Redis gives.

use crate::common;

use std::time::Duration;

use common::{array, bulk, err, int, ok, simple, Client, Value};
use tokio::time::sleep;

/// A field of a `CLIENT INFO` or `CLIENT LIST` line.
fn field(line: &str, name: &str) -> String {
    line.split_whitespace()
        .find_map(|f| f.strip_prefix(name)?.strip_prefix('='))
        .unwrap_or_else(|| panic!("no {name} in {line}"))
        .to_owned()
}

/// The text of a bulk reply.
fn text(value: Value) -> String {
    match value {
        Value::Bulk(s) => s,
        other => panic!("not a bulk reply: {other:?}"),
    }
}

async fn info(client: &mut Client) -> String {
    text(client.call(&["CLIENT", "INFO"]).await)
}

async fn id(client: &mut Client) -> i64 {
    match client.call(&["CLIENT", "ID"]).await {
        Value::Integer(id) => id,
        other => panic!("not an id: {other:?}"),
    }
}

/// Poll, as `observer`, until the client with `id` shows as blocked.
async fn until_blocked(observer: &mut Client, id: &str) {
    for _ in 0..200 {
        let line = text(observer.call(&["CLIENT", "LIST", "ID", id]).await);
        if field(&line, "flags").contains('b') {
            return;
        }
        sleep(Duration::from_millis(10)).await;
    }
    panic!("client {id} never blocked");
}

/// Check that no reply has arrived within a short wait.
async fn no_reply_yet(client: &mut Client) {
    sleep(Duration::from_millis(200)).await;
    assert!(client.try_read().is_err(), "a reply arrived");
}

#[tokio::test]
async fn ids_names_and_info_lines() {
    let port = common::start_server(None);
    let mut a = Client::connect(port).await;
    let mut b = Client::connect(port).await;
    let (a_id, b_id) = (id(&mut a).await, id(&mut b).await);
    assert!(a_id > 0 && b_id > a_id);

    assert_eq!(a.call(&["CLIENT", "GETNAME"]).await, Value::Null);
    assert_eq!(a.call(&["CLIENT", "SETNAME", "alpha"]).await, ok());
    assert_eq!(a.call(&["CLIENT", "GETNAME"]).await, bulk("alpha"));
    assert_eq!(
        a.call(&["CLIENT", "SETNAME", "a b"]).await,
        err("ERR Client names cannot contain spaces, newlines or special characters.")
    );
    assert_eq!(
        a.call(&["CLIENT", "SETINFO", "LIB-NAME", "redis-py"]).await,
        ok()
    );
    assert_eq!(a.call(&["CLIENT", "SETINFO", "lib-ver", "1.0"]).await, ok());
    assert_eq!(
        a.call(&["CLIENT", "SETINFO", "foo", "1"]).await,
        err("ERR Unrecognized option 'foo'")
    );

    let line = info(&mut a).await;
    assert!(
        line.starts_with(&format!("id={a_id} addr=127.0.0.1:")),
        "{line}"
    );
    assert_eq!(field(&line, "laddr"), format!("127.0.0.1:{port}"));
    assert_eq!(field(&line, "name"), "alpha");
    assert_eq!(field(&line, "flags"), "N");
    assert_eq!(field(&line, "db"), "0");
    assert_eq!(field(&line, "cmd"), "client|info");
    assert_eq!(field(&line, "lib-name"), "redis-py");
    assert_eq!(field(&line, "lib-ver"), "1.0");
    assert_eq!(field(&line, "resp"), "2");
    let threads = std::env::var("REDIS_RS_TEST_IO_THREADS").map_or(1, |n| n.parse().unwrap());
    let io_thread: usize = field(&line, "io-thread").parse().unwrap();
    assert!(if threads > 1 {
        io_thread >= 1
    } else {
        io_thread == 0
    });

    // The list is ordered by id, one line each, and filters by id and type.
    let list = text(b.call(&["CLIENT", "LIST"]).await);
    let ids: Vec<String> = list.lines().map(|l| field(l, "id")).collect();
    assert_eq!(ids, [a_id.to_string(), b_id.to_string()]);
    assert!(list.ends_with('\n'));
    assert_eq!(field(list.lines().nth(1).unwrap(), "cmd"), "client|list");
    let only_b = text(
        a.call(&["CLIENT", "LIST", "ID", &b_id.to_string(), "999"])
            .await,
    );
    assert_eq!(only_b.lines().count(), 1);
    assert_eq!(field(&only_b, "id"), b_id.to_string());
    let normal = text(a.call(&["CLIENT", "LIST", "TYPE", "normal"]).await);
    assert_eq!(normal.lines().count(), 2);
    assert_eq!(
        a.call(&["CLIENT", "LIST", "TYPE", "pubsub"]).await,
        bulk("")
    );
    assert_eq!(
        a.call(&["CLIENT", "LIST", "TYPE", "foo"]).await,
        err("ERR Unknown client type 'foo'")
    );
    assert_eq!(
        a.call(&["CLIENT", "LIST", "ID", "x"]).await,
        err("ERR Invalid client ID")
    );

    drop(b);
    // The close reaches the server asynchronously, through an I/O thread
    // if there are any.
    for attempt in 0.. {
        assert!(attempt < 200, "a closed client leaves the list");
        let list = text(a.call(&["CLIENT", "LIST"]).await);
        if list.lines().count() == 1 {
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn subscribers_and_transactions_show_in_their_fields() {
    let port = common::start_server(None);
    let mut sub = Client::connect(port).await;
    sub.call(&["SUBSCRIBE", "a", "b"]).await;
    sub.reply().await;
    let mut tx = Client::connect(port).await;
    assert_eq!(tx.call(&["WATCH", "k"]).await, ok());
    assert_eq!(tx.call(&["MULTI"]).await, ok());
    assert_eq!(tx.call(&["SET", "k", "v"]).await, simple("QUEUED"));

    let mut observer = Client::connect(port).await;
    let list = text(observer.call(&["CLIENT", "LIST"]).await);
    let lines: Vec<&str> = list.lines().collect();
    assert_eq!(field(lines[0], "flags"), "P");
    assert_eq!(field(lines[0], "sub"), "2");
    assert_eq!(field(lines[0], "psub"), "0");
    assert_eq!(field(lines[1], "flags"), "x");
    assert_eq!(field(lines[1], "multi"), "1");
    assert_eq!(field(lines[1], "watch"), "1");
    let pubsub = text(observer.call(&["CLIENT", "LIST", "TYPE", "pubsub"]).await);
    assert_eq!(pubsub.lines().count(), 1);
}

/// The commands `client` has run, from its `tot-cmds`, which does not
/// count the `CLIENT INFO` asking.
async fn tot_cmds(client: &mut Client) -> u64 {
    field(&info(client).await, "tot-cmds").parse().unwrap()
}

#[tokio::test]
async fn tot_cmds_counts_only_commands_that_ran() {
    // As Redis 8.12 counts in `call`: neither a command refused before it
    // runs nor one queued in `MULTI`, but each that `EXEC` runs. Each
    // check also counts the `CLIENT INFO` of the one before.
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(tot_cmds(&mut c).await, 0);
    let _ = c.call(&["NOSUCH"]).await;
    let _ = c.call(&["GET"]).await;
    let _ = c.call(&["CLIENT", "NOSUCH"]).await;
    let _ = c.call(&["CONFIG", "GET"]).await;
    assert_eq!(tot_cmds(&mut c).await, 1);
    c.send_many(&[&["MULTI"], &["SET", "a", "1"], &["GET", "a"], &["EXEC"]])
        .await;
    let replies = c.replies(4).await;
    assert_eq!(replies[3], array(vec![ok(), bulk("1")]));
    assert_eq!(tot_cmds(&mut c).await, 6);
    // A command refused while queued is not counted, nor one queued in
    // a transaction that `EXEC` then aborts; the `EXEC` is.
    c.send_many(&[&["MULTI"], &["SET", "a"], &["GET", "a"], &["EXEC"]])
        .await;
    let replies = c.replies(4).await;
    let abort = err("EXECABORT Transaction discarded because of previous errors.");
    assert_eq!(replies[3], abort);
    assert_eq!(tot_cmds(&mut c).await, 9);
    // So is an `EXEC` that a changed watched key fails.
    assert_eq!(c.call(&["WATCH", "w"]).await, ok());
    let mut other = Client::connect(port).await;
    assert_eq!(other.call(&["SET", "w", "1"]).await, ok());
    c.send_many(&[&["MULTI"], &["GET", "w"], &["EXEC"]]).await;
    assert_eq!(c.replies(3).await[2], Value::NullArray);
    assert_eq!(tot_cmds(&mut c).await, 13);
    // Commands that run and fail are counted, also inside `EXEC`.
    c.send_many(&[&["MULTI"], &["MULTI"], &["WATCH", "x"], &["EXEC"]])
        .await;
    assert_eq!(c.replies(4).await[3], array(vec![]));
    assert_eq!(tot_cmds(&mut c).await, 18);
    let _ = c.call(&["DISCARD"]).await;
    let _ = c.call(&["EXEC"]).await;
    assert_eq!(tot_cmds(&mut c).await, 21);
    assert_eq!(c.call(&["LPUSH", "l", "x"]).await, int(1));
    c.send_many(&[&["MULTI"], &["GET", "l"], &["EXEC"]]).await;
    let replies = c.replies(3).await;
    assert!(matches!(&replies[2], Value::Array(r) if matches!(r[0], Value::Error(_))));
    assert_eq!(tot_cmds(&mut c).await, 26);
    // A subscribed client's refused command is not counted.
    c.call(&["SUBSCRIBE", "ch"]).await;
    let _ = c.call(&["GET", "k"]).await;
    c.call(&["PING"]).await;
    c.call(&["UNSUBSCRIBE"]).await;
    assert_eq!(tot_cmds(&mut c).await, 30);
    // Nor one refused by `NOAUTH`.
    let reply = c.call(&["ACL", "SETUSER", "default", ">pw"]).await;
    assert_eq!(reply, ok());
    let mut d = Client::connect(port).await;
    let _ = d.call(&["GET", "k"]).await;
    let _ = d.call(&["EXEC"]).await;
    assert_eq!(d.call(&["AUTH", "pw"]).await, ok());
    assert_eq!(tot_cmds(&mut d).await, 1);
}

#[tokio::test]
async fn each_command_in_exec_counts_as_it_ends() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    c.send_many(&[
        &["MULTI"],
        &["CLIENT", "INFO"],
        &["CLIENT", "INFO"],
        &["EXEC"],
    ])
    .await;
    let Value::Array(replies) = c.replies(4).await.pop().unwrap() else {
        panic!("EXEC did not reply with an array");
    };
    let counts: Vec<String> = replies
        .into_iter()
        .map(|r| field(&text(r), "tot-cmds"))
        .collect();
    // As Redis 8.12: `MULTI`, then the first `CLIENT INFO`.
    assert_eq!(counts, ["1", "2"]);
    assert_eq!(tot_cmds(&mut c).await, 4);
}

#[tokio::test]
async fn kill_frees_another_client_and_closes_itself_after_the_reply() {
    let port = common::start_server(None);
    let mut killer = Client::connect(port).await;
    let mut by_id = Client::connect(port).await;
    let mut by_addr = Client::connect(port).await;
    let mut blocked = Client::connect(port).await;
    let id = id(&mut by_id).await;
    let addr = field(&info(&mut by_addr).await, "addr");

    assert_eq!(
        killer
            .call(&["CLIENT", "KILL", "ID", &id.to_string()])
            .await,
        int(1)
    );
    assert_eq!(by_id.read_to_close().await.0, b"");
    assert_eq!(killer.call(&["CLIENT", "KILL", &addr]).await, ok());
    assert_eq!(by_addr.read_to_close().await.0, b"");
    assert_eq!(
        killer.call(&["CLIENT", "KILL", &addr]).await,
        err("ERR No such client")
    );

    // A client blocked in BLPOP is dropped without a reply, and the list
    // it waits on is left as it was.
    let blocked_id = id_of(&mut blocked).await;
    blocked.send(&["BLPOP", "list", "0"]).await;
    until_blocked(&mut killer, &blocked_id).await;
    assert_eq!(
        killer.call(&["CLIENT", "KILL", "ID", &blocked_id]).await,
        int(1)
    );
    assert_eq!(blocked.read_to_close().await.0, b"");
    assert_eq!(killer.call(&["RPUSH", "list", "x"]).await, int(1));

    // SKIPME yes, the default, spares the caller; SKIPME no kills it after
    // its reply, and the requests after are not run.
    assert_eq!(
        killer.call(&["CLIENT", "KILL", "TYPE", "normal"]).await,
        int(0)
    );
    killer
        .send_many(&[
            &["CLIENT", "KILL", "TYPE", "normal", "SKIPME", "no"],
            &["SET", "after", "1"],
        ])
        .await;
    assert_eq!(killer.read_to_close().await.0, b":1\r\n");
    let mut check = Client::connect(port).await;
    assert_eq!(check.call(&["EXISTS", "after"]).await, int(0));
    assert_eq!(
        check.call(&["CLIENT", "KILL", "ID", "0"]).await,
        err("ERR client-id should be greater than 0")
    );
    assert_eq!(
        check.call(&["CLIENT", "KILL", "MAXAGE", "0"]).await,
        err("ERR maxage should be greater than 0")
    );
    assert_eq!(
        check.call(&["CLIENT", "KILL", "USER", "nobody"]).await,
        err("ERR No such user 'nobody'")
    );
    assert_eq!(
        // The old form, with "ID" as an address.
        check.call(&["CLIENT", "KILL", "ID"]).await,
        err("ERR No such client")
    );
}

async fn id_of(client: &mut Client) -> String {
    id(client).await.to_string()
}

#[tokio::test]
async fn a_write_pause_holds_writes_until_unpaused() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    let mut writer = Client::connect(port).await;
    let mut reader = Client::connect(port).await;
    assert_eq!(writer.call(&["SET", "k", "1"]).await, ok());
    assert_eq!(
        admin.call(&["CLIENT", "PAUSE", "10000", "WRITE"]).await,
        ok()
    );

    // The write waits, and the read pipelined after it waits too.
    writer.send_many(&[&["SET", "k", "2"], &["GET", "k"]]).await;
    // Reads from other clients still run, but PUBLISH may replicate.
    assert_eq!(reader.call(&["GET", "k"]).await, bulk("1"));
    assert_eq!(reader.call(&["PING"]).await, simple("PONG"));
    reader.send(&["PUBLISH", "ch", "m"]).await;
    no_reply_yet(&mut writer).await;
    no_reply_yet(&mut reader).await;
    // The held client shows the command it waits to run.
    let list = text(admin.call(&["CLIENT", "LIST"]).await);
    assert_eq!(field(list.lines().nth(1).unwrap(), "cmd"), "set");

    assert_eq!(admin.call(&["CLIENT", "UNPAUSE"]).await, ok());
    assert_eq!(writer.replies(2).await, [ok(), bulk("2")]);
    assert_eq!(reader.reply().await, int(0));
}

#[tokio::test]
async fn an_all_pause_holds_every_command_and_ends_by_itself() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    let mut reader = Client::connect(port).await;
    // The pause starts before its reply is sent, so it surely still
    // holds the command until a second has passed since the call began.
    // A check that ran later than that proves nothing and is skipped. The
    // pause then ends by itself.
    let start = tokio::time::Instant::now();
    assert_eq!(admin.call(&["CLIENT", "PAUSE", "1000"]).await, ok());
    reader.send(&["GET", "k"]).await;
    sleep(Duration::from_millis(200)).await;
    let held = reader.try_read().is_err();
    assert!(
        held || start.elapsed() >= Duration::from_secs(1),
        "a reply arrived during the pause"
    );
    assert_eq!(reader.reply().await, Value::Null);

    assert_eq!(
        admin.call(&["CLIENT", "PAUSE", "-1"]).await,
        err("ERR timeout is negative")
    );
    assert_eq!(
        admin.call(&["CLIENT", "PAUSE", "1", "foo"]).await,
        err("ERR CLIENT PAUSE mode must be WRITE or ALL")
    );
    assert_eq!(
        admin.call(&["CLIENT", "PAUSE", "x"]).await,
        err("ERR timeout is not an integer or out of range")
    );
}

#[tokio::test]
async fn a_pause_keeps_expired_keys_but_hides_them() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "k", "v", "PX", "100"]).await, ok());
    assert_eq!(c.call(&["SELECT", "1"]).await, ok());
    assert_eq!(c.call(&["SET", "k", "v", "PX", "100"]).await, ok());
    assert_eq!(c.call(&["CLIENT", "PAUSE", "10000", "WRITE"]).await, ok());
    sleep(Duration::from_millis(200)).await;
    // As in Redis, no key is deleted while writes are paused, in any
    // database.
    for db in ["0", "1"] {
        assert_eq!(c.call(&["SELECT", db]).await, ok());
        assert_eq!(c.call(&["GET", "k"]).await, Value::Null);
        assert_eq!(c.call(&["EXISTS", "k"]).await, int(0));
        assert_eq!(c.call(&["DBSIZE"]).await, int(1));
    }
    assert_eq!(c.call(&["CLIENT", "UNPAUSE"]).await, ok());
    for db in ["0", "1"] {
        assert_eq!(c.call(&["SELECT", db]).await, ok());
        assert_eq!(c.call(&["GET", "k"]).await, Value::Null);
        assert_eq!(c.call(&["DBSIZE"]).await, int(0));
    }
}

/// The database `SELECT` chose shows in `CLIENT INFO` and `CLIENT LIST`,
/// and `RESET` goes back to database 0.
#[tokio::test]
async fn select_shows_in_client_fields_and_reset_returns_to_db_0() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "k", "zero"]).await, ok());
    assert_eq!(c.call(&["SELECT", "3"]).await, ok());
    assert_eq!(field(&info(&mut c).await, "db"), "3");
    let me = id_of(&mut c).await;
    let list = text(c.call(&["CLIENT", "LIST", "ID", &me]).await);
    assert_eq!(field(&list, "db"), "3");
    assert_eq!(c.call(&["GET", "k"]).await, Value::Null);
    assert_eq!(c.call(&["RESET"]).await, simple("RESET"));
    assert_eq!(field(&info(&mut c).await, "db"), "0");
    assert_eq!(c.call(&["GET", "k"]).await, bulk("zero"));
}

#[tokio::test]
async fn reply_off_and_skip_drop_replies() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    c.send_many(&[
        &["CLIENT", "REPLY", "SKIP"],
        &["PING", "a"],
        &["PING", "b"],
        &["CLIENT", "REPLY", "OFF"],
        &["PING", "c"],
        &["SET", "k", "v"],
        &["CLIENT", "REPLY", "ON"],
        &["GET", "k"],
    ])
    .await;
    assert_eq!(c.replies(3).await, [bulk("b"), ok(), bulk("v")]);
    assert_eq!(
        c.call(&["CLIENT", "REPLY", "foo"]).await,
        err("ERR syntax error")
    );
    c.finish().await;
}

#[tokio::test]
async fn unblock_ends_a_blocking_wait_with_a_timeout_or_an_error() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    let mut blocked = Client::connect(port).await;
    let blocked_id = id_of(&mut blocked).await;
    let cases: [(&[&str], &str, Value); 6] = [
        (&["BLPOP", "l", "0"], "TIMEOUT", Value::NullArray),
        (
            &["BLPOP", "l", "0"],
            "ERROR",
            err("UNBLOCKED client unblocked via CLIENT UNBLOCK"),
        ),
        (
            &["XREAD", "BLOCK", "0", "STREAMS", "s", "$"],
            "TIMEOUT",
            Value::NullArray,
        ),
        (
            &["XREAD", "BLOCK", "0", "STREAMS", "s", "$"],
            "ERROR",
            err("UNBLOCKED client unblocked via CLIENT UNBLOCK"),
        ),
        (&["WAIT", "1", "0"], "TIMEOUT", int(0)),
        (
            &["WAIT", "1", "0"],
            "ERROR",
            err("UNBLOCKED client unblocked via CLIENT UNBLOCK"),
        ),
    ];
    for (command, reason, expected) in cases {
        blocked.send(command).await;
        until_blocked(&mut admin, &blocked_id).await;
        assert_eq!(
            admin
                .call(&["CLIENT", "UNBLOCK", &blocked_id, reason])
                .await,
            int(1),
            "{command:?}"
        );
        assert_eq!(blocked.reply().await, expected, "{command:?} {reason}");
    }
    // A client that is not blocked is not unblocked.
    assert_eq!(
        admin.call(&["CLIENT", "UNBLOCK", &blocked_id]).await,
        int(0)
    );
    assert_eq!(
        admin.call(&["CLIENT", "UNBLOCK", &blocked_id, "foo"]).await,
        err("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR")
    );

    // Nor is one held by a pause.
    assert_eq!(
        admin.call(&["CLIENT", "PAUSE", "10000", "WRITE"]).await,
        ok()
    );
    blocked.send(&["SET", "k", "v"]).await;
    until_blocked(&mut admin, &blocked_id).await;
    assert_eq!(
        admin
            .call(&["CLIENT", "UNBLOCK", &blocked_id, "ERROR"])
            .await,
        int(0)
    );
    no_reply_yet(&mut blocked).await;
    assert_eq!(admin.call(&["CLIENT", "UNPAUSE"]).await, ok());
    assert_eq!(blocked.reply().await, ok());
}

#[tokio::test]
async fn hello_replies_with_the_server_map_for_protocol_two() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let id = id(&mut c).await;
    let expected = array(vec![
        bulk("server"),
        bulk("redis"),
        bulk("version"),
        bulk("8.12.0"),
        bulk("proto"),
        int(2),
        bulk("id"),
        int(id),
        bulk("mode"),
        bulk("standalone"),
        bulk("role"),
        bulk("master"),
        bulk("modules"),
        array(vec![]),
    ]);
    assert_eq!(c.call(&["HELLO"]).await, expected);
    assert_eq!(c.call(&["HELLO", "2", "SETNAME", "n"]).await, expected);
    assert_eq!(c.call(&["CLIENT", "GETNAME"]).await, bulk("n"));
    assert_eq!(
        c.call(&["HELLO", "4"]).await,
        err("NOPROTO unsupported protocol version")
    );
    assert_eq!(
        c.call(&["HELLO", "1"]).await,
        err("NOPROTO unsupported protocol version")
    );
    assert_eq!(
        c.call(&["HELLO", "x"]).await,
        err("ERR Protocol version is not an integer or out of range")
    );
    assert_eq!(
        c.call(&["HELLO", "2", "foo"]).await,
        err("ERR Syntax error in HELLO option 'foo'")
    );
}

#[tokio::test]
async fn hello_authenticates() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    assert_eq!(
        admin.call(&["ACL", "SETUSER", "default", ">secret"]).await,
        ok()
    );
    let mut c = Client::connect(port).await;
    match c.call(&["HELLO", "2"]).await {
        Value::Error(e) => assert!(e.starts_with("NOAUTH HELLO must be called"), "{e}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        c.call(&["HELLO", "2", "AUTH", "default", "wrong"]).await,
        err("WRONGPASS invalid username-password pair or user is disabled.")
    );
    assert!(matches!(
        c.call(&["HELLO", "2", "AUTH", "default", "secret"]).await,
        Value::Array(_)
    ));
    assert_eq!(c.call(&["SET", "k", "v"]).await, ok());
    // RESET forgets the authentication.
    assert_eq!(c.call(&["RESET"]).await, simple("RESET"));
    assert_eq!(
        c.call(&["GET", "k"]).await,
        err("NOAUTH Authentication required.")
    );
}

#[tokio::test]
async fn reset_leaves_a_transaction_and_subscriptions() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["CLIENT", "SETNAME", "n"]).await, ok());
    assert_eq!(c.call(&["CLIENT", "NO-EVICT", "on"]).await, ok());
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(c.call(&["SET", "k", "v"]).await, simple("QUEUED"));
    assert_eq!(c.call(&["RESET"]).await, simple("RESET"));
    assert_eq!(c.call(&["EXEC"]).await, err("ERR EXEC without MULTI"));
    assert_eq!(c.call(&["CLIENT", "GETNAME"]).await, Value::Null);
    assert_eq!(field(&info(&mut c).await, "flags"), "N");

    c.call(&["SUBSCRIBE", "ch"]).await;
    assert_eq!(c.call(&["RESET"]).await, simple("RESET"));
    assert_eq!(c.call(&["GET", "k"]).await, Value::Null);
    let mut publisher = Client::connect(port).await;
    assert_eq!(publisher.call(&["PUBLISH", "ch", "m"]).await, int(0));
    c.finish().await;
}

#[tokio::test]
async fn quit_closes_after_its_reply_even_in_a_transaction() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    c.send_many(&[&["QUIT"], &["SET", "k", "v"]]).await;
    assert_eq!(c.read_to_close().await.0, b"+OK\r\n");

    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(c.call(&["SET", "k", "v"]).await, simple("QUEUED"));
    c.send(&["QUIT"]).await;
    assert_eq!(c.read_to_close().await.0, b"+OK\r\n");
    let mut check = Client::connect(port).await;
    assert_eq!(check.call(&["EXISTS", "k"]).await, int(0));
}

#[tokio::test]
async fn tracking_replies_as_redis_without_invalidations() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let off = array(vec![
        bulk("flags"),
        array(vec![bulk("off")]),
        bulk("redirect"),
        int(-1),
        bulk("prefixes"),
        array(vec![]),
    ]);
    assert_eq!(c.call(&["CLIENT", "TRACKINGINFO"]).await, off);
    assert_eq!(c.call(&["CLIENT", "GETREDIR"]).await, int(-1));
    assert_eq!(
        c.call(&["CLIENT", "CACHING", "yes"]).await,
        err(
            "ERR CLIENT CACHING can be called only when the client is in tracking mode with \
             OPTIN or OPTOUT mode enabled"
        )
    );
    assert_eq!(
        c.call(&["CLIENT", "TRACKING", "on", "BCAST", "PREFIX", "a", "PREFIX", "ab"])
            .await,
        err(
            "ERR Prefix 'a' overlaps with another provided prefix 'ab'. Prefixes for a single \
             client must not overlap."
        )
    );
    assert_eq!(c.call(&["CLIENT", "TRACKING", "on", "OPTIN"]).await, ok());
    assert_eq!(c.call(&["CLIENT", "CACHING", "yes"]).await, ok());
    assert_eq!(
        c.call(&["CLIENT", "TRACKINGINFO"]).await,
        array(vec![
            bulk("flags"),
            array(vec![bulk("on"), bulk("optin"), bulk("caching-yes")]),
            bulk("redirect"),
            int(0),
            bulk("prefixes"),
            array(vec![]),
        ])
    );
    assert_eq!(c.call(&["CLIENT", "GETREDIR"]).await, int(0));
    assert_eq!(field(&info(&mut c).await, "flags"), "t");
    assert_eq!(c.call(&["CLIENT", "TRACKING", "off"]).await, ok());
    assert_eq!(c.call(&["CLIENT", "TRACKINGINFO"]).await, off);
}

#[tokio::test]
async fn client_errors_match_redis() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["CLIENT", "foo"]).await,
        err("ERR unknown subcommand 'foo'. Try CLIENT HELP.")
    );
    assert_eq!(
        c.call(&["CLIENT", "GETNAME", "x"]).await,
        err("ERR wrong number of arguments for 'client|getname' command")
    );
    assert_eq!(
        c.call(&["CLIENT", "NO-TOUCH", "maybe"]).await,
        err("ERR syntax error")
    );
    match c.call(&["CLIENT", "HELP"]).await {
        Value::Array(lines) => {
            assert_eq!(
                lines[0],
                simple("CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:")
            );
            assert_eq!(lines.last(), Some(&simple("    Print this help.")));
        }
        other => panic!("{other:?}"),
    }
}

/// An element a push hands a blocked `BLPOP` is its, even when `CLIENT
/// UNBLOCK` runs before the client does: as in Redis, which serves the
/// client during the push, the client is no longer blocked by then.
#[tokio::test]
async fn unblock_after_a_push_served_the_client_finds_it_not_blocked() {
    let port = common::start_server(None);
    let mut blocked = Client::connect(port).await;
    let blocked_id = id_of(&mut blocked).await;
    let mut c = Client::connect(port).await;
    blocked.send(&["BLPOP", "l", "0"]).await;
    until_blocked(&mut c, &blocked_id).await;
    c.send_many(&[
        &["RPUSH", "l", "x"],
        &["SET", "k", "v"],
        &["CLIENT", "UNBLOCK", &blocked_id],
    ])
    .await;
    assert_eq!(c.replies(3).await, [int(1), ok(), int(0)]);
    assert_eq!(blocked.reply().await, array(vec![bulk("l"), bulk("x")]));

    // Unblocked first, it is not served, and the element stays.
    blocked.send(&["BLPOP", "l", "0"]).await;
    until_blocked(&mut c, &blocked_id).await;
    c.send_many(&[&["CLIENT", "UNBLOCK", &blocked_id], &["RPUSH", "l", "y"]])
        .await;
    assert_eq!(c.replies(2).await, [int(1), int(1)]);
    assert_eq!(blocked.reply().await, Value::NullArray);
    assert_eq!(
        c.call(&["LRANGE", "l", "0", "-1"]).await,
        array(vec![bulk("y")])
    );
}

/// As in Redis, which serves a blocked `XREAD` right after the `XADD`
/// that wakes it, the order of the two in one batch decides the outcome.
#[tokio::test]
async fn unblock_and_an_xadd_in_one_batch_keep_their_order() {
    let port = common::start_server(None);
    let mut blocked = Client::connect(port).await;
    let blocked_id = id_of(&mut blocked).await;
    let mut c = Client::connect(port).await;
    blocked
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "$"])
        .await;
    until_blocked(&mut c, &blocked_id).await;
    c.send_many(&[
        &["XADD", "s", "1-1", "f", "v"],
        &["CLIENT", "UNBLOCK", &blocked_id],
    ])
    .await;
    assert_eq!(c.replies(2).await, [bulk("1-1"), int(0)]);
    let entry = array(vec![bulk("1-1"), array(vec![bulk("f"), bulk("v")])]);
    assert_eq!(
        blocked.reply().await,
        array(vec![array(vec![bulk("s"), array(vec![entry])])])
    );

    // Unblocked first, the read ends with the error and takes nothing.
    blocked
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "$"])
        .await;
    until_blocked(&mut c, &blocked_id).await;
    c.send_many(&[
        &["CLIENT", "UNBLOCK", &blocked_id, "ERROR"],
        &["XADD", "s", "2-1", "f", "v"],
    ])
    .await;
    assert_eq!(c.replies(2).await, [int(1), bulk("2-1")]);
    assert_eq!(
        blocked.reply().await,
        err("UNBLOCKED client unblocked via CLIENT UNBLOCK")
    );

    // As in Redis, which runs a woken read again right after the command
    // that woke it, a read that would find nothing, as after an `XADD`
    // trimmed away at once, is still blocked.
    blocked
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "$"])
        .await;
    until_blocked(&mut c, &blocked_id).await;
    c.send_many(&[
        &["XADD", "s", "MAXLEN", "0", "3-1", "f", "v"],
        &["CLIENT", "UNBLOCK", &blocked_id, "ERROR"],
    ])
    .await;
    assert_eq!(c.replies(2).await, [bulk("3-1"), int(1)]);
    assert_eq!(
        blocked.reply().await,
        err("UNBLOCKED client unblocked via CLIENT UNBLOCK")
    );
}

#[tokio::test]
async fn pause_and_unblock_refuse_extra_arguments() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["CLIENT", "Pause", "10", "WRITE", "x"]).await,
        err("ERR unknown subcommand or wrong number of arguments for 'Pause'. Try CLIENT HELP.")
    );
    assert_eq!(
        c.call(&["CLIENT", "unBlock", "1", "TIMEOUT", "x"]).await,
        err("ERR unknown subcommand or wrong number of arguments for 'unBlock'. Try CLIENT HELP.")
    );
    assert_eq!(c.call(&["SET", "k", "v"]).await, ok());
}

/// `SUBSCRIBE` and `UNSUBSCRIBE` confirmations, which Redis sends as
/// pushes, still arrive with replies turned off, as do messages.
#[tokio::test]
async fn reply_off_keeps_subscription_confirmations_and_messages() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    c.send_many(&[&["CLIENT", "REPLY", "OFF"], &["PING"], &["SUBSCRIBE", "ch"]])
        .await;
    assert_eq!(
        c.reply().await,
        array(vec![bulk("subscribe"), bulk("ch"), int(1)])
    );
    let mut publisher = Client::connect(port).await;
    assert_eq!(publisher.call(&["PUBLISH", "ch", "m"]).await, int(1));
    assert_eq!(
        c.reply().await,
        array(vec![bulk("message"), bulk("ch"), bulk("m")])
    );
    assert_eq!(
        c.call(&["UNSUBSCRIBE"]).await,
        array(vec![bulk("unsubscribe"), bulk("ch"), int(0)])
    );
    c.send_many(&[&["PING"], &["CLIENT", "REPLY", "ON"]]).await;
    assert_eq!(c.reply().await, ok());
}

/// A `DEL` of an expired key run while writes are paused, as by a
/// transaction that paused them, reaches replicas, as Redis deletes
/// expired keys for writes even then.
#[tokio::test]
async fn a_del_of_an_expired_key_during_a_pause_reaches_replicas() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    for attempt in 0.. {
        assert!(attempt < 100, "replica never synced");
        assert_eq!(leader.call(&["SET", "warmup", "1"]).await, ok());
        sleep(Duration::from_millis(20)).await;
        if replica.call(&["GET", "warmup"]).await != Value::Null {
            break;
        }
    }
    assert_eq!(leader.call(&["SET", "k", "v", "PX", "500"]).await, ok());
    for attempt in 0.. {
        assert!(attempt < 100, "the expiring key never reached the replica");
        if replica.call(&["DBSIZE"]).await == int(2) {
            break;
        }
        sleep(Duration::from_millis(5)).await;
    }
    sleep(Duration::from_millis(600)).await;
    assert_eq!(leader.call(&["MULTI"]).await, ok());
    leader.call(&["CLIENT", "PAUSE", "10000", "WRITE"]).await;
    leader.call(&["DEL", "k"]).await;
    assert_eq!(leader.call(&["EXEC"]).await, array(vec![ok(), int(0)]));
    assert_eq!(leader.call(&["CLIENT", "UNPAUSE"]).await, ok());
    assert_eq!(leader.call(&["DBSIZE"]).await, int(1));
    for attempt in 0.. {
        assert!(attempt < 100, "the replica kept the expired key");
        if replica.call(&["DBSIZE"]).await == int(1) {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

/// As Redis frees a killed replica at once, `WAIT` right after its
/// `CLIENT KILL` no longer counts it.
#[tokio::test]
async fn a_killed_replica_is_not_counted_by_a_wait_after_the_kill() {
    let leader_port = common::start_server(None);
    let _replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    for attempt in 0.. {
        assert!(attempt < 100, "replica never acknowledged");
        assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
        if leader.call(&["WAIT", "1", "100"]).await == int(1) {
            break;
        }
    }
    leader
        .send_many(&[&["CLIENT", "KILL", "TYPE", "replica"], &["WAIT", "0", "0"]])
        .await;
    assert_eq!(leader.replies(2).await, [int(1), int(0)]);
}
