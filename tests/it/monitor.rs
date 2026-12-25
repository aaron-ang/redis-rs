//! `MONITOR`: each command a client runs, shown to the monitors as Redis
//! 8.12 shows them.

use crate::common;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{array, bulk, encode, err, int, ok, simple, Client, Value};
use tokio::net::TcpListener;

const RDB: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/redis-8.12-all-types.rdb"
));

/// A new client in `MONITOR` mode.
async fn monitor(port: u16) -> Client {
    let mut monitor = Client::connect(port).await;
    assert_eq!(monitor.call(&["MONITOR"]).await, ok());
    monitor
}

/// The address a monitor shows for `client`, from `CLIENT INFO`.
async fn addr(client: &mut Client) -> String {
    let Value::Bulk(info) = client.call(&["CLIENT", "INFO"]).await else {
        panic!("CLIENT INFO did not reply with a bulk string");
    };
    info.split_whitespace()
        .find_map(|field| field.strip_prefix("addr="))
        .unwrap()
        .to_owned()
}

/// Poll `CLIENT LIST` until it reports nothing unwritten to client `id`.
async fn wait_for_omem_zero(admin: &mut Client, id: &str) {
    for _ in 0..500 {
        let Value::Bulk(list) = admin.call(&["CLIENT", "LIST", "ID", id]).await else {
            panic!("CLIENT LIST did not reply with a bulk string");
        };
        if list.split_whitespace().any(|field| field == "omem=0") {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("client {id} kept output unwritten");
}

/// The next line `monitor` is shown, without its time, which is checked
/// to be now, in seconds and microseconds.
async fn next_line(monitor: &mut Client) -> String {
    let Value::String(line) = monitor.reply().await else {
        panic!("a monitor line is a simple string");
    };
    let (time, rest) = line.split_once(' ').unwrap();
    let (secs, micros) = time.split_once('.').unwrap();
    assert_eq!(micros.len(), 6, "{line}");
    let secs: u64 = secs.parse().unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert!(secs.abs_diff(now) <= 5, "{line}");
    rest.to_owned()
}

/// Wait until the client with ID `id` has run `command` last, as
/// `CLIENT LIST`, which no monitor is shown, tells `client`.
async fn last_command_is(client: &mut Client, id: i64, command: &str) {
    let field = format!(" cmd={command} ");
    for _ in 0..1000 {
        let Value::Bulk(line) = client
            .call(&["CLIENT", "LIST", "ID", &id.to_string()])
            .await
        else {
            panic!("CLIENT LIST did not reply with a bulk string");
        };
        if line.contains(&field) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("client {id} never ran {command}");
}

#[tokio::test]
async fn a_monitor_sees_each_command_quoted_with_its_database_and_client() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let mut client = Client::connect(port).await;
    let from = addr(&mut client).await;
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"CLIENT\" \"INFO\"")
    );
    assert_eq!(client.call(&["set", "k", "v\u{1}\"\n\\"]).await, ok());
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"set\" \"k\" \"v\\x01\\\"\\n\\\\\"")
    );
    // The database is the one selected after the command.
    assert_eq!(client.call(&["SELECT", "3"]).await, ok());
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[3 {from}] \"SELECT\" \"3\"")
    );
    assert_eq!(
        client.call(&["SELECT", "99"]).await,
        err("ERR DB index is out of range")
    );
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[3 {from}] \"SELECT\" \"99\"")
    );
    // A command that fails as it runs is shown too.
    assert_eq!(client.call(&["INCR", "nope"]).await, int(1));
    assert_eq!(
        client.call(&["LPUSH", "nope", "x"]).await,
        err("WRONGTYPE Operation against a key holding the wrong kind of value")
    );
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[3 {from}] \"INCR\" \"nope\"")
    );
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[3 {from}] \"LPUSH\" \"nope\" \"x\"")
    );
    client.finish().await;
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[3 {from}] \"ECHO\" \"end-of-test\"")
    );
    monitor.finish().await;
}

#[tokio::test]
async fn passwords_are_redacted() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let mut client = Client::connect(port).await;
    let from = addr(&mut client).await;
    next_line(&mut monitor).await;
    let _ = client.call(&["AUTH", "secret"]).await;
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"AUTH\" \"(redacted)\"")
    );
    let _ = client.call(&["AUTH", "user", "secret"]).await;
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"AUTH\" \"(redacted)\" \"(redacted)\"")
    );
    let _ = client
        .call(&["HELLO", "2", "AUTH", "default", "pw", "SETNAME", "x"])
        .await;
    assert_eq!(
        next_line(&mut monitor).await,
        format!(
            "[0 {from}] \"HELLO\" \"2\" \"AUTH\" \"(redacted)\" \"(redacted)\" \"SETNAME\" \"x\""
        )
    );
    monitor.finish().await;
}

#[tokio::test]
async fn commands_refused_before_they_run_queued_or_administrative_are_not_shown() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let mut client = Client::connect(port).await;
    let from = addr(&mut client).await;
    next_line(&mut monitor).await;
    let _ = client.call(&["NOSUCH", "x"]).await;
    let _ = client.call(&["GET"]).await;
    let _ = client.call(&["CONFIG", "GET", "maxmemory"]).await;
    // Each command of a transaction is shown as it runs, then `EXEC`.
    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["SET", "a", "1"]).await, simple("QUEUED"));
    assert_eq!(client.call(&["INCR", "a"]).await, simple("QUEUED"));
    assert_eq!(client.call(&["EXEC"]).await, array(vec![ok(), int(2)]));
    for expected in ["MULTI\"", "SET\" \"a\" \"1\"", "INCR\" \"a\"", "EXEC\""] {
        assert_eq!(
            next_line(&mut monitor).await,
            format!("[0 {from}] \"{expected}")
        );
    }
    // One that aborts is shown, as are commands that run within one.
    assert_eq!(client.call(&["MULTI"]).await, ok());
    let _ = client.call(&["NOSUCH"]).await;
    let _ = client.call(&["WATCH", "a"]).await;
    let _ = client.call(&["EXEC"]).await;
    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["DISCARD"]).await, ok());
    for expected in ["MULTI\"", "WATCH\" \"a\"", "EXEC\"", "MULTI\"", "DISCARD\""] {
        assert_eq!(
            next_line(&mut monitor).await,
            format!("[0 {from}] \"{expected}")
        );
    }
    monitor.finish().await;
}

#[tokio::test]
async fn a_blocking_command_is_shown_once_as_it_starts_to_wait() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let mut waiter = Client::connect(port).await;
    let mut pusher = Client::connect(port).await;
    let waiter_id = waiter.id().await;
    let waiter_addr = addr(&mut waiter).await;
    let pusher_addr = addr(&mut pusher).await;
    for _ in 0..3 {
        next_line(&mut monitor).await;
    }
    waiter.send(&["BLPOP", "list", "0"]).await;
    pusher.wait_until_blocked(waiter_id).await;
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {waiter_addr}] \"BLPOP\" \"list\" \"0\"")
    );
    assert_eq!(pusher.call(&["RPUSH", "list", "x"]).await, int(1));
    assert_eq!(waiter.reply().await, array(vec![bulk("list"), bulk("x")]));
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {pusher_addr}] \"RPUSH\" \"list\" \"x\"")
    );
    monitor.finish().await;
}

#[tokio::test]
async fn a_monitor_may_not_touch_the_keyspace_and_sees_its_own_commands_after_their_replies() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let from = addr(&mut monitor).await;
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"CLIENT\" \"INFO\"")
    );
    let refused = err("ERR Replica can't interact with the keyspace");
    assert_eq!(monitor.call(&["GET", "k"]).await, refused);
    assert_eq!(monitor.call(&["SET", "k", "v"]).await, refused);
    assert_eq!(monitor.call(&["LOLWUT"]).await, refused);
    // A second `MONITOR` is ignored, without a reply.
    monitor
        .send_many(&[&["MONITOR"], &["PING"], &["ECHO", "a"]])
        .await;
    assert_eq!(monitor.reply().await, simple("PONG"));
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"PING\"")
    );
    assert_eq!(monitor.reply().await, bulk("a"));
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"ECHO\" \"a\"")
    );
    // Shown as `O`.
    let Value::Bulk(info) = monitor.call(&["CLIENT", "INFO"]).await else {
        panic!("CLIENT INFO did not reply with a bulk string");
    };
    assert!(info.contains(" flags=O "), "{info}");
    next_line(&mut monitor).await;
    // A keyspace command makes `EXEC` abort.
    assert_eq!(monitor.call(&["MULTI"]).await, ok());
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"MULTI\"")
    );
    assert_eq!(monitor.call(&["GET", "k"]).await, refused);
    assert_eq!(
        monitor.call(&["EXEC"]).await,
        err("EXECABORT Transaction discarded because of previous errors.")
    );
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"EXEC\"")
    );
    // `RESET` ends it.
    assert_eq!(monitor.call(&["RESET"]).await, simple("RESET"));
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(monitor.call(&["GET", "k"]).await, bulk("v"));
    monitor.finish().await;
}

#[tokio::test]
async fn monitor_is_refused_inside_a_transaction() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["MONITOR"]).await, simple("QUEUED"));
    assert_eq!(
        client.call(&["EXEC"]).await,
        array(vec![err(
            "ERR MONITOR isn't allowed for DENY BLOCKING client"
        )])
    );
    let mut other = Client::connect(port).await;
    assert_eq!(other.call(&["SET", "k", "v"]).await, ok());
    client.finish().await;
}

#[tokio::test]
async fn a_subscribed_monitor_gets_messages_and_commands_in_order() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let from = addr(&mut monitor).await;
    next_line(&mut monitor).await;
    assert_eq!(
        monitor.call(&["SUBSCRIBE", "ch"]).await,
        array(vec![bulk("subscribe"), bulk("ch"), int(1)])
    );
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"SUBSCRIBE\" \"ch\"")
    );
    let mut publisher = Client::connect(port).await;
    let publisher_addr = addr(&mut publisher).await;
    next_line(&mut monitor).await;
    assert_eq!(publisher.call(&["PUBLISH", "ch", "hi"]).await, int(1));
    assert_eq!(
        monitor.reply().await,
        array(vec![bulk("message"), bulk("ch"), bulk("hi")])
    );
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {publisher_addr}] \"PUBLISH\" \"ch\" \"hi\"")
    );
    assert_eq!(
        monitor.call(&["UNSUBSCRIBE"]).await,
        array(vec![bulk("unsubscribe"), bulk("ch"), int(0)])
    );
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"UNSUBSCRIBE\"")
    );
    // Still a monitor once it has left subscribed mode.
    assert_eq!(publisher.call(&["PING"]).await, simple("PONG"));
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {publisher_addr}] \"PING\"")
    );
    monitor.finish().await;
}

#[tokio::test]
async fn a_monitor_that_falls_behind_loses_nothing() {
    const COUNT: usize = 2000;
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let mut client = Client::connect(port).await;
    let from = addr(&mut client).await;
    next_line(&mut monitor).await;
    let values: Vec<String> = (0..COUNT).map(|i| format!("{i:0>1000}")).collect();
    let commands: Vec<[&str; 2]> = values.iter().map(|v| ["ECHO", v.as_str()]).collect();
    let commands: Vec<&[&str]> = commands.iter().map(<[&str; 2]>::as_slice).collect();
    client.send_many(&commands).await;
    // Compared without printing such long values.
    for (i, value) in values.iter().enumerate() {
        assert!(client.reply().await == bulk(value), "reply {i}");
    }
    for (i, value) in values.iter().enumerate() {
        let line = format!("[0 {from}] \"ECHO\" \"{value}\"");
        assert!(next_line(&mut monitor).await == line, "line {i}");
    }
    monitor.finish().await;
}

#[tokio::test]
async fn a_monitor_that_quits_is_not_shown_its_quit() {
    let port = common::start_server(None);
    let mut quitter = monitor(port).await;
    let mut watcher = monitor(port).await;
    let from = addr(&mut quitter).await;
    assert_eq!(
        next_line(&mut quitter).await,
        format!("[0 {from}] \"CLIENT\" \"INFO\"")
    );
    assert_eq!(quitter.call(&["QUIT"]).await, ok());
    // As Redis adds nothing to the output of a client closing after its
    // reply.
    let (rest, end) = quitter.read_to_close().await;
    assert!(end.is_ok());
    assert_eq!(String::from_utf8_lossy(&rest), "");
    for expected in ["\"CLIENT\" \"INFO\"", "\"QUIT\""] {
        assert_eq!(
            next_line(&mut watcher).await,
            format!("[0 {from}] {expected}")
        );
    }
    watcher.finish().await;
}

#[tokio::test]
async fn client_reply_off_and_skip_drop_monitor_lines_too() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let from = addr(&mut monitor).await;
    next_line(&mut monitor).await;
    let id = monitor.id().await;
    next_line(&mut monitor).await;
    let mut client = Client::connect(port).await;
    let client_addr = addr(&mut client).await;
    next_line(&mut monitor).await;
    monitor.send(&["CLIENT", "REPLY", "OFF"]).await;
    // Without a reply to wait for, as seen by the other client.
    last_command_is(&mut client, id, "client|reply").await;
    assert_eq!(client.call(&["SET", "a", "1"]).await, ok());
    // Lines dropped while replies are off would come before this reply.
    assert_eq!(monitor.call(&["CLIENT", "REPLY", "ON"]).await, ok());
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"CLIENT\" \"REPLY\" \"ON\"")
    );
    monitor.send(&["CLIENT", "REPLY", "SKIP"]).await;
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"CLIENT\" \"REPLY\" \"SKIP\"")
    );
    // Both the line for the next command and its reply are skipped.
    assert_eq!(client.call(&["SET", "a", "2"]).await, ok());
    monitor.send_many(&[&["PING"], &["ECHO", "b"]]).await;
    assert_eq!(monitor.reply().await, bulk("b"));
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"ECHO\" \"b\"")
    );
    assert_eq!(client.call(&["SET", "a", "3"]).await, ok());
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {client_addr}] \"SET\" \"a\" \"3\"")
    );
    monitor.finish().await;
}

#[tokio::test]
async fn a_monitor_may_not_publish_or_sync() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let from = addr(&mut monitor).await;
    next_line(&mut monitor).await;
    assert_eq!(
        monitor.call(&["PUBLISH", "ch", "x"]).await,
        err("ERR Replica can't interact with the keyspace")
    );
    // `PSYNC` and `SYNC` are ignored, without a reply or a line.
    monitor
        .send_many(&[&["PSYNC", "?", "-1"], &["SYNC"], &["PING"]])
        .await;
    assert_eq!(monitor.reply().await, simple("PONG"));
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"PING\"")
    );
    monitor.finish().await;
}

#[tokio::test]
async fn an_exec_refused_for_its_arity_is_shown() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let mut client = Client::connect(port).await;
    let from = addr(&mut client).await;
    next_line(&mut monitor).await;
    let abort = err(
        "EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command",
    );
    assert_eq!(client.call(&["EXEC", "x"]).await, abort);
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"EXEC\" \"x\"")
    );
    assert_eq!(client.call(&["MULTI"]).await, ok());
    next_line(&mut monitor).await;
    assert_eq!(client.call(&["EXEC", "x"]).await, abort);
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"EXEC\" \"x\"")
    );
    monitor.finish().await;
}

#[tokio::test]
async fn an_exec_refused_by_noauth_or_subscribed_mode_aborts_and_is_shown() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    // As in Redis 8.12, a subscribed RESP2 client's `EXEC` aborts.
    let mut subscriber = Client::connect(port).await;
    let from = addr(&mut subscriber).await;
    next_line(&mut monitor).await;
    let reply = subscriber.call(&["SUBSCRIBE", "ch"]).await;
    assert_eq!(reply, array(vec![bulk("subscribe"), bulk("ch"), int(1)]));
    assert_eq!(
        subscriber.call(&["EXEC"]).await,
        err(
            "EXECABORT Transaction discarded because of: Can't execute 'exec': only \
             (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
        )
    );
    for expected in ["SUBSCRIBE\" \"ch\"", "EXEC\""] {
        assert_eq!(
            next_line(&mut monitor).await,
            format!("[0 {from}] \"{expected}")
        );
    }
    // Other refused commands are not shown: the next line is the `EXEC`
    // below.
    let reply = subscriber.call(&["GET", "k"]).await;
    assert!(matches!(reply, Value::Error(e) if e.starts_with("ERR Can't execute 'get'")));
    // So is an unauthenticated one's, and the client still runs `AUTH`.
    let mut admin = Client::connect(port).await;
    assert_eq!(
        admin.call(&["ACL", "SETUSER", "default", ">pw"]).await,
        ok()
    );
    let mut client = Client::connect(port).await;
    assert_eq!(
        client.call(&["EXEC"]).await,
        err("EXECABORT Transaction discarded because of: NOAUTH Authentication required.")
    );
    let line = next_line(&mut monitor).await;
    let (from, command) = line.split_once("] ").unwrap();
    assert!(from.starts_with("[0 "), "{line}");
    assert_eq!(command, "\"EXEC\"");
    assert_eq!(
        client.call(&["GET", "k"]).await,
        err("NOAUTH Authentication required.")
    );
    assert_eq!(client.call(&["AUTH", "pw"]).await, ok());
    let line = next_line(&mut monitor).await;
    assert!(line.ends_with("] \"AUTH\" \"(redacted)\""), "{line}");
    monitor.finish().await;
}

#[tokio::test]
async fn reset_ends_both_monitoring_and_subscriptions() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    assert_eq!(
        monitor.call(&["SUBSCRIBE", "ch"]).await,
        array(vec![bulk("subscribe"), bulk("ch"), int(1)])
    );
    next_line(&mut monitor).await;
    assert_eq!(monitor.call(&["RESET"]).await, simple("RESET"));
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["PUBLISH", "ch", "z"]).await, int(0));
    // Neither the message nor any line comes before this reply.
    assert_eq!(monitor.call(&["PING"]).await, simple("PONG"));
    let Value::Bulk(info) = monitor.call(&["CLIENT", "INFO"]).await else {
        panic!("CLIENT INFO did not reply with a bulk string");
    };
    assert!(info.contains(" flags=N "), "{info}");
    monitor.finish().await;
}

/// A monitor that runs a command that blocks, `WAIT` or `WAITAOF`, the
/// only ones that may block for a monitor, is shown that command once it
/// blocks, then what other clients run meanwhile, and only then gets the
/// reply, as Redis 8.12's `call` feeds monitors once the command has
/// blocked. One that does not block replies first, then shows the line.
#[tokio::test]
async fn a_monitor_that_blocks_is_shown_its_command_before_the_reply() {
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let from = addr(&mut monitor).await;
    next_line(&mut monitor).await;
    let Value::Integer(id) = monitor.call(&["CLIENT", "ID"]).await else {
        panic!("CLIENT ID did not reply with an integer");
    };
    next_line(&mut monitor).await;
    let mut other = Client::connect(port).await;
    let other_from = addr(&mut other).await;
    next_line(&mut monitor).await;

    let ok_waitaof = array(vec![int(0), int(0)]);
    for (command, reply) in [
        (&["WAIT", "1", "0"][..], int(0)),
        (&["WAITAOF", "0", "1", "0"], ok_waitaof),
    ] {
        monitor.send_many(&[&["PING"], command]).await;
        assert_eq!(monitor.reply().await, simple("PONG"));
        assert_eq!(
            next_line(&mut monitor).await,
            format!("[0 {from}] \"PING\"")
        );
        let quoted: Vec<String> = command.iter().map(|arg| format!("\"{arg}\"")).collect();
        let shown = format!("[0 {from}] {}", quoted.join(" "));
        assert_eq!(next_line(&mut monitor).await, shown);
        other.wait_until_blocked(id).await;
        assert_eq!(other.call(&["SET", "k", "v"]).await, ok());
        assert_eq!(
            next_line(&mut monitor).await,
            format!("[0 {other_from}] \"SET\" \"k\" \"v\"")
        );
        let id = id.to_string();
        assert_eq!(other.call(&["CLIENT", "UNBLOCK", &id]).await, int(1));
        assert_eq!(monitor.reply().await, reply);
    }

    // Satisfied at once, so it never blocks.
    assert_eq!(monitor.call(&["WAIT", "0", "0"]).await, int(0));
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"WAIT\" \"0\" \"0\"")
    );
    monitor.finish().await;
}

/// A monitor that passes its output limit while it blocks is closed at
/// once, as Redis closes a client once its output passes the limit, not
/// once its command ends.
#[tokio::test]
async fn a_monitor_that_blocks_is_closed_once_it_passes_its_limit() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    assert_eq!(
        admin
            .call(&[
                "CONFIG",
                "SET",
                "client-output-buffer-limit",
                "normal 1mb 0 0"
            ])
            .await,
        ok()
    );
    let mut monitor = monitor(port).await;
    let from = addr(&mut monitor).await;
    next_line(&mut monitor).await;
    let Value::Integer(id) = monitor.call(&["CLIENT", "ID"]).await else {
        panic!("CLIENT ID did not reply with an integer");
    };
    next_line(&mut monitor).await;
    // Never satisfied, so it would block forever.
    monitor.send(&["WAIT", "1", "0"]).await;
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"WAIT\" \"1\" \"0\"")
    );
    admin.wait_until_blocked(id).await;
    let value = "x".repeat(2 << 20);
    assert_eq!(admin.call(&["SET", "k", &value]).await, ok());
    let (rest, _) = monitor.read_to_close().await;
    assert!(rest.len() < value.len(), "{} bytes", rest.len());
}

#[tokio::test]
async fn lines_written_before_a_wait_do_not_count_toward_a_later_limit() {
    // Past the pubsub hard limit of 32 MiB that `SUBSCRIBE` applies.
    let value = "x".repeat(33 << 20);
    let port = common::start_server(None);
    let mut monitor = monitor(port).await;
    let from = addr(&mut monitor).await;
    next_line(&mut monitor).await;
    // Neither `CLIENT LIST` nor `CLIENT UNBLOCK` is shown to monitors.
    let mut admin = Client::connect(port).await;
    let Value::Integer(id) = monitor.call(&["CLIENT", "ID"]).await else {
        panic!("CLIENT ID did not reply with an integer");
    };
    let id = id.to_string();
    next_line(&mut monitor).await;
    // `WAIT` with no replica blocks until it is unblocked below, once the
    // reads have taken what was written before it and the server counts
    // none of it as unwritten, so that with I/O threads too, only what was
    // held could still count.
    monitor
        .send_many(&[&["ECHO", &value], &["WAIT", "1", "0"], &["SUBSCRIBE", "ch"]])
        .await;
    // Read by length, and compared without printing such a long value.
    // On a loaded machine, taking in and quoting so long a value may hold
    // up each reply for a while.
    let limit = Duration::from_secs(30);
    let reply = format!("${}\r\n{value}\r\n", value.len());
    assert!(monitor.read_exact_within(reply.len(), limit).await == reply.as_bytes());
    // After the time, of a fixed width.
    let line = format!(" [0 {from}] \"ECHO\" \"{value}\"\r\n");
    let got = monitor
        .read_exact_within("+1796974345.801727".len() + line.len(), limit)
        .await;
    assert!(got.ends_with(line.as_bytes()));
    // The line for the `WAIT` comes once it blocks, before its reply. Its
    // time is when it began to block, which on a loaded machine may be
    // too long ago for `next_line`.
    let Value::String(wait) = monitor.reply().await else {
        panic!("a monitor line is a simple string");
    };
    let shown = format!(" [0 {from}] \"WAIT\" \"1\" \"0\"");
    assert!(wait.ends_with(&shown), "{wait}");
    wait_for_omem_zero(&mut admin, &id).await;
    assert_eq!(admin.call(&["CLIENT", "UNBLOCK", &id]).await, int(1));
    assert_eq!(monitor.reply().await, int(0));
    assert_eq!(
        monitor.reply().await,
        array(vec![bulk("subscribe"), bulk("ch"), int(1)])
    );
    assert_eq!(
        next_line(&mut monitor).await,
        format!("[0 {from}] \"SUBSCRIBE\" \"ch\"")
    );
    assert_eq!(monitor.call(&["RESET"]).await, simple("RESET"));
    monitor.finish().await;
}

/// A replica's monitors see the commands it applies from its leader's
/// stream, from the leader's address, as a Redis 8.12 replica shows its
/// master client's: those that run, in the order they run, but not
/// `REPLCONF`, nor those refused before they run.
#[tokio::test]
async fn a_replica_shows_the_commands_it_applies_from_its_leader() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let from = leader.local_addr().unwrap().to_string();
    let port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let accepted = tokio::time::timeout(std::time::Duration::from_secs(5), leader.accept());
    let mut conn = Client::from(accepted.await.expect("the replica connects").unwrap().0);
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n+FULLRESYNC 0123 100\r\n".to_vec();
    burst.extend(format!("${}\r\n", RDB.len()).as_bytes());
    burst.extend(RDB);
    burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.raw_write(&burst).await;
    conn.read_until(&common::ack("100")).await;

    let mut monitor = monitor(port).await;
    let stream: &[&[&str]] = &[
        &["PING"],
        &["SET", "k", "v"],
        &["SELECT", "2"],
        &["SELECT", "99"],
        &["SET", "a", "b"],
        &["MULTI"],
        &["SET", "x", "1"],
        &["INCR", "x"],
        &["EXEC"],
        &["REPLCONF", "GETACK", "*"],
        &["NOSUCH"],
        &["GET"],
        &["MULTI"],
        &["NOSUCH"],
        &["SET", "y", "1"],
        &["EXEC"],
        &["EXEC", "x"],
        &["DISCARD"],
        &["MULTI"],
        &["WATCH", "k"],
        &["MULTI"],
        &["GET"],
        &["EXEC", "x"],
        &["AUTH", "pw"],
        &["ECHO", "done"],
    ];
    let bytes: Vec<u8> = stream.iter().flat_map(|command| encode(command)).collect();
    conn.raw_write(&bytes).await;
    for line in [
        "[0 {}] \"PING\"",
        "[0 {}] \"SET\" \"k\" \"v\"",
        "[2 {}] \"SELECT\" \"2\"",
        "[2 {}] \"SELECT\" \"99\"",
        "[2 {}] \"SET\" \"a\" \"b\"",
        "[2 {}] \"MULTI\"",
        "[2 {}] \"SET\" \"x\" \"1\"",
        "[2 {}] \"INCR\" \"x\"",
        "[2 {}] \"EXEC\"",
        "[2 {}] \"MULTI\"",
        "[2 {}] \"EXEC\"",
        "[2 {}] \"EXEC\" \"x\"",
        "[2 {}] \"DISCARD\"",
        "[2 {}] \"MULTI\"",
        "[2 {}] \"WATCH\" \"k\"",
        "[2 {}] \"MULTI\"",
        "[2 {}] \"EXEC\" \"x\"",
        "[2 {}] \"AUTH\" \"(redacted)\"",
        "[2 {}] \"ECHO\" \"done\"",
    ] {
        assert_eq!(next_line(&mut monitor).await, line.replace("{}", &from));
    }
    monitor.finish().await;
}
