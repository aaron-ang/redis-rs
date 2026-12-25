//! `CONFIG GET`, `CONFIG SET` and `CONFIG HELP`, with Redis 8.12's replies
//! and errors.

use crate::common;

use std::time::Duration;

use common::{array, bulk, err, int, ok, simple, Client, Value};
use redis_rs::AppendFsync;

fn pairs(items: &[&str]) -> common::Value {
    array(items.iter().map(|item| bulk(item)).collect())
}

fn set_failed(name: &str, reason: &str) -> common::Value {
    err(&format!(
        "ERR CONFIG SET failed (possibly related to argument '{name}') - {reason}"
    ))
}

#[tokio::test]
async fn get_echoes_a_name_and_matches_a_pattern() {
    let mut c = Client::connect(common::start_server(None)).await;
    // A name is shown as given, an alias too.
    assert_eq!(
        c.call(&["CONFIG", "GET", "REPL-PING-SLAVE-PERIOD"]).await,
        pairs(&["REPL-PING-SLAVE-PERIOD", "10"])
    );
    // A pattern matches names and aliases.
    assert_eq!(
        c.call(&["CONFIG", "GET", "repl-ping-*"]).await,
        pairs(&[
            "repl-ping-replica-period",
            "10",
            "repl-ping-slave-period",
            "10"
        ])
    );
    // Each name once, however often it matches.
    assert_eq!(
        c.call(&["CONFIG", "GET", "slowlog-m*", "SLOWLOG-MAX-LEN"])
            .await,
        pairs(&["slowlog-max-len", "128"])
    );
    assert_eq!(
        c.call(&["CONFIG", "GET", "slowlog-*"]).await,
        pairs(&[
            "slowlog-entry-max-argc",
            "32",
            "slowlog-entry-max-string-len",
            "128",
            "slowlog-log-slower-than",
            "10000",
            "slowlog-max-len",
            "128",
        ])
    );
    assert_eq!(
        c.call(&[
            "CONFIG",
            "GET",
            "latency-monitor-threshold",
            "latency-tracking",
            "off-cpu-tracking"
        ])
        .await,
        pairs(&[
            "latency-monitor-threshold",
            "0",
            "latency-tracking",
            "yes",
            "off-cpu-tracking",
            "yes"
        ])
    );
    assert_eq!(
        c.call(&["CONFIG", "GET", "auto-aof-rewrite-*"]).await,
        pairs(&[
            "auto-aof-rewrite-min-size",
            "67108864",
            "auto-aof-rewrite-percentage",
            "100"
        ])
    );
    assert_eq!(c.call(&["CONFIG", "GET", "nosuch"]).await, array(vec![]));
    c.finish().await;
}

#[tokio::test]
async fn set_changes_every_setting_or_none() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&[
            "CONFIG",
            "SET",
            "SLOWLOG-MAX-LEN",
            "7",
            "latency-monitor-threshold",
            "5",
            "latency-tracking",
            "NO"
        ])
        .await,
        ok()
    );
    assert_eq!(
        c.call(&["CONFIG", "GET", "slowlog-max-len", "latency-*"])
            .await,
        pairs(&[
            "slowlog-max-len",
            "7",
            "latency-monitor-threshold",
            "5",
            "latency-tracking",
            "no"
        ])
    );
    // The value that fails names the setting; the one before it is not set.
    assert_eq!(
        c.call(&[
            "CONFIG",
            "SET",
            "slowlog-max-len",
            "5",
            "SLOWLOG-LOG-SLOWER-THAN",
            "x"
        ])
        .await,
        set_failed(
            "slowlog-log-slower-than",
            "argument couldn't be parsed into an integer"
        )
    );
    assert_eq!(
        c.call(&["CONFIG", "GET", "slowlog-max-len"]).await,
        pairs(&["slowlog-max-len", "7"])
    );
    c.finish().await;
}

#[tokio::test]
async fn set_refuses_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    let arity = err("ERR wrong number of arguments for 'config|set' command");
    assert_eq!(c.call(&["CONFIG", "SET", "slowlog-max-len"]).await, arity);
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-max-len", "1", "x"])
            .await,
        arity
    );
    // Names are checked first, in order, then values.
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-max-len", "x", "nosuch", "1"])
            .await,
        err("ERR Unknown option or number of arguments for CONFIG SET - 'nosuch'")
    );
    assert_eq!(
        c.call(&["CONFIG", "SET", "no\r\nsuch", "1"]).await,
        err("ERR Unknown option or number of arguments for CONFIG SET - 'no  such'")
    );
    for (name, value, expected) in [
        (
            "slowlog-max-len",
            "9223372036854775808",
            "argument couldn't be parsed into an integer",
        ),
        (
            "slowlog-max-len",
            " 5",
            "argument couldn't be parsed into an integer",
        ),
        (
            "slowlog-max-len",
            "5k",
            "argument couldn't be parsed into an integer",
        ),
        (
            "slowlog-max-len",
            "-1",
            "argument must be between 0 and 9223372036854775807 inclusive",
        ),
        (
            "slowlog-log-slower-than",
            "-2",
            "argument must be between -1 and 9223372036854775807 inclusive",
        ),
        (
            "latency-monitor-threshold",
            "-1",
            "argument must be between 0 and 9223372036854775807 inclusive",
        ),
        (
            "slowlog-entry-max-string-len",
            "0",
            "argument must be between 1 and 9223372036854775807 inclusive",
        ),
        (
            "slowlog-entry-max-argc",
            "2147483648",
            "argument must be between 2 and 2147483647 inclusive",
        ),
        (
            "latency-tracking",
            "maybe",
            "argument must be 'yes' or 'no'",
        ),
        ("dir", "/tmp", "can't set protected config"),
        ("databases", "4", "can't set immutable config"),
        ("appendfilename", "x", "can't set immutable config"),
    ] {
        assert_eq!(
            c.call(&["CONFIG", "SET", name, value]).await,
            set_failed(name, expected),
            "{name} {value}"
        );
    }
    // A repeat, by any of its names, is named as given.
    assert_eq!(
        c.call(&[
            "CONFIG",
            "SET",
            "slowlog-max-len",
            "1",
            "SLOWLOG-MAX-LEN",
            "2"
        ])
        .await,
        set_failed("SLOWLOG-MAX-LEN", "duplicate parameter")
    );
    c.finish().await;
}

#[tokio::test]
async fn help_lists_the_subcommands() {
    let mut c = Client::connect(common::start_server(None)).await;
    let help = [
        "CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "GET <pattern>",
        "    Return parameters matching the glob-like <pattern> and their values.",
        "SET <directive> <value>",
        "    Set the configuration <directive> to <value>.",
        "RESETSTAT",
        "    Reset statistics reported by the INFO command.",
        "REWRITE",
        "    Rewrite the configuration file.",
        "HELP",
        "    Print this help.",
    ];
    assert_eq!(
        c.call(&["CONFIG", "HELP"]).await,
        array(help.iter().map(|line| simple(line)).collect())
    );
    c.finish().await;
}

/// Each `MEMORY_CONFIG` value parses as Redis' `memtoull` reads it, and
/// each fails with Redis 8.12's words: a negative or malformed amount is
/// not a memory value, while one with no digits counts as 0 and one too
/// large for 64 bits as `ULLONG_MAX`, which the bounds then refuse.
#[tokio::test]
async fn memory_settings_parse_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    for (name, value, shown) in [
        // Less than 16 KiB counts as 16 KiB.
        ("repl-backlog-size", "1", "16384"),
        ("repl-backlog-size", "1mb", "1048576"),
        ("repl-backlog-size", "2MB", "2097152"),
        ("repl-backlog-size", "3k", "16384"),
        ("repl-backlog-size", "100kb", "102400"),
        ("proto-max-bulk-len", "1mb", "1048576"),
        ("proto-max-bulk-len", "2G", "2000000000"),
        ("proto-max-bulk-len", "536870912", "536870912"),
        ("auto-aof-rewrite-min-size", "0", "0"),
        ("auto-aof-rewrite-min-size", "1k", "1000"),
        ("auto-aof-rewrite-min-size", "64mb", "67108864"),
    ] {
        assert_eq!(
            c.call(&["CONFIG", "SET", name, value]).await,
            ok(),
            "{name} {value}"
        );
        assert_eq!(
            c.call(&["CONFIG", "GET", name]).await,
            pairs(&[name, shown]),
            "{name} {value}"
        );
    }
    let between_1 = "argument must be between 1 and 9223372036854775807 inclusive";
    for (name, value, expected) in [
        (
            "repl-backlog-size",
            "abc",
            "argument must be a memory value",
        ),
        ("repl-backlog-size", "-1", "argument must be a memory value"),
        (
            "repl-backlog-size",
            "1.5mb",
            "argument must be a memory value",
        ),
        (
            "repl-backlog-size",
            "1tb",
            "argument must be a memory value",
        ),
        ("repl-backlog-size", "18446744073709551615", between_1),
        ("repl-backlog-size", "99999999999999999999", between_1),
        ("repl-backlog-size", "mb", between_1),
        ("repl-backlog-size", "", between_1),
        ("repl-backlog-size", "0", between_1),
        (
            "proto-max-bulk-len",
            "1000",
            "argument must be between 1048576 and 9223372036854775807 inclusive",
        ),
        (
            "auto-aof-rewrite-min-size",
            "-1",
            "argument must be a memory value",
        ),
    ] {
        assert_eq!(
            c.call(&["CONFIG", "SET", name, value]).await,
            set_failed(name, expected),
            "{name} {value:?}"
        );
    }
    // A failed set keeps the value.
    assert_eq!(
        c.call(&["CONFIG", "GET", "repl-backlog-size"]).await,
        pairs(&["repl-backlog-size", "102400"])
    );
    c.finish().await;
}

/// `appendfsync` and `repl-diskless-load` take their values in any case
/// and show them in lower case; `repl-timeout` and `auto-aof-rewrite-percentage` take
/// Redis' ranges.
#[tokio::test]
async fn policy_and_integer_settings_take_redis_values() {
    let mut c = Client::connect(common::start_server(None)).await;
    for (name, value, shown) in [
        ("appendfsync", "ALWAYS", "always"),
        ("appendfsync", "no", "no"),
        ("appendfsync", "EverySec", "everysec"),
        ("repl-diskless-load", "FLUSHDB", "flushdb"),
        ("repl-diskless-load", "on-empty-db", "on-empty-db"),
        ("repl-diskless-load", "disabled", "disabled"),
        ("repl-timeout", "1", "1"),
        ("repl-timeout", "2147483647", "2147483647"),
        ("repl-timeout", "60", "60"),
        ("auto-aof-rewrite-percentage", "0", "0"),
        ("auto-aof-rewrite-percentage", "2147483647", "2147483647"),
        ("auto-aof-rewrite-percentage", "100", "100"),
    ] {
        assert_eq!(
            c.call(&["CONFIG", "SET", name, value]).await,
            ok(),
            "{name} {value}"
        );
        assert_eq!(
            c.call(&["CONFIG", "GET", name]).await,
            pairs(&[name, shown]),
            "{name} {value}"
        );
    }
    for (name, value, expected) in [
        (
            "appendfsync",
            "x",
            "argument(s) must be one of the following: everysec, always, no",
        ),
        // Valkey's name for Redis' `flushdb`.
        (
            "repl-diskless-load",
            "flush-before-load",
            "argument(s) must be one of the following: disabled, on-empty-db, swapdb, flushdb",
        ),
        (
            "repl-timeout",
            "0",
            "argument must be between 1 and 2147483647 inclusive",
        ),
        (
            "repl-timeout",
            "1k",
            "argument couldn't be parsed into an integer",
        ),
        (
            "auto-aof-rewrite-percentage",
            "-1",
            "argument must be between 0 and 2147483647 inclusive",
        ),
        (
            "auto-aof-rewrite-percentage",
            "2147483648",
            "argument must be between 0 and 2147483647 inclusive",
        ),
    ] {
        assert_eq!(
            c.call(&["CONFIG", "SET", name, value]).await,
            set_failed(name, expected),
            "{name} {value}"
        );
    }
    c.finish().await;
}

/// The fsync policy changes for the AOF already open, as in Redis: the
/// bytes `no` left unfsynced are fsynced at once on a switch to `always`,
/// and within a second on one to `everysec`, with no write after, as
/// `WAITAOF` sees.
#[tokio::test]
async fn appendfsync_changes_the_open_aof() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_with_aof_dir(None, dir.path().to_owned(), AppendFsync::No);
    let mut c = Client::connect(port).await;
    let counts = |local, replicas| array(vec![int(local), int(replicas)]);
    assert_eq!(c.call(&["SET", "a", "1"]).await, ok());
    assert_eq!(c.call(&["WAITAOF", "1", "0", "100"]).await, counts(0, 0));
    assert_eq!(
        c.call(&["CONFIG", "SET", "appendfsync", "always"]).await,
        ok()
    );
    assert_eq!(c.call(&["WAITAOF", "1", "0", "0"]).await, counts(1, 0));
    assert_eq!(c.call(&["SET", "b", "1"]).await, ok());
    assert_eq!(c.call(&["WAITAOF", "1", "0", "0"]).await, counts(1, 0));

    assert_eq!(c.call(&["CONFIG", "SET", "appendfsync", "no"]).await, ok());
    assert_eq!(c.call(&["SET", "c", "1"]).await, ok());
    assert_eq!(c.call(&["WAITAOF", "1", "0", "1500"]).await, counts(0, 0));
    assert_eq!(
        c.call(&["CONFIG", "SET", "appendfsync", "everysec"]).await,
        ok()
    );
    assert_eq!(c.call(&["WAITAOF", "1", "0", "3000"]).await, counts(1, 0));
    assert_eq!(c.call(&["SET", "d", "1"]).await, ok());
    assert_eq!(c.call(&["WAITAOF", "1", "0", "3000"]).await, counts(1, 0));
    c.finish().await;
}

async fn info_field(c: &mut Client, section: &str, field: &str) -> String {
    let Value::Bulk(info) = c.call(&["INFO", section]).await else {
        panic!("INFO is a bulk string");
    };
    let prefix = format!("{field}:");
    info.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("no {field} in {info}"))
        .to_owned()
}

/// A replica that has synced, from a leader on `port` that sends it
/// everything after.
async fn fake_replica(port: u16) -> Client {
    let mut replica = Client::connect(port).await;
    replica
        .send_many(&[
            &["PING"],
            &["REPLCONF", "listening-port", "1"],
            &["REPLCONF", "capa", "psync2"],
            &["PSYNC", "?", "-1"],
        ])
        .await;
    replica.read_until(b"FULLRESYNC").await;
    replica
}

/// `repl-backlog-size` resizes the backlog there is, as Redis'
/// `resizeReplicationBacklog`, dropping its oldest bytes past the new
/// size, which `INFO` then shows.
#[tokio::test]
async fn repl_backlog_size_resizes_the_backlog() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let _replica = fake_replica(port).await;
    let value = "x".repeat(10_000);
    for i in 0..30 {
        assert_eq!(c.call(&["SET", &format!("k{i}"), &value]).await, ok());
    }
    let held: usize = info_field(&mut c, "replication", "repl_backlog_histlen")
        .await
        .parse()
        .unwrap();
    assert!(held > 300_000, "{held}");

    assert_eq!(
        c.call(&["CONFIG", "SET", "repl-backlog-size", "16kb"])
            .await,
        ok()
    );
    assert_eq!(
        info_field(&mut c, "replication", "repl_backlog_size").await,
        "16384"
    );
    let held: usize = info_field(&mut c, "replication", "repl_backlog_histlen")
        .await
        .parse()
        .unwrap();
    // It keeps at least the size, but drops what lies past it, a whole
    // block of the stream at a time.
    assert!((16_384..100_000).contains(&held), "{held}");
    // From one reply, so no ping moves the offset in between.
    let Value::Bulk(info) = c.call(&["INFO", "replication"]).await else {
        panic!("INFO is a bulk string");
    };
    let field = |name: &str| -> usize {
        let prefix = format!("{name}:");
        info.lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .unwrap()
            .parse()
            .unwrap()
    };
    let (first, held, offset) = (
        field("repl_backlog_first_byte_offset"),
        field("repl_backlog_histlen"),
        field("master_repl_offset"),
    );
    assert_eq!(first + held, offset + 1);
    c.finish().await;
}

/// `repl-timeout` applies to a replica already connected, which is
/// dropped once it has gone that long without acknowledging.
#[tokio::test]
async fn repl_timeout_applies_to_a_connected_replica() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut replica = fake_replica(port).await;
    assert_eq!(c.call(&["CONFIG", "SET", "repl-timeout", "1"]).await, ok());
    let start = tokio::time::Instant::now();
    let _ = tokio::time::timeout(Duration::from_secs(10), replica.read_to_close())
        .await
        .expect("the replica is dropped after the new timeout");
    assert!(start.elapsed() < Duration::from_secs(5));
    c.finish().await;
}

/// `proto-max-bulk-len` applies to connections already open, even one
/// waiting for its next request, and to the strings writes make.
#[tokio::test]
async fn proto_max_bulk_len_applies_to_open_connections() {
    const MIB: usize = 1024 * 1024;
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut idle = Client::connect(port).await;
    let mut other = Client::connect(port).await;
    // Each has been read from, and waits for its next request.
    assert_eq!(idle.call(&["PING"]).await, simple("PONG"));
    assert_eq!(other.call(&["PING"]).await, simple("PONG"));
    assert_eq!(
        c.call(&["CONFIG", "SET", "proto-max-bulk-len", "1mb"])
            .await,
        ok()
    );
    let header = format!("*2\r\n$4\r\nECHO\r\n${}\r\n", MIB + 1);
    idle.raw_write(header.as_bytes()).await;
    assert_eq!(
        idle.reply().await,
        err("ERR Protocol error: invalid bulk length")
    );
    let (_, end) = idle.read_to_close().await;
    assert!(end.is_ok(), "{end:?}");
    assert_eq!(
        other.call(&["SETRANGE", "k", &MIB.to_string(), "x"]).await,
        err("ERR string exceeds maximum allowed size (proto-max-bulk-len)")
    );
    // Raised again, it takes the longer bulk.
    assert_eq!(
        c.call(&["CONFIG", "SET", "proto-max-bulk-len", "2mb"])
            .await,
        ok()
    );
    let value = "x".repeat(MIB + 1);
    assert_eq!(other.call(&["ECHO", &value]).await, bulk(&value));
    c.finish().await;
    other.finish().await;
}

/// `auto-aof-rewrite-min-size` and `-percentage` apply to the next check
/// of the server's cron.
#[tokio::test]
async fn auto_aof_rewrite_settings_apply_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_with_aof_dir(None, dir.path().to_owned(), AppendFsync::No);
    let mut c = Client::connect(port).await;
    let value = "x".repeat(200);
    assert_eq!(c.call(&["SET", "a", &value]).await, ok());
    // Under the default 64 MiB, and then never with a percentage of 0.
    assert_eq!(
        c.call(&[
            "CONFIG",
            "SET",
            "auto-aof-rewrite-percentage",
            "0",
            "auto-aof-rewrite-min-size",
            "100"
        ])
        .await,
        ok()
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(info_field(&mut c, "persistence", "aof_rewrites").await, "0");
    assert_eq!(
        c.call(&["CONFIG", "SET", "auto-aof-rewrite-percentage", "100"])
            .await,
        ok()
    );
    for _ in 0..100 {
        if info_field(&mut c, "persistence", "aof_rewrites").await == "1" {
            c.finish().await;
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no rewrite started");
}

const OBUF: &str = "client-output-buffer-limit";

/// `client-output-buffer-limit`'s value as `CONFIG GET` shows it.
async fn output_limits(c: &mut Client) -> Value {
    c.call(&["CONFIG", "GET", OBUF]).await
}

/// `client-output-buffer-limit` reads as Redis 8.12's
/// `updateClientOutputBufferLimit` reads it, from a value split at each
/// space, and shows each class, the replica one as `slave`.
#[tokio::test]
async fn client_output_buffer_limit_parses_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    let default = "normal 0 0 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60";
    assert_eq!(output_limits(&mut c).await, pairs(&[OBUF, default]));
    for value in [
        "normal",
        "normal 1 2",
        "normal 1 2 3 slave",
        "normal 1 2 3 4",
    ] {
        assert_eq!(
            c.call(&["CONFIG", "SET", OBUF, value]).await,
            set_failed(
                OBUF,
                "Wrong number of arguments in buffer limit configuration."
            ),
            "{value}"
        );
    }
    for value in ["master 1 2 3", "nosuch 1 2 3", "normal 1 2 3 monitor 1 2 3"] {
        assert_eq!(
            c.call(&["CONFIG", "SET", OBUF, value]).await,
            set_failed(
                OBUF,
                "Invalid client class specified in buffer limit configuration."
            ),
            "{value}"
        );
    }
    for value in [
        "normal x 2 3",
        "normal 1 -2 3",
        "normal 1 2 -3",
        "normal 1 2 3x",
        "normal 1 2 x",
        "normal 1 2 9223372036854775807",
        "normal 1 2 3 pubsub 1 2 -1",
    ] {
        assert_eq!(
            c.call(&["CONFIG", "SET", OBUF, value]).await,
            set_failed(
                OBUF,
                "Error in hard, soft or soft_seconds setting in buffer limit configuration."
            ),
            "{value}"
        );
    }
    // A value refused in part changes nothing.
    assert_eq!(output_limits(&mut c).await, pairs(&[OBUF, default]));
    for (value, shown) in [
        // Nothing to set.
        ("", default),
        // A later group for a class wins, by either name.
        (
            "replica 1gb 2k 7 slave 3 4 5",
            "normal 0 0 0 slave 3 4 5 pubsub 33554432 8388608 60",
        ),
        (
            "NORMAL 10 20 30",
            "normal 10 20 30 slave 3 4 5 pubsub 33554432 8388608 60",
        ),
        // An amount past 64 bits saturates.
        (
            "pubsub 99999999999999999999 1 +3",
            "normal 10 20 30 slave 3 4 5 pubsub 18446744073709551615 1 3",
        ),
        // A double space is an empty argument, which is 0.
        (
            "normal  1 2",
            "normal 0 1 2 slave 3 4 5 pubsub 18446744073709551615 1 3",
        ),
    ] {
        assert_eq!(
            c.call(&["CONFIG", "SET", OBUF, value]).await,
            ok(),
            "{value}"
        );
        assert_eq!(
            output_limits(&mut c).await,
            pairs(&[OBUF, shown]),
            "{value}"
        );
    }
    c.finish().await;
}

/// A client whose socket takes little, so its output waits in the server.
async fn slow_reader(port: u16) -> Client {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    socket
        .connect(([127, 0, 0, 1], port).into())
        .await
        .unwrap()
        .into()
}

/// A lowered pubsub limit closes a subscriber that falls behind past it,
/// long before the default 32 MiB.
#[tokio::test]
async fn a_lowered_pubsub_limit_closes_a_subscriber() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["CONFIG", "SET", OBUF, "pubsub 1mb 0 0"]).await,
        ok()
    );
    let mut sub = slow_reader(port).await;
    assert_eq!(
        sub.call(&["SUBSCRIBE", "ch"]).await,
        array(vec![bulk("subscribe"), bulk("ch"), int(1)])
    );
    let payload = "x".repeat(1024 * 1024);
    let mut counts = Vec::new();
    for _ in 0..16 {
        let Value::Integer(n) = c.call(&["PUBLISH", "ch", &payload]).await else {
            panic!("PUBLISH replies with a count");
        };
        counts.push(n);
    }
    assert_eq!(counts.last(), Some(&0), "{counts:?}");
    let (received, _) = sub.read_to_close().await;
    assert!(received.len() < 16 * 1024 * 1024, "{}", received.len());
    c.finish().await;
}

/// A limit lowered below what an idle subscriber has waiting closes it,
/// though nothing more is published to it, as Redis' `clientsCron`
/// checks every client.
#[tokio::test]
async fn a_lowered_pubsub_limit_closes_an_idle_subscriber() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut sub = slow_reader(port).await;
    assert_eq!(
        sub.call(&["SUBSCRIBE", "ch"]).await,
        array(vec![bulk("subscribe"), bulk("ch"), int(1)])
    );
    let payload = "x".repeat(1024 * 1024);
    for _ in 0..8 {
        assert_eq!(c.call(&["PUBLISH", "ch", &payload]).await, int(1));
    }
    assert_eq!(
        c.call(&["CONFIG", "SET", OBUF, "pubsub 1mb 0 0"]).await,
        ok()
    );
    let closed = tokio::time::timeout(Duration::from_secs(10), sub.read_to_close()).await;
    let (received, _) = closed.expect("the subscriber is closed");
    assert!(received.len() < 8 * 1024 * 1024, "{}", received.len());
    c.finish().await;
}

/// The normal limit, which Redis sets none of by default, holds a monitor,
/// a normal client: one that falls behind past it is closed.
#[tokio::test]
async fn the_normal_limit_closes_a_monitor() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["CONFIG", "SET", OBUF, "normal 1mb 0 0"]).await,
        ok()
    );
    let mut monitor = slow_reader(port).await;
    assert_eq!(monitor.call(&["MONITOR"]).await, simple("OK"));
    let value = "x".repeat(1024 * 1024);
    for i in 0..16 {
        assert_eq!(c.call(&["SET", &format!("k{i}"), &value]).await, ok());
    }
    let closed = tokio::time::timeout(Duration::from_secs(10), monitor.read_to_close()).await;
    let (received, _) = closed.expect("the monitor is closed");
    assert!(received.len() < 16 * 1024 * 1024, "{}", received.len());
    c.finish().await;
}

/// A lowered replica limit, raised to `repl-backlog-size` as Redis raises
/// it, drops a replica that falls behind past it.
#[tokio::test]
async fn a_lowered_replica_limit_drops_a_replica() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let _replica = fake_replica(port).await;
    assert_eq!(
        c.call(&[
            "CONFIG",
            "SET",
            "repl-backlog-size",
            "16kb",
            OBUF,
            "replica 1 0 0"
        ])
        .await,
        ok()
    );
    let value = "x".repeat(1024 * 1024);
    for i in 0..32 {
        assert_eq!(c.call(&["SET", &format!("k{i}"), &value]).await, ok());
    }
    for _ in 0..100 {
        if info_field(&mut c, "replication", "connected_slaves").await == "0" {
            c.finish().await;
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the replica was not dropped");
}

/// A bad value at startup stops the server, with Redis' reason.
#[test]
fn client_output_buffer_limit_is_read_at_startup() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_redis-rs"))
        .args([
            "--port",
            "0",
            "--client-output-buffer-limit",
            "pubsub 1mb 2mb",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Wrong number of arguments in buffer limit configuration."),
        "{stderr}"
    );
}

/// What a new client that sends `commands` at once gets, with the normal
/// limit `limit`: `None` if it is closed before any reply, as Redis frees
/// it without them, else the bytes it reads within a while.
async fn under_normal_limit(port: u16, limit: &str, commands: &[&[&str]]) -> Option<usize> {
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["CONFIG", "SET", OBUF, limit]).await, ok());
    let mut client = Client::connect(port).await;
    client.send_many(commands).await;
    let mut received = 0;
    loop {
        let read = tokio::time::timeout(
            Duration::from_millis(500),
            client.read_some(Duration::from_secs(60)),
        );
        match read.await {
            // Open, with everything read.
            Err(_) => return Some(received),
            Ok(Ok(0) | Err(_)) => {
                assert_eq!(received, 0, "closed after some replies");
                return None;
            }
            Ok(Ok(n)) => received += n,
        }
    }
}

/// A normal client is held to the normal limit as Redis 8.12 holds it, as
/// a batch's replies are added, before any is written: output that fits
/// in the 16 KiB reply buffer counts as none, and past it all counts.
#[tokio::test]
async fn the_normal_limit_closes_a_client_as_redis_does() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for (key, len) in [("k10", 10_000), ("k100", 100_000)] {
        assert_eq!(c.call(&["SET", key, &"x".repeat(len)]).await, ok());
    }
    let get10: &[&str] = &["GET", "k10"];
    for (limit, commands, expected) in [
        ("normal 1kb 0 0", vec![&["GET", "k100"][..]], None),
        ("normal 20kb 0 0", vec![get10], Some(10_010)),
        ("normal 20kb 0 0", vec![get10; 3], None),
        ("normal 100 0 0", vec![get10], Some(10_010)),
        ("normal 100 0 0", vec![&["PING"][..]], Some(7)),
        ("normal 16384 0 0", vec![get10; 2], None),
        ("normal 3500 0 0", vec![get10; 2], None),
        ("normal 0 0 0", vec![get10; 3], Some(30_030)),
    ] {
        assert_eq!(
            under_normal_limit(port, limit, &commands).await,
            expected,
            "{limit} {}",
            commands.len()
        );
    }
    c.finish().await;
}

/// The normal clients `INFO` counts.
async fn connected_clients(c: &mut Client) -> usize {
    info_field(c, "clients", "connected_clients")
        .await
        .parse()
        .unwrap()
}

/// Wait for `INFO` to count `n` clients, and return how long it took.
async fn until_clients(c: &mut Client, n: usize) -> Duration {
    let start = tokio::time::Instant::now();
    while connected_clients(c).await != n {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "never {n} clients"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    start.elapsed()
}

/// A normal client that stays past the soft limit for longer than its
/// seconds is closed, though it sends nothing more, as Redis'
/// `clientsCron` closes it.
#[tokio::test]
async fn the_normal_soft_limit_closes_a_client_that_stays_past_it() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "k", &"x".repeat(100_000)]).await, ok());
    assert_eq!(
        c.call(&["CONFIG", "SET", OBUF, "normal 0 1mb 1"]).await,
        ok()
    );
    let mut client = slow_reader(port).await;
    // Accepted, so it is counted before it is closed.
    until_clients(&mut c, 2).await;
    client.send_many(&[&["GET", "k"][..]; 64]).await;
    let waited = until_clients(&mut c, 1).await;
    assert!(waited > Duration::from_millis(900), "{waited:?}");
    c.finish().await;
}

/// A normal limit lowered below what an idle client has waiting closes
/// it, as Redis' `clientsCron` checks every client.
#[tokio::test]
async fn a_lowered_normal_limit_closes_an_idle_client() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "k", &"x".repeat(100_000)]).await, ok());
    let mut client = slow_reader(port).await;
    until_clients(&mut c, 2).await;
    client.send_many(&[&["GET", "k"][..]; 64]).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(connected_clients(&mut c).await, 2);
    assert_eq!(
        c.call(&["CONFIG", "SET", OBUF, "normal 1mb 0 0"]).await,
        ok()
    );
    until_clients(&mut c, 1).await;
    c.finish().await;
}

const MMC: &str = "maxmemory-clients";

/// `maxmemory-clients` reads as Redis 8.12's `numericParseString` reads a
/// memory setting that takes a percentage: an amount of memory, which
/// wraps past `i64::MAX`, or else digits and a `%`, at most 100 of it,
/// and shows a percentage with its `%`.
#[tokio::test]
async fn maxmemory_clients_parses_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["CONFIG", "GET", MMC]).await, pairs(&[MMC, "0"]));
    let not_memory = "argument must be a memory or percent value";
    let over = "percentage argument must be less or equal to 100";
    for (value, shown) in [
        ("10%", Ok("10%")),
        ("100%", Ok("100%")),
        ("101%", Err(over)),
        ("0%", Ok("0")),
        ("-1", Err(not_memory)),
        ("-5%", Err(not_memory)),
        ("1k", Ok("1000")),
        ("128kb", Ok("131072")),
        ("x", Err(not_memory)),
        ("%", Err(not_memory)),
        ("5%%", Err(not_memory)),
        (" 5%", Err(not_memory)),
        ("+5%", Err(not_memory)),
        ("9223372036854775807", Ok("9223372036854775807")),
        ("9223372036854775808", Err(over)),
        ("18446744073709551615", Ok("1%")),
        ("18446744073709551616", Ok("1%")),
        ("1gb", Ok("1073741824")),
        ("0", Ok("0")),
    ] {
        let before = c.call(&["CONFIG", "GET", MMC]).await;
        let reply = c.call(&["CONFIG", "SET", MMC, value]).await;
        match shown {
            Ok(shown) => {
                assert_eq!(reply, ok(), "{value}");
                assert_eq!(
                    c.call(&["CONFIG", "GET", MMC]).await,
                    pairs(&[MMC, shown]),
                    "{value}"
                );
            }
            Err(reason) => {
                assert_eq!(reply, set_failed(MMC, reason), "{value}");
                assert_eq!(c.call(&["CONFIG", "GET", MMC]).await, before, "{value}");
            }
        }
    }
    c.finish().await;
}

/// Whether `client` stays open: it reads to the end of what was sent
/// it, and is open if it then goes quiet, not closed.
async fn stays_open(client: &mut Client) -> bool {
    loop {
        let read = tokio::time::timeout(
            Duration::from_millis(500),
            client.read_some(Duration::from_secs(60)),
        );
        match read.await {
            Err(_) => return true,
            Ok(Ok(0) | Err(_)) => return false,
            Ok(Ok(_)) => {}
        }
    }
}

/// A client whose output is more than `copies` of a 1 MB reply, copied
/// into its buffer as `GETRANGE` copies it, unread, with `CLIENT
/// NO-EVICT` on if `no_evict`, and a client that checks on it, which
/// `CLIENT NO-EVICT` keeps from being evicted itself.
async fn big_output(port: u16, copies: usize, no_evict: bool) -> (Client, Client) {
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["CLIENT", "NO-EVICT", "on"]).await, ok());
    assert_eq!(c.call(&["SET", "big", &"x".repeat(1_000_000)]).await, ok());
    let mut big = slow_reader(port).await;
    if no_evict {
        assert_eq!(big.call(&["CLIENT", "NO-EVICT", "on"]).await, ok());
    }
    big.send_many(&vec![&["GETRANGE", "big", "0", "-1"][..]; copies])
        .await;
    (c, big)
}

/// Wait for `INFO` to count `n` clients evicted, or, for none, give the
/// cron time to evict any first.
async fn until_evicted(c: &mut Client, n: usize) {
    if n == 0 {
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let start = tokio::time::Instant::now();
    while info_field(c, "stats", "evicted_clients").await != n.to_string() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "never {n} evicted"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A client past `maxmemory-clients` is evicted, as Redis' `evictClients`
/// evicts the largest first, and only until the clients are under it:
/// an idle client stays, and `INFO` counts one evicted.
#[tokio::test]
async fn a_client_past_maxmemory_clients_is_evicted() {
    let port = common::start_server(None);
    let mut idle = Client::connect(port).await;
    let (mut c, mut big) = big_output(port, 10, false).await;
    assert_eq!(info_field(&mut c, "stats", "evicted_clients").await, "0");
    assert_eq!(c.call(&["CONFIG", "SET", MMC, "3mb"]).await, ok());
    until_evicted(&mut c, 1).await;
    let _ = big.read_to_close().await;
    assert_eq!(idle.call(&["PING"]).await, simple("PONG"));
    assert_eq!(info_field(&mut c, "stats", "evicted_clients").await, "1");
    c.finish().await;
}

/// A client with `CLIENT NO-EVICT` on is not evicted, but its memory
/// still counts, so the others are evicted for it, as Redis evicts them.
#[tokio::test]
async fn a_client_with_no_evict_on_is_not_evicted() {
    let port = common::start_server(None);
    let mut idle = Client::connect(port).await;
    let (mut c, mut big) = big_output(port, 10, true).await;
    assert_eq!(c.call(&["CONFIG", "SET", MMC, "3mb"]).await, ok());
    until_evicted(&mut c, 1).await;
    let _ = idle.read_to_close().await;
    let replies = big.replies(10).await;
    assert!(replies
        .iter()
        .all(|reply| *reply == bulk(&"x".repeat(1_000_000))));
    c.finish().await;
}

/// A percentage is of `maxmemory`, and with no `maxmemory` is no limit.
#[tokio::test]
async fn maxmemory_clients_may_be_a_percentage_of_maxmemory() {
    let port = common::start_server(None);
    let (mut c, mut big) = big_output(port, 10, false).await;
    assert_eq!(c.call(&["CONFIG", "SET", MMC, "1%"]).await, ok());
    until_evicted(&mut c, 0).await;
    assert!(stays_open(&mut big).await);
    assert_eq!(c.call(&["CONFIG", "SET", MMC, "5%"]).await, ok());
    assert_eq!(c.call(&["CONFIG", "SET", "maxmemory", "100mb"]).await, ok());
    let (_, mut big) = big_output(port, 3, false).await;
    until_evicted(&mut c, 0).await;
    assert!(stays_open(&mut big).await);
    let (_, mut big) = big_output(port, 10, false).await;
    until_evicted(&mut c, 1).await;
    let _ = big.read_to_close().await;
    c.finish().await;
}
