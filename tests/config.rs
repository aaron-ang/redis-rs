//! `CONFIG GET`, `CONFIG SET` and `CONFIG HELP`, with Redis 8.12's replies
//! and errors.

mod common;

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

/// `appendfsync` takes its three policies in any case and shows them in
/// lower case; `repl-timeout` and `auto-aof-rewrite-percentage` take
/// Redis' ranges.
#[tokio::test]
async fn policy_and_integer_settings_take_redis_values() {
    let mut c = Client::connect(common::start_server(None)).await;
    for (name, value, shown) in [
        ("appendfsync", "ALWAYS", "always"),
        ("appendfsync", "no", "no"),
        ("appendfsync", "EverySec", "everysec"),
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
