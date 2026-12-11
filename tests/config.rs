//! `CONFIG GET`, `CONFIG SET` and `CONFIG HELP`, with Redis 8.12's replies
//! and errors.

mod common;

use common::{array, bulk, err, ok, simple, Client};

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
