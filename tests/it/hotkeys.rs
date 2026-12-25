//! `HOTKEYS`. The expected replies and byte counts are what Redis 8.12
//! sent for the same commands.

use crate::common;

use std::collections::HashMap;

use common::{array, bulk, err, int, ok, simple, Client, Value};
use redis_rs::ProtectedAction;

/// The fields of a `HOTKEYS GET` reply, in order.
async fn get(c: &mut Client) -> Vec<(String, Value)> {
    let reply = c.call(&["hotkeys", "get"]).await;
    let Value::Array(outer) = reply else {
        panic!("HOTKEYS GET replies with an array: {reply:?}");
    };
    let [Value::Array(map)] = &outer[..] else {
        panic!("HOTKEYS GET holds one map: {outer:?}");
    };
    map.chunks(2)
        .map(|pair| {
            let Value::Bulk(name) = &pair[0] else {
                panic!("a field name is a bulk string: {pair:?}");
            };
            (name.clone(), pair[1].clone())
        })
        .collect()
}

fn field<'a>(fields: &'a [(String, Value)], name: &str) -> &'a Value {
    &fields
        .iter()
        .find(|(n, _)| n == name)
        .unwrap_or_else(|| panic!("no {name} in {fields:?}"))
        .1
}

/// A ranking such as `by-net-bytes`, as key to count.
fn ranking(value: &Value) -> HashMap<String, i64> {
    let Value::Array(items) = value else {
        panic!("a ranking is an array: {value:?}");
    };
    items
        .chunks(2)
        .map(|pair| match pair {
            [Value::Bulk(key), Value::Integer(n)] => (key.clone(), *n),
            _ => panic!("a ranking holds keys and counts: {pair:?}"),
        })
        .collect()
}

fn names(fields: &[(String, Value)]) -> Vec<&str> {
    fields.iter().map(|(name, _)| name.as_str()).collect()
}

#[tokio::test]
async fn net_bytes_are_redis_bytes() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["hotkeys", "start", "metrics", "1", "net"]).await,
        ok()
    );
    c.call(&["set", "k", "v"]).await;
    c.call(&["get", "k"]).await;
    c.call(&["mset", "a", "1", "b", "2"]).await;
    c.call(&["get", "nokey"]).await;
    // A command without keys is not counted.
    c.call(&["ping"]).await;
    let fields = get(&mut c).await;
    assert_eq!(
        names(&fields),
        [
            "tracking-active",
            "sample-ratio",
            "selected-slots",
            "all-commands-all-slots-us",
            "net-bytes-all-commands-all-slots",
            "collection-start-time-unix-ms",
            "collection-duration-ms",
            "total-net-bytes",
            "by-net-bytes",
        ]
    );
    assert_eq!(field(&fields, "tracking-active"), &int(1));
    assert_eq!(field(&fields, "sample-ratio"), &int(1));
    assert_eq!(
        field(&fields, "selected-slots"),
        &array(vec![array(vec![int(0), int(16383)])])
    );
    assert_eq!(
        field(&fields, "net-bytes-all-commands-all-slots"),
        &int(135)
    );
    // The keys of `MSET` split its 47 bytes.
    assert_eq!(field(&fields, "total-net-bytes"), &int(134));
    let by_net = field(&fields, "by-net-bytes");
    assert_eq!(
        ranking(by_net),
        HashMap::from([
            ("k".to_owned(), 59),
            ("nokey".to_owned(), 29),
            ("a".to_owned(), 23),
            ("b".to_owned(), 23),
        ])
    );
    let Value::Array(items) = by_net else {
        unreachable!()
    };
    assert_eq!(items[..4], [bulk("k"), int(59), bulk("nokey"), int(29)]);
}

#[tokio::test]
async fn a_reply_not_sent_is_not_counted() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["hotkeys", "start", "metrics", "1", "net"]).await,
        ok()
    );
    c.send_many(&[
        &["client", "reply", "off"],
        &["set", "k", "v"],
        &["client", "reply", "skip"],
        &["set", "j", "v"],
        &["client", "reply", "on"],
    ])
    .await;
    assert_eq!(c.reply().await, ok());
    let fields = get(&mut c).await;
    // The request's bytes only, without the `+OK` not sent.
    assert_eq!(
        ranking(field(&fields, "by-net-bytes")),
        HashMap::from([("k".to_owned(), 27), ("j".to_owned(), 27)])
    );
    assert_eq!(field(&fields, "total-net-bytes"), &int(54));
}

#[tokio::test]
async fn cpu_time_ranks_keys() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["hotkeys", "start", "metrics", "2", "cpu", "net", "count", "1"])
            .await,
        ok()
    );
    for _ in 0..20 {
        c.call(&["set", "hot", "v"]).await;
    }
    c.call(&["set", "cold", "v"]).await;
    let fields = get(&mut c).await;
    assert_eq!(
        names(&fields),
        [
            "tracking-active",
            "sample-ratio",
            "selected-slots",
            "all-commands-all-slots-us",
            "net-bytes-all-commands-all-slots",
            "collection-start-time-unix-ms",
            "collection-duration-ms",
            "total-cpu-time-user-ms",
            "total-cpu-time-sys-ms",
            "total-net-bytes",
            "by-cpu-time-us",
            "by-net-bytes",
        ]
    );
    // `COUNT 1` shows the heaviest key only.
    assert_eq!(
        ranking(field(&fields, "by-net-bytes")),
        HashMap::from([("hot".to_owned(), 20 * 34)])
    );
    let by_cpu = ranking(field(&fields, "by-cpu-time-us"));
    assert!(by_cpu.len() <= 1, "{by_cpu:?}");
    assert!(!by_cpu.contains_key("cold"), "{by_cpu:?}");
}

#[tokio::test]
async fn a_session_starts_stops_and_resets_as_in_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["hotkeys", "get"], Value::Null),
        (&["hotkeys", "stop"], Value::Null),
        (&["hotkeys", "reset"], ok()),
        (&["hotkeys", "start", "metrics", "1", "cpu"], ok()),
        (
            &["hotkeys", "start", "metrics", "1", "cpu"],
            err("ERR hotkey tracking session already in progress"),
        ),
        (
            &["hotkeys", "reset"],
            err("ERR hotkey tracking session in progress, stop tracking first"),
        ),
        (&["hotkeys", "stop"], ok()),
        (&["hotkeys", "stop"], Value::Null),
    ];
    for (command, expected) in steps {
        assert_eq!(&c.call(command).await, expected, "{command:?}");
    }
    let fields = get(&mut c).await;
    assert_eq!(field(&fields, "tracking-active"), &int(0));
    assert_eq!(c.call(&["hotkeys", "reset"]).await, ok());
    assert_eq!(c.call(&["hotkeys", "get"]).await, Value::Null);
    // A stopped session may be replaced without a reset.
    assert_eq!(
        c.call(&["hotkeys", "start", "metrics", "1", "net"]).await,
        ok()
    );
    assert_eq!(c.call(&["hotkeys", "stop"]).await, ok());
    assert_eq!(
        c.call(&["hotkeys", "start", "metrics", "1", "cpu"]).await,
        ok()
    );
}

#[tokio::test]
async fn start_refuses_what_redis_refuses() {
    let mut c = Client::connect(common::start_server(None)).await;
    let cases: &[(&[&str], &str)] = &[
        (&["metrics"], "ERR METRICS parameter is required"),
        (
            &["count", "1", "metrics", "1", "cpu"],
            "ERR METRICS parameter is required",
        ),
        (
            &["metrics", "3", "cpu"],
            "ERR METRICS count must be > 0 and <= 2",
        ),
        (
            &["metrics", "0", "cpu"],
            "ERR METRICS count must be > 0 and <= 2",
        ),
        (
            &["metrics", "x", "cpu"],
            "ERR METRICS count must be > 0 and <= 2",
        ),
        (
            &["metrics", "2", "cpu"],
            "ERR METRICS count does not match number of metric types provided",
        ),
        (
            &["metrics", "2", "cpu", "cpu"],
            "ERR METRICS CPU defined more than once!",
        ),
        (
            &["metrics", "2", "net", "net"],
            "ERR METRICS NET defined more than once!",
        ),
        (
            &["metrics", "1", "foo"],
            "ERR METRICS no valid metrics passed. Supported: CPU|NET",
        ),
        (
            &["metrics", "1", "cpu", "count", "0"],
            "ERR COUNT must be between 1 and 64",
        ),
        (
            &["metrics", "1", "cpu", "count", "65"],
            "ERR COUNT must be between 1 and 64",
        ),
        (
            &["metrics", "1", "cpu", "count", "1.5"],
            "ERR COUNT must be between 1 and 64",
        ),
        (
            &["metrics", "1", "cpu", "duration", "-1"],
            "ERR DURATION must be between 0 and 1000000",
        ),
        (
            &["metrics", "1", "cpu", "sample", "0"],
            "ERR SAMPLE ratio must be positive",
        ),
        (
            &["metrics", "1", "cpu", "slots", "1", "0"],
            "ERR SLOTS parameter cannot be used in non-cluster mode",
        ),
        (&["metrics", "1", "cpu", "count"], "ERR syntax error"),
        (&["metrics", "1", "cpu", "foo", "1"], "ERR syntax error"),
    ];
    for (args, expected) in cases {
        let command: Vec<&str> = ["hotkeys", "start"].iter().chain(*args).copied().collect();
        assert_eq!(c.call(&command).await, err(expected), "{command:?}");
    }
    // An unknown name counts toward the number of metrics.
    assert_eq!(
        c.call(&["hotkeys", "start", "metrics", "2", "cpu", "foo"])
            .await,
        ok()
    );
}

#[tokio::test]
async fn a_session_stops_once_its_duration_has_passed() {
    let port = common::start_server_with(None, |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["debug", "hotkeys-shift-start", "1000"]).await,
        err("ERR HOTKEYS tracking was not started")
    );
    assert_eq!(
        c.call(&["hotkeys", "start", "metrics", "1", "net", "duration", "1"])
            .await,
        ok()
    );
    assert_eq!(field(&get(&mut c).await, "tracking-active"), &int(1));
    assert_eq!(
        c.call(&["debug", "hotkeys-shift-start", "2000"]).await,
        ok()
    );
    c.call(&["set", "k", "v"]).await;
    let fields = get(&mut c).await;
    assert_eq!(field(&fields, "tracking-active"), &int(0));
    let Value::Integer(duration) = field(&fields, "collection-duration-ms") else {
        panic!("the duration is an integer");
    };
    assert!(*duration >= 2000, "{duration}");
    // Nothing is counted once the session has stopped.
    assert_eq!(field(&fields, "by-net-bytes"), &array(vec![]));
    assert_eq!(c.call(&["hotkeys", "stop"]).await, Value::Null);
    assert_eq!(c.call(&["hotkeys", "reset"]).await, ok());
}

#[tokio::test]
async fn sampling_still_counts_every_command() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&[
            "hotkeys",
            "start",
            "metrics",
            "1",
            "net",
            "sample",
            "2147483647"
        ])
        .await,
        ok()
    );
    c.call(&["set", "k", "v"]).await;
    let fields = get(&mut c).await;
    assert_eq!(field(&fields, "sample-ratio"), &int(2_147_483_647));
    assert_eq!(field(&fields, "net-bytes-all-commands-all-slots"), &int(32));
}

#[tokio::test]
async fn transactions_count_their_commands() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["hotkeys", "start", "metrics", "1", "net"]).await,
        ok()
    );
    assert_eq!(c.call(&["multi"]).await, ok());
    assert_eq!(c.call(&["set", "k", "v"]).await, simple("QUEUED"));
    assert_eq!(c.call(&["exec"]).await, array(vec![ok()]));
    let by_net = ranking(field(&get(&mut c).await, "by-net-bytes"));
    assert!(by_net.get("k").is_some_and(|&n| n > 0), "{by_net:?}");
}

#[tokio::test]
async fn help_and_command_info_are_redis_ones() {
    let mut c = Client::connect(common::start_server(None)).await;
    let Value::Array(help) = c.call(&["hotkeys", "help"]).await else {
        panic!("HOTKEYS HELP replies with an array");
    };
    assert_eq!(help.len(), 24);
    assert_eq!(
        help[0],
        simple("HOTKEYS <subcommand> [<arg> [value] [opt] ...]. Subcommands are:")
    );
    assert_eq!(
        c.call(&["hotkeys", "foo"]).await,
        err("ERR unknown subcommand 'foo'. Try HOTKEYS HELP.")
    );
    assert_eq!(
        c.call(&["hotkeys", "stop", "x"]).await,
        err("ERR wrong number of arguments for 'hotkeys|stop' command")
    );
    for sub in ["get", "help", "reset", "start", "stop"] {
        let name = format!("hotkeys|{sub}");
        let Value::Array(info) = c.call(&["command", "info", &name]).await else {
            panic!("COMMAND INFO replies with an array");
        };
        let Some(Value::Array(fields)) = info.first() else {
            panic!("{name} has no COMMAND INFO: {info:?}");
        };
        assert_eq!(fields.first(), Some(&bulk(&name)));
    }
}

#[tokio::test]
async fn a_blocked_command_counts_only_what_it_sent_to_replicas() {
    let port = common::start_server(None);
    let mut waiter = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    // A replica, for which the leader keeps a backlog.
    common::start_server(Some(port));
    let mut tries = 0;
    loop {
        let Value::Bulk(info) = c.call(&["info", "replication"]).await else {
            panic!("INFO replies with a bulk string");
        };
        if info.contains("connected_slaves:1") {
            break;
        }
        tries += 1;
        assert!(tries < 250, "the replica never connected");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        c.call(&["hotkeys", "start", "metrics", "1", "net"]).await,
        ok()
    );
    let id = waiter.id().await;
    waiter.send(&["blpop", "l", "0"]).await;
    c.wait_until_blocked(id).await;
    let big = "x".repeat(2000);
    assert_eq!(c.call(&["set", "x", &big]).await, ok());
    assert_eq!(c.call(&["lpush", "l", "v"]).await, int(1));
    assert_eq!(waiter.reply().await, array(vec![bulk("l"), bulk("v")]));
    let fields = get(&mut c).await;
    let by_net = ranking(field(&fields, "by-net-bytes"));
    // What another client sent while `BLPOP` waited is its own.
    assert!(by_net["x"] > 2000, "{by_net:?}");
    assert!(by_net["l"] < 2000, "{by_net:?}");
}

#[tokio::test]
async fn the_time_a_command_waits_blocked_is_not_its_cpu_time() {
    let port = common::start_server(None);
    let mut waiter = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["hotkeys", "start", "metrics", "1", "cpu"]).await,
        ok()
    );
    let id = waiter.id().await;
    waiter.send(&["blpop", "l", "0"]).await;
    c.wait_until_blocked(id).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(c.call(&["lpush", "l", "v"]).await, int(1));
    assert_eq!(waiter.reply().await, array(vec![bulk("l"), bulk("v")]));
    let fields = get(&mut c).await;
    let by_cpu = ranking(field(&fields, "by-cpu-time-us"));
    // As Redis' command duration, which leaves out the time blocked.
    assert!(
        by_cpu.get("l").copied().unwrap_or(0) < 100_000,
        "{by_cpu:?}"
    );
}

#[tokio::test]
async fn a_write_a_replica_refuses_is_not_counted() {
    let leader = common::start_server(None);
    let mut c = Client::connect(common::start_server(Some(leader))).await;
    assert_eq!(
        c.call(&["hotkeys", "start", "metrics", "1", "net"]).await,
        ok()
    );
    assert_eq!(
        c.call(&["set", "k", "v"]).await,
        err("READONLY You can't write against a read only replica.")
    );
    let fields = get(&mut c).await;
    assert_eq!(field(&fields, "net-bytes-all-commands-all-slots"), &int(0));
    assert_eq!(field(&fields, "by-net-bytes"), &array(vec![]));
}
