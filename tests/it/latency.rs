//! `LATENCY`: the latency spikes of each event class, and every command's
//! latency histogram, with Redis 8.12's replies.

use crate::common;

use common::{array, bulk, err, int, ok, simple, Client, Value};

/// Add `count` more items to the list `big`.
async fn grow(c: &mut Client, from: usize, count: usize) {
    let items: Vec<String> = (from..from + count).map(|i| i.to_string()).collect();
    for chunk in items.chunks(10_000) {
        let mut parts = vec!["RPUSH", "big"];
        parts.extend(chunk.iter().map(String::as_str));
        c.call(&parts).await;
    }
}

async fn sort(c: &mut Client) {
    let Value::Array(_) = c.call(&["SORT", "big", "LIMIT", "0", "1"]).await else {
        panic!("SORT is not an array");
    };
}

/// Sort a list, longer each time, until a sort passes the 1 millisecond
/// threshold set and is noted as a `command` event. The slow log tells
/// how long the sort itself took, as other commands can note the event too.
async fn slow_command(c: &mut Client) {
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-log-slower-than", "0"])
            .await,
        ok()
    );
    let mut len = 0;
    for _ in 0..8 {
        grow(c, len, 50_000).await;
        len += 50_000;
        sort(c).await;
        let Value::Array(entries) = c.call(&["SLOWLOG", "GET", "1"]).await else {
            panic!("SLOWLOG GET is not an array");
        };
        let Value::Array(entry) = &entries[0] else {
            panic!("an entry is an array");
        };
        assert_eq!(
            entry[3],
            array(vec![
                bulk("SORT"),
                bulk("big"),
                bulk("LIMIT"),
                bulk("0"),
                bulk("1")
            ])
        );
        if integer(&entry[2]) >= 1000 {
            let Value::Array(history) = c.call(&["LATENCY", "HISTORY", "command"]).await else {
                panic!("LATENCY HISTORY is not an array");
            };
            assert!(!history.is_empty(), "the slow SORT was not noted");
            assert_eq!(
                c.call(&["CONFIG", "SET", "slowlog-log-slower-than", "10000"])
                    .await,
                ok()
            );
            return;
        }
    }
    panic!("no SORT took a millisecond");
}

fn integer(value: &Value) -> i64 {
    match value {
        Value::Integer(n) => *n,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn spikes_are_noted_only_past_the_threshold() {
    let mut c = Client::connect(common::start_server(None)).await;
    // Off by default.
    grow(&mut c, 0, 50_000).await;
    sort(&mut c).await;
    assert_eq!(c.call(&["LATENCY", "LATEST"]).await, array(vec![]));
    assert_eq!(
        c.call(&["CONFIG", "SET", "latency-monitor-threshold", "1"])
            .await,
        ok()
    );
    slow_command(&mut c).await;
    assert_eq!(
        c.call(&["CONFIG", "SET", "latency-monitor-threshold", "0"])
            .await,
        ok()
    );
    let Value::Array(latest) = c.call(&["LATENCY", "LATEST"]).await else {
        panic!("LATENCY LATEST is not an array");
    };
    let command = latest
        .iter()
        .find_map(|event| match event {
            Value::Array(fields) if fields[0] == bulk("command") => Some(fields.clone()),
            _ => None,
        })
        .expect("SORT is a command event");
    assert_eq!(command.len(), 4);
    let (time, latency, max) = (
        integer(&command[1]),
        integer(&command[2]),
        integer(&command[3]),
    );
    assert!(time > 0 && latency >= 1 && max >= latency);

    let Value::Array(history) = c.call(&["LATENCY", "HISTORY", "command"]).await else {
        panic!("LATENCY HISTORY is not an array");
    };
    assert_eq!(history.last(), Some(&array(vec![int(time), int(latency)])));
    // An event is looked up as named, not without regard to case.
    assert_eq!(
        c.call(&["LATENCY", "HISTORY", "COMMAND"]).await,
        array(vec![])
    );
    c.finish().await;
}

#[tokio::test]
async fn graph_draws_an_event_and_reset_drops_it() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["CONFIG", "SET", "latency-monitor-threshold", "1"])
            .await,
        ok()
    );
    slow_command(&mut c).await;
    assert_eq!(
        c.call(&["CONFIG", "SET", "latency-monitor-threshold", "0"])
            .await,
        ok()
    );
    let Value::Bulk(graph) = c.call(&["LATENCY", "GRAPH", "command"]).await else {
        panic!("LATENCY GRAPH is not a bulk string");
    };
    let lines: Vec<&str> = graph.lines().collect();
    assert!(lines[0].starts_with("command - high "), "{graph}");
    assert!(lines[0].ends_with(" ms)"), "{graph}");
    assert_eq!(lines[1], "-".repeat(80));
    // Four rows of curve, a blank one, then the labels, read downwards.
    assert!(lines.len() >= 8, "{graph}");
    assert!(lines[6].trim().is_empty(), "{graph}");
    assert!(graph.ends_with('\n'));

    assert_eq!(
        c.call(&["LATENCY", "GRAPH", "nosuch"]).await,
        err("ERR No samples available for event 'nosuch'")
    );
    // A line break in the name would end the error reply early.
    assert_eq!(
        c.call(&["LATENCY", "GRAPH", "a\r\nb"]).await,
        err("ERR No samples available for event 'a  b'")
    );
    // Reset matches without regard to case, and counts what it dropped.
    assert_eq!(
        c.call(&["LATENCY", "RESET", "COMMAND", "nosuch"]).await,
        int(1)
    );
    assert_eq!(
        c.call(&["LATENCY", "HISTORY", "command"]).await,
        array(vec![])
    );
    // Without names, every event; the `RPUSH`es may have been one.
    c.call(&["LATENCY", "RESET"]).await;
    assert_eq!(c.call(&["LATENCY", "LATEST"]).await, array(vec![]));
    assert_eq!(c.call(&["LATENCY", "RESET"]).await, int(0));
    c.finish().await;
}

#[tokio::test]
async fn doctor_reports_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    let Value::Bulk(report) = c.call(&["LATENCY", "DOCTOR"]).await else {
        panic!("LATENCY DOCTOR is not a bulk string");
    };
    assert!(
        report.starts_with("I'm sorry, Dave, I can't do that. Latency monitoring is disabled"),
        "{report}"
    );
    assert_eq!(
        c.call(&["CONFIG", "SET", "latency-monitor-threshold", "1"])
            .await,
        ok()
    );
    slow_command(&mut c).await;
    let Value::Bulk(report) = c.call(&["LATENCY", "DOCTOR"]).await else {
        panic!("LATENCY DOCTOR is not a bulk string");
    };
    assert!(report.starts_with("Dave, I have observed latency spikes in this Redis instance. You don't mind talking about it, do you Dave?\n\n"), "{report}");
    assert!(report.contains(" latency spikes (average "), "{report}");
    assert!(
        report.contains("\nI have a few advices for you:\n\n"),
        "{report}"
    );
    // The slow log logs only what is slower than 10 milliseconds, more
    // than the 1 millisecond threshold.
    assert!(
        report.contains("Please use 'CONFIG SET slowlog-log-slower-than 1000'."),
        "{report}"
    );
    c.finish().await;
}

#[tokio::test]
async fn histogram_counts_the_calls_of_each_command() {
    let mut c = Client::connect(common::start_server(None)).await;
    for _ in 0..3 {
        assert_eq!(c.call(&["SET", "k", "v"]).await, ok());
    }
    assert_eq!(c.call(&["CLIENT", "SETNAME", "x"]).await, ok());
    let Value::Array(reply) = c
        .call(&["LATENCY", "HISTOGRAM", "set", "CLIENT", "nosuch", "get"])
        .await
    else {
        panic!("LATENCY HISTOGRAM is not an array");
    };
    // `GET` was not called, so it has none.
    assert_eq!(reply.len(), 4);
    assert_eq!(reply[0], bulk("set"));
    let Value::Array(set) = &reply[1] else {
        panic!("a histogram is a map");
    };
    assert_eq!(set[..3], [bulk("calls"), int(3), bulk("histogram_usec")]);
    let Value::Array(cdf) = &set[3] else {
        panic!("the distribution is a map");
    };
    // Pairs of a bound in microseconds, doubling from about 1, and the
    // calls at most that long, ending with them all.
    let counts: Vec<i64> = cdf.iter().map(integer).collect();
    assert!(
        counts.len() >= 2 && counts.len().is_multiple_of(2),
        "{counts:?}"
    );
    assert_eq!(counts.last(), Some(&3));
    assert!(counts.chunks(2).all(|pair| pair[0] >= 1));
    // A container is followed by its subcommands that were called.
    assert_eq!(reply[2], bulk("client|setname"));

    // With `latency-tracking` off, calls are not counted.
    assert_eq!(
        c.call(&["CONFIG", "SET", "latency-tracking", "no"]).await,
        ok()
    );
    c.call(&["GET", "k"]).await;
    assert_eq!(
        c.call(&["LATENCY", "HISTOGRAM", "get"]).await,
        array(vec![])
    );
    c.finish().await;
}

#[tokio::test]
async fn latency_refuses_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["LATENCY", "foo"]).await,
        err("ERR unknown subcommand 'foo'. Try LATENCY HELP.")
    );
    assert_eq!(
        c.call(&["LATENCY", "LATEST", "x"]).await,
        err("ERR wrong number of arguments for 'latency|latest' command")
    );
    assert_eq!(
        c.call(&["LATENCY", "HISTORY"]).await,
        err("ERR wrong number of arguments for 'latency|history' command")
    );
    let Value::Array(help) = c.call(&["LATENCY", "HELP"]).await else {
        panic!("LATENCY HELP is not an array");
    };
    assert_eq!(
        help[0],
        simple("LATENCY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:")
    );
    assert_eq!(help.len(), 17);
    assert_eq!(help[15], simple("HELP"));
    c.finish().await;
}
