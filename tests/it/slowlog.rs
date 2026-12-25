//! `SLOWLOG`: the commands that ran at least `slowlog-log-slower-than`
//! microseconds, with Redis 8.12's entries and errors.

use crate::common;

use std::time::{SystemTime, UNIX_EPOCH};

use common::{array, bulk, err, int, ok, simple, Client, Value};

/// Log every command that runs.
async fn log_everything(c: &mut Client) {
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-log-slower-than", "0"])
            .await,
        ok()
    );
    assert_eq!(c.call(&["SLOWLOG", "RESET"]).await, ok());
}

/// The entries `SLOWLOG GET` replies with.
async fn entries(c: &mut Client, count: &str) -> Vec<Vec<Value>> {
    let Value::Array(entries) = c.call(&["SLOWLOG", "GET", count]).await else {
        panic!("SLOWLOG GET is not an array");
    };
    entries
        .into_iter()
        .map(|entry| {
            let Value::Array(fields) = entry else {
                panic!("an entry is an array");
            };
            assert_eq!(fields.len(), 8);
            fields
        })
        .collect()
}

fn words(entry: &[Value]) -> Vec<String> {
    let Value::Array(words) = &entry[3] else {
        panic!("the arguments are an array");
    };
    words
        .iter()
        .map(|word| match word {
            Value::Bulk(word) => word.clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// The address `CLIENT INFO` shows for `c`.
async fn addr(c: &mut Client) -> String {
    let Value::Bulk(info) = c.call(&["CLIENT", "INFO"]).await else {
        panic!("CLIENT INFO did not reply with a bulk string");
    };
    info.split_whitespace()
        .find_map(|field| field.strip_prefix("addr="))
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn an_entry_holds_what_redis_logs() {
    let mut c = Client::connect(common::start_server(None)).await;
    let addr = addr(&mut c).await;
    log_everything(&mut c).await;
    assert_eq!(c.call(&["CLIENT", "SETNAME", "me"]).await, ok());
    assert_eq!(c.call(&["SET", "k", "v"]).await, ok());
    let entries = entries(&mut c, "1").await;
    let entry = &entries[0];
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let Value::Integer(time) = entry[1] else {
        panic!("the time is an integer");
    };
    assert!(now.abs_diff(time.unsigned_abs()) <= 2, "{time}");
    assert!(matches!(entry[2], Value::Integer(us) if us >= 0));
    assert_eq!(words(entry), ["SET", "k", "v"]);
    assert_eq!(entry[4], bulk(&addr));
    assert_eq!(entry[5], bulk("me"));
    assert_eq!(entry[6], int(3));
    // Too short for its CPU time to be measured.
    if matches!(entry[2], Value::Integer(duration) if duration < 10_000) {
        assert_eq!(entry[7], int(0));
    }
    c.finish().await;
}

#[tokio::test]
async fn entries_are_newest_first_and_counted() {
    let mut c = Client::connect(common::start_server(None)).await;
    log_everything(&mut c).await;
    for key in ["a", "b", "c"] {
        c.call(&["GET", key]).await;
    }
    let all = entries(&mut c, "-1").await;
    // The `SLOWLOG RESET` that ran after the log was cleared is the first.
    assert_eq!(
        all.iter().map(|e| words(e)).collect::<Vec<_>>(),
        [
            vec!["GET", "c"],
            vec!["GET", "b"],
            vec!["GET", "a"],
            vec!["SLOWLOG", "RESET"]
        ]
    );
    let ids: Vec<&Value> = all.iter().map(|e| &e[0]).collect();
    let Value::Integer(newest) = ids[0] else {
        panic!("an id is an integer");
    };
    assert_eq!(
        ids,
        [
            &int(*newest),
            &int(newest - 1),
            &int(newest - 2),
            &int(newest - 3)
        ]
    );
    assert_eq!(entries(&mut c, "2").await.len(), 2);
    // The `SLOWLOG GET`s ran, and were logged too.
    assert_eq!(c.call(&["SLOWLOG", "LEN"]).await, int(6));
    assert_eq!(entries(&mut c, "0").await.len(), 0);
    c.finish().await;
}

#[tokio::test]
async fn the_log_is_trimmed_to_its_length_as_the_next_entry_comes() {
    let mut c = Client::connect(common::start_server(None)).await;
    log_everything(&mut c).await;
    for key in ["a", "b", "c"] {
        c.call(&["GET", key]).await;
    }
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-max-len", "2"]).await,
        ok()
    );
    // The `CONFIG SET` itself was the next entry.
    assert_eq!(c.call(&["SLOWLOG", "LEN"]).await, int(2));
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-max-len", "0"]).await,
        ok()
    );
    c.call(&["GET", "d"]).await;
    assert_eq!(c.call(&["SLOWLOG", "LEN"]).await, int(2));
    // A command faster than the threshold, or any with it at -1, is not
    // logged.
    assert_eq!(
        c.call(&[
            "CONFIG",
            "SET",
            "slowlog-max-len",
            "128",
            "slowlog-log-slower-than",
            "-1"
        ])
        .await,
        ok()
    );
    assert_eq!(c.call(&["SLOWLOG", "RESET"]).await, ok());
    c.call(&["GET", "e"]).await;
    assert_eq!(c.call(&["SLOWLOG", "LEN"]).await, int(0));
    c.finish().await;
}

#[tokio::test]
async fn long_commands_and_secrets_are_shortened_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&[
            "CONFIG",
            "SET",
            "slowlog-entry-max-argc",
            "4",
            "slowlog-entry-max-string-len",
            "5"
        ])
        .await,
        ok()
    );
    log_everything(&mut c).await;
    c.call(&["SET", "k", "abcdefghij"]).await;
    c.call(&["RPUSH", "l", "a", "b", "c", "d", "e", "f"]).await;
    c.call(&["AUTH", "secret"]).await;
    let all = entries(&mut c, "3").await;
    // As Redis shortens the `(redacted)` it puts in a password's place.
    assert_eq!(words(&all[0]), ["AUTH", "(reda... (5 more bytes)"]);
    assert_eq!(all[0][6], int(2));
    assert_eq!(
        words(&all[1]),
        ["RPUSH", "l", "a", "... (5 more arguments)"]
    );
    assert_eq!(all[1][6], int(8));
    assert_eq!(words(&all[2]), ["SET", "k", "abcde... (5 more bytes)"]);
    c.finish().await;
}

#[tokio::test]
async fn the_commands_in_a_transaction_are_logged_but_not_exec() {
    let mut c = Client::connect(common::start_server(None)).await;
    log_everything(&mut c).await;
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(c.call(&["SET", "a", "1"]).await, simple("QUEUED"));
    assert_eq!(c.call(&["EXEC"]).await, array(vec![ok()]));
    let all = entries(&mut c, "2").await;
    assert_eq!(words(&all[0]), ["SET", "a", "1"]);
    assert_eq!(words(&all[1]), ["MULTI"]);
    c.finish().await;
}

#[tokio::test]
async fn commands_that_did_not_run_are_not_logged() {
    let mut c = Client::connect(common::start_server(None)).await;
    log_everything(&mut c).await;
    c.call(&["NOSUCH"]).await;
    c.call(&["GET"]).await;
    assert_eq!(c.call(&["MULTI"]).await, ok());
    // Queued, not run.
    assert_eq!(c.call(&["GET", "a"]).await, simple("QUEUED"));
    assert_eq!(c.call(&["DISCARD"]).await, ok());
    let all = entries(&mut c, "-1").await;
    assert_eq!(
        all.iter().map(|e| words(e)).collect::<Vec<_>>(),
        [vec!["DISCARD"], vec!["MULTI"], vec!["SLOWLOG", "RESET"]]
    );
    c.finish().await;
}

#[tokio::test]
async fn a_blocked_command_is_logged_once_it_ends() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    log_everything(&mut c).await;
    let id = c.id().await;
    c.send(&["BLPOP", "list", "0"]).await;
    let mut other = Client::connect(port).await;
    other.wait_until_blocked(id).await;
    assert_eq!(other.call(&["RPUSH", "list", "x"]).await, int(1));
    assert_eq!(c.reply().await, array(vec![bulk("list"), bulk("x")]));
    let all = entries(&mut c, "-1").await;
    let blpop = all
        .iter()
        .find(|e| words(e)[0] == "BLPOP")
        .expect("BLPOP is logged");
    // Its time blocked does not count, so it is not measured for CPU.
    assert_eq!(blpop[7], int(0));
    other.finish().await;
    c.finish().await;
}

#[tokio::test]
async fn slowlog_refuses_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    for count in ["-2", "x"] {
        assert_eq!(
            c.call(&["SLOWLOG", "GET", count]).await,
            err("ERR count should be greater than or equal to -1")
        );
    }
    assert_eq!(
        c.call(&["SLOWLOG", "get", "1", "2"]).await,
        err("ERR unknown subcommand or wrong number of arguments for 'get'. Try SLOWLOG HELP.")
    );
    assert_eq!(
        c.call(&["SLOWLOG", "LEN", "1"]).await,
        err("ERR wrong number of arguments for 'slowlog|len' command")
    );
    assert_eq!(
        c.call(&["SLOWLOG", "foo"]).await,
        err("ERR unknown subcommand 'foo'. Try SLOWLOG HELP.")
    );
    let Value::Array(help) = c.call(&["SLOWLOG", "HELP"]).await else {
        panic!("SLOWLOG HELP is not an array");
    };
    assert_eq!(help.len(), 15);
    assert_eq!(help[1], simple("GET [<count>]"));
    assert_eq!(help[12], simple("    Reset the slowlog."));
    c.finish().await;
}

/// Sort a list, longer each time, until a sort takes the 10 milliseconds
/// needed for its CPU time to be measured. Returns its slow log entry.
/// `len` is how long the list is, kept from one call to the next.
async fn sort_a_long_list(c: &mut Client, len: &mut usize) -> Vec<Value> {
    for _ in 0..8 {
        let items: Vec<String> = (*len..*len + 100_000).map(|i| i.to_string()).collect();
        *len += 100_000;
        for chunk in items.chunks(10_000) {
            let mut parts = vec!["RPUSH", "big"];
            parts.extend(chunk.iter().map(String::as_str));
            c.call(&parts).await;
        }
        let Value::Array(_) = c.call(&["SORT", "big", "LIMIT", "0", "1"]).await else {
            panic!("SORT is not an array");
        };
        let all = entries(c, "1").await;
        assert_eq!(words(&all[0])[0], "SORT");
        if matches!(all[0][2], Value::Integer(duration) if duration >= 10_000) {
            return all[0].clone();
        }
    }
    panic!("no SORT took 10 milliseconds");
}

#[tokio::test]
async fn a_long_command_is_measured_for_cpu_time_unless_tracking_is_off() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-log-slower-than", "0"])
            .await,
        ok()
    );
    let mut len = 0;
    let entry = sort_a_long_list(&mut c, &mut len).await;
    let (Value::Integer(duration), Value::Integer(cpu)) = (&entry[2], &entry[7]) else {
        panic!("the duration and CPU time are integers");
    };
    // At most the time it ran, and some of it, as it ran on the CPU.
    assert!((1..=*duration).contains(cpu), "{cpu} of {duration}");

    assert_eq!(
        c.call(&["CONFIG", "SET", "off-cpu-tracking", "no"]).await,
        ok()
    );
    // Long enough to be measured, were tracking on.
    let entry = sort_a_long_list(&mut c, &mut len).await;
    assert_eq!(entry[7], int(0));
    c.finish().await;
}
