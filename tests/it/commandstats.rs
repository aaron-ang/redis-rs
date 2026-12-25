//! `INFO commandstats`, `unexpected_error_replies` and `CONFIG RESETSTAT`,
//! checked against what Redis 8.12 gives, but for the times, which vary,
//! and the order of the commands, which in Redis follows its command
//! table's hash order and changes with each start.

use crate::common;

use std::time::Duration;

use common::{array, bulk, encode, err, int, ok, Client, Value};
use tokio::time::sleep;

/// The `INFO` reply to `args`.
async fn info(c: &mut Client, args: &[&str]) -> String {
    let parts: Vec<&str> = std::iter::once("INFO")
        .chain(args.iter().copied())
        .collect();
    let Value::Bulk(info) = c.call(&parts).await else {
        panic!("INFO is not a bulk string");
    };
    info
}

/// The `cmdstat_` lines of `INFO commandstats`, without the times, after
/// checking each is shown as Redis shows it.
async fn commandstats(c: &mut Client) -> Vec<String> {
    let info = info(c, &["commandstats"]).await;
    let mut lines = info.split("\r\n");
    assert_eq!(lines.next(), Some("# Commandstats"), "{info}");
    lines
        .filter(|line| !line.is_empty())
        .map(|line| {
            let (name, fields) = line.split_once(':').unwrap();
            let fields: Vec<&str> = fields.split(',').collect();
            let [calls, usec, per_call, rejected, failed] = fields[..] else {
                panic!("{line}");
            };
            assert!(
                usec.strip_prefix("usec=").unwrap().parse::<u64>().is_ok(),
                "{line}"
            );
            let per_call = per_call.strip_prefix("usec_per_call=").unwrap();
            assert_eq!(
                per_call.split_once('.').map(|(_, f)| f.len()),
                Some(2),
                "{line}"
            );
            format!("{name}:{calls},{rejected},{failed}")
        })
        .collect()
}

/// The value of the `INFO` field `field`, in section `section`.
async fn field(c: &mut Client, section: &str, field: &str) -> String {
    let info = info(c, &[section]).await;
    info.lines()
        .find_map(|line| line.strip_prefix(&format!("{field}:")))
        .unwrap_or_else(|| panic!("no {field} in {info}"))
        .to_owned()
}

/// Start a server and a client with its counts reset.
async fn reset_client() -> Client {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["CONFIG", "RESETSTAT"]).await, ok());
    c
}

fn line(name: &str, calls: u64, rejected: u64, failed: u64) -> String {
    format!("cmdstat_{name}:calls={calls},rejected_calls={rejected},failed_calls={failed}")
}

#[tokio::test]
async fn commands_count_calls_refusals_and_failures() {
    let mut c = reset_client().await;
    assert_eq!(c.call(&["SET", "a", "1"]).await, ok());
    assert_eq!(c.call(&["GET", "a"]).await, bulk("1"));
    assert_eq!(c.call(&["INCR", "a"]).await, int(2));
    assert_eq!(
        c.call(&["LPUSH", "a", "x"]).await,
        err("WRONGTYPE Operation against a key holding the wrong kind of value")
    );
    // Refused before they run: counted, but not as calls.
    assert_eq!(
        c.call(&["GET"]).await,
        err("ERR wrong number of arguments for 'get' command")
    );
    assert_eq!(
        c.call(&["CLIENT"]).await,
        err("ERR wrong number of arguments for 'client' command")
    );
    // Neither an unknown command nor an unknown subcommand counts.
    assert!(matches!(c.call(&["NOSUCH"]).await, Value::Error(_)));
    assert_eq!(
        c.call(&["CONFIG", "FOO"]).await,
        err("ERR unknown subcommand 'FOO'. Try CONFIG HELP.")
    );
    assert_eq!(
        commandstats(&mut c).await,
        [
            line("client", 0, 1, 0),
            line("config|resetstat", 1, 0, 0),
            line("get", 1, 1, 0),
            line("incr", 1, 0, 0),
            line("lpush", 1, 0, 1),
            line("set", 1, 0, 0),
        ]
    );
    // A command refused before it ran took no time, as Redis shows it.
    let info = info(&mut c, &["commandstats"]).await;
    assert!(
        info.contains(
            "cmdstat_client:calls=0,usec=0,usec_per_call=0.00,rejected_calls=1,failed_calls=0\r\n"
        ),
        "{info}"
    );
    c.finish().await;
}

#[tokio::test]
async fn only_info_all_and_everything_show_commandstats_by_default() {
    let mut c = reset_client().await;
    for args in [&[][..], &["default"], &["server", "keyspace"]] {
        assert!(
            !info(&mut c, args).await.contains("# Commandstats"),
            "{args:?}"
        );
    }
    for args in [&["all"][..], &["everything"], &["COMMANDSTATS"]] {
        let info = info(&mut c, args).await;
        // Between the CPU and keyspace sections, as in Redis.
        let at = info
            .find("# Commandstats\r\n")
            .unwrap_or_else(|| panic!("{args:?}"));
        if args != ["COMMANDSTATS"] {
            assert!(info.find("# CPU").unwrap() < at, "{info}");
            assert!(at < info.find("# Keyspace").unwrap(), "{info}");
        }
    }
    // An `INFO` is counted once it has run, so not in its own reply.
    let info = info(&mut c, &["commandstats"]).await;
    assert!(info.contains("cmdstat_info:calls=6,"), "{info}");
    c.finish().await;
}

#[tokio::test]
async fn a_transaction_counts_its_commands_and_an_aborted_exec_fails() {
    let mut c = reset_client().await;
    c.send_many(&[&["MULTI"], &["SET", "a", "x"], &["GET"], &["EXEC"]])
        .await;
    assert_eq!(
        c.replies(4).await[3],
        err("EXECABORT Transaction discarded because of previous errors.")
    );
    assert_eq!(
        commandstats(&mut c).await,
        [
            line("config|resetstat", 1, 0, 0),
            line("exec", 1, 0, 1),
            line("get", 0, 1, 0),
            line("multi", 1, 0, 0),
        ]
    );
    assert_eq!(c.call(&["CONFIG", "RESETSTAT"]).await, ok());
    // A command failing in it fails, but not the `EXEC`.
    c.send_many(&[&["MULTI"], &["SET", "a", "x"], &["INCR", "a"], &["EXEC"]])
        .await;
    assert_eq!(
        c.replies(4).await[3],
        array(vec![
            ok(),
            err("ERR value is not an integer or out of range")
        ])
    );
    assert_eq!(
        commandstats(&mut c).await,
        [
            line("config|resetstat", 1, 0, 0),
            line("exec", 1, 0, 0),
            line("incr", 1, 0, 1),
            line("multi", 1, 0, 0),
            line("set", 1, 0, 0),
        ]
    );
    c.finish().await;
}

#[tokio::test]
async fn a_blocking_command_counts_once_it_ends() {
    let mut c = reset_client().await;
    assert_eq!(c.call(&["BLPOP", "q", "0.1"]).await, Value::NullArray);
    assert_eq!(c.call(&["LPUSH", "q", "1"]).await, int(1));
    assert_eq!(
        c.call(&["BLPOP", "q", "0.1"]).await,
        array(vec![bulk("q"), bulk("1")])
    );
    assert_eq!(
        commandstats(&mut c).await,
        [
            line("blpop", 2, 0, 0),
            line("config|resetstat", 1, 0, 0),
            line("lpush", 1, 0, 0),
        ]
    );
    c.finish().await;
}

#[tokio::test]
async fn a_command_in_the_slow_log_shows_its_slow_log_counts() {
    let mut c = reset_client().await;
    assert_eq!(c.call(&["SET", "a", "1"]).await, ok());
    assert_eq!(c.call(&["GET", "a"]).await, bulk("1"));
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-log-slower-than", "0"])
            .await,
        ok()
    );
    assert_eq!(c.call(&["SET", "a", "2"]).await, ok());
    assert_eq!(c.call(&["SET", "a", "3"]).await, ok());
    let info = info(&mut c, &["commandstats"]).await;
    let set = info
        .lines()
        .find_map(|line| line.strip_prefix("cmdstat_set:"))
        .unwrap();
    let fields: Vec<&str> = set.split(',').collect();
    // As Redis 8.12: the slow log fields once one is logged, in
    // milliseconds with two decimals.
    let [calls, _, _, rejected, failed, count, sum, max] = fields[..] else {
        panic!("{set}");
    };
    assert_eq!(
        [calls, rejected, failed, count],
        [
            "calls=3",
            "rejected_calls=0",
            "failed_calls=0",
            "slowlog_count=2"
        ]
    );
    let ms = |field: &str, name: &str| -> f64 {
        let value = field.strip_prefix(name).unwrap();
        assert_eq!(
            value.split_once('.').map(|(_, f)| f.len()),
            Some(2),
            "{set}"
        );
        value.parse().unwrap()
    };
    assert!(
        ms(max, "slowlog_time_ms_max=") <= ms(sum, "slowlog_time_ms_sum="),
        "{set}"
    );
    // A command not logged shows none.
    assert!(
        info.lines()
            .any(|line| line.starts_with("cmdstat_get:") && line.ends_with(",failed_calls=0")),
        "{info}"
    );
}

/// The slow log fields of `INFO stats`: its count, longest and total time.
async fn slowlog_stats(c: &mut Client) -> (u64, f64, f64) {
    let info = info(c, &["stats"]).await;
    let ms = |name: &str| -> f64 {
        let value = info
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap_or_else(|| panic!("no {name} in {info}"));
        // In milliseconds with two decimals, as Redis 8.12.
        assert_eq!(
            value.split_once('.').map(|(_, f)| f.len()),
            Some(2),
            "{info}"
        );
        value.parse().unwrap()
    };
    let count = info
        .lines()
        .find_map(|line| line.strip_prefix("slowlog_commands_count:"))
        .unwrap_or_else(|| panic!("no slowlog_commands_count in {info}"));
    (
        count.parse().unwrap(),
        ms("slowlog_commands_time_ms_max:"),
        ms("slowlog_commands_time_ms_sum:"),
    )
}

/// As Redis 8.12 counts every command put in the slow log server-wide.
#[tokio::test]
async fn the_slow_log_counts_show_in_info_stats() {
    let mut c = reset_client().await;
    // So nothing is logged until the test means it to be, however slow.
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-log-slower-than", "-1"])
            .await,
        ok()
    );
    assert_eq!(c.call(&["CONFIG", "RESETSTAT"]).await, ok());
    // After `total_error_replies`, the fields between not tracked here.
    let stats = info(&mut c, &["stats"]).await;
    assert!(
        stats.contains(
            "\r\ntotal_error_replies:0\r\nslowlog_commands_count:0\r\n\
             slowlog_commands_time_ms_max:0.00\r\nslowlog_commands_time_ms_sum:0.00\r\n"
        ),
        "{stats}"
    );
    // `CONFIG SET` is logged as it ends, so it is counted. Each `INFO`
    // reads the counts before it is itself logged.
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-log-slower-than", "0"])
            .await,
        ok()
    );
    assert_eq!(slowlog_stats(&mut c).await.0, 1);
    assert_eq!(c.call(&["SET", "a", "1"]).await, ok());
    assert_eq!(c.call(&["GET", "a"]).await, bulk("1"));
    let (count, max, sum) = slowlog_stats(&mut c).await;
    assert_eq!(count, 4);
    assert!(max <= sum, "{max} {sum}");
    // Nothing is put in a slow log of no length, the `INFO` included.
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-max-len", "0"]).await,
        ok()
    );
    assert_eq!(c.call(&["SET", "a", "2"]).await, ok());
    assert_eq!(slowlog_stats(&mut c).await.0, 5);
    assert_eq!(
        c.call(&["CONFIG", "SET", "slowlog-max-len", "128"]).await,
        ok()
    );
    // Emptying the slow log does not reset them.
    assert_eq!(c.call(&["SLOWLOG", "RESET"]).await, ok());
    assert_eq!(slowlog_stats(&mut c).await.0, 7);
    // `CONFIG RESETSTAT` does, times too, and is then logged itself.
    assert_eq!(c.call(&["CONFIG", "RESETSTAT"]).await, ok());
    let (count, max, sum) = slowlog_stats(&mut c).await;
    assert_eq!(count, 1);
    assert!((max - sum).abs() < f64::EPSILON, "{max} {sum}");
    c.finish().await;
}

#[tokio::test]
async fn config_resetstat_resets_the_statistics() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["CONFIG", "SET", "maxclients", "1"]).await, ok());
    assert_eq!(
        Client::connect(port).await.read_to_close().await.0,
        b"-ERR max number of clients reached\r\n"
    );
    assert_eq!(field(&mut c, "stats", "rejected_connections").await, "1");
    assert_eq!(
        c.call(&["CONFIG", "SET", "maxclients", "10000"]).await,
        ok()
    );
    assert_eq!(c.call(&["SET", "e", "1", "PX", "1"]).await, ok());
    sleep(Duration::from_millis(20)).await;
    assert_eq!(c.call(&["GET", "e"]).await, Value::Null);
    assert_eq!(field(&mut c, "stats", "expired_keys").await, "1");
    assert_ne!(
        c.call(&["LATENCY", "HISTOGRAM", "set"]).await,
        array(vec![])
    );
    assert_eq!(c.call(&["CONFIG", "RESETSTAT"]).await, ok());
    assert_eq!(
        c.call(&["LATENCY", "HISTOGRAM", "set"]).await,
        array(vec![])
    );
    assert_eq!(
        commandstats(&mut c).await,
        [
            line("config|resetstat", 1, 0, 0),
            line("latency|histogram", 1, 0, 0),
        ]
    );
    for (name, value) in [
        ("expired_keys", "0"),
        ("total_connections_received", "0"),
        // Counted once run: the `CONFIG RESETSTAT`, the `LATENCY` and
        // the `INFO`s since.
        ("total_commands_processed", "5"),
        ("unexpected_error_replies", "0"),
        ("rejected_connections", "0"),
    ] {
        assert_eq!(field(&mut c, "stats", name).await, value, "{name}");
    }
    c.finish().await;
}

#[tokio::test]
async fn an_error_replied_to_the_leader_is_unexpected() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    for _ in 0..250 {
        if field(&mut replica, "replication", "master_link_status").await == "up" {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        replica
            .call(&["CONFIG", "SET", "replica-read-only", "no"])
            .await,
        ok()
    );
    assert_eq!(leader.call(&["SET", "a", "1"]).await, ok());
    for _ in 0..250 {
        if replica.call(&["GET", "a"]).await == bulk("1") {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    // The replica's own write makes the leader's next one fail there.
    assert_eq!(replica.call(&["SET", "a", "x"]).await, ok());
    assert_eq!(leader.call(&["INCR", "a"]).await, int(2));
    for _ in 0..250 {
        if field(&mut replica, "stats", "unexpected_error_replies").await == "1" {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    let stats = commandstats(&mut replica).await;
    assert_eq!(
        field(&mut replica, "stats", "unexpected_error_replies").await,
        "1",
        "{stats:?} {:?}",
        replica.call(&["GET", "a"]).await
    );
    let stats = commandstats(&mut replica).await;
    assert!(stats.contains(&line("incr", 1, 0, 1)), "{stats:?}");
    assert!(stats.contains(&line("set", 2, 0, 0)), "{stats:?}");
    replica.finish().await;
    leader.finish().await;
}

#[tokio::test]
async fn an_error_loading_the_aof_is_unexpected() {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    std::fs::create_dir(&aof_dir).unwrap();
    let file: Vec<u8> = [&["SET", "a", "x"][..], &["INCR", "a"], &["SET", "b", "y"]]
        .iter()
        .flat_map(|parts| encode(parts))
        .collect();
    std::fs::write(aof_dir.join("appendonly.aof.1.incr.aof"), file).unwrap();
    std::fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        "file appendonly.aof.1.incr.aof seq 1 type i\n",
    )
    .unwrap();
    let mut c = Client::connect(common::start_server_from_aof(tmp.path().to_owned())).await;
    // As Redis 8.12: the failed INCR is counted and skipped, and the load
    // goes on, but no command is counted in commandstats.
    assert_eq!(
        field(&mut c, "stats", "unexpected_error_replies").await,
        "1"
    );
    assert_eq!(
        c.call(&["MGET", "a", "b"]).await,
        array(vec![bulk("x"), bulk("y")])
    );
    assert_eq!(
        commandstats(&mut c).await,
        [line("info", 1, 0, 0), line("mget", 1, 0, 0)]
    );
}
