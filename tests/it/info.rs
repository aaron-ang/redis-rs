//! `INFO`: its sections, chosen as Redis 8.12 chooses them, and the fields
//! that report on the server rather than on one command.

use crate::common;

use common::{bulk, int, ok, Client, Value};

/// The sections this server gives, in the order Redis gives them.
const ALL: [&str; 10] = [
    "Server",
    "Clients",
    "Memory",
    "Persistence",
    "Stats",
    "Replication",
    "CPU",
    "Commandstats",
    "Errorstats",
    "Keyspace",
];

async fn info(client: &mut Client, args: &[&str]) -> String {
    let mut command = vec!["INFO"];
    command.extend_from_slice(args);
    match client.call(&command).await {
        Value::Bulk(info) => info,
        reply => panic!("INFO {args:?} replied {reply:?}"),
    }
}

/// The titles of the sections in `info`, in order.
fn titles(info: &str) -> Vec<&str> {
    info.split("\r\n")
        .filter_map(|line| line.strip_prefix("# "))
        .collect()
}

/// The value of `name` in `info`.
fn field<'a>(info: &'a str, name: &str) -> &'a str {
    info.split("\r\n")
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
        .unwrap_or_else(|| panic!("no {name} in {info}"))
}

fn number(info: &str, name: &str) -> u64 {
    field(info, name)
        .parse()
        .unwrap_or_else(|_| panic!("{name} is not a number in {info}"))
}

#[tokio::test]
async fn sections_come_in_redis_order_with_headers() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    for args in [&[][..], &["default"], &["all"], &["everything"], &["ALL"]] {
        let reply = info(&mut client, args).await;
        // `commandstats` is not among Redis' default sections.
        let expected: Vec<&str> = ALL
            .into_iter()
            .filter(|&title| title != "Commandstats" || !matches!(args, [] | ["default"]))
            .collect();
        assert_eq!(titles(&reply), expected, "INFO {args:?}");
        // As Redis lays it out: each section a header and its fields, a
        // blank line between sections, and a line end after the last.
        assert!(reply.starts_with("# Server\r\nredis_version:8.12.0\r\n"));
        assert!(reply.ends_with("\r\n"), "{reply:?}");
        assert!(!reply.ends_with("\r\n\r\n"), "{reply:?}");
        for title in &expected[1..] {
            assert!(
                reply.contains(&format!("\r\n\r\n# {title}\r\n")),
                "{title} in {reply:?}"
            );
        }
        assert!(!reply.contains("\r\n\r\n\r\n"), "{reply:?}");
    }
    client.finish().await;
}

#[tokio::test]
async fn only_the_requested_sections_are_given() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let reply = info(&mut client, &["replication"]).await;
    assert!(
        reply.starts_with("# Replication\r\nrole:master\r\n"),
        "{reply:?}"
    );
    assert_eq!(titles(&reply), ["Replication"]);
    // The persistence fields have a section of their own.
    assert!(!reply.contains("aof_enabled"), "{reply:?}");
    assert!(!reply.contains("rdb_saves"), "{reply:?}");
    let reply = info(&mut client, &["persistence"]).await;
    assert_eq!(titles(&reply), ["Persistence"]);
    assert_eq!(field(&reply, "loading"), "0");
    assert_eq!(field(&reply, "aof_enabled"), "0");
    assert_eq!(field(&reply, "rdb_saves"), "0");
    assert!(!reply.contains("role:"), "{reply:?}");
    // Asked in any order, any case, and more than once, sections come
    // once each in Redis' order.
    let reply = info(&mut client, &["cpu", "SERVER", "keyspace", "Server"]).await;
    assert_eq!(titles(&reply), ["Server", "CPU", "Keyspace"]);
    for name in [
        "clients",
        "memory",
        "stats",
        "cpu",
        "keyspace",
        "server",
        "persistence",
    ] {
        let reply = info(&mut client, &[name]).await;
        assert_eq!(titles(&reply).len(), 1, "INFO {name}: {reply:?}");
        assert!(
            titles(&reply)[0].eq_ignore_ascii_case(name),
            "INFO {name}: {reply:?}"
        );
    }
    // A section this server does not know gives nothing, as in Redis, and
    // alongside a known one adds nothing.
    assert_eq!(client.call(&["INFO", "nosuch"]).await, bulk(""));
    let reply = info(&mut client, &["nosuch", "clients"]).await;
    assert_eq!(titles(&reply), ["Clients"]);
    client.finish().await;
}

#[tokio::test]
async fn server_section_describes_the_process() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let reply = info(&mut client, &["server"]).await;
    assert_eq!(field(&reply, "redis_version"), "8.12.0");
    assert_eq!(field(&reply, "redis_mode"), "standalone");
    assert_eq!(field(&reply, "tcp_port"), port.to_string());
    assert_eq!(number(&reply, "process_id"), u64::from(std::process::id()));
    assert_eq!(field(&reply, "hz"), "10");
    let run_id = field(&reply, "run_id");
    assert_eq!(run_id.len(), 40);
    assert!(run_id.bytes().all(|b| b.is_ascii_hexdigit()), "{run_id}");
    assert!(number(&reply, "uptime_in_seconds") < 600);
    assert_eq!(number(&reply, "uptime_in_days"), 0);
    // The run ID stays for the life of the server.
    let again = info(&mut client, &["server"]).await;
    assert_eq!(field(&again, "run_id"), run_id);
    let cpu = info(&mut client, &["cpu"]).await;
    for name in ["used_cpu_sys", "used_cpu_user"] {
        let value = field(&cpu, name);
        let (secs, micros) = value.split_once('.').unwrap();
        assert!(secs.parse::<u64>().is_ok(), "{name}:{value}");
        assert_eq!(micros.len(), 6, "{name}:{value}");
    }
    let memory = info(&mut client, &["memory"]).await;
    assert!(number(&memory, "used_memory") > 0, "{memory}");
    assert_eq!(field(&memory, "mem_allocator"), "jemalloc-5.3.0");
    client.finish().await;
}

/// `total_commands_processed` counts what `CLIENT LIST` counts as
/// `tot-cmds`: commands that ran, not those refused or queued in `MULTI`,
/// and keeps counting those of clients that have gone.
#[tokio::test]
async fn total_commands_processed_counts_commands_that_ran() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let tot_cmds = |line: Value| -> u64 {
        let Value::Bulk(line) = line else {
            panic!("CLIENT LIST replied {line:?}")
        };
        line.split_whitespace()
            .find_map(|field| field.strip_prefix("tot-cmds="))
            .unwrap()
            .parse()
            .unwrap()
    };
    let id = client.id().await.to_string();
    let before = number(
        &info(&mut client, &["stats"]).await,
        "total_commands_processed",
    );
    let mine = tot_cmds(client.call(&["CLIENT", "LIST", "ID", &id]).await);
    client.call(&["PING"]).await;
    client.call(&["NOSUCH"]).await;
    client.call(&["GET"]).await;
    assert_eq!(client.call(&["MULTI"]).await, ok());
    client.call(&["SET", "k", "v"]).await;
    client.call(&["EXEC"]).await;
    let after = number(
        &info(&mut client, &["stats"]).await,
        "total_commands_processed",
    );
    // INFO, CLIENT LIST, PING, MULTI, SET and EXEC.
    assert_eq!(after - before, 6, "before {before}, after {after}");
    let now = tot_cmds(client.call(&["CLIENT", "LIST", "ID", &id]).await);
    // CLIENT LIST, PING, MULTI, SET, EXEC and INFO.
    assert_eq!(now - mine, 6);

    let mut other = Client::connect(port).await;
    other.call(&["PING"]).await;
    other.call(&["PING"]).await;
    // `finish` sends an `ECHO`.
    other.finish().await;
    let reply = info(&mut client, &["stats"]).await;
    let total = number(&reply, "total_commands_processed");
    // INFO, CLIENT LIST, the two PINGs and the ECHO.
    assert_eq!(total - after, 5, "{reply}");
    client.finish().await;
}

/// Without cluster mode, as Redis 8.12 with `cluster-enabled no`: no
/// cluster bus connections, right after `connected_clients`.
#[tokio::test]
async fn clients_section_shows_no_cluster_connections() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let reply = info(&mut client, &["clients"]).await;
    let names: Vec<&str> = reply
        .split("\r\n")
        .filter_map(|line| Some(line.split_once(':')?.0))
        .collect();
    assert_eq!(
        names[..3],
        ["connected_clients", "cluster_connections", "maxclients"],
        "{reply}"
    );
    assert_eq!(number(&reply, "cluster_connections"), 0, "{reply}");
}

#[tokio::test]
async fn clients_section_counts_blocked_clients() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let reply = info(&mut client, &["clients"]).await;
    assert_eq!(number(&reply, "connected_clients"), 1, "{reply}");
    assert_eq!(number(&reply, "blocked_clients"), 0, "{reply}");
    let mut blocked = Client::connect(port).await;
    let id = blocked.id().await;
    blocked.send(&["BLPOP", "list", "0"]).await;
    client.wait_until_blocked(id).await;
    let reply = info(&mut client, &["clients"]).await;
    assert_eq!(number(&reply, "connected_clients"), 2, "{reply}");
    assert_eq!(number(&reply, "blocked_clients"), 1, "{reply}");
    assert_eq!(client.call(&["RPUSH", "list", "x"]).await, int(1));
    blocked.reply().await;
    let reply = info(&mut client, &["clients"]).await;
    assert_eq!(number(&reply, "blocked_clients"), 0, "{reply}");
    // A client held by a pause is not counted, as in Redis.
    assert_eq!(
        client.call(&["CLIENT", "PAUSE", "10000", "WRITE"]).await,
        ok()
    );
    blocked.send(&["SET", "k", "v"]).await;
    // A paused client shows the `b` flag too.
    client.wait_until_blocked(id).await;
    let reply = info(&mut client, &["clients"]).await;
    assert_eq!(number(&reply, "blocked_clients"), 0, "{reply}");
    assert_eq!(client.call(&["CLIENT", "UNPAUSE"]).await, ok());
    assert_eq!(blocked.reply().await, ok());
    blocked.finish().await;
    client.finish().await;
}
