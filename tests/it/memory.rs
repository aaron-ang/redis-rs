//! `MEMORY`: a key's cost as Redis 8.12 counts it, and this process's
//! memory as its allocator reports it.

use crate::common;

use common::{bulk, err, int, ok, Client, Value};

// As the binary, so the allocator's statistics cover the servers here.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

async fn usage(client: &mut Client, args: &[&str]) -> i64 {
    let mut command = vec!["MEMORY", "USAGE"];
    command.extend_from_slice(args);
    match client.call(&command).await {
        Value::Integer(n) => n,
        reply => panic!("{args:?} replied {reply:?}"),
    }
}

#[tokio::test]
async fn usage_counts_a_key_as_redis_does() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    // The figures Redis 8.12 reports for the same keys.
    for (args, bytes) in [
        (&["SET", "s", "hello"][..], 32),
        (&["SET", "e", "hello", "EX", "100"][..], 40),
        (&["SET", "n", "12345"][..], 20),
        (&["RPUSH", "l", "a", "b", "c"][..], 36),
        (&["ZADD", "z", "1", "a", "2", "b", "1.5", "c"][..], 45),
        (&["XADD", "x", "1-1", "field", "value0"][..], 290),
    ] {
        client.call(args).await;
        assert_eq!(usage(&mut client, &[args[1]]).await, bytes, "{args:?}");
    }
    // An embedded string's expiry is allocated with it.
    let value = "x".repeat(33);
    assert_eq!(client.call(&["SET", "k", &value, "EX", "100"]).await, ok());
    assert_eq!(usage(&mut client, &["k"]).await, 80);
    assert_eq!(client.call(&["APPEND", "s", "!"]).await, int(6));
    assert_eq!(usage(&mut client, &["s"]).await, 36);
    assert_eq!(
        client.call(&["MEMORY", "USAGE", "missing"]).await,
        Value::Null
    );
    // A larger value costs more, however many members are sampled.
    let small = usage(&mut client, &["l"]).await;
    let mut push = vec!["RPUSH", "l"];
    push.extend(std::iter::repeat_n("element", 1000));
    client.call(&push).await;
    assert!(usage(&mut client, &["l"]).await > small + 7000);
    let few = usage(&mut client, &["l", "SAMPLES", "1"]).await;
    assert_eq!(usage(&mut client, &["l", "SAMPLES", "0"]).await, few);
    client.finish().await;
}

#[tokio::test]
async fn usage_checks_its_options_before_the_key() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    for (args, reply) in [
        (&["missing", "SAMPLES", "-1"][..], "ERR syntax error"),
        (
            &["missing", "SAMPLES", "x"][..],
            "ERR value is not an integer or out of range",
        ),
        (&["missing", "SAMPLES"][..], "ERR syntax error"),
        (&["missing", "SAMPLE", "3"][..], "ERR syntax error"),
    ] {
        let mut command = vec!["MEMORY", "USAGE"];
        command.extend_from_slice(args);
        assert_eq!(client.call(&command).await, err(reply), "{args:?}");
    }
    assert_eq!(
        client
            .call(&["MEMORY", "USAGE", "missing", "SAMPLES", "1", "samples", "0"])
            .await,
        Value::Null
    );
    assert_eq!(
        client.call(&["MEMORY", "USAGE"]).await,
        err("ERR wrong number of arguments for 'memory|usage' command")
    );
    client.finish().await;
}

/// The names of `MEMORY STATS` in Redis 8.12's order, with `db.0` after
/// `hash.templates` once database 0 holds keys.
const STATS: [&str; 36] = [
    "peak.allocated",
    "total.allocated",
    "startup.allocated",
    "replication.backlog",
    "replica.fullsync.buffer",
    "clients.slaves",
    "clients.normal",
    "clients.normal.shared",
    "clients.normal.unshared",
    "cluster.links",
    "aof.buffer",
    "lua.caches",
    "functions.caches",
    "script.VMs",
    "hash.templates",
    "overhead.db.hashtable.lut",
    "overhead.db.hashtable.rehashing",
    "overhead.total",
    "db.dict.rehashing.count",
    "keys.count",
    "keys.bytes-per-key",
    "dataset.bytes",
    "dataset.percentage",
    "peak.percentage",
    "allocator.allocated",
    "allocator.active",
    "allocator.resident",
    "allocator.muzzy",
    "allocator-fragmentation.ratio",
    "allocator-fragmentation.bytes",
    "allocator-rss.ratio",
    "allocator-rss.bytes",
    "rss-overhead.ratio",
    "rss-overhead.bytes",
    "fragmentation",
    "fragmentation.bytes",
];

/// `MEMORY STATS` as names and their values.
async fn stats(client: &mut Client) -> Vec<(String, Value)> {
    let Value::Array(items) = client.call(&["MEMORY", "STATS"]).await else {
        panic!("MEMORY STATS is not an array");
    };
    items
        .chunks(2)
        .map(|pair| match &pair[0] {
            Value::Bulk(name) => (name.clone(), pair[1].clone()),
            name => panic!("{name:?} is not a name"),
        })
        .collect()
}

fn field<'a>(stats: &'a [(String, Value)], name: &str) -> &'a Value {
    &stats.iter().find(|(n, _)| n == name).unwrap().1
}

#[tokio::test]
async fn stats_lists_redis_fields_in_redis_order() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    client.call(&["FLUSHALL"]).await;
    let empty = stats(&mut client).await;
    let names: Vec<&str> = empty.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, STATS);
    assert_eq!(client.call(&["MSET", "a", "1", "b", "2"]).await, ok());
    let full = stats(&mut client).await;
    let names: Vec<&str> = full.iter().map(|(name, _)| name.as_str()).collect();
    let mut expected = STATS.to_vec();
    expected.insert(15, "db.0");
    assert_eq!(names, expected);
    assert_eq!(field(&full, "keys.count"), &int(2));
    let Value::Array(db) = field(&full, "db.0") else {
        panic!("db.0 is not a map");
    };
    assert_eq!(db[0], bulk("overhead.hashtable.main"));
    assert!(matches!(db[1], Value::Integer(n) if n > 0));
    let Value::Integer(total) = *field(&full, "total.allocated") else {
        panic!("total.allocated is not an integer");
    };
    assert!(total > 0);
    let Value::Integer(peak) = *field(&full, "peak.allocated") else {
        panic!("peak.allocated is not an integer");
    };
    assert!(peak >= total);
    for name in ["dataset.percentage", "peak.percentage", "fragmentation"] {
        let Value::Bulk(ratio) = field(&full, name) else {
            panic!("{name} is not a bulk string");
        };
        assert!(ratio.parse::<f64>().is_ok(), "{name} is {ratio}");
    }
    client.finish().await;
}

#[tokio::test]
async fn the_other_subcommands_reply_as_redis_does() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let Value::Bulk(report) = client.call(&["MEMORY", "DOCTOR"]).await else {
        panic!("MEMORY DOCTOR is not a bulk string");
    };
    assert!(
        report.starts_with("Hi Sam") || report.starts_with("Sam, I detected"),
        "{report}"
    );
    let Value::Bulk(stats) = client.call(&["MEMORY", "MALLOC-STATS"]).await else {
        panic!("MEMORY MALLOC-STATS is not a bulk string");
    };
    assert!(stats.starts_with("___ Begin jemalloc statistics ___"));
    assert_eq!(client.call(&["MEMORY", "PURGE"]).await, ok());
    let Value::Array(help) = client.call(&["memory", "help"]).await else {
        panic!("MEMORY HELP is not an array");
    };
    assert_eq!(help.len(), 14);
    assert_eq!(
        help[0],
        Value::String("MEMORY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:".into())
    );
    for (args, reply) in [
        (
            &["MEMORY"][..],
            "ERR wrong number of arguments for 'memory' command",
        ),
        (
            &["MEMORY", "FOO"][..],
            "ERR unknown subcommand 'FOO'. Try MEMORY HELP.",
        ),
        (
            &["MEMORY", "STATS", "x"][..],
            "ERR wrong number of arguments for 'memory|stats' command",
        ),
        (
            &["MEMORY", "PURGE", "x"][..],
            "ERR wrong number of arguments for 'memory|purge' command",
        ),
        (
            &["MEMORY", "HELP", "x"][..],
            "ERR wrong number of arguments for 'memory|help' command",
        ),
    ] {
        assert_eq!(client.call(args).await, err(reply), "{args:?}");
    }
    client.finish().await;
}
