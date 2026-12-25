//! `maxmemory` and eviction, as Redis 8.12 runs them: the settings, the
//! `OOM` refusal, which keys each policy evicts, the `INFO` fields, and the
//! `DEL`s evictions propagate. Eviction reads the memory the binary's
//! allocator counts, so those tests run the binary itself; each fills only
//! a few megabytes.

use crate::common;

use std::time::Duration;

use common::binary::{free_port, try_spawn, Server};
use common::{bulk, err, int, ok, simple, Client, Value};
use tokio::time::sleep;

const OOM: &str = "OOM command not allowed when used memory > 'maxmemory'.";

/// A value of about a kilobyte, so a few thousand keys fill megabytes.
fn value() -> String {
    "x".repeat(1000)
}

/// The field `name` of `INFO`.
async fn info(client: &mut Client, name: &str) -> String {
    let Value::Bulk(text) = client.call(&["INFO"]).await else {
        panic!("INFO replied otherwise");
    };
    let prefix = format!("{name}:");
    text.split("\r\n")
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("no {name} in INFO"))
        .to_owned()
}

async fn info_u64(client: &mut Client, name: &str) -> u64 {
    info(client, name).await.parse().unwrap()
}

/// A server run as the binary, its port, and its directory.
struct Binary {
    _server: Server,
    port: u16,
    dir: tempfile::TempDir,
}

/// The binary, with `args`, in a directory of its own, and a client.
async fn start(args: &[&str]) -> (Binary, Client) {
    let dir = tempfile::tempdir().unwrap();
    for _ in 0..5 {
        let port = free_port();
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_redis-rs"));
        command
            .args(["--port", &port.to_string(), "--dir"])
            .arg(dir.path())
            .args(args);
        if let Some((server, client)) = try_spawn(port, command, dir.path()).await {
            let binary = Binary {
                _server: server,
                port,
                dir,
            };
            return (binary, client);
        }
    }
    panic!("every port tried was taken before the server could bind it");
}

/// A command of binary parts, RESP-encoded.
fn encode_bytes(parts: &[&[u8]]) -> Vec<u8> {
    let mut frame = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        frame.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        frame.extend_from_slice(part);
        frame.extend_from_slice(b"\r\n");
    }
    frame
}

/// `DUMP key`, read raw, as the payload is not UTF-8.
async fn dump(client: &mut Client, key: &str) -> Vec<u8> {
    client.send(&["DUMP", key]).await;
    let header = client.read_until(b"\r\n").await;
    let len: usize = std::str::from_utf8(&header[1..header.len() - 2])
        .unwrap()
        .parse()
        .unwrap();
    let mut payload = client.read_exact(len + 2).await;
    payload.truncate(len);
    payload
}

/// `RESTORE key 0 <payload> REPLACE <option> <amount>`, as `DUMP` gave it.
async fn restore_with(client: &mut Client, key: &str, option: &str, amount: &str) -> Value {
    let payload = dump(client, key).await;
    let parts: [&[u8]; 7] = [
        b"RESTORE",
        key.as_bytes(),
        b"0",
        &payload,
        b"REPLACE",
        option.as_bytes(),
        amount.as_bytes(),
    ];
    client.raw_write(&encode_bytes(&parts)).await;
    client.reply().await
}

/// Set `maxmemory` to `headroom` bytes over what the server uses now.
async fn limit_to(client: &mut Client, headroom: u64) -> u64 {
    let limit = info_u64(client, "used_memory").await + headroom;
    let limit_arg = limit.to_string();
    assert_eq!(
        client
            .call(&["CONFIG", "SET", "maxmemory", &limit_arg])
            .await,
        ok()
    );
    limit
}

/// Write `count` keys named `prefix:<n>`, each with `ttl` seconds to live
/// if given, in one pipeline, and return their replies.
async fn fill(client: &mut Client, prefix: &str, count: usize, ttl: Option<u64>) -> Vec<Value> {
    let value = value();
    let ttl = ttl.map(|secs| secs.to_string());
    let names: Vec<String> = (0..count).map(|n| format!("{prefix}:{n}")).collect();
    let commands: Vec<Vec<&str>> = names
        .iter()
        .map(|name| match &ttl {
            Some(ttl) => vec!["SET", name.as_str(), &value, "EX", ttl],
            None => vec!["SET", name.as_str(), &value],
        })
        .collect();
    let commands: Vec<&[&str]> = commands.iter().map(Vec::as_slice).collect();
    client.send_many(&commands).await;
    client.replies(count).await
}

/// How many of the keys named `prefix:<n>`, for `n` below `count`, exist.
async fn surviving(client: &mut Client, prefix: &str, count: usize) -> usize {
    let names: Vec<String> = (0..count).map(|n| format!("{prefix}:{n}")).collect();
    let mut command = vec!["EXISTS"];
    command.extend(names.iter().map(String::as_str));
    match client.call(&command).await {
        Value::Integer(n) => usize::try_from(n).unwrap(),
        reply => panic!("EXISTS replied {reply:?}"),
    }
}

#[tokio::test]
async fn settings_are_shown_and_changed_at_runtime_as_redis_does() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    for (name, default) in [
        ("maxmemory", "0"),
        ("maxmemory-policy", "noeviction"),
        ("maxmemory-samples", "5"),
        ("maxmemory-eviction-tenacity", "10"),
        ("lfu-log-factor", "10"),
        ("lfu-decay-time", "1"),
        ("replica-ignore-maxmemory", "yes"),
        ("slave-ignore-maxmemory", "yes"),
        ("lazyfree-lazy-eviction", "no"),
    ] {
        assert_eq!(
            client.call(&["CONFIG", "GET", name]).await,
            Value::Array(vec![bulk(name), bulk(default)]),
            "{name}"
        );
    }
    for (name, value, shown) in [
        ("maxmemory", "10K", "10000"),
        ("maxmemory", "1gb", "1073741824"),
        (
            "maxmemory",
            "99999999999999999999999gb",
            "18446744073709551615",
        ),
        ("maxmemory-policy", "ALLKEYS-LRU", "allkeys-lru"),
        ("maxmemory-samples", "64", "64"),
        ("maxmemory-eviction-tenacity", "100", "100"),
        ("lfu-log-factor", "0", "0"),
        ("lfu-decay-time", "0", "0"),
        ("slave-ignore-maxmemory", "no", "no"),
        ("lazyfree-lazy-eviction", "yes", "yes"),
    ] {
        assert_eq!(client.call(&["CONFIG", "SET", name, value]).await, ok());
        assert_eq!(
            client.call(&["CONFIG", "GET", name]).await,
            Value::Array(vec![bulk(name), bulk(shown)]),
            "{name} {value}"
        );
    }
    let failed = |name: &str, reason: &str| {
        format!("-ERR CONFIG SET failed (possibly related to argument '{name}') - {reason}\r\n")
    };
    for (name, value, reason) in [
        ("maxmemory", "-1", "argument must be a memory value"),
        ("maxmemory", "1tb", "argument must be a memory value"),
        ("maxmemory", "1.5mb", "argument must be a memory value"),
        (
            "maxmemory-policy",
            "foo",
            "argument(s) must be one of the following: volatile-lru, volatile-lfu, \
             volatile-random, volatile-ttl, volatile-lrm, allkeys-lru, allkeys-lfu, \
             allkeys-random, allkeys-lrm, noeviction",
        ),
        (
            "maxmemory-samples",
            "0",
            "argument must be between 1 and 64 inclusive",
        ),
        (
            "maxmemory-eviction-tenacity",
            "101",
            "argument must be between 0 and 100 inclusive",
        ),
        (
            "lfu-log-factor",
            "-1",
            "argument must be between 0 and 2147483647 inclusive",
        ),
        (
            "replica-ignore-maxmemory",
            "maybe",
            "argument must be 'yes' or 'no'",
        ),
    ] {
        client.send(&["CONFIG", "SET", name, value]).await;
        client.expect_raw(failed(name, reason)).await;
    }
    client.finish().await;
}

/// `OBJECT FREQ` answers only under an LFU policy, and `OBJECT IDLETIME`
/// only under another, as Redis words it; a missing key is null either
/// way. `RESTORE`'s `FREQ` sets the count under an LFU policy.
#[tokio::test]
async fn object_freq_and_idletime_follow_the_policy() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let lfu_off = "-ERR An LFU maxmemory policy is not selected, access frequency not tracked. \
        Please note that when switching between policies at runtime LRU and LFU data will \
        take some time to adjust.\r\n";
    let lfu_on = "-ERR An LFU maxmemory policy is selected, idle time not tracked. Please note \
        that when switching between policies at runtime LRU and LFU data will take some time \
        to adjust.\r\n";
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    client.send(&["OBJECT", "FREQ", "k"]).await;
    client.expect_raw(lfu_off).await;
    assert_eq!(client.call(&["OBJECT", "IDLETIME", "k"]).await, int(0));
    assert_eq!(
        client
            .call(&["CONFIG", "SET", "maxmemory-policy", "volatile-lfu"])
            .await,
        ok()
    );
    assert_eq!(
        client.call(&["OBJECT", "FREQ", "missing"]).await,
        Value::Null
    );
    assert_eq!(
        client.call(&["OBJECT", "IDLETIME", "missing"]).await,
        Value::Null
    );
    client.send(&["OBJECT", "IDLETIME", "k"]).await;
    client.expect_raw(lfu_on).await;
    // A key written under an LFU policy starts at 5.
    assert_eq!(client.call(&["SET", "n", "v"]).await, ok());
    assert_eq!(client.call(&["OBJECT", "FREQ", "n"]).await, int(5));
    // Every read counts with a factor of 0.
    assert_eq!(
        client.call(&["CONFIG", "SET", "lfu-log-factor", "0"]).await,
        ok()
    );
    for _ in 0..3 {
        assert_eq!(client.call(&["GET", "n"]).await, bulk("v"));
    }
    assert_eq!(client.call(&["OBJECT", "FREQ", "n"]).await, int(8));
    // A write counts once, for its lookup, and the value it stores keeps
    // the count, as Redis gives 9, 11, 12, 13 and 14.
    assert_eq!(client.call(&["SET", "n", "w"]).await, ok());
    assert_eq!(client.call(&["OBJECT", "FREQ", "n"]).await, int(9));
    assert_eq!(client.call(&["GETSET", "n", "x"]).await, bulk("w"));
    assert_eq!(client.call(&["OBJECT", "FREQ", "n"]).await, int(11));
    assert_eq!(client.call(&["APPEND", "n", "y"]).await, int(2));
    assert_eq!(client.call(&["OBJECT", "FREQ", "n"]).await, int(12));
    assert_eq!(client.call(&["MSET", "n", "z"]).await, ok());
    assert_eq!(client.call(&["OBJECT", "FREQ", "n"]).await, int(13));
    assert_eq!(client.call(&["SETRANGE", "n", "0", "a"]).await, int(1));
    assert_eq!(client.call(&["OBJECT", "FREQ", "n"]).await, int(14));
    assert_eq!(
        client.call(&["SET", "n", "b", "NX", "GET"]).await,
        bulk("a")
    );
    assert_eq!(client.call(&["OBJECT", "FREQ", "n"]).await, int(16));
    assert_eq!(client.call(&["SETNX", "n", "c"]).await, int(0));
    assert_eq!(client.call(&["OBJECT", "FREQ", "n"]).await, int(17));
    // A renamed or moved key starts anew, as Redis' `dbAddInternal`.
    assert_eq!(client.call(&["RENAME", "n", "n2"]).await, ok());
    assert_eq!(client.call(&["OBJECT", "FREQ", "n2"]).await, int(5));
    let msetex = ["MSETEX", "1", "n2", "w", "XX", "EX", "100"];
    assert_eq!(client.call(&msetex).await, int(1));
    assert_eq!(client.call(&["OBJECT", "FREQ", "n2"]).await, int(7));
    assert_eq!(client.call(&["MOVE", "n2", "1"]).await, int(1));
    assert_eq!(client.call(&["SELECT", "1"]).await, ok());
    assert_eq!(client.call(&["OBJECT", "FREQ", "n2"]).await, int(5));
    assert_eq!(client.call(&["SELECT", "0"]).await, ok());
    // A removal counts once, whether or not it removes anything.
    assert_eq!(
        client.call(&["ZADD", "z", "1", "a", "2", "b"]).await,
        int(2)
    );
    assert_eq!(client.call(&["ZREM", "z", "a"]).await, int(1));
    assert_eq!(client.call(&["OBJECT", "FREQ", "z"]).await, int(6));
    assert_eq!(client.call(&["ZREM", "z", "nope"]).await, int(0));
    assert_eq!(client.call(&["OBJECT", "FREQ", "z"]).await, int(7));
    assert_eq!(client.call(&["SET", "i", "5"]).await, ok());
    client.call(&["INCREX", "i", "EX", "100"]).await;
    assert_eq!(client.call(&["OBJECT", "FREQ", "i"]).await, int(6));
    // `SORT ... STORE` keeps the count of the key it replaces.
    assert_eq!(client.call(&["RPUSH", "l", "3", "1", "2"]).await, int(3));
    assert_eq!(client.call(&["SET", "dst", "x"]).await, ok());
    assert_eq!(client.call(&["OBJECT", "FREQ", "dst"]).await, int(5));
    assert_eq!(client.call(&["SORT", "l", "STORE", "dst"]).await, int(3));
    assert_eq!(client.call(&["OBJECT", "FREQ", "dst"]).await, int(6));
    assert_eq!(client.call(&["SET", "r", "v"]).await, ok());
    assert_eq!(restore_with(&mut client, "r", "FREQ", "200").await, ok());
    assert_eq!(client.call(&["OBJECT", "FREQ", "r"]).await, int(200));
    client.finish().await;
}

/// `OBJECT IDLETIME key`, which must be from `idle` to a few seconds more,
/// as the clock may tick meanwhile.
async fn assert_idle(client: &mut Client, key: &str, idle: i64) {
    let Value::Integer(got) = client.call(&["OBJECT", "IDLETIME", key]).await else {
        panic!("OBJECT IDLETIME replied otherwise");
    };
    assert!((idle..=idle + 5).contains(&got), "{key}: {got}, not {idle}");
}

/// An RDB file keeps each key's idle time under an LRU policy and its
/// access count under an LFU one, as Redis' `rdbSaveKeyValuePair` saves
/// them and `rdbLoad` sets them again. Redis 8.12 gives the same replies:
/// under another policy neither is saved, so a key loads as new, and a
/// count or an idle time saved under one kind of policy is ignored
/// under the other.
#[tokio::test]
async fn a_reload_keeps_idle_times_and_access_counts() {
    // Counts do not decay, so a minute passing does not change them.
    let (_server, mut client) = start(&[
        "--maxmemory-policy",
        "allkeys-lru",
        "--enable-debug-command",
        "yes",
        "--lfu-decay-time",
        "0",
    ])
    .await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(
        restore_with(&mut client, "k", "IDLETIME", "1000").await,
        ok()
    );
    assert_eq!(client.call(&["DEBUG", "RELOAD"]).await, ok());
    assert_idle(&mut client, "k", 1000).await;
    // Saved under an LRU policy, loaded under an LRM one, which sets the
    // idle time too.
    assert_eq!(client.call(&["SAVE"]).await, ok());
    let policy = ["CONFIG", "SET", "maxmemory-policy", "allkeys-lrm"];
    assert_eq!(client.call(&policy).await, ok());
    assert_eq!(client.call(&["DEBUG", "RELOAD", "NOSAVE"]).await, ok());
    assert_idle(&mut client, "k", 1000).await;
    // An LRM policy saves no idle time.
    assert_eq!(client.call(&["DEBUG", "RELOAD"]).await, ok());
    assert_idle(&mut client, "k", 0).await;
    let policy = ["CONFIG", "SET", "maxmemory-policy", "allkeys-lru"];
    assert_eq!(client.call(&policy).await, ok());
    assert_eq!(
        restore_with(&mut client, "k", "IDLETIME", "1000").await,
        ok()
    );
    let policy = ["CONFIG", "SET", "maxmemory-policy", "noeviction"];
    assert_eq!(client.call(&policy).await, ok());
    assert_eq!(client.call(&["DEBUG", "RELOAD"]).await, ok());
    assert_idle(&mut client, "k", 0).await;

    let policy = ["CONFIG", "SET", "maxmemory-policy", "volatile-lfu"];
    assert_eq!(client.call(&policy).await, ok());
    assert_eq!(restore_with(&mut client, "k", "FREQ", "200").await, ok());
    assert_eq!(client.call(&["DEBUG", "RELOAD"]).await, ok());
    assert_eq!(client.call(&["OBJECT", "FREQ", "k"]).await, int(200));
    // Saved under an LFU policy, loaded under an LRU one: as new.
    assert_eq!(client.call(&["SAVE"]).await, ok());
    let policy = ["CONFIG", "SET", "maxmemory-policy", "volatile-lru"];
    assert_eq!(client.call(&policy).await, ok());
    assert_eq!(
        restore_with(&mut client, "k", "IDLETIME", "1000").await,
        ok()
    );
    assert_eq!(client.call(&["DEBUG", "RELOAD", "NOSAVE"]).await, ok());
    assert_idle(&mut client, "k", 0).await;
    client.finish().await;
}

/// A replica's full resync loads the idle times its leader saved.
#[tokio::test]
async fn a_full_resync_keeps_idle_times_and_access_counts() {
    for (policy, option, amount) in [
        ("allkeys-lru", "IDLETIME", "1000"),
        ("allkeys-lfu", "FREQ", "200"),
    ] {
        // Counts do not decay, so a minute passing does not change them.
        let no_decay = ["--lfu-decay-time", "0"];
        let (leader_server, mut leader) =
            start(&[&["--maxmemory-policy", policy][..], &no_decay].concat()).await;
        assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
        assert_eq!(restore_with(&mut leader, "k", option, amount).await, ok());
        let leader_arg = format!("127.0.0.1 {}", leader_server.port);
        let replica_args = ["--replicaof", &leader_arg, "--maxmemory-policy", policy];
        let (_replica, mut replica) = start(&[&replica_args[..], &no_decay].concat()).await;
        wait_for_keys(&mut replica, 1).await;
        if option == "FREQ" {
            assert_eq!(replica.call(&["OBJECT", "FREQ", "k"]).await, int(200));
        } else {
            assert_idle(&mut replica, "k", 1000).await;
        }
        leader.finish().await;
        replica.finish().await;
    }
}

/// Under `noeviction`, or a policy with nothing to evict, a command that
/// may grow the dataset is refused over the limit, queued or run by
/// `EXEC`, while others run.
#[tokio::test]
async fn writes_are_refused_when_nothing_can_be_evicted() {
    let (server, mut client) = start(&[]).await;
    let mut other = Client::connect(server.port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["SET", "queued", "v"]).await, simple("QUEUED"));
    assert_eq!(other.call(&["CONFIG", "SET", "maxmemory", "1"]).await, ok());
    client.send(&["EXEC"]).await;
    client
        .expect_raw(format!(
            "-EXECABORT Transaction discarded because of: {OOM}\r\n"
        ))
        .await;
    client.send(&["SET", "a", "b"]).await;
    client.expect_raw(format!("-{OOM}\r\n")).await;
    assert_eq!(client.call(&["GET", "k"]).await, bulk("v"));
    // Refused as it is queued, which fails the transaction.
    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["SET", "a", "b"]).await, err(OOM));
    assert_eq!(client.call(&["GET", "k"]).await, simple("QUEUED"));
    assert_eq!(
        client.call(&["EXEC"]).await,
        err("EXECABORT Transaction discarded because of previous errors.")
    );
    // A transaction that only reads and deletes runs.
    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["GET", "k"]).await, simple("QUEUED"));
    assert_eq!(client.call(&["DEL", "k"]).await, simple("QUEUED"));
    assert_eq!(
        client.call(&["EXEC"]).await,
        Value::Array(vec![bulk("v"), int(1)])
    );
    // A policy for keys with an expiry has none to evict.
    assert_eq!(client.call(&["SET", "k", "v"]).await, err(OOM));
    assert_eq!(
        client
            .call(&["CONFIG", "SET", "maxmemory-policy", "volatile-lru"])
            .await,
        ok()
    );
    assert_eq!(client.call(&["SET", "k", "v"]).await, err(OOM));
    assert_eq!(info_u64(&mut client, "evicted_keys").await, 0);
    // Under the limit again, the stretch over it ends; with no limit, as
    // in Redis, it would run on.
    assert_eq!(
        client.call(&["CONFIG", "SET", "maxmemory", "1gb"]).await,
        ok()
    );
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(
        info_u64(&mut client, "current_eviction_exceeded_time").await,
        0
    );
    client.finish().await;
    other.finish().await;
}

/// A policy for keys with an expiry evicts only those, and every policy
/// keeps the memory used near the limit, as the `INFO` fields show.
#[tokio::test]
async fn each_policy_evicts_its_class_of_keys() {
    for policy in [
        "volatile-lru",
        "volatile-lfu",
        "volatile-random",
        "volatile-ttl",
        "volatile-lrm",
        "allkeys-lru",
        "allkeys-lfu",
        "allkeys-random",
        "allkeys-lrm",
    ] {
        let (_server, mut client) = start(&["--maxmemory-policy", policy]).await;
        let limit = limit_to(&mut client, 3_000_000).await;
        let volatile = policy.starts_with("volatile");
        // Keys that only an allkeys policy may evict, then keys with an
        // expiry that push the memory used over the limit.
        fill(&mut client, "keep", 1000, None).await;
        let replies = fill(&mut client, "ttl", 4000, Some(1000)).await;
        assert!(replies.iter().all(|reply| *reply == ok()), "{policy}");
        let evicted = info_u64(&mut client, "evicted_keys").await;
        assert!(evicted > 1000, "{policy}: {evicted} evicted");
        let kept = surviving(&mut client, "keep", 1000).await;
        if volatile {
            assert_eq!(kept, 1000, "{policy}");
        } else {
            assert!(kept < 1000, "{policy}: kept {kept}");
        }
        let used = info_u64(&mut client, "used_memory").await;
        assert!(used < limit + 100_000, "{policy}: {used} over {limit}");
        assert_eq!(info_u64(&mut client, "maxmemory").await, limit);
        assert_eq!(info(&mut client, "maxmemory_policy").await, policy);
        client.finish().await;
    }
}

/// The pooled policies evict the keys their score marks: the least
/// recently read, the least often read, the soonest to expire, the least
/// recently written.
#[tokio::test]
async fn pooled_policies_evict_the_worst_keys_first() {
    for (policy, mark) in [
        ("allkeys-lru", "GET"),
        ("allkeys-lfu", "FREQ"),
        ("volatile-ttl", "TTL"),
        ("allkeys-lrm", "SETRANGE"),
    ] {
        let (_server, mut client) = start(&[
            "--maxmemory-policy",
            policy,
            "--maxmemory-samples",
            "64",
            "--lfu-log-factor",
            "0",
        ])
        .await;
        // Cold keys first: an hour idle, or soon to expire.
        let ttl = (policy == "volatile-ttl").then_some(100);
        fill(&mut client, "cold", 2000, ttl).await;
        fill(&mut client, "hot", 500, Some(100_000)).await;
        if policy != "volatile-ttl" {
            let (option, amount) = if policy == "allkeys-lfu" {
                ("FREQ", "0")
            } else {
                ("IDLETIME", "3600")
            };
            for n in 0..2000 {
                let key = format!("cold:{n}");
                assert_eq!(
                    restore_with(&mut client, &key, option, amount).await,
                    ok(),
                    "{policy}"
                );
            }
        }
        // The hot keys are read, or written, now.
        for n in 0..500 {
            let key = format!("hot:{n}");
            match mark {
                "GET" => assert_ne!(client.call(&["GET", &key]).await, Value::Null),
                "FREQ" => {
                    for _ in 0..10 {
                        client.call(&["GET", &key]).await;
                    }
                }
                "SETRANGE" => {
                    assert_eq!(client.call(&["SETRANGE", &key, "0", "y"]).await, int(1000));
                }
                _ => {}
            }
        }
        limit_to(&mut client, 0).await;
        // Room for a third of the cold keys.
        fill(&mut client, "new", 600, Some(100_000)).await;
        let hot = surviving(&mut client, "hot", 500).await;
        assert!(hot >= 490, "{policy}: {hot} of 500 hot keys left");
        assert!(
            surviving(&mut client, "cold", 2000).await < 2000,
            "{policy}"
        );
        client.finish().await;
    }
}

/// Each eviction reaches the replica as its own `DEL`, or `UNLINK` with
/// lazy freeing, so it holds what the leader holds; the replica, which
/// ignores its own `maxmemory` by default, evicts nothing itself.
#[tokio::test]
async fn evictions_reach_replicas_and_the_aof() {
    for lazy in ["no", "yes"] {
        let (leader_server, mut leader) = start(&[
            "--maxmemory-policy",
            "allkeys-random",
            "--lazyfree-lazy-eviction",
            lazy,
            "--appendonly",
            "yes",
        ])
        .await;
        let leader_arg = format!("127.0.0.1 {}", leader_server.port);
        let (_replica, mut replica) =
            start(&["--replicaof", &leader_arg, "--maxmemory", "1"]).await;
        fill(&mut leader, "k", 500, None).await;
        wait_for_keys(&mut replica, 500).await;
        limit_to(&mut leader, 500_000).await;
        fill(&mut leader, "more", 2000, None).await;
        assert!(info_u64(&mut leader, "evicted_keys").await > 500);
        let size = match leader.call(&["DBSIZE"]).await {
            Value::Integer(n) => n,
            reply => panic!("DBSIZE replied {reply:?}"),
        };
        wait_for_keys(&mut replica, size).await;
        assert_eq!(info_u64(&mut replica, "evicted_keys").await, 0);
        // The AOF has a deletion for each.
        let command = if lazy == "yes" { "UNLINK" } else { "DEL" };
        let frame = format!("*2\r\n${}\r\n{command}\r\n", command.len());
        let aof = std::fs::read_dir(leader_server.dir.path().join("appendonlydir"))
            .unwrap()
            .map(|entry| std::fs::read(entry.unwrap().path()).unwrap())
            .find(|bytes| bytes.windows(frame.len()).any(|w| w == frame.as_bytes()));
        assert!(aof.is_some(), "no {command} in the AOF");
        leader.finish().await;
        replica.finish().await;
    }
}

/// Wait until `client`'s server holds `count` keys.
async fn wait_for_keys(client: &mut Client, count: i64) {
    for _ in 0..500 {
        if client.call(&["DBSIZE"]).await == int(count) {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("never reached {count} keys");
}

/// Lowering `maxmemory` under what is used evicts down to it without a
/// command to start it, as Redis' `updateMaxmemory` does.
#[tokio::test]
async fn a_lowered_limit_is_evicted_down_to() {
    let (_server, mut client) = start(&["--maxmemory-policy", "allkeys-lru"]).await;
    fill(&mut client, "k", 3000, None).await;
    let used = info_u64(&mut client, "used_memory").await;
    let target = (used - 1_500_000).to_string();
    assert_eq!(
        client.call(&["CONFIG", "SET", "maxmemory", &target]).await,
        ok()
    );
    for _ in 0..100 {
        if info_u64(&mut client, "evicted_keys").await > 1000 {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(info_u64(&mut client, "evicted_keys").await > 1000);
    assert!(info(&mut client, "maxmemory_human").await.ends_with('M'));
    client.finish().await;
}

/// Each eviction publishes `evicted`, the `e` class of keyspace
/// notifications, as Redis' `deleteEvictedKeyAndPropagate` does.
#[tokio::test]
async fn each_eviction_publishes_evicted() {
    let (server, mut client) = start(&["--maxmemory-policy", "allkeys-random"]).await;
    assert_eq!(
        client
            .call(&["CONFIG", "SET", "notify-keyspace-events", "Ee"])
            .await,
        ok()
    );
    let mut subscriber = Client::connect(server.port).await;
    assert_eq!(
        subscriber
            .call(&["SUBSCRIBE", "__keyevent@0__:evicted"])
            .await,
        common::array(vec![
            bulk("subscribe"),
            bulk("__keyevent@0__:evicted"),
            int(1)
        ])
    );
    limit_to(&mut client, 1_000_000).await;
    fill(&mut client, "k", 2000, None).await;
    let evicted = info_u64(&mut client, "evicted_keys").await;
    assert!(evicted > 0);
    let mut keys = std::collections::HashSet::new();
    for _ in 0..evicted {
        let Value::Array(message) = subscriber.reply().await else {
            panic!("not a message");
        };
        assert_eq!(message[1], bulk("__keyevent@0__:evicted"));
        let Value::Bulk(key) = &message[2] else {
            panic!("no key in {message:?}");
        };
        assert!(key.starts_with("k:"), "{key}");
        assert!(keys.insert(key.clone()), "{key} evicted twice");
    }
    assert_eq!(
        client.call(&["EXISTS", keys.iter().next().unwrap()]).await,
        int(0)
    );
    client.finish().await;
}

/// No key is evicted while clients are paused, as Redis' eviction waits
/// out a pause like any write: not before a command, nor from the cron.
/// Once the pause ends, the cron evicts down to the limit.
#[tokio::test]
async fn nothing_is_evicted_while_clients_are_paused() {
    let (_server, mut client) = start(&["--maxmemory-policy", "allkeys-lru"]).await;
    fill(&mut client, "k", 3000, None).await;
    assert_eq!(
        client.call(&["CLIENT", "PAUSE", "500", "WRITE"]).await,
        ok()
    );
    let used = info_u64(&mut client, "used_memory").await;
    let target = (used - 1_500_000).to_string();
    assert_eq!(
        client.call(&["CONFIG", "SET", "maxmemory", &target]).await,
        ok()
    );
    for _ in 0..5 {
        assert_eq!(client.call(&["GET", "k:0"]).await, bulk(&value()));
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(info_u64(&mut client, "evicted_keys").await, 0);
    assert_eq!(client.call(&["DBSIZE"]).await, int(3000));
    for _ in 0..100 {
        if info_u64(&mut client, "evicted_keys").await > 1000 {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(info_u64(&mut client, "evicted_keys").await > 1000);
    client.finish().await;
}

/// `BLESS SET key NO-EVICT` for each of the keys named `prefix:<n>`, for
/// `n` below `count`, in one pipeline.
async fn bless(client: &mut Client, prefix: &str, count: usize) {
    let names: Vec<String> = (0..count).map(|n| format!("{prefix}:{n}")).collect();
    let commands: Vec<[&str; 4]> = names
        .iter()
        .map(|name| ["BLESS", "SET", name.as_str(), "NO-EVICT"])
        .collect();
    let commands: Vec<&[&str]> = commands.iter().map(<[&str; 4]>::as_slice).collect();
    client.send_many(&commands).await;
    assert!(client.replies(count).await.iter().all(|r| *r == int(1)));
}

/// No policy evicts a blessed key, though each evicts others around it.
#[tokio::test]
async fn blessed_keys_are_never_evicted() {
    for policy in [
        "volatile-lru",
        "volatile-lfu",
        "volatile-random",
        "volatile-ttl",
        "volatile-lrm",
        "allkeys-lru",
        "allkeys-lfu",
        "allkeys-random",
        "allkeys-lrm",
    ] {
        let (_server, mut client) = start(&["--maxmemory-policy", policy]).await;
        // The blessed keys have the soonest expiry, so volatile-ttl would
        // pick them first.
        fill(&mut client, "blessed", 500, Some(100)).await;
        bless(&mut client, "blessed", 500).await;
        limit_to(&mut client, 3_000_000).await;
        let replies = fill(&mut client, "ttl", 4000, Some(1000)).await;
        assert!(replies.iter().all(|reply| *reply == ok()), "{policy}");
        let evicted = info_u64(&mut client, "evicted_keys").await;
        assert!(evicted > 1000, "{policy}: {evicted} evicted");
        assert_eq!(
            surviving(&mut client, "blessed", 500).await,
            500,
            "{policy}"
        );
        assert_eq!(info_u64(&mut client, "blessed_keys").await, 500);
        client.finish().await;
    }
}

/// With only blessed keys left to evict, writes go on while the memory
/// used is within a quarter of the limit over it, as Redis 8.12 lets it
/// reach 1.25 times `maxmemory`, and fail past that. `BLESS CLEAR` is
/// allowed even then, and frees keys to evict.
#[tokio::test]
async fn only_blessed_keys_left_are_tolerated_up_to_a_quarter_over() {
    let (_server, mut client) = start(&["--maxmemory-policy", "allkeys-lru"]).await;
    fill(&mut client, "k", 2000, None).await;
    bless(&mut client, "k", 2000).await;
    let used = info_u64(&mut client, "used_memory").await;
    let limit = (used / 10 * 9).to_string();
    assert_eq!(
        client.call(&["CONFIG", "SET", "maxmemory", &limit]).await,
        ok()
    );
    assert_eq!(client.call(&["SET", "new", "v"]).await, ok());
    assert_eq!(surviving(&mut client, "k", 2000).await, 2000);
    let limit = (used / 2).to_string();
    assert_eq!(
        client.call(&["CONFIG", "SET", "maxmemory", &limit]).await,
        ok()
    );
    assert_eq!(client.call(&["SET", "other", "v"]).await, err(OOM));
    // BLESS SET is refused as any write that may use memory.
    assert_eq!(
        client.call(&["BLESS", "SET", "new", "NO-EVICT"]).await,
        err(OOM)
    );
    assert_eq!(surviving(&mut client, "k", 2000).await, 2000);
    let names: Vec<String> = (0..1500).map(|n| format!("k:{n}")).collect();
    let commands: Vec<[&str; 4]> = names
        .iter()
        .map(|name| ["BLESS", "CLEAR", name.as_str(), "NO-EVICT"])
        .collect();
    let commands: Vec<&[&str]> = commands.iter().map(<[&str; 4]>::as_slice).collect();
    client.send_many(&commands).await;
    assert!(client.replies(1500).await.iter().all(|r| *r == int(1)));
    assert_eq!(client.call(&["SET", "other", "v"]).await, ok());
    assert!(surviving(&mut client, "k", 1500).await < 1500);
    // The keys still blessed all survive. They are counted alone: any
    // command may evict first, as Redis' `processCommand` does, so all the
    // keys less the others, counted by two commands, is off by what the
    // second evicted.
    let blessed: Vec<String> = (1500..2000).map(|n| format!("k:{n}")).collect();
    let mut exists = vec!["EXISTS"];
    exists.extend(blessed.iter().map(String::as_str));
    assert_eq!(client.call(&exists).await, int(500));
    client.finish().await;
}

/// The tolerance is for blessed keys alone: with no policy to evict, or a
/// volatile one and no expiry, writes fail as soon as the limit is passed.
#[tokio::test]
async fn the_tolerance_is_only_for_blessed_keys() {
    for policy in ["noeviction", "volatile-lru"] {
        let (_server, mut client) = start(&["--maxmemory-policy", policy]).await;
        fill(&mut client, "k", 2000, None).await;
        let used = info_u64(&mut client, "used_memory").await;
        let limit = (used / 10 * 9).to_string();
        assert_eq!(
            client.call(&["CONFIG", "SET", "maxmemory", &limit]).await,
            ok()
        );
        assert_eq!(
            client.call(&["SET", "new", "v"]).await,
            err(OOM),
            "{policy}"
        );
        client.finish().await;
    }
}
