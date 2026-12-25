//! The active expire cycle: a leader drops keys that have expired without
//! anyone touching them, `hz` times a second as Redis' `activeExpireCycle`
//! does, and sends a `DEL` per key to its replicas and its AOF, each after
//! a `SELECT` if the database changed, as Redis 8.12 writes them. A replica
//! waits for its leader's `DEL`, and a paused leader holds its expiry.

use crate::common;

use std::fs;
use std::rc::Rc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{bulk, encode, int, ok, Client, Value};
use redis_rs::{AofWriter, AppendFsync, ProtectedAction};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::time::{sleep, Instant};

const RDB: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/redis-8.12-all-types.rdb"
));

/// Unix time in milliseconds, `ms` from now.
fn unix_ms_in(ms: u64) -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    u64::try_from(now.as_millis()).unwrap() + ms
}

async fn dbsize(c: &mut Client) -> i64 {
    match c.call(&["DBSIZE"]).await {
        Value::Integer(n) => n,
        other => panic!("DBSIZE replied {other:?}"),
    }
}

/// Poll `DBSIZE`, which counts keys that have expired until they are
/// dropped, until it is `want`.
async fn wait_for_dbsize(c: &mut Client, want: i64) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let size = dbsize(c).await;
        if size == want {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "DBSIZE stayed {size}, not {want}"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

/// The value of `field` in `INFO`.
async fn info_field(c: &mut Client, field: &str) -> String {
    let Value::Bulk(info) = c.call(&["INFO"]).await else {
        panic!("INFO did not reply a bulk string");
    };
    info.split("\r\n")
        .find_map(|line| line.strip_prefix(&format!("{field}:")).map(str::to_owned))
        .unwrap_or_else(|| panic!("INFO has no {field}"))
}

fn debug_server() -> u16 {
    common::start_server_with_config(|config| {
        config.enable_debug_command = ProtectedAction::Yes;
    })
}

#[tokio::test]
async fn keys_expire_without_being_accessed() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for i in 0..200 {
        let key = format!("k{i}");
        assert_eq!(c.call(&["SET", &key, "v", "PX", "50"]).await, ok());
    }
    assert_eq!(c.call(&["SET", "kept", "v"]).await, ok());
    assert_eq!(c.call(&["SET", "later", "v", "EX", "1000"]).await, ok());
    wait_for_dbsize(&mut c, 2).await;
    assert_eq!(info_field(&mut c, "expired_keys").await, "200");
    assert_eq!(info_field(&mut c, "expired_keys_active").await, "200");
    assert_eq!(c.call(&["GET", "later"]).await, bulk("v"));
}

#[tokio::test]
async fn info_keeps_the_expiry_stats_in_redis_order_and_the_average_ttl() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "k", "v", "EX", "1000"]).await, ok());
    let Value::Bulk(info) = c.call(&["INFO"]).await else {
        panic!("INFO did not reply a bulk string");
    };
    let fields: Vec<&str> = info
        .split("\r\n")
        .filter_map(|line| line.split_once(':').map(|(name, _)| name))
        .filter(|name| name.starts_with("expire") || *name == "pubsub_channels")
        .collect();
    assert_eq!(
        fields,
        [
            "expired_subkeys",
            "expired_subkeys_active",
            "expired_keys",
            "expired_keys_active",
            "expired_stale_perc",
            "expired_time_cap_reached_count",
            "expire_cycle_cpu_milliseconds",
            "pubsub_channels",
        ]
    );
    assert_eq!(info_field(&mut c, "expired_stale_perc").await, "0.00");
    // Once a cycle sampled the key, its TTL, a little under 1000 seconds.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let db0 = info_field(&mut c, "db0").await;
        let avg_ttl: u64 = db0
            .split(',')
            .find_map(|part| part.strip_prefix("avg_ttl="))
            .unwrap()
            .parse()
            .unwrap();
        if avg_ttl > 0 {
            assert!((990_000..=1_000_000).contains(&avg_ttl), "{db0}");
            break;
        }
        assert!(Instant::now() < deadline, "avg_ttl stayed 0");
        sleep(Duration::from_millis(20)).await;
    }
}

/// The `DEL`s, as Redis 8.12 wrote them to its AOF: one per key, after a
/// `SELECT` when the database changes.
fn expected_dels() -> Vec<u8> {
    let mut dels = encode(&["SELECT", "0"]);
    dels.extend(encode(&["DEL", "a"]));
    dels.extend(encode(&["SELECT", "3"]));
    dels.extend(encode(&["DEL", "c"]));
    dels
}

#[tokio::test]
async fn expired_keys_reach_replicas_and_the_aof_as_one_del_each() {
    let dir = tempdir().unwrap();
    let aof_dir = dir.path().to_owned();
    // The cycle starts off, so it finds both keys expired in one run, and
    // samples database 0 before database 3.
    let port = common::start_server_with_config(move |config| {
        let (aof, _) = AofWriter::setup(
            &aof_dir,
            "appendonlydir",
            "appendonly.aof",
            AppendFsync::Always,
        )
        .unwrap();
        config.aof.set(Some(Rc::new(aof)));
        config.enable_debug_command = ProtectedAction::Yes;
        config.active_expire.set_enabled(false);
    });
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

    let mut c = Client::connect(port).await;
    // Far enough ahead that both are set before it passes.
    let at_ms = unix_ms_in(1000);
    let at = at_ms.to_string();
    let mut writes = encode(&["SELECT", "0"]);
    for (db, key) in [("0", "a"), ("3", "c")] {
        assert_eq!(c.call(&["SELECT", db]).await, ok());
        assert_eq!(c.call(&["SET", key, "v"]).await, ok());
        assert_eq!(c.call(&["PEXPIREAT", key, &at]).await, int(1));
        if db == "3" {
            writes.extend(encode(&["SELECT", "3"]));
        }
        writes.extend(encode(&["SET", key, "v"]));
        writes.extend(encode(&["PEXPIREAT", key, &at]));
    }

    // Then the cycle, once both have expired.
    while unix_ms_in(0) <= at_ms {
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(c.call(&["DEBUG", "SET-ACTIVE-EXPIRE", "1"]).await, ok());
    let dels = expected_dels();
    let stream = replica.read_until(&encode(&["DEL", "c"])).await;
    assert!(
        stream.ends_with(&dels),
        "{}",
        String::from_utf8_lossy(&stream)
    );

    let incr = dir.path().join("appendonlydir/appendonly.aof.1.incr.aof");
    let mut expected = writes;
    expected.extend(dels);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let written = fs::read(&incr).unwrap();
        if written == expected {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{}",
            String::from_utf8_lossy(&written)
        );
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(c.call(&["DBSIZE"]).await, int(0));
}

#[tokio::test]
async fn a_replica_keeps_expired_keys_until_its_leader_deletes_them() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut conn = Client::from(leader.accept().await.unwrap().0);
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n+FULLRESYNC 0123 100\r\n".to_vec();
    burst.extend(format!("${}\r\n", RDB.len()).as_bytes());
    burst.extend(RDB);
    let mut stream = encode(&["SELECT", "0"]);
    stream.extend(encode(&["SET", "gone", "v"]));
    stream.extend(encode(&["PEXPIREAT", "gone", "1"]));
    burst.extend(&stream);
    burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.raw_write(&burst).await;
    conn.read_until(&common::ack(&(100 + stream.len()).to_string()))
        .await;

    let mut replica = Client::connect(replica_port).await;
    assert_eq!(replica.call(&["CONFIG", "SET", "hz", "100"]).await, ok());
    let size = dbsize(&mut replica).await;
    // Hidden, but kept for its leader's `DEL`.
    assert_eq!(replica.call(&["GET", "gone"]).await, Value::Null);
    sleep(Duration::from_millis(500)).await;
    assert_eq!(dbsize(&mut replica).await, size);
    conn.raw_write(&encode(&["DEL", "gone"])).await;
    wait_for_dbsize(&mut replica, size - 1).await;
}

#[tokio::test]
async fn a_paused_leader_holds_its_active_expiry() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "k", "v", "PX", "50"]).await, ok());
    assert_eq!(c.call(&["CLIENT", "PAUSE", "800", "WRITE"]).await, ok());
    sleep(Duration::from_millis(400)).await;
    assert_eq!(dbsize(&mut c).await, 1);
    wait_for_dbsize(&mut c, 0).await;
}

#[tokio::test]
async fn debug_set_active_expire_turns_the_cycle_off_and_on() {
    let port = debug_server();
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["DEBUG", "SET-ACTIVE-EXPIRE", "0"]).await, ok());
    assert_eq!(c.call(&["SET", "k", "v", "PX", "10"]).await, ok());
    sleep(Duration::from_millis(300)).await;
    assert_eq!(dbsize(&mut c).await, 1);
    // A lookup still drops it, and counts in `expired_keys` alone.
    assert_eq!(c.call(&["GET", "k"]).await, Value::Null);
    assert_eq!(info_field(&mut c, "expired_keys").await, "1");
    assert_eq!(info_field(&mut c, "expired_keys_active").await, "0");
    assert_eq!(c.call(&["SET", "k", "v", "PX", "10"]).await, ok());
    assert_eq!(c.call(&["DEBUG", "SET-ACTIVE-EXPIRE", "1"]).await, ok());
    wait_for_dbsize(&mut c, 0).await;
    assert_eq!(info_field(&mut c, "expired_keys_active").await, "1");
}

#[tokio::test]
async fn hz_and_active_expire_effort_are_settings() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let get = |name: &'static str, value: &'static str| (name, value);
    for (name, value) in [get("hz", "10"), get("active-expire-effort", "1")] {
        assert_eq!(
            c.call(&["CONFIG", "GET", name]).await,
            common::array(vec![bulk(name), bulk(value)])
        );
    }
    // Clamped to 1 to 500, as Redis' `updateHZ` does.
    for (set, shown) in [("0", "1"), ("1000", "500"), ("100", "100")] {
        assert_eq!(c.call(&["CONFIG", "SET", "hz", set]).await, ok());
        assert_eq!(
            c.call(&["CONFIG", "GET", "hz"]).await,
            common::array(vec![bulk("hz"), bulk(shown)])
        );
    }
    assert_eq!(
        c.call(&["CONFIG", "SET", "active-expire-effort", "10"])
            .await,
        ok()
    );
    let Value::Error(error) = c
        .call(&["CONFIG", "SET", "active-expire-effort", "11"])
        .await
    else {
        panic!("an effort of 11 was accepted");
    };
    assert!(
        error.ends_with("argument must be between 1 and 10 inclusive"),
        "{error}"
    );
}
