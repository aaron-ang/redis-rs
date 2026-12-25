//! `FAILOVER`: a leader hands its role to one of its replicas, writes
//! paused meanwhile, as Redis' coordinated failover does.

use crate::common;

use std::time::Duration;

use common::{bulk, encode, err, ok, Client, Value};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};

const READONLY: &str = "READONLY You can't write against a read only replica.";

/// The `INFO replication` and `persistence` of the server `client` is
/// connected to.
async fn info(client: &mut Client) -> String {
    let Value::Bulk(info) = client.call(&["INFO", "replication", "persistence"]).await else {
        panic!("INFO is not a bulk string");
    };
    info
}

/// Read `field` from `INFO`.
async fn info_field(client: &mut Client, field: &str) -> String {
    let info = info(client).await;
    let prefix = format!("{field}:");
    let line = info.lines().find_map(|l| l.strip_prefix(&prefix));
    line.unwrap_or_else(|| panic!("{field} in INFO: {info}"))
        .to_owned()
}

/// Poll until `INFO` reports `field` as `value`.
async fn wait_for_field(client: &mut Client, field: &str, value: &str) {
    for _ in 0..250 {
        if info_field(client, field).await == value {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("{field} never became {value}: {}", info(client).await);
}

/// Poll until `key` has `value`, so tests do not race the stream.
async fn wait_for_value(client: &mut Client, key: &str, value: &Value) {
    for _ in 0..250 {
        if client.call(&["GET", key]).await == *value {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("{key} never became {value:?}");
}

/// Make the server `client` is connected to a replica of the one on `port`,
/// and wait until its link is up.
async fn replicate(client: &mut Client, port: u16) {
    let port = port.to_string();
    assert_eq!(client.call(&["REPLICAOF", "127.0.0.1", &port]).await, ok());
    wait_for_field(client, "master_link_status", "up").await;
}

/// A replica of the leader on `leader_port` that never acknowledges, so a
/// failover waits for it, and that says it listens on `listening_port`.
async fn silent_replica(leader_port: u16, listening_port: u16) -> Client {
    let mut replica = Client::connect(leader_port).await;
    let port = listening_port.to_string();
    replica
        .send_many(&[
            &["PING"],
            &["REPLCONF", "listening-port", &port],
            &["REPLCONF", "capa", "psync2"],
            &["PSYNC", "?", "-1"],
        ])
        .await;
    replica.read_until(b"FULLRESYNC").await;
    replica
}

/// Start `FAILOVER` with `args` once the replica it names has had its
/// snapshot, which the leader sends off the command thread.
async fn start_failover(leader: &mut Client, args: &[&str]) {
    let mut command = vec!["FAILOVER"];
    command.extend(args);
    for _ in 0..250 {
        let reply = leader.call(&command).await;
        if reply != err("ERR FAILOVER target replica is not online.") {
            assert_eq!(reply, ok());
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("the replica never came online");
}

/// Accept the connection of a leader that fails over to this listener, as
/// its target, and answer its handshake up to `PSYNC`, which it returns.
async fn accept_failover(target: &TcpListener, replid: &str, offset: &str) -> Client {
    let (conn, _) = timeout(Duration::from_secs(5), target.accept())
        .await
        .expect("the leader connects to its target")
        .unwrap();
    let mut conn = Client::from(conn);
    conn.raw_write(b"+PONG\r\n+OK\r\n+OK\r\n").await;
    conn.read_until(&encode(&["PSYNC", replid, offset, "FAILOVER"]))
        .await;
    conn
}

/// Whether the reply to the command `client` sent is still held.
async fn still_waiting(client: &mut Client) -> bool {
    sleep(Duration::from_millis(100)).await;
    matches!(
        client.try_read(),
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
    )
}

#[tokio::test]
async fn failover_checks_its_arguments() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    // As in Redis, the arguments are parsed before the state is checked.
    assert_eq!(
        leader.call(&["FAILOVER", "junk"]).await,
        err("ERR syntax error")
    );
    assert_eq!(
        leader.call(&["FAILOVER"]).await,
        err("ERR FAILOVER requires connected replicas.")
    );
    assert_eq!(
        leader.call(&["FAILOVER", "ABORT"]).await,
        err("ERR No failover in progress.")
    );

    let replica_port = common::start_server(None);
    let mut replica = Client::connect(replica_port).await;
    replicate(&mut replica, leader_port).await;
    let port = replica_port.to_string();
    let integer = err("ERR value is not an integer or out of range");
    let force =
        err("ERR FAILOVER with force option requires both a timeout and target HOST and IP.");
    for (args, reply) in [
        (&["ABORT", "TIMEOUT", "5"][..], err("ERR syntax error")),
        (&["TIMEOUT", "5", "TIMEOUT", "6"], err("ERR syntax error")),
        (&["FORCE", "FORCE"], err("ERR syntax error")),
        (&["TO", "127.0.0.1"], err("ERR syntax error")),
        (
            &["TIMEOUT", "0"],
            err("ERR FAILOVER timeout must be greater than 0"),
        ),
        (&["TIMEOUT", "abc"], integer.clone()),
        (&["TO", "127.0.0.1", "abc"], integer),
        (&["FORCE"], force.clone()),
        (&["TO", "127.0.0.1", &port, "FORCE"], force.clone()),
        (&["TIMEOUT", "5", "FORCE"], force),
        (
            &["TO", "127.0.0.1", "1"],
            err("ERR FAILOVER target HOST and PORT is not a replica."),
        ),
        (
            &["TO", "localhost", &port],
            err("ERR FAILOVER target HOST and PORT is not a replica."),
        ),
    ] {
        let mut command = vec!["FAILOVER"];
        command.extend(args);
        assert_eq!(leader.call(&command).await, reply, "{args:?}");
    }
    assert_eq!(
        replica.call(&["FAILOVER"]).await,
        err("ERR FAILOVER is not valid when server is a replica.")
    );
    assert_eq!(
        info_field(&mut leader, "master_failover_state").await,
        "no-failover"
    );
    leader.finish().await;
}

#[tokio::test]
async fn failover_hands_the_role_to_a_caught_up_replica() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let replica_port = common::start_server(None);
    let mut replica = Client::connect(replica_port).await;
    replicate(&mut replica, leader_port).await;
    assert_eq!(leader.call(&["SET", "a", "1"]).await, ok());
    wait_for_value(&mut replica, "a", &bulk("1")).await;
    let old_replid = info_field(&mut leader, "master_replid").await;

    assert_eq!(leader.call(&["FAILOVER"]).await, ok());
    wait_for_field(&mut replica, "role", "master").await;
    wait_for_field(&mut leader, "master_link_status", "up").await;
    assert_eq!(info_field(&mut leader, "role").await, "slave");
    assert_eq!(
        info_field(&mut leader, "master_port").await,
        replica_port.to_string()
    );
    assert_eq!(
        info_field(&mut leader, "master_failover_state").await,
        "no-failover"
    );
    // The new leader continues the stream under its old ID, so the old
    // leader needs no snapshot.
    assert_eq!(info_field(&mut replica, "master_replid2").await, old_replid);
    assert_eq!(info_field(&mut replica, "rdb_saves").await, "0");
    assert_eq!(leader.call(&["SET", "b", "2"]).await, err(READONLY));
    assert_eq!(replica.call(&["SET", "b", "2"]).await, ok());
    wait_for_value(&mut leader, "b", &bulk("2")).await;
    leader.finish().await;
}

#[tokio::test]
async fn failover_to_hands_the_role_to_the_named_replica() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let first_port = common::start_server(None);
    let mut first = Client::connect(first_port).await;
    let second_port = common::start_server(None);
    let mut second = Client::connect(second_port).await;
    replicate(&mut first, leader_port).await;
    replicate(&mut second, leader_port).await;

    let port = second_port.to_string();
    assert_eq!(
        leader.call(&["FAILOVER", "TO", "127.0.0.1", &port]).await,
        ok()
    );
    wait_for_field(&mut second, "role", "master").await;
    wait_for_field(&mut leader, "master_link_status", "up").await;
    assert_eq!(info_field(&mut leader, "master_port").await, port);
    // The other replica follows the old leader, now a replica itself.
    assert_eq!(info_field(&mut first, "role").await, "slave");
    assert_eq!(second.call(&["SET", "k", "v"]).await, ok());
    wait_for_value(&mut first, "k", &bulk("v")).await;
    leader.finish().await;
}

#[tokio::test]
async fn a_failover_waits_for_a_replica_then_gives_up_at_its_timeout() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let mut writer = Client::connect(leader_port).await;
    // A write puts the leader ahead of a replica that never acknowledges.
    assert_eq!(leader.call(&["SET", "seed", "1"]).await, ok());
    let _replica = silent_replica(leader_port, 1).await;

    start_failover(&mut leader, &["TIMEOUT", "2000"]).await;
    assert_eq!(
        info_field(&mut leader, "master_failover_state").await,
        "waiting-for-sync"
    );
    // Writes wait, even past `CLIENT UNPAUSE`; reads do not.
    writer.send(&["SET", "k", "v"]).await;
    assert!(still_waiting(&mut writer).await);
    assert_eq!(leader.call(&["CLIENT", "UNPAUSE"]).await, ok());
    assert!(still_waiting(&mut writer).await);
    assert_eq!(leader.call(&["GET", "k"]).await, Value::Null);
    // Only `FAILOVER ABORT` stops it, and no replica syncs meanwhile.
    assert_eq!(
        leader.call(&["FAILOVER"]).await,
        err("ERR FAILOVER already in progress.")
    );
    assert_eq!(
        leader.call(&["REPLICAOF", "NO", "ONE"]).await,
        err("ERR REPLICAOF not allowed while failing over.")
    );
    let mut other = Client::connect(leader_port).await;
    assert_eq!(
        other.call(&["PSYNC", "?", "-1"]).await,
        err("NOMASTERLINK Can't SYNC while failing over")
    );

    // At the timeout, it stays the leader and writes go on.
    assert_eq!(writer.reply().await, ok());
    assert_eq!(
        info_field(&mut leader, "master_failover_state").await,
        "no-failover"
    );
    assert_eq!(info_field(&mut leader, "role").await, "master");
    assert_eq!(leader.call(&["GET", "k"]).await, bulk("v"));
    leader.finish().await;
}

#[tokio::test]
async fn failover_abort_resumes_writes() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let mut writer = Client::connect(leader_port).await;
    // A write puts the leader ahead of a replica that never acknowledges.
    assert_eq!(leader.call(&["SET", "seed", "1"]).await, ok());
    let _replica = silent_replica(leader_port, 1).await;

    start_failover(&mut leader, &[]).await;
    writer.send(&["SET", "k", "v"]).await;
    assert!(still_waiting(&mut writer).await);
    assert_eq!(leader.call(&["FAILOVER", "ABORT"]).await, ok());
    assert_eq!(writer.reply().await, ok());
    assert_eq!(
        info_field(&mut leader, "master_failover_state").await,
        "no-failover"
    );
    assert_eq!(
        leader.call(&["FAILOVER", "ABORT"]).await,
        err("ERR No failover in progress.")
    );
    leader.finish().await;
}

#[tokio::test]
async fn a_forced_failover_hands_over_and_refuses_the_writes_it_held() {
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_port = target.local_addr().unwrap().port();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let mut writer = Client::connect(leader_port).await;
    // A write puts the leader ahead of a replica that never acknowledges.
    assert_eq!(leader.call(&["SET", "seed", "1"]).await, ok());
    let _replica = silent_replica(leader_port, target_port).await;
    let replid = info_field(&mut leader, "master_replid").await;

    let port = target_port.to_string();
    start_failover(
        &mut leader,
        &["TO", "127.0.0.1", &port, "FORCE", "TIMEOUT", "200"],
    )
    .await;
    writer.send(&["SET", "k", "v"]).await;
    // Nothing moves the offset while it waits: no write, and no `PING`.
    let offset: u64 = info_field(&mut leader, "master_repl_offset")
        .await
        .parse()
        .unwrap();
    // At the timeout it follows the replica it named, and asks it to take
    // over from the first byte it lacks.
    let mut conn = accept_failover(&target, &replid, &(offset + 1).to_string()).await;
    assert_eq!(
        info_field(&mut leader, "master_failover_state").await,
        "failover-in-progress"
    );
    assert!(still_waiting(&mut writer).await);
    // Now a replica sharing its ID, asked to take over meanwhile, it
    // refuses without promoting itself, and the handover goes on. The
    // checks before keep Redis' order.
    let mut other = Client::connect(leader_port).await;
    assert_eq!(
        other.call(&["PSYNC", "0123", "1", "FAILOVER"]).await,
        err("ERR PSYNC FAILOVER replid must match my replid.")
    );
    assert_eq!(
        other.call(&["PSYNC", &replid, "1", "FAILOVER"]).await,
        err("NOMASTERLINK Can't SYNC while failing over")
    );
    assert_eq!(info_field(&mut leader, "role").await, "slave");
    assert_eq!(
        info_field(&mut leader, "master_failover_state").await,
        "failover-in-progress"
    );
    conn.raw_write(b"+CONTINUE\r\n").await;
    assert_eq!(writer.reply().await, err(READONLY));
    assert_eq!(
        info_field(&mut leader, "master_failover_state").await,
        "no-failover"
    );
    assert_eq!(info_field(&mut leader, "role").await, "slave");
    assert_eq!(info_field(&mut leader, "master_port").await, port);
    leader.finish().await;
}

#[tokio::test]
async fn a_failover_its_target_refuses_leaves_the_leader_in_charge() {
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_port = target.local_addr().unwrap().port();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let mut writer = Client::connect(leader_port).await;
    // A write puts the leader ahead of a replica that never acknowledges.
    assert_eq!(leader.call(&["SET", "seed", "1"]).await, ok());
    let _replica = silent_replica(leader_port, target_port).await;
    let replid = info_field(&mut leader, "master_replid").await;

    let port = target_port.to_string();
    start_failover(
        &mut leader,
        &["TO", "127.0.0.1", &port, "FORCE", "TIMEOUT", "100"],
    )
    .await;
    writer.send(&["SET", "k", "v"]).await;
    let offset: u64 = info_field(&mut leader, "master_repl_offset")
        .await
        .parse()
        .unwrap();
    let mut conn = accept_failover(&target, &replid, &(offset + 1).to_string()).await;
    conn.raw_write(b"-ERR PSYNC FAILOVER replid must match my replid.\r\n")
        .await;
    assert_eq!(writer.reply().await, ok());
    assert_eq!(info_field(&mut leader, "role").await, "master");
    assert_eq!(
        info_field(&mut leader, "master_failover_state").await,
        "no-failover"
    );
    // It takes a new ID, as a promoted replica does.
    assert_eq!(info_field(&mut leader, "master_replid2").await, replid);
    leader.finish().await;
}

#[tokio::test]
async fn psync_failover_needs_a_replica_with_the_same_replid() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(
        leader.call(&["PSYNC", "?", "-1", "FAILOVER"]).await,
        err("ERR PSYNC FAILOVER can't be sent to a master.")
    );
    let replica_port = common::start_server(None);
    let mut replica = Client::connect(replica_port).await;
    replicate(&mut replica, leader_port).await;
    assert_eq!(
        replica.call(&["PSYNC", "0123", "1", "FAILOVER"]).await,
        err("ERR PSYNC FAILOVER replid must match my replid.")
    );
    assert_eq!(info_field(&mut replica, "role").await, "slave");
    leader.finish().await;
}

#[tokio::test]
async fn replconf_checks_the_address_a_replica_gives() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    assert_eq!(
        client.call(&["REPLCONF", "listening-port"]).await,
        err("ERR syntax error")
    );
    assert_eq!(
        client.call(&["REPLCONF", "listening-port", "x"]).await,
        err("ERR value is not an integer or out of range")
    );
    let long = "1".repeat(256);
    assert_eq!(
        client.call(&["REPLCONF", "ip-address", &long]).await,
        err("ERR REPLCONF ip-address provided by replica instance is too long: 256 bytes")
    );
    assert_eq!(
        client.call(&["REPLCONF", "ip-address", &long[1..]]).await,
        ok()
    );
    client.finish().await;
}
