//! `REPLICAOF`, `SLAVEOF` and `SYNC` at runtime: a leader that becomes a
//! replica, a replica promoted with `REPLICAOF NO ONE`, and the replicas
//! of both.

use crate::common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{array, bulk, encode, err, int, ok, simple, Client, Value};
use redis_rs::{AofWriter, AppendFsync};
use tokio::time::sleep;

const READONLY: &str = "READONLY You can't write against a read only replica.";
const UNBLOCKED: &str =
    "UNBLOCKED force unblock from blocking operation, instance state changed (master -> replica?)";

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
/// The IDs of the replica connections `client` serves.
async fn replica_ids(client: &mut Client) -> Vec<String> {
    let Value::Bulk(list) = client.call(&["CLIENT", "LIST", "TYPE", "replica"]).await else {
        panic!("CLIENT LIST did not reply a bulk string");
    };
    list.lines()
        .filter_map(|line| line.split(' ').next())
        .map(str::to_owned)
        .collect()
}

async fn replicate(client: &mut Client, port: u16) {
    let port = port.to_string();
    assert_eq!(client.call(&["REPLICAOF", "127.0.0.1", &port]).await, ok());
    wait_for_field(client, "master_link_status", "up").await;
}

#[tokio::test]
async fn replicaof_makes_a_leader_replicate_and_no_one_promotes_it() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "from_leader", "1"]).await, ok());
    let port = common::start_server(None);
    let mut server = Client::connect(port).await;
    assert_eq!(server.call(&["SET", "own", "1"]).await, ok());
    let own_replid = info_field(&mut server, "master_replid").await;
    assert_eq!(
        info_field(&mut server, "master_replid2").await,
        "0".repeat(40)
    );
    assert_eq!(info_field(&mut server, "second_repl_offset").await, "-1");

    let leader_port_text = leader_port.to_string();
    assert_eq!(
        server
            .call(&["REPLICAOF", "127.0.0.1", &leader_port_text])
            .await,
        ok()
    );
    // At once a replica, with its own ID until it syncs.
    assert_eq!(info_field(&mut server, "role").await, "slave");
    assert_eq!(info_field(&mut server, "master_host").await, "127.0.0.1");
    assert_eq!(
        info_field(&mut server, "master_port").await,
        leader_port_text
    );
    assert_eq!(server.call(&["SET", "k", "v"]).await, err(READONLY));
    wait_for_field(&mut server, "master_link_status", "up").await;

    // The leader's snapshot replaced its own data.
    assert_eq!(server.call(&["GET", "own"]).await, Value::Null);
    assert_eq!(server.call(&["GET", "from_leader"]).await, bulk("1"));
    assert_eq!(leader.call(&["SET", "later", "2"]).await, ok());
    wait_for_value(&mut server, "later", &bulk("2")).await;
    let leader_replid = info_field(&mut leader, "master_replid").await;
    assert_ne!(leader_replid, own_replid);
    assert_eq!(
        info_field(&mut server, "master_replid").await,
        leader_replid
    );

    let offset: u64 = info_field(&mut server, "master_repl_offset")
        .await
        .parse()
        .unwrap();
    assert_eq!(server.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    assert_eq!(info_field(&mut server, "role").await, "master");
    assert!(!info(&mut server).await.contains("master_host:"));
    // The leader's ID stays valid up to the offset reached, so its other
    // replicas may continue from this one.
    let replid = info_field(&mut server, "master_replid").await;
    assert_ne!(replid, leader_replid);
    assert_eq!(
        info_field(&mut server, "master_replid2").await,
        leader_replid
    );
    assert_eq!(
        info_field(&mut server, "second_repl_offset").await,
        (offset + 1).to_string()
    );
    // It keeps the data it had and takes writes again.
    assert_eq!(server.call(&["GET", "later"]).await, bulk("2"));
    assert_eq!(server.call(&["SET", "k", "v"]).await, ok());
    // Its link to the leader is closed, so nothing written there after
    // can reach it.
    wait_for_field(&mut leader, "connected_slaves", "0").await;
    assert_eq!(leader.call(&["SET", "after", "3"]).await, ok());
    assert_eq!(server.call(&["GET", "after"]).await, Value::Null);
    // Promoting a leader does nothing.
    assert_eq!(server.call(&["SLAVEOF", "no", "one"]).await, ok());
    assert_eq!(info_field(&mut server, "master_replid").await, replid);
    server.finish().await;
}

#[tokio::test]
async fn replicaof_the_same_leader_again_changes_nothing() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let port = common::start_server(None);
    let mut server = Client::connect(port).await;
    replicate(&mut server, leader_port).await;

    let ids = replica_ids(&mut leader).await;
    let port_text = leader_port.to_string();
    assert_eq!(
        server.call(&["SLAVEOF", "127.0.0.1", &port_text]).await,
        simple("OK Already connected to specified master")
    );
    // The link was kept: a write still arrives, and the leader saw no new
    // replica connection before sending it.
    assert_eq!(leader.call(&["SET", "after", "1"]).await, ok());
    wait_for_value(&mut server, "after", &bulk("1")).await;
    assert_eq!(replica_ids(&mut leader).await, ids);
    assert_eq!(info_field(&mut leader, "rdb_saves").await, "1");
    server.finish().await;
}

#[tokio::test]
async fn replicaof_checks_its_arguments() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    for command in ["REPLICAOF", "SLAVEOF"] {
        let name = command.to_lowercase();
        assert_eq!(
            client.call(&[command, "host"]).await,
            err(&format!(
                "ERR wrong number of arguments for '{name}' command"
            ))
        );
        for port in ["abc", "70000", "-1", "1.5"] {
            assert_eq!(
                client.call(&[command, "127.0.0.1", port]).await,
                err("ERR Invalid master port")
            );
        }
    }
    assert_eq!(info_field(&mut client, "role").await, "master");
    assert_eq!(
        client.call(&["SYNC", "x"]).await,
        err("ERR wrong number of arguments for 'sync' command")
    );
    client.finish().await;
}

/// A replica promoted with `REPLICAOF NO ONE` lets its old leader, made
/// its replica, continue from where it was, as Redis' `replid2` does, and
/// back again, so neither takes a snapshot after the first sync.
#[tokio::test]
async fn a_leader_and_its_replica_swap_roles_without_a_resync() {
    let a_port = common::start_server(None);
    let b_port = common::start_server(Some(a_port));
    let mut a = Client::connect(a_port).await;
    let mut b = Client::connect(b_port).await;
    assert_eq!(a.call(&["SET", "k1", "a"]).await, ok());
    wait_for_value(&mut b, "k1", &bulk("a")).await;
    assert_eq!(a.call(&["WAIT", "1", "5000"]).await, int(1));

    assert_eq!(b.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    assert_eq!(b.call(&["SET", "k2", "b"]).await, ok());
    replicate(&mut a, b_port).await;
    wait_for_value(&mut a, "k2", &bulk("b")).await;
    assert_eq!(a.call(&["GET", "k1"]).await, bulk("a"));
    assert_eq!(a.call(&["SET", "k", "v"]).await, err(READONLY));
    assert_eq!(info_field(&mut b, "rdb_saves").await, "0");
    assert_eq!(info_field(&mut b, "connected_slaves").await, "1");
    assert_eq!(b.call(&["WAIT", "1", "5000"]).await, int(1));

    assert_eq!(a.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    assert_eq!(a.call(&["SET", "k3", "a"]).await, ok());
    replicate(&mut b, a_port).await;
    wait_for_value(&mut b, "k3", &bulk("a")).await;
    assert_eq!(b.call(&["GET", "k2"]).await, bulk("b"));
    // Only B's first sync took a snapshot.
    assert_eq!(info_field(&mut a, "rdb_saves").await, "1");
    assert_eq!(info_field(&mut b, "rdb_saves").await, "0");
    a.finish().await;
    b.finish().await;
}

/// A replica of a replica follows it through its promotion, continuing
/// rather than resyncing, and resyncs once it follows a leader again
/// whose stream it does not share.
#[tokio::test]
async fn a_chained_replica_follows_its_leader_through_role_changes() {
    let a_port = common::start_server(None);
    let b_port = common::start_server(Some(a_port));
    let c_port = common::start_server(Some(b_port));
    let mut a = Client::connect(a_port).await;
    let mut b = Client::connect(b_port).await;
    let mut c = Client::connect(c_port).await;
    assert_eq!(a.call(&["SET", "k1", "a"]).await, ok());
    wait_for_value(&mut c, "k1", &bulk("a")).await;
    let saves = info_field(&mut b, "rdb_saves").await;

    assert_eq!(b.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    assert_eq!(b.call(&["SET", "k2", "b"]).await, ok());
    wait_for_value(&mut c, "k2", &bulk("b")).await;
    // C continued under B's old ID rather than taking a snapshot.
    assert_eq!(info_field(&mut b, "rdb_saves").await, saves);
    let b_replid = info_field(&mut b, "master_replid").await;
    wait_for_field(&mut c, "master_replid", &b_replid).await;

    // A has written meanwhile, so B resyncs, and so does C, from B.
    assert_eq!(a.call(&["SET", "k3", "a"]).await, ok());
    replicate(&mut b, a_port).await;
    wait_for_value(&mut c, "k3", &bulk("a")).await;
    wait_for_value(&mut c, "k2", &Value::Null).await;
    assert_eq!(c.call(&["GET", "k1"]).await, bulk("a"));
    a.finish().await;
    b.finish().await;
    c.finish().await;
}

/// With the AOF on, a leader made a replica restarts its AOF from the
/// snapshot it loads, and once promoted logs its own writes after its
/// leader's, so the AOF loads to the dataset it has.
#[tokio::test]
async fn the_aof_follows_the_dataset_through_role_changes() {
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "from_leader", "1"]).await, ok());
    let aof_dir = dir.path().to_owned();
    let port = common::start_server_with_aof(move || {
        let (aof, _) = AofWriter::setup(
            &aof_dir,
            "appendonlydir",
            "appendonly.aof",
            AppendFsync::Always,
        )
        .unwrap();
        aof
    });
    let mut server = Client::connect(port).await;
    assert_eq!(server.call(&["SET", "own", "1"]).await, ok());

    replicate(&mut server, leader_port).await;
    assert_eq!(leader.call(&["RPUSH", "list", "a", "b"]).await, int(2));
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    wait_for_field(&mut server, "aof_rewrite_in_progress", "0").await;
    assert_eq!(server.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    assert_eq!(server.call(&["SET", "promoted", "1"]).await, ok());
    assert_eq!(server.call(&["DEL", "from_leader"]).await, int(1));

    let restarted = common::start_server_from_aof(dir.path().to_owned());
    let mut restarted = Client::connect(restarted).await;
    assert_eq!(restarted.call(&["GET", "own"]).await, Value::Null);
    assert_eq!(restarted.call(&["GET", "from_leader"]).await, Value::Null);
    assert_eq!(restarted.call(&["GET", "promoted"]).await, bulk("1"));
    assert_eq!(
        restarted.call(&["LRANGE", "list", "0", "-1"]).await,
        array(vec![bulk("a"), bulk("b")])
    );
    restarted.finish().await;
    server.finish().await;
}

/// A replica promoted while its AOF restarts from its leader's snapshot
/// logs its own writes after the snapshot, so the AOF, once restarted,
/// loads to the dataset it has.
#[tokio::test]
// The lock is what holds up the restart, on another thread.
#[allow(clippy::await_holding_lock)]
async fn a_replica_promoted_during_its_aof_restart_keeps_its_writes() {
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "from_leader", "1"]).await, ok());
    let hold = Arc::new(Mutex::new(()));
    let restart_held = hold.lock().unwrap();
    let port = common::start_replica_with_aof_restart_held(
        leader_port,
        dir.path().to_owned(),
        Arc::clone(&hold),
    );
    let mut server = Client::connect(port).await;
    wait_for_field(&mut server, "master_link_status", "up").await;
    assert_eq!(
        info_field(&mut server, "aof_rewrite_in_progress").await,
        "1"
    );
    assert_eq!(leader.call(&["SET", "streamed", "1"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));

    assert_eq!(server.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    assert_eq!(server.call(&["SET", "promoted", "1"]).await, ok());
    drop(restart_held);
    wait_for_field(&mut server, "aof_rewrite_in_progress", "0").await;

    let restarted = common::start_server_from_aof(dir.path().to_owned());
    let mut restarted = Client::connect(restarted).await;
    for key in ["from_leader", "streamed", "promoted"] {
        assert_eq!(restarted.call(&["GET", key]).await, bulk("1"), "{key}");
    }
    restarted.finish().await;
    server.finish().await;
}

/// A replica whose AOF could not restart from its leader's snapshot still
/// holds the old dataset in its AOF. Once promoted, no resync will restart
/// it, so the leader restarts it from its dataset as soon as it can, as
/// Redis retries `restartAOFAfterSYNC`.
#[tokio::test]
async fn a_promoted_replica_restarts_an_aof_left_on_the_old_dataset() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "from_leader", "1"]).await, ok());
    let aof_dir = dir.path().to_owned();
    let port = common::start_server_with_aof(move || {
        let (aof, _) = AofWriter::setup(
            &aof_dir,
            "appendonlydir",
            "appendonly.aof",
            AppendFsync::Always,
        )
        .unwrap();
        aof
    });
    let mut server = Client::connect(port).await;
    assert_eq!(server.call(&["SET", "own", "1"]).await, ok());

    // No new AOF file can be made, so the restart after the sync fails.
    let files = dir.path().join("appendonlydir");
    let set_mode = |mode| std::fs::set_permissions(&files, PermissionsExt::from_mode(mode));
    set_mode(0o555).unwrap();
    if std::fs::File::create(files.join("probe")).is_ok() {
        // Permissions bind no one here, as for root.
        set_mode(0o755).unwrap();
        return;
    }
    let leader_port = leader_port.to_string();
    assert_eq!(
        server.call(&["REPLICAOF", "127.0.0.1", &leader_port]).await,
        ok()
    );
    wait_for_value(&mut server, "from_leader", &bulk("1")).await;
    assert_eq!(server.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    assert_eq!(server.call(&["SET", "promoted", "1"]).await, ok());
    set_mode(0o755).unwrap();

    // The restart writes a base file, which the AOF had none of.
    let has_base = || {
        std::fs::read_dir(&files).unwrap().any(|f| {
            f.unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".base.rdb")
        })
    };
    for _ in 0..250 {
        if has_base() {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(has_base(), "the AOF never restarted");
    wait_for_field(&mut server, "aof_rewrite_in_progress", "0").await;
    assert_eq!(server.call(&["SET", "after", "1"]).await, ok());

    let restarted = common::start_server_from_aof(dir.path().to_owned());
    let mut restarted = Client::connect(restarted).await;
    assert_eq!(restarted.call(&["GET", "own"]).await, Value::Null);
    for key in ["from_leader", "promoted", "after"] {
        assert_eq!(restarted.call(&["GET", key]).await, bulk("1"), "{key}");
    }
    restarted.finish().await;
    server.finish().await;
}

/// A leader whose AOF still holds a dataset a full resync replaced does not
/// offer to continue its stream when it becomes a replica: the full resync
/// it takes instead restarts its AOF.
#[tokio::test]
async fn a_leader_with_a_stale_aof_resyncs_in_full_as_a_replica() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "from_leader", "1"]).await, ok());
    let aof_dir = dir.path().to_owned();
    let port = common::start_server_with_aof(move || {
        let (aof, _) = AofWriter::setup(
            &aof_dir,
            "appendonlydir",
            "appendonly.aof",
            AppendFsync::Always,
        )
        .unwrap();
        aof
    });
    let mut server = Client::connect(port).await;

    assert_eq!(server.call(&["SET", "own", "1"]).await, ok());

    // No new AOF file can be made, so the restart after the sync fails,
    // and keeps failing once the server is promoted.
    let files = dir.path().join("appendonlydir");
    let set_mode = |mode| std::fs::set_permissions(&files, PermissionsExt::from_mode(mode));
    set_mode(0o555).unwrap();
    if std::fs::File::create(files.join("probe")).is_ok() {
        // Permissions bind no one here, as for root.
        set_mode(0o755).unwrap();
        return;
    }
    let leader_port = leader_port.to_string();
    assert_eq!(
        server.call(&["REPLICAOF", "127.0.0.1", &leader_port]).await,
        ok()
    );
    wait_for_value(&mut server, "from_leader", &bulk("1")).await;
    assert_eq!(server.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    assert_eq!(server.call(&["SET", "promoted", "1"]).await, ok());

    // Its replica, promoted, could continue its stream.
    let other_port = common::start_server(None);
    let mut other = Client::connect(other_port).await;
    replicate(&mut other, port).await;
    wait_for_value(&mut other, "promoted", &bulk("1")).await;
    assert_eq!(other.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    let other_port = other_port.to_string();
    assert_eq!(
        server.call(&["REPLICAOF", "127.0.0.1", &other_port]).await,
        ok()
    );
    set_mode(0o755).unwrap();

    // The full resync restarts the AOF, which writes a base file.
    let has_base = || {
        std::fs::read_dir(&files).unwrap().any(|f| {
            f.unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".base.rdb")
        })
    };
    for _ in 0..250 {
        if has_base() {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(has_base(), "the AOF never restarted");
    wait_for_field(&mut server, "aof_rewrite_in_progress", "0").await;

    let restarted = common::start_server_from_aof(dir.path().to_owned());
    let mut restarted = Client::connect(restarted).await;
    for key in ["from_leader", "promoted"] {
        assert_eq!(restarted.call(&["GET", key]).await, bulk("1"), "{key}");
    }
    restarted.finish().await;
    server.finish().await;
}

/// Clients blocked on a leader that becomes a replica are unblocked with
/// an error, as Redis' `disconnectAllBlockedClients` does.
#[tokio::test]
async fn blocked_clients_are_unblocked_when_a_leader_becomes_a_replica() {
    let leader_port = common::start_server(None);
    let port = common::start_server(None);
    let mut server = Client::connect(port).await;
    let mut blocked = Vec::new();
    for command in [
        &["BLPOP", "list", "0"][..],
        &["WAIT", "1", "0"],
        &["XREAD", "BLOCK", "0", "STREAMS", "s", "$"],
    ] {
        let mut client = Client::connect(port).await;
        let id = client.id().await;
        client.send(command).await;
        server.wait_until_blocked(id).await;
        blocked.push(client);
    }

    let leader_port = leader_port.to_string();
    assert_eq!(
        server.call(&["REPLICAOF", "127.0.0.1", &leader_port]).await,
        ok()
    );
    for mut client in blocked {
        assert_eq!(client.reply().await, err(UNBLOCKED));
        client.finish().await;
    }
    server.finish().await;
}

/// A `BLPOP` served by a push that runs just before `REPLICAOF` has been
/// handed its element, as Redis replies at once: the unblock that the
/// demotion sends does not take it from the client.
#[tokio::test]
async fn a_blpop_served_before_demotion_keeps_its_element() {
    // A leader that never answers, so no resync replaces the dataset.
    let leader = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_port = leader.local_addr().unwrap().port().to_string();
    let port = common::start_server(None);
    let mut server = Client::connect(port).await;
    let mut waiter = Client::connect(port).await;
    let id = waiter.id().await;
    waiter.send(&["BLPOP", "list", "0"]).await;
    server.wait_until_blocked(id).await;

    // One read: the push serves the waiter, and the demotion runs before
    // the waiter's task does.
    server
        .send_many(&[
            &["LPUSH", "list", "a"],
            &["REPLICAOF", "127.0.0.1", &leader_port],
        ])
        .await;
    assert_eq!(server.replies(2).await, vec![int(1), ok()]);
    assert_eq!(waiter.reply().await, array(vec![bulk("list"), bulk("a")]));
    assert_eq!(server.call(&["LLEN", "list"]).await, int(0));
    waiter.finish().await;
    server.finish().await;
}

/// A `BLPOP` served just before `REPLICAOF`, whose client is killed
/// before it runs, has still taken its element, as Redis served it at
/// once: the demoted server does not put the element back, which its new
/// leader never had.
#[tokio::test]
async fn a_blpop_served_before_demotion_and_killed_does_not_put_back() {
    let leader = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_port = leader.local_addr().unwrap().port().to_string();
    let port = common::start_server(None);
    let mut server = Client::connect(port).await;
    let mut waiter = Client::connect(port).await;
    let id = waiter.id().await;
    waiter.send(&["BLPOP", "list", "0"]).await;
    server.wait_until_blocked(id).await;

    let id = id.to_string();
    server
        .send_many(&[
            &["LPUSH", "list", "a"],
            &["REPLICAOF", "127.0.0.1", &leader_port],
            &["CLIENT", "KILL", "ID", &id],
        ])
        .await;
    assert_eq!(server.replies(3).await, vec![int(1), ok(), int(1)]);
    // Its task drops the wait, which would put the element back, before
    // it closes the connection. It sends no reply.
    let (read, _) = waiter.read_to_close().await;
    assert_eq!(String::from_utf8_lossy(&read), "");
    assert_eq!(server.call(&["LLEN", "list"]).await, int(0));
    server.finish().await;
}

/// A transaction that writes, queued on a leader that has since become a
/// replica, is discarded at `EXEC`, as is a write held by a pause.
#[tokio::test]
async fn writes_queued_before_demotion_are_refused() {
    let leader_port = common::start_server(None);
    let port = common::start_server(None);
    let mut server = Client::connect(port).await;
    let mut queued = Client::connect(port).await;
    assert_eq!(queued.call(&["MULTI"]).await, ok());
    assert_eq!(queued.call(&["SET", "q", "1"]).await, simple("QUEUED"));
    assert_eq!(
        server.call(&["CLIENT", "PAUSE", "10000", "WRITE"]).await,
        ok()
    );
    let mut paused = Client::connect(port).await;
    let id = paused.id().await;
    paused.send(&["SET", "p", "1"]).await;
    server.wait_until_blocked(id).await;

    let leader_port = leader_port.to_string();
    assert_eq!(
        server.call(&["REPLICAOF", "127.0.0.1", &leader_port]).await,
        ok()
    );
    assert_eq!(server.call(&["CLIENT", "UNPAUSE"]).await, ok());
    assert_eq!(paused.reply().await, err(READONLY));
    assert_eq!(
        queued.call(&["EXEC"]).await,
        err(&format!(
            "EXECABORT Transaction discarded because of: {READONLY}"
        ))
    );
    paused.finish().await;
    queued.finish().await;
    server.finish().await;
}

/// The commands `client` has run, from its `CLIENT INFO` `tot-cmds`.
async fn tot_cmds(client: &mut Client) -> u64 {
    let Value::Bulk(info) = client.call(&["CLIENT", "INFO"]).await else {
        panic!("CLIENT INFO did not reply with a bulk string");
    };
    info.split_whitespace()
        .find_map(|field| field.strip_prefix("tot-cmds="))
        .unwrap()
        .parse()
        .unwrap()
}

/// As Redis refuses an `EXEC` whose queued commands write on a replica
/// before it runs: ahead of a changed watched key or an error while
/// queueing, and without counting it in `tot-cmds`.
#[tokio::test]
async fn a_demoted_servers_readonly_refusal_comes_before_exec_runs() {
    let leader_port = common::start_server(None);
    let port = common::start_server(None);
    let mut server = Client::connect(port).await;
    let mut watching = Client::connect(port).await;
    assert_eq!(watching.call(&["WATCH", "w"]).await, ok());
    assert_eq!(watching.call(&["MULTI"]).await, ok());
    assert_eq!(watching.call(&["SET", "a", "1"]).await, simple("QUEUED"));
    assert_eq!(server.call(&["SET", "w", "1"]).await, ok());
    let mut failed = Client::connect(port).await;
    assert_eq!(failed.call(&["MULTI"]).await, ok());
    assert_eq!(failed.call(&["SET", "b", "1"]).await, simple("QUEUED"));
    assert!(matches!(failed.call(&["GET"]).await, Value::Error(_)));

    let leader_port = leader_port.to_string();
    assert_eq!(
        server.call(&["REPLICAOF", "127.0.0.1", &leader_port]).await,
        ok()
    );
    let refused = err(&format!(
        "EXECABORT Transaction discarded because of: {READONLY}"
    ));
    assert_eq!(watching.call(&["EXEC"]).await, refused);
    assert_eq!(failed.call(&["EXEC"]).await, refused);
    // `WATCH` and `MULTI`; `MULTI` alone.
    assert_eq!(tot_cmds(&mut watching).await, 2);
    assert_eq!(tot_cmds(&mut failed).await, 1);
    watching.finish().await;
    failed.finish().await;
    server.finish().await;
}

/// As Redis refuses a write on a read-only replica before it checks the
/// client's mode or a pause: a subscribed client's write gets `READONLY`,
/// and so does an `EXEC` whose queued commands write, at once, during a
/// write pause.
#[tokio::test]
async fn a_replicas_readonly_refusal_comes_before_subscribed_mode_and_pauses() {
    let leader_port = common::start_server(None);
    let port = common::start_server(None);
    let mut server = Client::connect(port).await;
    let mut queued = Client::connect(port).await;
    assert_eq!(queued.call(&["MULTI"]).await, ok());
    assert_eq!(queued.call(&["SET", "q", "1"]).await, simple("QUEUED"));
    let mut subscriber = Client::connect(port).await;
    let reply = subscriber.call(&["SUBSCRIBE", "ch"]).await;
    assert_eq!(reply, array(vec![bulk("subscribe"), bulk("ch"), int(1)]));

    let leader_port = leader_port.to_string();
    assert_eq!(
        server.call(&["REPLICAOF", "127.0.0.1", &leader_port]).await,
        ok()
    );
    assert_eq!(subscriber.call(&["SET", "k", "v"]).await, err(READONLY));
    assert_eq!(
        server.call(&["CLIENT", "PAUSE", "100000", "WRITE"]).await,
        ok()
    );
    // Within the reply timeout, far shorter than the pause.
    assert_eq!(
        queued.call(&["EXEC"]).await,
        err(&format!(
            "EXECABORT Transaction discarded because of: {READONLY}"
        ))
    );
    assert_eq!(server.call(&["CLIENT", "UNPAUSE"]).await, ok());
    subscriber.call(&["UNSUBSCRIBE"]).await;
    subscriber.finish().await;
    queued.finish().await;
    server.finish().await;
}

/// Expired keys stay, hidden, on a replica until its leader deletes them,
/// and a promoted replica deletes them itself, once any pause in effect
/// ends: a pause that ends on a replica must not start deleting them.
#[tokio::test]
async fn expiry_follows_the_role_through_pauses() {
    let leader_port = common::start_server(None);
    let port = common::start_server(None);
    let mut server = Client::connect(port).await;
    assert_eq!(
        server.call(&["CLIENT", "PAUSE", "10000", "WRITE"]).await,
        ok()
    );
    replicate(&mut server, leader_port).await;
    assert_eq!(server.call(&["CLIENT", "UNPAUSE"]).await, ok());

    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "k", "v", "PX", "100"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    // The leader holds the key too, so it sends no `DEL` meanwhile.
    assert_eq!(
        leader.call(&["CLIENT", "PAUSE", "10000", "WRITE"]).await,
        ok()
    );
    sleep(Duration::from_millis(200)).await;
    assert_eq!(server.call(&["GET", "k"]).await, Value::Null);
    assert_eq!(server.call(&["DBSIZE"]).await, int(1));

    // Promoted while paused, it holds expired keys until the pause ends.
    assert_eq!(
        server.call(&["CLIENT", "PAUSE", "10000", "WRITE"]).await,
        ok()
    );
    assert_eq!(server.call(&["REPLICAOF", "NO", "ONE"]).await, ok());
    assert_eq!(server.call(&["GET", "k"]).await, Value::Null);
    assert_eq!(server.call(&["DBSIZE"]).await, int(1));
    assert_eq!(server.call(&["CLIENT", "UNPAUSE"]).await, ok());
    assert_eq!(server.call(&["GET", "k"]).await, Value::Null);
    assert_eq!(server.call(&["DBSIZE"]).await, int(0));
    assert_eq!(leader.call(&["CLIENT", "UNPAUSE"]).await, ok());
    server.finish().await;
}

/// `SYNC`, the replication protocol before `PSYNC`: the snapshot comes
/// without a `FULLRESYNC` line, then the stream. The replica never
/// acknowledges, so it is not dropped for keeping silent.
#[tokio::test]
async fn sync_streams_a_snapshot_and_the_writes_after_it() {
    let leader_port = common::start_server_with_repl_timeout(Duration::from_millis(300));
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());

    let mut replica = Client::connect(leader_port).await;
    replica.send(&["SYNC"]).await;
    let header = replica.read_until(b"\r\n").await;
    let header = String::from_utf8(header).unwrap();
    let len: usize = header
        .trim_start_matches('\n')
        .strip_prefix('$')
        .and_then(|h| h.strip_suffix("\r\n"))
        .unwrap_or_else(|| panic!("a bulk header: {header:?}"))
        .parse()
        .unwrap();
    let rdb = replica.read_exact(len).await;
    assert!(rdb.starts_with(b"REDIS"));

    sleep(Duration::from_millis(600)).await;
    assert_eq!(info_field(&mut leader, "connected_slaves").await, "1");
    assert_eq!(leader.call(&["SET", "k2", "v2"]).await, ok());
    let mut expected = encode(&["SELECT", "0"]);
    expected.extend(encode(&["SET", "k2", "v2"]));
    replica.read_until(&expected).await;
    // It never acknowledges, so `WAIT` does not count it.
    assert_eq!(leader.call(&["WAIT", "1", "100"]).await, int(0));
    leader.finish().await;
}

#[tokio::test]
async fn sync_is_refused_inside_multi_and_without_a_link() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["MULTI"]).await, ok());
    let refused = err("ERR Command not allowed inside a transaction");
    assert_eq!(client.call(&["SYNC"]).await, refused);
    assert_eq!(client.call(&["PSYNC", "?", "-1"]).await, refused);
    // As Redis' `rejectCommand`, which marks the transaction to fail.
    assert_eq!(
        client.call(&["EXEC"]).await,
        err("EXECABORT Transaction discarded because of previous errors.")
    );

    // A replica whose leader never answers: the listener stays bound,
    // so no other server can take its port, but accepts nobody.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let nowhere = listener.local_addr().unwrap().port().to_string();
    assert_eq!(
        client.call(&["REPLICAOF", "127.0.0.1", &nowhere]).await,
        ok()
    );
    assert_eq!(
        client.call(&["SYNC"]).await,
        err("NOMASTERLINK Can't SYNC while not connected with my master")
    );
    client.finish().await;
    drop(listener);
}

/// A replica that follows a second leader while its AOF still restarts
/// from the first leader's snapshot does not load the second snapshot
/// until that restart ends, so the AOF never holds one dataset while the
/// replica serves another, and once restarted again it loads the second.
#[tokio::test]
// The lock is what holds up the restart, on another thread.
#[allow(clippy::await_holding_lock)]
async fn a_second_full_resync_waits_for_the_first_aof_restart() {
    let dir = tempfile::tempdir().unwrap();
    let first_port = common::start_server(None);
    let mut first = Client::connect(first_port).await;
    assert_eq!(first.call(&["SET", "first", "1"]).await, ok());
    let hold = Arc::new(Mutex::new(()));
    let restart_held = hold.lock().unwrap();
    let port = common::start_replica_with_aof_restart_held(
        first_port,
        dir.path().to_owned(),
        Arc::clone(&hold),
    );
    let mut server = Client::connect(port).await;
    wait_for_field(&mut server, "master_link_status", "up").await;
    assert_eq!(
        info_field(&mut server, "aof_rewrite_in_progress").await,
        "1"
    );

    let second_port = common::start_server(None);
    let mut second = Client::connect(second_port).await;
    assert_eq!(second.call(&["SET", "second", "2"]).await, ok());
    assert_eq!(
        server
            .call(&["REPLICAOF", "127.0.0.1", &second_port.to_string()])
            .await,
        ok()
    );
    // Throughout the follower's retries, a second apart, it neither
    // syncs nor loads the second leader's data.
    for _ in 0..25 {
        assert_eq!(server.call(&["GET", "second"]).await, Value::Null);
        assert_eq!(info_field(&mut server, "master_link_status").await, "down");
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(server.call(&["GET", "first"]).await, bulk("1"));

    drop(restart_held);
    // The link is up once the restart from the second snapshot has begun.
    wait_for_field(&mut server, "master_link_status", "up").await;
    wait_for_field(&mut server, "aof_rewrite_in_progress", "0").await;
    assert_eq!(server.call(&["GET", "second"]).await, bulk("2"));
    assert_eq!(server.call(&["GET", "first"]).await, Value::Null);

    let restarted = common::start_server_from_aof(dir.path().to_owned());
    let mut restarted = Client::connect(restarted).await;
    assert_eq!(restarted.call(&["GET", "second"]).await, bulk("2"));
    assert_eq!(restarted.call(&["GET", "first"]).await, Value::Null);
    restarted.finish().await;
    server.finish().await;
}

/// As in Redis with `replica-read-only yes`, a replica refuses `BLPOP`, a
/// write, rather than block a client until the leader pushes.
#[tokio::test]
async fn a_replica_refuses_blpop_rather_than_block() {
    let leader_port = common::start_server(None);
    let mut replica = Client::connect(common::start_server(Some(leader_port))).await;
    wait_for_field(&mut replica, "master_link_status", "up").await;
    assert_eq!(
        replica.call(&["BLPOP", "l", "0"]).await,
        err("READONLY You can't write against a read only replica.")
    );
    replica.finish().await;
}

/// As in Redis with `replica-read-only no`, a replica takes its clients'
/// writes, `BLPOP` among them, which neither its leader nor its own
/// replicas see, while it still applies its leader's.
#[tokio::test]
async fn a_writable_replica_keeps_its_clients_writes_to_itself() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    let mut chained = Client::connect(common::start_server(Some(replica_port))).await;
    wait_for_field(&mut replica, "master_link_status", "up").await;
    wait_for_field(&mut chained, "master_link_status", "up").await;
    assert_eq!(
        replica
            .call(&["CONFIG", "SET", "replica-read-only", "no"])
            .await,
        ok()
    );
    assert_eq!(replica.call(&["SET", "mine", "1"]).await, ok());
    assert_eq!(replica.call(&["GET", "mine"]).await, bulk("1"));
    let mut other = Client::connect(replica_port).await;
    let (reply, pushed) = tokio::join!(replica.call(&["BLPOP", "q", "5"]), async {
        sleep(Duration::from_millis(100)).await;
        other.call(&["RPUSH", "q", "x"]).await
    });
    assert_eq!(pushed, int(1));
    assert_eq!(reply, array(vec![bulk("q"), bulk("x")]));

    assert_eq!(leader.call(&["SET", "theirs", "2"]).await, ok());
    wait_for_value(&mut chained, "theirs", &bulk("2")).await;
    assert_eq!(replica.call(&["GET", "theirs"]).await, bulk("2"));
    assert_eq!(chained.call(&["GET", "mine"]).await, Value::Null);
    assert_eq!(leader.call(&["GET", "mine"]).await, Value::Null);

    assert_eq!(
        replica
            .call(&["CONFIG", "SET", "replica-read-only", "yes"])
            .await,
        ok()
    );
    assert_eq!(replica.call(&["SET", "mine", "3"]).await, err(READONLY));
    other.finish().await;
    chained.finish().await;
    replica.finish().await;
    leader.finish().await;
}

/// `INFO stats`' `slave_expires_tracked_keys`, the keys a writable
/// replica's clients gave an expiry.
async fn tracked(client: &mut Client) -> String {
    let Value::Bulk(info) = client.call(&["INFO", "stats"]).await else {
        panic!("INFO is not a bulk string");
    };
    let line = info
        .lines()
        .find_map(|l| l.strip_prefix("slave_expires_tracked_keys:"));
    line.unwrap_or_else(|| panic!("no slave_expires_tracked_keys: {info}"))
        .to_owned()
}

/// A writable replica connected to a fresh leader, with both clients.
async fn writable_replica(replica_port: u16, leader_port: u16) -> (Client, Client) {
    let leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    wait_for_field(&mut replica, "master_link_status", "up").await;
    assert_eq!(
        replica
            .call(&["CONFIG", "SET", "replica-read-only", "no"])
            .await,
        ok()
    );
    (leader, replica)
}

/// Poll until `DBSIZE` is `size`.
async fn wait_for_dbsize(client: &mut Client, size: i64) {
    for _ in 0..250 {
        if client.call(&["DBSIZE"]).await == int(size) {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("DBSIZE never became {size}");
}

/// As Redis' `setExpire` on a writable replica, each write that gives a key
/// an expiry tracks it, and `FLUSHALL` forgets them all. `KEEPTTL` keeps
/// an expiry rather than give one, Redis 8.12 tracks none for a key
/// `COPY` or `RENAME` adds with its expiry, and the leader's writes are
/// the leader's to expire.
#[tokio::test]
async fn a_writable_replica_tracks_the_keys_its_clients_give_an_expiry() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server_without_active_expiry(Some(leader_port));
    let (mut leader, mut replica) = writable_replica(replica_port, leader_port).await;
    assert_eq!(tracked(&mut replica).await, "0");
    for command in [
        &["SET", "set", "v", "EX", "100"][..],
        &["SET", "plain", "v"],
        &["SET", "kept", "v", "KEEPTTL"],
        &["EXPIRE", "plain", "100"],
        &["SET", "getex", "v"],
        &["GETEX", "getex", "PX", "100000"],
        &["MSETEX", "1", "msetex", "v", "EX", "100"],
        &["COPY", "set", "copy"],
        &["RENAME", "copy", "renamed"],
    ] {
        assert!(!matches!(replica.call(command).await, Value::Error(_)));
    }
    assert_eq!(replica.call(&["SELECT", "1"]).await, ok());
    assert_eq!(replica.call(&["SET", "set", "v", "EX", "100"]).await, ok());
    // `set`, `plain`, `getex` and `msetex`: one entry per name, whatever
    // databases hold it.
    assert_eq!(tracked(&mut replica).await, "4");

    assert_eq!(replica.call(&["SELECT", "0"]).await, ok());
    assert_eq!(
        leader.call(&["SET", "theirs", "v", "EX", "100"]).await,
        ok()
    );
    wait_for_value(&mut replica, "theirs", &bulk("v")).await;
    assert_eq!(tracked(&mut replica).await, "4");

    assert_eq!(replica.call(&["FLUSHALL"]).await, ok());
    assert_eq!(tracked(&mut replica).await, "0");
    replica.finish().await;
    leader.finish().await;
}

/// As Redis' `expireSlaveKeys`, a writable replica expires the keys its
/// own clients gave an expiry, which its leader knows nothing of, and logs
/// their `DEL`s to its own AOF; the leader's keys stay its leader's to
/// expire.
#[tokio::test]
async fn a_writable_replica_expires_the_keys_its_clients_gave_an_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server_without_active_expiry(None);
    let replica_port = common::start_server_in(Some(leader_port), dir.path().to_owned());
    let (mut leader, mut replica) = writable_replica(replica_port, leader_port).await;
    assert_eq!(
        replica.call(&["CONFIG", "SET", "appendonly", "yes"]).await,
        ok()
    );
    wait_for_field(&mut replica, "aof_rewrites", "1").await;
    wait_for_field(&mut replica, "aof_rewrite_in_progress", "0").await;
    assert_eq!(replica.call(&["CONFIG", "SET", "hz", "100"]).await, ok());

    assert_eq!(
        leader.call(&["SET", "theirs", "v", "PX", "100"]).await,
        ok()
    );
    wait_for_dbsize(&mut replica, 1).await;
    assert_eq!(replica.call(&["SET", "mine", "v", "PX", "100"]).await, ok());
    sleep(Duration::from_millis(150)).await;
    wait_for_field(&mut replica, "master_link_status", "up").await;
    wait_for_dbsize(&mut replica, 1).await;
    assert_eq!(tracked(&mut replica).await, "0");
    // The leader's key is hidden, but kept for the leader's `DEL`.
    assert_eq!(replica.call(&["GET", "theirs"]).await, Value::Null);
    assert_eq!(replica.call(&["DBSIZE"]).await, int(1));

    let del = encode(&["DEL", "mine"]);
    let logged = || {
        std::fs::read_dir(dir.path().join("appendonlydir"))
            .unwrap()
            .any(|file| {
                let bytes = std::fs::read(file.unwrap().path()).unwrap();
                bytes.windows(del.len()).any(|window| window == del)
            })
    };
    for _ in 0..250 {
        if logged() {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(logged(), "no DEL for mine in the replica's AOF");
    replica.finish().await;
    leader.finish().await;
}

/// As Redis' `EXPIRE_FORCE_DELETE_EXPIRED`, a writable replica's client
/// write deletes the expired key it looks up, where a read only hides it.
#[tokio::test]
async fn a_writable_replicas_writes_delete_the_expired_keys_they_find() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server_without_active_expiry(Some(leader_port));
    let (leader, mut replica) = writable_replica(replica_port, leader_port).await;
    assert_eq!(replica.call(&["SET", "mine", "v", "PX", "50"]).await, ok());
    sleep(Duration::from_millis(100)).await;
    assert_eq!(replica.call(&["GET", "mine"]).await, Value::Null);
    assert_eq!(replica.call(&["DBSIZE"]).await, int(1));
    assert_eq!(replica.call(&["EXPIRE", "mine", "100"]).await, int(0));
    assert_eq!(replica.call(&["DBSIZE"]).await, int(0));
    replica.finish().await;
    leader.finish().await;
}

/// Poll until `INFO clients` on the server `client` is connected to counts
/// `count` blocked clients.
async fn wait_for_blocked(client: &mut Client, count: usize) {
    let expected = format!("blocked_clients:{count}");
    for _ in 0..250 {
        let Value::Bulk(info) = client.call(&["INFO", "clients"]).await else {
            panic!("INFO is not a bulk string");
        };
        if info.lines().any(|line| line == expected) {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("never {expected}");
}

/// As Redis serves a replica's blocked clients after each of its leader's
/// commands, a leader's push wakes a `BLPOP` on a writable replica, alone
/// or inside a block. The replica pops for its client while the leader
/// keeps the element, and the pop reaches neither the leader nor the
/// replica's own replicas.
#[tokio::test]
async fn a_leaders_push_wakes_a_blpop_on_a_writable_replica() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let (mut leader, mut replica) = writable_replica(replica_port, leader_port).await;
    let mut watcher = Client::connect(replica_port).await;
    let mut chained = Client::connect(common::start_server(Some(replica_port))).await;
    wait_for_field(&mut chained, "master_link_status", "up").await;

    let (reply, pushed) = tokio::join!(replica.call(&["BLPOP", "q", "5"]), async {
        wait_for_blocked(&mut watcher, 1).await;
        leader.call(&["RPUSH", "q", "a", "b"]).await
    });
    assert_eq!(pushed, int(2));
    assert_eq!(reply, array(vec![bulk("q"), bulk("a")]));
    assert_eq!(
        replica.call(&["LRANGE", "q", "0", "-1"]).await,
        array(vec![bulk("b")])
    );
    assert_eq!(
        leader.call(&["LRANGE", "q", "0", "-1"]).await,
        array(vec![bulk("a"), bulk("b")])
    );
    assert_eq!(leader.call(&["SET", "marker", "1"]).await, ok());
    wait_for_value(&mut chained, "marker", &bulk("1")).await;
    assert_eq!(
        chained.call(&["LRANGE", "q", "0", "-1"]).await,
        array(vec![bulk("a"), bulk("b")])
    );

    wait_for_blocked(&mut watcher, 0).await;
    let (reply, ()) = tokio::join!(replica.call(&["BLPOP", "t", "5"]), async {
        wait_for_blocked(&mut watcher, 1).await;
        assert_eq!(leader.call(&["MULTI"]).await, ok());
        assert_eq!(leader.call(&["RPUSH", "t", "x"]).await, simple("QUEUED"));
        assert_eq!(leader.call(&["EXEC"]).await, array(vec![int(1)]));
    });
    assert_eq!(reply, array(vec![bulk("t"), bulk("x")]));
    watcher.finish().await;
    chained.finish().await;
    replica.finish().await;
    leader.finish().await;
}

/// The pop a writable replica makes for its client's `BLPOP`, once its
/// leader pushed, is logged to its AOF after the push, as Redis logs it,
/// so the dataset it reloads matches the one it served.
#[tokio::test]
async fn a_replicas_pop_for_a_leaders_push_is_logged_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let replica_port = common::start_server_in(Some(leader_port), dir.path().to_owned());
    let (mut leader, mut replica) = writable_replica(replica_port, leader_port).await;
    assert_eq!(
        replica.call(&["CONFIG", "SET", "appendonly", "yes"]).await,
        ok()
    );
    wait_for_field(&mut replica, "aof_rewrites", "1").await;
    wait_for_field(&mut replica, "aof_rewrite_in_progress", "0").await;
    let mut watcher = Client::connect(replica_port).await;

    let (reply, pushed) = tokio::join!(replica.call(&["BLPOP", "q", "5"]), async {
        wait_for_blocked(&mut watcher, 1).await;
        leader.call(&["RPUSH", "q", "a", "b"]).await
    });
    assert_eq!(pushed, int(2));
    assert_eq!(reply, array(vec![bulk("q"), bulk("a")]));

    let mut restored = Client::connect(common::start_server_from_aof(dir.path().to_owned())).await;
    assert_eq!(
        restored.call(&["LRANGE", "q", "0", "-1"]).await,
        array(vec![bulk("b")])
    );
    restored.finish().await;
    watcher.finish().await;
    replica.finish().await;
    leader.finish().await;
}

/// A `BLPOP` left waiting when its replica turned read only again fails
/// with `READONLY` once the leader pushes, as Redis refuses the write when
/// it runs the woken command again, and the replica keeps the leader's
/// element.
#[tokio::test]
async fn a_read_only_replica_refuses_its_waiting_blpop_on_a_push() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let (mut leader, mut replica) = writable_replica(replica_port, leader_port).await;
    let mut watcher = Client::connect(replica_port).await;
    let (reply, ()) = tokio::join!(replica.call(&["BLPOP", "q", "5"]), async {
        wait_for_blocked(&mut watcher, 1).await;
        assert_eq!(
            watcher
                .call(&["CONFIG", "SET", "replica-read-only", "yes"])
                .await,
            ok()
        );
        assert_eq!(leader.call(&["RPUSH", "q", "a"]).await, int(1));
    });
    assert_eq!(reply, err(READONLY));
    assert_eq!(
        watcher.call(&["LRANGE", "q", "0", "-1"]).await,
        array(vec![bulk("a")])
    );
    wait_for_blocked(&mut watcher, 0).await;
    // Refused, it waits no more: the next push serves no one.
    assert_eq!(leader.call(&["RPUSH", "q", "b"]).await, int(2));
    assert_eq!(leader.call(&["SET", "marker", "1"]).await, ok());
    wait_for_value(&mut watcher, "marker", &bulk("1")).await;
    assert_eq!(
        watcher.call(&["LRANGE", "q", "0", "-1"]).await,
        array(vec![bulk("a"), bulk("b")])
    );
    watcher.finish().await;
    replica.finish().await;
    leader.finish().await;
}
