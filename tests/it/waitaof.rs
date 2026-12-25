use crate::common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{array, bulk, encode, err, int, ok, simple, Client, Value};
use redis_rs::{AofWriter, AppendFsync};
use tokio::time::{sleep, Instant};

/// A `WAITAOF` reply: how many of the leader and of its replicas have
/// fsynced the client's writes.
fn counts(local: i64, replicas: i64) -> Value {
    array(vec![int(local), int(replicas)])
}

/// Poll `replica` until `key` has a value.
async fn wait_for_key(replica: &mut Client, key: &str) -> Value {
    for _ in 0..250 {
        let reply = replica.call(&["GET", key]).await;
        if reply != Value::Null {
            return reply;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("{key} never reached the replica");
}

/// Connect to `leader_port` and to the replica on `replica_port` once it
/// has synced.
async fn synced(leader_port: u16, replica_port: u16) -> (Client, Client) {
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(leader.call(&["SET", "warmup", "1"]).await, ok());
    assert_eq!(wait_for_key(&mut replica, "warmup").await, bulk("1"));
    (leader, replica)
}

/// A leader whose AOF is fsynced as `fsync` says, in a new directory.
fn leader_with_aof(fsync: AppendFsync) -> (u16, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_with_aof_dir(None, dir.path().to_owned(), fsync);
    (port, dir)
}

#[tokio::test]
async fn waitaof_checks_its_arguments_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    for (args, error) in [
        (
            &["0", "0"][..],
            "ERR wrong number of arguments for 'waitaof' command",
        ),
        (
            &["x", "0", "0"],
            "ERR value is not an integer or out of range",
        ),
        (
            &["2", "0", "0"],
            "ERR value is out of range, value must between 0 and 1",
        ),
        (
            &["-1", "0", "0"],
            "ERR value is out of range, value must between 0 and 1",
        ),
        (
            &["0", "-1", "0"],
            "ERR value is out of range, must be positive",
        ),
        (
            &["0", "1.5", "0"],
            "ERR value is out of range, must be positive",
        ),
        (&["0", "0", "-1"], "ERR timeout is negative"),
        (
            &["0", "0", "x"],
            "ERR timeout is not an integer or out of range",
        ),
        (
            &["0", "0", "9223372036854775807"],
            "ERR timeout is out of range",
        ),
        (
            &["1", "0", "0"],
            "ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.",
        ),
    ] {
        let mut parts = vec!["WAITAOF"];
        parts.extend(args);
        assert_eq!(c.call(&parts).await, err(error), "{args:?}");
    }
    // Without an AOF, nothing is fsynced locally.
    assert_eq!(c.call(&["WAITAOF", "0", "0", "0"]).await, counts(0, 0));
}

#[tokio::test]
async fn waitaof_is_refused_on_a_replica() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let (_leader, mut replica) = synced(leader_port, replica_port).await;
    // The arguments are checked first.
    assert_eq!(
        replica.call(&["WAITAOF", "2", "0", "0"]).await,
        err("ERR value is out of range, value must between 0 and 1")
    );
    assert_eq!(
        replica.call(&["WAITAOF", "0", "0", "0"]).await,
        err(
            "ERR WAITAOF cannot be used with replica instances. Please also note that writes to \
             replicas are just local and are not propagated."
        )
    );
}

#[tokio::test]
async fn waitaof_counts_the_local_fsync_with_always() {
    let sink = tempfile::tempfile().unwrap();
    let port =
        common::start_server_with_aof(move || AofWriter::with_sink(sink, AppendFsync::Always));
    let mut c = Client::connect(port).await;
    // A client that wrote nothing has nothing to wait for.
    assert_eq!(c.call(&["WAITAOF", "1", "0", "0"]).await, counts(1, 0));
    assert_eq!(c.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(c.call(&["WAITAOF", "1", "0", "0"]).await, counts(1, 0));
}

#[tokio::test]
async fn waitaof_waits_for_the_everysec_fsync() {
    let (port, _dir) = leader_with_aof(AppendFsync::EverySec);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["WAITAOF", "1", "0", "0"]).await, counts(1, 0));
    for _ in 0..2 {
        assert_eq!(c.call(&["SET", "k", "v"]).await, ok());
        let start = Instant::now();
        assert_eq!(c.call(&["WAITAOF", "1", "0", "0"]).await, counts(1, 0));
        assert!(start.elapsed() < Duration::from_secs(3));
    }
}

#[tokio::test]
async fn waitaof_never_counts_a_write_with_appendfsync_no() {
    let (port, _dir) = leader_with_aof(AppendFsync::No);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["WAITAOF", "1", "0", "0"]).await, counts(1, 0));
    assert_eq!(c.call(&["SET", "k", "v"]).await, ok());
    let start = Instant::now();
    assert_eq!(c.call(&["WAITAOF", "1", "0", "200"]).await, counts(0, 0));
    assert!(start.elapsed() >= Duration::from_millis(200));
    // Asking for nothing is answered at once.
    assert_eq!(c.call(&["WAITAOF", "0", "0", "0"]).await, counts(0, 0));
    // Inside a transaction it never blocks, as in Redis.
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(c.call(&["WAITAOF", "1", "0", "0"]).await, simple("QUEUED"));
    assert_eq!(c.call(&["EXEC"]).await, array(vec![counts(0, 0)]));
}

#[tokio::test]
async fn client_unblock_ends_a_waitaof_with_its_counts() {
    let (port, _dir) = leader_with_aof(AppendFsync::No);
    let mut c = Client::connect(port).await;
    let mut admin = Client::connect(port).await;
    let id = c.id().await;
    assert_eq!(c.call(&["SET", "k", "v"]).await, ok());
    c.send(&["WAITAOF", "1", "0", "0"]).await;
    admin.wait_until_blocked(id).await;
    assert_eq!(
        admin.call(&["CLIENT", "UNBLOCK", &id.to_string()]).await,
        int(1)
    );
    assert_eq!(c.reply().await, counts(0, 0));
}

#[tokio::test]
async fn waitaof_counts_replicas_that_fsynced_the_write() {
    for fsync in [AppendFsync::Always, AppendFsync::EverySec] {
        let leader_port = common::start_server(None);
        let dir = tempfile::tempdir().unwrap();
        let replica_port =
            common::start_server_with_aof_dir(Some(leader_port), dir.path().to_owned(), fsync);
        let (mut leader, _replica) = synced(leader_port, replica_port).await;
        assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
        assert_eq!(
            leader.call(&["WAITAOF", "0", "1", "5000"]).await,
            counts(0, 1),
            "{fsync:?}"
        );
    }
}

#[tokio::test]
async fn a_replica_without_an_aof_is_not_counted() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let (mut leader, _replica) = synced(leader_port, replica_port).await;
    assert_eq!(leader.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(
        leader.call(&["WAITAOF", "0", "1", "300"]).await,
        counts(0, 0)
    );
}

/// A replica's `REPLCONF ACK <offset> FACK <offset>` counts for both
/// `WAIT` and `WAITAOF`, and one without `FACK` for `WAIT` only.
#[tokio::test]
async fn the_leader_reads_fsynced_offsets_from_acks() {
    let leader_port = common::start_server(None);
    let mut replica = Client::connect(leader_port).await;
    replica
        .send_many(&[
            &["PING"],
            &["REPLCONF", "listening-port", "1"],
            &["REPLCONF", "capa", "psync2"],
            &["PSYNC", "?", "-1"],
        ])
        .await;
    replica.read_until(b"FULLRESYNC").await;
    let mut c = Client::connect(leader_port).await;
    assert_eq!(c.call(&["SET", "k", "v"]).await, ok());

    replica
        .raw_write(&encode(&["REPLCONF", "ACK", "1000000"]))
        .await;
    assert_eq!(c.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(c.call(&["WAITAOF", "0", "1", "100"]).await, counts(0, 0));

    replica
        .raw_write(&encode(&["REPLCONF", "ACK", "1000000", "FACK", "1000000"]))
        .await;
    assert_eq!(c.call(&["WAITAOF", "0", "1", "5000"]).await, counts(0, 1));
}

/// While a replica restarts its AOF after a full resync, the commands it
/// logs are not in a file the manifest names, so it reports nothing
/// fsynced, as Redis reports 0 during its rewrite.
#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn a_replica_restarting_its_aof_reports_nothing_fsynced() {
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let restart_held = hold.lock().unwrap();
    let replica_port = common::start_replica_with_aof_restart_held(
        leader_port,
        dir.path().to_owned(),
        Arc::clone(&hold),
    );
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(wait_for_key(&mut replica, "before").await, bulk("1"));
    assert_eq!(leader.call(&["SET", "during", "2"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(
        leader.call(&["WAITAOF", "0", "1", "300"]).await,
        counts(0, 0)
    );
    drop(restart_held);
    assert_eq!(
        leader.call(&["WAITAOF", "0", "1", "5000"]).await,
        counts(0, 1)
    );
}
