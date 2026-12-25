//! Restarts the real binary from its AOF.

use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Notify, Semaphore};
use tokio::time;

use crate::common::*;

/// Start the binary with an AOF in `dir` and connect to it.
async fn start(dir: &Path) -> (binary::Server, Client) {
    start_with(dir, &[]).await
}

/// Start the binary with an AOF in `dir` and `args`, and connect to it.
async fn start_with(dir: &Path, args: &[&str]) -> (binary::Server, Client) {
    // Another process can bind the port between `free_port` finding it
    // and the server binding it; the server then exits, and is started
    // again on another port.
    for _ in 0..5 {
        if let Some(started) = try_start(binary::free_port(), dir, args).await {
            return started;
        }
    }
    panic!("every port tried was taken before the server could bind it");
}

/// Accept the replica's link on the stand-in `leader`, and answer its
/// `PING`. A server started elsewhere, by this test binary or another
/// process, can be given a port `free_port` found free just before the
/// leader bound it. Its start-up probe then connects here, and also sends
/// `PING` first. A link that goes on with anything but the replica's
/// `REPLCONF` is that probe, and is dropped.
async fn accept_replica(leader: &TcpListener) -> Client {
    let ping = encode(&["PING"]);
    let replconf: &[u8] = b"*3\r\n$8\r\nREPLCONF";
    loop {
        let (mut conn, _) = time::timeout(Duration::from_secs(5), leader.accept())
            .await
            .expect("the replica never connected")
            .unwrap();
        let replica = async {
            let mut got = vec![0; ping.len()];
            conn.read_exact(&mut got).await.ok()?;
            if got != ping {
                return None;
            }
            conn.write_all(b"+PONG\r\n").await.ok()?;
            let mut got = vec![0; replconf.len()];
            conn.read_exact(&mut got).await.ok()?;
            Some(got == replconf)
        };
        // What the replica sends next is read from after these bytes.
        if let Ok(Some(true)) = time::timeout(Duration::from_secs(5), replica).await {
            return Client::from(conn);
        }
    }
}

/// Start the binary in `dir` with neither `--dir` nor `--dbfilename`, and
/// the AOF off, and connect to it, on another port if one is taken.
async fn start_with_defaults(dir: &Path) -> (binary::Server, Client) {
    // The server's directory is its working one, as the OS names it.
    let dir = dir.canonicalize().unwrap();
    for _ in 0..5 {
        let port = binary::free_port();
        let mut command = Command::new(env!("CARGO_BIN_EXE_redis-rs"));
        command
            .args(["--port", &port.to_string()])
            .current_dir(&dir);
        if let Some(started) = binary::try_spawn(port, command, &dir).await {
            return started;
        }
    }
    panic!("every port tried was taken before the server could bind it");
}

/// As Redis refuses it, a `dbfilename` that is a path stops the server
/// before it starts: a save would rename over whatever file it names.
#[test]
fn a_dbfilename_that_is_a_path_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["sub/dump.rdb", "..\\dump.rdb"] {
        let output = Command::new(env!("CARGO_BIN_EXE_redis-rs"))
            .args(["--port", "0", "--dbfilename", name])
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(!output.status.success(), "{name}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("dbfilename can't be a path, just a filename"),
            "{name}: {stderr}"
        );
    }
}

/// `--save` takes Redis' `save` rules: the default ones without it, none
/// with `""` or no values, one value split into words as Redis'
/// `sdssplitargs` splits it, and each later `--save` adding to the first.
#[tokio::test]
async fn save_rules_come_from_the_command_line() {
    let cases: &[(&[&str], &str)] = &[
        (&[], "3600 1 300 100 60 10000"),
        (&["--save", ""], ""),
        (&["--save"], ""),
        (&["--save", "--dbfilename", "x.rdb"], ""),
        (&["--save", "100 5"], "100 5"),
        (&["--save", " 100\t5  7 8 "], "100 5 7 8"),
        (&["--save", "100", "5", "--save", "200 6"], "100 5 200 6"),
        (
            &["--save", "100 5", "--save", "", "--save", "7", "8"],
            "7 8",
        ),
        // White space alone adds no rules, but removes none either.
        (&["--save", "100 5", "--save", " "], "100 5"),
        // A vertical tab ends no word, but is skipped before one.
        (&["--save", "100\t\x0b5"], "100 5"),
        (&["--save", "1", "4294967295"], "1 -1"),
    ];
    let dir = tempfile::tempdir().unwrap();
    for &(args, expected) in cases {
        let (_server, mut conn) = binary::start_without_aof(dir.path(), args).await;
        assert_eq!(
            conn.call(&["CONFIG", "GET", "save"]).await,
            array(vec![bulk("save"), bulk(expected)]),
            "{args:?}"
        );
        conn.finish().await;
    }
}

/// As Redis refuses them, rules that are not pairs of seconds, at least
/// 1, and changes, at least 0, stop the server before it starts.
#[test]
fn invalid_save_rules_are_refused() {
    for args in [
        &["1"][..],
        &["0", "1"],
        &["1", "-1"],
        &["1 2 3"],
        &["1", "x"],
        &["100\x0b5"],
        &["100 5", "--save", "1"],
    ] {
        let child = Command::new(env!("CARGO_BIN_EXE_redis-rs"))
            .args(["--port", &binary::free_port().to_string(), "--save"])
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // A server that accepted the rules would run on, so give up on it.
        let mut server = binary::Server::from(child);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = server.0.try_wait().unwrap() {
                break status;
            }
            assert!(std::time::Instant::now() < deadline, "{args:?} accepted");
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(!status.success(), "{args:?}");
        let mut stderr = String::new();
        let mut pipe = server.0.stderr.take().unwrap();
        std::io::Read::read_to_string(&mut pipe, &mut stderr).unwrap();
        assert!(
            stderr.contains("Invalid save parameters"),
            "{args:?}: {stderr}"
        );
    }
}

/// Shutdown flags Redis refuses keep the server from starting, with
/// Redis' reason.
#[test]
fn refused_shutdown_flags_keep_the_server_from_starting() {
    for (args, reason) in [
        (
            &["--shutdown-on-sigint", "save nosave"][..],
            "SAVE and NOSAVE",
        ),
        (
            &["--shutdown-on-sigterm", "save", "nosave"],
            "SAVE and NOSAVE",
        ),
        (&["--shutdown-on-sigterm", "bogus"], "must be one of"),
        (&["--shutdown-on-sigint", ""], "must be one of"),
    ] {
        let child = Command::new(env!("CARGO_BIN_EXE_redis-rs"))
            .args(["--port", &binary::free_port().to_string()])
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // A server that accepted the flags would run on, so give up on it.
        let mut server = binary::Server::from(child);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = server.0.try_wait().unwrap() {
                break status;
            }
            assert!(std::time::Instant::now() < deadline, "{args:?} accepted");
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(!status.success(), "{args:?}");
        let mut stderr = String::new();
        let mut pipe = server.0.stderr.take().unwrap();
        std::io::Read::read_to_string(&mut pipe, &mut stderr).unwrap();
        assert!(stderr.contains(reason), "{args:?}: {stderr}");
    }
}

/// Without `--save`, the default rules make SHUTDOWN save, as in Redis.
#[tokio::test]
async fn shutdown_saves_with_the_default_save_rules() {
    let dir = tempfile::tempdir().unwrap();
    let (mut server, mut conn) = binary::start_without_aof(dir.path(), &[]).await;
    assert_eq!(conn.call(&["SET", "k", "v"]).await, ok());
    conn.send(&["SHUTDOWN"]).await;
    let _ = conn.read_to_close().await;
    assert!(server.0.wait().unwrap().success());
    assert!(dir.path().join("dump.rdb").exists());

    let (_server, mut conn) = binary::start_without_aof(dir.path(), &["--save", ""]).await;
    assert_eq!(conn.call(&["GET", "k"]).await, bulk("v"));
    assert_eq!(conn.call(&["DEL", "k"]).await, int(1));
    conn.send(&["SHUTDOWN"]).await;
    let _ = conn.read_to_close().await;
    let (_server, mut conn) = binary::start_without_aof(dir.path(), &["--save", ""]).await;
    assert_eq!(conn.call(&["GET", "k"]).await, bulk("v"));
    conn.finish().await;
}

/// Start the binary on `port` and connect to it, or `None` if another
/// process holds the port.
async fn try_start(port: u16, dir: &Path, args: &[&str]) -> Option<(binary::Server, Client)> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_redis-rs"));
    command
        .args(["--port", &port.to_string(), "--appendonly", "yes", "--dir"])
        .arg(dir)
        .args(args);
    binary::try_spawn(port, command, dir).await
}

/// A server whose port another process holds gives up, rather than the
/// test talking to that process.
#[tokio::test]
async fn a_server_whose_port_is_taken_is_not_used() {
    let dir = tempfile::tempdir().unwrap();
    let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = taken.local_addr().unwrap().port();
    // It answers `PING` as a server would, then hangs up.
    tokio::spawn(async move {
        while let Ok((mut conn, _)) = taken.accept().await {
            let mut request = [0; 64];
            let _ = conn.read(&mut request).await;
            let _ = conn.write_all(b"+PONG\r\n").await;
        }
    });
    assert!(try_start(port, dir.path(), &[]).await.is_none());
}

/// As in Redis, with the AOF on, the RDB file is not read: one holding a
/// database this server lacks does not stop it, and its keys stay out.
#[tokio::test]
async fn the_rdb_file_is_not_read_with_the_aof_on() {
    let dir = tempfile::tempdir().unwrap();
    // Header, `SELECTDB 1`, the string `k` = `v`, EOF and an unverified
    // checksum.
    let mut rdb = b"REDIS0012\xfe\x01\x00\x01k\x01v\xff".to_vec();
    rdb.extend([0; 8]);
    std::fs::write(dir.path().join("dump.rdb"), rdb).unwrap();

    let (_server, mut conn) = start_with(
        dir.path(),
        &["--dbfilename", "dump.rdb", "--databases", "1"],
    )
    .await;
    assert_eq!(conn.call(&["DBSIZE"]).await, int(0));
}

/// With the AOF off, the RDB file that `--dir` and `--dbfilename` name is
/// loaded at startup, into as many databases as `--databases` asks.
#[tokio::test]
async fn the_named_rdb_file_is_read_with_the_aof_off() {
    let dir = tempfile::tempdir().unwrap();
    // Header, `SELECTDB 1`, the string `k` = `v`, EOF and an unverified
    // checksum.
    let mut rdb = b"REDIS0012\xfe\x01\x00\x01k\x01v\xff".to_vec();
    rdb.extend([0; 8]);
    std::fs::write(dir.path().join("named.rdb"), rdb).unwrap();

    let (_server, mut conn) = binary::start_without_aof(
        dir.path(),
        &["--dbfilename", "named.rdb", "--databases", "2"],
    )
    .await;
    assert_eq!(conn.call(&["SELECT", "1"]).await, ok());
    assert_eq!(conn.call(&["GET", "k"]).await, bulk("v"));
    assert_eq!(
        conn.call(&["SELECT", "2"]).await,
        err("ERR DB index is out of range")
    );
}

/// A write that finds a key expired must give the same result after a
/// restart, even though the replayed `SET` has its own idea of expiry.
#[tokio::test]
async fn a_write_after_expiry_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut conn) = start(dir.path()).await;
    // A `SET` with an expiry already past would store nothing, so let
    // this one expire before the write.
    assert_eq!(conn.call(&["SET", "k", "10", "PX", "1"]).await, ok());
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(conn.call(&["RPUSH", "k", "a"]).await, int(1));
    drop(server);

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["TYPE", "k"]).await, simple("list"));
    assert_eq!(
        conn.call(&["LRANGE", "k", "0", "-1"]).await,
        array(vec![bulk("a")])
    );
}

/// A failed write that drops an expired key logs the `DEL` of that key,
/// but not the write, and a restart replays to the same state.
#[tokio::test]
async fn a_failed_write_after_expiry_logs_only_the_del() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut conn) = start_with(dir.path(), &["--enable-debug-command", "yes"]).await;
    // BLPOP must find `s`, so the active expire cycle must not drop it first.
    assert_eq!(conn.call(&["DEBUG", "SET-ACTIVE-EXPIRE", "0"]).await, ok());
    assert_eq!(conn.call(&["SET", "s", "v", "PX", "1"]).await, ok());
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(conn.call(&["SET", "t", "v"]).await, ok());
    // As in Redis, BLPOP looks up `s`, dropping it, before it fails on `t`.
    let failed = conn.call(&["BLPOP", "s", "t", "0"]).await;
    assert!(failed.is_error(), "{failed:?}");
    drop(server);

    let aof = std::fs::read(dir.path().join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap();
    let aof = String::from_utf8_lossy(&aof);
    assert!(aof.ends_with("*2\r\n$3\r\nDEL\r\n$1\r\ns\r\n"), "{aof}");
    assert!(!aof.contains("BLPOP"), "{aof}");

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["TYPE", "s"]).await, simple("none"));
}

/// A snapshot with `str` set to `hello`, among a key of every type, and
/// `otherdb` in database 1.
const RDB: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/redis-8.12-all-types.rdb"
));

/// How many times [`replicate`] ran, for its unique `done` values.
static RUNS: AtomicU64 = AtomicU64::new(0);

/// Start the binary as a replica, with `appendfsync`, of a stand-in
/// leader that sends `RDB` and then `commands`. Returns once the replica
/// has applied them, which a final `SET done` shows. Its value is unique
/// to the call, so a `done` an earlier run left in the AOF does not count.
async fn replicate(dir: &Path, appendfsync: &str, commands: &[&[&str]]) -> binary::Server {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_port = leader.local_addr().unwrap().port();
    let replicaof = format!("127.0.0.1 {leader_port}");
    let (server, mut replica) = start_with(
        dir,
        &["--replicaof", &replicaof, "--appendfsync", appendfsync],
    )
    .await;
    let mut conn = accept_replica(&leader).await;

    // The replies to the rest of the handshake, which the replica reads
    // in turn.
    let mut stream = b"+OK\r\n+OK\r\n+FULLRESYNC 0123 0\r\n".to_vec();
    stream.extend(format!("${}\r\n", RDB.len()).as_bytes());
    stream.extend(RDB);
    conn.raw_write(&stream).await;
    let token = RUNS.fetch_add(1, Ordering::Relaxed).to_string();
    let mut commands = commands.to_vec();
    let done: &[&str] = &["SET", "done", &token];
    commands.push(done);
    conn.send_many(&commands).await;

    // Ten seconds: the replica fsyncs the snapshot it receives, and the
    // directory it renames it in, which a loaded disk can hold up.
    for _ in 0..500 {
        // The AOF is written in the batch that applied the commands,
        // before any client sees them, but the manifest names the new
        // files only once the restart, which runs meanwhile, is done.
        if replica.call(&["GET", "done"]).await == bulk(&token)
            && !aof_restarting(&mut replica).await
        {
            replica.finish().await;
            return server;
        }
        time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the replica never applied the leader's commands");
}

/// Whether `INFO` reports an AOF restart in progress.
async fn aof_restarting(replica: &mut Client) -> bool {
    let Value::Bulk(info) = replica.call(&["INFO"]).await else {
        panic!("INFO is not a bulk string");
    };
    let line = info
        .lines()
        .find_map(|l| l.strip_prefix("aof_rewrite_in_progress:"));
    line.expect("aof_rewrite_in_progress in INFO") == "1"
}

/// A replica logs what its leader sends to its AOF, so it keeps the data
/// after a restart with no leader: the snapshot, the writes, a whole
/// transaction, and the leader's expiry `DEL`s.
#[tokio::test]
async fn a_replica_keeps_the_replication_stream_in_its_aof() {
    for appendfsync in ["always", "everysec", "no"] {
        let dir = tempfile::tempdir().unwrap();
        let server = replicate(
            dir.path(),
            appendfsync,
            &[
                &["SET", "a", "1"],
                &["MULTI"],
                &["SET", "t1", "x"],
                &["RPUSH", "t2", "y"],
                &["EXEC"],
                &["SET", "gone", "v"],
                &["DEL", "gone"],
                // Logged after a `SELECT`, as Redis logs it.
                &["SELECT", "1"],
                &["SET", "other", "1"],
                &["SELECT", "0"],
            ],
        )
        .await;
        drop(server);

        let aof =
            std::fs::read(dir.path().join("appendonlydir/appendonly.aof.2.incr.aof")).unwrap();
        let aof = String::from_utf8_lossy(&aof);
        assert!(aof.contains("MULTI") && aof.contains("EXEC"), "{aof}");
        assert!(aof.contains("other") && aof.contains("SELECT"), "{aof}");

        let (_server, mut conn) = start(dir.path()).await;
        assert_eq!(conn.call(&["GET", "str"]).await, bulk("hello"));
        assert_eq!(conn.call(&["GET", "a"]).await, bulk("1"));
        assert_eq!(conn.call(&["GET", "t1"]).await, bulk("x"));
        assert_eq!(
            conn.call(&["LRANGE", "t2", "0", "-1"]).await,
            array(vec![bulk("y")])
        );
        assert_eq!(conn.call(&["TYPE", "gone"]).await, simple("none"));
        assert_eq!(conn.call(&["TYPE", "other"]).await, simple("none"));
        assert_eq!(conn.call(&["SELECT", "1"]).await, ok());
        assert_eq!(conn.call(&["GET", "other"]).await, bulk("1"));
        conn.finish().await;
    }
}

/// A full resync starts the replica's AOF again from the new snapshot, so
/// what the old AOF held does not come back after a restart.
#[tokio::test]
async fn a_full_resync_restarts_the_replicas_aof() {
    let dir = tempfile::tempdir().unwrap();
    let server = replicate(
        dir.path(),
        "everysec",
        &[&["SET", "old", "1"], &["DEL", "str"]],
    )
    .await;
    drop(server);

    let server = replicate(dir.path(), "everysec", &[&["SET", "new", "1"]]).await;
    drop(server);

    let aof_dir = dir.path().join("appendonlydir");
    assert_eq!(
        std::fs::read_to_string(aof_dir.join("appendonly.aof.manifest")).unwrap(),
        "file appendonly.aof.3.base.rdb seq 3 type b\n\
         file appendonly.aof.3.incr.aof seq 3 type i\n"
    );
    let mut files: Vec<_> = std::fs::read_dir(&aof_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    assert_eq!(
        files,
        [
            "appendonly.aof.3.base.rdb",
            "appendonly.aof.3.incr.aof",
            "appendonly.aof.manifest"
        ]
    );
    // The base is the dataset as loaded, every database of it.
    let base = std::fs::read(aof_dir.join("appendonly.aof.3.base.rdb")).unwrap();
    assert!(base.windows(7).any(|w| w == b"otherdb"));

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["GET", "str"]).await, bulk("hello"));
    assert_eq!(conn.call(&["TYPE", "old"]).await, simple("none"));
    assert_eq!(conn.call(&["GET", "new"]).await, bulk("1"));
    assert_eq!(conn.call(&["SELECT", "1"]).await, ok());
    assert_eq!(conn.call(&["EXISTS", "otherdb"]).await, int(1));
    conn.finish().await;
}

/// A transaction cut short by a crash is dropped, and cut from the file,
/// so writes logged after the restart do not join it.
#[tokio::test]
async fn replay_applies_an_lpop_with_extra_arguments() {
    // Older servers ran `LPOP key count extra`, ignoring `extra`, and
    // logged it as received. Replay must still pop.
    let dir = tempfile::tempdir().unwrap();
    let aof_dir = dir.path().join("appendonlydir");
    std::fs::create_dir_all(&aof_dir).unwrap();
    let mut aof = encode(&["RPUSH", "l", "a", "b"]);
    aof.extend(encode(&["LPOP", "l", "1", "extra"]));
    std::fs::write(aof_dir.join("appendonly.aof.1.incr.aof"), aof).unwrap();

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(
        conn.call(&["LRANGE", "l", "0", "-1"]).await,
        array(vec![bulk("b")])
    );
    conn.finish().await;
}

#[tokio::test]
async fn an_incomplete_transaction_is_reverted() {
    let dir = tempfile::tempdir().unwrap();
    let aof_dir = dir.path().join("appendonlydir");
    std::fs::create_dir_all(&aof_dir).unwrap();
    let mut aof = encode(&["SET", "a", "1"]);
    aof.extend(encode(&["MULTI"]));
    aof.extend(encode(&["SET", "b", "1"]));
    std::fs::write(aof_dir.join("appendonly.aof.1.incr.aof"), aof).unwrap();

    let (server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["GET", "a"]).await, bulk("1"));
    assert_eq!(conn.call(&["TYPE", "b"]).await, simple("none"));
    assert_eq!(conn.call(&["SET", "c", "1"]).await, ok());
    conn.finish().await;
    drop(server);

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["TYPE", "b"]).await, simple("none"));
    assert_eq!(conn.call(&["GET", "c"]).await, bulk("1"));
    conn.finish().await;
}

/// Poll `replica` until `key` is `value`.
async fn wait_for(replica: &mut Client, key: &str, value: &str) {
    for _ in 0..250 {
        if replica.call(&["GET", key]).await == bulk(value) {
            return;
        }
        time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{key} never became {value} on the replica");
}

/// Start the binary as a replica with an AOF in `dir`, of a stand-in
/// leader that sends `RDB` and `SET old 1`, then closes the link. When the
/// replica reconnects and asks to continue, the leader answers `resync`,
/// a PSYNC reply with any snapshot, and then sends `SET new 1`. Returns
/// once the replica has applied it.
async fn resync_after_reconnect(dir: &Path, resync: &[u8]) -> binary::Server {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replicaof = format!("127.0.0.1 {}", leader.local_addr().unwrap().port());
    let (server, mut replica) = start_with(dir, &["--replicaof", &replicaof]).await;
    let handshake = b"+OK\r\n+OK\r\n";

    let mut conn = accept_replica(&leader).await;
    let mut stream = handshake.to_vec();
    stream.extend(b"+FULLRESYNC 0123 0\r\n");
    stream.extend(format!("${}\r\n", RDB.len()).as_bytes());
    stream.extend(RDB);
    let old = encode(&["SET", "old", "1"]);
    stream.extend(&old);
    conn.raw_write(&stream).await;
    wait_for(&mut replica, "old", "1").await;
    drop(conn);

    let mut conn = accept_replica(&leader).await;
    let mut stream = handshake.to_vec();
    stream.extend(resync);
    stream.extend(encode(&["SET", "new", "1"]));
    conn.raw_write(&stream).await;
    conn.read_until(&encode(&["PSYNC", "0123", &(old.len() + 1).to_string()]))
        .await;
    wait_for(&mut replica, "new", "1").await;
    // The manifest names the new files once the restart is done.
    for _ in 0..250 {
        if !aof_restarting(&mut replica).await {
            replica.finish().await;
            return server;
        }
        time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the replica's AOF restart never finished");
}

/// A full resync after a reconnect starts the AOF again from the new
/// snapshot, so after a restart without a leader the replica has the new
/// dataset only.
#[tokio::test]
async fn a_full_resync_after_a_reconnect_restarts_the_aof() {
    let dir = tempfile::tempdir().unwrap();
    // What Redis writes for an empty dataset: header, EOF and a zero
    // checksum, which is not verified.
    let empty_rdb = b"REDIS0011\xff\0\0\0\0\0\0\0\0";
    let mut resync = b"+FULLRESYNC 4567 0\r\n".to_vec();
    resync.extend(format!("${}\r\n", empty_rdb.len()).as_bytes());
    resync.extend(empty_rdb);
    drop(resync_after_reconnect(dir.path(), &resync).await);

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["TYPE", "str"]).await, simple("none"));
    assert_eq!(conn.call(&["TYPE", "old"]).await, simple("none"));
    assert_eq!(conn.call(&["GET", "new"]).await, bulk("1"));
    conn.finish().await;
}

/// A partial resync after a reconnect goes on with the same AOF, as in
/// Redis, so after a restart without a leader the replica has the first
/// snapshot and every write since.
#[tokio::test]
async fn a_partial_resync_after_a_reconnect_keeps_the_aof() {
    let dir = tempfile::tempdir().unwrap();
    drop(resync_after_reconnect(dir.path(), b"+CONTINUE 0123\r\n").await);
    // Restarted once, for the first sync, and not for the partial one.
    assert_eq!(
        std::fs::read_to_string(dir.path().join("appendonlydir/appendonly.aof.manifest")).unwrap(),
        "file appendonly.aof.2.base.rdb seq 2 type b\n\
         file appendonly.aof.2.incr.aof seq 2 type i\n"
    );

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["GET", "str"]).await, bulk("hello"));
    assert_eq!(conn.call(&["GET", "old"]).await, bulk("1"));
    assert_eq!(conn.call(&["GET", "new"]).await, bulk("1"));
    conn.finish().await;
}

/// `INFO` field `field` of the server `conn` is connected to.
async fn info_field(conn: &mut Client, field: &str) -> String {
    let Value::Bulk(info) = conn.call(&["INFO"]).await else {
        panic!("INFO is not a bulk string");
    };
    let prefix = format!("{field}:");
    let line = info.lines().find_map(|l| l.strip_prefix(&prefix));
    line.unwrap_or_else(|| panic!("{field} in INFO: {info}"))
        .to_owned()
}

/// A replica with an AOF whose link to a real leader breaks continues from
/// the leader's backlog and goes on with the same AOF, as in Redis, so
/// after a restart without the leader it has the writes from before and
/// after the break.
#[tokio::test]
async fn a_replica_that_continues_from_the_leaders_backlog_keeps_its_aof() {
    let dir = tempfile::tempdir().unwrap();
    let leader_port = start_server(None);
    let cut = Arc::new(Notify::new());
    // The first connection goes through; the reconnect waits for a permit.
    let gate = Arc::new(Semaphore::new(1));
    let proxy_port = proxy(leader_port, Arc::clone(&cut), Arc::clone(&gate)).await;
    let replicaof = format!("127.0.0.1 {proxy_port}");
    let (server, mut replica) = start_with(dir.path(), &["--replicaof", &replicaof]).await;
    let mut leader = Client::connect(leader_port).await;
    assert_eq!(leader.call(&["SET", "old", "1"]).await, ok());
    wait_for(&mut replica, "old", "1").await;

    cut.notify_waiters();
    // Down first, so the writes below come from the backlog.
    for attempt in 0.. {
        assert!(attempt < 250, "the replica never reported its link down");
        if info_field(&mut replica, "master_link_status").await == "down" {
            break;
        }
        time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(leader.call(&["SET", "new", "1"]).await, ok());
    assert_eq!(leader.call(&["DEL", "old"]).await, int(1));
    gate.add_permits(1);
    wait_for(&mut replica, "new", "1").await;
    assert_eq!(replica.call(&["GET", "old"]).await, Value::Null);
    // Continued: no second snapshot, and the AOF restarted once only, for
    // the first sync.
    assert_eq!(info_field(&mut leader, "rdb_saves").await, "1");
    assert_eq!(
        std::fs::read_to_string(dir.path().join("appendonlydir/appendonly.aof.manifest")).unwrap(),
        "file appendonly.aof.2.base.rdb seq 2 type b\n\
         file appendonly.aof.2.incr.aof seq 2 type i\n"
    );
    replica.finish().await;
    drop(server);

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["GET", "new"]).await, bulk("1"));
    assert_eq!(conn.call(&["GET", "old"]).await, Value::Null);
    conn.finish().await;
    leader.finish().await;
}

/// A transaction is logged inside `MULTI` and `EXEC`, so one that a crash
/// cut short before its `EXEC` reached the file is dropped on restart.
#[tokio::test]
async fn a_transaction_is_logged_inside_multi_and_exec() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["SET", "a", "1"]).await, ok());
    assert_eq!(conn.call(&["MULTI"]).await, ok());
    for command in [&["SET", "b", "1"][..], &["GET", "a"], &["RPUSH", "l", "x"]] {
        assert_eq!(conn.call(command).await, simple("QUEUED"));
    }
    assert_eq!(
        conn.call(&["EXEC"]).await,
        array(vec![ok(), bulk("1"), int(1)])
    );
    conn.finish().await;
    drop(server);

    let path = dir.path().join("appendonlydir/appendonly.aof.1.incr.aof");
    let block = [
        encode(&["MULTI"]),
        encode(&["SET", "b", "1"]),
        encode(&["RPUSH", "l", "x"]),
        encode(&["EXEC"]),
    ]
    .concat();
    let aof = std::fs::read(&path).unwrap();
    // The first write selects the database, as Redis' first does.
    let select = encode(&["SELECT", "0"]);
    assert_eq!(aof, [select, encode(&["SET", "a", "1"]), block].concat());

    // A crash just before `EXEC` was written.
    std::fs::write(&path, &aof[..aof.len() - encode(&["EXEC"]).len()]).unwrap();
    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["GET", "a"]).await, bulk("1"));
    assert_eq!(conn.call(&["TYPE", "b"]).await, simple("none"));
    assert_eq!(conn.call(&["TYPE", "l"]).await, simple("none"));
    conn.finish().await;
}

/// A replica applies and logs a wrapped transaction its leader sends
/// after a partial resync, and keeps it after a restart.
#[tokio::test]
async fn a_replica_applies_a_wrapped_transaction_after_a_partial_resync() {
    let dir = tempfile::tempdir().unwrap();
    let mut stream = b"+CONTINUE 0123\r\n".to_vec();
    stream.extend(encode(&["MULTI"]));
    stream.extend(encode(&["SET", "t1", "x"]));
    stream.extend(encode(&["RPUSH", "t2", "y"]));
    stream.extend(encode(&["EXEC"]));
    drop(resync_after_reconnect(dir.path(), &stream).await);

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["GET", "t1"]).await, bulk("x"));
    assert_eq!(
        conn.call(&["LRANGE", "t2", "0", "-1"]).await,
        array(vec![bulk("y")])
    );
    assert_eq!(conn.call(&["GET", "new"]).await, bulk("1"));
    conn.finish().await;
}

/// `--repl-timeout` sets the replication timeout, as Redis' `repl-timeout`
/// does, and `CONFIG GET` reads it back, alongside a ping period set too.
#[tokio::test]
async fn repl_timeout_is_configurable() {
    let dir = tempfile::tempdir().unwrap();
    let (_server, mut conn) = start_with(
        dir.path(),
        &["--repl-timeout", "5", "--repl-ping-replica-period", "3"],
    )
    .await;
    assert_eq!(
        conn.call(&["CONFIG", "GET", "repl-timeout"]).await,
        array(vec![bulk("repl-timeout"), bulk("5")])
    );
    assert_eq!(
        conn.call(&["CONFIG", "GET", "repl-ping-replica-period"])
            .await,
        array(vec![bulk("repl-ping-replica-period"), bulk("3")])
    );
    conn.finish().await;
}

/// Like Redis, the server refuses a `repl-timeout` outside 1 to `INT_MAX`.
#[test]
fn an_out_of_range_repl_timeout_is_refused() {
    for value in ["0", "-1", "2147483648", "abc"] {
        let child = Command::new(env!("CARGO_BIN_EXE_redis-rs"))
            .args(["--port", &binary::free_port().to_string()])
            .arg(format!("--repl-timeout={value}"))
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // A server that accepted the value would run on, so give up on it.
        let mut server = binary::Server::from(child);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = server.0.try_wait().unwrap() {
                break status;
            }
            assert!(std::time::Instant::now() < deadline, "{value} accepted");
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(!status.success(), "{value}");
        let mut stderr = String::new();
        let mut pipe = server.0.stderr.take().unwrap();
        std::io::Read::read_to_string(&mut pipe, &mut stderr).unwrap();
        assert!(stderr.contains("--repl-timeout"), "{value}: {stderr}");
    }
}

/// A leader started with `--repl-timeout` drops a replica that never
/// acknowledges after that timeout, not after Redis' default.
#[tokio::test]
async fn a_leader_drops_a_silent_replica_after_the_configured_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let (_server, mut replica) = start_with(dir.path(), &["--repl-timeout", "1"]).await;
    replica
        .send_many(&[
            &["REPLCONF", "listening-port", "1"],
            &["REPLCONF", "capa", "psync2"],
            &["PSYNC", "?", "-1"],
        ])
        .await;
    replica.read_until(b"FULLRESYNC").await;
    let start = std::time::Instant::now();
    // Fails if the connection stays open for 10 seconds.
    let _ = replica.read_to_close().await;
    // Closed by the timeout, not at once.
    assert!(start.elapsed() >= Duration::from_millis(500));
}

/// A replica logs a transaction from its leader as the leader logs one: the
/// writes it applied inside `MULTI` and `EXEC` when there are several, a
/// single write alone, and nothing of a block whose link dropped before
/// its `EXEC`, which it never applied.
#[tokio::test]
async fn a_replica_logs_its_leaders_transactions_wrapped() {
    let dir = tempfile::tempdir().unwrap();
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replicaof = format!("127.0.0.1 {}", leader.local_addr().unwrap().port());
    let (server, mut replica) = start_with(dir.path(), &["--replicaof", &replicaof]).await;
    let mut conn = accept_replica(&leader).await;
    let mut stream = b"+OK\r\n+OK\r\n+FULLRESYNC 0123 0\r\n".to_vec();
    stream.extend(format!("${}\r\n", RDB.len()).as_bytes());
    stream.extend(RDB);
    conn.raw_write(&stream).await;
    let blocks: &[&[&str]] = &[
        &["MULTI"],
        &["SET", "t1", "x"],
        &["GET", "t1"],
        // Logged in its database, after a `SELECT` inside the block.
        &["SELECT", "1"],
        &["SET", "other", "1"],
        &["SELECT", "0"],
        &["RPUSH", "t2", "y"],
        &["EXEC"],
        &["MULTI"],
        &["SET", "one", "1"],
        &["GET", "t1"],
        &["EXEC"],
        // One write, so logged alone, after its `SELECT`.
        &["MULTI"],
        &["GET", "t1"],
        &["SELECT", "1"],
        &["SET", "other", "2"],
        &["SELECT", "0"],
        &["EXEC"],
        // Discarded at `EXEC`, so nothing logged.
        &["MULTI"],
        &["SET", "bad", "1"],
        &["NOSUCHCOMMAND"],
        &["EXEC"],
        &["MULTI"],
        &["SET", "bad", "1"],
        &["EXEC", "extra"],
    ];
    conn.send_many(blocks).await;
    let applied: usize = blocks.iter().map(|parts| encode(parts).len()).sum();
    // The link drops inside this one. The `WATCH`, refused inside a block
    // without failing it, shows on a monitor that the replica read it.
    // The offset it acknowledges each second stops before the block,
    // after a write that makes it one no earlier ACK carries.
    let mut monitor = Client::connect(replica.peer_port()).await;
    assert_eq!(monitor.call(&["MONITOR"]).await, ok());
    conn.send_many(&[
        &["SET", "marker", "1"],
        &["MULTI"],
        &["SET", "cut", "1"],
        &["WATCH", "cut"],
    ])
    .await;
    monitor.read_until(b"\"WATCH\" \"cut\"").await;
    let open = applied + encode(&["SET", "marker", "1"]).len();
    conn.read_until(&ack(&open.to_string())).await;
    assert_eq!(replica.call(&["GET", "one"]).await, bulk("1"));
    assert_eq!(replica.call(&["TYPE", "cut"]).await, simple("none"));
    // The AOF restart of the full resync runs while the stream is applied:
    // until it ends, the manifest still names the old files.
    let mut restarted = false;
    for _ in 0..250 {
        let Value::Bulk(info) = replica.call(&["INFO"]).await else {
            panic!("INFO is not a bulk string");
        };
        restarted = info.contains("aof_rewrite_in_progress:0");
        if restarted {
            break;
        }
        time::sleep(Duration::from_millis(20)).await;
    }
    assert!(restarted, "the AOF restart never ended");
    replica.finish().await;
    drop(conn);
    drop(server);

    let aof = std::fs::read(dir.path().join("appendonlydir/appendonly.aof.2.incr.aof")).unwrap();
    // As Redis' `MULTI` selects no database, the first `SELECT` goes
    // inside the block.
    let expected = [
        encode(&["MULTI"]),
        encode(&["SELECT", "0"]),
        encode(&["SET", "t1", "x"]),
        encode(&["SELECT", "1"]),
        encode(&["SET", "other", "1"]),
        encode(&["SELECT", "0"]),
        encode(&["RPUSH", "t2", "y"]),
        encode(&["EXEC"]),
        encode(&["SET", "one", "1"]),
        encode(&["SELECT", "1"]),
        encode(&["SET", "other", "2"]),
        encode(&["SELECT", "0"]),
        encode(&["SET", "marker", "1"]),
    ]
    .concat();
    assert_eq!(
        String::from_utf8_lossy(&aof),
        String::from_utf8_lossy(&expected)
    );

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(conn.call(&["GET", "t1"]).await, bulk("x"));
    assert_eq!(
        conn.call(&["LRANGE", "t2", "0", "-1"]).await,
        array(vec![bulk("y")])
    );
    assert_eq!(conn.call(&["GET", "one"]).await, bulk("1"));
    assert_eq!(conn.call(&["GET", "marker"]).await, bulk("1"));
    for key in ["other", "cut", "bad"] {
        assert_eq!(conn.call(&["TYPE", key]).await, simple("none"), "{key}");
    }
    conn.finish().await;
}

#[tokio::test]
async fn a_restart_loads_what_shutdown_saved_to_the_default_path() {
    let dir = tempfile::tempdir().unwrap();
    let (mut server, mut conn) = start_with_defaults(dir.path()).await;
    assert_eq!(conn.call(&["SET", "k", "v"]).await, ok());
    conn.send(&["SHUTDOWN", "SAVE"]).await;
    let (read, _) = conn.read_to_close().await;
    assert_eq!(String::from_utf8_lossy(&read), "");
    assert!(server.0.wait().unwrap().success());
    assert!(dir.path().join("dump.rdb").exists());

    let (_server, mut conn) = start_with_defaults(dir.path()).await;
    assert_eq!(conn.call(&["GET", "k"]).await, bulk("v"));
    conn.finish().await;
}

/// Send `signal`, such as `-TERM`, to the server.
fn signal(server: &binary::Server, signal: &str) {
    let status = Command::new("kill")
        .args([signal, &server.0.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
}

/// Wait for the server to exit, and return its status.
fn wait_for_exit(server: &mut binary::Server) -> std::process::ExitStatus {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = server.0.try_wait().unwrap() {
            return status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the server still runs"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// By default, SIGTERM and SIGINT shut the server down as a SHUTDOWN
/// without options does, as in Redis: saving with the default rules, but not without
/// rules.
#[tokio::test]
async fn a_signal_shuts_down_as_shutdown_does() {
    for (name, args, saves) in [
        ("-TERM", &[][..], true),
        ("-INT", &[][..], true),
        ("-TERM", &["--save", ""][..], false),
        ("-INT", &["--save", ""][..], false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (mut server, mut conn) = binary::start_without_aof(dir.path(), args).await;
        assert_eq!(conn.call(&["SET", "k", "v"]).await, ok());
        signal(&server, name);
        let (read, _) = conn.read_to_close().await;
        assert_eq!(String::from_utf8_lossy(&read), "", "{name} {args:?}");
        assert!(wait_for_exit(&mut server).success(), "{name} {args:?}");
        assert_eq!(
            dir.path().join("dump.rdb").exists(),
            saves,
            "{name} {args:?}"
        );
    }
}

/// Each signal shuts down with the flags `shutdown-on-sigterm` or
/// `shutdown-on-sigint` give it, as in Redis, and only that signal does.
#[tokio::test]
async fn a_signal_shuts_down_with_the_flags_set_for_it() {
    let no_rules = ["--save", ""];
    for (name, flags, rules, saves) in [
        (
            "-TERM",
            &["--shutdown-on-sigterm", "nosave"][..],
            &[][..],
            false,
        ),
        (
            "-INT",
            &["--shutdown-on-sigint", "save"][..],
            &no_rules[..],
            true,
        ),
        (
            "-TERM",
            &["--shutdown-on-sigint", "nosave"][..],
            &[][..],
            true,
        ),
        (
            "-INT",
            &["--shutdown-on-sigterm", "save"][..],
            &no_rules[..],
            false,
        ),
        (
            "-TERM",
            &["--shutdown-on-sigterm", "save now"][..],
            &no_rules[..],
            true,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let args = [flags, rules].concat();
        let (mut server, mut conn) = binary::start_without_aof(dir.path(), &args).await;
        assert_eq!(conn.call(&["SET", "k", "v"]).await, ok());
        signal(&server, name);
        let (read, _) = conn.read_to_close().await;
        assert_eq!(String::from_utf8_lossy(&read), "", "{name} {args:?}");
        assert!(wait_for_exit(&mut server).success(), "{name} {args:?}");
        assert_eq!(
            dir.path().join("dump.rdb").exists(),
            saves,
            "{name} {args:?}"
        );
    }
}

/// `CONFIG SET` changes the flags of the next signal's shutdown.
#[tokio::test]
async fn config_set_changes_the_flags_a_signal_shuts_down_with() {
    let dir = tempfile::tempdir().unwrap();
    let (mut server, mut conn) = binary::start_without_aof(dir.path(), &["--save", ""]).await;
    assert_eq!(conn.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(
        conn.call(&["CONFIG", "SET", "shutdown-on-sigterm", "save"])
            .await,
        ok()
    );
    signal(&server, "-TERM");
    let (read, _) = conn.read_to_close().await;
    assert_eq!(String::from_utf8_lossy(&read), "");
    assert!(wait_for_exit(&mut server).success());
    assert!(dir.path().join("dump.rdb").exists());
}

/// With `force`, a signal's shutdown exits even though it cannot save, as
/// `SHUTDOWN FORCE` does.
#[tokio::test]
async fn a_forced_signal_shutdown_exits_though_the_save_fails() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    let (mut server, mut conn) =
        binary::start_without_aof(&data, &["--shutdown-on-sigint", "force"]).await;
    assert_eq!(conn.call(&["SET", "k", "v"]).await, ok());
    std::fs::remove_dir(&data).unwrap();
    signal(&server, "-INT");
    let (read, _) = conn.read_to_close().await;
    assert_eq!(String::from_utf8_lossy(&read), "");
    assert!(wait_for_exit(&mut server).success());
}

/// With `now`, a signal's shutdown does not wait for a lagging replica,
/// as `SHUTDOWN NOW` does not.
#[tokio::test]
async fn a_signal_shutdown_set_to_now_does_not_wait_for_replicas() {
    let dir = tempfile::tempdir().unwrap();
    let (mut server, mut conn) = binary::start_without_aof(
        dir.path(),
        &["--shutdown-on-sigterm", "now", "--shutdown-timeout", "60"],
    )
    .await;
    let port = conn.peer_port();
    // A replica that never acknowledges what it is sent.
    let mut replica = Client::connect(port).await;
    replica
        .send_many(&[
            &["PING"],
            &["REPLCONF", "listening-port", "7777"],
            &["REPLCONF", "capa", "psync2"],
            &["PSYNC", "?", "-1"],
        ])
        .await;
    replica.read_until(b"FULLRESYNC").await;
    assert_eq!(conn.call(&["SET", "k", "v"]).await, ok());
    signal(&server, "-TERM");
    // `wait_for_exit` gives up long before the 60 seconds a wait would take.
    assert!(wait_for_exit(&mut server).success());
    assert!(dir.path().join("dump.rdb").exists());
}

/// A shutdown a signal asked for that cannot save leaves the server
/// running, as in Redis, and another signal tries again.
#[tokio::test]
async fn a_signal_whose_shutdown_fails_leaves_the_server_running() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    let (mut server, mut conn) = binary::start_without_aof(&data, &[]).await;
    assert_eq!(conn.call(&["SET", "k", "v"]).await, ok());
    std::fs::remove_dir(&data).unwrap();
    for name in ["-TERM", "-INT"] {
        signal(&server, name);
        time::sleep(Duration::from_millis(300)).await;
        assert!(server.0.try_wait().unwrap().is_none(), "{name}");
        assert_eq!(conn.call(&["GET", "k"]).await, bulk("v"));
    }
    std::fs::create_dir(&data).unwrap();
    signal(&server, "-TERM");
    assert!(wait_for_exit(&mut server).success());
    assert!(data.join("dump.rdb").exists());
}

/// A second SIGINT while a signal's shutdown waits for a lagging replica
/// exits at once, with an error and without saving, as in Redis.
#[tokio::test]
async fn a_second_sigint_exits_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let (mut server, mut conn) = binary::start_without_aof(dir.path(), &[]).await;
    let port = conn.peer_port();
    // A replica that never acknowledges what it is sent.
    let mut replica = Client::connect(port).await;
    replica
        .send_many(&[
            &["PING"],
            &["REPLCONF", "listening-port", "7777"],
            &["REPLCONF", "capa", "psync2"],
            &["PSYNC", "?", "-1"],
        ])
        .await;
    replica.read_until(b"FULLRESYNC").await;
    assert_eq!(conn.call(&["SET", "k", "v"]).await, ok());
    signal(&server, "-INT");
    // It waits for the replica, for up to `shutdown-timeout`, with writes
    // paused, which shows the first SIGINT was handled before the second
    // is sent. A write that is slow to answer is only taken as paused once
    // a read, which is not paused, has been answered after it.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        assert!(std::time::Instant::now() < deadline, "writes never paused");
        let mut probe = Client::connect(port).await;
        let write = probe.call(&["SET", "p", "1"]);
        tokio::pin!(write);
        if time::timeout(Duration::from_millis(200), &mut write)
            .await
            .is_ok()
        {
            time::sleep(Duration::from_millis(20)).await;
            continue;
        }
        let mut reader = Client::connect(port).await;
        let read = time::timeout(Duration::from_secs(5), reader.call(&["GET", "k"]));
        assert_eq!(read.await.expect("reads are not paused"), bulk("v"));
        if time::timeout(Duration::from_millis(50), &mut write)
            .await
            .is_err()
        {
            break;
        }
    }
    assert!(server.0.try_wait().unwrap().is_none());
    signal(&server, "-INT");
    assert_eq!(wait_for_exit(&mut server).code(), Some(1));
    assert!(!dir.path().join("dump.rdb").exists());
}
