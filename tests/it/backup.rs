//! `BACKUP`, as Redis 8.12 pins a base, an incr file and a manifest of
//! the multi-part AOF in `backupdirname`.

use crate::common;

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{bulk, Client, Value};
use redis_rs::{AofWriter, AppendFsync, ProtectedAction};
use tokio::time::sleep;

const STARTED: &[u8] = b"+Background append only file rewriting started\r\n";
const SCHEDULED: &[u8] = b"+Background append only file rewriting scheduled\r\n";
const OK: &[u8] = b"+OK\r\n";

/// Start a leader in `dir`, with an AOF in `dir`/`appendonlydir` whose
/// rewrites each wait until `hold`, if given, is free, and `DEBUG`
/// enabled.
fn start(dir: &Path, hold: Option<Arc<Mutex<()>>>) -> u16 {
    start_with(dir, None, hold, |_| {})
}

/// [`start`], a replica of the server on `leader` if given, with `setup`
/// changing the config last.
fn start_with(
    dir: &Path,
    leader: Option<u16>,
    hold: Option<Arc<Mutex<()>>>,
    setup: impl FnOnce(&mut redis_rs::Config) + Send + 'static,
) -> u16 {
    let dir = dir.to_owned();
    common::start_server_with(leader, move |config| {
        let (aof, _) = AofWriter::setup(
            &dir,
            "appendonlydir",
            "appendonly.aof",
            AppendFsync::EverySec,
        )
        .unwrap();
        let aof = match hold {
            Some(hold) => aof.with_restart_held(hold),
            None => aof,
        };
        config.aof.set(Some(Rc::new(aof)));
        config.dir = dir;
        config.enable_debug_command = ProtectedAction::Yes;
        setup(config);
    })
}

/// Send `parts` and check the reply is exactly `expected`.
async fn expect(conn: &mut Client, parts: &[&str], expected: &[u8]) {
    conn.send(parts).await;
    conn.expect_raw(expected).await;
}

/// `BACKUP STATUS`, as its state, error, start time and end time.
async fn status(conn: &mut Client) -> (String, String, i64, i64) {
    match conn.call(&["BACKUP", "STATUS"]).await {
        Value::Array(fields) => match &fields[..] {
            [Value::Bulk(k1), Value::Bulk(state), Value::Bulk(k2), Value::Bulk(error), Value::Bulk(k3), Value::Integer(start), Value::Bulk(k4), Value::Integer(end)]
                if (k1.as_str(), k2.as_str(), k3.as_str(), k4.as_str())
                    == ("state", "error", "start_time", "end_time") =>
            {
                (state.clone(), error.clone(), *start, *end)
            }
            _ => panic!("BACKUP STATUS replied {fields:?}"),
        },
        other => panic!("BACKUP STATUS replied {other:?}"),
    }
}

/// Poll `BACKUP STATUS` until the state is `state`.
async fn wait_for_state(conn: &mut Client, state: &str) {
    for _ in 0..500 {
        if status(conn).await.0 == state {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("the backup never became {state}");
}

/// The `BACKUP STATUS` reply of a backup with `state` and `error`, and no
/// start or end time, as Redis gives it.
fn status_bytes(state: &str, error: &str) -> Vec<u8> {
    format!(
        "*8\r\n$5\r\nstate\r\n${}\r\n{state}\r\n$5\r\nerror\r\n${}\r\n{error}\r\n\
         $10\r\nstart_time\r\n:0\r\n$8\r\nend_time\r\n:0\r\n",
        state.len(),
        error.len()
    )
    .into_bytes()
}

/// The `BACKUP LIST` reply naming `names` in the backup directory of `dir`.
fn list_bytes(dir: &Path, names: &[&str]) -> Vec<u8> {
    let mut reply = format!("*{}\r\n", names.len());
    for name in names {
        let path = dir.join("backupdir").join(name);
        let path = path.to_str().unwrap();
        let _ = write!(reply, "${}\r\n{path}\r\n", path.len());
    }
    reply.into_bytes()
}

/// The names of the files in `dir`, sorted.
fn files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// Start a backup and wait until its base is pinned.
async fn start_backup(conn: &mut Client) {
    expect(conn, &["BACKUP", "START"], OK).await;
    wait_for_state(conn, "incrementing").await;
}

/// The value of `field` in `INFO`.
async fn info_field(conn: &mut Client, field: &str) -> String {
    let Value::Bulk(info) = conn.call(&["INFO"]).await else {
        panic!("INFO is not a bulk string");
    };
    let prefix = format!("{field}:");
    let line = info.lines().find_map(|l| l.strip_prefix(&prefix));
    line.unwrap_or_else(|| panic!("{field} in INFO: {info}"))
        .to_owned()
}

#[tokio::test]
async fn help_and_an_idle_backup_reply_as_redis_does() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start(dir.path(), None)).await;
    expect(
        &mut conn,
        &["BACKUP", "HELP"],
        b"*17\r\n+BACKUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:\r\n\
          +START\r\n+    Start a new backup into the configured 'backupdirname'.\r\n\
          +SEAL\r\n+    Freeze the current backup (BASE + INCR + manifest).\r\n\
          +ABORT\r\n+    Cancel a backup that has not been sealed yet.\r\n\
          +CLEANUP\r\n+    Remove a sealed backup's files and return to idle.\r\n\
          +STATUS\r\n+    Report the current backup state.\r\n\
          +LIST\r\n+    List the immutable files pinned so far.\r\n\
          +HELP\r\n+    Return this help.\r\n+HELP\r\n+    Print this help.\r\n",
    )
    .await;
    expect(&mut conn, &["backup", "status"], &status_bytes("idle", "")).await;
    expect(&mut conn, &["BACKUP", "LIST"], b"*0\r\n").await;
    expect(
        &mut conn,
        &["BACKUP", "SEAL"],
        b"-ERR No backup ready to seal (must be in the incrementing state)\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["BACKUP", "ABORT"],
        b"-ERR No backup in progress\r\n",
    )
    .await;
    expect(&mut conn, &["BACKUP", "CLEANUP"], OK).await;
    expect(
        &mut conn,
        &["BACKUP", "FOO"],
        b"-ERR unknown subcommand 'FOO'. Try BACKUP HELP.\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["BACKUP"],
        b"-ERR wrong number of arguments for 'backup' command\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["BACKUP", "START", "x"],
        b"-ERR wrong number of arguments for 'backup|start' command\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["CONFIG", "GET", "backupdirname"],
        b"*2\r\n$13\r\nbackupdirname\r\n$9\r\nbackupdir\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["CONFIG", "SET", "backupdirname", "x"],
        b"-ERR CONFIG SET failed (possibly related to argument 'backupdirname') - \
          can't set immutable config\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["CONFIG", "GET", "backup-sealed-ttl"],
        b"*2\r\n$17\r\nbackup-sealed-ttl\r\n$1\r\n0\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["CONFIG", "SET", "backup-sealed-ttl", "-1"],
        b"-ERR CONFIG SET failed (possibly related to argument 'backup-sealed-ttl') - \
          argument must be between 0 and 9223372036854775807 inclusive\r\n",
    )
    .await;
    assert_eq!(info_field(&mut conn, "backup_in_progress").await, "0");
}

#[tokio::test]
async fn a_sealed_backup_pins_the_base_incr_and_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start(dir.path(), None)).await;
    expect(&mut conn, &["SET", "a", "1"], OK).await;

    start_backup(&mut conn).await;
    assert_eq!(info_field(&mut conn, "backup_in_progress").await, "1");
    let (_, error, start_time, end_time) = status(&mut conn).await;
    assert_eq!((error.as_str(), end_time), ("", 0));
    assert!(start_time > 0);
    expect(
        &mut conn,
        &["BACKUP", "LIST"],
        &list_bytes(dir.path(), &["appendonly.aof.2.base.rdb"]),
    )
    .await;
    expect(
        &mut conn,
        &["BACKUP", "START"],
        b"-ERR A backup is already in progress, ABORT it first\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["BACKUP", "CLEANUP"],
        b"-ERR Backup is in progress\r\n",
    )
    .await;
    // Other rewrites wait until the backup ends.
    expect(&mut conn, &["BGREWRITEAOF"], SCHEDULED).await;
    expect(&mut conn, &["SET", "b", "2"], OK).await;

    expect(&mut conn, &["BACKUP", "SEAL"], OK).await;
    let (state, error, sealed_start, end_time) = status(&mut conn).await;
    assert_eq!((state.as_str(), error.as_str()), ("sealed", ""));
    assert_eq!(sealed_start, start_time);
    assert!(end_time >= start_time);
    expect(
        &mut conn,
        &["BACKUP", "LIST"],
        &list_bytes(
            dir.path(),
            &[
                "appendonly.aof.2.base.rdb",
                "appendonly.aof.2.incr.aof",
                "appendonly.aof.manifest",
            ],
        ),
    )
    .await;
    let backup = dir.path().join("backupdir");
    assert_eq!(
        fs::read_to_string(backup.join("appendonly.aof.manifest")).unwrap(),
        "file appendonly.aof.2.base.rdb seq 2 type b\n\
         file appendonly.aof.2.incr.aof seq 2 type i\n"
    );
    assert_eq!(
        fs::read(backup.join("appendonly.aof.2.incr.aof")).unwrap(),
        b"*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n"
    );
    expect(
        &mut conn,
        &["BACKUP", "START"],
        b"-ERR A sealed backup exists, CLEANUP it first\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["BACKUP", "ABORT"],
        b"-ERR No backup in progress\r\n",
    )
    .await;
    assert_eq!(info_field(&mut conn, "backup_in_progress").await, "0");

    // The rewrite put off runs once the backup is sealed, and leaves the
    // backup's files, which are links of their own.
    for _ in 0..500 {
        if info_field(&mut conn, "aof_rewrites").await == "2"
            && info_field(&mut conn, "aof_rewrite_in_progress").await == "0"
        {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(info_field(&mut conn, "aof_rewrites").await, "2");
    assert!(!dir
        .path()
        .join("appendonlydir/appendonly.aof.2.base.rdb")
        .exists());
    assert_eq!(
        files(&backup),
        [
            "appendonly.aof.2.base.rdb",
            "appendonly.aof.2.incr.aof",
            "appendonly.aof.manifest"
        ]
    );

    expect(&mut conn, &["BACKUP", "CLEANUP"], OK).await;
    expect(&mut conn, &["BACKUP", "STATUS"], &status_bytes("idle", "")).await;
    expect(&mut conn, &["BACKUP", "LIST"], b"*0\r\n").await;
    assert_eq!(files(&backup), Vec::<String>::new());
}

#[tokio::test]
// The lock is what holds up the rewrite, on another thread.
#[allow(clippy::await_holding_lock)]
async fn start_during_a_rewrite_takes_its_base() {
    let dir = tempfile::tempdir().unwrap();
    let hold = Arc::new(Mutex::new(()));
    let rewrite_held = hold.lock().unwrap();
    let mut conn = Client::connect(start(dir.path(), Some(Arc::clone(&hold)))).await;
    expect(&mut conn, &["SET", "a", "1"], OK).await;

    expect(&mut conn, &["BGREWRITEAOF"], STARTED).await;
    expect(&mut conn, &["BACKUP", "START"], OK).await;
    let (state, _, start_time, _) = status(&mut conn).await;
    assert_eq!(state, "snapshotting");
    assert!(start_time > 0);
    // As Redis: put off, rather than refused as already in progress.
    expect(&mut conn, &["BGREWRITEAOF"], SCHEDULED).await;
    expect(
        &mut conn,
        &["BACKUP", "SEAL"],
        b"-ERR No backup ready to seal (must be in the incrementing state)\r\n",
    )
    .await;
    expect(&mut conn, &["BACKUP", "LIST"], b"*0\r\n").await;
    expect(&mut conn, &["SET", "during", "1"], OK).await;

    drop(rewrite_held);
    wait_for_state(&mut conn, "incrementing").await;
    // One rewrite, the one the backup took over.
    assert_eq!(info_field(&mut conn, "aof_rewrites").await, "1");
    assert_eq!(info_field(&mut conn, "aof_rewrite_scheduled").await, "1");
    expect(&mut conn, &["BACKUP", "SEAL"], OK).await;
    let backup = dir.path().join("backupdir");
    // The write made while the rewrite ran follows its base.
    assert_eq!(
        fs::read(backup.join("appendonly.aof.2.incr.aof")).unwrap(),
        b"*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n*3\r\n$3\r\nSET\r\n$6\r\nduring\r\n$1\r\n1\r\n"
    );
}

#[tokio::test]
async fn abort_fails_the_backup_and_removes_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start(dir.path(), None)).await;
    start_backup(&mut conn).await;
    expect(&mut conn, &["BACKUP", "ABORT"], OK).await;
    let (state, error, start_time, end_time) = status(&mut conn).await;
    assert_eq!(
        (state.as_str(), error.as_str(), end_time),
        ("failed", "aborted by user", 0)
    );
    assert!(start_time > 0);
    expect(&mut conn, &["BACKUP", "LIST"], b"*0\r\n").await;
    expect(
        &mut conn,
        &["BACKUP", "ABORT"],
        b"-ERR No backup in progress\r\n",
    )
    .await;
    assert_eq!(files(&dir.path().join("backupdir")), Vec::<String>::new());

    // A failed backup does not keep another from starting.
    start_backup(&mut conn).await;
    let (_, error, ..) = status(&mut conn).await;
    assert_eq!(error, "");
    expect(&mut conn, &["DEBUG", "RELOAD"], OK).await;
    let (state, error, ..) = status(&mut conn).await;
    assert_eq!(
        (state.as_str(), error.as_str()),
        ("failed", "debug reload executed")
    );
    // So does a load of the AOF, even one refused.
    start_backup(&mut conn).await;
    conn.send(&["DEBUG", "LOADAOF"]).await;
    conn.reply().await;
    let (state, error, ..) = status(&mut conn).await;
    assert_eq!(
        (state.as_str(), error.as_str()),
        ("failed", "debug loadaof executed")
    );
    expect(&mut conn, &["BACKUP", "CLEANUP"], OK).await;
    expect(&mut conn, &["BACKUP", "STATUS"], &status_bytes("idle", "")).await;
}

/// As Redis stops the AOF of a replica to load a full resync, which
/// breaks the incr file the backup follows.
#[tokio::test]
async fn a_full_resync_fails_a_replica_backup() {
    let first = common::start_server(None);
    let second = common::start_server(None);
    let dir = tempfile::tempdir().unwrap();
    let mut replica = Client::connect(start_with(dir.path(), Some(first), None, |_| {})).await;
    for _ in 0..500 {
        if info_field(&mut replica, "master_link_status").await == "up" {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        info_field(&mut replica, "master_link_status").await,
        "up",
        "the replica never synced"
    );
    start_backup(&mut replica).await;
    // Another leader's stream cannot continue the first's.
    let port = second.to_string();
    expect(&mut replica, &["REPLICAOF", "127.0.0.1", &port], OK).await;
    wait_for_state(&mut replica, "failed").await;
    let (_, error, ..) = status(&mut replica).await;
    assert_eq!(error, "appendonly is stopped");
    assert_eq!(files(&dir.path().join("backupdir")), Vec::<String>::new());
}

/// Automatic rewrites wait while a backup is open, as Redis' `serverCron`
/// holds them off, and run once it is sealed.
#[tokio::test]
async fn automatic_rewrites_wait_for_the_backup() {
    let dir = tempfile::tempdir().unwrap();
    let port = start_with(dir.path(), None, None, |config| {
        config.live.set_auto_aof_rewrite_min_size(0);
    });
    let mut conn = Client::connect(port).await;
    start_backup(&mut conn).await;
    for i in 0..20 {
        expect(&mut conn, &["SET", &format!("k{i}"), &"x".repeat(100)], OK).await;
    }
    // Long enough for several cron runs.
    sleep(Duration::from_millis(500)).await;
    assert_eq!(info_field(&mut conn, "aof_rewrites").await, "1");
    expect(&mut conn, &["BACKUP", "SEAL"], OK).await;
    for _ in 0..500 {
        if info_field(&mut conn, "aof_rewrites").await == "2" {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("no automatic rewrite after the seal");
}

#[tokio::test]
async fn start_in_a_transaction_waits_for_it_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start(dir.path(), None)).await;
    expect(&mut conn, &["MULTI"], OK).await;
    expect(&mut conn, &["BACKUP", "START"], b"+QUEUED\r\n").await;
    expect(&mut conn, &["BACKUP", "STATUS"], b"+QUEUED\r\n").await;
    let mut reply = b"*2\r\n+OK\r\n".to_vec();
    reply.extend(status_bytes("pending", ""));
    expect(&mut conn, &["EXEC"], &reply).await;
    wait_for_state(&mut conn, "incrementing").await;
}

#[tokio::test]
async fn start_refuses_a_backup_directory_that_is_not_empty() {
    let dir = tempfile::tempdir().unwrap();
    let backup = dir.path().join("backupdir");
    let mut conn = Client::connect(start(dir.path(), None)).await;
    fs::write(&backup, "").unwrap();
    expect(
        &mut conn,
        &["BACKUP", "START"],
        b"-ERR Can't create backup directory backupdir: Not a directory\r\n",
    )
    .await;
    fs::remove_file(&backup).unwrap();
    fs::create_dir_all(backup.join("sub")).unwrap();
    fs::write(backup.join("junk"), "").unwrap();
    expect(
        &mut conn,
        &["BACKUP", "START"],
        b"-ERR Backup directory backupdir is not empty, CLEANUP it first\r\n",
    )
    .await;
    expect(&mut conn, &["BACKUP", "STATUS"], &status_bytes("idle", "")).await;
    // As Redis, `CLEANUP` removes files but leaves directories.
    expect(&mut conn, &["BACKUP", "CLEANUP"], OK).await;
    assert_eq!(files(&backup), ["sub"]);
}

/// Start a leader in `dir` with the AOF off.
fn start_without_aof(dir: &Path) -> u16 {
    let dir = dir.to_owned();
    common::start_server_with_config(move |config| config.dir = dir)
}

/// The value of `field` in `INFO`, if it is there.
async fn maybe_info_field(conn: &mut Client, field: &str) -> Option<String> {
    let Value::Bulk(info) = conn.call(&["INFO"]).await else {
        panic!("INFO is not a bulk string");
    };
    let prefix = format!("{field}:");
    info.lines()
        .find_map(|l| l.strip_prefix(&prefix))
        .map(str::to_owned)
}

/// A server started from the AOF files of `from`, copied into a fresh
/// `appendonlydir` in `to`.
async fn restore_from(from: &Path, to: &Path) -> Client {
    let aof_dir = to.join("appendonlydir");
    fs::create_dir(&aof_dir).unwrap();
    for name in files(from) {
        fs::copy(from.join(&name), aof_dir.join(&name)).unwrap();
    }
    Client::connect(common::start_server_from_aof(PathBuf::from(to))).await
}

/// With `appendonly no`, a backup turns the AOF on for itself, as Redis
/// does: `INFO` counts the AOF as on, though `CONFIG GET` still says no and
/// the AOF's size stays out of `INFO`. Sealed, the backup turns it off
/// again and, as the AOF directory was empty, removes the files it wrote
/// there, leaving the directory.
#[tokio::test]
async fn a_backup_without_the_aof_turns_it_on_until_sealed() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start_without_aof(dir.path())).await;
    expect(&mut conn, &["SET", "before", "1"], OK).await;
    start_backup(&mut conn).await;
    assert_eq!(info_field(&mut conn, "aof_enabled").await, "1");
    assert_eq!(maybe_info_field(&mut conn, "aof_current_size").await, None);
    expect(
        &mut conn,
        &["CONFIG", "GET", "appendonly"],
        b"*2\r\n$10\r\nappendonly\r\n$2\r\nno\r\n",
    )
    .await;
    // The setting is already no, so this changes nothing.
    expect(&mut conn, &["CONFIG", "SET", "appendonly", "no"], OK).await;
    assert_eq!(status(&mut conn).await.0, "incrementing");
    expect(&mut conn, &["SET", "during", "2"], OK).await;

    expect(&mut conn, &["BACKUP", "SEAL"], OK).await;
    assert_eq!(status(&mut conn).await.0, "sealed");
    assert_eq!(info_field(&mut conn, "aof_enabled").await, "0");
    expect(&mut conn, &["SET", "after", "3"], OK).await;
    let backup = dir.path().join("backupdir");
    assert_eq!(
        files(&backup),
        [
            "appendonly.aof.1.base.rdb",
            "appendonly.aof.1.incr.aof",
            "appendonly.aof.manifest"
        ]
    );
    assert_eq!(
        files(&dir.path().join("appendonlydir")),
        Vec::<String>::new()
    );

    let restored = tempfile::tempdir().unwrap();
    let mut loaded = restore_from(&backup, restored.path()).await;
    assert_eq!(loaded.call(&["GET", "before"]).await, bulk("1"));
    assert_eq!(loaded.call(&["GET", "during"]).await, bulk("2"));
    assert_eq!(loaded.call(&["GET", "after"]).await, Value::Null);
}

/// Aborted, a backup that turned the AOF on turns it off and removes the
/// files it wrote to the AOF directory, as Redis does, but only if that
/// directory was empty before.
#[tokio::test]
async fn abort_turns_the_backups_aof_off() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start_without_aof(dir.path())).await;
    start_backup(&mut conn).await;
    expect(&mut conn, &["BACKUP", "ABORT"], OK).await;
    let (state, error, ..) = status(&mut conn).await;
    assert_eq!(
        (state.as_str(), error.as_str()),
        ("failed", "aborted by user")
    );
    assert_eq!(info_field(&mut conn, "aof_enabled").await, "0");
    let aof_dir = dir.path().join("appendonlydir");
    assert_eq!(files(&aof_dir), Vec::<String>::new());

    // Not empty now, so the files stay.
    fs::write(aof_dir.join("other"), b"").unwrap();
    expect(&mut conn, &["BACKUP", "CLEANUP"], OK).await;
    start_backup(&mut conn).await;
    expect(&mut conn, &["BACKUP", "ABORT"], OK).await;
    assert_eq!(info_field(&mut conn, "aof_enabled").await, "0");
    assert_eq!(
        files(&aof_dir),
        [
            "appendonly.aof.1.base.rdb",
            "appendonly.aof.1.incr.aof",
            "appendonly.aof.manifest",
            "other"
        ]
    );
}

/// `appendonly yes` during a backup that turned the AOF on keeps it on
/// once the backup is sealed, as the user's AOF.
#[tokio::test]
async fn appendonly_yes_keeps_the_backups_aof() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start_without_aof(dir.path())).await;
    start_backup(&mut conn).await;
    expect(&mut conn, &["CONFIG", "SET", "appendonly", "yes"], OK).await;
    assert!(maybe_info_field(&mut conn, "aof_current_size")
        .await
        .is_some());
    expect(&mut conn, &["SET", "during", "2"], OK).await;
    expect(&mut conn, &["BACKUP", "SEAL"], OK).await;
    assert_eq!(info_field(&mut conn, "aof_enabled").await, "1");
    expect(&mut conn, &["SET", "after", "3"], OK).await;

    let restored = tempfile::tempdir().unwrap();
    let mut loaded = restore_from(&dir.path().join("appendonlydir"), restored.path()).await;
    assert_eq!(loaded.call(&["GET", "during"]).await, bulk("2"));
    assert_eq!(loaded.call(&["GET", "after"]).await, bulk("3"));
}

/// `appendonly no` fails a backup, as Redis' `stopAppendOnly` does.
#[tokio::test]
async fn appendonly_no_fails_the_backup() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start(dir.path(), None)).await;
    start_backup(&mut conn).await;
    expect(&mut conn, &["CONFIG", "SET", "appendonly", "no"], OK).await;
    let (state, error, ..) = status(&mut conn).await;
    assert_eq!(
        (state.as_str(), error.as_str()),
        ("failed", "appendonly is stopped")
    );
    assert_eq!(files(&dir.path().join("backupdir")), Vec::<String>::new());
}

/// A backup started while the rewrite of an AOF still off runs, cancelled
/// by `appendonly yes`, waits for it to end, then snapshots the AOF's
/// first rewrite, as Redis, which kills the old rewrite at once.
#[tokio::test]
async fn start_waits_for_a_rewrite_appendonly_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start_without_aof(dir.path())).await;
    expect(&mut conn, &["SET", "before", "1"], OK).await;
    // In one batch, so the cancelled rewrite still runs at `BACKUP START`.
    conn.send_many(&[
        &["BGREWRITEAOF"],
        &["CONFIG", "SET", "appendonly", "yes"],
        &["BACKUP", "START"],
    ])
    .await;
    conn.expect_raw([STARTED, OK, OK].concat()).await;
    wait_for_state(&mut conn, "incrementing").await;
    expect(&mut conn, &["SET", "during", "2"], OK).await;
    expect(&mut conn, &["BACKUP", "SEAL"], OK).await;
    assert_eq!(info_field(&mut conn, "aof_enabled").await, "1");

    let restored = tempfile::tempdir().unwrap();
    let mut loaded = restore_from(&dir.path().join("backupdir"), restored.path()).await;
    assert_eq!(loaded.call(&["GET", "before"]).await, bulk("1"));
    assert_eq!(loaded.call(&["GET", "during"]).await, bulk("2"));
}

/// A backup whose AOF cannot be turned on fails, as Redis words it.
#[tokio::test]
async fn start_fails_when_the_aof_cannot_be_turned_on() {
    let dir = tempfile::tempdir().unwrap();
    // A file where the AOF directory goes.
    fs::write(dir.path().join("appendonlydir"), b"").unwrap();
    let mut conn = Client::connect(start_without_aof(dir.path())).await;
    expect(
        &mut conn,
        &["BACKUP", "START"],
        b"-ERR Can't start the AOF rewrite for the backup\r\n",
    )
    .await;
    expect(
        &mut conn,
        &["BACKUP", "STATUS"],
        &status_bytes("failed", "failed to temporarily enable AOF for backup"),
    )
    .await;
    assert_eq!(info_field(&mut conn, "aof_enabled").await, "0");
}

#[tokio::test]
async fn a_sealed_backup_is_cleaned_up_after_its_ttl() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start(dir.path(), None)).await;
    expect(&mut conn, &["CONFIG", "SET", "backup-sealed-ttl", "2"], OK).await;
    start_backup(&mut conn).await;
    expect(&mut conn, &["BACKUP", "SEAL"], OK).await;
    // Kept a whole second at least, as times are in seconds.
    assert_eq!(status(&mut conn).await.0, "sealed");
    wait_for_state(&mut conn, "idle").await;
    expect(&mut conn, &["BACKUP", "STATUS"], &status_bytes("idle", "")).await;
    assert_eq!(files(&dir.path().join("backupdir")), Vec::<String>::new());
}

/// A server loads a sealed backup's files as its AOF, with every write
/// made up to the seal and none after.
#[tokio::test]
async fn a_sealed_backup_loads_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = Client::connect(start(dir.path(), None)).await;
    expect(&mut conn, &["SET", "before", "1"], OK).await;
    start_backup(&mut conn).await;
    expect(&mut conn, &["SELECT", "2"], OK).await;
    expect(&mut conn, &["SET", "during", "2"], OK).await;
    expect(&mut conn, &["BACKUP", "SEAL"], OK).await;
    expect(&mut conn, &["SET", "after", "3"], OK).await;

    let restored = tempfile::tempdir().unwrap();
    let aof_dir = restored.path().join("appendonlydir");
    fs::create_dir(&aof_dir).unwrap();
    for name in files(&dir.path().join("backupdir")) {
        fs::copy(
            dir.path().join("backupdir").join(&name),
            aof_dir.join(&name),
        )
        .unwrap();
    }
    let port = common::start_server_from_aof(PathBuf::from(restored.path()));
    let mut loaded = Client::connect(port).await;
    assert_eq!(loaded.call(&["GET", "before"]).await, bulk("1"));
    expect(&mut loaded, &["SELECT", "2"], OK).await;
    assert_eq!(loaded.call(&["GET", "during"]).await, bulk("2"));
    assert_eq!(loaded.call(&["GET", "after"]).await, Value::Null);
}
