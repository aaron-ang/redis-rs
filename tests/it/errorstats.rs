//! `INFO errorstats` and `total_error_replies`, checked against what Redis
//! 8.12 gives, with the `failed_calls` and `rejected_calls` of
//! `INFO commandstats` that Redis derives from the same counts.

use crate::common;

use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use common::{array, bulk, encode, err, int, ok, Client, Value};
use redis_rs::{AofWriter, AppendFsync, ProtectedAction};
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

/// The lines of `INFO errorstats`, its header first.
async fn errorstats(c: &mut Client) -> Vec<String> {
    info(c, &["errorstats"])
        .await
        .split("\r\n")
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect()
}

/// `INFO errorstats` as Redis gives it with these counts.
fn errors(counts: &[(&str, u64)]) -> Vec<String> {
    std::iter::once("# Errorstats".to_owned())
        .chain(
            counts
                .iter()
                .map(|(code, count)| format!("errorstat_{code}:count={count}")),
        )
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

/// The `cmdstat_` line of `name`, without its times, if it has one.
async fn commandstat(c: &mut Client, name: &str) -> Option<String> {
    let info = info(c, &["commandstats"]).await;
    let line = info
        .lines()
        .find_map(|line| line.strip_prefix(&format!("cmdstat_{name}:")))?;
    let fields: Vec<&str> = line.split(',').filter(|f| !f.starts_with("usec")).collect();
    Some(fields.join(","))
}

fn counts(calls: u64, rejected: u64, failed: u64) -> String {
    format!("calls={calls},rejected_calls={rejected},failed_calls={failed}")
}

/// Start a server and a client with its counts reset.
async fn reset_client() -> (u16, Client) {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["CONFIG", "RESETSTAT"]).await, ok());
    (port, c)
}

const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
const NOT_INTEGER: &str = "ERR value is not an integer or out of range";

#[tokio::test]
async fn errors_count_by_their_code() {
    let (_, mut c) = reset_client().await;
    assert_eq!(
        c.call(&["GET"]).await,
        err("ERR wrong number of arguments for 'get' command")
    );
    assert_eq!(
        c.call(&["NOSUCH"]).await,
        err("ERR unknown command 'NOSUCH'")
    );
    assert_eq!(
        c.call(&["CONFIG", "FOO"]).await,
        err("ERR unknown subcommand 'FOO'. Try CONFIG HELP.")
    );
    assert_eq!(c.call(&["SET", "a", "x"]).await, ok());
    assert_eq!(c.call(&["LPUSH", "a", "y"]).await, err(WRONGTYPE));
    assert_eq!(c.call(&["INCR", "a"]).await, err(NOT_INTEGER));
    assert_eq!(c.call(&["EXEC"]).await, err("ERR EXEC without MULTI"));
    assert_eq!(c.call(&["DISCARD"]).await, err("ERR DISCARD without MULTI"));
    assert_eq!(
        errorstats(&mut c).await,
        errors(&[("ERR", 6), ("WRONGTYPE", 1)])
    );
    assert_eq!(field(&mut c, "stats", "total_error_replies").await, "7");
    // After `unexpected_error_replies`, as in Redis.
    let stats = info(&mut c, &["stats"]).await;
    assert!(
        stats.contains("\r\nunexpected_error_replies:0\r\ntotal_error_replies:7\r\n"),
        "{stats}"
    );
    c.finish().await;
}

#[tokio::test]
async fn errorstats_is_a_default_section_after_commandstats() {
    let (_, mut c) = reset_client().await;
    for args in [&[][..], &["default"], &["all"], &["everything"]] {
        let info = info(&mut c, args).await;
        let at = |title: &str| info.find(&format!("# {title}\r\n"));
        let errorstats = at("Errorstats");
        assert!(errorstats.is_some(), "{args:?}");
        assert!(at("CPU") < errorstats, "{args:?}");
        assert!(errorstats < at("Keyspace"), "{args:?}");
        if let Some(commandstats) = at("Commandstats") {
            assert!(Some(commandstats) < errorstats, "{args:?}");
        }
    }
    c.finish().await;
}

#[tokio::test]
async fn errors_count_while_replies_are_off() {
    let (_, mut c) = reset_client().await;
    assert_eq!(c.call(&["SET", "a", "x"]).await, ok());
    c.send_many(&[&["CLIENT", "REPLY", "OFF"], &["LPUSH", "a", "y"], &["GET"]])
        .await;
    assert_eq!(c.call(&["CLIENT", "REPLY", "ON"]).await, ok());
    assert_eq!(
        errorstats(&mut c).await,
        errors(&[("ERR", 1), ("WRONGTYPE", 1)])
    );
    assert_eq!(field(&mut c, "stats", "total_error_replies").await, "2");
    c.finish().await;
}

#[tokio::test]
async fn each_error_of_a_transaction_counts() {
    let (_, mut c) = reset_client().await;
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(
        c.call(&["GET"]).await,
        err("ERR wrong number of arguments for 'get' command")
    );
    assert_eq!(
        c.call(&["EXEC"]).await,
        err("EXECABORT Transaction discarded because of previous errors.")
    );
    assert_eq!(c.call(&["SET", "a", "x"]).await, ok());
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(c.call(&["INCR", "a"]).await, Value::String("QUEUED".into()));
    assert_eq!(
        c.call(&["LPUSH", "a", "b"]).await,
        Value::String("QUEUED".into())
    );
    assert_eq!(
        c.call(&["EXEC"]).await,
        array(vec![err(NOT_INTEGER), err(WRONGTYPE)])
    );
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(
        c.call(&["MULTI"]).await,
        err("ERR MULTI calls can not be nested")
    );
    assert_eq!(
        c.call(&["WATCH", "x"]).await,
        err("ERR WATCH inside MULTI is not allowed")
    );
    assert_eq!(c.call(&["DISCARD"]).await, ok());
    assert_eq!(
        errorstats(&mut c).await,
        errors(&[("ERR", 4), ("EXECABORT", 1), ("WRONGTYPE", 1)])
    );
    assert_eq!(field(&mut c, "stats", "total_error_replies").await, "6");
    c.finish().await;
}

const NOPERM_IN_EXEC: &str = "NOPERM ACLs rules changed between the moment the transaction \
     was accumulated and the EXEC call. This command is no longer allowed for the following \
     reason: no permission to execute the command or subcommand";

/// As Redis counts an `EXEC` failed when an error comes after the last
/// command it ran, but not when a command runs after it.
#[tokio::test]
async fn an_exec_fails_when_an_acl_refusal_comes_after_its_last_command() {
    let (port, mut c) = reset_client().await;
    assert_eq!(
        c.call(&["ACL", "SETUSER", "u", "on", "nopass", "+@all", "~*"])
            .await,
        ok()
    );
    let mut u = Client::connect(port).await;
    assert_eq!(u.call(&["AUTH", "u", "p"]).await, ok());
    let queued = Value::String("QUEUED".into());
    assert_eq!(u.call(&["MULTI"]).await, ok());
    assert_eq!(u.call(&["SET", "k", "1"]).await, queued);
    assert_eq!(u.call(&["GET", "k"]).await, queued);
    assert_eq!(u.call(&["GET", "k"]).await, queued);
    assert_eq!(c.call(&["ACL", "SETUSER", "u", "-get"]).await, ok());
    assert_eq!(c.call(&["CONFIG", "RESETSTAT"]).await, ok());
    assert_eq!(
        u.call(&["EXEC"]).await,
        array(vec![ok(), err(NOPERM_IN_EXEC), err(NOPERM_IN_EXEC)])
    );
    assert_eq!(errorstats(&mut c).await, errors(&[("NOPERM", 2)]));
    assert_eq!(commandstat(&mut c, "exec").await, Some(counts(1, 0, 1)));
    assert_eq!(commandstat(&mut c, "set").await, Some(counts(1, 0, 0)));
    assert_eq!(commandstat(&mut c, "get").await, None);

    // A command that runs after the refusal takes it, so the `EXEC`
    // does not fail.
    assert_eq!(c.call(&["ACL", "SETUSER", "u", "+get"]).await, ok());
    assert_eq!(u.call(&["MULTI"]).await, ok());
    assert_eq!(u.call(&["SET", "k", "2"]).await, queued);
    assert_eq!(u.call(&["GET", "k"]).await, queued);
    assert_eq!(c.call(&["ACL", "SETUSER", "u", "-set"]).await, ok());
    assert_eq!(c.call(&["CONFIG", "RESETSTAT"]).await, ok());
    assert_eq!(
        u.call(&["EXEC"]).await,
        array(vec![err(NOPERM_IN_EXEC), bulk("1")])
    );
    assert_eq!(errorstats(&mut c).await, errors(&[("NOPERM", 1)]));
    assert_eq!(commandstat(&mut c, "exec").await, Some(counts(1, 0, 0)));
    assert_eq!(commandstat(&mut c, "get").await, Some(counts(1, 0, 0)));
    u.finish().await;
    c.finish().await;
}

#[tokio::test]
async fn an_unblocked_command_and_a_subscribed_refusal_count() {
    let (port, mut c) = reset_client().await;
    let mut blocked = Client::connect(port).await;
    let id = blocked.id().await;
    blocked.send(&["BLPOP", "nolist", "0"]).await;
    for _ in 0..250 {
        if field(&mut c, "clients", "blocked_clients").await == "1" {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        c.call(&["CLIENT", "UNBLOCK", &id.to_string(), "ERROR"])
            .await,
        int(1)
    );
    assert_eq!(
        blocked.reply().await,
        err("UNBLOCKED client unblocked via CLIENT UNBLOCK")
    );
    let mut subscriber = Client::connect(port).await;
    subscriber.call(&["SUBSCRIBE", "ch"]).await;
    assert_eq!(
        subscriber.call(&["GET", "x"]).await,
        err(
            "ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / \
             RESET are allowed in this context"
        )
    );
    assert_eq!(
        errorstats(&mut c).await,
        errors(&[("ERR", 1), ("UNBLOCKED", 1)])
    );
    assert_eq!(commandstat(&mut c, "blpop").await, Some(counts(1, 0, 1)));
    assert_eq!(commandstat(&mut c, "get").await, Some(counts(0, 1, 0)));
    c.finish().await;
}

#[tokio::test]
async fn a_protocol_error_counts() {
    let (port, mut c) = reset_client().await;
    let mut bad = Client::connect(port).await;
    bad.raw_write(b"*1\r\n$x\r\n").await;
    assert_eq!(
        bad.read_to_close().await.0,
        b"-ERR Protocol error: invalid bulk length\r\n"
    );
    assert_eq!(errorstats(&mut c).await, errors(&[("ERR", 1)]));
    assert_eq!(field(&mut c, "stats", "total_error_replies").await, "1");
    c.finish().await;
}

#[tokio::test]
async fn config_resetstat_resets_the_errors() {
    let (_, mut c) = reset_client().await;
    assert_eq!(
        c.call(&["GET"]).await,
        err("ERR wrong number of arguments for 'get' command")
    );
    assert_eq!(errorstats(&mut c).await, errors(&[("ERR", 1)]));
    assert_eq!(c.call(&["CONFIG", "RESETSTAT"]).await, ok());
    assert_eq!(errorstats(&mut c).await, errors(&[]));
    assert_eq!(field(&mut c, "stats", "total_error_replies").await, "0");
    c.finish().await;
}

/// A leader and its replica, linked, with `replica-read-only no`.
async fn writable_replica() -> (Client, Client) {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let leader = Client::connect(leader_port).await;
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
    (leader, replica)
}

#[tokio::test]
async fn an_error_replied_to_the_leader_counts() {
    let (mut leader, mut replica) = writable_replica().await;
    assert_eq!(leader.call(&["SET", "a", "1"]).await, ok());
    for _ in 0..250 {
        if replica.call(&["GET", "a"]).await == bulk("1") {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(replica.call(&["CONFIG", "RESETSTAT"]).await, ok());
    // The replica's own write makes the leader's next one fail there.
    assert_eq!(replica.call(&["SET", "a", "x"]).await, ok());
    assert_eq!(leader.call(&["INCR", "a"]).await, int(2));
    for _ in 0..250 {
        if field(&mut replica, "stats", "unexpected_error_replies").await == "1" {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(errorstats(&mut replica).await, errors(&[("ERR", 1)]));
    assert_eq!(
        field(&mut replica, "stats", "total_error_replies").await,
        "1"
    );
    replica.finish().await;
    leader.finish().await;
}

/// As Redis refuses a `BLPOP` that a write wakes on a replica that has
/// turned read only: it is not counted as run, but as refused.
#[tokio::test]
async fn a_blpop_refused_as_it_wakes_is_rejected() {
    let (mut leader, mut replica) = writable_replica().await;
    let replica_port = replica.peer_port();
    assert_eq!(replica.call(&["CONFIG", "RESETSTAT"]).await, ok());
    let mut blocked = Client::connect(replica_port).await;
    blocked.send(&["BLPOP", "q", "0"]).await;
    for _ in 0..250 {
        if field(&mut replica, "clients", "blocked_clients").await == "1" {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        replica
            .call(&["CONFIG", "SET", "replica-read-only", "yes"])
            .await,
        ok()
    );
    let before = field(&mut replica, "stats", "total_commands_processed").await;
    assert_eq!(leader.call(&["LPUSH", "q", "x"]).await, int(1));
    assert_eq!(
        blocked.reply().await,
        err("READONLY You can't write against a read only replica.")
    );
    assert_eq!(errorstats(&mut replica).await, errors(&[("READONLY", 1)]));
    assert_eq!(
        commandstat(&mut replica, "blpop").await,
        Some(counts(0, 1, 0))
    );
    // The leader's `SELECT` and `LPUSH`, the first write it sends, and
    // three `INFO`s: the one that read `before` and two since. Not the
    // `BLPOP`.
    let after = field(&mut replica, "stats", "total_commands_processed").await;
    assert_eq!(
        after.parse::<u64>().unwrap(),
        before.parse::<u64>().unwrap() + 5
    );
    blocked.finish().await;
    replica.finish().await;
    leader.finish().await;
}

/// As Redis sends the error of `DEBUG ERROR` raw, without counting it.
#[tokio::test]
async fn debug_error_is_not_counted() {
    let port = common::start_server_with(None, |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["DEBUG", "ERROR", "FOO bar"]).await, err("FOO bar"));
    assert_eq!(errorstats(&mut c).await, errors(&[]));
    assert_eq!(field(&mut c, "stats", "total_error_replies").await, "0");
    assert_eq!(commandstat(&mut c, "debug").await, Some(counts(1, 0, 0)));
    // Unless its arguments are wrong, as Redis' subcommand error is not.
    let Value::Error(error) = c.call(&["DEBUG", "ERROR", "a", "b"]).await else {
        panic!("DEBUG ERROR with too many arguments did not fail");
    };
    assert!(error.starts_with("ERR "), "{error}");
    assert_eq!(errorstats(&mut c).await, errors(&[("ERR", 1)]));
    assert_eq!(commandstat(&mut c, "debug").await, Some(counts(2, 0, 1)));
    c.finish().await;
}

/// Write an AOF of `commands` in `dir`/`appendonlydir`.
fn write_aof(dir: &Path, commands: &[&[&str]]) {
    let aof_dir = dir.join("appendonlydir");
    std::fs::create_dir_all(&aof_dir).unwrap();
    let file: Vec<u8> = commands.iter().flat_map(|parts| encode(parts)).collect();
    std::fs::write(aof_dir.join("appendonly.aof.1.incr.aof"), file).unwrap();
    std::fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        "file appendonly.aof.1.incr.aof seq 1 type i\n",
    )
    .unwrap();
}

/// An AOF whose second command fails, and whose block's second does.
const FAILING_AOF: &[&[&str]] = &[
    &["SET", "a", "x"],
    &["INCR", "a"],
    &["MULTI"],
    &["SET", "c", "z"],
    &["INCR", "c"],
    &["EXEC"],
];

/// As Redis counts the errors replied to its AOF loading client, and a
/// command in a block that fails, which it runs through `call()`, as
/// failed, but not as called.
#[tokio::test]
async fn errors_loading_the_aof_count() {
    let tmp = tempfile::tempdir().unwrap();
    write_aof(tmp.path(), FAILING_AOF);
    let mut c = Client::connect(common::start_server_from_aof(tmp.path().to_owned())).await;
    assert_eq!(errorstats(&mut c).await, errors(&[("ERR", 2)]));
    assert_eq!(field(&mut c, "stats", "total_error_replies").await, "2");
    assert_eq!(
        field(&mut c, "stats", "unexpected_error_replies").await,
        "2"
    );
    assert_eq!(commandstat(&mut c, "incr").await, Some(counts(0, 0, 1)));
    assert_eq!(commandstat(&mut c, "set").await, None);
    c.finish().await;
}

/// As Redis queues a `MULTI` inside a block of its AOF, and its `call()`
/// at `EXEC` fails it as nested.
#[tokio::test]
async fn a_nested_multi_in_the_aof_fails() {
    let tmp = tempfile::tempdir().unwrap();
    write_aof(
        tmp.path(),
        &[&["MULTI"], &["MULTI"], &["SET", "a", "x"], &["EXEC"]],
    );
    let mut c = Client::connect(common::start_server_from_aof(tmp.path().to_owned())).await;
    assert_eq!(errorstats(&mut c).await, errors(&[("ERR", 1)]));
    assert_eq!(
        field(&mut c, "stats", "unexpected_error_replies").await,
        "1"
    );
    assert_eq!(commandstat(&mut c, "multi").await, Some(counts(0, 0, 1)));
    assert_eq!(c.call(&["GET", "a"]).await, bulk("x"));
    c.finish().await;
}

/// A server with debug commands and an AOF in `dir`, as `FAILING_AOF`
/// or what is given holds, not loaded at start.
fn start_with_aof(dir: &Path) -> u16 {
    let path = dir.to_owned();
    common::start_server_with(None, move |config| {
        let (aof, _) =
            AofWriter::setup(&path, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        config.aof.set(Some(Rc::new(aof)));
        config.dir = path;
        config.enable_debug_command = ProtectedAction::Yes;
    })
}

/// As Redis' `call()` of `DEBUG LOADAOF` counts it failed if an error
/// came after the last command a block ran.
#[tokio::test]
async fn debug_loadaof_fails_on_an_error_after_the_last_block() {
    for (commands, debug_failed) in [
        (FAILING_AOF, 0),
        (&FAILING_AOF[..2], 1),
        (
            &[
                &["SET", "a", "x"][..],
                &["INCR", "a"],
                &["MULTI"],
                &["SET", "c", "z"],
                &["EXEC"],
            ][..],
            0,
        ),
        (
            &[
                &["MULTI"][..],
                &["SET", "c", "z"],
                &["EXEC"],
                &["SET", "a", "x"],
                &["INCR", "a"],
            ][..],
            1,
        ),
        // As Redis' `execCommand` refuses it.
        (&[&["EXEC"][..]][..], 1),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        write_aof(tmp.path(), commands);
        let mut c = Client::connect(start_with_aof(tmp.path())).await;
        assert_eq!(c.call(&["CONFIG", "RESETSTAT"]).await, ok());
        assert_eq!(c.call(&["DEBUG", "LOADAOF"]).await, ok());
        assert_eq!(
            commandstat(&mut c, "debug").await,
            Some(counts(1, 0, debug_failed)),
            "{commands:?}"
        );
        c.finish().await;
    }
}
