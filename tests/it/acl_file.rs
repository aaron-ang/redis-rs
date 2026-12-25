//! ACL users kept in a file, with `aclfile`, `ACL LOAD` and `ACL SAVE`, or
//! declared at startup with `--user`, with the replies and startup errors
//! Redis 8.12 gives.

use crate::common;

use std::fs;
use std::path::Path;
use std::process::Command;

use common::binary::start_without_aof;
use common::{array, bulk, err, ok, Client, Value};

const ALICE: &str = "user alice on sanitize-payload \
                     #30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170c4 ~a* \
                     resetchannels -@all +get";
const DEFAULT: &str = "user default on nopass sanitize-payload ~* &* +@all";

/// A server whose `aclfile` is `users.acl` in `dir`, holding `users`.
fn start_with_acl_file(dir: &Path, users: &str) -> u16 {
    fs::write(dir.join("users.acl"), users).unwrap();
    let dir = dir.to_owned();
    common::start_server_with_config(move |config| {
        config.dir = dir;
        config.aclfile = "users.acl".to_owned();
        config.load_acl().unwrap();
    })
}

/// The binary's exit status and what it wrote to stderr, run with `args`
/// in `dir`, where it fails to start.
fn failed_start(dir: &Path, args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_redis-rs"))
        .args(["--port", "0", "--dir"])
        .arg(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(!output.status.success(), "started with {args:?}");
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[tokio::test]
async fn acl_save_and_load_keep_users_in_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let port = start_with_acl_file(dir.path(), "# users\n\nuser alice on >pw ~a* +get\n");
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["ACL", "LIST"]).await,
        array(vec![bulk(ALICE), bulk(DEFAULT)])
    );
    assert_eq!(
        c.call(&["CONFIG", "GET", "aclfile"]).await,
        array(vec![bulk("aclfile"), bulk("users.acl")])
    );
    assert_eq!(
        c.call(&["CONFIG", "SET", "aclfile", "x"]).await,
        err(
            "ERR CONFIG SET failed (possibly related to argument 'aclfile') - can't set \
             immutable config"
        )
    );
    let zed = ["ACL", "SETUSER", "zed", "on", "nopass", "(~x +get)"];
    assert_eq!(c.call(&zed).await, ok());
    assert_eq!(c.call(&["ACL", "SAVE"]).await, ok());
    let zed = "user zed on nopass sanitize-payload resetchannels -@all (~x resetchannels -@all \
               +get)";
    assert_eq!(
        fs::read_to_string(dir.path().join("users.acl")).unwrap(),
        format!("{ALICE}\n{DEFAULT}\n{zed}\n")
    );
    // Nothing but the file is left behind.
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);

    // A file with errors changes nothing, and names every one.
    fs::write(
        dir.path().join("users.acl"),
        "user alice on badop\nfoo\nuser bob on +nosuch +nosuch2 bad2 bad3\nuser bob on\n  # \
         comment\n\nuser d\tx on\n",
    )
    .unwrap();
    assert_eq!(
        c.call(&["ACL", "LOAD"]).await,
        err(
            "ERR users.acl:1: Syntax error. users.acl:2 should start with user keyword \
             followed by the username. users.acl:3: Error in applying operation '+nosuch': \
             Unknown command or category name in ACL. users.acl:3: Error in applying operation \
             '+nosuch2': Unknown command or category name in ACL. users.acl:3: Syntax error. \
             WARNING: Duplicate user 'bob' found on line 4. 'users.acl:7: username 'd\tx' \
             contains invalid characters. WARNING: ACL errors detected, no change to the \
             previously active ACL rules was performed"
        )
    );
    assert_eq!(
        c.call(&["ACL", "USERS"]).await,
        array(vec![bulk("alice"), bulk("default"), bulk("zed")])
    );
    // Where Redis 8.12 crashes.
    fs::write(dir.path().join("users.acl"), "user c on (~x +get\n").unwrap();
    assert_eq!(
        c.call(&["ACL", "LOAD"]).await,
        err(
            "ERR users.acl:1: Unmatched parenthesis in selector definition.WARNING: ACL \
             errors detected, no change to the previously active ACL rules was performed"
        )
    );

    // A file without the default user gives it as it starts.
    let edited = ["ACL", "SETUSER", "default", "resetkeys"];
    assert_eq!(c.call(&edited).await, ok());
    fs::write(dir.path().join("users.acl"), "user bob on\n").unwrap();
    assert_eq!(c.call(&["ACL", "LOAD"]).await, ok());
    assert_eq!(
        c.call(&["ACL", "LIST"]).await,
        array(vec![
            bulk("user bob on sanitize-payload resetchannels -@all"),
            bulk(DEFAULT),
        ])
    );

    fs::remove_file(dir.path().join("users.acl")).unwrap();
    assert_eq!(
        c.call(&["ACL", "LOAD"]).await,
        err("ERR Error loading ACLs, opening file 'users.acl': No such file or directory")
    );
}

#[tokio::test]
async fn acl_load_closes_the_clients_it_takes_users_or_channels_from() {
    let dir = tempfile::tempdir().unwrap();
    let port = start_with_acl_file(
        dir.path(),
        "user keep on >pw +@all ~* &*\nuser gone on >pw +@all\n",
    );
    let mut keep = Client::connect(port).await;
    assert_eq!(keep.call(&["AUTH", "keep", "pw"]).await, ok());
    let mut sub = Client::connect(port).await;
    assert_eq!(sub.call(&["AUTH", "keep", "pw"]).await, ok());
    assert_eq!(
        sub.call(&["SUBSCRIBE", "news"]).await,
        array(vec![bulk("subscribe"), bulk("news"), Value::Integer(1)])
    );
    let mut gone = Client::connect(port).await;
    assert_eq!(gone.call(&["AUTH", "gone", "pw"]).await, ok());

    fs::write(
        dir.path().join("users.acl"),
        "user keep on >pw +@all ~* resetchannels &other\n",
    )
    .unwrap();
    assert_eq!(keep.call(&["ACL", "LOAD"]).await, ok());
    assert_eq!(keep.call(&["ACL", "WHOAMI"]).await, bulk("keep"));
    let (received, _) = sub.read_to_close().await;
    assert_eq!(received, b"");
    let (received, _) = gone.read_to_close().await;
    assert_eq!(received, b"");
}

#[tokio::test]
async fn acl_save_reports_a_file_it_cannot_write() {
    let dir = tempfile::tempdir().unwrap();
    let sub = dir.path().join("sub");
    fs::create_dir(&sub).unwrap();
    let root = dir.path().to_owned();
    let port = common::start_server_with_config(move |config| {
        config.dir = root;
        config.aclfile = "sub/users.acl".to_owned();
    });
    let mut c = Client::connect(port).await;
    // Gone, so not even root can write the new file in it.
    fs::remove_dir_all(&sub).unwrap();
    assert_eq!(
        c.call(&["ACL", "SAVE"]).await,
        err(
            "ERR There was an error trying to save the ACLs. Please check the server logs for \
             more information"
        )
    );
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn users_declared_at_startup_apply() {
    let dir = tempfile::tempdir().unwrap();
    let (_server, mut c) = start_without_aof(
        dir.path(),
        &[
            "--user",
            "alice",
            "on",
            ">pw",
            "~a*",
            "-@all",
            "+get",
            // Each word stays whole, as in Redis: this password has a space.
            "--user",
            "bob",
            "on",
            ">p w",
            "--user",
            "default",
            "on",
            "nopass",
            "+@all",
            "~*",
            "(+set ~s*)",
        ],
    )
    .await;
    assert_eq!(
        c.call(&["ACL", "LIST"]).await,
        array(vec![
            bulk(ALICE),
            bulk(
                "user bob on sanitize-payload \
                 #98913e6cb4a5776c38dbbc32f28532ae88f01ced08853a91c1bbdcbe3210f68e resetchannels \
                 -@all"
            ),
            bulk(
                "user default on nopass sanitize-payload ~* resetchannels +@all (~s* \
                 resetchannels -@all +set)"
            ),
        ])
    );
    assert_eq!(c.call(&["AUTH", "bob", "p w"]).await, ok());
    assert_eq!(c.call(&["AUTH", "alice", "pw"]).await, ok());
    assert_eq!(c.call(&["GET", "a1"]).await, Value::Null);
    assert_eq!(
        c.call(&["SET", "a1", "v"]).await,
        err("NOPERM User alice has no permissions to run the 'set' command")
    );
    // Without a file, `ACL LOAD` and `ACL SAVE` say how users are kept.
    assert_eq!(c.call(&["AUTH", "default", "any"]).await, ok());
    assert!(matches!(
        c.call(&["ACL", "SAVE"]).await,
        Value::Error(e) if e.starts_with("ERR This Redis instance is not configured to use an ACL file.")
    ));
}

#[tokio::test]
async fn bad_users_at_startup_stop_the_server() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    for (args, error) in [
        (
            &["--user", "alice", "on", "badop"][..],
            "Error in user declaration 'alice': Syntax error",
        ),
        (
            // Found before the second declaration's rules are read.
            &["--user", "alice", "on", "--user", "alice", "badop"],
            "Error in user declaration 'alice': Duplicate user found. A user can only be \
             defined once in config files",
        ),
        (
            &["--user", "alice", "on", "(~x", "+get"],
            "Error in user declaration 'alice': Wrong format",
        ),
        // Named by the open parenthesis's index among the rules, counted
        // among the directive's words, as Redis does.
        (
            &["--user", "alice", "on", "+get", "(~x"],
            "Error in user declaration 'on': Wrong format",
        ),
        // Each word stays whole, as in Redis.
        (
            &["--user", "alice on"],
            "Spaces not allowed in ACL usernames\nCritical error while loading ACLs. Exiting.",
        ),
        (
            &["--user", "alice", "on", "+nosuchcmd"],
            "Error loading ACL rule '+nosuchcmd' for the user named 'alice': Unknown command \
             or category name in ACL\nCritical error while loading ACLs. Exiting.",
        ),
        (
            &["--aclfile", "users.acl", "--user", "bob", "on"],
            "Configuring Redis with users defined in redis.conf and at the same setting an ACL \
             file path is invalid.",
        ),
        (
            &["--aclfile", "missing.acl"],
            "Aborting Redis startup because of ACL errors: Error loading ACLs, opening file \
             'missing.acl': No such file or directory",
        ),
    ] {
        let stderr = failed_start(dir, args);
        assert!(stderr.contains(error), "{args:?}: {stderr}");
    }
    fs::write(dir.join("bad.acl"), "user alice on badop\n").unwrap();
    let stderr = failed_start(dir, &["--aclfile", "bad.acl"]);
    assert!(
        stderr.contains(
            "Aborting Redis startup because of ACL errors: bad.acl:1: Syntax error. WARNING: \
             ACL errors detected, no change to the previously active ACL rules was performed"
        ),
        "{stderr}"
    );
}

/// Key patterns from the file match keys by their bytes, and the replies
/// are the same under RESP3.
#[tokio::test]
async fn acl_file_patterns_match_key_bytes_and_replies_hold_under_resp3() {
    let dir = tempfile::tempdir().unwrap();
    let port = start_with_acl_file(dir.path(), "user carol on nopass ~é* +@all\n");
    let mut c = Client::connect(port).await;
    c.send(&["HELLO", "3", "AUTH", "carol", "x"]).await;
    c.read_until(b"modules\r\n*0\r\n").await;
    c.send(&["SET", "é1", "v"]).await;
    c.expect_raw("+OK\r\n").await;
    // `e` is not the bytes of `é`.
    c.send(&["SET", "e1", "v"]).await;
    c.expect_raw("-NOPERM No permissions to access a key\r\n")
        .await;
    c.send(&["ACL", "SAVE"]).await;
    c.expect_raw("+OK\r\n").await;
    assert_eq!(
        fs::read_to_string(dir.path().join("users.acl")).unwrap(),
        "user carol on nopass sanitize-payload ~é* resetchannels +@all\n\
         user default on nopass sanitize-payload ~* &* +@all\n"
    );
    c.send(&["ACL", "LOAD"]).await;
    c.expect_raw("+OK\r\n").await;
    c.send(&["GET", "é1"]).await;
    c.expect_raw("$1\r\nv\r\n").await;
    fs::write(dir.path().join("users.acl"), "foo\n").unwrap();
    c.send(&["ACL", "LOAD"]).await;
    c.expect_raw(
        "-ERR users.acl:1 should start with user keyword followed by the username. WARNING: \
         ACL errors detected, no change to the previously active ACL rules was performed\r\n",
    )
    .await;
}
