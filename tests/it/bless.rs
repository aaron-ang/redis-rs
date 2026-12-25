//! `BLESS`, as Redis 8.12 runs it: the flag each key may have, its replies
//! and errors, what keeps or clears it, and how it reaches snapshots and
//! replicas. Its effect on eviction is in tests/it/maxmemory.rs, which runs
//! the binary.

use crate::common;

use std::time::Duration;

use common::{array, bulk, err, int, ok, start_server, Client, Value};
use redis_rs::{AppendFsync, ProtectedAction};
use tokio::time::sleep;

const NO_SUCH_KEY: &str = "ERR no such key";
const SYNTAX: &str = "ERR syntax error";

fn blessed() -> Value {
    array(vec![bulk("NO-EVICT")])
}

fn plain() -> Value {
    array(Vec::new())
}

/// The keys of a whole `BLESS SCAN` with `count`, sorted.
async fn scan_all(client: &mut Client, count: &str) -> (Vec<String>, usize) {
    let mut cursor = "0".to_owned();
    let mut keys = Vec::new();
    let mut calls = 0;
    loop {
        let reply = client
            .call(&["BLESS", "SCAN", &cursor, "NO-EVICT", "COUNT", count])
            .await;
        calls += 1;
        let Value::Array(parts) = reply else {
            panic!("BLESS SCAN replied {reply:?}");
        };
        let [Value::Bulk(next), Value::Array(found)] = &parts[..] else {
            panic!("BLESS SCAN replied {parts:?}");
        };
        for key in found {
            let Value::Bulk(key) = key else {
                panic!("a key of {key:?}");
            };
            keys.push(key.clone());
        }
        if next == "0" {
            break;
        }
        cursor.clone_from(next);
    }
    keys.sort();
    keys.dedup();
    (keys, calls)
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

#[tokio::test]
async fn set_get_clear_and_scan_reply_as_redis_does() {
    let mut c = Client::connect(start_server(None)).await;
    assert_eq!(c.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(c.call(&["BLESS", "GET", "k"]).await, plain());
    assert_eq!(c.call(&["BLESS", "SET", "k", "no-evict"]).await, int(1));
    assert_eq!(c.call(&["BLESS", "SET", "k", "NO-EVICT"]).await, int(0));
    assert_eq!(c.call(&["bless", "get", "k"]).await, blessed());
    assert_eq!(
        c.call(&["BLESS", "SCAN", "0", "NO-EVICT"]).await,
        array(vec![bulk("0"), array(vec![bulk("k")])])
    );
    assert_eq!(info(&mut c, "blessed_keys").await, "1");
    assert_eq!(c.call(&["BLESS", "CLEAR", "k", "no-evict"]).await, int(1));
    assert_eq!(c.call(&["BLESS", "CLEAR", "k", "no-evict"]).await, int(0));
    assert_eq!(c.call(&["BLESS", "GET", "k"]).await, plain());
    assert_eq!(info(&mut c, "blessed_keys").await, "0");
}

#[tokio::test]
async fn bad_arguments_fail_as_redis_does() {
    let mut c = Client::connect(start_server(None)).await;
    c.call(&["SET", "k", "v"]).await;
    for subcommand in ["SET", "CLEAR"] {
        assert_eq!(
            c.call(&["BLESS", subcommand, "nope", "NO-EVICT"]).await,
            err(NO_SUCH_KEY)
        );
        assert_eq!(
            c.call(&["BLESS", subcommand, "k", "bogus"]).await,
            err(SYNTAX)
        );
        assert_eq!(
            c.call(&["BLESS", subcommand, "k", "none"]).await,
            err(SYNTAX)
        );
        let name = subcommand.to_ascii_lowercase();
        let arity = format!("ERR wrong number of arguments for 'bless|{name}' command");
        assert_eq!(c.call(&["BLESS", subcommand, "k"]).await, err(&arity));
        assert_eq!(
            c.call(&["BLESS", subcommand, "k", "NO-EVICT", "NO-EVICT"])
                .await,
            err(&arity)
        );
    }
    assert_eq!(c.call(&["BLESS", "GET", "nope"]).await, err(NO_SUCH_KEY));
    // Redis has no BLESS HELP, though its error names it.
    assert_eq!(
        c.call(&["BLESS", "HELP"]).await,
        err("ERR unknown subcommand 'HELP'. Try BLESS HELP.")
    );
    assert_eq!(
        c.call(&["BLESS"]).await,
        err("ERR wrong number of arguments for 'bless' command")
    );
    assert_eq!(
        c.call(&["BLESS", "SCAN", "0"]).await,
        err("ERR wrong number of arguments for 'bless|scan' command")
    );
    assert_eq!(c.call(&["BLESS", "SCAN", "0", "bogus"]).await, err(SYNTAX));
    assert_eq!(c.call(&["BLESS", "SCAN", "0", "none"]).await, err(SYNTAX));
    assert_eq!(
        c.call(&["BLESS", "SCAN", "x", "NO-EVICT"]).await,
        err("ERR invalid cursor")
    );
    let range = "ERR value is out of range, value must between 1 and 9223372036854775807";
    for count in ["0", "-5"] {
        assert_eq!(
            c.call(&["BLESS", "SCAN", "0", "NO-EVICT", "COUNT", count])
                .await,
            err(range)
        );
    }
    assert_eq!(
        c.call(&["BLESS", "SCAN", "0", "NO-EVICT", "COUNT", "x"])
            .await,
        err("ERR value is not an integer or out of range")
    );
    for args in [
        &["BLESS", "SCAN", "0", "NO-EVICT", "BOGUS", "5"][..],
        &["BLESS", "SCAN", "0", "NO-EVICT", "COUNT"],
        &["BLESS", "SCAN", "0", "NO-EVICT", "COUNT", "5", "x"],
    ] {
        assert_eq!(c.call(args).await, err(SYNTAX), "{args:?}");
    }
}

#[tokio::test]
async fn scan_walks_every_blessed_key_and_skips_expired_ones() {
    let mut c = Client::connect(common::start_server_without_active_expiry(None)).await;
    for n in 0..20 {
        let key = format!("k:{n}");
        c.call(&["SET", &key, "v"]).await;
        c.call(&["BLESS", "SET", &key, "NO-EVICT"]).await;
    }
    c.call(&["SET", "plain", "v"]).await;
    let (keys, calls) = scan_all(&mut c, "1").await;
    assert_eq!(keys.len(), 20);
    assert!(calls > 1, "COUNT 1 took one call");
    let (keys, calls) = scan_all(&mut c, "1024").await;
    assert_eq!((keys.len(), calls), (20, 1));
    // An expired key is skipped, but stays until something drops it.
    c.call(&["PEXPIRE", "k:0", "1"]).await;
    sleep(Duration::from_millis(5)).await;
    let (keys, _) = scan_all(&mut c, "1024").await;
    assert_eq!(keys.len(), 19);
    assert!(!keys.contains(&"k:0".to_owned()));
    assert_eq!(c.call(&["DBSIZE"]).await, int(21));
}

#[tokio::test]
async fn writes_keep_the_flag_and_only_removal_clears_it() {
    let mut c = Client::connect(start_server(None)).await;
    c.call(&["SET", "k", "v1"]).await;
    c.call(&["BLESS", "SET", "k", "NO-EVICT"]).await;
    c.call(&["SET", "k", "v2"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "k"]).await, blessed());
    c.call(&["APPEND", "k", "more"]).await;
    c.call(&["SET", "k", "short", "EX", "1000"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "k"]).await, blessed());
    // An overwrite with another type keeps it too.
    c.call(&["RPUSH", "l", "a"]).await;
    c.call(&["BLESS", "SET", "l", "NO-EVICT"]).await;
    c.call(&["RPUSH", "l", "b", "c"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "l"]).await, blessed());
    c.call(&["SET", "l", "now a string"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "l"]).await, blessed());
    assert_eq!(info(&mut c, "blessed_keys").await, "2");
    // Gone and made again, it is a plain key.
    c.call(&["DEL", "k"]).await;
    c.call(&["SET", "k", "v3"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "k"]).await, plain());
    // A list emptied is gone.
    c.call(&["RPUSH", "q", "a"]).await;
    c.call(&["BLESS", "SET", "q", "NO-EVICT"]).await;
    c.call(&["LPOP", "q"]).await;
    c.call(&["RPUSH", "q", "a"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "q"]).await, plain());
    assert_eq!(info(&mut c, "blessed_keys").await, "1");
}

#[tokio::test]
async fn an_expired_key_written_again_is_not_blessed() {
    let mut c = Client::connect(common::start_server_without_active_expiry(None)).await;
    c.call(&["RPUSH", "l", "a"]).await;
    c.call(&["BLESS", "SET", "l", "NO-EVICT"]).await;
    c.call(&["PEXPIRE", "l", "1"]).await;
    sleep(Duration::from_millis(5)).await;
    c.call(&["RPUSH", "l", "b"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "l"]).await, plain());
    assert_eq!(info(&mut c, "blessed_keys").await, "0");
    let (keys, _) = scan_all(&mut c, "10").await;
    assert_eq!(keys, Vec::<String>::new());
}

#[tokio::test]
async fn rename_copy_and_move_carry_the_flag_of_the_source() {
    let mut c = Client::connect(start_server(None)).await;
    c.call(&["SET", "a", "v"]).await;
    c.call(&["BLESS", "SET", "a", "NO-EVICT"]).await;
    c.call(&["COPY", "a", "copy"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "copy"]).await, blessed());
    c.call(&["RENAME", "copy", "renamed"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "renamed"]).await, blessed());
    // Onto a blessed key, an unblessed source leaves it unblessed.
    c.call(&["SET", "plain", "v"]).await;
    c.call(&["RENAME", "plain", "renamed"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "renamed"]).await, plain());
    c.call(&["SET", "plain", "v"]).await;
    c.call(&["COPY", "plain", "a", "REPLACE"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "a"]).await, plain());
    assert_eq!(info(&mut c, "blessed_keys").await, "0");
    // MOVE leaves no trace in the source database.
    c.call(&["BLESS", "SET", "plain", "NO-EVICT"]).await;
    assert_eq!(c.call(&["MOVE", "plain", "1"]).await, int(1));
    assert_eq!(scan_all(&mut c, "10").await.0, Vec::<String>::new());
    c.call(&["SELECT", "1"]).await;
    assert_eq!(c.call(&["BLESS", "GET", "plain"]).await, blessed());
    assert_eq!(scan_all(&mut c, "10").await.0, ["plain"]);
    assert_eq!(info(&mut c, "blessed_keys").await, "1");
    // SWAPDB and FLUSHALL take the index with the keys.
    c.call(&["SWAPDB", "0", "1"]).await;
    assert_eq!(scan_all(&mut c, "10").await.0, Vec::<String>::new());
    c.call(&["SELECT", "0"]).await;
    assert_eq!(scan_all(&mut c, "10").await.0, ["plain"]);
    c.call(&["FLUSHALL"]).await;
    assert_eq!(info(&mut c, "blessed_keys").await, "0");
}

#[tokio::test]
async fn dump_and_restore_carry_no_flag() {
    let mut c = Client::connect(start_server(None)).await;
    c.call(&["SET", "a", "hello"]).await;
    c.call(&["BLESS", "SET", "a", "NO-EVICT"]).await;
    c.send(&["DUMP", "a"]).await;
    let payload = c.read_until(b"\r\n").await;
    let len: usize = std::str::from_utf8(&payload[1..payload.len() - 2])
        .unwrap()
        .parse()
        .unwrap();
    let mut payload = c.read_exact(len + 2).await;
    payload.truncate(len);
    let restore = |key: &str, replace: bool| {
        let mut parts: Vec<&[u8]> = vec![b"RESTORE", key.as_bytes(), b"0", &payload];
        if replace {
            parts.push(b"REPLACE");
        }
        let mut frame = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            frame.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
            frame.extend_from_slice(part);
            frame.extend_from_slice(b"\r\n");
        }
        frame
    };
    c.call(&["DEL", "a"]).await;
    c.raw_write(&restore("a", false)).await;
    assert_eq!(c.reply().await, ok());
    assert_eq!(c.call(&["BLESS", "GET", "a"]).await, plain());
    // RESTORE REPLACE keeps the flag of the key it replaces.
    c.call(&["SET", "k", "old"]).await;
    c.call(&["BLESS", "SET", "k", "NO-EVICT"]).await;
    c.raw_write(&restore("k", true)).await;
    assert_eq!(c.reply().await, ok());
    assert_eq!(c.call(&["BLESS", "GET", "k"]).await, blessed());
    assert_eq!(c.call(&["GET", "k"]).await, bulk("hello"));
}

#[tokio::test]
async fn the_flag_survives_a_reload_with_the_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path().to_owned();
    let port = common::start_server_with(None, move |config| {
        config.dir = dir_path;
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = Client::connect(port).await;
    c.call(&["SET", "a", "1", "EX", "10000"]).await;
    c.call(&["SET", "b", "2"]).await;
    c.call(&["SET", "c", "3"]).await;
    c.call(&["BLESS", "SET", "a", "NO-EVICT"]).await;
    c.call(&["BLESS", "SET", "b", "NO-EVICT"]).await;
    c.call(&["BLESS", "SET", "c", "NO-EVICT"]).await;
    c.call(&["BLESS", "CLEAR", "c", "NO-EVICT"]).await;
    assert_eq!(c.call(&["DEBUG", "RELOAD"]).await, ok());
    assert_eq!(c.call(&["BLESS", "GET", "a"]).await, blessed());
    assert_eq!(c.call(&["BLESS", "GET", "b"]).await, blessed());
    assert_eq!(c.call(&["BLESS", "GET", "c"]).await, plain());
    assert_eq!(scan_all(&mut c, "10").await.0, ["a", "b"]);
    assert_eq!(info(&mut c, "blessed_keys").await, "2");
    let Value::Integer(ttl) = c.call(&["TTL", "a"]).await else {
        panic!("TTL replied otherwise");
    };
    assert!(ttl > 0);
    assert_eq!(c.call(&["GET", "a"]).await, bulk("1"));
}

#[tokio::test]
async fn the_aof_replays_set_and_clear() {
    let dir = tempfile::tempdir().unwrap();
    let port = common::start_server_with_aof_dir(None, dir.path().to_owned(), AppendFsync::Always);
    let mut c = Client::connect(port).await;
    for key in ["a", "b"] {
        c.call(&["SET", key, "v"]).await;
        assert_eq!(c.call(&["BLESS", "SET", key, "NO-EVICT"]).await, int(1));
    }
    assert_eq!(c.call(&["BLESS", "CLEAR", "b", "NO-EVICT"]).await, int(1));
    let mut restarted = Client::connect(common::start_server_from_aof(dir.path().to_owned())).await;
    assert_eq!(restarted.call(&["BLESS", "GET", "a"]).await, blessed());
    assert_eq!(restarted.call(&["BLESS", "GET", "b"]).await, plain());
}

#[tokio::test]
async fn a_watched_key_blessed_aborts_the_transaction() {
    let port = start_server(None);
    let mut c = Client::connect(port).await;
    let mut other = Client::connect(port).await;
    c.call(&["SET", "k", "v"]).await;
    c.call(&["WATCH", "k"]).await;
    // No change, no abort.
    other.call(&["BLESS", "CLEAR", "k", "NO-EVICT"]).await;
    other.call(&["BLESS", "GET", "k"]).await;
    c.call(&["MULTI"]).await;
    c.call(&["GET", "k"]).await;
    assert_eq!(c.call(&["EXEC"]).await, array(vec![bulk("v")]));
    c.call(&["WATCH", "k"]).await;
    other.call(&["BLESS", "SET", "k", "NO-EVICT"]).await;
    c.call(&["MULTI"]).await;
    c.call(&["GET", "k"]).await;
    assert_eq!(c.call(&["EXEC"]).await, Value::NullArray);
}

/// Wait until `check` gives `want` on `client`.
async fn wait_for(client: &mut Client, check: &[&str], want: &Value) {
    for _ in 0..500 {
        if client.call(check).await == *want {
            return;
        }
        sleep(Duration::from_millis(10)).await;
    }
    let last = client.call(check).await;
    panic!("{check:?} never gave {want:?}, last {last:?}");
}

#[tokio::test]
async fn replicas_get_the_flag_by_sync_and_by_command() {
    let leader_port = start_server(None);
    let mut leader = Client::connect(leader_port).await;
    leader.call(&["SET", "synced", "v"]).await;
    leader.call(&["BLESS", "SET", "synced", "NO-EVICT"]).await;
    leader.call(&["SELECT", "1"]).await;
    leader.call(&["SET", "other", "v"]).await;
    leader.call(&["BLESS", "SET", "other", "NO-EVICT"]).await;
    leader.call(&["SELECT", "0"]).await;
    let mut replica = Client::connect(start_server(Some(leader_port))).await;
    wait_for(&mut replica, &["BLESS", "GET", "synced"], &blessed()).await;
    leader.call(&["SET", "later", "v"]).await;
    leader.call(&["BLESS", "SET", "later", "NO-EVICT"]).await;
    leader.call(&["BLESS", "CLEAR", "synced", "NO-EVICT"]).await;
    wait_for(&mut replica, &["BLESS", "GET", "synced"], &plain()).await;
    assert_eq!(replica.call(&["BLESS", "GET", "later"]).await, blessed());
    assert_eq!(info(&mut replica, "blessed_keys").await, "2");
}
