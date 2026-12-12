//! Clients on the Unix socket, as Redis 8.12 accepts and shows them.

mod common;

use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use common::{array, bulk, err, int, ok, start_server_with_config, Client, Value};
use tokio::time::{sleep, Instant};

/// A server on a new port that also accepts clients on `unixsocket`,
/// with `perm`, and a TCP client to it.
async fn start(dir: &Path, unixsocket: &str, perm: u32) -> Client {
    let (dir, unixsocket) = (dir.to_owned(), unixsocket.to_owned());
    let port = start_server_with_config(move |config| {
        config.dir = dir;
        config.unixsocket = unixsocket;
        config.unixsocketperm = perm;
    });
    Client::connect(port).await
}

/// A client on the Unix socket at `path`, once the server listens on it.
async fn connect(path: &Path) -> Client {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(stream) = tokio::net::UnixStream::connect(path).await {
            return stream.into();
        }
        assert!(Instant::now() < deadline, "never listened on {path:?}");
        sleep(Duration::from_millis(5)).await;
    }
}

fn text(value: Value) -> String {
    match value {
        Value::Bulk(text) | Value::String(text) => text,
        other => panic!("not text: {other:?}"),
    }
}

fn field<'a>(line: &'a str, name: &str) -> &'a str {
    line.split_whitespace()
        .find_map(|field| field.strip_prefix(name)?.strip_prefix('='))
        .unwrap_or_else(|| panic!("no {name} in {line:?}"))
}

/// A new directory in `/tmp`, whatever `TMPDIR` is, so a socket's path in
/// it fits in `sun_path`.
fn short_dir() -> tempfile::TempDir {
    tempfile::Builder::new().tempdir_in("/tmp").unwrap()
}

/// Wait until `count` clients on the socket at `addr` are connected, as
/// `CLIENT LIST` from `tcp` shows: a killed one leaves once its
/// connection's task ends, which may be after its socket closes.
async fn wait_for_socket_clients(tcp: &mut Client, addr: &str, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    let shown = format!(" addr={addr} ");
    loop {
        let list = text(tcp.call(&["CLIENT", "LIST"]).await);
        if list.matches(&shown).count() == count {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "not {count} clients on the socket: {list}"
        );
        sleep(Duration::from_millis(5)).await;
    }
}

fn socket_path(dir: &tempfile::TempDir) -> PathBuf {
    dir.path().join("redis.sock")
}

#[tokio::test]
async fn config_get_shows_the_socket_and_set_refuses_it() {
    let dir = short_dir();
    let path = socket_path(&dir);
    let shown = path.to_str().unwrap();
    let mut tcp = start(dir.path(), shown, 0o700).await;
    let mut unix = connect(&path).await;
    assert_eq!(
        tcp.call(&["CONFIG", "GET", "unixsocket"]).await,
        array(vec![bulk("unixsocket"), bulk(shown)])
    );
    assert_eq!(
        unix.call(&["CONFIG", "GET", "unixsocketperm"]).await,
        array(vec![bulk("unixsocketperm"), bulk("700")])
    );
    for (name, value) in [("unixsocket", "/tmp/other.sock"), ("unixsocketperm", "777")] {
        assert_eq!(
            unix.call(&["CONFIG", "SET", name, value]).await,
            err(&format!(
                "ERR CONFIG SET failed (possibly related to argument '{name}') - can't set \
                 immutable config"
            ))
        );
    }
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o700);
}

#[tokio::test]
async fn without_a_socket_config_get_shows_none() {
    let dir = short_dir();
    let mut tcp = start(dir.path(), "", 0).await;
    assert_eq!(
        tcp.call(&["CONFIG", "GET", "unixsocket"]).await,
        array(vec![bulk("unixsocket"), bulk("")])
    );
    assert_eq!(
        tcp.call(&["CONFIG", "GET", "unixsocketperm"]).await,
        array(vec![bulk("unixsocketperm"), bulk("0")])
    );
    let info = text(tcp.call(&["INFO", "server"]).await);
    assert!(info.contains("\r\nlistener0:name=tcp,bind=127.0.0.1,port="));
    assert!(!info.contains("listener2"));
}

#[tokio::test]
async fn socket_clients_show_as_redis_shows_them() {
    let dir = short_dir();
    let path = socket_path(&dir);
    let shown = path.to_str().unwrap();
    let mut tcp = start(dir.path(), shown, 0).await;
    let mut unix = connect(&path).await;
    let addr = format!("{shown}:0");
    let line = text(unix.call(&["CLIENT", "INFO"]).await);
    assert_eq!(field(&line, "addr"), addr);
    assert_eq!(field(&line, "laddr"), addr);
    assert_eq!(field(&line, "flags"), "U");
    unix.send(&["MULTI"]).await;
    assert_eq!(unix.reply().await, ok());
    unix.send(&["CLIENT", "NO-EVICT", "on"]).await;
    unix.send(&["CLIENT", "INFO"]).await;
    unix.send(&["EXEC"]).await;
    let _ = unix.replies(2).await;
    let Value::Array(replies) = unix.reply().await else {
        panic!("EXEC did not reply with an array");
    };
    assert_eq!(field(&text(replies[1].clone()), "flags"), "xUe");
    // TCP clients are served alongside, and show no `U`.
    let line = text(tcp.call(&["CLIENT", "INFO"]).await);
    assert_eq!(field(&line, "flags"), "N");
    let list = text(tcp.call(&["CLIENT", "LIST"]).await);
    assert_eq!(
        list.matches(&format!(" addr={addr} laddr={addr} ")).count(),
        1
    );
    let info = text(unix.call(&["INFO", "server"]).await);
    assert!(info.contains(&format!("\r\nlistener2:name=unix,bind={shown}\r\n")));
    tcp.finish().await;
    unix.finish().await;
}

#[tokio::test]
async fn client_kill_finds_socket_clients_by_addr_and_laddr() {
    let dir = short_dir();
    let path = socket_path(&dir);
    let addr = format!("{}:0", path.to_str().unwrap());
    let mut tcp = start(dir.path(), path.to_str().unwrap(), 0).await;
    for filter in ["ADDR", "LADDR"] {
        let mut unix = connect(&path).await;
        assert_eq!(unix.call(&["PING"]).await, Value::String("PONG".into()));
        assert_eq!(tcp.call(&["CLIENT", "KILL", filter, &addr]).await, int(1));
        let (_, closed) = unix.read_to_close().await;
        closed.unwrap();
        wait_for_socket_clients(&mut tcp, &addr, 0).await;
    }
    // The old form, and the address without its port, which no client has.
    let mut unix = connect(&path).await;
    assert_eq!(unix.call(&["PING"]).await, Value::String("PONG".into()));
    assert_eq!(
        tcp.call(&["CLIENT", "KILL", path.to_str().unwrap()]).await,
        err("ERR No such client")
    );
    assert_eq!(tcp.call(&["CLIENT", "KILL", &addr]).await, ok());
    let (_, closed) = unix.read_to_close().await;
    closed.unwrap();
    wait_for_socket_clients(&mut tcp, &addr, 0).await;
    // `SKIPME` spares the caller on the socket, as on TCP.
    let mut unix = connect(&path).await;
    assert_eq!(unix.call(&["CLIENT", "KILL", "ADDR", &addr]).await, int(0));
    unix.finish().await;
}

#[tokio::test]
async fn a_relative_socket_is_in_dir_and_shown_as_given() {
    let dir = short_dir();
    let _tcp = start(dir.path(), "rel.sock", 0).await;
    let mut unix = connect(&dir.path().join("rel.sock")).await;
    let line = text(unix.call(&["CLIENT", "INFO"]).await);
    assert_eq!(field(&line, "addr"), "rel.sock:0");
    assert_eq!(
        unix.call(&["CONFIG", "GET", "unixsocket"]).await,
        array(vec![bulk("unixsocket"), bulk("rel.sock")])
    );
}

#[tokio::test]
async fn startup_replaces_a_stale_file_and_shutdown_removes_the_socket() {
    let dir = short_dir();
    let path = socket_path(&dir);
    std::fs::write(&path, "stale").unwrap();
    let _tcp = start(dir.path(), path.to_str().unwrap(), 0).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    // The path is briefly missing between the server removing the stale
    // file and binding the socket in its place.
    let replaced = || std::fs::metadata(&path).is_ok_and(|m| m.file_type().is_socket());
    while !replaced() {
        assert!(
            Instant::now() < deadline,
            "the stale file was never replaced"
        );
        sleep(Duration::from_millis(5)).await;
    }
    let mut unix = connect(&path).await;
    unix.send(&["SHUTDOWN", "NOSAVE"]).await;
    let (_, closed) = unix.read_to_close().await;
    closed.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while path.exists() {
        assert!(Instant::now() < deadline, "the socket file was left behind");
        sleep(Duration::from_millis(5)).await;
    }
}
