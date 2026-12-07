//! Restarts the real binary from its AOF.

use std::collections::BTreeSet;
use std::net::TcpListener as StdTcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::Duration;

use resp::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

/// Kills the server when dropped, so a failed test leaves no process behind.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Ports given to servers so far. The kernel can hand a port it just gave
/// one test to another before the first test's server binds it; that
/// server then fails to start, and its test talks to the other's server.
static PORTS: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());

/// A free port no other test in this process has been given.
fn free_port() -> u16 {
    loop {
        let port = StdTcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        if PORTS.lock().unwrap().insert(port) {
            return port;
        }
    }
}

/// Start the binary with an AOF in `dir` and connect to it.
async fn start(dir: &Path) -> (Server, TcpStream) {
    let port = free_port();
    let child = Command::new(env!("CARGO_BIN_EXE_redis-rs"))
        .args(["--port", &port.to_string(), "--appendonly", "yes", "--dir"])
        .arg(dir)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mut server = Server(child);
    for _ in 0..100 {
        assert!(server.0.try_wait().unwrap().is_none(), "server exited");
        // A connect made before the server listens can reach something
        // else, such as the socket itself, so only a PONG proves it is ours.
        if let Ok(mut conn) = TcpStream::connect(("127.0.0.1", port)).await {
            if ping(&mut conn).await {
                return (server, conn);
            }
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("server never answered on {port}");
}

/// Whether `conn` answers `PING` with `PONG`.
async fn ping(conn: &mut TcpStream) -> bool {
    let mut reply = [0; 7];
    conn.write_all(b"*1\r\n$4\r\nPING\r\n").await.is_ok()
        && matches!(
            timeout(Duration::from_secs(5), conn.read_exact(&mut reply)).await,
            Ok(Ok(_))
        )
        && &reply == b"+PONG\r\n"
}

async fn request(conn: &mut TcpStream, parts: &[&str]) -> String {
    let command = Value::Array(parts.iter().map(|s| Value::Bulk((*s).into())).collect());
    conn.write_all(&command.encode()).await.unwrap();
    let mut reply = Vec::new();
    timeout(Duration::from_secs(5), async {
        while frame_len(&reply).is_none() {
            let mut buf = [0; 4096];
            let n = conn.read(&mut buf).await.unwrap();
            assert!(n > 0, "connection closed");
            reply.extend_from_slice(&buf[..n]);
        }
    })
    .await
    .expect("reply");
    String::from_utf8_lossy(&reply).into_owned()
}

/// The length of the complete RESP frame at the start of `buf`, if any.
fn frame_len(buf: &[u8]) -> Option<usize> {
    let line = buf.windows(2).position(|w| w == b"\r\n")?;
    let header = std::str::from_utf8(buf.get(1..line)?).ok()?;
    let mut len = line + 2;
    match buf[0] {
        b'$' => match header.parse::<i64>().ok()? {
            n if n < 0 => {}
            n => len += usize::try_from(n).ok()? + 2,
        },
        b'*' => {
            for _ in 0..header.parse::<i64>().ok()?.max(0) {
                len += frame_len(&buf[len..])?;
            }
        }
        _ => {}
    }
    (buf.len() >= len).then_some(len)
}

/// A write that finds a key expired must give the same result after a
/// restart, even though the replayed `SET` has its own idea of expiry.
#[tokio::test]
async fn a_write_after_expiry_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut conn) = start(dir.path()).await;
    // Already expired, so the test does not depend on timing.
    assert_eq!(
        request(&mut conn, &["SET", "k", "10", "PXAT", "1"]).await,
        "+OK\r\n"
    );
    assert_eq!(request(&mut conn, &["RPUSH", "k", "a"]).await, ":1\r\n");
    drop(server);

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(request(&mut conn, &["TYPE", "k"]).await, "+list\r\n");
    assert_eq!(
        request(&mut conn, &["LRANGE", "k", "0", "-1"]).await,
        "*1\r\n$1\r\na\r\n"
    );
}

/// A failed `XADD` on an expired key logs the `DEL` of that key, but not
/// the `XADD`, and a restart replays to the same state.
#[tokio::test]
async fn a_failed_write_after_expiry_logs_only_the_del() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut conn) = start(dir.path()).await;
    request(&mut conn, &["SET", "s", "v", "PXAT", "1"]).await;
    assert!(request(&mut conn, &["XADD", "s", "0-0", "f", "v"])
        .await
        .starts_with('-'));
    drop(server);

    let aof = std::fs::read(dir.path().join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap();
    let aof = String::from_utf8_lossy(&aof);
    assert!(aof.ends_with("*2\r\n$3\r\nDEL\r\n$1\r\ns\r\n"), "{aof}");
    assert!(!aof.contains("XADD"), "{aof}");

    let (_server, mut conn) = start(dir.path()).await;
    assert_eq!(request(&mut conn, &["TYPE", "s"]).await, "+none\r\n");
}
