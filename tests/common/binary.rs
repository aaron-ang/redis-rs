//! Servers run as the real binary, in their own process, for tests that
//! need what only it sets up, such as its allocator.

use std::collections::BTreeSet;
use std::io::{Read as _, Write as _};
use std::net::TcpListener as StdTcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::Duration;

use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpStream, UnixStream};
use tokio::time::{sleep, timeout};

use super::{encode, Client};

/// Kills the server when dropped, so a failed test leaves no process behind,
/// then removes the directory of the Unix socket it was probed on, if any.
pub struct Server(pub Child, Option<TempDir>);

impl From<Child> for Server {
    fn from(child: Child) -> Self {
        Self(child, None)
    }
}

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
pub fn free_port() -> u16 {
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

/// Start the binary with `--dir dir`, the AOF off and `args`, and connect
/// to it, on another port if one is taken.
pub async fn start_without_aof(dir: &Path, args: &[&str]) -> (Server, Client) {
    for _ in 0..5 {
        let port = free_port();
        let mut command = Command::new(env!("CARGO_BIN_EXE_redis-rs"));
        command
            .args(["--port", &port.to_string(), "--dir"])
            .arg(dir)
            .args(args);
        if let Some(started) = try_spawn(port, command, dir).await {
            return started;
        }
    }
    panic!("every port tried was taken before the server could bind it");
}

/// Run `command`, a server on `port` whose directory is `dir`, and connect
/// to it once it has loaded its dataset, or `None` if another process
/// holds the port.
pub async fn try_spawn(port: u16, command: Command, dir: &Path) -> Option<(Server, Client)> {
    spawn(port, command, dir, true).await
}

/// As [`try_spawn`], but connect as soon as the server accepts
/// connections, while it may still be loading.
pub async fn try_spawn_loading(
    port: u16,
    command: Command,
    dir: &Path,
) -> Option<(Server, Client)> {
    spawn(port, command, dir, false).await
}

/// Run `command`, and connect to it on `port` once it answers, and has
/// loaded its dataset if `loaded`, or `None` if another process holds the
/// port.
///
/// Another process can bind the port between `free_port` finding it and
/// the server binding it, and answer on it as a server would. So the
/// server is probed on a Unix socket of its own, which it binds only once
/// it holds its TCP port: once it answers there, the port is its own.
async fn spawn(
    port: u16,
    mut command: Command,
    dir: &Path,
    loaded: bool,
) -> Option<(Server, Client)> {
    // In `/tmp`, whatever `TMPDIR` is, so the path fits in `sun_path`.
    let socket_dir = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let socket = socket_dir.path().join("probe.sock");
    let mut child = command
        .arg("--unixsocket")
        .arg(&socket)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Read from the start, so a server that writes much while it loads
    // never stalls on a full pipe, and shown with the test's output.
    let mut pipe = child.stderr.take().unwrap();
    let drain = std::thread::spawn(move || {
        let mut seen = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            match pipe.read(&mut chunk) {
                Ok(0) => break seen,
                Ok(n) => {
                    let _ = std::io::stderr().write_all(&chunk[..n]);
                    seen.extend_from_slice(&chunk[..n]);
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => break seen,
            }
        }
    });
    let mut server = Server(child, Some(socket_dir));
    let dir_reply = encode(&["dir", &dir.to_string_lossy()]);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while std::time::Instant::now() < deadline {
        if let Ok(mut conn) = UnixStream::connect(&socket).await {
            // `CONFIG GET` is served while loading, `PING` only after.
            let config = encode(&["CONFIG", "GET", "dir"]);
            if probe(&mut conn, &config, &dir_reply, deadline).await
                && (!loaded
                    || probe(&mut conn, b"*1\r\n$4\r\nPING\r\n", b"+PONG\r\n", deadline).await)
            {
                drop(conn);
                let conn = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                return Some((server, conn.into()));
            }
        }
        if server.0.try_wait().unwrap().is_some() {
            let stderr = String::from_utf8_lossy(&drain.join().unwrap()).into_owned();
            assert!(
                stderr.contains("Address already in use"),
                "server exited: {stderr}"
            );
            return None;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("server never answered on {}", socket.display());
}

/// Whether `conn` answers `request` with exactly `reply` before `deadline`.
async fn probe(
    conn: &mut (impl AsyncRead + AsyncWrite + Unpin),
    request: &[u8],
    reply: &[u8],
    deadline: std::time::Instant,
) -> bool {
    let mut got = vec![0; reply.len()];
    let left = deadline.saturating_duration_since(std::time::Instant::now());
    conn.write_all(request).await.is_ok()
        && matches!(timeout(left, conn.read_exact(&mut got)).await, Ok(Ok(_)))
        && got == reply
}
