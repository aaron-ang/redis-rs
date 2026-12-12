//! Shared setup for tests that talk to a running server.

// Each test crate uses only some of these helpers.
#![allow(dead_code)]

use std::{
    cell::RefCell,
    io::BufReader,
    net::TcpListener as StdTcpListener,
    path::{Path, PathBuf},
    pin::Pin,
    rc::Rc,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

pub mod binary;

pub use resp::Value;
use tokio::{
    io::{copy_bidirectional, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpStream, UnixStream},
    sync::{oneshot, Notify, Semaphore},
    task::LocalSet,
    time::{timeout_at, Instant},
};

use redis_rs::{
    serve, start_following, AofOptions, AofReplayer, AofSink, AofWriter, AppendFsync, Config,
    Databases, InputLimits, ReplicationHub,
};

/// Start a server on its own thread and return its port: a replica of the
/// server on `leader_port` if given, otherwise a leader. Like the real
/// binary, it runs every connection on one single-threaded runtime. Like
/// every server started here, it stops once the test that started it ends
/// (see [`SERVERS`]).
pub fn start_server(leader_port: Option<u16>) -> u16 {
    start(leader_port, |_| {})
}

/// Start a leader whose AOF is the writer `aof` makes on the server's
/// thread, which the writer cannot leave.
pub fn start_server_with_aof(aof: impl FnOnce() -> AofWriter + Send + 'static) -> u16 {
    start(None, |config| config.aof.set(Some(Rc::new(aof()))))
}

/// Start a leader, letting `setup` change its config on the server's
/// thread.
pub fn start_server_with_config(setup: impl FnOnce(&mut Config) + Send + 'static) -> u16 {
    start(None, setup)
}

/// Start a server as [`start_server`] does, but with the active expire
/// cycle off, as Redis' tests turn it off with `DEBUG SET-ACTIVE-EXPIRE 0`
/// to see what lookups do with keys that have expired.
pub fn start_server_without_active_expiry(leader_port: Option<u16>) -> u16 {
    start(leader_port, |config| {
        config.active_expire.set_enabled(false);
    })
}

/// Start a leader that drops a replica after `timeout` without progress.
pub fn start_server_with_repl_timeout(timeout: Duration) -> u16 {
    start(None, move |config| {
        config.replication = Rc::new(ReplicationHub::new(timeout));
    })
}

/// Start a leader whose snapshot encodings each wait until `hold` is free.
pub fn start_server_with_encoding_held(hold: Arc<Mutex<()>>) -> u16 {
    start(None, move |config| {
        config.replication = Rc::new(ReplicationHub::default().with_encoding_held(hold));
    })
}

/// Start a replica of the server on `leader_port` that gives up on a sync
/// after `timeout` without hearing from the leader.
pub fn start_replica_with_repl_timeout(leader_port: u16, timeout: Duration) -> u16 {
    start(Some(leader_port), move |config| {
        config.replication = Rc::new(ReplicationHub::new(timeout));
    })
}

/// Start a server, a replica of the server on `leader_port` if given,
/// with the replication hub `hub` makes on the server's thread.
pub fn start_server_with_hub(
    leader_port: Option<u16>,
    hub: impl FnOnce() -> ReplicationHub + Send + 'static,
) -> u16 {
    start(leader_port, move |config| {
        config.replication = Rc::new(hub());
    })
}

/// Start a replica of the server on `leader_port` with an AOF in
/// `dir`/`appendonlydir`, fsynced always, whose restarts after a full
/// resync each wait until `hold` is free.
pub fn start_replica_with_aof_restart_held(
    leader_port: u16,
    dir: PathBuf,
    hold: Arc<Mutex<()>>,
) -> u16 {
    start(Some(leader_port), move |config| {
        let (aof, _) =
            AofWriter::setup(&dir, "appendonlydir", "appendonly.aof", AppendFsync::Always).unwrap();
        config.aof.set(Some(Rc::new(aof.with_restart_held(hold))));
    })
}

/// Start a leader, or a replica of the server on `leader_port` if given,
/// with an AOF in `dir`/`appendonlydir` fsynced as `fsync` says, as the
/// binary sets one up.
pub fn start_server_with_aof_dir(
    leader_port: Option<u16>,
    dir: PathBuf,
    fsync: AppendFsync,
) -> u16 {
    start(leader_port, move |config| {
        let (aof, _) = AofWriter::setup(&dir, "appendonlydir", "appendonly.aof", fsync).unwrap();
        config.aof.set(Some(Rc::new(aof)));
    })
}

/// Start a replica of the server on `leader_port` with an AOF in
/// `dir`/`appendonlydir`, fsynced as `fsync` says, whose incr file after
/// each full resync is written through the sink `sink` makes.
pub fn start_replica_with_aof_sink(
    leader_port: u16,
    dir: PathBuf,
    fsync: AppendFsync,
    sink: impl Fn() -> Box<dyn AofSink> + Send + 'static,
) -> u16 {
    start_replica_with_aof_sink_watched(leader_port, dir, fsync, sink).0
}

/// [`start_replica_with_aof_sink`], with what `serve` returns once the
/// server stops on its own: its error, if any, as text.
pub fn start_replica_with_aof_sink_watched(
    leader_port: u16,
    dir: PathBuf,
    fsync: AppendFsync,
    sink: impl Fn() -> Box<dyn AofSink> + Send + 'static,
) -> (u16, oneshot::Receiver<Result<(), String>>) {
    let (served, result) = oneshot::channel();
    let port = start_thread(
        Some(leader_port),
        move |config| {
            let (aof, _) =
                AofWriter::setup(&dir, "appendonlydir", "appendonly.aof", fsync).unwrap();
            config
                .aof
                .set(Some(Rc::new(aof.with_restart_sink(move |_| sink()))));
        },
        false,
        Some(served),
    );
    (port, result)
}

/// Start a leader with the dataset of the AOF in `dir`/`appendonlydir`, as
/// the binary loads it at startup, but logging nothing to it.
pub fn start_server_from_aof(dir: PathBuf) -> u16 {
    start(None, move |config| {
        let (aof, existing) =
            AofWriter::setup(&dir, "appendonlydir", "appendonly.aof", AppendFsync::No).unwrap();
        if let Some(base) = aof.base_path().unwrap() {
            config.dbs.load_rdb(&std::fs::read(base).unwrap()).unwrap();
        }
        let replayed = AofReplayer::new(Rc::clone(&config.dbs))
            .replay(&existing)
            .unwrap();
        config.commandstats.loaded(&replayed);
    })
}

/// Start a leader whose backlog keeps at least `size` bytes.
pub fn start_server_with_backlog(size: usize) -> u16 {
    start_server_with_hub(None, move || {
        let hub = ReplicationHub::default();
        let ttl = hub.backlog_ttl();
        hub.with_backlog(size, ttl)
    })
}

/// Start a leader that limits client input to `limits`.
pub fn start_server_with_input_limits(limits: InputLimits) -> u16 {
    start(None, move |config| config.live.set_input_limits(limits))
}

/// Start a replica of the server on `leader_port` that limits client input
/// to `limits`.
pub fn start_replica_with_input_limits(leader_port: u16, limits: InputLimits) -> u16 {
    start(Some(leader_port), move |config| {
        config.live.set_input_limits(limits);
    })
}

/// Start a server, a replica of the server on `leader_port` if given,
/// that saves its RDB file to `dir`.
pub fn start_server_in(leader_port: Option<u16>, dir: PathBuf) -> u16 {
    start(leader_port, move |config| config.dir = dir)
}

/// Start a replica of the server on `leader_port` that saves its RDB file
/// to `dir`, with what `serve` returns once the server stops on its own:
/// its error, if any, as text.
pub fn start_replica_in_watched(
    leader_port: u16,
    dir: PathBuf,
) -> (u16, oneshot::Receiver<Result<(), String>>) {
    let (served, result) = oneshot::channel();
    let port = start_thread(
        Some(leader_port),
        move |config| config.dir = dir,
        false,
        Some(served),
    );
    (port, result)
}

/// Start a leader with the dataset of the RDB file in `dir`, as the binary
/// loads it at startup, and saving to it.
pub fn start_server_from_rdb(dir: PathBuf) -> u16 {
    start(None, move |config| {
        config.dbs = Databases::from_path(Some(&dir), Some("dump.rdb"), 16, true).unwrap();
        config.dir = dir;
    })
}

/// Start a server, a replica of the server on `leader_port` if given,
/// letting `setup` change its config on the server's thread.
pub fn start_server_with(
    leader_port: Option<u16>,
    setup: impl FnOnce(&mut Config) + Send + 'static,
) -> u16 {
    start(leader_port, setup)
}

/// Start a leader whose thread keeps running its tasks after `serve`
/// returns, as a caller embedding the server might, until the test that
/// started it ends.
pub fn start_server_kept_running() -> u16 {
    start_thread(None, |_| {}, true, None)
}

/// Start a server, letting `setup` change its config on the server's thread.
fn start(leader_port: Option<u16>, setup: impl FnOnce(&mut Config) + Send + 'static) -> u16 {
    start_thread(leader_port, setup, false, None)
}

thread_local! {
    /// A sender for each server this thread started, whose server stops
    /// once it is dropped: when the thread exits, as each test's thread
    /// does once the test ends, pass or fail. Otherwise a replica would
    /// outlive its test, and once the test's fake leader or proxy closed,
    /// reconnect every second to its port, which a later test may bind
    /// again, in this process or in another test process running at the
    /// same time. It would then sync from that
    /// test's server, which would count it in `WAIT` and in its snapshots,
    /// or take the connection that test's fake leader or proxy waits for.
    static SERVERS: RefCell<Vec<oneshot::Sender<()>>> = const { RefCell::new(Vec::new()) };
}

/// The config each server here starts with, before its test's changes:
/// for the server on `port`, a replica of the server on `leader_port` if
/// given, its files in `dir`.
pub fn server_config(port: u16, leader_port: Option<u16>, dir: &Path) -> Config {
    let dbs = Rc::new(Databases::default());
    let mut config = Config::new(
        port,
        None,
        None,
        AofOptions::default(),
        dbs,
        leader_port.map(|p| format!("127.0.0.1 {p}")),
    );
    // No `save` rules, as `--save ""`, so a `SHUTDOWN` or `FLUSHALL`
    // writes no RDB file in the working directory unless a test sets one.
    config.live.set_save_rules(Vec::new());
    config.dir = dir.to_path_buf();
    config
}

/// [`start`], which keeps running the server's tasks after `serve`
/// returns if `kept`, and sends what it returned to `served`, if given.
fn start_thread(
    leader_port: Option<u16>,
    setup: impl FnOnce(&mut Config) + Send + 'static,
    kept: bool,
    served: Option<oneshot::Sender<Result<(), String>>>,
) -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    let (stop_tx, stop) = oneshot::channel();
    SERVERS.with_borrow_mut(|servers| servers.push(stop_tx));

    std::thread::spawn(move || {
        let runtime = redis_rs::command_runtime().unwrap();
        LocalSet::new().block_on(&runtime, async move {
            let listener = TcpListener::from_std(listener).unwrap();
            // A directory of its own, removed once it stops, for the RDB
            // file a replica writes for each full sync, unless a test sets
            // one.
            let dir = tempfile::tempdir().unwrap();
            let mut config = server_config(port, leader_port, dir.path());
            setup(&mut config);
            start_following(&config).unwrap();
            let run = async {
                let result = serve(listener, config, io_threads()).await;
                if let Some(served) = served {
                    let _ = served.send(result.map_err(|e| e.to_string()));
                }
                if kept {
                    std::future::pending::<()>().await;
                }
            };
            // Once this returns, the `LocalSet` drops its tasks, which
            // closes every socket and stops a replica's reconnects.
            tokio::select! {
                () = run => {}
                _ = stop => {}
            }
            drop(dir);
        });
    });
    port
}

/// I/O threads for test servers: `REDIS_RS_TEST_IO_THREADS`, or 1. Run the
/// suite again with it set to cover the threaded socket path.
fn io_threads() -> usize {
    std::env::var("REDIS_RS_TEST_IO_THREADS").map_or(1, |n| n.parse().expect("a thread count"))
}

/// Forward replicas' links on a new port to `target`, each once it takes
/// a permit from `gate`. Notifying `cut` closes every link open so far;
/// new ones are still accepted.
///
/// `free_port` can hand a server started elsewhere, by a test binary or
/// another process, a port that the proxy, binding port 0, takes before
/// that server binds it. The server's start-up probe then connects here,
/// and also sends `PING` first. So the proxy answers the `PING` itself,
/// and forwards a connection, taking a permit, only once the replica's
/// `REPLCONF` follows; the probe goes on with `CONFIG GET`, and is
/// dropped. The target is sent a `PING` of its own, whose reply is
/// dropped, so it sees the replica's whole handshake. An error reply to
/// that `PING`, such as a loading target's, is not passed on, so a replica
/// behind the proxy does not retry its `PING` as it would on a direct link;
/// its `REPLCONF` likely fails instead, and it reconnects, taking another
/// permit. A permit is given back if the target can't be reached.
pub async fn proxy(target: u16, cut: Arc<Notify>, gate: Arc<Semaphore>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (mut inbound, _) = listener.accept().await.unwrap();
            let (cut, gate) = (Arc::clone(&cut), Arc::clone(&gate));
            tokio::spawn(async move {
                let notified = cut.notified();
                let ping = encode(&["PING"]);
                let replconf: &[u8] = b"*3\r\n$8\r\nREPLCONF";
                let mut got = vec![0; ping.len()];
                if inbound.read_exact(&mut got).await.is_err() || got != ping {
                    return;
                }
                if inbound.write_all(b"+PONG\r\n").await.is_err() {
                    return;
                }
                let mut next = vec![0; replconf.len()];
                if inbound.read_exact(&mut next).await.is_err() || next != replconf {
                    return;
                }
                // Dropped, so given back, if the target can't be reached.
                let permit = gate.acquire().await.unwrap();
                let Ok(mut outbound) = TcpStream::connect(("127.0.0.1", target)).await else {
                    return;
                };
                if outbound.write_all(&ping).await.is_err() {
                    return;
                }
                // The reply to the proxy's `PING`, a single line.
                let mut byte = [0];
                while byte != *b"\n" {
                    if outbound.read_exact(&mut byte).await.is_err() {
                        return;
                    }
                }
                if outbound.write_all(&next).await.is_err() {
                    return;
                }
                permit.forget();
                tokio::select! {
                    _ = copy_bidirectional(&mut inbound, &mut outbound) => {}
                    () = notified => {}
                }
            });
        }
    });
    port
}

/// How long a client waits for bytes before the test fails.
const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// A connection that sends commands and reads one complete reply at a time,
/// or exact bytes for tests about the wire format.
pub struct Client {
    stream: Socket,
    /// Bytes read but not yet returned.
    buf: Vec<u8>,
}

impl From<TcpStream> for Client {
    fn from(stream: TcpStream) -> Self {
        Self {
            stream: Socket::Tcp(stream),
            buf: Vec::new(),
        }
    }
}

impl From<tokio_rustls::client::TlsStream<TcpStream>> for Client {
    fn from(stream: tokio_rustls::client::TlsStream<TcpStream>) -> Self {
        Self {
            stream: Socket::Tls(Box::new(stream)),
            buf: Vec::new(),
        }
    }
}

impl From<UnixStream> for Client {
    fn from(stream: UnixStream) -> Self {
        Self {
            stream: Socket::Unix(stream),
            buf: Vec::new(),
        }
    }
}

impl Client {
    pub async fn connect(port: u16) -> Self {
        TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap()
            .into()
    }

    /// A client on the Unix socket at `path`, once the server listens on it.
    pub async fn connect_unix(path: &Path) -> Self {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(stream) = UnixStream::connect(path).await {
                return stream.into();
            }
            assert!(
                Instant::now() < deadline,
                "never listened on {}",
                path.display()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Send one command without reading its reply.
    pub async fn send(&mut self, parts: &[&str]) {
        self.raw_write(&encode(parts)).await;
    }

    /// Send several commands in one write, as a pipeline.
    pub async fn send_many(&mut self, commands: &[&[&str]]) {
        let bytes: Vec<u8> = commands.iter().flat_map(|parts| encode(parts)).collect();
        self.raw_write(&bytes).await;
    }

    pub async fn raw_write(&mut self, bytes: &[u8]) {
        self.try_raw_write(bytes).await.unwrap();
    }

    /// Write `bytes`, returning the failure if the server closes the
    /// connection before it has read them all.
    pub async fn try_raw_write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.stream.write_all(bytes).await?;
        // What a TLS stream holds of them.
        self.stream.flush().await
    }

    /// Close the sending side, so the server reads end of input, while
    /// replies can still be read.
    pub async fn shutdown_write(&mut self) {
        self.stream.shutdown().await.unwrap();
    }

    /// The port of the server this connection is to, so a test can open
    /// another connection to it.
    pub fn peer_port(&self) -> u16 {
        match &self.stream {
            Socket::Tcp(stream) => stream.peer_addr().unwrap().port(),
            Socket::Unix(_) => panic!("a Unix socket has no port"),
            Socket::Tls(stream) => stream.get_ref().0.peer_addr().unwrap().port(),
        }
    }

    /// This connection's ID, as `CLIENT ID` gives it.
    pub async fn id(&mut self) -> i64 {
        match self.call(&["CLIENT", "ID"]).await {
            Value::Integer(id) => id,
            other => panic!("CLIENT ID replied {other:?}"),
        }
    }

    /// Wait until the client with ID `id` is blocked in a command, as
    /// `CLIENT LIST` shows with the `b` flag, so a test can act on it
    /// once its wait is in place rather than after a guessed delay.
    pub async fn wait_until_blocked(&mut self, id: i64) {
        let deadline = Instant::now() + REPLY_TIMEOUT;
        loop {
            let Value::Bulk(line) = self.call(&["CLIENT", "LIST", "ID", &id.to_string()]).await
            else {
                panic!("CLIENT LIST did not reply with a bulk string");
            };
            let blocked = line
                .split_whitespace()
                .find_map(|field| field.strip_prefix("flags="))
                .is_some_and(|flags| flags.contains('b'));
            if blocked {
                return;
            }
            assert!(Instant::now() < deadline, "client {id} never blocked");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Send one command and return its reply.
    pub async fn call(&mut self, parts: &[&str]) -> Value {
        self.send(parts).await;
        self.reply().await
    }

    /// Read exactly one complete reply.
    pub async fn reply(&mut self) -> Value {
        let deadline = Instant::now() + REPLY_TIMEOUT;
        loop {
            if let Some(len) = frame_len(&self.buf) {
                let frame: Vec<u8> = self.buf.drain(..len).collect();
                return resp::Decoder::new(BufReader::new(&frame[..]))
                    .decode()
                    .unwrap_or_else(|e| panic!("{e}: {:?}", String::from_utf8_lossy(&frame)));
            }
            self.fill(deadline).await;
        }
    }

    /// Read the next `n` replies.
    pub async fn replies(&mut self, n: usize) -> Vec<Value> {
        let mut replies = Vec::with_capacity(n);
        for _ in 0..n {
            replies.push(self.reply().await);
        }
        replies
    }

    /// Read exactly `n` bytes, failing once none arrive for
    /// `REPLY_TIMEOUT`, so that a long read on a loaded machine has as long
    /// as it keeps making progress.
    pub async fn read_exact(&mut self, n: usize) -> Vec<u8> {
        self.read_exact_within(n, REPLY_TIMEOUT).await
    }

    /// Like [`read_exact`](Self::read_exact), failing only once no bytes
    /// arrive for `limit`, for a reply that may take a while to start on a
    /// loaded machine.
    pub async fn read_exact_within(&mut self, n: usize, limit: Duration) -> Vec<u8> {
        while self.buf.len() < n {
            self.fill(Instant::now() + limit).await;
        }
        self.buf.drain(..n).collect()
    }

    /// Read exactly as many bytes as `expected` has, and check they match.
    pub async fn expect_raw(&mut self, expected: impl AsRef<[u8]>) {
        let expected = expected.as_ref();
        let got = self.read_exact(expected.len()).await;
        assert_eq!(
            String::from_utf8_lossy(&got),
            String::from_utf8_lossy(expected)
        );
        assert_eq!(got, expected);
    }

    /// Read until `needle` appears, and return everything read up to and
    /// including it.
    pub async fn read_until(&mut self, needle: &[u8]) -> Vec<u8> {
        self.read_until_within(needle, REPLY_TIMEOUT).await
    }

    /// Like [`read_until`](Self::read_until), failing only after `limit`,
    /// for what may take a while to come on a loaded machine.
    pub async fn read_until_within(&mut self, needle: &[u8], limit: Duration) -> Vec<u8> {
        let deadline = Instant::now() + limit;
        loop {
            if let Some(i) = self.buf.windows(needle.len()).position(|w| w == needle) {
                return self.buf.drain(..i + needle.len()).collect();
            }
            self.fill(deadline).await;
        }
    }

    /// Without waiting, whether any bytes have arrived beyond those
    /// returned so far: `Ok(n)` with how many, or a `WouldBlock` error.
    pub fn try_read(&mut self) -> std::io::Result<usize> {
        if self.buf.is_empty() {
            self.buf.reserve(16 * 1024);
            match &self.stream {
                Socket::Tcp(stream) => stream.try_read_buf(&mut self.buf),
                Socket::Unix(stream) => stream.try_read_buf(&mut self.buf),
                Socket::Tls(_) => panic!("a TLS stream is read only by waiting"),
            }
        } else {
            Ok(self.buf.len())
        }
    }

    /// Read and discard at most one chunk of up to 16 KiB, for a reader
    /// that takes data slowly. Fail after `wait`. `Ok(0)` is a close.
    pub async fn read_some(&mut self, wait: Duration) -> std::io::Result<usize> {
        if !self.buf.is_empty() {
            return Ok(self.buf.drain(..).len());
        }
        let mut chunk = vec![0; 16 * 1024];
        timeout_at(Instant::now() + wait, self.stream.read(&mut chunk))
            .await
            .expect("no bytes and no close")
    }

    /// Check that nothing beyond the replies read so far has arrived: an
    /// `ECHO` sent now must get the very next bytes. Its marker cannot be
    /// mistaken for a reply a test expects, such as a second `+PONG`.
    pub async fn finish(mut self) {
        self.send(&["ECHO", "end-of-test"]).await;
        self.expect_raw("$11\r\nend-of-test\r\n").await;
    }

    /// Up to `n` bytes: fewer if the connection closes or fails first,
    /// or `wait` passes.
    pub async fn read_up_to(&mut self, n: usize, wait: Duration) -> Vec<u8> {
        let deadline = Instant::now() + wait;
        while self.buf.len() < n {
            self.buf.reserve(n - self.buf.len());
            match timeout_at(deadline, self.stream.read_buf(&mut self.buf)).await {
                Ok(Ok(0) | Err(_)) | Err(_) => break,
                Ok(Ok(_)) => {}
            }
        }
        let end = self.buf.len().min(n);
        self.buf.drain(..end).collect()
    }

    /// The certificate the server showed, for a TLS client.
    pub fn tls_peer_certificate(&self) -> Vec<u8> {
        match &self.stream {
            Socket::Tls(stream) => stream.get_ref().1.peer_certificates().unwrap()[0].to_vec(),
            _ => panic!("not a TLS client"),
        }
    }

    /// The TLS version agreed on, for a TLS client.
    pub fn tls_version(&self) -> rustls::ProtocolVersion {
        match &self.stream {
            Socket::Tls(stream) => stream.get_ref().1.protocol_version().unwrap(),
            _ => panic!("not a TLS client"),
        }
    }

    /// Read until the server closes the connection, failing after 10
    /// seconds. Return everything read, and how the connection ended: an
    /// error means a reset rather than a clean close.
    pub async fn read_to_close(&mut self) -> (Vec<u8>, std::io::Result<()>) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            self.buf.reserve(64 * 1024);
            let end = match timeout_at(deadline, self.stream.read_buf(&mut self.buf))
                .await
                .expect("the server kept the connection open")
            {
                Ok(0) => Ok(()),
                Err(e) => Err(e),
                Ok(_) => continue,
            };
            return (std::mem::take(&mut self.buf), end);
        }
    }

    /// Read more bytes into the buffer, failing at `deadline` or on close.
    async fn fill(&mut self, deadline: Instant) {
        self.buf.reserve(16 * 1024);
        let n = timeout_at(deadline, self.stream.read_buf(&mut self.buf))
            .await
            .unwrap_or_else(|_| panic!("timed out with {:?}", String::from_utf8_lossy(&self.buf)))
            .unwrap();
        assert_ne!(n, 0, "closed with {:?}", String::from_utf8_lossy(&self.buf));
    }
}

/// A [`Client`]'s socket: TCP, or the server's Unix socket.
enum Socket {
    Tcp(TcpStream),
    Unix(UnixStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl AsyncRead for Socket {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Socket::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            Socket::Unix(s) => Pin::new(s).poll_read(cx, buf),
            Socket::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Socket::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            Socket::Unix(s) => Pin::new(s).poll_write(cx, buf),
            Socket::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Socket::Tcp(s) => Pin::new(s).poll_flush(cx),
            Socket::Unix(s) => Pin::new(s).poll_flush(cx),
            Socket::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Socket::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            Socket::Unix(s) => Pin::new(s).poll_shutdown(cx),
            Socket::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// `parts` as a RESP command.
pub fn encode(parts: &[&str]) -> Vec<u8> {
    resp::encode_slice(parts)
}

/// What a replica's `REPLCONF ACK <offset>` holds after its array length,
/// to read for it: a replica with an AOF follows the offset with a
/// `FACK`, which makes the array longer.
pub fn ack(offset: &str) -> Vec<u8> {
    let frame = encode(&["REPLCONF", "ACK", offset]);
    let header = frame.iter().position(|&b| b == b'\n').unwrap() + 1;
    frame[header..].to_vec()
}

/// The length of the complete RESP frame at the start of `buf`, if any.
fn frame_len(buf: &[u8]) -> Option<usize> {
    let line = buf.windows(2).position(|w| w == b"\r\n")?;
    let mut len = line + 2;
    match buf[0] {
        b'$' | b'*' => {
            let header: i64 = std::str::from_utf8(buf.get(1..line)?).ok()?.parse().ok()?;
            if buf[0] == b'$' {
                if let Ok(n) = usize::try_from(header) {
                    len = len.checked_add(n)?.checked_add(2)?;
                }
            } else {
                for _ in 0..header.max(0) {
                    len += frame_len(&buf[len..])?;
                }
            }
        }
        _ => {}
    }
    (buf.len() >= len).then_some(len)
}

pub fn ok() -> Value {
    simple("OK")
}

/// A simple string reply, such as `+QUEUED`.
pub fn simple(s: &str) -> Value {
    Value::String(s.to_owned())
}

pub fn bulk(s: &str) -> Value {
    Value::Bulk(s.to_owned())
}

pub fn int(n: i64) -> Value {
    Value::Integer(n)
}

/// An error reply, without its leading `-`.
pub fn err(s: &str) -> Value {
    Value::Error(s.to_owned())
}

pub fn array(items: Vec<Value>) -> Value {
    Value::Array(items)
}
