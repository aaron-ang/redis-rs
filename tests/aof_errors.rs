//! What the server does while its AOF cannot be written, as in Redis:
//! the unwritten bytes stay buffered and writes get `MISCONF` until a
//! retry succeeds.

mod common;

use std::{
    io::{self, Write},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use resp::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use redis_rs::{AofSink, AofWriter, AppendFsync};

const MISCONF: &str = "-MISCONF Errors writing to the AOF file: No space left on device\r\n";

/// An AOF that takes `budget` more bytes, then fails as a full disk does,
/// and whose fsync fails while `sync_fails` is set.
#[derive(Clone)]
struct FlakySink {
    bytes: Arc<Mutex<Vec<u8>>>,
    budget: Arc<AtomicUsize>,
    sync_fails: Arc<AtomicBool>,
    syncs: Arc<AtomicUsize>,
    writes: Arc<AtomicUsize>,
}

impl FlakySink {
    fn new() -> Self {
        Self {
            bytes: Arc::default(),
            budget: Arc::new(AtomicUsize::new(usize::MAX)),
            sync_fails: Arc::default(),
            syncs: Arc::default(),
            writes: Arc::default(),
        }
    }

    fn fail_sync(&self, fail: bool) {
        self.sync_fails.store(fail, Ordering::SeqCst);
    }

    /// Fsyncs attempted so far, failed or not.
    fn syncs(&self) -> usize {
        self.syncs.load(Ordering::SeqCst)
    }

    /// Writes attempted so far, failed or not.
    fn writes(&self) -> usize {
        self.writes.load(Ordering::SeqCst)
    }

    /// Take `budget` more bytes, then fail; `usize::MAX` never fails.
    fn allow(&self, budget: usize) {
        self.budget.store(budget, Ordering::SeqCst);
    }

    fn contents(&self) -> String {
        String::from_utf8(self.bytes.lock().unwrap().clone()).unwrap()
    }
}

impl Write for FlakySink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        let budget = self.budget.load(Ordering::SeqCst);
        let n = budget.min(buf.len());
        if n == 0 {
            // ENOSPC
            return Err(io::Error::from_raw_os_error(28));
        }
        if budget != usize::MAX {
            self.budget.store(budget - n, Ordering::SeqCst);
        }
        self.bytes.lock().unwrap().extend_from_slice(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl AofSink for FlakySink {
    fn sync_data(&mut self) -> io::Result<()> {
        self.syncs.fetch_add(1, Ordering::SeqCst);
        if self.sync_fails.load(Ordering::SeqCst) {
            // ENOSPC, as a full disk can report it at fsync
            return Err(io::Error::from_raw_os_error(28));
        }
        Ok(())
    }
}

fn frame(parts: &[&str]) -> String {
    let value = Value::Array(
        parts
            .iter()
            .map(|s| Value::Bulk((*s).to_string()))
            .collect(),
    );
    String::from_utf8(value.encode()).unwrap()
}

/// Send one command and return its raw reply.
async fn call(stream: &mut TcpStream, parts: &[&str]) -> String {
    stream.write_all(frame(parts).as_bytes()).await.unwrap();
    let mut buf = vec![0u8; 4096];
    let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .expect("no reply")
        .unwrap();
    String::from_utf8_lossy(&buf[..n]).into_owned()
}

fn start(sink: &FlakySink, fsync: AppendFsync) -> u16 {
    let sink = sink.clone();
    common::start_server_with_aof(move || AofWriter::with_sink(sink, fsync))
}

#[test]
fn a_short_write_keeps_the_rest_for_the_retry() {
    let sink = FlakySink::new();
    let writer = AofWriter::with_sink(sink.clone(), AppendFsync::No);
    let set = frame(&["SET", "a", "1"]);
    let incr = frame(&["INCR", "a"]);

    sink.allow(5);
    // Without `always`, the failure is not the command's: it stays buffered.
    writer.append(set.as_bytes());
    writer.flush().unwrap();
    assert!(writer.check().is_err());
    writer.append(incr.as_bytes());
    writer.flush().unwrap();
    assert_eq!(sink.contents(), set[..5]);

    sink.allow(usize::MAX);
    writer.check().unwrap();
    assert_eq!(sink.contents(), format!("{set}{incr}"));
}

#[test]
fn always_reports_a_failed_append() {
    let sink = FlakySink::new();
    let writer = AofWriter::with_sink(sink.clone(), AppendFsync::Always);
    sink.allow(0);
    writer.append(frame(&["SET", "a", "1"]).as_bytes());
    let err = writer.flush().unwrap_err();
    assert_eq!(format!("-{err}\r\n"), MISCONF);

    sink.allow(usize::MAX);
    writer.check().unwrap();
    assert_eq!(sink.contents(), frame(&["SET", "a", "1"]));
}

#[test]
fn always_retries_a_failed_fsync_until_it_succeeds() {
    let sink = FlakySink::new();
    let writer = AofWriter::with_sink(sink.clone(), AppendFsync::Always);
    let set = frame(&["SET", "a", "1"]);

    sink.fail_sync(true);
    // Written in full, but not durable: the reply must not say it is.
    writer.append(set.as_bytes());
    let err = writer.flush().unwrap_err();
    assert_eq!(format!("-{err}\r\n"), MISCONF);
    assert_eq!(sink.contents(), set);
    assert_eq!(sink.syncs(), 1);

    // Each retry fsyncs again, without writing the bytes twice. A flush
    // for the frame retries too, though nothing is buffered: another
    // client's flush may have written it.
    assert!(writer.check().is_err());
    assert_eq!(sink.syncs(), 2);
    assert!(writer.flush_to(1).is_err());
    assert_eq!(sink.syncs(), 3);
    // A flush that owes nothing does no I/O, even while the AOF fails.
    writer.flush_to(0).unwrap();
    assert_eq!(sink.syncs(), 3);
    sink.fail_sync(false);
    writer.check().unwrap();
    assert_eq!(sink.syncs(), 4);
    writer.check().unwrap();
    writer.flush_to(1).unwrap();
    assert_eq!(sink.syncs(), 4);
    assert_eq!(sink.contents(), set);
}

#[test]
fn a_flush_owes_only_the_frames_up_to_its_mark() {
    let sink = FlakySink::new();
    let writer = AofWriter::with_sink(sink.clone(), AppendFsync::Always);
    writer.append(frame(&["SET", "a", "1"]).as_bytes());
    let first = writer.appended();
    writer.flush_to(first).unwrap();
    assert_eq!((sink.writes(), sink.syncs()), (1, 1));

    sink.fail_sync(true);
    writer.append(frame(&["SET", "b", "2"]).as_bytes());
    // The first frame is durable; only the second one's owner sees the error.
    writer.flush_to(first).unwrap();
    assert_eq!((sink.writes(), sink.syncs()), (1, 1));
    assert!(writer.flush_to(writer.appended()).is_err());
    assert_eq!(sink.syncs(), 2);
    writer.flush_to(first).unwrap();
    assert_eq!(sink.syncs(), 2);
}

#[tokio::test]
async fn reads_do_no_aof_io_while_it_fails() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

    assert_eq!(call(&mut client, &["SET", "a", "1"]).await, "+OK\r\n");
    sink.fail_sync(true);
    assert_eq!(call(&mut client, &["SET", "b", "2"]).await, MISCONF);
    let syncs = sink.syncs();
    for _ in 0..5 {
        assert_eq!(call(&mut client, &["GET", "a"]).await, "$1\r\n1\r\n");
    }
    // Only the once-a-second retry may have run meanwhile.
    assert!(sink.syncs() <= syncs + 1, "{} fsyncs", sink.syncs() - syncs);
}

#[tokio::test]
async fn a_replica_syncs_once_the_leaders_aof_recovers() {
    let sink = FlakySink::new();
    let leader = start(&sink, AppendFsync::No);
    let mut client = TcpStream::connect(("127.0.0.1", leader)).await.unwrap();
    assert_eq!(call(&mut client, &["SET", "a", "1"]).await, "+OK\r\n");
    sink.allow(0);
    assert_eq!(call(&mut client, &["SET", "b", "2"]).await, "+OK\r\n");

    // Its handshake PING gets MISCONF until the leader's retry succeeds.
    let replica = common::start_server(Some(leader));
    tokio::time::sleep(Duration::from_millis(200)).await;
    sink.allow(usize::MAX);

    // A write streams to the replica once its handshake is done.
    let mut reader = TcpStream::connect(("127.0.0.1", replica)).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert_eq!(call(&mut client, &["SET", "c", "3"]).await, "+OK\r\n");
        tokio::time::sleep(Duration::from_millis(50)).await;
        if call(&mut reader, &["GET", "c"]).await == "$1\r\n3\r\n" {
            break;
        }
        assert!(Instant::now() < deadline, "the replica never synced");
    }
}

#[tokio::test]
async fn writes_get_misconf_until_the_aof_can_be_written() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::No);
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

    assert_eq!(call(&mut client, &["SET", "a", "1"]).await, "+OK\r\n");
    assert_eq!(
        call(&mut client, &["SET", "gone", "x", "PX", "1"]).await,
        "+OK\r\n"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;

    sink.allow(0);
    // As in Redis, the write that fails is applied and stays buffered.
    assert_eq!(call(&mut client, &["SET", "d", "4"]).await, "+OK\r\n");
    // Reads still work, and the `DEL` for a key found expired queues
    // behind the buffered write.
    assert_eq!(call(&mut client, &["GET", "gone"]).await, "$-1\r\n");
    assert_eq!(call(&mut client, &["GET", "d"]).await, "$1\r\n4\r\n");

    assert_eq!(call(&mut client, &["SET", "b", "2"]).await, MISCONF);
    assert_eq!(call(&mut client, &["DEL", "a"]).await, MISCONF);
    assert_eq!(call(&mut client, &["PING"]).await, MISCONF);
    assert_eq!(call(&mut client, &["GET", "a"]).await, "$1\r\n1\r\n");

    assert_eq!(call(&mut client, &["MULTI"]).await, "+OK\r\n");
    assert_eq!(call(&mut client, &["SET", "b", "2"]).await, MISCONF);
    assert_eq!(
        call(&mut client, &["EXEC"]).await,
        "-EXECABORT Transaction discarded because of previous errors.\r\n"
    );

    sink.allow(usize::MAX);
    assert_eq!(call(&mut client, &["SET", "c", "3"]).await, "+OK\r\n");
    assert_eq!(call(&mut client, &["GET", "b"]).await, "$-1\r\n");

    let contents = sink.contents();
    let tail = [
        frame(&["SET", "d", "4"]),
        frame(&["DEL", "gone"]),
        frame(&["SET", "c", "3"]),
    ]
    .concat();
    // Between them is only the `SET gone x PXAT <ms>` frame.
    let middle = contents
        .strip_prefix(&frame(&["SET", "a", "1"]))
        .and_then(|rest| rest.strip_suffix(&tail))
        .unwrap_or_else(|| panic!("{contents:?}"));
    assert!(
        middle.starts_with("*5\r\n$3\r\nSET\r\n$4\r\ngone\r\n$1\r\nx\r\n$4\r\nPXAT\r\n"),
        "{contents:?}"
    );
    assert_eq!(middle.matches("\r\n").count(), 11, "{contents:?}");
}

#[tokio::test]
async fn exec_is_discarded_when_the_aof_fails_after_queuing() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::No);
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut other = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

    assert_eq!(call(&mut client, &["MULTI"]).await, "+OK\r\n");
    assert_eq!(call(&mut client, &["SET", "a", "1"]).await, "+QUEUED\r\n");
    sink.allow(0);
    assert_eq!(call(&mut other, &["SET", "b", "2"]).await, "+OK\r\n");
    assert_eq!(
        call(&mut client, &["EXEC"]).await,
        format!(
            "-EXECABORT Transaction discarded because of: {}",
            &MISCONF[1..]
        )
    );
    assert_eq!(call(&mut client, &["GET", "a"]).await, "$-1\r\n");
}

#[tokio::test]
async fn buffered_writes_land_without_another_command() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::No);
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

    sink.allow(0);
    assert_eq!(call(&mut client, &["SET", "a", "1"]).await, "+OK\r\n");
    sink.allow(usize::MAX);

    let deadline = Instant::now() + Duration::from_secs(10);
    while sink.contents() != frame(&["SET", "a", "1"]) {
        assert!(Instant::now() < deadline, "never retried");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn always_replies_misconf_to_the_write_that_failed() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

    sink.allow(0);
    assert_eq!(call(&mut client, &["SET", "a", "1"]).await, MISCONF);
    sink.allow(usize::MAX);
    assert_eq!(call(&mut client, &["SET", "b", "2"]).await, "+OK\r\n");
    assert_eq!(
        sink.contents(),
        [frame(&["SET", "a", "1"]), frame(&["SET", "b", "2"])].concat()
    );
}

#[test]
fn appends_are_written_together_at_the_flush() {
    let sink = FlakySink::new();
    let writer = AofWriter::with_sink(sink.clone(), AppendFsync::Always);
    let set = frame(&["SET", "a", "1"]);
    let incr = frame(&["INCR", "a"]);

    writer.append(set.as_bytes());
    writer.append(incr.as_bytes());
    assert_eq!((sink.writes(), sink.syncs()), (0, 0));
    writer.flush().unwrap();
    assert_eq!((sink.writes(), sink.syncs()), (1, 1));
    assert_eq!(sink.contents(), format!("{set}{incr}"));

    // Nothing buffered, nothing to write or fsync.
    writer.flush().unwrap();
    assert_eq!((sink.writes(), sink.syncs()), (1, 1));
}

/// Send `commands` in one write, and check that the replies are `expected`.
async fn pipeline(stream: &mut TcpStream, commands: &[&[&str]], expected: &str) {
    let request: String = commands.iter().map(|parts| frame(parts)).collect();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut replies = String::new();
    let mut buf = vec![0u8; 64 * 1024];
    while replies.len() < expected.len() {
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .expect("no reply")
            .unwrap();
        assert!(n > 0, "connection closed");
        replies.push_str(&String::from_utf8_lossy(&buf[..n]));
    }
    assert_eq!(replies, expected);
}

#[tokio::test]
async fn a_pipelined_batch_is_written_and_fsynced_once() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

    let keys: Vec<String> = (0..100).map(|i| format!("k{i}")).collect();
    let commands: Vec<[&str; 3]> = keys.iter().map(|k| ["SET", k, "v"]).collect();
    let commands: Vec<&[&str]> = commands.iter().map(|c| &c[..]).collect();
    pipeline(&mut client, &commands, &"+OK\r\n".repeat(commands.len())).await;

    // One write per batch the server read, not one per command. The
    // pipeline may arrive in a few reads, but far fewer than 100.
    let expected: String = commands.iter().map(|parts| frame(parts)).collect();
    assert_eq!(sink.contents(), expected);
    assert!(sink.writes() < 10, "{} writes", sink.writes());
    assert!(sink.syncs() < 10, "{} fsyncs", sink.syncs());
}

#[tokio::test]
async fn always_replies_misconf_to_each_write_of_a_failed_batch() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

    assert_eq!(call(&mut client, &["SET", "a", "0"]).await, "+OK\r\n");
    sink.allow(0);
    // The reads keep their replies; the writes, applied but not durable,
    // get the error, also inside EXEC. The failure is found when the batch
    // is flushed, so its PING still gets PONG.
    pipeline(
        &mut client,
        &[
            &["SET", "a", "1"],
            &["GET", "a"],
            &["MULTI"],
            &["INCR", "a"],
            &["GET", "a"],
            &["EXEC"],
            &["PING"],
        ],
        &format!(
            "{MISCONF}$1\r\n1\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n{MISCONF}$1\r\n2\r\n+PONG\r\n"
        ),
    )
    .await;
    // Later writes are refused until the AOF can be written.
    assert_eq!(call(&mut client, &["SET", "b", "2"]).await, MISCONF);

    sink.allow(usize::MAX);
    assert_eq!(call(&mut client, &["SET", "b", "2"]).await, "+OK\r\n");
    assert_eq!(
        sink.contents(),
        [
            frame(&["SET", "a", "0"]),
            frame(&["SET", "a", "1"]),
            frame(&["INCR", "a"]),
            frame(&["SET", "b", "2"]),
        ]
        .concat()
    );
}
