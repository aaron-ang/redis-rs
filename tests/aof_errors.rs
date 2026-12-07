//! What the server does while its AOF cannot be written, as in Redis:
//! the unwritten bytes stay buffered and writes get `MISCONF` until a
//! retry succeeds.

mod common;

use std::{
    io::{self, Write},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use resp::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use redis_rs::{AofSink, AofWriter, AppendFsync};

const MISCONF: &str = "-MISCONF Errors writing to the AOF file: No space left on device\r\n";

/// An AOF that takes `budget` more bytes, then fails as a full disk does.
#[derive(Clone)]
struct FlakySink {
    bytes: Arc<Mutex<Vec<u8>>>,
    budget: Arc<AtomicUsize>,
}

impl FlakySink {
    fn new() -> Self {
        Self {
            bytes: Arc::default(),
            budget: Arc::new(AtomicUsize::new(usize::MAX)),
        }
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
    writer.append(set.as_bytes()).unwrap();
    assert!(writer.check().is_err());
    writer.append(incr.as_bytes()).unwrap();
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
    let err = writer
        .append(frame(&["SET", "a", "1"]).as_bytes())
        .unwrap_err();
    assert_eq!(format!("-{err}\r\n"), MISCONF);

    sink.allow(usize::MAX);
    writer.check().unwrap();
    assert_eq!(sink.contents(), frame(&["SET", "a", "1"]));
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
