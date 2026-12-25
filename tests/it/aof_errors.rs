//! What the server does while its AOF cannot be written, as in Redis:
//! the unwritten bytes stay buffered and writes get `MISCONF` until a
//! retry succeeds.

use crate::common;

use std::{
    io::{self, Write},
    rc::Rc,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use common::{array, bulk, err, int, ok, simple, Client, Value};

use redis_rs::{AofSink, AofWriter, AppendFsync, ReplicationHub};

const MISCONF: &str = "MISCONF Errors writing to the AOF file: No space left on device";

/// An AOF that takes `budget` more bytes, then fails as a full disk does,
/// and whose fsync fails while `sync_fails` is set.
#[derive(Clone)]
struct FlakySink {
    bytes: Arc<Mutex<Vec<u8>>>,
    budget: Arc<AtomicUsize>,
    sync_fails: Arc<AtomicBool>,
    syncs: Arc<AtomicUsize>,
    writes: Arc<AtomicUsize>,
    /// Writes to fail before the budget applies again.
    failing: Arc<AtomicUsize>,
}

impl FlakySink {
    fn new() -> Self {
        Self {
            bytes: Arc::default(),
            budget: Arc::new(AtomicUsize::new(usize::MAX)),
            sync_fails: Arc::default(),
            syncs: Arc::default(),
            writes: Arc::default(),
            failing: Arc::default(),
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

    /// Fail the next `writes` writes, whatever the budget.
    fn fail_writes(&self, writes: usize) {
        self.failing.store(writes, Ordering::SeqCst);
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
        let failing = self.failing.load(Ordering::SeqCst);
        if failing > 0 {
            self.failing.store(failing - 1, Ordering::SeqCst);
            // ENOSPC
            return Err(io::Error::from_raw_os_error(28));
        }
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
    String::from_utf8(common::encode(parts)).unwrap()
}

/// The `SELECT` that comes before the first write in a database.
fn select(db: usize) -> String {
    frame(&["SELECT", &db.to_string()])
}

fn start(sink: &FlakySink, fsync: AppendFsync) -> u16 {
    let sink = sink.clone();
    common::start_server_with_config(move |config| {
        config
            .aof
            .set(Some(Rc::new(AofWriter::with_sink(sink, fsync))));
        // These tests drop keys that have expired by looking them up, so
        // the active expire cycle must not drop them first.
        config.active_expire.set_enabled(false);
    })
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
    assert_eq!(err.to_string(), MISCONF);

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
    assert_eq!(err.to_string(), MISCONF);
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

/// With `always`, `WAITAOF` counts a write only once its fsync succeeds,
/// even when the write and a `WAITAOF` arrive in one batch.
#[tokio::test]
async fn waitaof_counts_a_write_only_once_it_is_fsynced() {
    let sink = FlakySink::new();
    let mut c = Client::connect(start(&sink, AppendFsync::Always)).await;
    let counts = |local| common::array(vec![int(local), int(0)]);
    sink.fail_sync(true);
    assert_eq!(c.call(&["SET", "k", "v"]).await, err(MISCONF));
    assert_eq!(c.call(&["WAITAOF", "1", "0", "100"]).await, counts(0));
    sink.fail_sync(false);
    c.send_many(&[&["SET", "k", "w"], &["WAITAOF", "1", "0", "0"]])
        .await;
    assert_eq!(c.replies(2).await, vec![ok(), counts(1)]);
}

#[tokio::test]
async fn reads_do_no_aof_io_while_it_fails() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["SET", "a", "1"]).await, ok());
    sink.fail_sync(true);
    assert_eq!(client.call(&["SET", "b", "2"]).await, err(MISCONF));
    let syncs = sink.syncs();
    // Refused while the AOF holds back `SET b`, as Redis would have
    // exited rather than show it, but without retrying the fsync.
    for _ in 0..5 {
        assert_eq!(client.call(&["GET", "a"]).await, err(MISCONF));
    }
    // INFO keyspace counts keys, so it would show `SET b`.
    assert_eq!(client.call(&["INFO", "keyspace"]).await, err(MISCONF));
    // As does `MEMORY STATS`, but not `MEMORY HELP`.
    assert_eq!(client.call(&["MEMORY", "STATS"]).await, err(MISCONF));
    assert!(matches!(
        client.call(&["MEMORY", "HELP"]).await,
        Value::Array(_)
    ));
    // So do the subcommands that read keys, but not `OBJECT HELP`.
    assert_eq!(
        client.call(&["OBJECT", "ENCODING", "b"]).await,
        err(MISCONF)
    );
    assert!(matches!(
        client.call(&["OBJECT", "HELP"]).await,
        Value::Array(_)
    ));
    // Only the once-a-second retry may have run meanwhile.
    assert!(sink.syncs() <= syncs + 1, "{} fsyncs", sink.syncs() - syncs);
    client.finish().await;
}

/// `EXISTS`, `XLEN` and `XREAD COUNT` are reads: the AOF gets nothing for
/// them.
#[tokio::test]
async fn exists_xlen_and_xread_append_nothing() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["SET", "a", "1"]).await, ok());
    assert_eq!(
        client.call(&["XADD", "s", "1-0", "f", "v"]).await,
        bulk("1-0")
    );
    let before = sink.contents();
    assert_eq!(client.call(&["EXISTS", "a", "a", "s"]).await, int(3));
    assert_eq!(client.call(&["XLEN", "s"]).await, int(1));
    let read = client
        .call(&["XREAD", "COUNT", "1", "STREAMS", "s", "0"])
        .await;
    assert!(matches!(read, Value::Array(_)), "{read:?}");
    assert_eq!(client.call(&["SET", "z", "1"]).await, ok());
    assert_eq!(sink.contents(), before + &frame(&["SET", "z", "1"]));
    client.finish().await;
}

#[tokio::test]
async fn a_replica_syncs_once_the_leaders_aof_recovers() {
    let sink = FlakySink::new();
    let leader = start(&sink, AppendFsync::No);
    let mut client = Client::connect(leader).await;
    assert_eq!(client.call(&["SET", "a", "1"]).await, ok());
    sink.allow(0);
    assert_eq!(client.call(&["SET", "b", "2"]).await, ok());

    // Its handshake PING gets MISCONF until the leader's retry succeeds.
    let replica = common::start_server(Some(leader));
    tokio::time::sleep(Duration::from_millis(200)).await;
    sink.allow(usize::MAX);

    // A write streams to the replica once its handshake is done.
    let mut reader = Client::connect(replica).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert_eq!(client.call(&["SET", "c", "3"]).await, ok());
        tokio::time::sleep(Duration::from_millis(50)).await;
        if reader.call(&["GET", "c"]).await == bulk("3") {
            break;
        }
        assert!(Instant::now() < deadline, "the replica never synced");
    }
    client.finish().await;
    reader.finish().await;
}

#[tokio::test]
async fn writes_get_misconf_until_the_aof_can_be_written() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::No);
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["SET", "a", "1"]).await, ok());
    assert_eq!(client.call(&["SET", "gone", "x", "PX", "1"]).await, ok());
    tokio::time::sleep(Duration::from_millis(20)).await;

    sink.allow(0);
    // As in Redis, the write that fails is applied and stays buffered.
    assert_eq!(client.call(&["SET", "d", "4"]).await, ok());
    // Reads still work, and the `DEL` for a key found expired queues
    // behind the buffered write.
    assert_eq!(client.call(&["GET", "gone"]).await, Value::Null);
    assert_eq!(client.call(&["GET", "d"]).await, bulk("4"));

    assert_eq!(client.call(&["SET", "b", "2"]).await, err(MISCONF));
    assert_eq!(client.call(&["DEL", "a"]).await, err(MISCONF));
    assert_eq!(client.call(&["PING"]).await, err(MISCONF));
    assert_eq!(client.call(&["GET", "a"]).await, bulk("1"));

    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["SET", "b", "2"]).await, err(MISCONF));
    assert_eq!(
        client.call(&["EXEC"]).await,
        err("EXECABORT Transaction discarded because of previous errors.")
    );

    sink.allow(usize::MAX);
    assert_eq!(client.call(&["SET", "c", "3"]).await, ok());
    assert_eq!(client.call(&["GET", "b"]).await, Value::Null);

    let contents = sink.contents();
    let tail = [
        frame(&["SET", "d", "4"]),
        frame(&["DEL", "gone"]),
        frame(&["SET", "c", "3"]),
    ]
    .concat();
    // Between them is only the `SET gone x PXAT <ms>` frame.
    let middle = contents
        .strip_prefix(&[select(0), frame(&["SET", "a", "1"])].concat())
        .and_then(|rest| rest.strip_suffix(&tail))
        .unwrap_or_else(|| panic!("{contents:?}"));
    assert!(
        middle.starts_with("*5\r\n$3\r\nSET\r\n$4\r\ngone\r\n$1\r\nx\r\n$4\r\nPXAT\r\n"),
        "{contents:?}"
    );
    assert_eq!(middle.matches("\r\n").count(), 11, "{contents:?}");
    client.finish().await;
}

#[tokio::test]
async fn exec_is_discarded_when_the_aof_fails_after_queuing() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::No);
    let mut client = Client::connect(port).await;
    let mut other = Client::connect(port).await;

    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["SET", "a", "1"]).await, simple("QUEUED"));
    sink.allow(0);
    assert_eq!(other.call(&["SET", "b", "2"]).await, ok());
    assert_eq!(
        client.call(&["EXEC"]).await,
        err(&format!(
            "EXECABORT Transaction discarded because of: {MISCONF}"
        ))
    );
    assert_eq!(client.call(&["GET", "a"]).await, Value::Null);
    client.finish().await;
    other.finish().await;
}

/// As Redis refuses a write for the disk before it checks the client's
/// mode or a pause: a subscribed client's write gets `MISCONF`, and so
/// does an `EXEC` whose queued commands write, at once, during a write
/// pause.
#[tokio::test]
async fn misconf_comes_before_subscribed_mode_and_pauses() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::No);
    let mut client = Client::connect(port).await;
    let mut other = Client::connect(port).await;
    let mut subscriber = Client::connect(port).await;
    let reply = subscriber.call(&["SUBSCRIBE", "ch"]).await;
    assert_eq!(reply, array(vec![bulk("subscribe"), bulk("ch"), int(1)]));

    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["SET", "a", "1"]).await, simple("QUEUED"));
    sink.allow(0);
    assert_eq!(other.call(&["SET", "b", "2"]).await, ok());
    assert_eq!(subscriber.call(&["SET", "k", "v"]).await, err(MISCONF));
    assert_eq!(
        other.call(&["CLIENT", "PAUSE", "100000", "WRITE"]).await,
        ok()
    );
    // Within the reply timeout, far shorter than the pause.
    assert_eq!(
        client.call(&["EXEC"]).await,
        err(&format!(
            "EXECABORT Transaction discarded because of: {MISCONF}"
        ))
    );
    assert_eq!(other.call(&["CLIENT", "UNPAUSE"]).await, ok());
    subscriber.call(&["UNSUBSCRIBE"]).await;
    subscriber.finish().await;
    client.finish().await;
    other.finish().await;
}

#[tokio::test]
async fn buffered_writes_land_without_another_command() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::No);
    let mut client = Client::connect(port).await;

    sink.allow(0);
    assert_eq!(client.call(&["SET", "a", "1"]).await, ok());
    sink.allow(usize::MAX);

    let deadline = Instant::now() + Duration::from_secs(10);
    while sink.contents() != [select(0), frame(&["SET", "a", "1"])].concat() {
        assert!(Instant::now() < deadline, "never retried");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    client.finish().await;
}

#[tokio::test]
async fn always_replies_misconf_to_the_write_that_failed() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;

    sink.allow(0);
    assert_eq!(client.call(&["SET", "a", "1"]).await, err(MISCONF));
    sink.allow(usize::MAX);
    assert_eq!(client.call(&["SET", "b", "2"]).await, ok());
    assert_eq!(
        sink.contents(),
        [
            select(0),
            frame(&["SET", "a", "1"]),
            frame(&["SET", "b", "2"])
        ]
        .concat()
    );
    client.finish().await;
}

/// A RESP3 subscriber may write, as Redis lets it, and its write gets the
/// error its append did.
#[tokio::test]
async fn always_replies_misconf_to_a_resp3_subscribers_write() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;
    client.send(&["HELLO", "3"]).await;
    client.read_until(b"modules\r\n*0\r\n").await;
    client.send(&["SUBSCRIBE", "ch"]).await;
    client
        .expect_raw(">3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n")
        .await;

    sink.allow(0);
    client.send(&["SET", "a", "1"]).await;
    client.expect_raw(format!("-{MISCONF}\r\n")).await;
    sink.allow(usize::MAX);
    client.send(&["SET", "b", "2"]).await;
    client.expect_raw("+OK\r\n").await;
    client.finish().await;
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

#[tokio::test]
async fn a_pipelined_batch_is_written_and_fsynced_once() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;

    let keys: Vec<String> = (0..100).map(|i| format!("k{i}")).collect();
    let commands: Vec<[&str; 3]> = keys.iter().map(|k| ["SET", k, "v"]).collect();
    let commands: Vec<&[&str]> = commands.iter().map(|c| &c[..]).collect();
    client.send_many(&commands).await;
    client.expect_raw("+OK\r\n".repeat(commands.len())).await;

    // One write per batch the server read, not one per command. The
    // pipeline may arrive in a few reads, but far fewer than 100.
    // The first write selects the database, as Redis' first does.
    let expected: String = std::iter::once(select(0))
        .chain(commands.iter().map(|parts| frame(parts)))
        .collect();
    assert_eq!(sink.contents(), expected);
    assert!(sink.writes() < 10, "{} writes", sink.writes());
    assert!(sink.syncs() < 10, "{} fsyncs", sink.syncs());
    client.finish().await;
}

#[tokio::test]
async fn always_replies_misconf_to_each_write_of_a_failed_batch() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["SET", "a", "0"]).await, ok());
    sink.allow(0);
    // The writes, applied but not durable, get the error, and so do the
    // reads that would show them, also inside EXEC. The failure is found
    // when the batch is flushed, so its PING still gets PONG.
    client
        .send_many(&[
            &["SET", "a", "1"],
            &["GET", "a"],
            &["MULTI"],
            &["INCR", "a"],
            &["GET", "a"],
            &["EXEC"],
            &["PING"],
        ])
        .await;
    client
        .expect_raw(format!(
            "-{MISCONF}\r\n-{MISCONF}\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n\
             *2\r\n-{MISCONF}\r\n-{MISCONF}\r\n+PONG\r\n"
        ))
        .await;
    // Later writes are refused until the AOF can be written.
    assert_eq!(client.call(&["SET", "b", "2"]).await, err(MISCONF));

    sink.allow(usize::MAX);
    assert_eq!(client.call(&["SET", "b", "2"]).await, ok());
    assert_eq!(
        sink.contents(),
        [
            select(0),
            frame(&["SET", "a", "0"]),
            frame(&["SET", "a", "1"]),
            frame(&["INCR", "a"]),
            frame(&["SET", "b", "2"]),
        ]
        .concat()
    );
    client.finish().await;
}

#[tokio::test]
async fn always_replies_misconf_only_to_the_exec_replies_sent() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;

    sink.allow(0);
    // The write before `CLIENT REPLY OFF` gets the error; the one after,
    // whose reply is dropped, sends nothing in its place.
    client
        .send_many(&[
            &["MULTI"],
            &["SET", "a", "1"],
            &["CLIENT", "REPLY", "OFF"],
            &["SET", "b", "2"],
            &["EXEC"],
            &["CLIENT", "REPLY", "ON"],
        ])
        .await;
    client
        .expect_raw(format!(
            "+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n-{MISCONF}\r\n+OK\r\n"
        ))
        .await;
    client.finish().await;
}

/// With `always`, a duplicate `XADD` names the entry of the write before
/// it, so when that write cannot be written, it gets the error too.
#[tokio::test]
async fn always_replies_misconf_to_a_duplicate_of_a_failed_xadd() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["PING"]).await, simple("PONG"));
    sink.allow(0);
    let xadd: &[&str] = &["XADD", "s", "IDMP", "p", "i", "*", "f", "v"];
    client.send_many(&[xadd, xadd, &["PING"]]).await;
    client
        .expect_raw(format!("-{MISCONF}\r\n-{MISCONF}\r\n+PONG\r\n"))
        .await;
    client.finish().await;
}

/// With `always`, a `SET ... GET` that writes nothing still replies with
/// the value it read, so when the write before it cannot be written, it
/// gets the error too, as a `GET` would.
#[tokio::test]
async fn always_replies_misconf_to_a_set_get_that_wrote_nothing() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["PING"]).await, simple("PONG"));
    sink.allow(0);
    // Inside EXEC, so both run before the flush whatever reads the
    // server's socket takes.
    assert_eq!(client.call(&["MULTI"]).await, ok());
    assert_eq!(client.call(&["SET", "a", "1"]).await, simple("QUEUED"));
    assert_eq!(
        client.call(&["SET", "a", "ignored", "NX", "GET"]).await,
        simple("QUEUED")
    );
    assert_eq!(
        client.call(&["EXEC"]).await,
        array(vec![err(MISCONF), err(MISCONF)])
    );
    client.finish().await;
}

/// With `always`, a blocked `BLPOP` whose pop cannot be written gets the
/// error, as it would popping at once, and the push that served it too.
#[tokio::test]
async fn a_blocked_blpop_gets_the_error_of_its_pop() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut blocked = Client::connect(port).await;
    let mut writer = Client::connect(port).await;
    let id = blocked.id().await;
    blocked.send(&["BLPOP", "k", "0"]).await;
    writer.wait_until_blocked(id).await;

    sink.allow(0);
    assert_eq!(writer.call(&["RPUSH", "k", "a"]).await, err(MISCONF));
    assert_eq!(blocked.reply().await, err(MISCONF));

    sink.allow(usize::MAX);
    assert_eq!(writer.call(&["PING"]).await, simple("PONG"));
    assert_eq!(writer.call(&["SET", "b", "2"]).await, ok());
    assert_eq!(
        sink.contents(),
        [
            select(0),
            frame(&["RPUSH", "k", "a"]),
            frame(&["LPOP", "k"]),
            frame(&["SET", "b", "2"]),
        ]
        .concat()
    );
    blocked.finish().await;
    writer.finish().await;
}

/// With `always`, a blocked `BLPOP` whose pop was written keeps its element
/// when a write it pipelined after it fails: only that write gets the error.
#[tokio::test]
async fn a_blocked_blpop_keeps_a_logged_pop_when_a_later_write_fails() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut blocked = Client::connect(port).await;
    let mut writer = Client::connect(port).await;
    let id = blocked.id().await;
    blocked
        .send_many(&[&["BLPOP", "k", "0"], &["SET", "b", "2"]])
        .await;
    writer.wait_until_blocked(id).await;

    let logged = [
        select(0),
        frame(&["RPUSH", "k", "a"]),
        frame(&["LPOP", "k"]),
    ]
    .concat();
    sink.allow(logged.len());
    assert_eq!(writer.call(&["RPUSH", "k", "a"]).await, int(1));
    assert_eq!(
        blocked.replies(2).await,
        [Value::Array(vec![bulk("k"), bulk("a")]), err(MISCONF)]
    );
    assert_eq!(sink.contents(), logged);

    sink.allow(usize::MAX);
    blocked.finish().await;
    writer.finish().await;
}

/// As above, for a `BLPOP` that dropped an expired key before it blocked,
/// whether its `DEL` was written then or only with its pop.
#[tokio::test]
async fn a_blocked_blpop_keeps_a_logged_pop_after_an_expiry_del() {
    for del_written_first in [true, false] {
        let sink = FlakySink::new();
        let port = start(&sink, AppendFsync::Always);
        let mut blocked = Client::connect(port).await;
        let mut writer = Client::connect(port).await;
        expired_keys(&mut blocked, &["k"]).await;
        let id = blocked.id().await;
        let before = sink.contents();

        let del = frame(&["DEL", "k"]);
        sink.allow(if del_written_first { del.len() } else { 0 });
        blocked
            .send_many(&[&["BLPOP", "k", "0"], &["SET", "b", "2"]])
            .await;
        writer.wait_until_blocked(id).await;

        let rest = [frame(&["RPUSH", "k", "a"]), frame(&["LPOP", "k"])].concat();
        sink.allow(if del_written_first {
            rest.len()
        } else {
            del.len() + rest.len()
        });
        assert_eq!(writer.call(&["RPUSH", "k", "a"]).await, int(1));
        assert_eq!(
            blocked.replies(2).await,
            [Value::Array(vec![bulk("k"), bulk("a")]), err(MISCONF)]
        );
        assert_eq!(sink.contents(), [before, del, rest].concat());

        sink.allow(usize::MAX);
        blocked.finish().await;
        writer.finish().await;
    }
}

/// Set `keys` to expire at once, and wait until they have.
async fn expired_keys(client: &mut Client, keys: &[&str]) {
    for key in keys {
        assert_eq!(client.call(&["SET", key, "v", "PX", "20"]).await, ok());
    }
    tokio::time::sleep(Duration::from_millis(60)).await;
}

/// With `always`, a command whose only effect is the `DEL` of a key found
/// expired gets the error when that `DEL` cannot be written, as the reply
/// of a write does: the client saw the key gone, which the AOF may never
/// hold. Redis exits there instead, as for any failed flush with `always`.
/// Later writes get `MISCONF` until the AOF can be written.
#[tokio::test]
async fn always_replies_misconf_to_a_command_that_only_dropped_expired_keys() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;
    expired_keys(&mut client, &["a", "b", "c", "e"]).await;

    sink.allow(0);
    assert_eq!(client.call(&["GET", "a"]).await, err(MISCONF));
    // Refused before it runs, so it does not drop `b`.
    assert_eq!(client.call(&["DEL", "b"]).await, err(MISCONF));
    // Reads are refused too while the AOF holds back the `DEL`, before
    // they run, so they drop nothing, inside `EXEC` as well.
    assert_eq!(client.call(&["GET", "a"]).await, err(MISCONF));
    assert_eq!(client.call(&["GET", "c"]).await, err(MISCONF));
    client
        .send_many(&[&["MULTI"], &["GET", "a"], &["GET", "e"], &["EXEC"]])
        .await;
    client
        .expect_raw(format!(
            "+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n-{MISCONF}\r\n-{MISCONF}\r\n"
        ))
        .await;

    sink.allow(usize::MAX);
    assert_eq!(client.call(&["DEL", "b"]).await, int(0));
    assert_eq!(client.call(&["SET", "d", "1"]).await, ok());
    let tail = [
        frame(&["DEL", "a"]),
        frame(&["DEL", "b"]),
        frame(&["SET", "d", "1"]),
    ]
    .concat();
    assert!(sink.contents().ends_with(&tail), "{}", sink.contents());
    client.finish().await;
}

/// With `everysec` or `no`, a failed write leaves the replies as they are,
/// so a read that dropped an expired key keeps its reply, while later
/// writes still get `MISCONF` until the AOF can be written.
#[tokio::test]
async fn without_always_a_command_that_dropped_expired_keys_keeps_its_reply() {
    for fsync in [AppendFsync::EverySec, AppendFsync::No] {
        let sink = FlakySink::new();
        let port = start(&sink, fsync);
        let mut client = Client::connect(port).await;
        expired_keys(&mut client, &["a"]).await;

        sink.allow(0);
        assert_eq!(client.call(&["GET", "a"]).await, Value::Null);
        assert_eq!(client.call(&["SET", "b", "1"]).await, err(MISCONF));
        sink.allow(usize::MAX);
        assert_eq!(client.call(&["SET", "b", "1"]).await, ok());
        let tail = [frame(&["DEL", "a"]), frame(&["SET", "b", "1"])].concat();
        assert!(sink.contents().ends_with(&tail), "{}", sink.contents());
        client.finish().await;
    }
}

/// With `always`, a `BLPOP` that dropped an expired key before it blocked
/// gets the error when that `DEL` cannot be written, as does any reply
/// whose command propagated something.
#[tokio::test]
async fn always_replies_misconf_to_a_blpop_that_dropped_an_expired_key() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;
    expired_keys(&mut client, &["k"]).await;

    sink.allow(0);
    assert_eq!(client.call(&["BLPOP", "k", "0.05"]).await, err(MISCONF));
    sink.allow(usize::MAX);
    assert_eq!(client.call(&["BLPOP", "k", "0.01"]).await, Value::NullArray);
    assert!(sink.contents().ends_with(&frame(&["DEL", "k"])));
    client.finish().await;
}

/// With `always`, a `BLPOP` that times out after another client's flush
/// wrote the `DEL` it sent before it blocked keeps its reply when a write
/// it pipelined after it fails.
#[tokio::test]
async fn a_timed_out_blpop_keeps_its_reply_once_its_expiry_del_is_written() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut blocked = Client::connect(port).await;
    let mut writer = Client::connect(port).await;
    expired_keys(&mut blocked, &["k"]).await;
    let id = blocked.id().await;

    sink.allow(0);
    // Waiting for it to block, not a fixed sleep, orders the block before
    // the flush below. The timeout leaves ample room for that flush and
    // the `allow(0)` after it to come first, even on a loaded machine.
    blocked
        .send_many(&[&["BLPOP", "k", "1"], &["SET", "b", "2"]])
        .await;
    writer.wait_until_blocked(id).await;
    sink.allow(usize::MAX);
    assert_eq!(writer.call(&["SET", "x", "1"]).await, ok());
    sink.allow(0);
    assert_eq!(blocked.replies(2).await, [Value::NullArray, err(MISCONF)]);
    let tail = [frame(&["DEL", "k"]), frame(&["SET", "x", "1"])].concat();
    assert!(sink.contents().ends_with(&tail), "{}", sink.contents());

    sink.allow(usize::MAX);
    blocked.finish().await;
    writer.finish().await;
}

/// With `always`, a `BLPOP` whose `DEL` could not be written before it
/// blocked, nor when it timed out, keeps its reply if the `DEL` is written
/// before a write it pipelined after it fails: only that write gets the
/// error.
#[tokio::test]
async fn a_timed_out_blpop_keeps_its_reply_when_its_del_lands_before_a_failed_write() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;
    expired_keys(&mut client, &["k"]).await;
    let before = sink.contents();

    let del = frame(&["DEL", "k"]);
    // Before it blocks and when it times out, then `SET`'s check writes
    // the `DEL`, and the `SET` itself fails.
    sink.fail_writes(2);
    sink.allow(del.len());
    client
        .send_many(&[&["BLPOP", "k", "0.05"], &["SET", "b", "2"]])
        .await;
    assert_eq!(client.replies(2).await, [Value::NullArray, err(MISCONF)]);
    assert_eq!(sink.contents(), [before, del].concat());

    sink.allow(usize::MAX);
    client.finish().await;
}

/// With `always`, a read inside `EXEC` is refused while the AOF is failing
/// with a write it holds back, before it runs, so it drops no expired key;
/// a write pipelined after it retries the AOF, which lands the failed
/// write, then fails for its own and gets `MISCONF`.
#[tokio::test]
async fn an_exec_read_is_refused_while_the_aof_fails() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;
    expired_keys(&mut client, &["e"]).await;
    let before = sink.contents();

    // A failed write leaves the AOF failing, so the next write retries.
    sink.fail_writes(1);
    assert_eq!(client.call(&["SET", "a", "1"]).await, err(MISCONF));
    let written = frame(&["SET", "a", "1"]);
    sink.allow(written.len());
    client
        .send_many(&[&["MULTI"], &["GET", "e"], &["EXEC"], &["SET", "b", "2"]])
        .await;
    client
        .expect_raw(format!(
            "+OK\r\n+QUEUED\r\n*1\r\n-{MISCONF}\r\n-{MISCONF}\r\n"
        ))
        .await;
    assert_eq!(sink.contents(), [before, written].concat());

    sink.allow(usize::MAX);
    client.finish().await;
}

/// With `always`, a `BLPOP` whose `DEL` failed before it blocked, but was
/// written by a later flush, gets its element.
#[tokio::test]
async fn a_blpop_gets_its_element_once_its_expiry_del_is_written() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut blocked = Client::connect(port).await;
    let mut writer = Client::connect(port).await;
    expired_keys(&mut blocked, &["k"]).await;
    let id = blocked.id().await;

    sink.allow(0);
    let attempted = sink.writes();
    blocked.send(&["BLPOP", "k", "0"]).await;
    writer.wait_until_blocked(id).await;
    // Its `DEL` failed before it blocked.
    assert!(sink.writes() > attempted);
    sink.allow(usize::MAX);
    assert_eq!(writer.call(&["LPUSH", "k", "a"]).await, int(1));
    assert_eq!(
        blocked.reply().await,
        Value::Array(vec![bulk("k"), bulk("a")])
    );
    let tail = [
        frame(&["DEL", "k"]),
        frame(&["LPUSH", "k", "a"]),
        frame(&["LPOP", "k"]),
    ]
    .concat();
    assert!(sink.contents().ends_with(&tail), "{}", sink.contents());
    blocked.finish().await;
    writer.finish().await;
}

/// A replica of `leader` whose AOF, after its first full resync, writes
/// through `sink`, with `GET a` already showing the leader's `SET a 1`.
async fn replica_on(
    sink: &FlakySink,
    fsync: AppendFsync,
    dir: &std::path::Path,
    leader: &mut Client,
    leader_port: u16,
) -> Client {
    let sink = sink.clone();
    let replica =
        common::start_replica_with_aof_sink(leader_port, dir.to_owned(), fsync, move || {
            Box::new(sink.clone())
        });
    let mut reader = Client::connect(replica).await;
    assert_eq!(leader.call(&["SET", "a", "1"]).await, ok());
    let deadline = Instant::now() + Duration::from_secs(10);
    while reader.call(&["GET", "a"]).await != bulk("1") {
        assert!(Instant::now() < deadline, "the replica never synced");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    reader
}

#[tokio::test]
async fn an_always_replica_neither_acks_nor_serves_what_its_aof_lacks() {
    let sink = FlakySink::new();
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let mut reader = replica_on(
        &sink,
        AppendFsync::Always,
        dir.path(),
        &mut leader,
        leader_port,
    )
    .await;

    sink.allow(0);
    assert_eq!(leader.call(&["SET", "b", "2"]).await, ok());
    // A Redis replica exits here; this one holds its offset back, so
    // `WAIT` does not count it for a write its disk does not hold.
    assert_eq!(leader.call(&["WAIT", "1", "500"]).await, int(0));
    // Nor does it show the write to its own clients, once it applies it.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut reply = reader.call(&["GET", "b"]).await;
    while reply == Value::Null {
        assert!(Instant::now() < deadline, "the replica never applied SET b");
        tokio::time::sleep(Duration::from_millis(20)).await;
        reply = reader.call(&["GET", "b"]).await;
    }
    assert_eq!(reply, err(MISCONF));

    // Once the disk takes the bytes, the retry writes them.
    sink.allow(usize::MAX);
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(reader.call(&["GET", "b"]).await, bulk("2"));
    assert!(sink.contents().ends_with(&frame(&["SET", "b", "2"])));
    leader.finish().await;
    reader.finish().await;
}

/// An `always` replica whose AOF is failing refuses to take over in a
/// `FAILOVER` before it promotes itself, so its leader, refused, is the
/// only one to lead again.
#[tokio::test]
async fn an_always_replica_with_a_failing_aof_refuses_psync_failover() {
    let sink = FlakySink::new();
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let mut reader = replica_on(
        &sink,
        AppendFsync::Always,
        dir.path(),
        &mut leader,
        leader_port,
    )
    .await;

    sink.allow(0);
    assert_eq!(leader.call(&["SET", "b", "2"]).await, ok());
    let deadline = Instant::now() + Duration::from_secs(10);
    while reader.call(&["GET", "b"]).await != err(MISCONF) {
        assert!(Instant::now() < deadline, "the replica never applied SET b");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let Value::Bulk(info) = reader.call(&["INFO", "replication"]).await else {
        panic!("INFO is not a bulk string");
    };
    let replid = info
        .lines()
        .find_map(|line| line.strip_prefix("master_replid:"))
        .unwrap()
        .to_owned();
    assert_eq!(
        reader.call(&["PSYNC", &replid, "1", "FAILOVER"]).await,
        err(MISCONF)
    );
    let Value::Bulk(info) = reader.call(&["INFO", "replication"]).await else {
        panic!("INFO is not a bulk string");
    };
    assert!(info.contains("role:slave"), "{info}");

    sink.allow(usize::MAX);
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    leader.finish().await;
    reader.finish().await;
}

/// A follower replaced by `REPLICAOF`, which continues the stream, still
/// holds back what the previous one could not write.
#[tokio::test]
async fn an_always_replica_acks_no_unwritten_bytes_after_following_anew() {
    let sink = FlakySink::new();
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let mut reader = replica_on(
        &sink,
        AppendFsync::Always,
        dir.path(),
        &mut leader,
        leader_port,
    )
    .await;

    // Its AOF restart after the first sync is done, so a new follower may
    // continue the stream.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let Value::Bulk(info) = reader.call(&["INFO", "persistence"]).await else {
            panic!("INFO failed");
        };
        if info.contains("aof_rewrite_in_progress:0") {
            break;
        }
        assert!(Instant::now() < deadline, "the AOF restart never ended");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    sink.allow(0);
    assert_eq!(leader.call(&["SET", "b", "2"]).await, ok());
    let deadline = Instant::now() + Duration::from_secs(10);
    while reader.call(&["GET", "b"]).await == Value::Null {
        assert!(Instant::now() < deadline, "the replica never applied SET b");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The same leader under another name: a new follower, which continues.
    let port = leader_port.to_string();
    assert_eq!(reader.call(&["REPLICAOF", "localhost", &port]).await, ok());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let Value::Bulk(info) = reader.call(&["INFO", "replication"]).await else {
            panic!("INFO failed");
        };
        if info.contains("master_link_status:up") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the new link never came up: {info}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(leader.call(&["WAIT", "1", "1000"]).await, int(0));

    sink.allow(usize::MAX);
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(reader.call(&["GET", "b"]).await, bulk("2"));
    leader.finish().await;
    reader.finish().await;
}

#[tokio::test]
async fn an_always_replica_gives_a_woken_xread_the_error() {
    let sink = FlakySink::new();
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let mut reader = replica_on(
        &sink,
        AppendFsync::Always,
        dir.path(),
        &mut leader,
        leader_port,
    )
    .await;

    // From ID 0, so the reply is the error even if the XREAD ran only
    // after the entry arrived. Waiting for it to block makes the failing
    // read the woken one, which is what this test is about.
    let id = reader.id().await;
    let mut observer = Client::connect(reader.peer_port()).await;
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "0"])
        .await;
    observer.wait_until_blocked(id).await;
    sink.allow(0);
    assert_eq!(
        leader.call(&["XADD", "s", "1-1", "f", "v"]).await,
        bulk("1-1")
    );
    assert_eq!(reader.reply().await, err(MISCONF));
    sink.allow(usize::MAX);
    leader.finish().await;
    reader.finish().await;
    observer.finish().await;
}

#[tokio::test]
async fn an_everysec_replica_acks_and_serves_while_its_aof_fails() {
    let sink = FlakySink::new();
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let mut reader = replica_on(
        &sink,
        AppendFsync::EverySec,
        dir.path(),
        &mut leader,
        leader_port,
    )
    .await;

    sink.allow(0);
    assert_eq!(leader.call(&["SET", "b", "2"]).await, ok());
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(reader.call(&["GET", "b"]).await, bulk("2"));
    leader.finish().await;
    reader.finish().await;
}

/// Wait until `reader`, a replica, shows `value` for `key`.
async fn wait_for(reader: &mut Client, key: &str, value: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while reader.call(&["GET", key]).await != bulk(value) {
        assert!(Instant::now() < deadline, "the replica never applied {key}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// As Redis panics: a replica given a write while its AOF cannot be
/// written exits rather than apply it, unless
/// `replica-ignore-disk-write-errors` is set.
#[tokio::test]
async fn a_replica_exits_on_a_write_it_cannot_write_to_disk() {
    let sink = FlakySink::new();
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let watched = sink.clone();
    let (replica, served) = common::start_replica_with_aof_sink_watched(
        leader_port,
        dir.path().to_owned(),
        AppendFsync::EverySec,
        move || Box::new(watched.clone()),
    );
    let mut reader = Client::connect(replica).await;
    assert_eq!(leader.call(&["SET", "a", "1"]).await, ok());
    wait_for(&mut reader, "a", "1").await;
    assert_eq!(
        reader
            .call(&["CONFIG", "GET", "replica-ignore-disk-write-errors"])
            .await,
        array(vec![bulk("replica-ignore-disk-write-errors"), bulk("no")])
    );

    // The write that fails to reach the disk is applied: only the next
    // one finds the AOF failing.
    sink.allow(0);
    assert_eq!(leader.call(&["SET", "b", "2"]).await, ok());
    wait_for(&mut reader, "b", "2").await;
    assert_eq!(leader.call(&["SET", "c", "3"]).await, ok());
    let (_, end) = reader.read_to_close().await;
    assert!(end.is_ok(), "{end:?}");
    assert_eq!(
        served.await.unwrap(),
        Err("Replica was unable to write command to disk.".to_owned())
    );
    leader.finish().await;
}

#[tokio::test]
async fn a_replica_ignoring_disk_write_errors_applies_writes() {
    let sink = FlakySink::new();
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let mut reader = replica_on(
        &sink,
        AppendFsync::EverySec,
        dir.path(),
        &mut leader,
        leader_port,
    )
    .await;
    assert_eq!(
        reader
            .call(&["CONFIG", "SET", "replica-ignore-disk-write-errors", "yes"])
            .await,
        ok()
    );
    assert_eq!(
        reader
            .call(&["CONFIG", "GET", "replica-ignore-disk-write-errors"])
            .await,
        array(vec![bulk("replica-ignore-disk-write-errors"), bulk("yes")])
    );

    sink.allow(0);
    assert_eq!(leader.call(&["SET", "b", "2"]).await, ok());
    wait_for(&mut reader, "b", "2").await;
    assert_eq!(leader.call(&["SET", "c", "3"]).await, ok());
    wait_for(&mut reader, "c", "3").await;
    leader.finish().await;
    reader.finish().await;
}

/// The leader's `PING`s do not end a replica whose AOF fails, as in Redis.
#[tokio::test]
async fn a_replica_takes_pings_it_cannot_write_to_disk() {
    let sink = FlakySink::new();
    let dir = tempfile::tempdir().unwrap();
    let leader_port = common::start_server_with_hub(None, || {
        ReplicationHub::default().with_ping_period(Duration::from_millis(100))
    });
    let mut leader = Client::connect(leader_port).await;
    let mut reader = replica_on(
        &sink,
        AppendFsync::EverySec,
        dir.path(),
        &mut leader,
        leader_port,
    )
    .await;

    sink.allow(0);
    assert_eq!(leader.call(&["SET", "b", "2"]).await, ok());
    wait_for(&mut reader, "b", "2").await;
    // Pings, each once the AOF is failing, all acked.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    assert_eq!(reader.call(&["GET", "b"]).await, bulk("2"));
    leader.finish().await;
    reader.finish().await;
}

/// With `always`, a write the AOF could not take is not shown to another
/// client, as Redis would have exited rather than reply, until a retry
/// writes it.
#[tokio::test]
async fn always_shows_no_client_a_write_the_aof_lacks() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut writer = Client::connect(port).await;
    let mut reader = Client::connect(port).await;

    sink.allow(0);
    assert_eq!(writer.call(&["SET", "a", "1"]).await, err(MISCONF));
    assert_eq!(reader.call(&["GET", "a"]).await, err(MISCONF));
    assert_eq!(reader.call(&["EXISTS", "a"]).await, err(MISCONF));
    // Commands that do not read the keyspace still answer.
    assert_eq!(reader.call(&["ECHO", "x"]).await, bulk("x"));

    sink.allow(usize::MAX);
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut reply = reader.call(&["GET", "a"]).await;
    while reply != bulk("1") {
        assert_eq!(reply, err(MISCONF));
        assert!(Instant::now() < deadline, "the retry never wrote SET a");
        tokio::time::sleep(Duration::from_millis(20)).await;
        reply = reader.call(&["GET", "a"]).await;
    }
    writer.finish().await;
    reader.finish().await;
}

/// With `always`, `INFO keyspace` pipelined after a write whose flush fails
/// gets the error, as a read would: its key counts would show the write.
#[tokio::test]
async fn always_holds_info_keyspace_behind_a_failed_write_in_its_batch() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;

    assert_eq!(client.call(&["SET", "a", "0"]).await, ok());
    sink.allow(0);
    client
        .send_many(&[&["SET", "b", "1"], &["INFO", "keyspace"], &["PING"]])
        .await;
    client
        .expect_raw(format!("-{MISCONF}\r\n-{MISCONF}\r\n+PONG\r\n"))
        .await;
    // Sections without key counts still answer.
    assert!(matches!(
        client.call(&["INFO", "replication"]).await,
        Value::Bulk(_)
    ));
    client.finish().await;
}

/// With `always`, a replica gets no write its leader's AOF could not take,
/// as Redis writes the AOF before it writes to replicas, until a retry
/// writes it.
#[tokio::test]
async fn always_streams_no_write_the_aof_lacks_to_a_replica() {
    let sink = FlakySink::new();
    let leader_port = start(&sink, AppendFsync::Always);
    let mut leader = Client::connect(leader_port).await;
    let mut reader = Client::connect(common::start_server(Some(leader_port))).await;
    assert_eq!(leader.call(&["SET", "a", "1"]).await, ok());
    let deadline = Instant::now() + Duration::from_secs(10);
    while reader.call(&["GET", "a"]).await != bulk("1") {
        assert!(Instant::now() < deadline, "the replica never synced");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    sink.allow(0);
    assert_eq!(leader.call(&["SET", "b", "2"]).await, err(MISCONF));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(reader.call(&["GET", "b"]).await, Value::Null);

    sink.allow(usize::MAX);
    let deadline = Instant::now() + Duration::from_secs(10);
    while reader.call(&["GET", "b"]).await != bulk("2") {
        assert!(Instant::now() < deadline, "the replica never got SET b");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    leader.finish().await;
    reader.finish().await;
}

/// With `always`, `PSYNC` is refused while the AOF is failing with writes
/// it holds back, even without the `PING` a replica's handshake starts
/// with, so no snapshot is encoded and held for a replica that could not
/// be sent it until the AOF recovers.
#[tokio::test]
async fn always_refuses_psync_while_the_aof_holds_back_writes() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "a", "1"]).await, ok());

    sink.allow(0);
    assert_eq!(client.call(&["SET", "b", "2"]).await, err(MISCONF));
    for _ in 0..3 {
        let mut replica = Client::connect(port).await;
        assert_eq!(replica.call(&["PSYNC", "?", "-1"]).await, err(MISCONF));
        replica.finish().await;
    }

    // Once a retry writes the bytes, a replica syncs.
    sink.allow(usize::MAX);
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut replica = Client::connect(port).await;
    let reply = loop {
        let reply = replica.call(&["PSYNC", "?", "-1"]).await;
        if reply != err(MISCONF) {
            break reply;
        }
        assert!(Instant::now() < deadline, "PSYNC was never accepted");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(
        matches!(&reply, Value::String(s) if s.starts_with("FULLRESYNC ")),
        "{reply:?}"
    );
    client.finish().await;
}

/// With `always`, a `PSYNC` pipelined after a write is refused when that
/// write's flush fails. When both arrive in one read, the AOF has nothing unwritten as the `PSYNC` runs, and the failure is
/// only seen as the replies before it are flushed.
#[tokio::test]
async fn always_refuses_psync_pipelined_after_a_write_that_fails() {
    let sink = FlakySink::new();
    let port = start(&sink, AppendFsync::Always);
    let mut client = Client::connect(port).await;
    assert_eq!(client.call(&["SET", "a", "1"]).await, ok());

    sink.allow(0);
    client
        .send_many(&[&["SET", "b", "2"], &["PSYNC", "?", "-1"]])
        .await;
    assert_eq!(client.replies(2).await, [err(MISCONF), err(MISCONF)]);
    sink.allow(usize::MAX);
    client.finish().await;
}
