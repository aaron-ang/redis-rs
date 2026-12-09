use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::{Rc, Weak};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ahash::RandomState;
use anyhow::{anyhow, bail, Result};
use bytes::Bytes;
use strum::Display;
use tokio::sync::{mpsc, watch, Notify};
use tokio::time::{sleep, timeout};

use crate::data::Snapshot;

use super::io_threads::{clock, ClientConn, ConnWriter};
use super::request::Request;

#[derive(Clone, PartialEq, Display)]
pub enum ReplicaType {
    #[strum(serialize = "master")]
    Leader,
    #[strum(serialize = "slave")]
    Follower,
}

/// Bytes queued for one replica beyond which it is dropped, like Redis'
/// default `client-output-buffer-limit replica` hard limit.
const MAX_QUEUED: usize = 256 * 1024 * 1024;

/// How long a replica may go without taking any of what is written to it,
/// or once online without sending anything, before it is dropped: Redis'
/// default `repl-timeout`.
pub const REPL_TIMEOUT: Duration = Duration::from_secs(60);

/// A connected replica, as the leader sees it.
struct Replica {
    /// Unbounded, as the replica task cannot drain it while a batch runs;
    /// `queued` bounds it instead.
    sender: mpsc::UnboundedSender<Bytes>,
    feed: Rc<FeedState>,
    /// Last replication offset the replica acknowledged, 0 until it does.
    acked: usize,
    /// Whether its snapshot has been sent, so `WAIT` may count it.
    online: bool,
}

/// Shared by the hub and the task that forwards a replica's stream.
#[derive(Default)]
struct FeedState {
    queued: Cell<usize>,
    /// Interrupts the forwarding task once the replica is dropped.
    dropped: Notify,
}

/// The stream queued for one replica.
pub struct ReplicaFeed {
    rx: mpsc::UnboundedReceiver<Bytes>,
    state: Rc<FeedState>,
}

impl ReplicaFeed {
    /// Completes once the hub drops this replica for queueing too much.
    pub async fn dropped(&self) {
        self.state.dropped.notified().await;
    }
}

/// The outcome of encoding a snapshot, once there is one.
type Encoded = Option<Result<Bytes, Arc<str>>>;

/// A snapshot being encoded for a full resync, shared by every replica
/// that asks for one meanwhile, as Redis attaches replicas to the `BGSAVE`
/// in progress. Dropping the last handle stops the encoding.
pub struct SharedSnapshot {
    /// The replication offset the snapshot was taken at.
    offset: usize,
    rdb: watch::Receiver<Encoded>,
    cancelled: Arc<AtomicBool>,
}

impl SharedSnapshot {
    /// Take nothing from the command thread but the snapshot: encode it on
    /// a blocking-pool thread, so the command thread serves other clients
    /// meanwhile.
    fn encode(
        encode: impl FnOnce(&AtomicBool) -> Result<Vec<u8>> + Send + 'static,
        offset: usize,
    ) -> Rc<Self> {
        let cancelled = Arc::new(AtomicBool::new(false));
        let (sender, rdb) = watch::channel(None);
        let flag = Arc::clone(&cancelled);
        tokio::task::spawn_blocking(move || {
            let rdb = encode(&flag)
                .map(Bytes::from)
                .map_err(|e| Arc::from(format!("{e:#}")));
            sender.send_replace(Some(rdb));
        });
        Rc::new(Self {
            offset,
            rdb,
            cancelled,
        })
    }

    /// The replication offset the snapshot holds every write up to, and
    /// none after: the offset to reply `FULLRESYNC` with.
    #[must_use]
    pub fn offset(&self) -> usize {
        self.offset
    }

    /// Whether the encoding has finished, well or not, or stopped without
    /// an outcome because the encoder panicked.
    fn is_done(&self) -> bool {
        self.rdb.borrow().is_some() || self.rdb.has_changed().is_err()
    }

    /// The encoded snapshot, once it is ready.
    ///
    /// # Errors
    /// Returns an error if the encoding failed.
    pub async fn rdb(&self) -> Result<Bytes> {
        let mut rdb = self.rdb.clone();
        let encoded = rdb
            .wait_for(Option::is_some)
            .await
            .map_err(|_| anyhow!("Snapshot encoding stopped"))?;
        match encoded.as_ref() {
            Some(Ok(rdb)) => Ok(rdb.clone()),
            Some(Err(e)) => Err(anyhow!("{e}")),
            None => unreachable!("waited for an outcome"),
        }
    }
}

impl Drop for SharedSnapshot {
    fn drop(&mut self) {
        // Otherwise it would run on, keeping values shared that later
        // writes would then have to copy.
        self.cancelled.store(true, Ordering::Relaxed);
    }
}

/// The snapshot being encoded, and the writes published since it was
/// taken, which a replica that joins it must apply after it.
struct PendingSync {
    snapshot: Weak<SharedSnapshot>,
    /// The writes, in chunks of about `BACKLOG_CHUNK` bytes, so a replica
    /// that joins takes a few chunks rather than one message per write.
    chunks: Vec<Bytes>,
    /// The writes after the last chunk.
    tail: Vec<u8>,
    /// Bytes in `chunks` and `tail`.
    len: usize,
}

/// Bytes per chunk of a pending snapshot's backlog.
const BACKLOG_CHUNK: usize = 64 * 1024;

/// The most a replica joining a snapshot may start with queued, so it has
/// room for the writes made while its snapshot is sent.
const MAX_JOIN_BACKLOG: usize = MAX_QUEUED / 2;

impl PendingSync {
    fn new(snapshot: &Rc<SharedSnapshot>) -> Self {
        Self {
            snapshot: Rc::downgrade(snapshot),
            chunks: Vec::new(),
            tail: Vec::new(),
            len: 0,
        }
    }

    fn push(&mut self, msg: &[u8]) {
        self.len += msg.len();
        self.tail.extend_from_slice(msg);
        if self.tail.len() >= BACKLOG_CHUNK {
            self.chunks
                .push(Bytes::from(std::mem::take(&mut self.tail)));
        }
    }

    /// The writes since the snapshot, for a replica that joins it.
    fn backlog(&self) -> impl Iterator<Item = Bytes> + '_ {
        let tail = (!self.tail.is_empty()).then(|| Bytes::copy_from_slice(&self.tail));
        self.chunks.iter().cloned().chain(tail)
    }

    /// The snapshot, if a replica may still join it: while some replica
    /// waits for it and it is still being encoded.
    fn joinable(&self) -> Option<Rc<SharedSnapshot>> {
        self.snapshot
            .upgrade()
            .filter(|snapshot| !snapshot.is_done())
    }
}

pub struct ReplicationHub {
    /// Like `REPL_TIMEOUT`, which it is unless set for tests.
    timeout: Duration,
    next_id: Cell<usize>,
    replicas: RefCell<HashMap<usize, Replica, RandomState>>,
    /// Bytes of the replication stream so far: `master_repl_offset`.
    offset: Cell<usize>,
    /// Wakes `WAIT` callers when a replica acknowledges.
    acked: Notify,
    /// The snapshot that replicas asking for a full resync now share.
    pending: RefCell<Option<PendingSync>>,
    /// Snapshots encoded so far: `rdb_saves`.
    rdb_saves: Cell<usize>,
    /// Held by a test to hold up every snapshot encoding until it lets go.
    encoding_hold: Option<Arc<Mutex<()>>>,
}

impl Default for ReplicationHub {
    fn default() -> Self {
        Self::new(REPL_TIMEOUT)
    }
}

impl ReplicationHub {
    /// A hub that drops replicas after `timeout` without progress.
    #[must_use]
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            next_id: Cell::default(),
            replicas: RefCell::default(),
            offset: Cell::default(),
            acked: Notify::default(),
            pending: RefCell::default(),
            rdb_saves: Cell::default(),
            encoding_hold: None,
        }
    }

    /// This hub, with each snapshot encoding waiting until `hold` is free,
    /// so a test can have several replicas share one encoding.
    #[doc(hidden)]
    #[must_use]
    pub fn with_encoding_held(mut self, hold: Arc<Mutex<()>>) -> Self {
        self.encoding_hold = Some(hold);
        self
    }

    /// Write `bytes` to a replica, failing if it takes none of them for
    /// the replica timeout. Large writes go in pieces, so a slow replica
    /// that keeps reading is not dropped.
    ///
    /// # Errors
    /// Returns an error if the write fails or stalls.
    pub async fn write_to_replica(&self, conn: &mut ConnWriter<'_>, bytes: &[u8]) -> Result<()> {
        /// Small enough that a reading replica finishes each piece well
        /// within the timeout.
        const PIECE: usize = 64 * 1024;
        for piece in bytes.chunks(PIECE) {
            let Ok(written) = timeout(self.timeout, conn.write_all(piece)).await else {
                bail!("Replica timed out: it took nothing for {:?}", self.timeout);
            };
            written?;
        }
        Ok(())
    }

    /// Append an already RESP-encoded command to the replication stream and
    /// forward it to every replica.
    pub fn publish(&self, msg: &[u8]) {
        self.offset.set(self.offset.get() + msg.len());
        let mut pending = self.pending.borrow_mut();
        // A replica joining later would soon be dropped for queueing too
        // much, so it had better take a snapshot of its own.
        if pending
            .as_ref()
            .is_some_and(|p| p.joinable().is_none() || p.len + msg.len() > MAX_JOIN_BACKLOG)
        {
            *pending = None;
        }
        let mut replicas = self.replicas.borrow_mut();
        if replicas.is_empty() && pending.is_none() {
            return;
        }
        // A copy, so queued messages do not pin the sender's read buffer.
        let msg = Bytes::copy_from_slice(msg);
        if let Some(pending) = pending.as_mut() {
            pending.push(&msg);
        }
        replicas.retain(|id, replica| {
            let queued = replica.feed.queued.get() + msg.len();
            if queued > MAX_QUEUED {
                eprintln!("Dropping replica {id}: more than {MAX_QUEUED} bytes queued");
                // Also stops a write the replica is not reading.
                replica.feed.dropped.notify_one();
                return false;
            }
            replica.feed.queued.set(queued);
            replica.sender.send(msg.clone()).is_ok()
        });
    }

    /// How long a replication link may make no progress: `repl-timeout`.
    #[must_use]
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    #[must_use]
    pub fn offset(&self) -> usize {
        self.offset.get()
    }

    #[must_use]
    pub fn num_acked(&self, offset: usize) -> usize {
        self.replicas
            .borrow()
            .values()
            .filter(|replica| replica.online && replica.acked >= offset)
            .count()
    }

    /// Wait until some replica acknowledges again.
    pub async fn ack_received(&self) {
        self.acked.notified().await;
    }

    #[must_use]
    pub fn rdb_saves(&self) -> usize {
        self.rdb_saves.get()
    }

    /// Replicas connected, whether or not their snapshot has been sent:
    /// `connected_slaves`.
    #[must_use]
    pub fn num_replicas(&self) -> usize {
        self.replicas.borrow().len()
    }

    /// Add a replica that asks for a full resync, and return its ID, its
    /// feed and the snapshot to send it. If a snapshot is being encoded,
    /// the replica shares it and its feed starts with the writes published
    /// since, as Redis attaches a replica to the `BGSAVE` in progress and
    /// copies it the first replica's output buffer. Otherwise `snapshot`
    /// takes one now. Either way the feed holds every write after the
    /// snapshot's offset, even before the snapshot has been sent.
    ///
    /// Only a hub that publishes every write to the store may `share`: a
    /// replica serving its own replicas applies its leader's writes without
    /// publishing them, so a replica joining its snapshot would miss them.
    pub fn full_sync(
        &self,
        share: bool,
        snapshot: impl FnOnce() -> Snapshot,
    ) -> (usize, ReplicaFeed, Rc<SharedSnapshot>) {
        let hold = self.encoding_hold.clone();
        self.full_sync_with(share, || {
            let snapshot = snapshot();
            move |cancelled: &AtomicBool| {
                if let Some(hold) = hold {
                    drop(hold.lock());
                }
                snapshot.into_rdb(cancelled)
            }
        })
    }

    /// Like [`full_sync`](Self::full_sync), with `encoder` making what
    /// encodes the snapshot on the blocking pool, so tests can hold it up.
    fn full_sync_with<E>(
        &self,
        share: bool,
        encoder: impl FnOnce() -> E,
    ) -> (usize, ReplicaFeed, Rc<SharedSnapshot>)
    where
        E: FnOnce(&AtomicBool) -> Result<Vec<u8>> + Send + 'static,
    {
        let pending = self.pending.borrow();
        if let Some((shared, pending)) = pending
            .as_ref()
            .filter(|_| share)
            .and_then(|p| Some((p.joinable()?, p)))
        {
            let (id, feed) = self.register(pending.backlog(), pending.len);
            return (id, feed, shared);
        }
        drop(pending);
        let (id, feed) = self.register([], 0);
        // Taken before anything yields, so it holds every write up to the
        // offset and none after it.
        let shared = SharedSnapshot::encode(encoder(), self.offset.get());
        self.rdb_saves.set(self.rdb_saves.get() + 1);
        if share {
            *self.pending.borrow_mut() = Some(PendingSync::new(&shared));
        }
        (id, feed, shared)
    }

    /// Add a replica whose feed starts with `backlog`, of `len` bytes.
    fn register(
        &self,
        backlog: impl IntoIterator<Item = Bytes>,
        len: usize,
    ) -> (usize, ReplicaFeed) {
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let (sender, rx) = mpsc::unbounded_channel();
        for msg in backlog {
            // Cannot fail: `rx` is still here.
            let _ = sender.send(msg);
        }
        let state = Rc::new(FeedState {
            queued: Cell::new(len),
            ..FeedState::default()
        });
        self.replicas.borrow_mut().insert(
            id,
            Replica {
                sender,
                feed: Rc::clone(&state),
                // Like Redis, which counts a replica for `WAIT` only once it
                // acknowledges the offset.
                acked: 0,
                online: false,
            },
        );
        (id, ReplicaFeed { rx, state })
    }

    /// Drop replica `id`. A snapshot it alone waited for is cancelled once
    /// its handle goes, so the writes kept for it are freed here.
    pub fn unregister(&self, id: usize) {
        self.replicas.borrow_mut().remove(&id);
        self.drop_stale_sync();
    }

    /// Free the writes kept for replicas joining the pending snapshot, if
    /// none may join it any more, rather than at the next write.
    fn drop_stale_sync(&self) {
        self.pending
            .borrow_mut()
            .take_if(|p| p.joinable().is_none());
    }

    /// Serve `conn` as registered replica `id`, whose snapshot has been
    /// sent: forward the stream to it and record its acknowledgements.
    ///
    /// # Errors
    /// Returns an error if writing to the replica fails, if it sends
    /// nothing for the replica timeout, or if the hub drops it.
    pub async fn run_replica(
        &self,
        conn: &mut ClientConn,
        id: usize,
        feed: ReplicaFeed,
    ) -> Result<()> {
        if let Some(replica) = self.replicas.borrow_mut().get_mut(&id) {
            // Like Redis, which counts only online replicas for `WAIT`.
            replica.online = true;
        }
        // Its snapshot is encoded, so no replica may join it any more.
        self.drop_stale_sync();
        let result = self.forward(conn, id, feed).await;
        self.unregister(id);
        result
    }

    async fn forward(&self, conn: &mut ClientConn, id: usize, feed: ReplicaFeed) -> Result<()> {
        let ReplicaFeed { mut rx, state } = feed;
        let (mut reader, mut writer) = conn.split();
        // As in Redis, any bytes a replica sends are a sign of life, even
        // the newlines it sends while it loads its snapshot. It also
        // acknowledges every second.
        let Ok(heard) = reader.track_reads() else {
            // Closed already, like a read error below.
            return Ok(());
        };
        let reading = async {
            let mut acks = Vec::new();
            loop {
                if let Err(e) = reader.read_requests(&mut acks).await {
                    eprintln!("Error reading ACK: {e}");
                    return;
                }
                self.record_acks(id, &acks);
            }
        };
        let silence = silence(&heard, self.timeout);
        let writing = async {
            while let Some(msg) = rx.recv().await {
                state.queued.set(state.queued.get() - msg.len());
                self.write_to_replica(&mut writer, &msg).await?;
            }
            Ok(())
        };
        tokio::select! {
            // What arrived is read before the deadline is checked, which
            // holds during a write too, as reads do not wait for writes.
            biased;
            () = reading => Ok(()),
            () = silence => bail!("Replica timed out: nothing received for {:?}", self.timeout),
            () = state.dropped.notified() => bail!("Replica dropped: too much queued"),
            written = writing => written,
        }
    }

    /// Record `REPLCONF ACK <offset>` messages from replica `id`.
    fn record_acks(&self, id: usize, requests: &[Request]) {
        let offsets = requests.iter().filter_map(|request| {
            let [kind, offset] = request.args() else {
                return None;
            };
            if !kind.eq_ignore_ascii_case(b"ACK") {
                return None;
            }
            std::str::from_utf8(offset).ok()?.parse::<usize>().ok()
        });
        let Some(offset) = offsets.max() else {
            return;
        };
        if let Some(replica) = self.replicas.borrow_mut().get_mut(&id) {
            replica.acked = replica.acked.max(offset);
        }
        self.acked.notify_waiters();
    }
}

/// Complete once nothing has been heard for `limit`: `heard` holds the
/// [`clock`] time bytes last arrived on the link.
pub(super) async fn silence(heard: &AtomicU64, limit: Duration) {
    let limit = u64::try_from(limit.as_nanos()).unwrap_or(u64::MAX);
    loop {
        let silent = clock().saturating_sub(heard.load(Ordering::Relaxed));
        if silent >= limit {
            return;
        }
        sleep(Duration::from_nanos(limit - silent)).await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc as std_mpsc;

    use super::*;

    type Encoder = Box<dyn FnOnce(&AtomicBool) -> Result<Vec<u8>> + Send>;

    /// An encoder that returns `rdb` once its gate is opened.
    fn gated(rdb: &'static [u8]) -> (std_mpsc::Sender<()>, Encoder) {
        let (gate, wait) = std_mpsc::channel();
        let encoder: Encoder = Box::new(move |_| {
            let _ = wait.recv();
            Ok(rdb.to_vec())
        });
        (gate, encoder)
    }

    /// Everything queued for `feed` so far.
    fn queued(feed: &mut ReplicaFeed) -> Vec<u8> {
        let mut bytes = Vec::new();
        while let Ok(msg) = feed.rx.try_recv() {
            bytes.extend_from_slice(&msg);
        }
        bytes
    }

    /// Replicas that ask for a full resync while a snapshot encodes share
    /// it: they get its offset and, after it, every write since.
    #[tokio::test]
    async fn replicas_share_a_snapshot_in_progress() {
        let hub = ReplicationHub::default();
        hub.publish(b"before");
        let (gate, encoder) = gated(b"rdb");
        let (_, mut first, first_snapshot) = hub.full_sync_with(true, || encoder);
        hub.publish(b"one");
        let (_, mut second, second_snapshot) = hub.full_sync_with(true, || -> Encoder {
            panic!("a second snapshot was taken")
        });
        hub.publish(b"two");

        assert_eq!(hub.rdb_saves(), 1);
        assert!(Rc::ptr_eq(&first_snapshot, &second_snapshot));
        assert_eq!(first_snapshot.offset(), b"before".len());
        assert_eq!(queued(&mut first), b"onetwo");
        assert_eq!(queued(&mut second), b"onetwo");
        assert_eq!(second.state.queued.get(), b"onetwo".len());

        gate.send(()).unwrap();
        assert_eq!(&first_snapshot.rdb().await.unwrap()[..], b"rdb");
        assert_eq!(&second_snapshot.rdb().await.unwrap()[..], b"rdb");
    }

    /// A backlog of many writes reaches a joining replica whole and in
    /// order, in a few chunks rather than one message per write.
    #[tokio::test]
    async fn a_long_backlog_reaches_a_joining_replica_in_chunks() {
        let hub = ReplicationHub::default();
        let (gate, encoder) = gated(b"rdb");
        let (_, mut first, _snapshot) = hub.full_sync_with(true, || encoder);
        let writes: Vec<String> = (0..20_000).map(|i| format!("write{i};")).collect();
        for write in &writes {
            hub.publish(write.as_bytes());
        }
        let (_, mut second, _) = hub.full_sync_with(true, || -> Encoder { panic!("not shared") });
        hub.publish(b"after");
        gate.send(()).unwrap();

        let expected = writes.concat() + "after";
        assert!(second.rx.len() < writes.len() / 100);
        assert_eq!(second.state.queued.get(), expected.len());
        assert_eq!(queued(&mut second), expected.as_bytes());
        assert_eq!(queued(&mut first), expected.as_bytes());
    }

    /// A hub that may not share takes a snapshot per replica, each at the
    /// offset of the moment it was asked for.
    #[tokio::test]
    async fn a_hub_that_may_not_share_takes_a_snapshot_each() {
        let hub = ReplicationHub::default();
        let (first_gate, encoder) = gated(b"first");
        let (_, _first, first_snapshot) = hub.full_sync_with(false, || encoder);
        hub.publish(b"write");
        let (second_gate, encoder) = gated(b"second");
        let (_, mut second, second_snapshot) = hub.full_sync_with(false, || encoder);
        first_gate.send(()).unwrap();
        second_gate.send(()).unwrap();

        assert_eq!(hub.rdb_saves(), 2);
        assert_eq!(first_snapshot.offset(), 0);
        assert_eq!(second_snapshot.offset(), b"write".len());
        assert_eq!(queued(&mut second), b"");
        assert_eq!(&second_snapshot.rdb().await.unwrap()[..], b"second");
    }

    /// Once a snapshot is encoded, a replica asking for a full resync gets
    /// a new one, at the current offset.
    #[tokio::test]
    async fn a_replica_after_the_encoding_gets_a_new_snapshot() {
        let hub = ReplicationHub::default();
        let (gate, encoder) = gated(b"old");
        let (_, _first, first_snapshot) = hub.full_sync_with(true, || encoder);
        gate.send(()).unwrap();
        first_snapshot.rdb().await.unwrap();
        hub.publish(b"write");

        let (gate, encoder) = gated(b"new");
        let (_, mut second, second_snapshot) = hub.full_sync_with(true, || encoder);
        gate.send(()).unwrap();
        assert_eq!(hub.rdb_saves(), 2);
        assert_eq!(second_snapshot.offset(), b"write".len());
        assert_eq!(&second_snapshot.rdb().await.unwrap()[..], b"new");
        assert_eq!(queued(&mut second), b"");
    }

    /// A snapshot no replica waits for any more stops encoding, and the
    /// next replica takes its own.
    #[tokio::test]
    async fn a_snapshot_no_replica_waits_for_is_cancelled() {
        let hub = ReplicationHub::default();
        let (cancelled, seen) = std_mpsc::channel();
        let (gate, wait) = std_mpsc::channel::<()>();
        let encoder: Encoder = Box::new(move |flag| {
            let _ = wait.recv();
            cancelled.send(flag.load(Ordering::Relaxed)).unwrap();
            Ok(Vec::new())
        });
        let (id, _feed, snapshot) = hub.full_sync_with(true, || encoder);
        hub.unregister(id);
        drop(snapshot);
        gate.send(()).unwrap();
        let was_cancelled = tokio::task::spawn_blocking(move || seen.recv().unwrap());
        assert!(was_cancelled.await.unwrap());

        hub.publish(b"write");
        let (gate, encoder) = gated(b"rdb");
        let (_, _feed, snapshot) = hub.full_sync_with(true, || encoder);
        gate.send(()).unwrap();
        assert_eq!(hub.rdb_saves(), 2);
        assert_eq!(snapshot.offset(), b"write".len());
    }
}
