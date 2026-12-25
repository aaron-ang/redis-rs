//! The replication stream: what a leader sends to its replicas, and the backlog
//! from which one that reconnects may continue.
//!
//! ```text
//! offset     start                                 end
//!              v                                    v
//! backlog      [ chunk | chunk | ... | chunk | tail ]
//!                         ^
//!                         a replica continues from its own offset
//! ```
//!
//! The oldest chunk goes once the rest hold `repl-backlog-size` bytes.

use std::cell::{Cell, Ref, RefCell};
use std::collections::{HashMap, VecDeque};
use std::rc::{Rc, Weak};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ahash::RandomState;
use anyhow::{anyhow, bail, Result};
use bytes::Bytes;
use strum::Display;
use tokio::sync::{mpsc, watch, Notify};
use tokio::time::{self, MissedTickBehavior};

use crate::alloc;
use crate::data::{self, Snapshot};

use super::appendonly::AppendOnly;
use super::block::{self, Block};
use super::io_threads::{self, ClientConn, ConnWriter};
use super::output_limit::{ClientClass, OutputLimit};
use super::request::Request;

pub mod decide;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Display)]
pub enum ReplicaType {
    #[strum(serialize = "master")]
    Leader,
    #[strum(serialize = "slave")]
    Follower,
}

/// Redis' default `client-output-buffer-limit replica 256mb 64mb 60`. The
/// limits are checked as the stream grows, and once a second besides, so
/// an idle stream drops a replica as soon as its soft time runs out.
/// A hub raises each limit to its `repl-backlog-size` if that is larger.
/// `client-output-buffer-limit replica` changes them.
const REPLICA_LIMIT: OutputLimit = ClientClass::Replica.default_limit();

/// Bytes queued for one replica at which it is dropped by default, which
/// a hub raises to its `repl-backlog-size` if that is larger.
#[cfg(test)]
const MAX_QUEUED: usize = REPLICA_LIMIT.hard;

/// How long a replica may go without taking any of what is written to it,
/// or once online without sending anything, before it is dropped: Redis'
/// default `repl-timeout`.
pub const REPL_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a leader's stream to its replicas may carry nothing before it
/// sends them a `PING`: Redis' default `repl-ping-replica-period`.
pub const REPL_PING_PERIOD: Duration = Duration::from_secs(10);

/// A connected replica, as the leader sees it.
struct Replica {
    /// Unbounded, as the replica task cannot drain it while a batch runs;
    /// `queued` bounds it instead.
    sender: mpsc::UnboundedSender<Bytes>,
    feed: Rc<FeedState>,
    /// Last replication offset the replica acknowledged, 0 until it does.
    acked: usize,
    /// Last replication offset the replica reported its AOF fsynced up
    /// to, in a `FACK`: 0 until it does, and for good without an AOF.
    aof_acked: usize,
    /// Whether its snapshot has been sent, so `WAIT` may count it.
    online: bool,
    /// The address it gave, or its connection's, and the port it listens
    /// on, 0 until it says: how `FAILOVER` names it, as Redis'
    /// `findReplica`.
    addr: (String, u16),
}

impl Replica {
    /// Whether it is known by `host`, matched as Redis does, without case,
    /// and `port`.
    fn known_by(&self, host: &str, port: i64) -> bool {
        self.addr.0.eq_ignore_ascii_case(host) && i64::from(self.addr.1) == port
    }
}

/// Whether `replica`, with `queued` bytes queued, is past `limit` at
/// `now`, in which case it is dropped.
fn over_limit(
    limit: &OutputLimit,
    id: usize,
    replica: &Replica,
    queued: usize,
    now: tokio::time::Instant,
) -> bool {
    if !limit.exceeded(queued, &replica.feed.soft_since, || now) {
        return false;
    }
    eprintln!("Dropping replica {id}: {queued} bytes queued, past its output buffer limit");
    // Also stops a write the replica is not reading.
    replica.feed.drop_replica("too much queued");
    true
}

/// A new random replication ID: 40 hex digits, as Redis makes one for each
/// server start. A leader that restarts with other data then has another
/// ID, so no replica, nor a replica's replica, continues its old stream on
/// the new data. Also the server's `run_id`, as Redis makes both alike.
pub(crate) fn new_replid() -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write;
    use std::hash::{BuildHasher, Hasher};
    let mut seed = Sha256::new();
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    seed.update(now.unwrap_or_default().as_nanos().to_le_bytes());
    seed.update(std::process::id().to_le_bytes());
    // Keyed at random, and differently for each hub in the process.
    let keyed = std::collections::hash_map::RandomState::new().build_hasher();
    seed.update(keyed.finish().to_le_bytes());
    seed.finalize()[..20]
        .iter()
        .fold(String::with_capacity(40), |mut id, byte| {
            let _ = write!(id, "{byte:02x}");
            id
        })
}

/// Shared by the hub and the task that forwards a replica's stream.
#[derive(Default)]
struct FeedState {
    queued: Cell<usize>,
    /// The replica's soft limit, its hub's `replica_limit.soft`, below
    /// which `soft_since` starts over.
    soft_limit: Cell<usize>,
    /// When `queued` was first seen at or past the soft limit, since
    /// which it has stayed there.
    soft_since: Cell<Option<tokio::time::Instant>>,
    /// Interrupts the forwarding task once the replica is dropped.
    dropped: Notify,
    /// Why the hub dropped the replica, once it has.
    reason: Cell<&'static str>,
}

impl FeedState {
    /// Note that the connection has taken `len` more of the queued bytes.
    /// Once what is left is under the soft limit, its time starts over, as
    /// Redis' `clientsCron` resets it on seeing the buffer below the limit.
    fn taken(&self, len: usize) {
        let queued = self.queued.get() - len;
        self.queued.set(queued);
        if queued < self.soft_limit.get() {
            self.soft_since.set(None);
        }
    }

    /// Interrupt the replica's task, which then fails with `reason`.
    fn drop_replica(&self, reason: &'static str) {
        self.reason.set(reason);
        // A permit, so a task not yet waiting still sees it.
        self.dropped.notify_one();
    }

    /// Completes once the hub drops the replica, with the error to end its
    /// task with.
    async fn dropped(&self) -> anyhow::Error {
        self.dropped.notified().await;
        anyhow!("Replica dropped: {}", self.reason.get())
    }
}

/// The stream queued for one replica.
pub struct ReplicaFeed {
    rx: mpsc::UnboundedReceiver<Bytes>,
    state: Rc<FeedState>,
}

impl ReplicaFeed {
    /// Completes once the hub drops this replica, for queueing too much or
    /// so that it syncs again, with the error to end its task with.
    pub async fn dropped(&self) -> anyhow::Error {
        self.state.dropped().await
    }

    /// A check of how many bytes are queued for this replica and not yet
    /// written to its connection.
    pub fn queued_check(&self) -> Box<dyn Fn() -> usize> {
        let state = Rc::clone(&self.state);
        Box::new(move || state.queued.get())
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
            // Left out of `maxmemory`, as the snapshot Redis' child makes.
            let rdb = alloc::uncounted(|| encode(&flag))
                .map(alloc::exempt)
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

/// A stretch of the replication stream, in chunks of exactly
/// `BACKLOG_CHUNK` bytes and a shorter tail, so a replica sent it takes a
/// few chunks rather than one message per write, and `after` finds where
/// to start at once.
#[derive(Default)]
struct KeptWrites {
    chunks: VecDeque<Bytes>,
    /// The writes after the last chunk.
    tail: Vec<u8>,
    /// Bytes in `chunks` and `tail`.
    len: usize,
}

/// Bytes per chunk of kept writes.
const BACKLOG_CHUNK: usize = 64 * 1024;

impl KeptWrites {
    /// Append `msg`, split so no chunk is longer than `BACKLOG_CHUNK`, so
    /// trimming can drop the old part of a large write.
    fn push(&mut self, mut msg: &[u8]) {
        self.len += msg.len();
        while !msg.is_empty() {
            let take = msg.len().min(BACKLOG_CHUNK - self.tail.len());
            self.tail.extend_from_slice(&msg[..take]);
            msg = &msg[take..];
            if self.tail.len() == BACKLOG_CHUNK {
                self.chunks
                    .push_back(Bytes::from(std::mem::take(&mut self.tail)));
            }
        }
    }

    /// The bytes after the first `skip`, which must be at most `len`.
    fn after(&self, skip: usize) -> impl Iterator<Item = Bytes> + '_ {
        // Every chunk is full, so the first one needed is found at once,
        // without walking those before it.
        let whole = (skip / BACKLOG_CHUNK).min(self.chunks.len());
        let rest = skip - whole * BACKLOG_CHUNK;
        let (first_from, tail_from) = if whole == self.chunks.len() {
            (0, rest)
        } else {
            (rest, 0)
        };
        let chunks = self
            .chunks
            .range(whole..)
            .enumerate()
            .map(move |(i, chunk)| {
                if i == 0 {
                    chunk.slice(first_from..)
                } else {
                    chunk.clone()
                }
            });
        let tail =
            (tail_from < self.tail.len()).then(|| Bytes::copy_from_slice(&self.tail[tail_from..]));
        chunks.chain(tail)
    }

    /// Drop whole chunks from the front while at least `keep` bytes would
    /// stay, and return how many bytes were dropped.
    fn trim(&mut self, keep: usize) -> usize {
        let mut dropped = 0;
        while let Some(front) = self.chunks.front() {
            if self.len - front.len() < keep {
                break;
            }
            self.len -= front.len();
            dropped += front.len();
            self.chunks.pop_front();
        }
        dropped
    }
}

/// The snapshot being encoded, and the writes published since it was
/// taken, which a replica that joins it must apply after it.
struct PendingSync {
    snapshot: Weak<SharedSnapshot>,
    writes: KeptWrites,
}

/// How much of the stream the backlog keeps, at least, unless set
/// otherwise: Redis' default `repl-backlog-size`.
const BACKLOG_SIZE: usize = 1024 * 1024;

/// The smallest backlog, to which Redis raises a smaller
/// `repl-backlog-size`.
const MIN_BACKLOG_SIZE: usize = 16 * 1024;

/// How long a leader keeps its backlog once it has no replicas, unless set
/// otherwise: Redis' default `repl-backlog-ttl`.
const BACKLOG_TTL: Duration = Duration::from_hours(1);

/// The latest stretch of the replication stream, from which a replica that
/// reconnects may continue, as Redis' replication backlog.
struct Backlog {
    /// The replication offset just before the first byte kept.
    start: usize,
    /// How many bytes to keep, at least.
    size: usize,
    writes: KeptWrites,
}

impl Backlog {
    fn new(start: usize, size: usize) -> Self {
        Self {
            start,
            size,
            writes: KeptWrites::default(),
        }
    }

    /// Keep at least `size` bytes from now on, dropping the oldest past it.
    fn resize(&mut self, size: usize) {
        self.size = size;
        self.start += self.writes.trim(size);
    }

    fn push(&mut self, msg: &[u8]) {
        if let Some(skip) = msg.len().checked_sub(self.size) {
            // It alone fills the backlog, so only its end is copied.
            self.start += self.writes.len + skip;
            self.writes = KeptWrites::default();
            self.writes.push(&msg[skip..]);
            return;
        }
        self.writes.push(msg);
        self.start += self.writes.trim(self.size);
    }

    /// The offset of the last byte kept.
    fn end(&self) -> usize {
        self.start + self.writes.len
    }
}

/// The backlog's state, as `INFO` reports it.
#[derive(Debug, PartialEq, Eq)]
pub struct BacklogStatus {
    /// Whether there is a backlog: `repl_backlog_active`.
    pub active: bool,
    /// How many bytes it keeps, at least: `repl_backlog_size`.
    pub size: usize,
    /// The offset of its first byte, counted from 1, or 0 with no backlog:
    /// `repl_backlog_first_byte_offset`.
    pub first_byte_offset: usize,
    /// How many bytes it holds: `repl_backlog_histlen`.
    pub histlen: usize,
}

/// The replication ID a replica had before its leader's changed, as Redis'
/// `replid2`: its own replicas may still continue under it.
struct PreviousId {
    id: String,
    /// The offset the stream under it ended at.
    end: usize,
}

impl PendingSync {
    fn new(snapshot: &Rc<SharedSnapshot>) -> Self {
        Self {
            snapshot: Rc::downgrade(snapshot),
            writes: KeptWrites::default(),
        }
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
    /// Like `REPL_TIMEOUT`, which it is unless set otherwise.
    timeout: Cell<Duration>,
    /// Like `REPL_PING_PERIOD`, which it is unless set otherwise.
    ping_period: Duration,
    next_id: Cell<usize>,
    replicas: RefCell<HashMap<usize, Replica, RandomState>>,
    /// The replication ID of the stream: `master_replid`. On a replica,
    /// its leader's, adopted at each full resync.
    replid: RefCell<String>,
    /// The ID before the leader's last changed, on a replica.
    previous_id: RefCell<Option<PreviousId>>,
    /// Bytes of the replication stream so far: `master_repl_offset`. On a
    /// replica, the leader's stream it has applied.
    offset: Cell<usize>,
    /// The end of the stream, from which a replica may continue. A leader
    /// keeps one from its first replica on, as Redis does, until it has had
    /// none for `backlog_ttl`. A replica keeps one from its first sync on.
    backlog: RefCell<Option<Backlog>>,
    /// How many bytes the backlog keeps, at least: `repl-backlog-size`.
    backlog_size: Cell<usize>,
    /// A replica's output limits, `client-output-buffer-limit replica`.
    replica_base_limit: Cell<OutputLimit>,
    /// `replica_base_limit`, raised to `backlog_size` as Redis raises it.
    replica_limit: Cell<OutputLimit>,
    /// How long a leader keeps its backlog with no replicas, or forever if
    /// `None`: `repl-backlog-ttl`.
    backlog_ttl: Option<Duration>,
    /// Since when a leader that has a backlog has had no replicas.
    no_replicas_since: Cell<Option<Instant>>,
    /// Whether this hub serves a replica, whose backlog is kept whether or
    /// not it has replicas of its own, as Redis does.
    follows_leader: Cell<bool>,
    /// Whether `PING`s are held, as Redis holds them while a `FAILOVER`
    /// with a timeout pauses writes, so they do not move the offset the
    /// replicas must reach.
    pings_held: Cell<bool>,
    /// Whether a `GETACK` waits for a pause to end (see
    /// [`defer_acks`](Self::defer_acks)).
    acks_deferred: Cell<bool>,
    /// Wakes `WAIT` callers when a replica acknowledges.
    acked: Notify,
    /// The snapshot that replicas asking for a full resync now share.
    pending: RefCell<Option<PendingSync>>,
    /// Snapshots started for replicas, whether or not a replica may still
    /// join them, until they are encoded or no replica waits for them.
    encoding: RefCell<Vec<Weak<SharedSnapshot>>>,
    /// Snapshots encoded so far: `rdb_saves`.
    rdb_saves: Cell<usize>,
    /// The database the stream is in at its current offset: on a leader,
    /// the one it last sent a `SELECT` for, or `None` before the next
    /// write must send one, as Redis' `slaveseldb`; on a replica, the one
    /// its leader selected last. A snapshot records it, as Redis'
    /// `repl-stream-db`, since a replica of this one starts the stream
    /// after it in that database.
    stream_db: Cell<Option<usize>>,
    /// Held by a test to hold up every snapshot encoding until it lets go.
    encoding_hold: Option<Arc<Mutex<()>>>,
}

/// `REPLCONF GETACK *`, which asks a replica to acknowledge its offset.
const GETACK: &[u8] = b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n";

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
            timeout: Cell::new(timeout),
            ping_period: REPL_PING_PERIOD,
            next_id: Cell::default(),
            replicas: RefCell::default(),
            replid: RefCell::new(new_replid()),
            previous_id: RefCell::default(),
            offset: Cell::default(),
            backlog: RefCell::default(),
            backlog_size: Cell::new(BACKLOG_SIZE),
            replica_base_limit: Cell::new(REPLICA_LIMIT),
            replica_limit: Cell::new(REPLICA_LIMIT.at_least(BACKLOG_SIZE)),
            backlog_ttl: Some(BACKLOG_TTL),
            no_replicas_since: Cell::default(),
            follows_leader: Cell::default(),
            pings_held: Cell::default(),
            acks_deferred: Cell::default(),
            acked: Notify::default(),
            pending: RefCell::default(),
            encoding: RefCell::default(),
            rdb_saves: Cell::default(),
            stream_db: Cell::default(),
            encoding_hold: None,
        }
    }

    /// This hub, dropping replicas after `timeout` without progress, and
    /// on a replica giving up on a leader silent for as long: `repl-timeout`.
    #[must_use]
    pub fn with_timeout(self, timeout: Duration) -> Self {
        self.set_timeout(timeout);
        self
    }

    /// Drop replicas, and give up on a leader, after `timeout` without
    /// progress from now on, as `CONFIG SET repl-timeout` does: links
    /// already up take it within a second, as Redis' cron reads it.
    pub fn set_timeout(&self, timeout: Duration) {
        self.timeout.set(timeout);
    }

    /// This hub, pinging its replicas once its stream has carried nothing
    /// for `period`: `repl-ping-replica-period`.
    #[must_use]
    pub fn with_ping_period(mut self, period: Duration) -> Self {
        self.ping_period = period;
        self
    }

    /// How long the stream may carry nothing before a leader pings its
    /// replicas: `repl-ping-replica-period`.
    #[must_use]
    pub fn ping_period(&self) -> Duration {
        self.ping_period
    }

    /// On a leader, `PING` the replicas whenever the stream has carried
    /// nothing for the ping period, as Redis' `replicationCron` does, so a
    /// replica can tell an idle leader from a dead link. The `PING` goes
    /// into the stream and counts in the offset. Checked once a second, as
    /// Redis' cron does, or once a period if that is shorter. A replica
    /// sends none of its own: it passes on its leader's. Runs on replicas
    /// too, which may be promoted. Each tick also drops any replica past
    /// its output buffer limit, leader or not, as Redis' `clientsCron`.
    pub async fn ping_replicas(&self) {
        const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
        // At least a millisecond, so a zero period cannot stop the task.
        let period = self.ping_period.max(Duration::from_millis(1));
        let mut ticks = time::interval(period.min(Duration::from_secs(1)));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut last_io = ticks.tick().await;
        let mut seen = self.offset();
        loop {
            // The time the tick was due, so a late wake-up does not put
            // off the next `PING` by a tick.
            let now = ticks.tick().await;
            self.expire_backlog();
            self.check_output_limits();
            if self.offset() != seen {
                last_io = now;
            } else if !self.follows_leader.get()
                && !self.pings_held.get()
                && self.num_replicas() > 0
                && now.duration_since(last_io) >= period
            {
                self.publish(PING);
                last_io = now;
            }
            seen = self.offset();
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

    /// This hub, with a backlog that keeps at least `size` bytes, or
    /// `MIN_BACKLOG_SIZE` if more, and that a leader frees once it has had
    /// no replicas for `ttl`, or never if `ttl` is zero, as Redis'
    /// `repl-backlog-size` and `repl-backlog-ttl`.
    #[must_use]
    pub fn with_backlog(mut self, size: usize, ttl: Duration) -> Self {
        self.set_backlog_size(size);
        self.backlog_ttl = (!ttl.is_zero()).then_some(ttl);
        self
    }

    /// Keep at least `size` bytes in the backlog, or `MIN_BACKLOG_SIZE` if
    /// more, from now on, as Redis' `resizeReplicationBacklog`: the backlog
    /// there is drops its oldest bytes past the new size, and replicas'
    /// output limits are raised to it, or lowered back.
    pub fn set_backlog_size(&self, size: usize) {
        self.store_backlog_size(size);
        self.resize_backlog();
    }

    /// Keep `size` as the backlog's size, as [`ReplicationHub::set_backlog_size`]
    /// does, and raise replicas' output limits to it, but leave the backlog
    /// as it is until [`ReplicationHub::resize_backlog`], as Redis' `CONFIG
    /// SET` sets `repl-backlog-size` before it applies it.
    pub fn store_backlog_size(&self, size: usize) {
        self.backlog_size.set(size.max(MIN_BACKLOG_SIZE));
        self.update_replica_limit();
    }

    /// Resize the backlog to the size kept, as Redis' `updateReplBacklogSize`:
    /// it drops its oldest bytes past it.
    pub fn resize_backlog(&self) {
        if let Some(backlog) = self.backlog.borrow_mut().as_mut() {
            backlog.resize(self.backlog_size.get());
        }
    }

    /// Hold replicas to `limit` from now on, raised to the backlog size as
    /// Redis raises it: `client-output-buffer-limit replica`. Each replica
    /// is next checked against it as the stream grows, or by the cron.
    pub fn set_replica_output_limit(&self, limit: OutputLimit) {
        self.replica_base_limit.set(limit);
        self.update_replica_limit();
    }

    fn update_replica_limit(&self) {
        let limit = self
            .replica_base_limit
            .get()
            .at_least(self.backlog_size.get());
        self.replica_limit.set(limit);
        for replica in self.replicas.borrow().values() {
            replica.feed.soft_limit.set(limit.soft);
        }
    }

    /// The most a replica may start with queued, joining a snapshot or
    /// continuing from the backlog, so it has room under its hard limit
    /// for the writes made while it catches up.
    fn max_join_backlog(&self) -> usize {
        match self.replica_limit.get().hard {
            // No hard limit, which Redis takes as none, so no cap either.
            0 => usize::MAX,
            hard => decide::max_join_backlog(hard),
        }
    }

    /// A replica's hard and soft output limits, for tests of how a hub is
    /// built.
    #[cfg(test)]
    pub(crate) fn replica_limits(&self) -> (usize, usize) {
        let limit = self.replica_limit.get();
        (limit.hard, limit.soft)
    }

    /// How many bytes the backlog keeps, at least: `repl-backlog-size`.
    #[must_use]
    pub fn backlog_size(&self) -> usize {
        self.backlog_size.get()
    }

    /// How long a leader keeps its backlog with no replicas, zero for
    /// forever: `repl-backlog-ttl`.
    #[must_use]
    pub fn backlog_ttl(&self) -> Duration {
        self.backlog_ttl.unwrap_or_default()
    }

    /// Whether the leader keeps a backlog, so its writes count as bytes
    /// sent to replicas.
    #[must_use]
    pub fn has_backlog(&self) -> bool {
        self.backlog.borrow().is_some()
    }

    /// The state of the backlog, as `INFO` reports it.
    #[must_use]
    pub fn backlog_status(&self) -> BacklogStatus {
        self.expire_backlog();
        let backlog = self.backlog.borrow();
        BacklogStatus {
            active: backlog.is_some(),
            size: self.backlog_size.get(),
            // Counted from 1, as Redis counts it.
            first_byte_offset: backlog.as_ref().map_or(0, |b| b.start + 1),
            histlen: backlog.as_ref().map_or(0, |b| b.writes.len),
        }
    }

    /// On a leader that has had no replicas for the backlog's TTL, free
    /// the backlog, as Redis' replication cron does. Checked on each tick
    /// of the leader's ping timer, and whenever the backlog is used or
    /// reported, so no one sees it after the TTL.
    ///
    /// Unlike Redis, the ID stays. Redis stops counting the offset without
    /// a backlog, so under the same ID a later backlog could hold writes at
    /// offsets an old replica has other writes at. Here the offset counts
    /// every write, so an offset under this ID always names one point in
    /// one stream, and a replica within a later backlog has every byte
    /// before it.
    fn expire_backlog(&self) {
        let (Some(ttl), Some(since)) = (self.backlog_ttl, self.no_replicas_since.get()) else {
            return;
        };
        if !self.follows_leader.get() && since.elapsed() > ttl {
            eprintln!("Freeing the replication backlog after {ttl:?} without replicas");
            *self.backlog.borrow_mut() = None;
            self.no_replicas_since.set(None);
        }
    }

    /// Drop each replica whose queue has stayed past the soft limit for
    /// too long, as Redis' `clientsCron` checks every client each second,
    /// so an idle stream does not keep one until it next grows.
    fn check_output_limits(&self) {
        let now = tokio::time::Instant::now();
        let mut replicas = self.replicas.borrow_mut();
        let before = replicas.len();
        replicas.retain(|id, replica| {
            !over_limit(
                &self.replica_limit.get(),
                *id,
                replica,
                replica.feed.queued.get(),
                now,
            )
        });
        let dropped = replicas.len() < before;
        drop(replicas);
        if dropped {
            self.note_replicas_gone();
        }
    }

    /// Start the backlog's TTL if the last replica has gone.
    fn note_replicas_gone(&self) {
        if self.replicas.borrow().is_empty()
            && self.no_replicas_since.get().is_none()
            && self.backlog.borrow().is_some()
        {
            self.no_replicas_since.set(Some(Instant::now()));
        }
    }

    /// Write `bytes` to a replica, failing if it takes none of them for
    /// the replica timeout. Large writes go in pieces, so a slow replica
    /// that keeps reading is not dropped.
    ///
    /// # Errors
    /// Returns an error if the write fails or stalls.
    pub async fn write_to_replica(&self, conn: &mut ConnWriter<'_>, bytes: &[u8]) -> Result<()> {
        self.write_in_pieces(conn, bytes, |_| ()).await
    }

    /// [`write_to_replica`](Self::write_to_replica), calling `taken` with
    /// the length of each piece once the connection has it.
    async fn write_in_pieces(
        &self,
        conn: &mut ConnWriter<'_>,
        bytes: &[u8],
        mut taken: impl FnMut(usize),
    ) -> Result<()> {
        /// Small enough that a reading replica finishes each piece well
        /// within the timeout.
        const PIECE: usize = 64 * 1024;
        for piece in bytes.chunks(PIECE) {
            let limit = self.timeout();
            let Ok(written) = time::timeout(limit, conn.write_all(piece)).await else {
                bail!("Replica timed out: it took nothing for {limit:?}");
            };
            written?;
            taken(piece.len());
        }
        Ok(())
    }

    /// Append part of the replication stream to it and forward it to every
    /// replica: on a leader, an already RESP-encoded command; on a replica,
    /// each request its leader sent, as received, and as many newlines as
    /// the bytes of the empty arrays and blank lines it skipped.
    pub fn publish(&self, msg: &[u8]) {
        self.offset.set(self.offset.get() + msg.len());
        self.expire_backlog();
        if let Some(backlog) = self.backlog.borrow_mut().as_mut() {
            backlog.push(msg);
        }
        let mut pending = self.pending.borrow_mut();
        // A replica joining later would soon be dropped for queueing too
        // much, so it had better take a snapshot of its own.
        if pending.as_ref().is_some_and(|p| {
            p.joinable().is_none() || p.writes.len + msg.len() > self.max_join_backlog()
        }) {
            *pending = None;
        }
        let mut replicas = self.replicas.borrow_mut();
        if replicas.is_empty() && pending.is_none() {
            return;
        }
        if let Some(pending) = pending.as_mut() {
            pending.writes.push(msg);
        }
        // A copy, so queued messages do not pin the sender's read buffer,
        // made only once a replica takes it.
        let mut copy = None;
        let now = tokio::time::Instant::now();
        let limit = self.replica_limit.get();
        replicas.retain(|id, replica| {
            let queued = replica.feed.queued.get() + msg.len();
            if over_limit(&limit, *id, replica, queued, now) {
                return false;
            }
            replica.feed.queued.set(queued);
            let copy = copy.get_or_insert_with(|| Bytes::copy_from_slice(msg));
            replica.sender.send(copy.clone()).is_ok()
        });
        drop(replicas);
        self.note_replicas_gone();
    }

    /// How long a replication link may make no progress: `repl-timeout`.
    #[must_use]
    pub fn timeout(&self) -> Duration {
        self.timeout.get()
    }

    #[must_use]
    pub fn offset(&self) -> usize {
        self.offset.get()
    }

    /// The replication ID of the stream: `master_replid`.
    #[must_use]
    pub fn replid(&self) -> String {
        self.replid.borrow().clone()
    }

    /// The ID the stream had before it last changed, and the offset of the
    /// first byte a replica may not continue from under it: Redis'
    /// `master_replid2` and `second_repl_offset`.
    #[must_use]
    pub fn previous_replid(&self) -> Option<(String, usize)> {
        let previous = self.previous_id.borrow();
        previous.as_ref().map(|p| (p.id.clone(), p.end + 1))
    }

    /// The database the stream is in at the current offset.
    #[must_use]
    pub fn stream_db(&self) -> usize {
        self.stream_db.get().unwrap_or(0)
    }

    /// On a replica, record the database its leader's stream is now in.
    pub fn set_stream_db(&self, db: usize) {
        self.stream_db.set(Some(db));
    }

    /// On a leader, publish `frame`, a write made in database `db`, after a
    /// `SELECT` if the stream is in another. Returns the offset `frame`
    /// starts at.
    pub fn publish_in(&self, db: usize, frame: &[u8]) -> usize {
        if self.stream_db.get() != Some(db) {
            self.publish(&block::select_frame(db));
            self.stream_db.set(Some(db));
        }
        let start = self.offset.get();
        self.publish(frame);
        start
    }

    /// On a leader, publish the writes of a transaction as one piece (see
    /// [`Block::encode`]).
    pub(super) fn publish_block(&self, block: &Block) {
        let mut selected = self.stream_db.get();
        let bytes = block.encode(&mut selected);
        self.stream_db.set(selected);
        if !bytes.is_empty() {
            self.publish(&bytes);
        }
    }

    /// On a replica that is about to load a new leader's snapshot: drop its
    /// own replicas, so they resync too, and its backlog, which holds a
    /// stream they could no longer continue, as Redis'
    /// `replicationAttachToNewMaster`.
    pub fn attach_to_new_leader(&self) {
        self.follows_leader.set(true);
        self.disconnect_replicas("its leader sent a new snapshot");
        *self.backlog.borrow_mut() = None;
    }

    /// On a replica that has loaded its leader's snapshot: take on the
    /// leader's replication ID and offset, and keep a backlog from there,
    /// so its own replicas share both and may later continue.
    pub fn adopt(&self, replid: &str, offset: usize) {
        self.follows_leader.set(true);
        replid.clone_into(&mut self.replid.borrow_mut());
        *self.previous_id.borrow_mut() = None;
        self.offset.set(offset);
        *self.backlog.borrow_mut() = Some(Backlog::new(offset, self.backlog_size.get()));
    }

    /// On a replica whose leader continued its stream under a new ID: take
    /// it on, keeping the old one valid up to the current offset, and drop
    /// its own replicas so they learn the new ID, as Redis does. They may
    /// continue under either.
    pub fn change_replid(&self, replid: &str) {
        self.shift_replid(replid.to_owned());
        self.disconnect_replicas("its leader changed its replication ID");
    }

    /// `DEBUG CHANGE-REPL-ID`: start a new replication ID and forget the
    /// previous one, as Redis' `changeReplicationId` and
    /// `clearReplicationId2` do. Replicas stay connected.
    pub fn reset_replid(&self) {
        self.replid.replace(new_replid());
        *self.previous_id.borrow_mut() = None;
    }

    /// On a leader about to follow one: stop pinging its replicas, as it
    /// will pass on its leader's pings, and keep its backlog for good, as
    /// a replica does. Its replicas stay, to continue once it syncs, as in
    /// Redis' `replicationSetMaster`.
    pub fn become_replica(&self) {
        self.follows_leader.set(true);
    }

    /// On a replica promoted to leader, as Redis' `replicationUnsetMaster`:
    /// start a new ID, keeping the leader's valid up to the offset reached,
    /// as `shiftReplicationId` does, so the leader's other replicas may
    /// continue from here. Its own replicas are dropped, to reconnect and
    /// learn the new ID. The next write sends a `SELECT` first, and the
    /// backlog's TTL starts now.
    pub fn become_leader(&self) {
        self.follows_leader.set(false);
        self.shift_replid(new_replid());
        self.disconnect_replicas("it was promoted to leader");
        self.stream_db.set(None);
        if self.backlog.borrow().is_some() {
            self.no_replicas_since.set(Some(Instant::now()));
        }
    }

    /// Make `replid` the replication ID, keeping the old one valid up to
    /// the current offset.
    fn shift_replid(&self, replid: String) {
        let (id, end) =
            decide::shift_replid(&mut *self.replid.borrow_mut(), replid, self.offset.get());
        *self.previous_id.borrow_mut() = Some(PreviousId { id, end });
    }

    /// Drop every replica, as Redis' `disconnectSlaves`.
    fn disconnect_replicas(&self, reason: &'static str) {
        *self.pending.borrow_mut() = None;
        for (id, replica) in self.replicas.borrow_mut().drain() {
            eprintln!("Dropping replica {id}: {reason}");
            replica.feed.drop_replica(reason);
        }
        self.note_replicas_gone();
    }

    /// Add a replica that asks to continue the stream under `replid` from
    /// `psync_offset`, the first byte it does not have, if the backlog
    /// still holds the stream from there, as Redis'
    /// `masterTryPartialResynchronization`. Return its ID and its feed,
    /// which starts with the rest of the stream, as `run_replica` takes.
    ///
    /// Unlike Redis, a replica further behind than `max_join_backlog`
    /// resyncs in full: it would soon be dropped for queueing too much, and
    /// would only ask to continue from the same point again.
    #[must_use]
    pub fn partial_sync(&self, replid: &str, psync_offset: i64) -> Option<(usize, ReplicaFeed)> {
        // It has every byte before the one it asks for.
        let has = usize::try_from(psync_offset.checked_sub(1)?).ok()?;
        let known = decide::knows_stream(
            replid,
            has,
            self.replid.borrow().as_str(),
            self.previous_id
                .borrow()
                .as_ref()
                .map(|p| (p.id.as_str(), p.end)),
        );
        if !known {
            return None;
        }
        self.expire_backlog();
        let backlog = self.backlog.borrow();
        let backlog = backlog.as_ref()?;
        let len =
            decide::partial_resync(backlog.start, backlog.end(), has, self.max_join_backlog())?;
        Some(self.register(backlog.writes.after(has - backlog.start), len))
    }

    #[must_use]
    pub fn num_acked(&self, offset: usize) -> usize {
        let replicas = self.replicas.borrow();
        decide::num_acked(replicas.values().map(|r| (r.online, r.acked)), offset)
    }

    /// How many online replicas reported their AOF fsynced up to `offset`,
    /// in a `FACK`, as Redis' `replicationCountAOFAcksByOffset`.
    #[must_use]
    pub fn num_aof_acked(&self, offset: usize) -> usize {
        let replicas = self.replicas.borrow();
        decide::num_acked(replicas.values().map(|r| (r.online, r.aof_acked)), offset)
    }

    /// Wait until some replica acknowledges again.
    pub async fn ack_received(&self) {
        self.acked.notified().await;
    }

    /// Hold `PING`s to the replicas, or send them again.
    pub fn hold_pings(&self, held: bool) {
        self.pings_held.set(held);
    }

    /// Note the address replica `id` is known by: `ip`, and the port it
    /// listens on.
    pub fn set_replica_addr(&self, id: usize, ip: String, port: u16) {
        if let Some(replica) = self.replicas.borrow_mut().get_mut(&id) {
            replica.addr = (ip, port);
        }
    }

    /// Whether the first replica known by `host` and `port` has had its
    /// snapshot sent, or `None` if no replica is known by them.
    #[must_use]
    pub fn replica_online(&self, host: &str, port: i64) -> Option<bool> {
        self.by_addr(host, port).map(|replica| replica.online)
    }

    /// The address of a replica that acknowledged the whole stream, as
    /// Redis' `updateFailoverStatus` looks for one: the first known by
    /// `target`, or else the first, oldest first, of any.
    #[must_use]
    pub fn caught_up(&self, target: Option<(&str, u16)>) -> Option<(String, u16)> {
        let replicas = self.replicas.borrow();
        let mut ids: Vec<_> = replicas.keys().copied().collect();
        ids.sort_unstable();
        let oldest_first = ids.into_iter().map(|id| {
            let replica = &replicas[&id];
            (replica, replica.acked)
        });
        let is_target = target
            .map(|(host, port)| move |replica: &&Replica| replica.known_by(host, i64::from(port)));
        decide::caught_up(oldest_first, is_target, self.offset.get())
            .map(|replica| replica.addr.clone())
    }

    fn by_addr(&self, host: &str, port: i64) -> Option<Ref<'_, Replica>> {
        let replicas = self.replicas.borrow();
        Ref::filter_map(replicas, |replicas| Self::by_addr_in(replicas, host, port)).ok()
    }

    /// The oldest replica known by `host`, matched as Redis does, without
    /// case, and `port`.
    fn by_addr_in<'a>(
        replicas: &'a HashMap<usize, Replica, RandomState>,
        host: &str,
        port: i64,
    ) -> Option<&'a Replica> {
        let mut ids: Vec<_> = replicas.keys().copied().collect();
        ids.sort_unstable();
        ids.into_iter()
            .map(|id| &replicas[&id])
            .find(|replica| replica.known_by(host, port))
    }

    /// Whether a snapshot for replicas is being encoded, as Redis' RDB
    /// child for a full resync, which an AOF rewrite waits for. It counts
    /// even once replicas joining later take a snapshot of their own.
    #[must_use]
    pub fn saving(&self) -> bool {
        let mut encoding = self.encoding.borrow_mut();
        encoding.retain(|snapshot| snapshot.upgrade().is_some_and(|s| !s.is_done()));
        !encoding.is_empty()
    }

    #[must_use]
    pub fn rdb_saves(&self) -> usize {
        self.rdb_saves.get()
    }

    /// Count saves from zero again, as `CONFIG RESETSTAT` does.
    pub fn reset_rdb_saves(&self) {
        self.rdb_saves.set(0);
    }

    /// Count a save of the RDB file in `rdb_saves`, as Redis counts its
    /// saves to disk with its snapshots for replicas.
    pub fn count_rdb_save(&self) {
        self.rdb_saves.set(self.rdb_saves.get() + 1);
    }

    /// The replicas whose snapshot has been sent, oldest first, each with
    /// the address and port it listens at and the offset it acknowledged,
    /// as `ROLE` lists them.
    #[must_use]
    pub fn online_replicas(&self) -> Vec<(String, i64, usize)> {
        let replicas = self.replicas.borrow();
        let mut online: Vec<_> = replicas
            .iter()
            .filter(|(_, replica)| replica.online)
            .map(|(&id, replica)| {
                let (ip, port) = replica.addr.clone();
                (id, (ip, i64::from(port), replica.acked))
            })
            .collect();
        online.sort_unstable_by_key(|&(id, _)| id);
        online.into_iter().map(|(_, replica)| replica).collect()
    }

    /// Whether every replica has acknowledged the whole stream, so a
    /// `SHUTDOWN` need not wait for any, as Redis' `isReadyToShutdown`.
    #[must_use]
    pub fn replicas_caught_up(&self) -> bool {
        let offset = self.offset.get();
        self.replicas
            .borrow()
            .values()
            .all(|replica| replica.acked == offset)
    }

    /// Ask every replica to acknowledge its offset now, as `WAIT` does.
    pub fn request_acks(&self) {
        self.publish(GETACK);
    }

    /// Note that a `GETACK` waits for a pause to end, as Redis' flag
    /// `get_ack_from_slaves` waits, so those asked for meanwhile go as
    /// one. Return whether none waited before.
    pub fn defer_acks(&self) -> bool {
        !self.acks_deferred.replace(true)
    }

    /// Whether a `GETACK` waits for a pause to end, or for the task that
    /// sends it once the pause has.
    #[must_use]
    pub fn acks_deferred(&self) -> bool {
        self.acks_deferred.get()
    }

    /// The pause a deferred `GETACK` waited for ended.
    pub fn end_deferred_acks(&self) {
        self.acks_deferred.set(false);
    }

    /// The most bytes of the stream queued for any one replica, which
    /// Redis counts once in its shared replication buffer.
    #[must_use]
    pub fn max_queued(&self) -> usize {
        self.replicas
            .borrow()
            .values()
            .map(|replica| replica.feed.queued.get())
            .max()
            .unwrap_or(0)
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
    /// Sharing relies on every change to the store being published: on a
    /// replica, the follower publishes each request from its leader as it
    /// applies it.
    pub fn full_sync(
        &self,
        snapshot: impl FnOnce() -> Snapshot,
    ) -> (usize, ReplicaFeed, Rc<SharedSnapshot>) {
        let hold = self.encoding_hold.clone();
        let stream_db = self.stream_db();
        // A leader starts the replica's feed with a `SELECT`, as Redis'
        // `replicationSetupSlaveForFullResync` resets `slaveseldb`. A
        // replica passes on its leader's stream as it is.
        if !self.follows_leader.get() {
            self.stream_db.set(None);
        }
        self.full_sync_with(|| {
            let snapshot = snapshot().in_stream_db(stream_db);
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
        encoder: impl FnOnce() -> E,
    ) -> (usize, ReplicaFeed, Rc<SharedSnapshot>)
    where
        E: FnOnce(&AtomicBool) -> Result<Vec<u8>> + Send + 'static,
    {
        self.create_backlog();
        let pending = self.pending.borrow();
        if let Some((shared, pending)) = pending.as_ref().and_then(|p| Some((p.joinable()?, p))) {
            let (id, feed) = self.register(pending.writes.after(0), pending.writes.len);
            return (id, feed, shared);
        }
        drop(pending);
        let (id, feed) = self.register([], 0);
        // Taken before anything yields, so it holds every write up to the
        // offset and none after it.
        let shared = SharedSnapshot::encode(encoder(), self.offset.get());
        self.encoding.borrow_mut().push(Rc::downgrade(&shared));
        self.rdb_saves.set(self.rdb_saves.get() + 1);
        *self.pending.borrow_mut() = Some(PendingSync::new(&shared));
        (id, feed, shared)
    }

    /// Start a backlog at the current offset, if there is none, as Redis'
    /// `createReplicationBacklogIfNeeded` does when a leader gets its first
    /// replica, so replicas may continue from then on.
    ///
    /// Redis also takes a new replication ID then, since it counts the
    /// offset only while it has a backlog. Here the offset counts every
    /// write, so the stream under the ID needs no new start: see
    /// [`expire_backlog`](Self::expire_backlog).
    fn create_backlog(&self) {
        self.expire_backlog();
        let mut backlog = self.backlog.borrow_mut();
        if backlog.is_none() {
            *backlog = Some(Backlog::new(self.offset.get(), self.backlog_size.get()));
        }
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
            soft_limit: Cell::new(self.replica_limit.get().soft),
            ..FeedState::default()
        });
        self.no_replicas_since.set(None);
        self.replicas.borrow_mut().insert(
            id,
            Replica {
                sender,
                feed: Rc::clone(&state),
                // Like Redis, which counts a replica for `WAIT` only once it
                // acknowledges the offset.
                acked: 0,
                aof_acked: 0,
                online: false,
                addr: (String::new(), 0),
            },
        );
        (id, ReplicaFeed { rx, state })
    }

    /// Drop replica `id`. A snapshot it alone waited for is cancelled once
    /// its handle goes, so the writes kept for it are freed here.
    pub fn unregister(&self, id: usize) {
        self.replicas.borrow_mut().remove(&id);
        self.note_replicas_gone();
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
    /// Each part of the stream waits until `aof` holds it (see
    /// [`AofWriter::until_written`](super::aof::AofWriter::until_written)), so with `appendfsync always` a
    /// replica never gets a write this server's AOF lacks, as Redis
    /// writes `aof_buf` before it writes to replicas, and exits if it
    /// cannot.
    ///
    /// A replica that synced with `SYNC` never acknowledges, so unless it
    /// `acknowledges`, it is not dropped for keeping silent, as Redis does
    /// not time out a `CLIENT_PRE_PSYNC` replica.
    ///
    /// `written` hears the length of each piece of the stream the
    /// connection takes, as Redis counts the stream, but not the snapshot,
    /// in the bytes written to a replica.
    ///
    /// # Errors
    /// Returns an error if writing to the replica fails, if it sends
    /// nothing for the replica timeout, or if the hub drops it.
    pub async fn run_replica(
        &self,
        conn: &mut ClientConn,
        id: usize,
        feed: ReplicaFeed,
        aof: &AppendOnly,
        acknowledges: bool,
        written: impl Fn(usize),
    ) -> Result<()> {
        if let Some(replica) = self.replicas.borrow_mut().get_mut(&id) {
            // Like Redis, which counts only online replicas for `WAIT`.
            replica.online = true;
        }
        // Its snapshot is encoded, so no replica may join it any more.
        self.drop_stale_sync();
        let result = self
            .forward(conn, id, feed, aof, acknowledges, written)
            .await;
        self.unregister(id);
        result
    }

    async fn forward(
        &self,
        conn: &mut ClientConn,
        id: usize,
        feed: ReplicaFeed,
        aof: &AppendOnly,
        acknowledges: bool,
        written: impl Fn(usize),
    ) -> Result<()> {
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
        let silence = async {
            if acknowledges {
                // TODO(#12): `silence` compares to the nanosecond, where Redis' leader compares
                // whole seconds with `>` and so drops a silent replica only after about timeout+1
                // seconds. With `repl-timeout 1` this drops a replica whose once-per-second
                // keepalive newlines Redis would accept. Fix: compare whole elapsed seconds against
                // the timeout with `>` for the leader's check.
                silence(&heard, || self.timeout()).await
            } else {
                std::future::pending().await
            }
        };
        let writing = async {
            while let Some(msg) = rx.recv().await {
                // Published once its AOF bytes were appended, so this
                // waits for them too.
                // The AOF of now, which `CONFIG SET appendonly` may have
                // turned on or off since the replica connected.
                if let Some(aof) = aof.writer() {
                    aof.until_written().await;
                }
                // Each piece is counted until the connection has it, for
                // the limits and `omem`, which then counts it as unwritten.
                self.write_in_pieces(&mut writer, &msg, |len| {
                    state.taken(len);
                    written(len);
                })
                .await?;
            }
            Ok(())
        };
        tokio::select! {
            // What arrived is read before the deadline is checked, which
            // holds during a write too, as reads do not wait for writes.
            biased;
            () = reading => Ok(()),
            limit = silence => bail!("Replica timed out: nothing received for {limit:?}"),
            e = state.dropped() => Err(e),
            written = writing => written,
        }
    }

    /// Record `REPLCONF ACK <offset> [FACK <aof-offset>]` messages from
    /// replica `id`, as Redis' `replconfCommand`: the offset it applied,
    /// and the one its AOF is fsynced up to, if it has an AOF.
    fn record_acks(&self, id: usize, requests: &[Request]) {
        // Read as Redis' `getLongLongFromObject` reads them. A negative
        // offset is read, but is behind any offset already acknowledged.
        let parse = |offset: &[u8]| std::str::from_utf8(offset).ok().and_then(data::string2ll);
        let mut acked = None;
        let mut aof_acked = None;
        for request in requests {
            let [kind, offset, rest @ ..] = request.args() else {
                continue;
            };
            if !kind.eq_ignore_ascii_case(b"ACK") {
                continue;
            }
            let Some(offset) = parse(offset) else {
                continue;
            };
            acked = acked.max(usize::try_from(offset).ok());
            if let [fack, offset, ..] = rest {
                if fack.eq_ignore_ascii_case(b"FACK") {
                    aof_acked = aof_acked.max(parse(offset).and_then(|n| usize::try_from(n).ok()));
                }
            }
        }
        let Some(offset) = acked else {
            return;
        };
        if let Some(replica) = self.replicas.borrow_mut().get_mut(&id) {
            replica.acked = replica.acked.max(offset);
            replica.aof_acked = replica.aof_acked.max(aof_acked.unwrap_or(0));
        }
        self.acked.notify_waiters();
    }
}

/// Complete once nothing has been heard for the time `limit` gives, with
/// that time: `heard` holds the [`io_threads::clock`] time bytes last arrived on the
/// link. The limit is read again at least once a second, as Redis' cron
/// reads `repl-timeout`, so a new one applies to a link already waiting.
///
/// A deadline found passed is checked again only after the runtime has
/// polled its I/O driver, as Redis' event loop handles the reads epoll
/// reports before its cron checks the timeout. After a stall of the
/// thread, the link's task can run before the driver has seen the bytes
/// that arrived meanwhile, so its read is still pending though they wait
/// in the socket. A timer fires only when the driver turns, after it has
/// handed out what epoll reported, so once a short one has fired, a read
/// made ready by then is taken first, and one made on an I/O thread has
/// moved `heard` on. Another wake of the task in the meantime does not
/// end that wait, as it would end a yield. A turn hands out at most the
/// runtime's limit of events, unlike Redis, which takes every one, so a
/// stall with more sockets ready than that can still miss the link's.
pub(super) async fn silence(heard: &AtomicU64, limit: impl Fn() -> Duration) -> Duration {
    let silent = || io_threads::clock().saturating_sub(heard.load(Ordering::Relaxed));
    loop {
        let timeout = limit();
        let nanos = u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX);
        let left = nanos.saturating_sub(silent());
        if left > 0 {
            time::sleep(Duration::from_nanos(left).min(Duration::from_secs(1))).await;
            continue;
        }
        time::sleep(Duration::from_millis(1)).await;
        if silent() >= nanos {
            return timeout;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc as std_mpsc;

    use super::*;

    /// After a stall of the thread, bytes that arrived meanwhile are read
    /// before the timeout is checked, even when the link's task runs
    /// before the runtime has polled its I/O driver, and is woken again
    /// before it does.
    #[tokio::test]
    async fn bytes_that_arrived_in_a_stall_win_over_the_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut leader = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (link, _) = listener.accept().await.unwrap();
        let heard = Arc::new(AtomicU64::new(io_threads::clock()));
        let wake = Arc::new(Notify::new());
        let nudge = Arc::new(AtomicBool::new(false));
        let limit = Duration::from_millis(100);
        let follower = tokio::spawn({
            let (heard, wake, nudge) = (Arc::clone(&heard), Arc::clone(&wake), Arc::clone(&nudge));
            async move {
                // Wakes the task once more when set, completing nothing.
                let nudged = std::future::poll_fn(|cx| {
                    if nudge.swap(false, Ordering::Relaxed) {
                        cx.waker().wake_by_ref();
                    }
                    std::task::Poll::<()>::Pending
                });
                tokio::pin!(nudged);
                loop {
                    tokio::select! {
                        biased;
                        () = wake.notified() => {}
                        () = &mut nudged => {}
                        _ = link.readable() => return true,
                        _ = silence(&heard, || limit) => return false,
                    }
                }
            }
        });
        // Waiting on all three.
        tokio::task::yield_now().await;
        tokio::io::AsyncWriteExt::write_all(&mut leader, b"+PING\r\n")
            .await
            .unwrap();
        // Queued to run next, before the driver sees the bytes.
        wake.notify_one();
        nudge.store(true, Ordering::Relaxed);
        std::thread::sleep(limit * 2);
        assert!(follower.await.unwrap(), "timed out with bytes waiting");
    }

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
        let (_, mut first, first_snapshot) = hub.full_sync_with(|| encoder);
        hub.publish(b"one");
        let (_, mut second, second_snapshot) =
            hub.full_sync_with(|| -> Encoder { panic!("a second snapshot was taken") });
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
        let (_, mut first, _snapshot) = hub.full_sync_with(|| encoder);
        let writes: Vec<String> = (0..20_000).map(|i| format!("write{i};")).collect();
        for write in &writes {
            hub.publish(write.as_bytes());
        }
        let (_, mut second, _) = hub.full_sync_with(|| -> Encoder { panic!("not shared") });
        hub.publish(b"after");
        gate.send(()).unwrap();

        let expected = writes.concat() + "after";
        assert!(second.rx.len() < writes.len() / 100);
        assert_eq!(second.state.queued.get(), expected.len());
        assert_eq!(queued(&mut second), expected.as_bytes());
        assert_eq!(queued(&mut first), expected.as_bytes());
    }

    /// A leader keeps no backlog until its first replica, as Redis does,
    /// and from then on continues a replica's stream from where it left
    /// off, under the same ID, but not from before the backlog began.
    #[tokio::test]
    async fn a_leader_keeps_a_backlog_from_its_first_replica() {
        let hub = ReplicationHub::default();
        let replid = hub.replid();
        hub.publish(b"write");
        assert!(hub.partial_sync(&replid, 1).is_none());
        assert!(hub.partial_sync(&replid, 6).is_none());
        let none = BacklogStatus {
            active: false,
            size: BACKLOG_SIZE,
            first_byte_offset: 0,
            histlen: 0,
        };
        assert_eq!(hub.backlog_status(), none);

        let (gate, encoder) = gated(b"rdb");
        let (id, _feed, snapshot) = hub.full_sync_with(|| encoder);
        gate.send(()).unwrap();
        assert_eq!(snapshot.offset(), 5);
        assert_eq!(hub.replid(), replid);
        let started = BacklogStatus {
            active: true,
            size: BACKLOG_SIZE,
            first_byte_offset: 6,
            histlen: 0,
        };
        assert_eq!(hub.backlog_status(), started);
        hub.publish(b"more");
        hub.unregister(id);

        // The replica had the snapshot, and asks for the byte after it.
        let (_, mut feed) = hub.partial_sync(&replid, 6).unwrap();
        assert_eq!(queued(&mut feed), b"more");
        assert!(hub.partial_sync(&replid, 5).is_none());
        assert!(hub.partial_sync(&replid, 1).is_none());
        assert_eq!(hub.backlog_status().histlen, 4);
    }

    /// A leader frees its backlog once it has had no replicas for the TTL,
    /// so a replica that comes back later resyncs in full. The TTL starts
    /// only once the last replica has gone.
    #[tokio::test]
    async fn a_leader_frees_its_backlog_after_the_ttl_without_replicas() {
        // Long enough for the steps within it to run in time.
        let ttl = Duration::from_millis(500);
        let hub = ReplicationHub::default().with_backlog(0, ttl);
        assert_eq!(hub.backlog_size(), MIN_BACKLOG_SIZE);
        let (gate, encoder) = gated(b"rdb");
        let (first, _feed, _snapshot) = hub.full_sync_with(|| encoder);
        gate.send(()).unwrap();
        let (second, _second) = hub.partial_sync(&hub.replid(), 1).unwrap();
        hub.unregister(first);
        std::thread::sleep(2 * ttl);
        hub.publish(b"write");
        assert!(hub.backlog_status().active, "a replica is still there");

        hub.unregister(second);
        // Within the TTL, a replica may still continue.
        let (third, _third) = hub.partial_sync(&hub.replid(), 1).unwrap();
        hub.unregister(third);
        std::thread::sleep(2 * ttl);
        assert!(!hub.backlog_status().active);
        assert!(hub.partial_sync(&hub.replid(), 6).is_none());
    }

    /// A TTL of zero keeps a leader's backlog for ever, and a replica's
    /// backlog is kept whatever the TTL, as in Redis.
    #[test]
    fn a_backlog_without_ttl_or_on_a_replica_is_kept() {
        let ttl = Duration::from_millis(10);
        let leader = ReplicationHub::default().with_backlog(BACKLOG_SIZE, Duration::ZERO);
        assert_eq!(leader.backlog_ttl(), Duration::ZERO);
        leader.create_backlog();
        leader.note_replicas_gone();
        let replica = ReplicationHub::default().with_backlog(BACKLOG_SIZE, ttl);
        replica.adopt("id", 0);
        replica.note_replicas_gone();
        std::thread::sleep(2 * ttl);
        assert!(leader.backlog_status().active);
        assert!(replica.backlog_status().active);
        assert!(replica.partial_sync("id", 1).is_some());
    }

    /// A replica so far behind a large backlog that it would start with
    /// more than `max_join_backlog` queued resyncs in full rather than
    /// continuing only to be dropped for queueing too much.
    #[test]
    fn a_replica_too_far_behind_a_large_backlog_resyncs_in_full() {
        let hub = ReplicationHub::default().with_backlog(MAX_QUEUED, BACKLOG_TTL);
        let max_join = hub.max_join_backlog();
        hub.adopt("id", 0);
        let write = vec![b'x'; BACKLOG_CHUNK * 16];
        while hub.offset() <= max_join + write.len() {
            hub.publish(&write);
        }
        let end = hub.offset();
        assert!(hub.partial_sync("id", 1).is_none());
        let from = end - max_join;
        let (_, feed) = hub
            .partial_sync("id", i64::try_from(from + 1).unwrap())
            .unwrap();
        assert_eq!(feed.state.queued.get(), max_join);
    }

    /// A backlog larger than the hard limit raises it, and with it how far
    /// behind a replica may be and still continue, as Redis raises a
    /// replica's limits to `repl-backlog-size` so it is not dropped after
    /// a successful partial sync.
    #[test]
    fn a_backlog_past_the_hard_limit_lets_a_replica_continue_further_behind() {
        let hub = ReplicationHub::default().with_backlog(MAX_QUEUED + MAX_QUEUED / 4, BACKLOG_TTL);
        hub.adopt("id", 0);
        let write = vec![b'x'; BACKLOG_CHUNK * 16];
        while hub.offset() <= MAX_QUEUED / 2 + write.len() {
            hub.publish(&write);
        }
        let (_, feed) = hub.partial_sync("id", 1).unwrap();
        assert_eq!(feed.state.queued.get(), hub.offset());
    }

    /// Kept writes give the right bytes from any point: inside a chunk, at
    /// a chunk's edge, inside the tail, and at the end.
    #[test]
    fn kept_writes_resume_from_any_point() {
        let mut kept = KeptWrites::default();
        let stream: Vec<u8> = (0..2 * BACKLOG_CHUNK + 100)
            .map(|i| u8::try_from(i % 251).unwrap())
            .collect();
        kept.push(&stream);
        for skip in [
            0,
            1,
            BACKLOG_CHUNK - 1,
            BACKLOG_CHUNK,
            2 * BACKLOG_CHUNK,
            2 * BACKLOG_CHUNK + 50,
            stream.len(),
        ] {
            let rest: Vec<u8> = kept.after(skip).flatten().collect();
            assert_eq!(rest, stream[skip..], "from {skip}");
        }
    }

    /// A smaller backlog keeps less, so a replica resyncs in full sooner.
    #[test]
    fn the_backlog_keeps_its_configured_size() {
        let size = 100 * 1024;
        let hub = ReplicationHub::default().with_backlog(size, BACKLOG_TTL);
        hub.adopt("id", 0);
        let write = vec![b'x'; 1000];
        for _ in 0..1000 {
            hub.publish(&write);
        }
        let status = hub.backlog_status();
        assert!(status.histlen >= size && status.histlen < size + BACKLOG_CHUNK);
        assert_eq!(status.first_byte_offset + status.histlen, hub.offset() + 1);
        assert!(hub.partial_sync("id", 1).is_none());
    }

    /// A replica's hub continues a stream under its ID from any offset its
    /// backlog still holds, starting the feed with the rest of it.
    #[test]
    fn a_replica_hub_continues_from_its_backlog() {
        let hub = ReplicationHub::default();
        hub.adopt("id", 100);
        hub.publish(b"one");
        hub.publish(b"two");

        // It has the bytes up to 101, and asks for the next.
        let (_, mut feed) = hub.partial_sync("id", 102).unwrap();
        assert_eq!(queued(&mut feed), b"netwo");
        assert_eq!(feed.state.queued.get(), b"netwo".len());
        // Up to date: nothing to send but what comes next.
        let (_, mut feed) = hub.partial_sync("id", 107).unwrap();
        hub.publish(b"three");
        assert_eq!(queued(&mut feed), b"three");

        // Before the backlog, past the end, another ID, or a full resync.
        assert!(hub.partial_sync("id", 100).is_none());
        assert!(hub.partial_sync("id", 113).is_none());
        assert!(hub.partial_sync("other", 102).is_none());
        assert!(hub.partial_sync("?", -1).is_none());
    }

    /// The backlog keeps at least `BACKLOG_SIZE` bytes, dropping older
    /// chunks, so a replica too far behind resyncs in full.
    #[test]
    fn the_backlog_drops_what_is_too_old() {
        let hub = ReplicationHub::default();
        hub.adopt("id", 0);
        let write = vec![b'x'; 1000];
        for _ in 0..(3 * BACKLOG_SIZE / write.len()) {
            hub.publish(&write);
        }
        let end = hub.offset();
        assert!(hub.partial_sync("id", 1).is_none());
        let from = end - BACKLOG_SIZE;
        let (_, mut feed) = hub
            .partial_sync("id", i64::try_from(from + 1).unwrap())
            .unwrap();
        assert_eq!(queued(&mut feed).len(), BACKLOG_SIZE);
    }

    /// A write larger than the backlog keeps only the backlog's size of its
    /// end, at the offsets it had in the stream.
    #[test]
    fn the_backlog_drops_the_old_part_of_a_large_write() {
        let hub = ReplicationHub::default();
        hub.adopt("id", 0);
        hub.publish(b"first");
        let mut write = vec![b'x'; 3 * BACKLOG_SIZE];
        write[2 * BACKLOG_SIZE] = b'y';
        hub.publish(&write);
        let kept = hub.backlog.borrow().as_ref().unwrap().writes.len;
        assert_eq!(kept, BACKLOG_SIZE);
        let from = hub.offset() - BACKLOG_SIZE;
        assert!(hub
            .partial_sync("id", i64::try_from(from).unwrap())
            .is_none());
        let (_, mut feed) = hub
            .partial_sync("id", i64::try_from(from + 1).unwrap())
            .unwrap();
        let rest = queued(&mut feed);
        assert_eq!(rest.len(), BACKLOG_SIZE);
        assert_eq!(rest[0], b'y');
    }

    /// When the leader's ID changes, a replica's own replicas are dropped,
    /// and may continue under the old ID up to where it ended, or under the
    /// new one.
    #[tokio::test]
    async fn a_changed_id_drops_replicas_and_keeps_the_old_one() {
        let hub = ReplicationHub::default();
        hub.adopt("old", 0);
        hub.publish(b"abc");
        let (_, feed) = hub.partial_sync("old", 4).unwrap();
        hub.change_replid("new");
        assert_eq!(hub.num_replicas(), 0);
        assert!(feed.dropped().await.to_string().contains("replication ID"));
        hub.publish(b"def");

        assert_eq!(hub.replid(), "new");
        assert!(hub.partial_sync("old", 2).is_some());
        assert!(hub.partial_sync("old", 4).is_some());
        // The stream after the change is not the old ID's.
        assert!(hub.partial_sync("old", 5).is_none());
        assert!(hub.partial_sync("new", 5).is_some());
    }

    /// Before loading a new leader's snapshot, a replica drops its own
    /// replicas and its backlog; once loaded, it takes on the leader's ID
    /// and offset, and continues only from there.
    #[tokio::test]
    async fn a_new_leader_drops_replicas_and_the_backlog() {
        let hub = ReplicationHub::default();
        hub.adopt("old", 0);
        hub.publish(b"abc");
        let (_, feed) = hub.partial_sync("old", 1).unwrap();
        hub.attach_to_new_leader();
        assert_eq!(hub.num_replicas(), 0);
        assert!(feed.dropped().await.to_string().contains("new snapshot"));
        assert!(hub.partial_sync("old", 4).is_none());

        hub.adopt("new", 500);
        assert_eq!((hub.replid(), hub.offset()), ("new".to_owned(), 500));
        assert!(hub.partial_sync("old", 4).is_none());
        assert!(hub.partial_sync("new", 501).is_some());
    }

    /// Once a snapshot is encoded, a replica asking for a full resync gets
    /// a new one, at the current offset.
    #[tokio::test]
    async fn a_replica_after_the_encoding_gets_a_new_snapshot() {
        let hub = ReplicationHub::default();
        let (gate, encoder) = gated(b"old");
        let (_, _first, first_snapshot) = hub.full_sync_with(|| encoder);
        gate.send(()).unwrap();
        first_snapshot.rdb().await.unwrap();
        hub.publish(b"write");

        let (gate, encoder) = gated(b"new");
        let (_, mut second, second_snapshot) = hub.full_sync_with(|| encoder);
        gate.send(()).unwrap();
        assert_eq!(hub.rdb_saves(), 2);
        assert_eq!(second_snapshot.offset(), b"write".len());
        assert_eq!(&second_snapshot.rdb().await.unwrap()[..], b"new");
        assert_eq!(queued(&mut second), b"");
    }

    /// A snapshot counts as saving until it is encoded, even once replicas
    /// asking later no longer join it.
    #[tokio::test]
    async fn a_snapshot_counts_as_saving_until_it_is_encoded() {
        let hub = ReplicationHub::default();
        let (gate, encoder) = gated(b"rdb");
        let (_, _feed, snapshot) = hub.full_sync_with(|| encoder);
        assert!(hub.saving());
        hub.publish(&vec![b'x'; hub.max_join_backlog() + 1]);
        assert!(hub.pending.borrow().is_none());
        assert!(hub.saving());
        gate.send(()).unwrap();
        snapshot.rdb().await.unwrap();
        assert!(!hub.saving());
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
        let (id, _feed, snapshot) = hub.full_sync_with(|| encoder);
        hub.unregister(id);
        drop(snapshot);
        gate.send(()).unwrap();
        let was_cancelled = tokio::task::spawn_blocking(move || seen.recv().unwrap());
        assert!(was_cancelled.await.unwrap());

        hub.publish(b"write");
        let (gate, encoder) = gated(b"rdb");
        let (_, _feed, snapshot) = hub.full_sync_with(|| encoder);
        gate.send(()).unwrap();
        assert_eq!(hub.rdb_saves(), 2);
        assert_eq!(snapshot.offset(), b"write".len());
    }

    /// As Redis' `client-output-buffer-limit replica 256mb 64mb 60`: a
    /// replica that stays at or past 64 MiB queued for more than 60
    /// seconds is dropped, though it never reaches 256 MiB.
    #[tokio::test(start_paused = true)]
    async fn a_replica_past_the_soft_limit_for_over_a_minute_is_dropped() {
        let hub = ReplicationHub::default();
        let (_, feed) = hub.register([], 0);
        let write = vec![b'x'; 1024 * 1024];
        for _ in 0..64 {
            hub.publish(&write);
        }
        tokio::time::advance(Duration::from_secs(60)).await;
        hub.publish(b"y");
        assert_eq!(hub.num_replicas(), 1);
        tokio::time::advance(Duration::from_secs(1)).await;
        hub.publish(b"y");
        assert_eq!(hub.num_replicas(), 0);
        drop(feed);
    }

    /// With a backlog larger than the soft limit, a replica may queue up to
    /// the backlog's size for as long as it likes, as Redis raises a
    /// replica's limits to `repl-backlog-size`, so one that continues from
    /// the backlog is not dropped for it.
    #[tokio::test(start_paused = true)]
    async fn a_large_backlog_raises_the_soft_limit_to_its_size() {
        const MIB: usize = 1024 * 1024;
        let hub = ReplicationHub::default().with_backlog(80 * MIB, BACKLOG_TTL);
        let (_, feed) = hub.register([], 0);
        let write = vec![b'x'; MIB];
        for _ in 0..72 {
            hub.publish(&write);
        }
        tokio::time::advance(REPLICA_LIMIT.soft_time + Duration::from_secs(1)).await;
        hub.publish(b"y");
        assert_eq!(hub.num_replicas(), 1, "dropped under the backlog's size");
        for _ in 0..8 {
            hub.publish(&write);
        }
        tokio::time::advance(REPLICA_LIMIT.soft_time + Duration::from_secs(1)).await;
        hub.publish(b"y");
        assert_eq!(hub.num_replicas(), 0, "kept past the backlog's size");
        drop(feed);
    }

    /// `CONFIG SET repl-backlog-size` raises the limits of a replica
    /// already connected, as Redis raises them at each check, and lowers
    /// them back.
    #[tokio::test(start_paused = true)]
    async fn a_new_backlog_size_applies_to_a_connected_replica() {
        const MIB: usize = 1024 * 1024;
        let hub = ReplicationHub::default();
        let (_, feed) = hub.register([], 0);
        hub.set_backlog_size(80 * MIB);
        assert_eq!(hub.replica_limits(), (256 * MIB, 80 * MIB));
        let write = vec![b'x'; MIB];
        for _ in 0..72 {
            hub.publish(&write);
        }
        tokio::time::advance(REPLICA_LIMIT.soft_time + Duration::from_secs(1)).await;
        hub.publish(b"y");
        assert_eq!(hub.num_replicas(), 1, "dropped under the new size");
        // Back under the default soft limit's size, its queue is past it.
        hub.set_backlog_size(1);
        assert_eq!(hub.backlog_size(), MIN_BACKLOG_SIZE);
        assert_eq!(hub.replica_limits(), (256 * MIB, 64 * MIB));
        hub.publish(b"y");
        tokio::time::advance(REPLICA_LIMIT.soft_time + Duration::from_secs(1)).await;
        hub.publish(b"y");
        assert_eq!(hub.num_replicas(), 0, "kept past the default limit");
        drop(feed);
    }

    /// A smaller backlog drops its oldest bytes past the new size, a chunk
    /// at a time, keeping at least the size.
    #[test]
    fn a_smaller_backlog_drops_its_oldest_bytes() {
        let mut backlog = Backlog::new(0, 1024 * 1024);
        for _ in 0..8 {
            backlog.push(&vec![b'x'; BACKLOG_CHUNK]);
        }
        assert_eq!(backlog.writes.len, 8 * BACKLOG_CHUNK);
        backlog.resize(2 * BACKLOG_CHUNK + 1);
        assert_eq!(backlog.writes.len, 3 * BACKLOG_CHUNK);
        assert_eq!(backlog.start, 5 * BACKLOG_CHUNK);
        assert_eq!(backlog.end(), 8 * BACKLOG_CHUNK);
        // A larger one keeps more from now on.
        backlog.resize(1024 * 1024);
        backlog.push(&vec![b'y'; BACKLOG_CHUNK]);
        assert_eq!(backlog.writes.len, 4 * BACKLOG_CHUNK);
    }

    /// With a large backlog, a replica whose queue drains below the raised
    /// soft limit, though not below the default one, has its time start
    /// over.
    #[tokio::test(start_paused = true)]
    async fn a_replica_that_drains_below_a_raised_soft_limit_starts_its_time_over() {
        const MIB: usize = 1024 * 1024;
        let hub = ReplicationHub::default().with_backlog(80 * MIB, BACKLOG_TTL);
        let (_, feed) = hub.register([], 0);
        let write = vec![b'x'; MIB];
        for _ in 0..80 {
            hub.publish(&write);
        }
        tokio::time::advance(Duration::from_secs(30)).await;
        feed.state.taken(10 * MIB);
        // At once, so no check sees the queue below the soft limit.
        hub.publish(&vec![b'x'; 10 * MIB]);
        tokio::time::advance(Duration::from_secs(31)).await;
        hub.publish(b"y");
        assert_eq!(hub.num_replicas(), 1);
        drop(feed);
    }

    /// A replica whose queue drains below the soft limit has its time
    /// past it start over, so one that keeps catching up is kept.
    #[tokio::test(start_paused = true)]
    async fn a_replica_that_drains_below_the_soft_limit_starts_its_time_over() {
        let hub = ReplicationHub::default();
        let (_, feed) = hub.register([], 0);
        let write = vec![b'x'; 1024 * 1024];
        for _ in 0..64 {
            hub.publish(&write);
        }
        tokio::time::advance(Duration::from_secs(30)).await;
        feed.state.taken(write.len());
        hub.publish(&write);
        tokio::time::advance(Duration::from_secs(31)).await;
        hub.publish(b"y");
        assert_eq!(hub.num_replicas(), 1);
        drop(feed);
    }

    /// An idle leader drops a replica past the soft limit within a second
    /// of its time running out, as Redis' `clientsCron` checks every
    /// client each second, not only at the next `PING`.
    #[tokio::test(start_paused = true)]
    async fn an_idle_leader_drops_a_replica_once_its_soft_time_runs_out() {
        let period = Duration::from_secs(30);
        let hub = Rc::new(ReplicationHub::default().with_ping_period(period));
        let pinger = Rc::clone(&hub);
        let local = tokio::task::LocalSet::new();
        local.spawn_local(async move { pinger.ping_replicas().await });
        local
            .run_until(async {
                let (_, feed) = hub.register([], 0);
                let write = vec![b'x'; 1024 * 1024];
                for _ in 0..64 {
                    hub.publish(&write);
                }
                time::sleep(REPLICA_LIMIT.soft_time).await;
                assert_eq!(hub.num_replicas(), 1, "dropped before its time ran out");
                time::sleep(Duration::from_secs(2)).await;
                assert_eq!(hub.num_replicas(), 0, "kept until the next PING");
                drop(feed);
            })
            .await;
    }

    /// A leader pings its replicas only once the stream has carried
    /// nothing for the ping period, and not at all without replicas.
    #[tokio::test(start_paused = true)]
    async fn a_leader_pings_only_an_idle_stream_with_replicas() {
        const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
        let period = Duration::from_secs(10);
        let hub = Rc::new(ReplicationHub::default().with_ping_period(period));
        let pinger = Rc::clone(&hub);
        let local = tokio::task::LocalSet::new();
        local.spawn_local(async move { pinger.ping_replicas().await });
        local
            .run_until(async {
                time::sleep(period * 3).await;
                assert_eq!(hub.offset(), 0, "pinged with no replica");

                let (_, mut feed) = hub.register([], 0);
                time::sleep(Duration::from_secs(2)).await;
                assert_eq!(queued(&mut feed), PING, "no prompt PING after idling");
                // Writes more often than the period hold the pings off.
                for _ in 0..6 {
                    time::sleep(period / 2).await;
                    hub.publish(b"write");
                }
                assert_eq!(queued(&mut feed), b"write".repeat(6));
                time::sleep(period + Duration::from_secs(2)).await;
                assert_eq!(queued(&mut feed), PING);
                time::sleep(period).await;
                assert_eq!(queued(&mut feed), PING);
                assert_eq!(hub.offset(), 6 * b"write".len() + 3 * PING.len());
            })
            .await;
    }
}
