use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use ahash::RandomState;
use anyhow::{bail, Result};
use bytes::Bytes;
use strum::Display;
use tokio::sync::{mpsc, Notify};
use tokio::time::{sleep, timeout};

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

pub struct ReplicationHub {
    /// Like `REPL_TIMEOUT`, which it is unless set for tests.
    timeout: Duration,
    next_id: Cell<usize>,
    replicas: RefCell<HashMap<usize, Replica, RandomState>>,
    /// Bytes of the replication stream so far: `master_repl_offset`.
    offset: Cell<usize>,
    /// Wakes `WAIT` callers when a replica acknowledges.
    acked: Notify,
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
        }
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
        let mut replicas = self.replicas.borrow_mut();
        if replicas.is_empty() {
            return;
        }
        // A copy, so queued messages do not pin the sender's read buffer.
        let msg = Bytes::copy_from_slice(msg);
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

    /// Add a replica at the current offset. Writes published from now on
    /// are queued for it, even before its snapshot has been sent.
    pub fn register(&self) -> (usize, usize, ReplicaFeed) {
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let offset = self.offset.get();
        let (sender, rx) = mpsc::unbounded_channel();
        let state = Rc::new(FeedState::default());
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
        (id, offset, ReplicaFeed { rx, state })
    }

    pub fn unregister(&self, id: usize) {
        self.replicas.borrow_mut().remove(&id);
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
        let silence = async {
            let limit = u64::try_from(self.timeout.as_nanos()).unwrap_or(u64::MAX);
            loop {
                let silent = clock().saturating_sub(heard.load(Ordering::Relaxed));
                if silent >= limit {
                    return;
                }
                sleep(Duration::from_nanos(limit - silent)).await;
            }
        };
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
