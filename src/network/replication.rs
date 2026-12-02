use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;

use ahash::RandomState;
use anyhow::Result;
use bytes::Bytes;
use strum::Display;
use tokio::sync::{mpsc, Notify};

use super::io_threads::ClientConn;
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

/// A connected replica, as the leader sees it.
struct Replica {
    /// Unbounded, as the replica task cannot drain it while a batch runs;
    /// `queued` bounds it instead.
    sender: mpsc::UnboundedSender<Bytes>,
    queued: Rc<Cell<usize>>,
    /// Last replication offset the replica acknowledged.
    acked: usize,
}

/// The stream queued for one replica.
pub struct ReplicaFeed {
    rx: mpsc::UnboundedReceiver<Bytes>,
    queued: Rc<Cell<usize>>,
}

#[derive(Default)]
pub struct ReplicationHub {
    next_id: Cell<usize>,
    replicas: RefCell<HashMap<usize, Replica, RandomState>>,
    /// Bytes of the replication stream so far: `master_repl_offset`.
    offset: Cell<usize>,
    /// Wakes `WAIT` callers when a replica acknowledges.
    acked: Notify,
}

impl ReplicationHub {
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
            let queued = replica.queued.get() + msg.len();
            if queued > MAX_QUEUED {
                eprintln!("Dropping replica {id}: more than {MAX_QUEUED} bytes queued");
                return false;
            }
            replica.queued.set(queued);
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
            .filter(|replica| replica.acked >= offset)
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
        let queued = Rc::default();
        self.replicas.borrow_mut().insert(
            id,
            Replica {
                sender,
                queued: Rc::clone(&queued),
                acked: offset,
            },
        );
        (id, offset, ReplicaFeed { rx, queued })
    }

    pub fn unregister(&self, id: usize) {
        self.replicas.borrow_mut().remove(&id);
    }

    /// Serve `conn` as registered replica `id`: forward the stream to it and
    /// record its acknowledgements.
    ///
    /// # Errors
    /// Returns an error if writing to the replica fails.
    pub async fn run_replica(
        &self,
        conn: &mut ClientConn,
        id: usize,
        feed: ReplicaFeed,
    ) -> Result<()> {
        let result = self.forward(conn, id, feed).await;
        self.unregister(id);
        result
    }

    async fn forward(&self, conn: &mut ClientConn, id: usize, mut feed: ReplicaFeed) -> Result<()> {
        let mut acks = Vec::new();
        loop {
            tokio::select! {
                maybe_msg = feed.rx.recv() => {
                    let Some(msg) = maybe_msg else {
                        return Ok(());
                    };
                    feed.queued.set(feed.queued.get() - msg.len());
                    conn.write_all(&msg).await?;
                }
                read = conn.read_requests(&mut acks) => {
                    if let Err(e) = read {
                        eprintln!("Error reading ACK: {e}");
                        return Ok(());
                    }
                    self.record_acks(id, &acks);
                }
            }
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
