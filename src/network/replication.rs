use std::cell::{Cell, RefCell};
use std::collections::HashMap;

use ahash::RandomState;
use anyhow::Result;
use bytes::Bytes;
use strum::Display;
use tokio::sync::{mpsc, Notify};

use super::io_threads::ClientConn;
use super::request::Request;

const BROADCAST_CHANNEL_SIZE: usize = 16;

#[derive(Clone, PartialEq, Display)]
pub enum ReplicaType {
    #[strum(serialize = "master")]
    Leader,
    #[strum(serialize = "slave")]
    Follower,
}

/// A connected replica, as the leader sees it.
struct Replica {
    sender: mpsc::Sender<Bytes>,
    /// Last replication offset the replica acknowledged.
    acked: usize,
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
        replicas.retain(|_, replica| replica.sender.try_send(msg.clone()).is_ok());
    }

    #[must_use]
    pub fn offset(&self) -> usize {
        self.offset.get()
    }

    /// Replicas that have acknowledged at least `offset`.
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

    /// Serve `conn` as a replica that has been sent everything up to
    /// `offset`: forward the stream to it and record its acknowledgements.
    ///
    /// # Errors
    /// Returns an error if writing to the replica fails.
    pub async fn run_replica(&self, conn: &mut ClientConn, offset: usize) -> Result<()> {
        let (id, mut rx) = self.register(offset);
        let mut acks = Vec::new();
        loop {
            tokio::select! {
                maybe_msg = rx.recv() => {
                    if let Some(msg) = maybe_msg {
                        conn.write_all(&msg).await?;
                    } else {
                        break;
                    }
                }
                read = conn.read_requests(&mut acks) => {
                    if let Err(e) = read {
                        eprintln!("Error reading ACK: {e}");
                        break;
                    }
                    self.record_acks(id, &acks);
                }
            }
        }
        self.unregister(id);
        Ok(())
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

    fn register(&self, offset: usize) -> (usize, mpsc::Receiver<Bytes>) {
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let (sender, rx) = mpsc::channel(BROADCAST_CHANNEL_SIZE);
        self.replicas.borrow_mut().insert(
            id,
            Replica {
                sender,
                acked: offset,
            },
        );
        (id, rx)
    }

    fn unregister(&self, id: usize) {
        self.replicas.borrow_mut().remove(&id);
    }
}
