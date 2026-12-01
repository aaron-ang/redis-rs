use std::cell::{Cell, RefCell};
use std::collections::HashMap;

use ahash::RandomState;
use anyhow::Result;
use bytes::Bytes;
use strum::Display;
use tokio::sync::mpsc;

use super::connection::Connection;

const BROADCAST_CHANNEL_SIZE: usize = 16;

#[derive(Clone, PartialEq, Display)]
pub enum ReplicaType {
    #[strum(serialize = "master")]
    Leader,
    #[strum(serialize = "slave")]
    Follower,
}

#[derive(Default)]
pub struct ReplicationHub {
    next_id: Cell<usize>,
    senders: RefCell<HashMap<usize, mpsc::Sender<Bytes>, RandomState>>,
    num_ack: Cell<usize>,
    num_commands: Cell<usize>,
}

impl ReplicationHub {
    /// Forward an already RESP-encoded write command to every replica.
    pub fn publish(&self, msg: &Bytes) {
        self.senders
            .borrow_mut()
            .retain(|_, sender| sender.try_send(msg.clone()).is_ok());
    }

    pub fn has_replicas(&self) -> bool {
        !self.senders.borrow().is_empty()
    }

    pub fn num_replicas(&self) -> usize {
        self.senders.borrow().len()
    }

    pub fn get_num_ack(&self) -> usize {
        self.num_ack.get()
    }
    pub fn get_num_commands(&self) -> usize {
        self.num_commands.get()
    }
    pub fn incr_num_commands(&self) {
        self.num_commands.set(self.num_commands.get() + 1);
    }
    pub fn reset(&self) {
        self.num_ack.set(0);
        self.num_commands.set(0);
    }

    pub async fn run_replica(&self, conn: &mut Connection) -> Result<()> {
        let (id, mut rx) = self.register();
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
                    self.num_ack.set(self.num_ack.get() + acks.len());
                    acks.clear();
                }
            }
        }
        self.unregister(id);
        Ok(())
    }

    fn register(&self) -> (usize, mpsc::Receiver<Bytes>) {
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let (tx, rx) = mpsc::channel(BROADCAST_CHANNEL_SIZE);
        self.senders.borrow_mut().insert(id, tx);
        (id, rx)
    }

    fn unregister(&self, id: usize) {
        self.senders.borrow_mut().remove(&id);
    }
}
