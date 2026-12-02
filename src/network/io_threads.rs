//! Redis-style I/O threads.
//!
//! One thread runs every command. With `--io-threads N`, `N - 1` more
//! threads own the client sockets: each reads and parses requests, hands
//! them to the main thread over a channel, and writes the replies it gets
//! back. The keyspace never leaves the main thread, so it needs no locks.

use std::cell::Cell;

use anyhow::{bail, Result};
use resp::Value;
use tokio::{net::TcpStream, runtime, sync::mpsc};

use super::connection::Connection;
use super::reply::Reply;
use super::request::Request;
use super::resp::encode_into;

/// A batch of parsed requests and the bytes they took, or the read error
/// that ended the connection.
type Batch = Result<(Vec<Request>, usize)>;

enum Outbound {
    /// Replies, and the requests they answer: the requests are dropped on
    /// the I/O thread, whose cache holds their buffer's reference count.
    Reply(Reply, Vec<Request>),
    Bytes(Vec<u8>),
}

/// A client connection as the command thread sees it.
pub enum ClientConn {
    /// The command thread owns the socket.
    Direct(Connection),
    /// An I/O thread owns the socket.
    Threaded(ThreadedConn),
}

/// The command thread's end of a socket owned by an I/O thread.
pub struct ThreadedConn {
    requests: mpsc::Receiver<Batch>,
    /// Unbounded, so the command thread never waits on a slow client.
    replies: mpsc::UnboundedSender<Outbound>,
}

impl ClientConn {
    /// See [`Connection::read_requests`]. Cancel-safe.
    ///
    /// # Errors
    /// Returns an error if the connection closes or fails, or for malformed RESP.
    pub async fn read_requests(&mut self, out: &mut Vec<Request>) -> Result<usize> {
        match self {
            ClientConn::Direct(conn) => conn.read_requests(out).await,
            ClientConn::Threaded(conn) => match conn.requests.recv().await {
                Some(batch) => {
                    let (requests, consumed) = batch?;
                    *out = requests;
                    Ok(consumed)
                }
                None => bail!("Connection closed"),
            },
        }
    }

    /// Send `reply` and leave it empty, ready for the next batch.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_reply(&mut self, reply: &mut Reply) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => {
                conn.write_reply(reply).await?;
                // Clearing also releases shared values, so an idle connection holds none.
                reply.clear();
            }
            ClientConn::Threaded(conn) => {
                conn.send(Outbound::Reply(std::mem::take(reply), Vec::new()))?;
            }
        }
        Ok(())
    }

    /// Send the replies for a finished batch of `requests`, leaving both
    /// empty for the next batch.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn finish_batch(
        &mut self,
        reply: &mut Reply,
        requests: &mut Vec<Request>,
    ) -> Result<()> {
        match self {
            ClientConn::Direct(_) if reply.is_empty() => Ok(()),
            ClientConn::Direct(_) => self.write_reply(reply).await,
            ClientConn::Threaded(conn) => conn.send(Outbound::Reply(
                std::mem::take(reply),
                std::mem::take(requests),
            )),
        }
    }

    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_value(&mut self, value: &Value) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => conn.write_value(value).await,
            ClientConn::Threaded(conn) => {
                let mut buf = Vec::new();
                encode_into(value, &mut buf);
                conn.send(Outbound::Bytes(buf))
            }
        }
    }

    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => conn.write_all(bytes).await,
            ClientConn::Threaded(conn) => conn.send(Outbound::Bytes(bytes.to_vec())),
        }
    }
}

impl ThreadedConn {
    fn send(&self, msg: Outbound) -> Result<()> {
        if self.replies.send(msg).is_err() {
            bail!("Connection closed");
        }
        Ok(())
    }
}

struct NewConn {
    stream: std::net::TcpStream,
    requests: mpsc::Sender<Batch>,
    replies: mpsc::UnboundedReceiver<Outbound>,
}

/// The I/O threads, which take new connections in turn.
pub struct IoThreads {
    threads: Vec<mpsc::UnboundedSender<NewConn>>,
    next: Cell<usize>,
}

impl IoThreads {
    /// # Errors
    /// Returns an error if a thread or its runtime cannot be started.
    pub fn start(count: usize) -> Result<Self> {
        let mut threads = Vec::with_capacity(count);
        for i in 0..count {
            let runtime = runtime::Builder::new_current_thread().enable_io().build()?;
            let (tx, mut rx) = mpsc::unbounded_channel::<NewConn>();
            std::thread::Builder::new()
                .name(format!("io-thread-{}", i + 1))
                .spawn(move || {
                    runtime.block_on(async move {
                        while let Some(new) = rx.recv().await {
                            tokio::spawn(run_socket(new));
                        }
                    });
                })?;
            threads.push(tx);
        }
        Ok(Self {
            threads,
            next: Cell::new(0),
        })
    }

    /// Move `stream` to the next I/O thread, and return the command
    /// thread's end of it.
    ///
    /// # Errors
    /// Returns an error if the socket cannot be moved or the thread is gone.
    pub fn assign(&self, stream: TcpStream) -> Result<ClientConn> {
        // Only the latest batch is read ahead; the rest waits in the socket.
        let (requests_tx, requests_rx) = mpsc::channel(1);
        let (replies_tx, replies_rx) = mpsc::unbounded_channel();
        let i = self.next.get();
        self.next.set((i + 1) % self.threads.len());
        let new = NewConn {
            stream: stream.into_std()?,
            requests: requests_tx,
            replies: replies_rx,
        };
        if self.threads[i].send(new).is_err() {
            bail!("I/O thread {} has stopped", i + 1);
        }
        Ok(ClientConn::Threaded(ThreadedConn {
            requests: requests_rx,
            replies: replies_tx,
        }))
    }
}

/// Serve one socket on an I/O thread until the command thread drops its end.
async fn run_socket(new: NewConn) {
    let NewConn {
        stream,
        requests,
        mut replies,
    } = new;
    let Ok(stream) = TcpStream::from_std(stream) else {
        return;
    };
    let mut conn = Connection::new(stream);
    let mut batch = Vec::new();
    // A batch the command thread has not taken yet. Waiting for it to be
    // taken must not stop replies from being written.
    let mut pending: Option<Batch> = None;
    let mut reading = true;
    loop {
        tokio::select! {
            read = conn.read_requests(&mut batch), if reading && pending.is_none() => {
                let msg = read.map(|consumed| (std::mem::take(&mut batch), consumed));
                // After a read error, only replies (such as the error) remain.
                reading = msg.is_ok();
                pending = Some(msg);
            }
            permit = requests.reserve(), if pending.is_some() => {
                let Ok(permit) = permit else {
                    return;
                };
                permit.send(pending.take().expect("guarded by the branch condition"));
            }
            msg = replies.recv() => {
                let written = match msg {
                    Some(Outbound::Reply(reply, _requests)) if reply.is_empty() => Ok(()),
                    Some(Outbound::Reply(reply, _requests)) => conn.write_reply(&reply).await,
                    Some(Outbound::Bytes(bytes)) => conn.write_all(&bytes).await,
                    None => return,
                };
                if written.is_err() {
                    return;
                }
            }
        }
    }
}
