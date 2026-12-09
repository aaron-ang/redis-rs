use std::rc::Rc;

use anyhow::{bail, Context, Result};
use resp::Value;
use tokio::{net::TcpStream, time};

use crate::data::{ExpiryMode, Store};
use crate::types::Command;

use super::aof::AofWriter;
use super::connection::Connection;
use super::request::Request;
use super::server::{self, StoreCommands};

/// How often to report the offset unprompted. Redis replicas do it every
/// second, and a Redis leader drops a replica that stays silent too long.
const ACK_INTERVAL: time::Duration = time::Duration::from_secs(1);

/// How long to wait before pinging a leader that refused the last PING,
/// as Redis' replication cron retries a failed handshake every second.
const PING_RETRY: time::Duration = time::Duration::from_secs(1);

pub struct Follower {
    port: u16,
    store: Rc<Store>,
    leader: Connection,
    /// Replication offset at the start of the current batch of requests.
    offset: usize,
    /// Database the leader last selected. Only database 0 is kept.
    db: u64,
    /// Where the commands from the leader are logged, with `appendonly`.
    aof: Option<Rc<AofWriter>>,
}

impl Follower {
    pub fn new(port: u16, store: Rc<Store>, leader_stream: TcpStream) -> Self {
        // Expired keys stay until the leader's `DEL`, as in Redis. Set here,
        // before any client runs, rather than once the task starts.
        store.set_expiry_mode(ExpiryMode::Hide);
        Self {
            port,
            store,
            leader: Connection::new(leader_stream),
            offset: 0,
            db: 0,
            aof: None,
        }
    }

    /// Log the leader's commands to `aof`, as a Redis replica writes the
    /// replication stream to its AOF.
    #[must_use]
    pub fn with_aof(mut self, aof: Option<Rc<AofWriter>>) -> Self {
        self.aof = aof;
        self
    }

    /// # Errors
    /// Returns an error if the connection to the leader fails or closes.
    pub async fn handle_conn(&mut self) -> Result<()> {
        self.connect_to_leader().await?;
        let mut requests = Vec::new();
        let mut ack = time::interval(ACK_INTERVAL);
        loop {
            tokio::select! {
                read = self.leader.read_requests(&mut requests) => {
                    let consumed = read?;
                    let mut result = Ok(());
                    for request in &requests {
                        result = self.process_request(request).await;
                        if result.is_err() {
                            break;
                        }
                    }
                    // Even if the link fails, the writes applied are logged.
                    self.flush_aof();
                    result?;
                    self.offset += consumed;
                }
                _ = ack.tick() => self.send_ack(self.offset).await?,
            }
        }
    }

    async fn process_request(&mut self, request: &Request) -> Result<()> {
        match server::extract_command(request)? {
            // The acknowledged offset excludes the GETACK itself, as in Redis.
            Command::ReplConf => self.send_ack(self.offset + request.offset()).await,
            Command::Select => {
                let db = request.args().first().context("SELECT without an index")?;
                self.db = std::str::from_utf8(db)?.parse()?;
                Ok(())
            }
            // Writes to other databases are dropped, like their RDB data.
            // FLUSHALL clears every database, so it applies from any.
            command if command.is_write() && (self.db == 0 || command == Command::FlushAll) => {
                // Writes from the leader find keys as the leader did; it
                // sends a `DEL` for each key that expired there.
                let mode = self.store().set_expiry_mode(ExpiryMode::Ignore);
                self.log(request);
                let result = self.dispatch_write(command, request.args());
                self.store().set_expiry_mode(mode);
                result
            }
            // Logged so that a transaction stays one block in the AOF.
            Command::Multi | Command::Exec => {
                self.log(request);
                Ok(())
            }
            // Reads and PINGs from the leader change nothing on a replica.
            _ => Ok(()),
        }
    }

    async fn connect_to_leader(&mut self) -> Result<()> {
        self.ping_leader().await?;
        let port = self.port.to_string();
        self.command(&["REPLCONF", "listening-port", &port], "OK")
            .await?;
        // Without `capa eof`, a Redis leader sends a length-prefixed RDB
        // rather than a diskless stream.
        self.command(&["REPLCONF", "capa", "psync2"], "OK").await?;
        self.full_resync().await
    }

    /// PING the leader until it answers PONG. An error reply, such as
    /// `MISCONF` while its AOF cannot be written, is retried a second
    /// later, for as long as it lasts, as a Redis replica retries its
    /// handshake.
    async fn ping_leader(&mut self) -> Result<()> {
        loop {
            self.send(&["PING"]).await?;
            let reply = self.leader.read_line().await?;
            if reply == "+PONG" {
                return Ok(());
            }
            if !reply.starts_with('-') {
                bail!("Unexpected reply to PING: {reply}");
            }
            eprintln!("Error reply to PING from leader: {reply}");
            time::sleep(PING_RETRY).await;
        }
    }

    /// Send a command and wait for the expected simple-string reply.
    async fn command(&mut self, parts: &[&str], expected: &str) -> Result<()> {
        self.send(parts).await?;
        let reply = self.leader.read_line().await?;
        if reply.strip_prefix('+') != Some(expected) {
            bail!("Unexpected reply to {}: {reply}", parts[0]);
        }
        Ok(())
    }

    async fn send(&mut self, parts: &[&str]) -> Result<()> {
        let value = Value::Array(parts.iter().map(|p| Value::Bulk((*p).into())).collect());
        self.leader.write_value(&value).await
    }

    /// PSYNC, then load the leader's snapshot. Commands sent after it stay
    /// buffered for `handle_conn`.
    async fn full_resync(&mut self) -> Result<()> {
        self.send(&["PSYNC", "?", "-1"]).await?;
        let reply = self.leader.read_line().await?;
        let offset = match reply.split_ascii_whitespace().collect::<Vec<_>>()[..] {
            ["+FULLRESYNC", _, offset] => offset.parse().context("Invalid PSYNC offset")?,
            _ => bail!("Unexpected reply to PSYNC: {reply}"),
        };
        let rdb = self.leader.read_rdb().await?;
        self.store.load_rdb(&rdb)?;
        // The old AOF holds the dataset the snapshot replaced. The new base
        // is the dataset as loaded, without the databases it dropped, and
        // is encoded off the command thread.
        if let Some(aof) = self.aof.clone() {
            let snapshot = self.store.snapshot();
            let rdb = tokio::task::spawn_blocking(move || {
                snapshot.into_rdb(&std::sync::atomic::AtomicBool::new(false))
            })
            .await??;
            aof.restart_from_rdb(&rdb)
                .context("Cannot start the AOF from the leader's snapshot")?;
        }
        self.offset = offset;
        Ok(())
    }

    /// Buffer a command from the leader for the AOF, as received. The
    /// expiry `DEL`s the leader sends are logged like any write.
    fn log(&self, request: &Request) {
        if let Some(aof) = &self.aof {
            aof.append(request.raw());
        }
    }

    /// Write the batch's commands to the AOF, fsynced as `appendfsync`
    /// says. A failed write is logged by the writer and stays buffered,
    /// retried by the next batch and the server's retry timer, so the link
    /// carries on as a Redis replica's does.
    fn flush_aof(&self) {
        if let Some(aof) = &self.aof {
            let _ = aof.flush();
        }
    }

    async fn send_ack(&mut self, offset: usize) -> Result<()> {
        let offset = offset.to_string();
        self.send(&["REPLCONF", "ACK", &offset]).await
    }
}

impl StoreCommands for Follower {
    fn store(&self) -> &Store {
        &self.store
    }
}
