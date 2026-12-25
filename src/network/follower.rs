use std::cell::Cell;
use std::fs;
use std::future::Future;
use std::io;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use tokio::{net::TcpStream, time};

use crate::config::{Config, DisklessLoad};
use crate::data::{BadHeader, Corrupt, Databases, ExpiryMode, Snapshot};
use crate::network::resp::{Proto, Value};
use crate::types::{Command, RedisError};

use super::aof::{AofWriter, AppendFsync};
use super::appendonly;
use super::args;
use super::block::Block;
use super::clients::{Blocked, Client, Peer};
use super::connection::Connection;
use super::failover;
use super::io_threads;
use super::loading;
use super::net_stats::NetClass;
use super::persistence::{self, Persistence};
use super::replication::{self, decide, ReplicationHub};
use super::reply::Reply;
use super::request::Request;
use super::rewrite;
use super::role::{LeaderLink, LinkState, Role};
use super::server::{self, StoreCommands};
use super::slowlog;

/// How often to report the offset unprompted. Redis replicas do it every
/// second, and a Redis leader drops a replica that stays silent too long.
const ACK_INTERVAL: time::Duration = time::Duration::from_secs(1);

/// How long to wait before pinging a leader that refused the last PING,
/// as Redis' replication cron retries a failed handshake every second.
const PING_RETRY: time::Duration = time::Duration::from_secs(1);

/// How long to wait before connecting again once the link to the leader
/// fails or closes, as Redis' replication cron reconnects every second.
const RECONNECT_DELAY: time::Duration = time::Duration::from_secs(1);

/// How often, at most, a replica that applies its leader's writes while
/// it cannot write them to disk says so, as Redis' `processCommand`.
const DISK_ERROR_LOG_INTERVAL: time::Duration = time::Duration::from_secs(10);

/// The error a block gets that a command failed to queue in, as Redis'
/// `EXEC` replies to its master client: counted under its code.
const EXECABORT: &str = "EXECABORT Transaction discarded because of previous errors.";

thread_local! {
    /// When the replica last said it applies a write it cannot write to
    /// disk (see `Follower::check_disk`): for the server, whose commands
    /// all run on this thread, rather than for one follower, as Redis
    /// keeps it in a static that outlives each link.
    static DISK_ERROR_LOGGED: Cell<Option<time::Instant>> = const { Cell::new(None) };

    /// The Unix second a keepalive newline last went to a leader (see
    /// [`send_newline`]), kept for the server as Redis keeps it in a
    /// static.
    static NEWLINE_SENT: Cell<i64> = const { Cell::new(0) };
}

pub struct Follower {
    port: u16,
    /// Leader host and port, from `replicaof`.
    leader_addr: (String, u16),
    /// The address of the current link's leader end, as Redis' peer ID
    /// has it. Monitors show it for the commands applied from the link, as
    /// Redis shows its master client's.
    leader_peer: String,
    dbs: Rc<Databases>,
    /// The link to the leader, as `INFO` reports it. The time bytes last
    /// arrived over it also times out the link.
    link: Rc<LeaderLink>,
    /// The server's role, which holds the replication ID the leader last
    /// sent, once a sync has given one that a later sync may continue
    /// under, so a follower of the next leader may continue under it too.
    role: Rc<Role>,
    /// This server's own replication hub. It holds the replication ID and
    /// offset of the leader's stream applied so far, and passes the stream
    /// on to this server's own replicas, as received (see `process_request`).
    hub: Rc<ReplicationHub>,
    /// This server's RDB saves, for a full resync to stop the one under way.
    persistence: Rc<Persistence>,
    /// The leader's open `MULTI` block, queued until its `EXEC`.
    transaction: Option<Transaction>,
    /// While a block's `EXEC` runs, the writes it logs, for the AOF once
    /// it ends (see `exec`).
    exec_log: Option<Block>,
    /// With `appendfsync always`, the offset of the leader's stream where
    /// the first command begins whose AOF bytes may not be written yet:
    /// the furthest offset this replica may acknowledge. `None` once
    /// every byte appended is written (see `flush_aof`).
    unwritten_from: Cell<Option<usize>>,
    /// The client the synced link runs as, while it is open.
    client: Option<Rc<Client>>,
    /// Whether the last link synced, and its AOF restart, if any, did not
    /// fail, so that once it is lost the next is tried at once.
    synced: bool,
    /// For a `FAILOVER` to end once the leader replies to `PSYNC`.
    config: Config,
}

/// A `MULTI` block from the leader, queued as Redis queues a master
/// client's (`queueMultiCommand`) and applied only at its `EXEC`, so
/// clients never see part of a transaction.
#[derive(Default)]
struct Transaction {
    /// The block's bytes as received, from its `MULTI` on, with skipped
    /// bytes as newlines. They go on to this server's replicas in one piece
    /// when the block ends. The hub's offset stays before the block until
    /// then, so a resync after the link drops asks for all of it again.
    bytes: Vec<u8>,
    /// The commands to run at `EXEC`.
    queued: Vec<Request>,
    /// An unknown command or a wrong number of arguments was queued, so
    /// `EXEC` discards the block, as Redis' `flagTransaction` has it.
    aborted: bool,
}

/// The files an AOF restart is writing off the command thread.
type PendingRestart = Pin<Box<dyn Future<Output = Result<()>>>>;

/// Complete with what the AOF restart in `restart` wrote, once it is
/// done; never without a restart.
async fn restarted(restart: &mut Option<(String, PendingRestart)>) -> Result<()> {
    match restart {
        Some((_, files)) => files.await,
        None => std::future::pending().await,
    }
}

impl Follower {
    /// A replica of the leader at `leader_addr`, reporting the state of
    /// its link in `link`.
    pub(super) fn new(config: &Config, leader_addr: (String, u16), link: Rc<LeaderLink>) -> Self {
        // Bytes a follower it replaces could not write begin before the
        // stream this one may continue, where exactly is not known: none
        // is acknowledged until they are written.
        let owed = config.aof.writer().is_some_and(|aof| {
            aof.fsync() == AppendFsync::Always && !aof.is_written(aof.appended())
        });
        Self {
            port: config.port,
            leader_peer: String::new(),
            leader_addr,
            dbs: Rc::clone(&config.dbs),
            link,
            role: Rc::clone(&config.role),
            hub: Rc::clone(&config.replication),
            persistence: Rc::clone(&config.persistence),
            transaction: None,
            exec_log: None,
            unwritten_from: Cell::new(owed.then_some(0)),
            client: None,
            synced: false,
            config: config.clone(),
        }
    }

    /// Replicate the leader until the task is cancelled, as `REPLICAOF`
    /// does. Whenever the link fails or closes, connect again and resync,
    /// as a Redis replica does: at once if the link had synced, as Redis'
    /// `replicationHandleMasterDisconnection` reconnects, so the leader's
    /// backlog is less likely to have moved on, and otherwise a second
    /// later, as its replication cron retries. Clients keep reading the
    /// store meanwhile.
    pub(super) async fn run(mut self) {
        let _link_down = LinkDownOnDrop(Rc::clone(&self.link));
        loop {
            match self.replicate().await {
                Ok(()) => {}
                // The server is exiting, so the follower ends with it.
                Err(_) if self.config.shutdown.exiting() => return,
                Err(e) => match e.downcast_ref::<PsyncRefused>() {
                    Some(refused) => eprintln!("{refused}; retrying"),
                    None => eprintln!("Lost the link to the leader: {e:?}"),
                },
            }
            self.link.went_down();
            if !std::mem::take(&mut self.synced) {
                time::sleep(RECONNECT_DELAY).await;
            }
        }
    }

    /// Connect, sync, and apply the leader's stream until the link fails.
    /// Connecting, syncing and the synced link give up once the leader
    /// sends nothing for the replication timeout, as Redis' `repl-timeout`
    /// does, so a leader that stalls, or a link that dies without closing,
    /// is tried again. The AOF restart after a full resync runs while the
    /// synced link is read, so it is within that deadline too; only a
    /// rewrite in progress, cancelled first, is waited for before it
    /// begins. Once synced, the leader's pings keep an idle link from
    /// timing out.
    async fn replicate(&mut self) -> Result<()> {
        // A block the last link left open is dropped, as Redis'
        // `replicationCacheMaster` discards the master's transaction. The
        // offset stayed before its `MULTI`, so the leader sends it again.
        self.transaction = None;
        // A follower cancelled during a restart leaves the restart running.
        // Refused before syncing, so the dataset, this server's replicas and
        // the hub stay as they are rather than move to a snapshot whose AOF
        // could not be started. The first rewrite of an AOF turned on
        // while the server runs, a restart too, is no reason to wait: as
        // Redis kills its rewrite child, a full resync cancels it.
        let first = |aof: &AofWriter| aof.awaits_base() && rewrite::running(&self.config);
        if self
            .aof()
            .is_some_and(|aof| aof.restarting() && !first(&aof))
        {
            bail!("An AOF restart from an earlier sync is still in progress");
        }
        // How long the link may go without hearing from the leader, while
        // connecting, syncing or synced: the replication timeout of now.
        let hub = Rc::clone(&self.hub);
        let limit = || hub.timeout();
        let (host, port) = &self.leader_addr;
        self.link.connecting();
        let deadline = time::Instant::now() + limit();
        let stream = time::timeout_at(deadline, TcpStream::connect((host.as_str(), *port)))
            .await
            .context("Timed out connecting to the leader")?
            .context("Connecting to the leader")?;
        self.leader_peer = stream
            .peer_addr()
            .context("Reading the leader's address")?
            .to_string();
        // How `CLIENT LIST` shows the link once it syncs.
        let peer = Peer {
            addr: self.leader_peer.clone(),
            laddr: stream
                .local_addr()
                .context("Reading the link's own address")?
                .to_string(),
            fd: stream.as_raw_fd(),
            unix: false,
        };
        // Over TLS while `tls-replication` is on, as Redis' replica
        // connects, its handshake within the same time as the connect, as
        // `replicationCron` times both from when the connect started.
        let mut leader = match self.config.tls.replication_connector()? {
            Some(connector) => {
                let name = leader_name(host, stream.peer_addr()?.ip());
                let stream = time::timeout_at(deadline, connector.connect(name, stream.into()))
                    .await
                    .context("Timed out in the TLS handshake with the leader")?
                    .context("TLS handshake with the leader")?;
                Connection::new(tokio_rustls::TlsStream::from(stream))
            }
            None => Connection::new(stream),
        };
        // The handshake is counted by none of `INFO stats`' bytes, as
        // Redis reads and writes it past its clients.
        leader
            .state()
            .count_net(self.config.net.counts(), NetClass::Uncounted);
        self.link.state.set(LinkState::Handshake);
        // Any byte is progress, even the newlines a Redis leader sends
        // while it prepares a snapshot.
        let heard = Arc::clone(&self.link.heard);
        heard.store(io_threads::clock(), Ordering::Relaxed);
        leader.split().0.track_reads(Arc::clone(&heard));
        let resynced = tokio::select! {
            // What arrived is read before the deadline is checked, as in
            // the stream below.
            biased;
            synced = self.connect_to_leader(&mut leader) => synced?,
            limit = replication::silence(&heard, limit) => {
                bail!("Timed out syncing with the leader: nothing received for {limit:?}");
            }
        };
        let mut restart = None;
        let continued = resynced.is_none();
        if let Some(replid) = resynced {
            // A rewrite that began before the snapshot came is cancelled,
            // as Redis' `restartAOFAfterSYNC` kills its rewrite child, and
            // ends first, as its worker would replace the restart's
            // manifest. It stops between keys, so the wait is short. The
            // AOF is stale meanwhile, so no other begins. The leader's
            // stream waits unread, so the snapshot is still the dataset.
            // So is the first rewrite of an AOF turned on while the
            // snapshot came, which `dataset_replaced` cancelled, and that of
            // one turned off since, whose worker would name files in the
            // same manifest.
            if let Some(aof) = self.aof() {
                if aof.cancel_rewrite() {
                    println!("Cancelling the AOF rewrite to restart the AOF after a full resync");
                }
                aof.cancel_restart();
            }
            self.config.aof.until_idle().await;
            match self.begin_aof_restart()? {
                Some(files) => restart = Some((replid, files)),
                None => self.role.set_psync_replid(Some(replid)),
            }
        }
        // The dataset is synced, so the link is up even while the AOF
        // restarts, as Redis' is while its rewrite runs: this server's own
        // replicas may sync from it meanwhile.
        self.link.went_up();
        self.synced = true;
        // From here the link runs as a client, as Redis' master client,
        // created once the sync is done. What it has read past the sync
        // is buffered, so it has read up to the end of that.
        leader.split().0.count_reads(Arc::clone(&self.link.read));
        // Its writes, the acknowledgements, count as a client's, as the
        // master client's do in Redis.
        leader.split().1.count_writes_as(NetClass::Normal);
        let read = self.received() + leader.buffered();
        let client =
            self.link
                .open_client(peer, continued, u64::try_from(read).unwrap_or(u64::MAX));
        client.set_db(self.hub.stream_db());
        self.client = Some(client);
        let result = self.stream(&mut leader, &mut restart).await;
        self.client = None;
        self.link.close_client();
        if let Some((replid, files)) = restart {
            // The link is gone, though the restart may take a while yet.
            self.link.went_down();
            // The new AOF holds the snapshot and every command applied
            // since, as the dataset does, so the restart still ends, and the
            // next sync may continue from here.
            let finished = self.finish_aof_restart(replid, files.await);
            if let (Err(link), Err(_)) = (&result, &finished) {
                eprintln!("Lost the link to the leader during the AOF restart: {link:?}");
            }
            finished?;
        }
        result
    }

    /// Apply the leader's stream and acknowledge it until the link fails.
    /// A `restart` of the AOF, under the replication ID it adopts, runs
    /// meanwhile, and is left in place if the link fails first.
    async fn stream(
        &mut self,
        leader: &mut Connection,
        restart: &mut Option<(String, PendingRestart)>,
    ) -> Result<()> {
        let hub = Rc::clone(&self.hub);
        // Loading the snapshot read nothing, so the timeout starts over
        // here. The AOF restart reads on.
        self.link
            .heard
            .store(io_threads::clock(), Ordering::Relaxed);
        let mut requests = Vec::new();
        let mut ack = time::interval(ACK_INTERVAL);
        let client = Rc::clone(self.client.as_ref().expect("the link's client is open"));
        loop {
            tokio::select! {
                // What arrived is read before the deadline is checked, as
                // Redis reads before its cron runs. The ACK comes first, so
                // a busy stream cannot hold it off.
                biased;
                // As Redis frees its master client at `CLIENT KILL`.
                () = client.killed() => bail!("The link was killed by CLIENT KILL"),
                _ = ack.tick() => self.ack(leader).await?,
                written = restarted(restart) => {
                    if let Some((replid, _)) = restart.take() {
                        self.finish_aof_restart(replid, written)?;
                    }
                }
                read = leader.read_requests(&mut requests) => {
                    let consumed = read?;
                    client.batch_read(requests.len(), consumed);
                    let start = self.received();
                    let mut result = Ok(());
                    for request in &requests {
                        // As the request is in Redis' master client's
                        // query buffer, with those after it, while it waits
                        // and runs.
                        let argv_mem = request.name().len()
                            + request.args().iter().map(Bytes::len).sum::<usize>();
                        let known = server::extract_command(request).ok();
                        client.start_command(
                            server::full_name(known, request.args()),
                            argv_mem,
                            consumed - request.offset(),
                        );
                        result = self.check_disk(request);
                        if result.is_err() {
                            break;
                        }
                        // Nothing is applied while a `DEBUG RELOAD` or
                        // `DEBUG LOADAOF` loads, which would load over it.
                        // Unlike Redis, which refuses its master client's
                        // commands with `-LOADING` then, and so loses them,
                        // they wait, as Redis' do for a busy script.
                        // As Redis postpones its master client like any
                        // other: what the leader sent after waits too, and
                        // nothing of it is applied, passed on or
                        // acknowledged until the pause ends. Each is
                        // checked again once the other ends, as a load may
                        // start during a pause, or a pause during a load.
                        loop {
                            if self.config.loading.active() {
                                let loading = Rc::clone(&self.config.loading);
                                result = self.wait_held(leader, restart, &mut ack, loading.until_idle(), None).await;
                            } else if let Some(may_replicate) = self.held(request) {
                                result = self.wait_for_pause(leader, restart, &mut ack, may_replicate).await;
                            } else {
                                break;
                            }
                            // Checked again, as Redis runs a postponed
                            // client's command through `processCommand`
                            // anew.
                            if result.is_ok() {
                                result = self.check_disk(request);
                            }
                            if result.is_err() {
                                break;
                            }
                        }
                        if result.is_err() {
                            break;
                        }
                        let at = start + request.offset();
                        self.pass_on_skipped(at);
                        // The offset moves past each request once it is
                        // applied, or past a block once its `EXEC` is, so a
                        // resync after a failure later in the batch asks
                        // for the rest, and applies none of it twice.
                        result = self.process_request(leader, request).await;
                        client.end_command(0);
                        client.set_db(self.hub.stream_db());
                        client.set_multi(
                            self.transaction
                                .as_ref()
                                .map(|t| (t.queued.len(), t.bytes.len())),
                        );
                        if result.is_err() {
                            break;
                        }
                    }
                    client.end_batch();
                    // Even if the link fails, the writes applied are logged.
                    self.flush_aof();
                    result?;
                    self.pass_on_skipped(start + consumed);
                }
                // Timed from the last bytes received, as Redis' `lastinteraction`.
                limit = replication::silence(&self.link.heard, || hub.timeout()) => {
                    bail!("Leader timed out: nothing received for {limit:?}");
                }
            }
        }
    }

    /// The offset of the leader's stream received so far: the hub's
    /// offset, applied and passed on, and the open block's bytes.
    fn received(&self) -> usize {
        self.hub.offset() + self.transaction.as_ref().map_or(0, |t| t.bytes.len())
    }

    /// Pass `bytes` of the leader's stream on to this server's replicas,
    /// which moves the hub's offset past them, or hold them with the open
    /// block until it ends.
    fn relay(&mut self, bytes: &[u8]) {
        match &mut self.transaction {
            Some(transaction) => transaction.bytes.extend_from_slice(bytes),
            None => self.hub.publish(bytes),
        }
    }

    /// Apply one request and pass it on to this server's own replicas, as
    /// Redis' `replicationFeedStreamFromMasterStream` does. Only a failure
    /// to answer the leader is an error: a command that fails is logged and
    /// skipped, as in Redis, since a resync would only replay it. It is
    /// still passed on, as Redis does, and fails there too.
    ///
    /// A `MULTI` block is queued, as Redis queues a master client's, and
    /// is applied and passed on whole at its `EXEC`.
    async fn process_request(&mut self, leader: &mut Connection, request: &Request) -> Result<()> {
        // Logged by name only, as Redis does: the arguments may hold data.
        let name = String::from_utf8_lossy(request.name());
        let command = server::extract_command(request);
        let rejected = command
            .as_ref()
            .ok()
            .and_then(|&command| Some((command, self.refusal(command, request)?)));
        if let Some((command, reason)) = rejected {
            eprintln!("Refused {name} from the leader: {reason}");
            self.refused(command, request, reason);
            return Ok(());
        }
        let mut woke = false;
        // Monitors see the commands that run, after they do, as Redis'
        // `call` shows them: not those queued, refused or unknown.
        let mut runs = None;
        match (command, &mut self.transaction) {
            // The acknowledged offset excludes the GETACK itself, as in
            // Redis. Passed on, it has this server's replicas acknowledge
            // to it. Inside a block it is queued, as Redis queues it, and
            // answered at `EXEC` (see `exec`).
            (Ok(Command::ReplConf), None) => {
                self.ack(leader).await?;
                // Not timing the send: Redis' only queues the ACK.
                let started = Instant::now();
                self.count_commands(1);
                self.count_call(Command::ReplConf, request, started, None);
            }
            (Ok(Command::Multi), None) => {
                self.transaction = Some(Transaction::default());
                runs = Some((Command::Multi, Instant::now(), None));
            }
            (Ok(command @ (Command::Exec | Command::Discard)), Some(_)) => {
                let mut transaction = self.transaction.take().expect("matched Some");
                transaction.bytes.extend_from_slice(request.raw());
                let started = Instant::now();
                let mut getacks = 0;
                let woke = command == Command::Exec && {
                    getacks = self.exec(&transaction, &name);
                    self.serve_blocked_lists();
                    self.dbs.end_leader_command()
                };
                // A GETACK in the block acknowledges no further than its
                // `MULTI`, as Redis' master client's applied offset stays
                // there until the block ends, and as its fsynced offset
                // does, which `beforeSleep` moves past the block only
                // after `EXEC`.
                let open = self.hub.offset();
                self.ran(command, request);
                // A block a command failed to queue in gets `EXECABORT`.
                let aborted = command == Command::Exec && transaction.aborted;
                let error = aborted.then_some(EXECABORT);
                self.count_call(command, request, started, error);
                // Without yielding since the block was applied, as below.
                self.hub.publish(&transaction.bytes);
                self.serve_woken_readers(woke).await;
                if getacks > 0 {
                    // Taken once the block is passed on, so the AOF's
                    // fsynced offset, which its flush here records, covers
                    // the block for the ACKs after these.
                    let (offset, fsynced) = self.acked();
                    let (offset, fsynced) = (offset.min(open), fsynced.map(|f| f.min(open)));
                    for _ in 0..getacks {
                        self.send_ack(leader, offset, fsynced).await?;
                    }
                }
                return Ok(());
            }
            // Errors that Redis replies to without marking the block.
            (Ok(command @ (Command::Multi | Command::Watch)), Some(_)) => {
                eprintln!("{name} from the leader inside MULTI: ignored");
                let error = if command == Command::Multi {
                    "ERR MULTI calls can not be nested"
                } else {
                    "ERR WATCH inside MULTI is not allowed"
                };
                runs = Some((command, Instant::now(), Some(error.to_owned())));
            }
            (Ok(command @ (Command::Exec | Command::Discard)), None) => {
                eprintln!("{command} from the leader without MULTI: ignored");
                let error = format!("ERR {command} without MULTI");
                runs = Some((command, Instant::now(), Some(error)));
            }
            (Ok(_), Some(transaction)) => {
                if !transaction.aborted {
                    // Copied, so the block holds none of the read buffers.
                    transaction.queued.push(request.detach());
                }
            }
            (Ok(command), None) => {
                let started = Instant::now();
                let result = self.apply(command, request);
                if let Err(e) = &result {
                    eprintln!("Error applying {name} from the leader: {e}");
                }
                self.serve_blocked_lists();
                woke = self.dbs.end_leader_command();
                runs = Some((command, started, result.err().map(|e| e.to_string())));
            }
            (Err(_), transaction) => {
                eprintln!("Unknown command {name} from the leader");
                self.config
                    .commandstats
                    .unexpected_error("ERR unknown command");
                if let Some(transaction) = transaction {
                    transaction.aborted = true;
                }
            }
        }
        if let Some((command, started, error)) = runs {
            self.ran(command, request);
            self.count_call(command, request, started, error.as_deref());
        }
        // Without yielding since the command was applied, so a snapshot
        // taken for a replica of this one holds exactly the stream up to the
        // hub's offset.
        self.relay(request.raw());
        self.serve_woken_readers(woke).await;
        Ok(())
    }

    /// Pass on `request`, a `command` from the leader refused before it
    /// ran with Redis' error `reason`, which an open block fails with, as
    /// Redis' `rejectCommand` does with its master client's.
    fn refused(&mut self, command: Command, request: &Request, reason: &str) {
        self.count_rejected(command, request);
        // As Redis' `rejectCommand` replies, with `EXECABORT` for `EXEC`.
        let error = if command == Command::Exec {
            EXECABORT
        } else {
            reason
        };
        self.config.commandstats.unexpected_error(error);
        // As Redis' `execCommandAbort` shows it.
        if command == Command::Exec {
            self.feed_monitors(Command::Exec, request);
        }
        // Not counted as run, as Redis' `call` does not run it.
        match (command, &mut self.transaction) {
            // As Redis' `execCommandAbort`: the block ends, unapplied.
            (Command::Exec, Some(_)) => {
                let mut transaction = self.transaction.take().expect("matched Some");
                transaction.bytes.extend_from_slice(request.raw());
                self.hub.publish(&transaction.bytes);
                return;
            }
            (_, Some(transaction)) => transaction.aborted = true,
            (_, None) => {}
        }
        self.relay(request.raw());
    }

    /// Why `command` is refused, if it is. Checked before it runs, is
    /// queued or waits for a pause, as Redis' `processCommand` checks every
    /// command, its master client's too: one with the wrong number of
    /// arguments is neither applied nor logged. Inside a block, `PSYNC` is
    /// refused too, as Redis refuses its `no-multi` commands. Redis queues
    /// a master's `SUBSCRIBE`. The reason is a fixed one, since the check's
    /// error may quote an argument, but under the code of Redis' error.
    fn refusal(&self, command: Command, request: &Request) -> Option<&'static str> {
        if args::check_arity(command, request.args()).is_err() {
            Some("ERR wrong number of arguments or unknown subcommand")
        } else if command == Command::PSync && self.transaction.is_some() {
            Some("ERR Command not allowed inside a transaction")
        } else {
            None
        }
    }

    /// As Redis' `processCommand` checks `writeCommandsDeniedByDiskError`
    /// for its master client: a write from the leader, or an `EXEC` of a
    /// block that writes, while the AOF cannot be written or the last
    /// `BGSAVE` failed under `stop-writes-on-bgsave-error`, ends the
    /// server, as Redis' `serverPanic`, with nothing applied, unless
    /// `replica-ignore-disk-write-errors` is set. With it, the write is
    /// applied, as a `PING` always is, and the replica says so, at most
    /// once every ten seconds. Checked once no other check refuses the
    /// request, and before a pause holds it or a block queues it, as in
    /// Redis. The AOF is written again first, as for a client's write
    /// (see `Server::check_writable`).
    fn check_disk(&self, request: &Request) -> Result<()> {
        let Ok(command) = server::extract_command(request) else {
            return Ok(());
        };
        if self.refusal(command, request).is_some() {
            return Ok(());
        }
        // TODO(#12): `Command::is_write` reads only the container's flags, so `BLESS SET` or `BLESS
        // CLEAR` from the leader (alone or queued in `MULTI`) skips this check and is applied even
        // when the replica cannot write to disk and `replica-ignore-disk-write-errors` is `no`. Use
        // `command.writes(args)` for the command and each queued one.
        let writes = command.is_write()
            || (command == Command::Exec
                && self.transaction.as_ref().is_some_and(|transaction| {
                    transaction
                        .queued
                        .iter()
                        .any(|queued| server::extract_command(queued).is_ok_and(Command::is_write))
                }));
        if !writes && command != Command::Ping {
            return Ok(());
        }
        // As `writeCommandsDeniedByDiskError` looks at the RDB first.
        if !self.config.persistence.refuses_writes(&self.config)
            && self.aof().is_none_or(|aof| aof.check().is_ok())
        {
            return Ok(());
        }
        if writes && !self.config.live.replica_ignore_disk_write_errors() {
            const PANIC: &str = "Replica was unable to write command to disk.";
            self.config.shutdown.panic(&self.config, PANIC);
            bail!(PANIC);
        }
        let logged = DISK_ERROR_LOGGED.get();
        if logged.is_none_or(|at| at.elapsed() > DISK_ERROR_LOG_INTERVAL) {
            DISK_ERROR_LOGGED.set(Some(time::Instant::now()));
            eprintln!("Replica is applying a command even though it is unable to write to disk.");
        }
        Ok(())
    }

    /// Whether a pause holds `request`, and if so whether it may write: a
    /// `CLIENT PAUSE ALL` holds any, and one of writes, or the pause of a
    /// `FAILOVER` or `SHUTDOWN`, one that may write, or an `EXEC` whose
    /// block may. As in Redis' `processCommand`, which pauses its master
    /// client as any client but a replica, only once no check refuses it.
    fn held(&self, request: &Request) -> Option<bool> {
        let command = server::extract_command(request).ok()?;
        if self.refusal(command, request).is_some() {
            return None;
        }
        let queued_may_replicate = || {
            self.transaction.as_ref().is_some_and(|transaction| {
                transaction.queued.iter().any(|queued| {
                    server::extract_command(queued)
                        .is_ok_and(|command| server::may_replicate(command, queued.args()))
                })
            })
        };
        let may_replicate = server::may_replicate(command, request.args())
            || (command == Command::Exec && queued_may_replicate());
        self.config
            .clients
            .holds(may_replicate)
            .then_some(may_replicate)
    }

    /// Wait until the pause no longer holds a request that may write, or
    /// any if not `may_replicate`. Meanwhile the leader is still read, as
    /// Redis reads a postponed master client into its query buffer, so its
    /// pings keep the link from timing out, and the applied offset is still
    /// acknowledged each second, as a Redis replica's cron does. The AOF
    /// restart may finish meanwhile too.
    async fn wait_for_pause(
        &mut self,
        leader: &mut Connection,
        restart: &mut Option<(String, PendingRestart)>,
        ack: &mut time::Interval,
        may_replicate: bool,
    ) -> Result<()> {
        let clients = Rc::clone(&self.config.clients);
        // As `CLIENT LIST` shows Redis' master client while it is paused.
        let released = clients.until_released(may_replicate);
        self.wait_held(leader, restart, ack, released, Some(Blocked::Paused))
            .await
    }

    /// Wait until `released` completes, reading and acknowledging as
    /// [`wait_for_pause`](Self::wait_for_pause) does, the link's client
    /// shown as `blocked` meanwhile, if given.
    async fn wait_held(
        &mut self,
        leader: &mut Connection,
        restart: &mut Option<(String, PendingRestart)>,
        ack: &mut time::Interval,
        released: impl Future<Output = ()>,
        blocked: Option<Blocked>,
    ) -> Result<()> {
        let hub = Rc::clone(&self.hub);
        let client = Rc::clone(self.client.as_ref().expect("the link's client is open"));
        // Read on past the read-ahead limit, as the link has no query
        // buffer limit, as Redis exempts its master client.
        leader.set_waiting(true);
        if blocked.is_some() {
            client.set_blocked(blocked);
        }
        let mut released = std::pin::pin!(released);
        let waited = async {
            loop {
                tokio::select! {
                    biased;
                    () = &mut released => return Ok(()),
                    () = client.killed() => bail!("The link was killed by CLIENT KILL"),
                    _ = ack.tick() => self.ack(leader).await?,
                    written = restarted(restart) => {
                        if let Some((replid, _)) = restart.take() {
                            self.finish_aof_restart(replid, written)?;
                        }
                    }
                    read = leader.read_ahead() => read?,
                    limit = replication::silence(&self.link.heard, || hub.timeout()) => {
                        bail!("Leader timed out: nothing received for {limit:?}");
                    }
                }
            }
        }
        .await;
        // TODO(#12): a link lost or killed here, while a client pause holds it, continues with a
        // partial resync on reconnect, where Redis does a full resync: its `freeClient` does not
        // cache a master client that is `CLIENT_BLOCKED`. Fix: when `waited` is an error and the
        // link was shown blocked, drop what lets the next connect continue partially.
        leader.set_waiting(false);
        if blocked.is_some() {
            client.set_blocked(None);
        }
        waited
    }

    /// Acknowledge the offset applied so far, giving up once the leader has
    /// sent nothing for the replication timeout, so a leader that stops
    /// reading as well cannot hold the link up with a write that never
    /// ends.
    ///
    /// With `appendfsync always`, the AOF is written first, and the offset
    /// stops before any command whose bytes it could not write, so `WAIT`
    /// on the leader does not count this replica for a write its disk may
    /// never hold. A Redis replica exits instead, so it never acknowledges
    /// one either. With the other policies, the applied offset goes out
    /// regardless, as a Redis replica's does, without waiting on the disk.
    async fn ack(&self, leader: &mut Connection) -> Result<()> {
        let (offset, fsynced) = self.acked();
        self.send_ack(leader, offset, fsynced).await
    }

    /// The offset to acknowledge, and with an AOF how far it is fsynced,
    /// as `ack` sends them.
    fn acked(&self) -> (usize, Option<usize>) {
        if self.aof_always().is_some() {
            self.flush_aof();
        }
        let offset = self
            .unwritten_from
            .get()
            .unwrap_or_else(|| self.hub.offset());
        // TODO(#12): with `appendfsync always` an idle replica reports FACK at its last AOF write
        // (for example ACK 137 FACK 100). Redis' `flushAppendOnlyFile` sets
        // `fsynced_reploff_pending` to `master_repl_offset` when everything is already fsynced, so
        // it reports FACK 137. Likely harmless for WAITAOF, since a client's offset is never past
        // its last write.
        // With an AOF, how far it is fsynced, for the leader's `WAITAOF`.
        let fsynced = self.aof().map(|aof| aof.fsynced_offset());
        (offset, fsynced)
    }

    /// Send an ACK, giving up once the leader has sent nothing for the
    /// replication timeout. A send the socket takes at once wins over the
    /// timeout, even after a stall that left the last bytes heard older
    /// than it: what the leader sent meanwhile may still be unread, and
    /// is read before the timeout is checked again, as a Redis replica
    /// buffers its ACK and reads before its cron checks the timeout.
    async fn send_ack(
        &self,
        leader: &mut Connection,
        offset: usize,
        fsynced: Option<usize>,
    ) -> Result<()> {
        let sent = tokio::select! {
            biased;
            sent = send_ack(leader, offset, fsynced) => sent?,
            limit = replication::silence(&self.link.heard, || self.hub.timeout()) => {
                bail!("Leader timed out: nothing received for {limit:?}");
            }
        };
        // As Redis adds an ACK to its master client's output.
        if let Some(client) = &self.client {
            client.acked(sent);
        }
        Ok(())
    }

    /// Run a block's queued commands, as Redis' `execCommand` does for its
    /// master client. They go to the AOF as the leader logs an `EXEC` (see
    /// `server::Log::end_exec`): more than one write inside `MULTI` and
    /// `EXEC`, so a crash cannot leave part of the block in the file, a
    /// single write alone, and nothing when none applied.
    ///
    /// Return how many `REPLCONF`s it held, each answered as a `GETACK`,
    /// as `process_request` answers one outside a block, once the block is
    /// passed on. None are for a discarded block, which Redis never runs.
    fn exec(&mut self, transaction: &Transaction, name: &str) -> usize {
        if transaction.aborted {
            eprintln!("{name} from the leader discarded: a command in it failed to queue");
            return 0;
        }
        self.exec_log = self.aof().is_some().then(Block::default);
        let mut getacks = 0;
        for request in &transaction.queued {
            // Queued only once known, so this does not fail.
            if let Ok(command) = server::extract_command(request) {
                let started = Instant::now();
                if command == Command::ReplConf {
                    // Counted as run here, as Redis runs it inside `EXEC`.
                    self.ran(command, request);
                    self.count_call(command, request, started, None);
                    getacks += 1;
                    continue;
                }
                let result = self.apply(command, request);
                if let Err(e) = &result {
                    let name = String::from_utf8_lossy(request.name());
                    eprintln!("Error applying {name} from the leader: {e}");
                }
                self.ran(command, request);
                let error = result.err().map(|e| e.to_string());
                self.count_call(command, request, started, error.as_deref());
            }
        }
        if let (Some(block), Some(aof)) = (self.exec_log.take(), self.aof()) {
            if block.ops() > 0 {
                self.note_unwritten();
                aof.append_block(&block);
            }
        }
        getacks
    }

    /// Pass on, up to offset `to`, the bytes the parser skipped: empty
    /// arrays and blank lines, which carry no command. They go as as many
    /// newlines, which also carry none, so this server's replicas count
    /// the same offsets.
    fn pass_on_skipped(&mut self, to: usize) {
        // A fixed buffer, so a long run of skipped bytes needs no buffer
        // as long.
        const NEWLINES: [u8; 4096] = [b'\n'; 4096];
        let mut skipped = to - self.received();
        while skipped > 0 {
            let n = skipped.min(NEWLINES.len());
            self.relay(&NEWLINES[..n]);
            skipped -= n;
        }
    }

    /// Show `request`, a `command` applied from the leader, to this
    /// server's monitors, from the leader's address and with the stream's
    /// database after it, as Redis shows its master client's.
    fn feed_monitors(&self, command: Command, request: &Request) {
        server::feed_monitors(
            &self.config.pubsub,
            self.db_index(),
            &self.leader_peer,
            command,
            request,
        );
    }

    /// `request`, a `command` from the leader, ran: monitors see it, and
    /// the link's client counts it, as Redis' `call` does.
    fn ran(&self, command: Command, request: &Request) {
        self.feed_monitors(command, request);
        self.count_commands(1);
    }

    /// Count `request`, a `command` from the leader that ran from
    /// `started`, in its `commandstats`, as Redis' `call` does for its
    /// master client. A failure is an `error` replied to the leader, which
    /// Redis counts as unexpected.
    fn count_call(
        &self,
        command: Command,
        request: &Request,
        started: Instant,
        error: Option<&str>,
    ) {
        // TODO(#12): commands applied from the leader never reach the slow log. Redis runs them
        // through `call()`, which pushes them with `slowlogPushCurrentCommand` like any other
        // command; push them here too.
        let spec = server::running_spec(command, request.args());
        let stats = &self.config.commandstats;
        if spec.is_implemented() {
            stats.called(spec.name, started.elapsed(), error.is_some());
        }
        if let Some(error) = error {
            stats.unexpected_error(error);
        }
    }

    /// Count `request`, a `command` from the leader refused before it ran,
    /// as Redis' `rejectCommand` does, but for an unknown subcommand,
    /// which Redis does not look up.
    fn count_rejected(&self, command: Command, request: &Request) {
        let unknown = args::check_arity(command, request.args()).is_err_and(|e| {
            matches!(
                e.downcast_ref::<RedisError>(),
                Some(RedisError::UnknownSubcommand(..))
            )
        });
        let spec = server::running_spec(command, request.args());
        if !unknown && spec.is_implemented() {
            self.config.commandstats.rejected(spec.name);
        }
    }

    /// Count `n` commands run by the link's client, for its `tot-cmds` and
    /// `INFO`'s `total_commands_processed`.
    fn count_commands(&self, n: usize) {
        if let Some(client) = &self.client {
            client.count_commands(n);
        }
    }

    fn apply(&mut self, command: Command, request: &Request) -> Result<()> {
        match command {
            // As a Redis replica's master client selects it. An index this
            // server does not have is refused, and the stream stays in its
            // database.
            Command::Select => self.handle_select(request.args()),
            command if command.writes(request.args()) => {
                // Writes from the leader find keys as the leader did; it
                // sends a `DEL` for each key that expired there.
                let mode = self.dbs.set_expiry_mode(ExpiryMode::Ignore);
                self.log(request);
                // Its error, if any, is the one Redis would reply to the
                // leader, which the caller logs and counts. A write this
                // server cannot replay is skipped, as before.
                let result = self.replay_write(command, request.args()).map(|applied| {
                    if !applied {
                        eprintln!("Skipped {command}: not a write command");
                    }
                });
                self.dbs.set_expiry_mode(mode);
                result
            }
            // Reads and PINGs from the leader change nothing on a replica.
            _ => Ok(()),
        }
    }

    /// Handshake and PSYNC. Return the leader's replication ID after a
    /// full resync, for `replicate` to adopt once the AOF is restarted.
    async fn connect_to_leader(&mut self, leader: &mut Connection) -> Result<Option<String>> {
        ping_leader(leader).await?;
        // The port a replica of this server connects to, as Redis'
        // `slaveGetPortStr`: `tls-port` while replication runs over TLS.
        let port = {
            let tls = self.config.tls.settings();
            if tls.replication && tls.port != 0 {
                tls.port
            } else {
                self.port
            }
        };
        let port = port.to_string();
        command(leader, &["REPLCONF", "listening-port", &port], "OK").await?;
        // Without `capa eof`, a Redis leader sends a length-prefixed RDB
        // rather than a diskless stream.
        command(leader, &["REPLCONF", "capa", "psync2"], "OK").await?;
        self.psync(leader).await
    }

    /// PSYNC, asking to continue from the offset reached so far once a sync
    /// has given a replication ID. On a full resync, load the leader's
    /// snapshot and return its replication ID. Commands sent after the
    /// reply stay buffered.
    async fn psync(&mut self, leader: &mut Connection) -> Result<Option<String>> {
        // Like Redis, which asks for the first byte it does not have.
        let (replid, offset) = match self.role.psync_replid() {
            Some(replid) => (replid, (self.hub.offset() + 1).to_string()),
            None => ("?".to_owned(), "-1".to_owned()),
        };
        // As Redis: a leader failing over asks the replica it hands over
        // to, and now follows, to take over.
        let failover = self.config.role.failover.in_progress();
        let mut psync = vec!["PSYNC", replid.as_str(), offset.as_str()];
        if failover {
            psync.push("FAILOVER");
        }
        if let Err(e) = send(leader, &psync).await {
            failover::psync_replied(&self.config, false, "Write error to failover target");
            return Err(e);
        }
        let reply = leader.read_line().await;
        if failover {
            // Either sync will do, though Redis expects it to continue.
            let accepted = reply.as_ref().is_ok_and(|reply| {
                reply.starts_with("+FULLRESYNC") || reply.starts_with("+CONTINUE")
            });
            failover::psync_replied(
                &self.config,
                accepted,
                "Failover target rejected psync request",
            );
        }
        let reply = reply?;
        if reply.starts_with("+FULLRESYNC") || reply.starts_with("+CONTINUE") {
            // What follows the reply is replication's input, as Redis
            // counts it, the snapshot's too.
            leader.split().0.count_reads_as(NetClass::Replication);
        }
        match reply.split_ascii_whitespace().collect::<Vec<_>>()[..] {
            ["+FULLRESYNC", replid, offset] => {
                let offset = offset.parse().context("Invalid PSYNC offset")?;
                // From here the data and the AOF no longer match the old
                // stream, so a failure must lead to another full resync.
                self.role.set_psync_replid(None);
                self.link.syncing();
                let stream_db = self.load_snapshot(leader, replid).await?;
                // As Redis' `restartAOFAfterSYNC` starts the AOF only if
                // `appendonly` is on by then: one set while it loaded
                // takes effect now, before the AOF restarts from the
                // snapshot.
                appendonly::apply_deferred(&self.config, false);
                // Until the AOF restarts from the snapshot, it holds the
                // dataset the snapshot replaced, as Redis'
                // `AOF_WAIT_REWRITE`, which only a successful load starts.
                self.role.set_aof_stale(self.aof().is_some());
                if let Some(aof) = self.aof() {
                    aof.dataset_replaced();
                }
                self.hub.adopt(replid, offset);
                // The stream starts in the database the snapshot names, as
                // a replica of a replica's needs: the leader's `SELECT` came
                // before it. Otherwise in database 0, as a new stream does.
                self.hub.set_stream_db(stream_db.unwrap_or(0));
                return Ok(Some(replid.to_owned()));
            }
            // The stream goes on from the offset asked for, in the database
            // it was in, and so does the AOF, as in Redis. So do this
            // server's own replicas, which share its ID and offset.
            ["+CONTINUE"] => {}
            // The leader's ID changed, as after a failover, but its offsets
            // did not. This server's replicas learn the new ID by syncing
            // again, and may continue under either.
            ["+CONTINUE", replid] => {
                if decide::continue_changes_replid(self.role.psync_replid().as_deref(), replid) {
                    self.hub.change_replid(replid);
                }
                self.role.set_psync_replid(Some(replid.to_owned()));
            }
            _ if reply.starts_with('-') => return Err(PsyncRefused(reply[1..].to_owned()).into()),
            _ => bail!("Unexpected reply to PSYNC: {reply}"),
        }
        Ok(None)
    }

    /// Receive and load the snapshot of a full sync, as Redis'
    /// `readSyncBulkPayload` does for each `repl-diskless-load`, and return
    /// the database its stream starts in, if it names one.
    ///
    /// Without a diskless load, the snapshot is written to a temporary
    /// file, renamed over the RDB file and loaded from it, and the dataset
    /// stays as it was until all of it has arrived. That file is removed
    /// once loaded, or once its load fails, with `rdb-del-sync-files` on
    /// and no `save` rules, as
    /// Redis' `allPersistenceDisabled` holds then: the AOF is stopped
    /// while the snapshot loads. A diskless load first flushes the
    /// dataset, so a sync that fails leaves it empty, unless it swaps the
    /// snapshot in once loaded, which keeps the dataset as it was until
    /// then.
    ///
    /// As in Redis, the dataset is loading from when a diskless load
    /// starts to read the snapshot, or a load from the file once it has
    /// all arrived, until it is loaded, and clients are refused with
    /// `-LOADING` meanwhile (see [`loading`](super::loading)). A swap
    /// loads asynchronously, still serving the old dataset, if it is of
    /// the same history, as Redis judges it: this server's replication
    /// ID is the leader's `replid`. A snapshot that fails to load may
    /// stop the server instead: see [`load_failed`](Self::load_failed).
    async fn load_snapshot(
        &mut self,
        leader: &mut Connection,
        replid: &str,
    ) -> Result<Option<usize>> {
        let mode = self.config.live.repl_diskless_load();
        let diskless = match mode {
            DisklessLoad::Disabled => false,
            DisklessLoad::OnEmptyDb => self.dbs.keyspace().is_empty(),
            DisklessLoad::Swapdb | DisklessLoad::Flushdb => true,
        };
        let len = leader.read_rdb_len().await?;
        if !diskless {
            let link = &self.link;
            let received = persistence::receive_rdb(&self.config.dir, leader, len, |size, read| {
                link.transferred(size, read);
            })
            .await?;
            self.until_no_load(leader).await;
            self.prepare_to_load(true);
            let path = self.config.dir.join(&self.config.dbfilename);
            received.install(&path)?;
            let loaded = match fs::File::open(&path) {
                Ok(file) => {
                    let total = file.metadata().map_or(0, |meta| meta.len());
                    let _loading = self.config.loading.start(total, false);
                    self.read_snapshot(io::BufReader::new(file), || send_newline(leader))
                        .await
                        .map_err(|e| self.load_failed(e, true))
                }
                Err(e) => Err(anyhow::Error::new(e).context(format!("Opening {}", path.display()))),
            }
            .context("Failed trying to load the MASTER synchronization DB from disk");
            // As Redis exits before it would remove the file.
            if self.config.live.rdb_del_sync_files()
                && !self.config.live.saves()
                && !self.config.shutdown.exiting()
            {
                println!(
                    "Removing the RDB file obtained from the master. \
                    This replica has persistence disabled"
                );
                persistence::bg_unlink(&path);
            }
            return loaded;
        }
        let swap = mode == DisklessLoad::Swapdb;
        let asynchronous = swap && self.hub.replid() == replid;
        // The snapshot waits unread meanwhile, so a long load may stall
        // the leader's writes past its `repl-timeout`, and the sync start
        // over, the newlines notwithstanding.
        self.until_no_load(leader).await;
        let _loading = self
            .config
            .loading
            .start(u64::try_from(len).unwrap_or(u64::MAX), asynchronous);
        self.prepare_to_load(!swap);
        if !swap {
            println!("MASTER <-> REPLICA sync: Flushing old data");
            // TODO(#10): emptying a large dataset here sends the leader no keepalive newline. Redis
            // sends one every 65536 entries from `replicationEmptyDbCallback` while it empties.
            self.dbs.flush(false);
            // The AOF holds the dataset just flushed, as it does once a
            // snapshot loads over it.
            self.role.set_aof_stale(self.aof().is_some());
            if let Some(aof) = self.aof() {
                aof.dataset_replaced();
            }
        }
        // A Redis replica loads the snapshot as it arrives, so it sends
        // newlines as its load does: once each
        // `loading-process-events-interval-bytes` received.
        let (link, config) = (&self.link, &self.config);
        let mut before = 0;
        let rdb = leader
            .read_rdb(len, |leader, size, read| {
                link.transferred(size, read);
                if loading::crossed(before, read, config) {
                    send_newline(leader);
                }
                before = read;
            })
            .await?;
        let stream_db = self
            .read_snapshot(&rdb[..], || send_newline(leader))
            .await
            .map_err(|e| self.load_failed(e, false))?;
        if swap {
            self.hub.attach_to_new_leader();
        }
        // As Redis counts a change, the snapshot having replaced the
        // dataset without a save.
        self.dbs.dirtied(1);
        Ok(stream_db)
    }

    /// Wait until no `DEBUG RELOAD` or `DEBUG LOADAOF` loads, so the
    /// snapshot does not load over it, where Redis would nest the loads.
    /// Meanwhile the link counts as heard from, and the leader is sent a
    /// keepalive newline each second, as during a load of the snapshot.
    async fn until_no_load(&self, leader: &mut Connection) {
        let loading = Rc::clone(&self.config.loading);
        let mut idle = std::pin::pin!(loading.until_idle());
        let mut ticks = time::interval(time::Duration::from_secs(1));
        loop {
            tokio::select! {
                biased;
                () = &mut idle => return,
                _ = ticks.tick() => {
                    self.link.heard.store(io_threads::clock(), Ordering::Relaxed);
                    send_newline(leader);
                }
            }
        }
    }

    /// Read the snapshot `r` holds, serving clients as it goes (see
    /// [`loading::read_rdb`]), and install it in place of the dataset.
    /// The link counts as heard from meanwhile, as Redis' replication
    /// cron, which would time it out, does not run while it loads. At
    /// each yield `keepalive` is called, as Redis' `rdbLoadProgressCallback`
    /// sends the leader a newline there.
    async fn read_snapshot(
        &self,
        r: impl io::Read,
        mut keepalive: impl FnMut(),
    ) -> Result<Option<usize>> {
        let heard = &self.link.heard;
        let loaded = loading::read_rdb(&self.config, r, 0, || {
            heard.store(io_threads::clock(), Ordering::Relaxed);
            keepalive();
        })
        .await?;
        self.dbs.install_rdb(loaded)
    }

    /// Log `e`, the error the snapshot of a full sync failed to load with,
    /// and stop the server where Redis' `rdbReportError` exits. Return
    /// `e`, so the replica syncs again otherwise.
    ///
    /// - Loaded from the RDB file, if `from_disk`: on any error but a
    ///   header Redis refuses before it reads on.
    /// - Loaded as it arrives: only on a corrupt snapshot, rather than one
    ///   cut short, which Redis takes for a broken connection.
    fn load_failed(&self, e: anyhow::Error, from_disk: bool) -> anyhow::Error {
        const TERMINATING: &str = "Terminating server after rdb file reading failure.";
        if from_disk && e.downcast_ref::<BadHeader>().is_none() {
            eprintln!("Internal error in RDB reading -> {e:#}");
        } else if !from_disk && e.downcast_ref::<Corrupt>().is_some() {
            eprintln!("Internal error in RDB reading -> {e:#}. Failure loading rdb format");
        } else {
            return e;
        }
        self.config.shutdown.fail_fast(&self.config, TERMINATING);
        e
    }

    /// What Redis does before it loads the snapshot of a full sync, and,
    /// if `attach`, before it swaps it in.
    fn prepare_to_load(&self, attach: bool) {
        // As Redis stops the AOF before it loads the snapshot, which
        // breaks the incr file a backup follows.
        if self.aof().is_some() {
            self.config
                .backup
                .fail(&self.config, "appendonly is stopped");
        }
        // As Redis' `readSyncBulkPayload`: a save under way would replace
        // the file with the dataset about to go.
        self.persistence.kill_bgsave();
        // This server's own replicas could not continue onto the new
        // dataset, so they must resync too.
        if attach {
            self.hub.attach_to_new_leader();
        }
    }

    /// Where the commands from the leader are logged: the AOF of now,
    /// while it is on, which `CONFIG SET appendonly` may change.
    fn aof(&self) -> Option<Rc<AofWriter>> {
        self.config.aof.writer()
    }

    /// After a full resync, start the AOF again from the dataset as
    /// loaded: the old AOF holds the dataset the snapshot replaced. The
    /// snapshot is taken, and the new incr file started, before any command from
    /// the leader applies, so the new AOF is the base followed by exactly
    /// the commands applied after it. The base is encoded and written off
    /// the command thread, so the leader's stream is read, applied, logged
    /// and acknowledged meanwhile, as a Redis replica's is while its AOF
    /// rewrite runs in a child. Returns `None` without an AOF.
    ///
    /// The restart ends on a task of its own, which switches the writer to
    /// the new files, so it ends even if this follower's task is dropped
    /// first, and a later follower may restart the AOF again.
    ///
    /// A failure drops the link, and the next attempt, a second later,
    /// makes another full resync, which restarts the AOF again. Redis
    /// instead exits after ten tries a second apart; retrying keeps the
    /// replica serving reads while, for example, a full disk is cleared.
    fn begin_aof_restart(&self) -> Result<Option<PendingRestart>> {
        let Some(aof) = self.aof() else {
            return Ok(None);
        };
        let finished =
            spawn_aof_restart(Rc::clone(&aof), self.dbs.snapshot(), Rc::clone(&self.role))?;
        // The bytes owed are dropped, and the offset they began at belongs
        // to the stream the snapshot replaces.
        self.unwritten_from.set(None);
        // An AOF turned off meanwhile stops the restart, as Redis'
        // `stopAppendOnly` kills its rewrite child, but replication goes
        // on: no AOF, or one turned on since from the dataset of then,
        // holds the old dataset.
        let slot = Rc::clone(&self.config.aof);
        Ok(Some(Box::pin(async move {
            let written = finished.await;
            let current = slot.writer().is_some_and(|now| Rc::ptr_eq(&now, &aof));
            if written.is_err() && !current {
                return Ok(());
            }
            written
        })))
    }

    /// End the AOF restart with what it wrote. Only once it succeeds may a
    /// later sync continue from this one, under `replid`: an AOF left on
    /// the old dataset must be restarted by another full resync, never
    /// extended by a partial one. A failure drops the link, as above.
    fn finish_aof_restart(&mut self, replid: String, written: Result<()>) -> Result<()> {
        if written.is_err() {
            // The next full resync waits the usual second, so a lasting
            // fault, such as a full disk, does not pull snapshot after
            // snapshot.
            self.synced = false;
        }
        written.context("Cannot start the AOF from the leader's snapshot")?;
        self.role.set_psync_replid(Some(replid));
        Ok(())
    }

    /// Buffer a command from the leader for the AOF, as received, or with
    /// the writes of the `EXEC` running. The expiry `DEL`s the leader sends
    /// are logged like any write.
    fn log(&mut self, request: &Request) {
        let db = self.hub.stream_db();
        if let Some(block) = &mut self.exec_log {
            block.push(db, request.raw(), 1);
        } else if let Some(aof) = self.aof() {
            self.note_unwritten();
            aof.append_in(db, request.raw());
        }
    }

    /// Before appending a command to the AOF with `appendfsync always`:
    /// unless earlier bytes are still owed, the command, which is not
    /// relayed yet, starts at the hub's offset, so no acknowledgement
    /// passes it until it is written. Bytes another flush wrote, such as a
    /// client's read or the retry timer, are owed no longer.
    fn note_unwritten(&self) {
        let Some(aof) = self.aof_always() else {
            return;
        };
        if self.unwritten_from.get().is_none() || aof.is_written(aof.appended()) {
            self.unwritten_from.set(Some(self.hub.offset()));
        }
    }

    /// The AOF, if it is fsynced always: the only policy under which
    /// acknowledgements wait for it.
    fn aof_always(&self) -> Option<Rc<AofWriter>> {
        self.aof().filter(|aof| aof.fsync() == AppendFsync::Always)
    }

    /// Write the batch's commands to the AOF, fsynced as `appendfsync`
    /// says. A failed write is logged by the writer and stays buffered,
    /// retried by the next batch, the next acknowledgement and the
    /// server's retry timer, so the link carries on.
    ///
    /// With `appendfsync always`, Redis exits on a failed write, since
    /// replies that saw the data may already be queued. Here the data
    /// stays in memory, but nothing claims it is on disk: acknowledgements
    /// stop before the unwritten commands (see `ack`), and replies to this
    /// server's clients' `readonly` commands wait for the bytes and are
    /// `MISCONF` while they cannot be written (see `Server::process`).
    /// With the other policies, a failed write holds nothing up. As in
    /// Redis, the leader's next write, if the AOF still cannot be written,
    /// ends the server, unless `replica-ignore-disk-write-errors` is set
    /// (see `check_disk`).
    fn flush_aof(&self) {
        if let Some(aof) = self.aof() {
            // Only with `always` can it fail; with the other policies
            // nothing waits on the AOF, so `unwritten_from` stays unset.
            if aof.flush().is_ok() {
                self.unwritten_from.set(None);
            }
        }
    }

    /// Serve the `BLPOP`s of a writable replica's clients blocked on lists
    /// the leader's last command, or block, pushed to, as Redis' replica
    /// serves its blocked clients after each command of its master
    /// (`handleClientsBlockedOnKeys`). Each pop is logged to the AOF after
    /// the leader's command, and goes to no replica of this one, as in
    /// Redis: the leader keeps the element, and the replica's dataset
    /// parts from it, as a write by the replica's own client does. The
    /// served client's reply waits for its pop to be written. Once
    /// `replica-read-only` is set again, each such `BLPOP` fails with
    /// `READONLY` instead, and the element stays, as Redis refuses the
    /// write when it runs the woken command again.
    fn serve_blocked_lists(&self) {
        if self.config.live.replica_read_only() {
            self.dbs.refuse_blocked_lists();
        } else {
            self.dbs.serve_blocked_lists();
        }
        // Also what clears the databases' listing once their ready keys
        // are dealt with.
        server::propagate_pending(&self.config);
    }

    /// Let the blocked `XREAD`s that the leader's last command, or block,
    /// woke run their reads before the next command applies, as Redis
    /// serves blocked clients after each of the leader's commands
    /// (`handleClientsBlockedOnKeys`). Each woken reader is already
    /// queued, so it runs before this task resumes. The keyspace the
    /// readers see is the one the command left, after the pops for the
    /// `BLPOP`s it served, as Redis serves lists before streams. The AOF
    /// is written first, as a reader's reply does not wait for the
    /// follower's writes, and Redis writes the AOF before it sends
    /// replies.
    async fn serve_woken_readers(&self, woke: bool) {
        if woke {
            self.flush_aof();
            tokio::task::yield_now().await;
        }
    }
}

/// Start `aof` again from `snapshot` (see [`AofWriter::begin_restart`]),
/// and end the restart on a task of its own once the snapshot is written
/// off the command thread, so it ends even if the caller is dropped. Once
/// it succeeds, `role` notes that the AOF holds the dataset again.
///
/// # Errors
/// Returns an error if the restart cannot begin.
pub(super) fn spawn_aof_restart(
    aof: Rc<AofWriter>,
    snapshot: Snapshot,
    role: Rc<Role>,
) -> Result<PendingRestart> {
    let restart = aof
        .begin_restart(snapshot)
        .context("Cannot start the AOF from the leader's snapshot")?;
    let finished = tokio::task::spawn_local(async move {
        let written = match tokio::task::spawn_blocking(move || restart.run()).await {
            Ok(written) => written,
            Err(e) => Err(e.into()),
        };
        aof.finish_restart(&written);
        if written.is_ok() {
            role.set_aof_stale(false);
        }
        written.map(drop)
    });
    Ok(Box::pin(async move { finished.await? }))
}

/// PING the leader until it answers PONG. An error reply, such as
/// `MISCONF` while its AOF cannot be written, is retried a second later,
/// for as long as it lasts, as a Redis replica retries its handshake.
async fn ping_leader(leader: &mut Connection) -> Result<()> {
    loop {
        send(leader, &["PING"]).await?;
        let reply = leader.read_line().await?;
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

/// Send `leader` a newline unless one went this second, as Redis'
/// `replicationSendNewlineToMaster` does while a replica loads a
/// snapshot, so the leader, which counts any byte as a sign of life, does
/// not time the replica out. Neither end counts it in the replication
/// offset, and the replica counts it in none of `INFO stats`' bytes, as
/// Redis writes it past its clients.
fn send_newline(leader: &mut Connection) {
    let now = slowlog::unix_time();
    if NEWLINE_SENT.replace(now) != now {
        leader.try_send_newline();
    }
}

/// Send a command and wait for the expected simple-string reply.
async fn command(leader: &mut Connection, parts: &[&str], expected: &str) -> Result<()> {
    send(leader, parts).await?;
    let reply = leader.read_line().await?;
    if reply.strip_prefix('+') != Some(expected) {
        bail!("Unexpected reply to {}: {reply}", parts[0]);
    }
    Ok(())
}

/// Send `parts` as a RESP array of bulk strings, and return the bytes it took.
async fn send(leader: &mut Connection, parts: &[&str]) -> Result<usize> {
    let value = Value::Array(parts.iter().map(|p| Value::Bulk((*p).into())).collect());
    let mut reply = Reply::default();
    reply.push_value(&value, Proto::Resp2);
    leader.write_value(&value).await?;
    Ok(reply.len())
}

/// Send `REPLCONF ACK <offset>`, followed by `FACK <fsynced>` if given,
/// as Redis' `replicationSendAck`, and return the bytes it took.
async fn send_ack(leader: &mut Connection, offset: usize, fsynced: Option<usize>) -> Result<usize> {
    let offset = offset.to_string();
    match fsynced {
        Some(fsynced) => {
            let fsynced = fsynced.to_string();
            send(leader, &["REPLCONF", "ACK", &offset, "FACK", &fsynced]).await
        }
        None => send(leader, &["REPLCONF", "ACK", &offset]).await,
    }
}

/// The leader answered `PSYNC` with an error, as one whose AOF is failing
/// under `always` does until a retry writes it. Not a fault of the link:
/// the follower connects again after the usual delay.
#[derive(Debug, thiserror::Error)]
#[error("The leader refused PSYNC: {0}")]
struct PsyncRefused(String);

/// Marks the link down when dropped: the link ends with the follower task
/// that runs it, even one cancelled mid-sync, so the server stops reporting
/// it up and serving `PSYNC` from it.
struct LinkDownOnDrop(Rc<LeaderLink>);

impl Drop for LinkDownOnDrop {
    fn drop(&mut self) {
        self.0.went_down();
        self.0.close_client();
    }
}

impl StoreCommands for Follower {
    fn dbs(&self) -> &Databases {
        &self.dbs
    }

    fn flushed_all(&self) {
        self.persistence.flushed_all(&self.config);
    }

    /// The database the leader's stream is in.
    fn db_index(&self) -> usize {
        self.hub.stream_db()
    }

    fn select(&self, db: usize) {
        self.hub.set_stream_db(db);
    }
}

/// The name a TLS handshake with the leader at `host` gives: its address,
/// or else its host name, which names it to the leader, as Redis' sets SNI
/// only for a host that is not an address. A host that is neither, such
/// as a scoped IPv6 address, gives the address connected to, `peer`, so
/// that TLS takes every host TCP does: the name is not checked.
fn leader_name(host: &str, peer: std::net::IpAddr) -> rustls::pki_types::ServerName<'static> {
    rustls::pki_types::ServerName::try_from(host.to_owned())
        .unwrap_or_else(|_| rustls::pki_types::ServerName::IpAddress(peer.into()))
}

#[cfg(test)]
mod tests {
    use anyhow::Context;

    use rustls::pki_types::ServerName;

    use super::PsyncRefused;

    /// A leader host TLS cannot name, as a scoped IPv6 address, is named
    /// by the address connected to, so the link still runs over TLS.
    #[test]
    fn a_leader_tls_cannot_name_is_named_by_its_address() {
        let peer = "fe80::1".parse().unwrap();
        assert_eq!(
            super::leader_name("fe80::1%eth0", peer),
            ServerName::IpAddress(peer.into())
        );
        assert_eq!(
            super::leader_name("localhost", peer),
            ServerName::try_from("localhost").unwrap()
        );
    }

    /// `run` tells a refused `PSYNC` from a lost link by downcasting, which
    /// must still work should the error gain context on its way up.
    #[test]
    fn a_refused_psync_is_found_through_context() {
        let e = Err::<(), _>(PsyncRefused("MISCONF".to_owned()))
            .context("syncing")
            .unwrap_err();
        assert_eq!(e.downcast_ref::<PsyncRefused>().unwrap().0, "MISCONF");
    }
}
