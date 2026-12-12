use std::{
    borrow::Cow,
    cell::Cell,
    collections::HashSet,
    fmt::Write as _,
    future::{poll_fn, Future},
    rc::Rc,
    str::FromStr,
    sync::{atomic::Ordering, Arc},
    task::Poll,
};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use resp::Value;
use sha2::{Digest, Sha256};
use tokio::{
    net::TcpListener,
    time::{timeout, Duration},
};

use crate::commands::{
    CommandSpec, ConnectionCommand, Family, GeoCommand, KeyspaceCommand, ListCommand,
    PubSubCommand, ServerCommand, SortedSetCommand, StreamCommand, TransactionsCommand,
};
use crate::config::Config;
use crate::data::{
    idmp, parse_range_count, string2ll, until_nul, AddTrimArgs, BlockedClient, Databases, IdmpArg,
    ListEffect, Store, StreamEntryId, StreamReady, StreamValue, Trimmed, XAdded, XReadLimits,
    ZAddCompare, ZAddOnly, ZAddRules,
};
use crate::fpconv::{d2string, fixed4};
use crate::geo::{encode, is_valid_coordinate};
use crate::types::{quotable, Command, QuotedArgs, RedisError, XReadBlockType};

use super::aof::{AofWriter, AppendFsync};
use super::args::{
    arg_str, check_arity, integer_arg, is_option, name_arity_error, parse_score, Args,
};
use super::block::Block;
use super::clients::{flag, Blocked, Client, Peer, Unblock};
use super::command::handle_command;
use super::connection::{ClientState, Connection};
use super::dump::{handle_dump, handle_restore, Propagate};
use super::expire::{expire, pexpireat_frame, ttl, ExpireOutcome};
use super::failover::failover_command;
use super::io_threads::{clock, ClientConn, IoThreads};
use super::latency::Latency;
use super::lolwut::lolwut;
use super::memory;
use super::migrate::handle_migrate;
use super::pubsub::{Event, Monitor, Output, Subscriber};
use super::replication::{ReplicaFeed, ReplicationHub, SharedSnapshot};
use super::reply::Reply;
use super::request::Request;
use super::resp::{
    encode_bulk_bytes, encode_header, encode_into, encoded_len, header_len, ParseError,
};
use super::rewrite;
use super::role;
use super::settings;
use super::slowlog::Logged;
use super::sort::handle_sort;

mod connection_commands;
mod debug;
mod hotkeys;
mod server_commands;

use connection_commands::{allowed_when_subscribed, full_name, no_reply, ReplyMode};

mod monitor;

pub(super) use monitor::feed as feed_monitors;

mod strings;

/// How often a replica waiting for its snapshot is sent a newline, as
/// Redis' replication cron does while it prepares one. More often under a
/// replication timeout short enough to need it.
const SNAPSHOT_KEEPALIVE: Duration = Duration::from_secs(1);

enum ClientMode {
    Normal,
    Transaction {
        queued_commands: Vec<Request>,
        /// Bytes of the queued commands' arguments, which count against
        /// the query buffer limit, as Redis' `multi-mem`.
        queued_bytes: usize,
        /// A command was rejected while queuing, so `EXEC` must abort.
        aborted: bool,
    },
    Subscribed {
        subscriber: Subscriber,
    },
}

/// A command's reply, encoded into the batch's `Reply` after the command
/// (and its AOF/replication writes) succeed.
enum Response {
    Value(Value),
    /// A stored value as a bulk string, sent by reference when large.
    Bulk(Arc<[u8]>),
    /// A pre-encoded reply, e.g. `+OK\r\n`.
    Static(&'static [u8]),
    /// Several top-level replies, e.g. one per channel for SUBSCRIBE.
    Many(Vec<Value>),
    /// Encoded messages a subscriber had waiting, then the reply that
    /// ended some of its subscriptions.
    Messages(Vec<u8>, Box<Response>),
    /// One array of replies, for EXEC.
    Array(Vec<Response>),
    /// The replies of an `EXEC` that began while `CLIENT REPLY` dropped
    /// replies, without the array header Redis dropped then.
    Unframed(Vec<Response>),
    /// The reply of a command inside EXEC that appended to the AOF.
    Logged(Box<Response>),
    /// The reply of a `SUBSCRIBE` or `UNSUBSCRIBE` inside EXEC, which
    /// Redis sends as a push even while `CLIENT REPLY` drops replies.
    Pushed(Box<Response>),
    /// A reply, then encoded messages: those a subscriber got while an
    /// `EXEC` ran, which Redis sends after its reply.
    Then(Box<Response>, Vec<u8>),
    /// No reply: the connection becomes a replication stream (PSYNC).
    Replicate(Psync),
}

/// A command as it runs: what its family's handler gets.
struct Call<'a> {
    command: Command,
    request: &'a Request,
    /// The request's arguments, after the command's name.
    args: &'a [Bytes],
    /// What to send to replicas and the AOF once it succeeds: for a write,
    /// the request as received, unless the handler changes it; for any
    /// other command, nothing.
    propagate: Option<Cow<'a, [u8]>>,
}

/// The longest `REPLCONF ip-address` taken: Redis' `NET_HOST_STR_LEN`.
const REPLICA_IP_MAX: usize = 256;

/// Redis' reply to PSYNC on a replica whose link to its leader is down.
const NOMASTERLINK: &str = "NOMASTERLINK Can't SYNC while not connected with my master";

/// Redis' reply to PSYNC while a `FAILOVER` runs.
const FAILING_OVER: &str = "NOMASTERLINK Can't SYNC while failing over";

/// What a replica asked for with `PSYNC <replid> <offset>`.
struct Psync {
    replid: String,
    /// The first byte of the stream it does not have, or -1.
    offset: i64,
    /// Asked with `SYNC`, the protocol before `PSYNC`: a full resync,
    /// without the `FULLRESYNC` line, to a replica that never acknowledges.
    legacy: bool,
    /// Asked by a leader failing over, which this server took over from.
    /// Once promoted, it must not refuse.
    failover: bool,
}

impl From<Value> for Response {
    fn from(value: Value) -> Self {
        Response::Value(value)
    }
}

impl Response {
    /// Whether this is an `EXEC` reply, an array with or without its
    /// header, perhaps with messages after it.
    fn is_array(&self) -> bool {
        match self {
            Response::Array(_) | Response::Unframed(_) => true,
            Response::Then(reply, _) => reply.is_array(),
            _ => false,
        }
    }

    /// The length of the reply encoded, which counts toward a
    /// subscriber's output limit.
    fn encoded_len(&self) -> usize {
        match self {
            Response::Value(value) => encoded_len(value),
            Response::Bulk(value) => header_len(value.len()) + value.len() + 2,
            Response::Static(bytes) => bytes.len(),
            Response::Many(values) => values.iter().map(encoded_len).sum(),
            Response::Messages(messages, reply) | Response::Then(reply, messages) => {
                messages.len() + reply.encoded_len()
            }
            Response::Array(replies) => {
                header_len(replies.len()) + replies.iter().map(Response::encoded_len).sum::<usize>()
            }
            Response::Unframed(replies) => replies.iter().map(Response::encoded_len).sum(),
            Response::Logged(reply) | Response::Pushed(reply) => reply.encoded_len(),
            Response::Replicate(_) => 0,
        }
    }

    /// Encode the reply. With `aof_error`, the AOF bytes of the commands
    /// in EXEC that appended to it could not be made durable, so their
    /// replies, marked [`Response::Logged`], get the error.
    fn encode(self, out: &mut Reply, aof_error: Option<&Value>) {
        match self {
            Response::Logged(reply) => match aof_error {
                Some(error) => out.push_value(error),
                None => reply.encode(out, None),
            },
            Response::Value(value) => out.push_value(&value),
            Response::Bulk(value) => out.push_bulk_shared(value),
            Response::Static(bytes) => out.extend_from_slice(bytes),
            Response::Many(values) => {
                for value in &values {
                    out.push_value(value);
                }
            }
            Response::Messages(messages, reply) => {
                out.extend_from_slice(&messages);
                reply.encode(out, aof_error);
            }
            Response::Array(replies) => {
                out.push_array_header(replies.len());
                for reply in replies {
                    reply.encode(out, aof_error);
                }
            }
            Response::Unframed(replies) => {
                for reply in replies {
                    reply.encode(out, aof_error);
                }
            }
            Response::Pushed(reply) => reply.encode(out, aof_error),
            Response::Then(reply, messages) => {
                reply.encode(out, aof_error);
                out.extend_from_slice(&messages);
            }
            Response::Replicate(_) => unreachable!("PSYNC is handled before encoding"),
        }
    }
}

#[allow(clippy::struct_excessive_bools)] // Independent flags of one connection.
pub struct Server {
    config: Config,
    conn: ClientConn,
    mode: ClientMode,
    authenticated: bool,
    /// The keys this client watches, each with its database, once each.
    watched_keys: HashSet<(usize, String)>,
    dirty: Rc<Cell<bool>>,
    response_buf: Reply,
    /// Replies held until the AOF is flushed, each with the AOF mark its
    /// command must see written, if it appended. They are encoded once the
    /// bytes are written.
    held: Vec<(Response, Option<u64>)>,
    /// What this client has sent to replicas and the AOF.
    log: Log,
    /// `EXEC` is running the queued commands, so none may block.
    in_exec: bool,
    /// Messages an `UNSUBSCRIBE` inside `EXEC` took, sent after its reply.
    exec_messages: Vec<u8>,
    /// The bytes of the replies the `EXEC`s of this batch have gathered,
    /// and of the messages taken into them, which Redis would have in the
    /// output buffer already: until they are handed to the connection.
    exec_reply_bytes: usize,
    /// The commands the current request ran, for `tot-cmds`: as Redis
    /// counts in `call`, not one refused before it runs, nor one queued
    /// in `MULTI`. While an `EXEC` runs, its own count is set aside and
    /// each command in it is added to the client as it ends.
    ran: usize,
    /// When the running command passed the checks made before it runs,
    /// so its time counts from then, as Redis times only `c->cmd->proc`.
    accepted: Rc<Cell<Option<std::time::Instant>>>,
    /// The connection is to close without another reply: the client closed
    /// it while a command waited, or it queued more than the query buffer
    /// limit in `MULTI`.
    hung_up: bool,
    /// This client in the registry `CLIENT LIST` shows.
    client: Rc<Client>,
    /// What `CLIENT REPLY` set.
    reply_mode: ReplyMode,
    /// Why the pause check found the running command not writable.
    refused: Option<anyhow::Error>,
    /// The replica this connection feeds, once it is one, for `CLIENT
    /// KILL` to drop.
    replica_id: Option<usize>,
    /// Set while the client is in `MONITOR` mode.
    monitor: Option<Monitor>,
    /// The address `REPLCONF ip-address` gave, and the port `REPLCONF
    /// listening-port` gave, 0 until it does: how `FAILOVER TO` names the
    /// replica this connection becomes.
    replica_addr: (Option<String>, u16),
    /// The running command passed the checks that would refuse it, as
    /// Redis' `processCommand` does before `call`: `HOTKEYS` counts it.
    dispatched: bool,
}

/// The output waiting for a client, as a subscriber or as a monitor: one
/// that is both has one, which both share.
fn queued_output<'a>(mode: &'a ClientMode, monitor: Option<&'a Monitor>) -> Option<&'a Output> {
    match mode {
        ClientMode::Subscribed { subscriber } => Some(subscriber),
        _ => monitor.map(|monitor| &**monitor),
    }
}

/// Aborts a task once dropped, so it ends with the scope that started it.
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Accept connections until the listener fails, or a `SHUTDOWN` succeeds,
/// running every command on this thread. With `io_threads` above 1,
/// sockets are read and written by `io_threads - 1` extra threads, as in
/// Redis. Must run inside a
/// [`tokio::task::LocalSet`], on the runtime from [`command_runtime`](super::command_runtime).
///
/// # Errors
/// Returns an error if the I/O threads cannot start or accepting fails.
pub async fn serve(listener: TcpListener, config: Config, io_threads: usize) -> Result<()> {
    let threads = if io_threads > 1 {
        Some(IoThreads::start(io_threads - 1)?)
    } else {
        None
    };
    // The AOF reaches the offsets of the stream, for `WAITAOF` and `FACK`.
    // Set before any task runs, so no write goes untracked.
    if let Some(aof) = &config.aof {
        let hub = Rc::clone(&config.replication);
        aof.track_offset(move || hub.offset());
    }
    // As Redis' serverCron: buffered AOF bytes land once the file can be
    // written again, even if no command comes to retry them. Stopped when
    // this returns or is dropped, so it writes nothing for a server gone.
    // So does a promoted replica's AOF restart that failed.
    let _aof_retry = config.aof.clone().map(|aof| {
        let config = config.clone();
        AbortOnDrop(
            tokio::task::spawn_local(async move {
                let mut ticks = tokio::time::interval(Duration::from_secs(1));
                loop {
                    ticks.tick().await;
                    let _ = aof.check();
                    role::restart_stale_aof(&config);
                }
            })
            .abort_handle(),
        )
    });
    // As Redis' serverCron at its default `hz`: AOF rewrites that were
    // scheduled, or that the AOF's growth calls for, start.
    let _aof_rewrite = AbortOnDrop(rewrite::spawn_cron(config.clone()));
    // As Redis' serverCron, on leaders and replicas alike: expired IDMP
    // IIDs go even from streams no one writes.
    let dbs = Rc::clone(&config.dbs);
    let _idmp_expiry = AbortOnDrop(
        tokio::task::spawn_local(async move {
            let mut ticks = tokio::time::interval(Duration::from_secs(1));
            loop {
                ticks.tick().await;
                dbs.expire_idmp(idmp::now_ms());
            }
        })
        .abort_handle(),
    );
    // As Redis' serverCron at its default `hz`: the clock keys are stamped
    // with when looked up, for `OBJECT IDLETIME`, which the databases
    // share, and a scheduled `BGSAVE` starts once it can.
    let cron = config.clone();
    let _cron = AbortOnDrop(
        tokio::task::spawn_local(async move {
            let mut ticks = tokio::time::interval(Duration::from_millis(100));
            loop {
                ticks.tick().await;
                cron.dbs.db(0).update_lru_clock();
                let persistence = Rc::clone(&cron.persistence);
                persistence.start_scheduled(&cron);
            }
        })
        .abort_handle(),
    );
    // `MEMORY STATS` reports what was allocated once set up.
    memory::note_startup();
    // A replica passes on its leader's pings rather than sending its own,
    // so its replicas count the same offsets: the task pings only while
    // the server is a leader. It checks its replicas' output limits
    // either way.
    let hub = Rc::clone(&config.replication);
    let _ping_replicas = AbortOnDrop(
        tokio::task::spawn_local(async move { hub.ping_replicas().await }).abort_handle(),
    );
    let shutdown = Rc::clone(&config.shutdown);
    loop {
        let (stream, addr) = tokio::select! {
            accepted = listener.accept() => accepted?,
            // A `SHUTDOWN` succeeded: the server is done.
            () = shutdown.exited() => return Ok(()),
        };
        println!("Accepted new connection from {addr}");
        let peer = Peer {
            addr: addr.to_string(),
            laddr: stream
                .local_addr()
                .map_or_else(|_| String::new(), |a| a.to_string()),
            fd: std::os::fd::AsRawFd::as_raw_fd(&stream),
        };
        // Like Redis: a reply must not wait for the ACK of the previous one.
        if let Err(e) = stream.set_nodelay(true) {
            eprintln!("Cannot set TCP_NODELAY for {addr}: {e:?}");
        }
        // As Redis' `clientSetDefaultAuth`: a client starts authenticated
        // if the default user needs no password. Set before the socket is
        // read, which an I/O thread may start at once.
        let authenticated = config
            .acl_users
            .borrow()
            .get("default")
            .is_some_and(|user| user.flags.contains("nopass"));
        let state = Arc::new(ClientState::new(authenticated));
        let conn = match &threads {
            Some(threads) => match threads.assign(stream, config.input_limits, state) {
                Ok(conn) => conn,
                Err(e) => {
                    eprintln!("Dropping connection from {addr}: {e:?}");
                    continue;
                }
            },
            None => ClientConn::Direct(Box::new(Connection::with_limits(
                stream,
                config.input_limits,
                state,
            ))),
        };
        let config = config.clone();
        tokio::task::spawn_local(async move {
            if let Err(e) = Server::new(config, conn, peer).handle_conn().await {
                eprintln!("Error handling connection: {e:?}");
            }
        });
    }
}

impl Server {
    /// A server for one client connection, added to the registry
    /// `CLIENT LIST` shows until it drops.
    #[must_use]
    pub fn new(config: Config, conn: ClientConn, peer: Peer) -> Self {
        let authenticated = conn.state().authenticated();
        let client = config
            .clients
            .register(peer, conn.io_thread(), conn.unwritten_check());
        client.set_abort_output(conn.abort_handle());
        Server {
            config,
            conn,
            mode: ClientMode::Normal,
            authenticated,
            watched_keys: HashSet::new(),
            dirty: Rc::clone(&client.dirty),
            response_buf: Reply::default(),
            held: Vec::new(),
            log: Log::default(),
            in_exec: false,
            exec_messages: Vec::new(),
            exec_reply_bytes: 0,
            ran: 0,
            accepted: Rc::default(),
            hung_up: false,
            client,
            reply_mode: ReplyMode::default(),
            refused: None,
            replica_id: None,
            monitor: None,
            replica_addr: (None, 0),
            dispatched: false,
        }
    }

    /// Log a read failure; for malformed RESP, tell the client before the
    /// connection is closed, as Redis does.
    async fn report_read_error(&mut self, e: &anyhow::Error) {
        eprintln!("Error reading from stream: {e}");
        if let Some(parse_error) = e.downcast_ref::<ParseError>() {
            let reply = Value::Error(format!("ERR {parse_error}"));
            if let Some(output) = queued_output(&self.mode, self.monitor.as_ref()) {
                // Its limit still closes a subscriber that does not read.
                tokio::select! {
                    _ = self.conn.write_value(&reply) => {}
                    () = output.closed() => self.conn.abort(),
                }
            } else {
                let _ = self.conn.write_value(&reply).await;
            }
        }
    }

    fn clear_watches(&mut self) {
        // Taken, not drained, so a set grown large frees its storage: `EXEC`
        // walks the whole of it.
        for (db, key) in std::mem::take(&mut self.watched_keys) {
            self.config.dbs.db(db).remove_watcher(&key, &self.dirty);
        }
        self.dirty.set(false);
    }

    /// Serve the client until it closes, is killed by `CLIENT KILL`, or the
    /// server shuts down.
    ///
    /// # Errors
    /// Returns an error if the TCP connection fails.
    pub async fn handle_conn(&mut self) -> Result<()> {
        let client = Rc::clone(&self.client);
        let shutdown = Rc::clone(&self.config.shutdown);
        let result = tokio::select! {
            // A kill seen first wins: the client runs nothing more.
            biased;
            () = client.killed() => Ok(()),
            // Closed, as the process exit closes it, even for a caller that
            // keeps running the tasks after `serve` returns.
            () = shutdown.exited() => Ok(()),
            result = self.serve_requests() => result,
        };
        // A replica's connection that the shutdown closed never got to
        // unregister it, for a caller that keeps the server's state.
        if shutdown.exiting() {
            if let Some(id) = self.replica_id.take() {
                self.config.replication.unregister(id);
            }
        }
        if client.is_killed() {
            self.drop_killed().await;
        }
        result
    }

    /// Close a client `CLIENT KILL` named, as Redis frees it: what it was
    /// waiting for is dropped, without a reply, and what is queued for its
    /// socket is not sent. A wait it was in is dropped first, so an element
    /// its `BLPOP` put back is propagated as when a client hangs up.
    async fn drop_killed(&mut self) {
        eprintln!("Client {} killed", self.client.id);
        self.hung_up = true;
        self.stop_monitoring();
        if let Some(id) = self.replica_id.take() {
            self.config.replication.unregister(id);
        }
        // Nothing queued for its socket is sent, even while what it
        // held is settled.
        self.conn.abort();
        self.settle_hang_up().await;
    }

    /// Note the request as the client's running command, for `CLIENT LIST`,
    /// with `unrun` bytes of the batch left in its query buffer.
    fn start_request(&self, known: Option<Command>, request: &Request, unrun: usize) {
        let argv_mem = request.name().len() + request.args().iter().map(Bytes::len).sum::<usize>();
        self.client
            .start_command(full_name(known, request.args()), argv_mem, unrun);
    }

    /// As in Redis, a client that is gone, or is dropped for its query
    /// buffer, gets no replies, and the requests it sent after are not
    /// run. Replies before a blocking command are sent before it runs.
    async fn settle_hang_up(&mut self) {
        self.propagate_returns().await;
        if let Some(aof) = &self.config.aof {
            // An element it put back, already visible to other clients,
            // must not wait for a later write to be logged. Nobody is left
            // to hear of a failure.
            let _ = aof.flush_to(std::mem::take(&mut self.log.aof_owed));
        }
    }

    /// Waits until `request` may run: first sends what is owed, if it may
    /// wait, held to the output limit as at the end of a batch, with
    /// `subscribed_before` as there, then waits out a pause. Returns `false` if the client hung up
    /// meanwhile, once that is settled, or once a `SHUTDOWN` succeeded, as
    /// Redis exits and runs nothing more.
    async fn wait_to_run(
        &mut self,
        known: Option<Command>,
        request: &Request,
        out: &mut Reply,
        subscribed_before: bool,
    ) -> Result<bool> {
        let paused = self.paused(known, request);
        if (!self.held.is_empty() || self.log.aof_owed > 0)
            && (paused.is_some() || known.is_some_and(Command::may_block))
        {
            // Earlier pipelined replies must not wait for this one,
            // nor earlier writes for the AOF, even with their
            // replies dropped by `CLIENT REPLY`.
            self.release_replies(out);
            // As at the end of a batch: a subscriber's replies are handed
            // over without waiting for the socket, and held to its limit,
            // which Redis checks with them still unwritten. Waiting for a
            // client that does not read would hold it to no limit.
            if !self.ready_to_hand_over(true)? {
                return Ok(false);
            }
            self.client.replied(out.len());
            self.conn.write_reply(out).await?;
            if !self.replies_handed_over(subscribed_before)? {
                return Ok(false);
            }
        }
        // A pause may have started while those were written.
        let paused = self.paused(known, request);
        if let Some(may_replicate) = paused {
            if !self.wait_for_pause(may_replicate).await {
                self.settle_hang_up().await;
                return Ok(false);
            }
        }
        Ok(!self.config.shutdown.exiting())
    }

    async fn serve_requests(&mut self) -> Result<()> {
        let mut requests = Vec::new();
        loop {
            let read = if let Some(output) = queued_output(&self.mode, self.monitor.as_ref()) {
                // Also forward messages from subscribed channels, and
                // the commands a monitor sees.
                tokio::select! {
                    event = output.next() => {
                        // Handed over without waiting, so requests are
                        // still read while the socket takes them.
                        if !self.forward_messages(&event)? {
                            return Ok(());
                        }
                        continue;
                    }
                    read = self.conn.read_requests(&mut requests) => read,
                }
            } else {
                self.conn.read_requests(&mut requests).await
            };
            let consumed = match read {
                Ok(consumed) => consumed,
                Err(e) => {
                    self.report_read_error(&e).await;
                    break;
                }
            };
            self.client.batch_read(requests.len(), consumed);
            self.config.slowlog.checkpoint();
            // Messages published before these requests were read go first,
            // as Redis has already added them to the client's output.
            if !self.forward_messages(&Event::Ready)? {
                return Ok(());
            }

            if requests.len() > 1 {
                self.store()
                    .prefetch_strings(requests.iter().filter_map(get_key));
            }
            // A client that subscribes in this batch had its earlier
            // replies added before it was a subscriber.
            let subscribed_before = matches!(self.mode, ClientMode::Subscribed { .. });
            let mut out = std::mem::take(&mut self.response_buf);
            let mut unrun: usize = requests.iter().map(|r| r.raw().len()).sum();
            for request in &requests {
                let command = extract_command(request);
                let known = command.as_ref().ok().copied();
                self.start_request(known, request, unrun);
                unrun -= request.raw().len();
                if !self
                    .wait_to_run(known, request, &mut out, subscribed_before)
                    .await?
                {
                    return Ok(());
                }
                self.log.logged = false;
                let response = self.execute(command, request).await;
                self.after_command(known);
                if self.hung_up {
                    self.settle_hang_up().await;
                    return Ok(());
                }
                match response {
                    Response::Replicate(psync) => {
                        // Earlier replies must reach the replica before the RDB transfer.
                        self.release_replies(&mut out);
                        // Waiting for the socket, behind what an earlier
                        // subscriber owes, as the sync writes past the
                        // connection's buffer: a client that left
                        // subscribed mode may still be marked so.
                        self.conn.state().set_subscribed(false);
                        self.conn.write_reply(&mut out).await?;
                        // A client that hung up may not have sent the
                        // elements it put back yet (see `propagate_returns`):
                        // they go out before this replica's feed starts, or
                        // before a snapshot holds them, so it gets each once.
                        // That is done before the checks below, so nothing is
                        // appended between them and the sync, and so also
                        // when they refuse the `PSYNC`.
                        self.log.propagate(&self.config, None);
                        if let Some(aof) = &self.config.aof {
                            // Visible to other clients, they must not wait
                            // for a later write. A failure is seen below.
                            let _ = aof.flush_to(std::mem::take(&mut self.log.aof_owed));
                        }
                        if let Some(error) = self.sync_refusal(&psync) {
                            self.hold(known, Value::Error(error).into());
                            continue;
                        }
                        self.client.set_flag(flag::REPLICA, true);
                        return self.start_replication(&psync).await;
                    }
                    response => self.hold(known, response),
                }
                if self.client.has(flag::CLOSE_AFTER_REPLY) {
                    // As Redis' `CLIENT_CLOSE_AFTER_REPLY`: the requests
                    // after are not run, and a monitor is sent nothing
                    // more.
                    break;
                }
                // `hold` has moved a `CLIENT REPLY SKIP` on.
                self.mute_monitor();
                self.hold_monitored();
            }
            self.client.end_batch();
            self.release_replies(&mut out);
            // Before the batch ends, so the next is parsed with the
            // limits for a client that has authenticated, or not, and its
            // output waits for the socket if it is subscribed.
            self.conn.state().set_authenticated(self.authenticated);
            if !self.ready_to_hand_over(false)? {
                return Ok(());
            }
            self.client.replied(out.len());
            // Handed over without waiting for a subscriber.
            self.conn.finish_batch(&mut out, &mut requests).await?;
            if self.client.has(flag::CLOSE_AFTER_REPLY) {
                // Dropping the connection sends what is queued, then closes it.
                return Ok(());
            }
            if !self.replies_handed_over(subscribed_before)? {
                return Ok(());
            }
            self.response_buf = out;
        }
        Ok(())
    }

    /// Before replies are handed to the connection: a subscriber's are
    /// then not waited for. Return whether the connection stays open, as
    /// it does not once closed for its output limit while the batch ran,
    /// as a subscriber in `EXEC` can be: freed, as Redis frees it, without
    /// the replies. `mid_batch` keeps the connection not waiting for a
    /// client that left subscribed mode in this batch until it ends, so
    /// what it owes is still written while it waits.
    fn ready_to_hand_over(&mut self, mid_batch: bool) -> Result<bool> {
        let subscribed = matches!(self.mode, ClientMode::Subscribed { .. });
        if subscribed || !mid_batch {
            self.conn.state().set_subscribed(subscribed);
        }
        if queued_output(&self.mode, self.monitor.as_ref()).is_some_and(Output::is_closed) {
            self.forward_messages(&Event::Closed)?;
            return Ok(false);
        }
        Ok(true)
    }

    /// The batch's replies, and the messages taken into them, have been
    /// handed to the connection: check the output limit. Return whether
    /// the connection stays open.
    fn replies_handed_over(&mut self, subscribed_before: bool) -> Result<bool> {
        self.exec_reply_bytes = 0;
        let Some(output) = queued_output(&self.mode, self.monitor.as_ref()) else {
            return Ok(true);
        };
        output.replies_written();
        // As Redis checks the limit once it adds replies to a subscriber,
        // and, for one that just subscribed, later.
        let closed = if subscribed_before {
            output.check()
        } else {
            output.check_later()
        };
        if closed {
            self.forward_messages(&Event::Closed)?;
            return Ok(false);
        }
        Ok(true)
    }

    /// Hand the messages waiting for this subscriber or monitor to the
    /// connection, which writes them without waiting, unless `event`
    /// closes it, as passing its output limit does. Return whether the
    /// connection stays open.
    fn forward_messages(&mut self, event: &Event) -> Result<bool> {
        let Some(output) = queued_output(&self.mode, self.monitor.as_ref()) else {
            return Ok(true);
        };
        if let Event::Ready = event {
            if !output.is_closed() {
                let messages = output.take();
                if !messages.is_empty() {
                    self.conn.write_now(&messages)?;
                }
                return Ok(true);
            }
        }
        eprintln!("Client closed for overcoming of output buffer limits");
        // As Redis frees the client, without writing what is queued.
        self.conn.abort();
        Ok(false)
    }

    /// Flush the AOF, then encode the held replies into `out`, so no reply
    /// reaches the client before its command's AOF bytes are written, as
    /// Redis writes `aof_buf` before the replies. One flush serves every
    /// command since the last, and a batch that appended nothing does no
    /// AOF I/O. With `appendfsync always`, a failed flush turns the reply
    /// of each command that appended into the error, unless what it
    /// appended was written before, by another flush or a retry.
    fn release_replies(&mut self, out: &mut Reply) {
        // Paid once: after an error reply, later batches do not retry it.
        let owed = std::mem::take(&mut self.log.aof_owed);
        let aof = self.config.aof.as_deref();
        let aof_error = aof.and_then(|aof| aof.flush_to(owed).err());
        let aof_error = aof_error.map(|e| Value::Error(e.to_string()));
        for (response, mark) in self.held.drain(..) {
            let unwritten = mark.is_some_and(|mark| aof.is_some_and(|aof| !aof.is_written(mark)));
            match &aof_error {
                // An `EXEC`, the only command that replies `Array` or
                // `Unframed`: only the replies in it that appended.
                Some(error) if unwritten && response.is_array() => {
                    response.encode(out, Some(error));
                }
                Some(error) if unwritten => out.push_value(error),
                _ => response.encode(out, None),
            }
        }
    }

    /// Run one command, turning a failure into an error reply.
    async fn execute(&mut self, command: Result<Command>, request: &Request) -> Response {
        let args = request.args();
        let known = command.as_ref().ok().copied();
        // The latency monitor's event, for a command that runs.
        let event = known
            .map(|command| running_spec(command, args))
            .filter(|spec| spec.is_implemented())
            .map(latency_event);
        let latency = Rc::clone(&self.config.latency);
        let accepted = Rc::clone(&self.accepted);
        // Whether it ran, as `tot-cmds` counts it.
        let ran_before = self.ran;
        let mut timing = None;
        let measure = self.begin_hotkeys(known, request);
        // Replies that what is propagated after them must not hold.
        let is_exec = matches!(command, Ok(Command::Exec));
        let pubsub = matches!(self.mode, ClientMode::Subscribed { .. })
            || matches!(command, Ok(Command::Subscribe | Command::Unsubscribe));
        let response = match command {
            Ok(command) => match check_arity(command, args)
                .and_then(|()| self.check_protected(command, args))
            {
                // The transaction's time holds for the commands in it.
                Ok(()) if self.in_exec => {
                    let (result, run) =
                        timed(self.process(command, request), &latency, &accepted, event).await;
                    timing = Some(run);
                    result.map_err(|e| name_arity_error(e, command, args))
                }
                Ok(()) => {
                    // Every database shares the command's time, so any
                    // one sets it, even for a command that selects another.
                    let dbs = Rc::clone(&self.config.dbs);
                    let (result, run) = at_command_time(
                        dbs.db(0),
                        command.may_block(),
                        timed(self.process(command, request), &latency, &accepted, event),
                    )
                    .await;
                    timing = Some(run);
                    result.map_err(|e| name_arity_error(e, command, args))
                }
                Err(e) => Err(self.refuse(command, request, e)),
            },
            Err(e) => Err(self.reject(None, e)),
        };
        let ran = self.ran > ran_before;
        // The command's own time, as Redis' `c->duration`, without serving
        // the clients it unblocked or propagating it below.
        let busy = timing.as_ref().map_or(Duration::ZERO, |timing| timing.busy);
        if let (true, Some(command), Some(timing)) = (ran, known, timing) {
            self.record_call(command, request, &timing);
        }
        // As in Redis, blocked clients are served once the command, or the
        // whole transaction, has run, with what their keys hold then.
        if !self.in_exec {
            self.config.dbs.serve_blocked_lists();
            let logged = self.log.logged;
            self.propagate(None);
            if is_exec {
                // An `EXEC` reply holds its commands' replies, each marked
                // on its own, and waits on the block if one is. What
                // follows the block, such as an element a `BLPOP` that
                // ended put back, must not turn them all into the error.
                self.log.logged = logged;
            } else if pubsub {
                // A subscribed client's reply carries the messages queued
                // for it, and nothing it runs there appends: another
                // client's put-back that it sent must not drop them.
                self.log.logged = false;
            }
        }
        let response = response.unwrap_or_else(|e| {
            eprintln!("Error processing command: {e}");
            Value::Error(e.to_string()).into()
        });
        if let Some(measure) = measure {
            self.end_hotkeys(&measure, request, &response, busy);
        }
        response
    }

    /// Refuse a known command before it runs, as Redis' `rejectCommand`
    /// does, and show a refused `EXEC` to the monitors, as its
    /// `execCommandAbort` does.
    fn refuse(
        &mut self,
        command: Command,
        request: &Request,
        error: anyhow::Error,
    ) -> anyhow::Error {
        if command == Command::Exec {
            self.feed_monitors(command, request);
        }
        self.reject(Some(command), error)
    }

    /// Note a command that ran in the latency monitor, its histogram and
    /// the slow log, as Redis' `call()` does once it returns, or, for a
    /// command that blocked, once it ends.
    /// Count the running command as run, and start its time.
    fn accept(&mut self) {
        self.ran += 1;
        self.accepted.set(Some(std::time::Instant::now()));
    }

    fn record_call(&self, command: Command, request: &Request, timing: &Timing) {
        let args = request.args();
        let spec = running_spec(command, args);
        if !spec.is_implemented() {
            return;
        }
        let latency = &self.config.latency;
        latency.add_sample_if_needed(latency_event(spec), timing.last);
        latency.record_call(spec.name, timing.busy);
        let slowlog = &self.config.slowlog;
        if spec.has_flag("skip_slowlog") || !slowlog.would_log(timing.busy) {
            return;
        }
        let words: Vec<&[u8]> = std::iter::once(request.name())
            .chain(args.iter().map(|arg| &arg[..]))
            .collect();
        slowlog.push(&Logged {
            words: &words,
            redacted: &monitor::redacted(command, args),
            peer: &self.client.peer().addr,
            client_name: self.client.name(),
            duration: timing.busy,
            measurable: !timing.blocked,
        });
    }

    /// Refuse a command that does not exist, or has the wrong number of
    /// arguments, as Redis' `rejectCommand` does: an open transaction is
    /// marked to fail at EXEC, and a malformed EXEC discards it.
    fn reject(&mut self, command: Option<Command>, error: anyhow::Error) -> anyhow::Error {
        if let ClientMode::Transaction { aborted, .. } = &mut self.mode {
            *aborted = true;
        }
        if command == Some(Command::Exec) {
            // As Redis' `discardTransaction`: a subscribed client stays so.
            if matches!(self.mode, ClientMode::Transaction { .. }) {
                self.mode = ClientMode::Normal;
                self.conn.set_queued(0);
            }
            self.clear_watches();
            let reason = error.to_string();
            let reason = reason.strip_prefix("ERR ").unwrap_or(&reason);
            return anyhow::anyhow!("EXECABORT Transaction discarded because of: {reason}");
        }
        error
    }

    /// # Errors
    /// Returns a `RedisError` for invalid commands, auth failures, or command-specific errors.
    async fn process(&mut self, command: Command, request: &Request) -> Result<Response> {
        let args = request.args();

        // `AUTH`, `HELLO`, `QUIT` and `RESET`, as Redis flags them.
        if !self.authenticated && !command.spec().has_flag("no_auth") {
            let error = anyhow::anyhow!("NOAUTH Authentication required.");
            return Err(self.refuse(command, request, error));
        }

        // `PSYNC`, `SAVE`, `SHUTDOWN` and `SYNC`, as Redis flags them: refused, which marks
        // the transaction to fail.
        if matches!(self.mode, ClientMode::Transaction { .. })
            && command.spec().has_flag("no_multi")
        {
            let error = anyhow::anyhow!("ERR Command not allowed inside a transaction");
            return Err(self.refuse(command, request, error));
        }

        // As Redis refuses a write for the disk or on a read-only replica
        // before it checks the client's mode, and an `EXEC` so for the
        // commands it queued.
        if let Err(error) = self.writable(command) {
            return Err(self.refuse(command, request, error));
        }

        // As Redis checks only what a client sends: a command `EXEC` runs
        // after a `SUBSCRIBE` in it still runs.
        if !self.in_exec
            && matches!(self.mode, ClientMode::Subscribed { .. })
            && !allowed_when_subscribed(command)
        {
            let name = full_name(Some(command), args).unwrap_or(command.spec().name);
            let error = RedisError::CommandWithoutSubscribe(name).into();
            return Err(self.refuse(command, request, error));
        }

        if self.refused_to_monitor(command, args) {
            let error = anyhow::anyhow!("ERR Replica can't interact with the keyspace");
            return Err(self.refuse(command, request, error));
        }

        // As in Redis, `QUIT` and `RESET` run at once inside `MULTI`.
        if matches!(self.mode, ClientMode::Transaction { .. })
            && !matches!(command, Command::Quit | Command::Reset)
        {
            // Monitors see the commands that run, not those queued.
            let runs = matches!(
                command,
                Command::Exec | Command::Discard | Command::Multi | Command::Watch
            );
            let response = self.process_transaction(command, request).await;
            if runs {
                self.feed_monitors(command, request);
            }
            return response;
        }

        // With `appendfsync always`, a read is refused while the AOF is
        // failing with frames it holds back, without retrying it: reads do
        // no AOF I/O while it fails.
        // A container command reads as its subcommand does: `OBJECT
        // ENCODING` is a read, `OBJECT HELP` is not.
        let spec = command.spec();
        let spec = args
            .first()
            .and_then(|name| spec.subcommand(name))
            .unwrap_or(spec);
        // Past every check Redis makes before a command runs, so counted:
        // the read refusal below is this server's own, and Redis counts
        // each command an `EXEC` runs.
        self.accept();
        let aof_read = self.aof_always().is_some() && spec.has_flag("readonly");
        if aof_read {
            if let Some(e) = self.aof_always().and_then(AofWriter::unwritten_error) {
                bail!(e);
            }
        }
        self.dispatched = true;

        // As Redis shows a command that blocks once, as it starts to.
        let blocks = command.may_block();
        if blocks {
            self.feed_monitors(command, request);
        }

        let mut call = Call {
            command,
            request,
            args,
            propagate: command
                .is_write()
                .then(|| Cow::Borrowed(&request.raw()[..])),
        };
        // Run the command, keeping its error until expired keys it dropped
        // are propagated: they must reach replicas even if it failed.
        let response = self.dispatch(&mut call).await;
        // Whether it failed or not, with the database it left selected.
        if !blocks {
            self.feed_monitors(command, request);
        }

        self.propagate(call.propagate.as_deref().filter(|_| response.is_ok()));
        // With `appendfsync always`, what writes appended, this client's
        // or another's, or on a replica the leader's, must be written before
        // a read's reply shows it, as Redis writes `aof_buf` before any
        // reply, and exits if it cannot. Here the reply is `MISCONF`
        // instead, while the bytes stay buffered and retried.
        if aof_read {
            self.await_logged_writes();
        }
        response
    }

    /// Run the command in its family's module, as Redis groups it. A
    /// new command is added there, and to the generated table; only a new
    /// Redis group adds an arm here.
    async fn dispatch(&mut self, call: &mut Call<'_>) -> Result<Response> {
        match call.command.family() {
            Family::Connection(command) => self.connection_command(command, call),
            Family::Geo(command) => self.geo_command(command, call),
            Family::Keyspace(command) => self.keyspace_command(command, call).await,
            Family::List(command) => self.list_command(command, call).await,
            Family::PubSub(command) => self.pub_sub_command(command, call),
            Family::Server(command) => self.server_command(command, call).await,
            Family::SortedSet(command) => self.sorted_set_command(command, call),
            Family::Stream(command) => self.stream_command(command, call).await,
            Family::String(command) => self.string_command(command, call),
            Family::Transactions(command) => self.transactions_command(command, call),
        }
    }

    /// Run a command of Redis' `connection` group.
    fn connection_command(
        &mut self,
        command: ConnectionCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            ConnectionCommand::Auth => self.handle_auth(args)?.into(),
            ConnectionCommand::Client => self.handle_client(args)?,
            ConnectionCommand::Echo => handle_echo(args)?.into(),
            ConnectionCommand::Hello => self.handle_hello(args)?.into(),
            ConnectionCommand::Ping => self.handle_ping(args)?.into(),
            ConnectionCommand::Quit => {
                // As Redis' `quitCommand`: the reply goes, then the
                // connection closes.
                self.close_after_reply();
                Response::Static(b"+OK\r\n")
            }
            ConnectionCommand::Reset => self.handle_reset(),
            ConnectionCommand::Select => {
                self.handle_select(args)?;
                Response::Static(b"+OK\r\n")
            }
        })
    }

    /// Run a command of Redis' `geo` group.
    fn geo_command(&mut self, command: GeoCommand, call: &mut Call<'_>) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            GeoCommand::GeoAdd => {
                let (reply, frame) = self.handle_geoadd(args, false)?;
                call.propagate = frame.map(Cow::Owned);
                reply.into()
            }
            GeoCommand::GeoDist => self.handle_geodist(args)?.into(),
            GeoCommand::GeoPos => self.handle_geopos(args)?.into(),
            GeoCommand::GeoSearch => self.handle_geosearch(args)?.into(),
        })
    }

    /// Run a command of Redis' `generic` group.
    // One arm per command: it grows with each command, not in complexity.
    #[allow(clippy::too_many_lines)]
    async fn keyspace_command(
        &mut self,
        command: KeyspaceCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            KeyspaceCommand::Copy => {
                let (reply, copied) = self.handle_copy(args)?;
                if !copied {
                    call.propagate = None;
                }
                reply.into()
            }
            KeyspaceCommand::Del | KeyspaceCommand::Unlink => {
                let reply = self.handle_del(args)?;
                // As in Redis, a write that changed nothing is not propagated.
                if matches!(reply, Value::Integer(0)) {
                    call.propagate = None;
                }
                reply.into()
            }
            KeyspaceCommand::Dump => handle_dump(self.store(), args)?.into(),
            KeyspaceCommand::Exists | KeyspaceCommand::Touch => self
                .handle_exists(args, command == KeyspaceCommand::Touch)?
                .into(),
            KeyspaceCommand::Expire
            | KeyspaceCommand::ExpireAt
            | KeyspaceCommand::PExpire
            | KeyspaceCommand::PExpireAt => {
                // As Redis' `checkAlreadyExpired`, only a leader
                // deletes a key whose time has passed.
                let delete_past = self.config.role.is_leader();
                match expire(self.store(), call.command, args, delete_past)? {
                    ExpireOutcome::Unchanged => {
                        call.propagate = None;
                        Value::Integer(0).into()
                    }
                    ExpireOutcome::Deleted => {
                        let key = args.bulk(0)?.to_owned();
                        call.propagate = Some(Cow::Owned(del_frame([&key])));
                        Value::Integer(1).into()
                    }
                    ExpireOutcome::Set(when) => {
                        // A relative time would restart when replayed.
                        if command != KeyspaceCommand::PExpireAt {
                            call.propagate = Some(Cow::Owned(pexpireat_frame(args, when)));
                        }
                        Value::Integer(1).into()
                    }
                }
            }
            KeyspaceCommand::ExpireTime => {
                Value::Integer(ttl(self.store(), args.bulk(0)?, false, true)).into()
            }
            KeyspaceCommand::Keys => self.handle_keys(args)?.into(),
            KeyspaceCommand::Migrate => {
                let migrated = handle_migrate(self.store(), args)?;
                // As Redis, the keys moved are propagated as deleted.
                call.propagate = (!migrated.deleted.is_empty())
                    .then(|| Cow::Owned(del_frame(&migrated.deleted)));
                migrated.reply.into()
            }
            KeyspaceCommand::Move => {
                let moved = self.handle_move(args)?;
                // As in Redis, a key not moved is not propagated.
                if !moved {
                    call.propagate = None;
                }
                Value::Integer(i64::from(moved)).into()
            }
            KeyspaceCommand::Object => self.handle_object(args)?.into(),
            KeyspaceCommand::Persist => {
                let removed = self.store().persist(args.bulk(0)?);
                if !removed {
                    call.propagate = None;
                }
                Value::Integer(removed.into()).into()
            }
            KeyspaceCommand::PExpireTime => {
                Value::Integer(ttl(self.store(), args.bulk(0)?, true, true)).into()
            }
            KeyspaceCommand::PTtl => {
                Value::Integer(ttl(self.store(), args.bulk(0)?, true, false)).into()
            }
            KeyspaceCommand::RandomKey => self
                .store()
                .random_key()
                .map_or(Value::Null, Value::Bulk)
                .into(),
            KeyspaceCommand::Rename | KeyspaceCommand::RenameNx => {
                let (reply, moved) =
                    self.handle_rename(args, command == KeyspaceCommand::RenameNx)?;
                if !moved {
                    call.propagate = None;
                }
                reply.into()
            }
            KeyspaceCommand::Restore => {
                match handle_restore(self.store(), args, false)? {
                    Propagate::AsSent => {}
                    Propagate::As(frame) => call.propagate = Some(Cow::Owned(frame)),
                    Propagate::Nothing => call.propagate = None,
                }
                Response::Static(b"+OK\r\n")
            }
            KeyspaceCommand::Scan => self.handle_scan(args)?.into(),
            KeyspaceCommand::Sort | KeyspaceCommand::SortRo => {
                let sorted = handle_sort(self.store(), args, command == KeyspaceCommand::SortRo)?;
                // Only a `STORE` that changed something is replayed.
                if !sorted.dirty {
                    call.propagate = None;
                }
                sorted.reply.into()
            }
            KeyspaceCommand::Ttl => {
                Value::Integer(ttl(self.store(), args.bulk(0)?, false, false)).into()
            }
            KeyspaceCommand::Type => self.handle_type(args)?.into(),
            KeyspaceCommand::Wait => self.handle_wait(args).await?.into(),
            KeyspaceCommand::WaitAof => self.handle_waitaof(args).await?.into(),
        })
    }

    /// Run a command of Redis' `list` group.
    async fn list_command(
        &mut self,
        command: ListCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            ListCommand::BLPop => {
                let (popped, served) = self.handle_blpop(args).await?;
                // As in Redis, replicas see the pop that happened, or
                // nothing. A pop served while blocked was sent already.
                call.propagate = popped
                    .as_ref()
                    .filter(|_| !served)
                    .map(|(key, _)| Cow::Owned(lpop_frame(key)));
                match popped {
                    Some((key, value)) => {
                        Value::Array(vec![Value::Bulk(key), Value::Bulk(value)]).into()
                    }
                    None => Value::NullArray.into(),
                }
            }
            ListCommand::LLen => self.handle_llen(args)?.into(),
            ListCommand::LPop => {
                // Checked only here: replaying an older AOF or leader
                // applies an LPOP whose extra arguments were ignored.
                if args.len() > 2 {
                    bail!(RedisError::InvalidArgument)
                }
                let reply = self.handle_lpop(args)?;
                let popped = match &reply {
                    Value::Array(elements) => !elements.is_empty(),
                    reply => !matches!(reply, Value::Null | Value::NullArray),
                };
                if !popped {
                    call.propagate = None;
                }
                reply.into()
            }
            ListCommand::LPush => self.handle_lpush(args)?.into(),
            ListCommand::LRange => self.handle_lrange(args)?.into(),
            ListCommand::RPush => self.handle_rpush(args)?.into(),
        })
    }

    /// Run a command of Redis' `pubsub` group.
    fn pub_sub_command(&mut self, command: PubSubCommand, call: &mut Call<'_>) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            PubSubCommand::Publish => self.handle_publish(args)?.into(),
            PubSubCommand::Subscribe => self.handle_subscribe(args)?,
            PubSubCommand::Unsubscribe => self.handle_unsubscribe(args)?,
        })
    }

    /// Run a command of Redis' `server` group.
    async fn server_command(
        &mut self,
        command: ServerCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            ServerCommand::Acl => self.handle_acl(args)?.into(),
            ServerCommand::BgSave => self.handle_bgsave(args)?.into(),
            ServerCommand::BgRewriteAof => {
                Value::String(rewrite::bgrewriteaof(&self.config, self.in_exec)?.into()).into()
            }
            ServerCommand::Cmd => handle_command(args)?.into(),
            ServerCommand::Config => settings::handle_config(&self.config, args)?.into(),
            ServerCommand::DbSize => self.handle_db_size().into(),
            ServerCommand::Debug => self.handle_debug(args)?,
            ServerCommand::Hotkeys => self.handle_hotkeys(args)?.into(),
            ServerCommand::Failover => {
                failover_command(&self.config, args)?;
                Response::Static(b"+OK\r\n")
            }
            ServerCommand::FlushAll => {
                let reply = self.handle_flushall(args)?;
                // As in Redis, a save under way would not hold the
                // dataset now.
                self.config.persistence.kill_bgsave();
                reply.into()
            }
            ServerCommand::FlushDb => self.handle_flushdb(args)?.into(),
            ServerCommand::Info => self.handle_info(args)?.into(),
            ServerCommand::LastSave => self.handle_lastsave().into(),
            ServerCommand::Latency => self
                .config
                .latency
                .handle(args, &self.config.slowlog)?
                .into(),
            ServerCommand::Lolwut => Value::BufBulk(lolwut(args)?).into(),
            ServerCommand::Memory => {
                // `MEMORY STATS` counts keys; `MEMORY USAGE` is a read.
                if is_option(&args[0], b"stats") {
                    self.key_counts_barrier()?;
                }
                memory::memory(&self.config, self.store(), args)?.into()
            }
            ServerCommand::Monitor => self.handle_monitor()?,
            ServerCommand::Module => Self::handle_module(args)?.into(),
            ServerCommand::PSync => self.handle_psync(args)?,
            ServerCommand::ReplConf => {
                self.handle_replconf(args)?;
                Value::String("OK".into()).into()
            }
            ServerCommand::ReplicaOf | ServerCommand::SlaveOf => self.handle_replicaof(args)?,
            ServerCommand::SlowLog => self.config.slowlog.handle(args)?.into(),
            ServerCommand::Sync => self.handle_sync()?,
            ServerCommand::Role => self.handle_role().into(),
            ServerCommand::Save => self.handle_save()?,
            ServerCommand::Shutdown => self.handle_shutdown(args).await?,
            ServerCommand::SwapDb => {
                self.handle_swapdb(args)?;
                Response::Static(b"+OK\r\n")
            }
            ServerCommand::Time => self.handle_time().into(),
        })
    }

    /// Run a command of Redis' `sorted-set` group.
    fn sorted_set_command(
        &mut self,
        command: SortedSetCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            SortedSetCommand::ZAdd => {
                let (reply, changed) = self.handle_zadd(args)?;
                if !changed {
                    call.propagate = None;
                }
                reply.into()
            }
            SortedSetCommand::ZCard => self.handle_zcard(args)?.into(),
            SortedSetCommand::ZRange => self.handle_zrange(args)?.into(),
            SortedSetCommand::ZRank => self.handle_zrank(args)?.into(),
            SortedSetCommand::ZRem => {
                let reply = self.handle_zrem(args)?;
                if matches!(reply, Value::Integer(0)) {
                    call.propagate = None;
                }
                reply.into()
            }
            SortedSetCommand::ZScore => self.handle_zscore(args)?.into(),
        })
    }

    /// Run a command of Redis' `stream` group.
    async fn stream_command(
        &mut self,
        command: StreamCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            StreamCommand::XAdd | StreamCommand::XTrim => {
                let (reply, frame) = self.handle_stream_write(call.command, args, false)?;
                // Only a duplicate replies an entry ID with no frame.
                if command == StreamCommand::XAdd
                    && frame.is_none()
                    && matches!(reply, Value::Bulk(_))
                {
                    self.await_logged_writes();
                }
                call.propagate = frame.map(Cow::Owned);
                reply.into()
            }
            StreamCommand::XCfgSet => {
                if !self.handle_xcfgset(args)? {
                    call.propagate = None;
                }
                Response::Static(b"+OK\r\n")
            }
            StreamCommand::XLen => self.handle_xlen(args)?.into(),
            StreamCommand::XRange => self.handle_xrange(args, false)?.into(),
            StreamCommand::XRead => self.handle_xread(args).await?.into(),
            StreamCommand::XRevRange => self.handle_xrange(args, true)?.into(),
        })
    }

    /// Run a command of Redis' `transactions` group.
    fn transactions_command(
        &mut self,
        command: TransactionsCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            TransactionsCommand::Discard | TransactionsCommand::Exec => {
                bail!(RedisError::CommandWithoutMulti(call.command))
            }
            TransactionsCommand::Multi => self.handle_multi().into(),
            TransactionsCommand::Unwatch => self.handle_unwatch().into(),
            TransactionsCommand::Watch => self.handle_watch(args)?.into(),
        })
    }

    /// Key counts are a read: with `appendfsync always`, refused as reads
    /// are while the AOF holds back writes, which they would show, and held,
    /// as reads are, until the writes appended so far land.
    fn key_counts_barrier(&mut self) -> Result<()> {
        if let Some(aof) = self.aof_always() {
            if let Some(e) = aof.unwritten_error() {
                bail!(e);
            }
            self.await_logged_writes();
        }
        Ok(())
    }

    /// The AOF, if it is fsynced always: the only policy under which reads
    /// and the replicas' streams wait for it.
    fn aof_always(&self) -> Option<&AofWriter> {
        self.config
            .aof
            .as_deref()
            .filter(|aof| aof.fsync() == AppendFsync::Always)
    }

    /// Make the reply wait for every write appended to the AOF so far, and
    /// be the error if writing them fails, as if this command wrote. For
    /// the reply of a duplicate `XADD`, which appends nothing but names an
    /// entry an earlier write appended, perhaps in this same batch, and
    /// for reads with `appendfsync always` (see `process`).
    fn await_logged_writes(&mut self) {
        if let Some(aof) = &self.config.aof {
            self.log.aof_owed = self.log.aof_owed.max(aof.appended());
            self.log.logged = true;
        }
    }

    /// See [`Log::propagate`]. A client that has hung up leaves what is
    /// left to [`propagate_returns`](Self::propagate_returns).
    fn propagate(&mut self, frame: Option<&[u8]>) {
        if self.hung_up && frame.is_none() {
            return;
        }
        let db = self.db_index();
        self.log
            .propagate(&self.config, frame.map(|frame| (db, frame)));
    }

    /// Propagate what a client that has hung up left, such as the element
    /// its `BLPOP` put back. The clients served with it by one push have
    /// all been woken by then, and those that are gone too put their
    /// elements back when they run. So it first lets them run, and their
    /// elements join one change to the list (see [`ListEffect::Returned`]),
    /// sent once, rather than one change each that resends those before
    /// it. Any other client that runs meanwhile sends the change first,
    /// with its own command. If a waiter was served from the elements put
    /// back, the change goes now: that waiter must not run before its pop
    /// is sent. A replica refuses `BLPOP` as a write, so it never has
    /// elements to put back and has no reason to wait.
    async fn propagate_returns(&mut self) {
        if self.config.role.is_leader() && self.config.dbs.only_returns_pending() {
            tokio::task::yield_now().await;
        }
        self.log.propagate(&self.config, None);
    }

    /// Run a command `EXEC` queued, counting it as it ends. Return its
    /// reply, none if `CLIENT REPLY` drops it, and whether it appended to
    /// the AOF.
    async fn run_queued(&mut self, cmd: &Request) -> (Response, bool) {
        self.log.logged = false;
        let command = extract_command(cmd);
        let pubsub = matches!(command, Ok(Command::Subscribe | Command::Unsubscribe));
        let reply = Box::pin(self.execute(command, cmd)).await;
        self.client.count_commands(std::mem::take(&mut self.ran));
        // So the commands after it in `EXEC` see the subscriptions it
        // changed, as Redis' do.
        if pubsub {
            self.client.set_subscriptions(self.subscriptions());
        }
        let reply = match reply {
            Response::Value(Value::Error(_)) => reply,
            reply if pubsub => Response::Pushed(Box::new(reply)),
            reply => reply,
        };
        // As Redis checks the mode as it adds each reply, so a
        // `CLIENT REPLY` in `EXEC` applies to the replies after it.
        let sent = !self.reply_mode.silenced() || matches!(reply, Response::Pushed(_));
        let logged = self.log.logged;
        if !sent {
            return (no_reply(), logged);
        }
        // As Redis adds the reply to the output buffer, and checks the
        // limit of a subscribed client then, before a later command in
        // `EXEC` can end the subscription. Not one made while not
        // subscribed, which Redis does not hold to the limit of a later
        // subscription.
        if let ClientMode::Subscribed { subscriber } = &self.mode {
            let bytes = reply.encoded_len();
            self.exec_reply_bytes += bytes;
            subscriber.hold(bytes);
            subscriber.check();
        }
        // Marked per command, so a failed AOF flush errors only the
        // replies of the commands that appended to it.
        if logged {
            (Response::Logged(Box::new(reply)), true)
        } else {
            (reply, false)
        }
    }

    async fn process_transaction(
        &mut self,
        command: Command,
        request: &Request,
    ) -> Result<Response> {
        match command {
            Command::Exec => {
                // Its time counts from here, as Redis times all of
                // `execCommand`, its watched-key checks included.
                self.accepted.set(Some(std::time::Instant::now()));
                let ClientMode::Transaction {
                    queued_commands,
                    aborted,
                    ..
                } = &mut self.mode
                else {
                    bail!("Expected transaction mode")
                };
                let aborted = *aborted;
                // As Redis' `isWatchedKeyExpired`, a key watched live that
                // has expired since counts as changed.
                let watch_violated = self.dirty.get()
                    || self.watched_keys.iter().any(|(db, key)| {
                        self.config
                            .dbs
                            .db(*db)
                            .watched_key_expired(key, &self.dirty)
                    });
                let commands = std::mem::take(queued_commands);
                self.mode = ClientMode::Normal;
                self.conn.set_queued(0);
                self.clear_watches();

                // Its queued writes were checked before, as Redis refuses
                // them before `EXEC` runs, so before it checks for errors
                // while queueing or a changed key.
                self.ran += 1;
                if aborted {
                    bail!(RedisError::ExecAbort);
                }
                if watch_violated {
                    return Ok(Value::NullArray.into());
                }
                // The `EXEC` counts once it is done, but each command in it
                // as it ends, as Redis' `call` counts them, so a later one
                // sees the earlier ones.
                let exec_ran = std::mem::take(&mut self.ran);
                let mut replies = Vec::with_capacity(commands.len());
                self.in_exec = true;
                // What `begin_exec` sends for others, before the block,
                // marks no reply: none of the commands below made it.
                self.log.begin_exec(&self.config);
                // As Redis adds the header before the replies, so drops it
                // if `CLIENT REPLY` drops replies as the `EXEC` begins.
                let framed = !self.reply_mode.silenced();
                let mut any_logged = false;
                for cmd in &commands {
                    let (reply, logged) = self.run_queued(cmd).await;
                    any_logged |= logged;
                    replies.push(reply);
                }
                // The `EXEC` reply waits on the block, which `end_exec`
                // appends; if that is not written, only the marked replies
                // in it get the error (see `release_replies`).
                self.log.logged = any_logged;
                self.log.end_exec(&self.config);
                self.in_exec = false;
                self.ran = exec_ran;
                // A `BGSAVE` in the block was scheduled, to start now.
                self.config.persistence.start_scheduled(&self.config);
                // As Redis sends what a `SUBSCRIBE` in it let in after the
                // reply.
                let mut messages = std::mem::take(&mut self.exec_messages);
                if let ClientMode::Subscribed { subscriber } = &self.mode {
                    messages.extend(subscriber.take_all());
                }
                self.exec_reply_bytes += messages.len();
                let reply = if framed {
                    Response::Array(replies)
                } else {
                    Response::Unframed(replies)
                };
                if messages.is_empty() {
                    return Ok(reply);
                }
                Ok(Response::Then(Box::new(reply), messages))
            }
            Command::Discard => {
                self.accept();
                self.mode = ClientMode::Normal;
                self.conn.set_queued(0);
                self.clear_watches();
                Ok(Value::String("OK".into()).into())
            }
            // Refused as they run, so counted.
            Command::Watch => {
                self.accept();
                bail!(RedisError::WatchInsideMulti)
            }
            Command::Multi => {
                self.accept();
                bail!("ERR MULTI calls can not be nested")
            }
            // A write refused for the disk or on a replica was refused
            // before, which marked the transaction to fail.
            _ => {
                if let ClientMode::Transaction {
                    queued_commands,
                    queued_bytes,
                    aborted,
                } = &mut self.mode
                {
                    if !*aborted && !self.dirty.get() {
                        // As in Redis, a transaction that cannot run keeps nothing.
                        queued_commands.push(request.detach());
                        *queued_bytes += request.name().len()
                            + request.args().iter().map(Bytes::len).sum::<usize>();
                        self.conn.set_queued(*queued_bytes);
                        // The connection checks the queue with its buffer on
                        // each read, as Redis does; this also catches requests
                        // already read, so the queue never passes the limit.
                        if *queued_bytes > self.config.input_limits.query_buffer {
                            eprintln!("Closing client that reached max query buffer length");
                            self.hung_up = true;
                            // As Redis frees the client, without writing
                            // replies still queued for a peer that does not
                            // read them.
                            self.conn.abort();
                        }
                    }
                }
                Ok(Value::String("QUEUED".into()).into())
            }
        }
    }

    fn handle_acl(&self, args: &[Bytes]) -> Result<Value> {
        let subcommand = args.bulk(0)?;
        match subcommand.to_lowercase().as_str() {
            "whoami" => Ok(Value::Bulk("default".into())),
            "getuser" => {
                let username = args.bulk(1)?;
                if let Some(user) = self.config.acl_users.borrow().get(username) {
                    let flags: Vec<Value> =
                        user.flags.names().map(|s| Value::Bulk(s.into())).collect();
                    let passwords: Vec<Value> = user
                        .passwords
                        .iter()
                        .map(|s| Value::Bulk(s.clone()))
                        .collect();
                    Ok(Value::Array(vec![
                        Value::Bulk("flags".into()),
                        Value::Array(flags),
                        Value::Bulk("passwords".into()),
                        Value::Array(passwords),
                    ]))
                } else {
                    Ok(Value::Null)
                }
            }
            "setuser" => {
                let username = args.bulk(1)?.to_string();
                let mut users = self.config.acl_users.borrow_mut();
                let user = users
                    .get_mut(&username)
                    .ok_or_else(|| anyhow::anyhow!("ERR User '{username}' does not exist"))?;
                for rule in args.iter().skip(2) {
                    let rule_str = arg_str(rule)?;
                    if let Some(password) = rule_str.strip_prefix('>') {
                        let hash = Sha256::digest(password.as_bytes());
                        let hex_hash = format!("{hash:x}");
                        user.passwords.push(hex_hash);
                        user.flags.set("nopass", false);
                    }
                }
                Ok(Value::String("OK".into()))
            }
            _ => bail!(
                "ERR Unsupported ACL subcommand: {}",
                quotable(subcommand.as_bytes()).to_ascii_uppercase()
            ),
        }
    }

    // AUTH [username] password
    fn handle_auth(&mut self, args: &[Bytes]) -> Result<Value> {
        let (username, password) = match args {
            [password] => ("default", password),
            [username, password] => (arg_str(username)?, password),
            _ => bail!(RedisError::SyntaxError),
        };
        if args.len() == 1
            && self
                .config
                .acl_users
                .borrow()
                .get(username)
                .is_some_and(|user| user.flags.contains("nopass"))
        {
            bail!(
                "ERR AUTH <password> called without any password configured for the \
                 default user. Are you sure your configuration is correct?"
            )
        }
        self.authenticate(username, password)?;
        Ok(Value::String("OK".into()))
    }

    /// Authenticate as `username`, as Redis' `ACLAuthenticateUser`.
    ///
    /// # Errors
    /// `WRONGPASS` if the user does not exist or the password is wrong.
    fn authenticate(&mut self, username: &str, password: &[u8]) -> Result<()> {
        let users = self.config.acl_users.borrow();
        let password_ok = users.get(username).is_some_and(|user| {
            user.flags.contains("nopass") || {
                // Compared as bytes: Redis passwords need not be UTF-8.
                let hash = format!("{:x}", Sha256::digest(password));
                user.passwords.iter().any(|p| p == &hash)
            }
        });
        if !password_ok {
            bail!("WRONGPASS invalid username-password pair or user is disabled.")
        }
        self.authenticated = true;
        Ok(())
    }

    fn handle_db_size(&self) -> Value {
        Value::Integer(i64::try_from(self.store().db_size()).unwrap_or(i64::MAX))
    }

    // EXISTS key [key ...]
    // EXISTS key [key ...], or with `touch` TOUCH key [key ...]
    fn handle_exists(&self, args: &[Bytes], touch: bool) -> Result<Value> {
        args.min_len(1)?;
        let keys = args.iter().map(arg_str).collect::<Result<Vec<_>>>()?;
        let store = self.store();
        let found = if touch {
            store.touch(&keys)
        } else {
            store.exists(&keys)
        };
        Ok(Value::Integer(i64::try_from(found).unwrap_or(i64::MAX)))
    }

    fn handle_info(&mut self, args: &[Bytes]) -> Result<Value> {
        // Like Redis, a replica reports right after its role whether its
        // link to the leader is up.
        let role = &self.config.role;
        let link = match (role.leader(), role.link()) {
            // As in Redis, how long ago bytes last came from the leader,
            // which its pings keep from growing much past its
            // `repl-ping-replica-period` on an idle link.
            (Some((host, port)), Some(link)) => {
                let status = if link.up.get() {
                    let heard = link.heard.load(Ordering::Relaxed);
                    let ago = clock().saturating_sub(heard) / 1_000_000_000;
                    format!("up\r\nmaster_last_io_seconds_ago:{ago}")
                } else {
                    "down\r\nmaster_last_io_seconds_ago:-1".to_owned()
                };
                format!(
                    "\r\nmaster_host:{host}\r\nmaster_port:{port}\r\nmaster_link_status:{status}"
                )
            }
            _ => String::new(),
        };
        // On a replica, the ID and offset of the leader's stream it has
        // applied, which its own replicas share.
        let hub = &self.config.replication;
        let backlog = hub.backlog_status();
        // As Redis' `master_replid2` and `second_repl_offset` before the
        // ID ever changed.
        let (replid2, second_offset) = match hub.previous_replid() {
            Some((id, end)) => (id, end.to_string()),
            None => ("0".repeat(40), "-1".to_owned()),
        };
        let value = format!(
            "role:{}{link}\r\nmaster_failover_state:{}\r\nmaster_replid:{}\r\n\
             master_replid2:{replid2}\r\nmaster_repl_offset:{}\r\n\
             second_repl_offset:{second_offset}\r\n\
             repl_backlog_active:{}\r\nrepl_backlog_size:{}\r\n\
             repl_backlog_first_byte_offset:{}\r\nrepl_backlog_histlen:{}\r\n\
             connected_slaves:{}\r\n{}rdb_saves:{}{}",
            role.kind(),
            role.failover.state(),
            hub.replid(),
            hub.offset(),
            u8::from(backlog.active),
            backlog.size,
            backlog.first_byte_offset,
            backlog.histlen,
            hub.num_replicas(),
            self.config.persistence.info(&self.config.dbs),
            hub.rdb_saves(),
            rewrite::info(&self.config),
        );
        // As Redis' keyspace section, after a blank line: a line for each
        // database that holds keys. Neither average TTLs nor field expiries
        // are tracked here. Counting expiries visits every key, so only an
        // `INFO` that asks for the section gets it, as `INFO replication`
        // does not in Redis; the other sections are always given.
        let keyspace = args.is_empty()
            || args.iter().any(|section| {
                ["keyspace", "default", "all", "everything"]
                    .iter()
                    .any(|name| section.eq_ignore_ascii_case(name.as_bytes()))
            });
        if !keyspace {
            return Ok(Value::Bulk(value));
        }
        self.key_counts_barrier()?;
        let mut value = value + "\r\n\r\n# Keyspace";
        for (db, keys, expires) in self.config.dbs.keyspace() {
            let _ = write!(
                value,
                "\r\ndb{db}:keys={keys},expires={expires},avg_ttl=0,subexpiry=0"
            );
        }
        Ok(Value::Bulk(value))
    }

    // KEYS pattern
    fn handle_keys(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(1)?;
        let keys = self.store().keys(&args[0]);
        Ok(Value::Array(keys.into_iter().map(Value::Bulk).collect()))
    }

    // LLEN key
    fn handle_llen(&self, args: &[Bytes]) -> Result<Value> {
        Ok(Value::Integer(self.store().llen(args.bulk(0)?)?))
    }

    // LRANGE key start stop
    fn handle_lrange(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(3)?;
        let key = args.bulk(0)?;
        let start = args.bulk(1)?.parse::<i64>()?;
        let end = args.bulk(2)?.parse::<i64>()?;

        let values = self.store().lrange(key, start, end)?;
        Ok(Value::Array(values.into_iter().map(Value::Bulk).collect()))
    }

    // OBJECT ENCODING | FREQ | IDLETIME | REFCOUNT key, or OBJECT HELP
    fn handle_object(&self, args: &[Bytes]) -> Result<Value> {
        let store = self.store();
        let subcommand = &args[0];
        if is_option(subcommand, b"help") && args.len() == 1 {
            return Ok(object_help());
        }
        let Some(key) = args.get(1).filter(|_| args.len() == 2) else {
            bail!(RedisError::UnknownSubcommand(
                quotable(subcommand),
                Command::Object
            ));
        };
        let key = arg_str(key)?;
        Ok(if is_option(subcommand, b"encoding") {
            store
                .object_encoding(key)
                .map_or(Value::Null, |encoding| Value::Bulk(encoding.to_owned()))
        } else if is_option(subcommand, b"idletime") {
            store.object_idletime(key).map_or(Value::Null, |idle| {
                Value::Integer(i64::try_from(idle).unwrap_or(i64::MAX))
            })
        } else if is_option(subcommand, b"refcount") {
            // Values are never shared between keys as Redis counts it.
            if store.object_exists(key) {
                Value::Integer(1)
            } else {
                Value::Null
            }
        } else if is_option(subcommand, b"freq") {
            if !store.object_exists(key) {
                return Ok(Value::Null);
            }
            // As Redis under its default `noeviction` policy, the only one
            // here.
            bail!(
                "ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust."
            )
        } else {
            bail!(RedisError::UnknownSubcommand(
                quotable(subcommand),
                Command::Object
            ))
        })
    }

    // SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]
    fn handle_scan(&self, args: &[Bytes]) -> Result<Value> {
        let cursor = parse_cursor(&args[0]).ok_or_else(|| anyhow::anyhow!("ERR invalid cursor"))?;
        let mut count = 10;
        let mut pattern = None;
        let mut type_ = None;
        let mut i = 1;
        while i < args.len() {
            let option = &args[i];
            let value = args.get(i + 1);
            match value {
                Some(value) if is_option(option, b"count") => {
                    let n = std::str::from_utf8(value)
                        .ok()
                        .and_then(crate::data::string2ll)
                        .ok_or(RedisError::InvalidInteger)?;
                    count = usize::try_from(n)
                        .ok()
                        .filter(|&n| n >= 1)
                        .ok_or(RedisError::SyntaxError)?;
                }
                // As Redis, `*` matches every key, so it filters nothing.
                Some(value) if is_option(option, b"match") => {
                    pattern = (&value[..] != b"*").then_some(&value[..]);
                }
                // Read up to a NUL, as Redis compares it as a C string. An
                // unknown type matches no key, as in Redis, nor does one
                // that is not even UTF-8.
                Some(value) if is_option(option, b"type") => {
                    let name = bytes_until_nul(value);
                    type_ = Some(String::from_utf8_lossy(name).to_ascii_lowercase());
                }
                _ if is_option(option, b"novalues") => {
                    bail!("ERR NOVALUES option can only be used in HSCAN")
                }
                _ => bail!(RedisError::SyntaxError),
            }
            i += 2;
        }
        let (next, keys) = self.store().scan(cursor, count, pattern, type_.as_deref());
        Ok(Value::Array(vec![
            Value::Bulk(next.to_string()),
            Value::Array(keys.into_iter().map(Value::Bulk).collect()),
        ]))
    }

    // PING [message]
    fn handle_ping(&self, args: &[Bytes]) -> Result<Value> {
        if args.len() > 1 {
            bail!(RedisError::InvalidArgument)
        }
        let message = args.first().map(|msg| Value::BufBulk(msg.to_vec()));
        if matches!(self.mode, ClientMode::Subscribed { .. }) {
            let pong = Value::Bulk("pong".into());
            Ok(Value::Array(vec![
                pong,
                message.unwrap_or(Value::Bulk(String::new())),
            ]))
        } else {
            Ok(message.unwrap_or(Value::String("PONG".into())))
        }
    }

    // PUBLISH channel message
    fn handle_publish(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(2)?;
        let subscribed = self.config.pubsub.publish(args.bulk(0)?, args.bulk(1)?);
        Ok(Value::Integer(
            i64::try_from(subscribed).unwrap_or(i64::MAX),
        ))
    }

    /// Whether the commands an `EXEC` would run write, as Redis judges an
    /// `EXEC` by the flags of the commands it queued.
    fn queued_writes(&self) -> bool {
        match &self.mode {
            ClientMode::Transaction {
                queued_commands, ..
            } => queued_commands
                .iter()
                .any(|cmd| extract_command(cmd).is_ok_and(Command::is_write)),
            _ => false,
        }
    }

    // PSYNC replid offset
    /// Whether this is a replica without a synced link to its leader.
    fn leader_link_down(&self) -> bool {
        self.config.role.link_down()
    }

    fn handle_psync(&self, args: &[Bytes]) -> Result<Response> {
        // As Redis ignores it from a monitor, which it marks a replica.
        if self.monitor.is_some() {
            return Ok(no_reply());
        }
        let offset = || -> Result<i64> {
            Ok(args
                .bulk(1)?
                .parse()
                .map_err(|_| RedisError::InvalidInteger)?)
        };
        // As Redis: a leader failing over asks its replica, which it now
        // follows, to take over, naming the ID they share.
        let failover = args.len() > 2 && args[2].eq_ignore_ascii_case(b"failover");
        if failover {
            println!(
                "Failover request received for replid {}.",
                String::from_utf8_lossy(&args[0])
            );
            if self.config.role.is_leader() {
                bail!("ERR PSYNC FAILOVER can't be sent to a master.");
            }
            if !args[0].eq_ignore_ascii_case(self.config.replication.replid().as_bytes()) {
                bail!("ERR PSYNC FAILOVER replid must match my replid.");
            }
            // A leader handing over, now a replica sharing the ID, refuses
            // this as `check_syncable` would, but before promoting itself,
            // which would cancel its own handover. Redis promotes first,
            // and is left paused until `FAILOVER ABORT`.
            if self.config.role.failover.active() {
                bail!(FAILING_OVER);
            }
            // Checked before the promotion, as `check_syncable` would
            // refuse it after, and the old leader, refused, would lead
            // again too. Redis exits on such an AOF error instead.
            if let Some(e) = self.aof_always().and_then(AofWriter::unwritten_error) {
                bail!(e);
            }
            // So is the offset, read below.
            offset()?;
            role::replicaof_no_one(&self.config);
            println!(
                "MASTER MODE enabled (failover request from client {})",
                self.client.id
            );
        }
        self.check_syncable()?;
        Ok(Response::Replicate(Psync {
            replid: args.bulk(0)?.to_owned(),
            offset: offset()?,
            legacy: false,
            failover,
        }))
    }

    // SYNC
    fn handle_sync(&self) -> Result<Response> {
        // As Redis ignores it from a monitor, which it marks a replica.
        if self.monitor.is_some() {
            return Ok(no_reply());
        }
        self.check_syncable()?;
        Ok(Response::Replicate(Psync {
            replid: "?".to_owned(),
            offset: -1,
            legacy: true,
            failover: false,
        }))
    }

    /// Why `psync`, which `check_syncable` passed, may not start now that
    /// the replies before it are written, if it may not.
    fn sync_refusal(&self, psync: &Psync) -> Option<String> {
        // A failover may have started while those were written, which no
        // replica may sync during.
        if self.config.role.failover.active() {
            return Some(FAILING_OVER.to_owned());
        }
        // The link may have gone down too, and must be up as the feed
        // starts.
        if self.leader_link_down() {
            return Some(NOMASTERLINK.to_owned());
        }
        // So may the AOF have failed, perhaps flushing the writes pipelined
        // before (see `handle_psync`). Not once a failover promoted this
        // server: the refused leader would lead again too. The feed still
        // waits for the AOF to hold each write.
        if psync.failover {
            return None;
        }
        self.aof_always()
            .and_then(AofWriter::unwritten_error)
            .map(|e| e.to_string())
    }

    /// Whether a replica may sync from this server now, with `PSYNC` or
    /// `SYNC`.
    fn check_syncable(&self) -> Result<()> {
        // As in Redis, nor while it fails over.
        if self.config.role.failover.active() {
            bail!(FAILING_OVER);
        }
        // As in Redis: a replica serves no replica of its own while it has
        // no synced link to its leader, as what it would send could not
        // follow from its leader's stream.
        if self.leader_link_down() {
            bail!(NOMASTERLINK);
        }
        // With `appendfsync always`, nothing goes to a replica before the
        // AOF holds it (see `ReplicationHub::run_replica`), so while the
        // AOF is failing with writes it holds back, a new replica could
        // get nothing yet. It is refused, as a replica's handshake `PING`
        // is, rather than have its snapshot encoded and held until the
        // AOF recovers, once per `PSYNC`. Redis exits instead.
        if let Some(e) = self.aof_always().and_then(AofWriter::unwritten_error) {
            bail!(e);
        }
        Ok(())
    }

    // REPLCONF option value [option value ...]
    /// Note the address a replica gives, as Redis' `replconfCommand` does.
    /// The other options are taken without a check.
    fn handle_replconf(&mut self, args: &[Bytes]) -> Result<()> {
        let (pairs, odd) = args.as_chunks::<2>();
        if !odd.is_empty() {
            bail!(RedisError::SyntaxError);
        }
        for pair in pairs {
            if pair[0].eq_ignore_ascii_case(b"listening-port") {
                let port = integer_arg(&pair[1])?;
                // No replica listens beyond a TCP port.
                self.replica_addr.1 = u16::try_from(port).unwrap_or_default();
            } else if pair[0].eq_ignore_ascii_case(b"ip-address") {
                // Room for its terminator, as Redis keeps it in C.
                if pair[1].len() >= REPLICA_IP_MAX {
                    bail!(
                        "ERR REPLCONF ip-address provided by replica instance is too long: {} bytes",
                        pair[1].len()
                    );
                }
                self.replica_addr.0 = Some(String::from_utf8_lossy(&pair[1]).into_owned());
            }
        }
        Ok(())
    }

    // REPLICAOF host port | REPLICAOF NO ONE
    fn handle_replicaof(&mut self, args: &[Bytes]) -> Result<Response> {
        // As in Redis: only `FAILOVER ABORT` stops a failover.
        if self.config.role.failover.active() {
            bail!("ERR REPLICAOF not allowed while failing over.");
        }
        let (host, port) = (&args[0], &args[1]);
        if host.eq_ignore_ascii_case(b"no") && port.eq_ignore_ascii_case(b"one") {
            if !self.config.role.is_leader() {
                role::replicaof_no_one(&self.config);
                println!(
                    "MASTER MODE enabled (user request from client {})",
                    self.client.id
                );
            }
            return Ok(Response::Static(b"+OK\r\n"));
        }
        let port = std::str::from_utf8(port)
            .ok()
            .and_then(string2ll)
            .and_then(|port| u16::try_from(port).ok())
            .context("ERR Invalid master port")?;
        let host = String::from_utf8_lossy(host);
        // Elements put back by a cancelled `BLPOP` whose client has not
        // sent them yet (see `propagate_returns`) go out now, while their
        // replicas still take this server's stream. The reply stays `+OK`
        // if their AOF flush fails, as the role changes regardless.
        let logged = self.log.logged;
        self.log.propagate(&self.config, None);
        self.log.logged = logged;
        if !role::replicaof(&self.config, &host, port) {
            println!(
                "REPLICAOF would result into synchronization with the master we are already \
                 connected with. No operation performed."
            );
            return Ok(Response::Static(
                b"+OK Already connected to specified master\r\n",
            ));
        }
        println!(
            "REPLICAOF {host}:{port} enabled (user request from client {})",
            self.client.id
        );
        Ok(Response::Static(b"+OK\r\n"))
    }

    /// Note that this connection is replica `id` of the hub. As Redis
    /// frees a killed replica at once, `CLIENT KILL` unregisters it from
    /// the hub before its task runs, so `WAIT` and `INFO` stop counting it.
    /// The stream queued for it counts in its `omem`.
    fn became_replica(&mut self, id: usize, feed: &ReplicaFeed) {
        self.replica_id = Some(id);
        self.client.set_replica_queued(feed.queued_check());
        let hub = Rc::clone(&self.config.replication);
        // As Redis names a replica that gave no address by its
        // connection's.
        let (ip, port) = self.replica_addr.clone();
        let ip = ip.unwrap_or_else(|| {
            self.client
                .peer()
                .addr
                .parse::<std::net::SocketAddr>()
                .map_or_default(|addr| addr.ip().to_string())
        });
        hub.set_replica_addr(id, ip, port);
        self.client
            .set_unregister_replica(Box::new(move || hub.unregister(id)));
    }

    /// PSYNC: continue the stream from the backlog if the replica may, or
    /// send a full resync, then stream the writes to this connection, which
    /// is now a replica, until it closes. `SYNC` always resyncs in full.
    async fn start_replication(&mut self, psync: &Psync) -> Result<()> {
        let hub = Rc::clone(&self.config.replication);
        let partial = if psync.legacy {
            None
        } else {
            hub.partial_sync(&psync.replid, psync.offset)
        };
        if let Some((id, feed)) = partial {
            self.became_replica(id, &feed);
            // As Redis replies to a replica that knows PSYNC v2, as ours do.
            let reply = format!("+CONTINUE {}\r\n", hub.replid());
            let (_, mut writer) = self.conn.split();
            let sent = tokio::select! {
                sent = hub.write_to_replica(&mut writer, reply.as_bytes()) => sent,
                e = feed.dropped() => Err(e),
            };
            if let Err(e) = sent {
                hub.unregister(id);
                self.conn.abort();
                return Err(e);
            }
            let result = hub
                .run_replica(&mut self.conn, id, feed, self.config.aof.as_deref(), true)
                .await;
            self.conn.abort();
            return result;
        }
        let (id, feed, snapshot) = hub.full_sync(|| self.config.dbs.snapshot());
        self.became_replica(id, &feed);
        // The ID the snapshot's offset counts in. Should it change, the hub
        // drops this replica.
        let replid = hub.replid();
        // Stop if the hub drops the replica meanwhile, so the writes queued
        // behind the snapshot are freed, and encoding stops unless another
        // replica waits for it.
        let fullresync = (!psync.legacy).then_some(replid.as_str());
        let sent = tokio::select! {
            sent = self.send_snapshot(fullresync, &snapshot) => sent,
            e = feed.dropped() => Err(e),
        };
        // Sent, so the encoded snapshot is freed once no replica needs it.
        drop(snapshot);
        if let Err(e) = sent {
            hub.unregister(id);
            // A replica too slow to take its snapshot would hold it on the
            // I/O thread until it did.
            self.conn.abort();
            return Err(e);
        }
        let result = hub
            .run_replica(
                &mut self.conn,
                id,
                feed,
                self.config.aof.as_deref(),
                !psync.legacy,
            )
            .await;
        // It returns once the replica closes, fails, or is dropped by the
        // hub, which ends its feed without an error: none needs the rest.
        self.conn.abort();
        result
    }

    /// Reply FULLRESYNC with replication ID `fullresync` at once, as Redis
    /// does, unless the replica asked with `SYNC`, then wait for `snapshot`
    /// to be encoded, off the command thread, and send it.
    async fn send_snapshot(
        &mut self,
        fullresync: Option<&str>,
        snapshot: &SharedSnapshot,
    ) -> Result<()> {
        let hub = Rc::clone(&self.config.replication);
        // A replica that stops reading is dropped, so its snapshot does not
        // stay buffered here.
        let (_, mut writer) = self.conn.split();
        if let Some(replid) = fullresync {
            let mut msg = Vec::new();
            encode_into(
                &Value::String(format!("FULLRESYNC {replid} {}", snapshot.offset())),
                &mut msg,
            );
            hub.write_to_replica(&mut writer, &msg).await?;
        }
        let rdb = {
            // Newlines while the snapshot encodes, as Redis sends, tell the
            // replica the link is alive, so it does not time out and retry.
            // A failed write drops only this replica's wait: an encoding
            // shared with other replicas carries on for them.
            let rdb = snapshot.rdb();
            tokio::pin!(rdb);
            let period = SNAPSHOT_KEEPALIVE.min(hub.timeout() / 4);
            let mut keepalive =
                tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            let rdb = loop {
                tokio::select! {
                    rdb = &mut rdb => break rdb?,
                    _ = keepalive.tick() => hub.write_to_replica(&mut writer, b"\n").await?,
                }
            };
            // With `appendfsync always`, the snapshot must not carry a
            // write the AOF lacks, as the stream after it must not (see
            // `ReplicationHub::run_replica`). Every write it holds was
            // appended before it was taken.
            if let Some(aof) = self.config.aof.as_deref() {
                let written = aof.until_written();
                tokio::pin!(written);
                loop {
                    tokio::select! {
                        () = &mut written => break,
                        _ = keepalive.tick() => hub.write_to_replica(&mut writer, b"\n").await?,
                    }
                }
            }
            rdb
        };
        let header = format!("${}\r\n", rdb.len());
        hub.write_to_replica(&mut writer, header.as_bytes()).await?;
        hub.write_to_replica(&mut writer, &rdb).await
    }

    // SUBSCRIBE channel [channel ...]
    fn handle_subscribe(&mut self, args: &[Bytes]) -> Result<Response> {
        args.min_len(1)?;
        let channels = args.bulks_from(0)?;

        if !matches!(self.mode, ClientMode::Subscribed { .. }) {
            let subscriber = Subscriber::new(
                Rc::clone(&self.config.pubsub),
                Some(self.conn.unwritten_check()),
                self.monitor.as_deref(),
            );
            // The replies this `EXEC` gathered so far, and the messages an
            // earlier subscription in it let in, still wait to go out, so
            // they count toward this one's limit. A monitor's output,
            // shared, counts them already.
            if self.monitor.is_none() {
                subscriber.hold(self.exec_reply_bytes + self.exec_messages.len());
            }
            self.mode = ClientMode::Subscribed { subscriber };
        }
        let ClientMode::Subscribed { subscriber } = &mut self.mode else {
            unreachable!()
        };

        let mut replies = Vec::new();
        for channel in channels {
            // Already-subscribed channels are confirmed again, as Redis does.
            subscriber.subscribe(channel);

            let response = Value::Array(vec![
                Value::Bulk("subscribe".into()),
                Value::Bulk(channel.into()),
                Value::Integer(i64::try_from(subscriber.channels().len()).unwrap_or(i64::MAX)),
            ]);
            replies.push(response);
        }

        Ok(Response::Many(replies))
    }

    // TYPE key
    fn handle_type(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(1)?;
        Ok(Value::String(self.store().type_(args.bulk(0)?)))
    }

    // UNSUBSCRIBE [channel [channel ...]]
    fn handle_unsubscribe(&mut self, args: &[Bytes]) -> Result<Response> {
        let channels = args.bulks_from(0)?;
        let ClientMode::Subscribed { subscriber } = &mut self.mode else {
            // As Redis: each channel named, or a nil one when none is.
            if !channels.is_empty() {
                let replies = channels.iter().map(|&channel| {
                    Value::Array(vec![
                        Value::Bulk("unsubscribe".into()),
                        Value::Bulk(channel.into()),
                        Value::Integer(0),
                    ])
                });
                return Ok(Response::Many(replies.collect()));
            }
            return Ok(Value::Array(vec![
                Value::Bulk("unsubscribe".into()),
                Value::Null,
                Value::Integer(0),
            ])
            .into());
        };

        let target_channels: Vec<String> = if channels.is_empty() {
            subscriber.channels().to_vec()
        } else {
            channels
                .iter()
                .map(std::string::ToString::to_string)
                .collect()
        };

        let mut replies = Vec::new();
        for channel in target_channels {
            subscriber.unsubscribe(&channel);
            let response = Value::Array(vec![
                Value::Bulk("unsubscribe".into()),
                Value::Bulk(channel),
                Value::Integer(i64::try_from(subscriber.channels().len()).unwrap_or(i64::MAX)),
            ]);
            replies.push(response);
        }

        if subscriber.is_closed() {
            // Closed for its output limit while this ran: it must not
            // live on, least of all as a client that is not subscribed.
            eprintln!("Client closed for overcoming of output buffer limits");
            self.conn.abort();
            self.hung_up = true;
            return Ok(Response::Many(Vec::new()));
        }
        // Messages published before this ran go out ahead of its reply, as
        // Redis already has them in the output buffer, so none arrives
        // from a channel after the reply that ends its subscription.
        let messages = subscriber.take_all();
        if subscriber.channels().is_empty() {
            self.mode = ClientMode::Normal;
        }
        // Inside `EXEC`, after its whole reply, as Redis sends them.
        if self.in_exec {
            self.exec_messages.extend(messages);
            return Ok(Response::Many(replies));
        }
        if messages.is_empty() {
            return Ok(Response::Many(replies));
        }
        let replies = Box::new(Response::Many(replies));
        Ok(Response::Messages(messages, replies))
    }

    /// As in Redis with `replica-read-only yes`: a replica's data comes
    /// only from its leader. Also, as Redis' `writeCommandsDeniedByDiskError`,
    /// writes and `PING` are refused while the AOF cannot be written, so
    /// none is applied that the file might never hold. Commands run by
    /// EXEC were checked when it started, so it is not cut short.
    /// [`check_writable`](Self::check_writable), or the refusal it gave as
    /// the pause check ran: an AOF retry in between must not let a write
    /// that a pause would hold run at once.
    fn writable(&mut self, command: Command) -> Result<()> {
        match self.refused.take() {
            Some(refusal) => Err(refusal),
            None => self.check_writable(command),
        }
    }

    fn check_writable(&self, command: Command) -> Result<()> {
        // A transaction that writes is discarded so even if it was queued
        // before the AOF failed or the server became a replica.
        let writes = command.is_write() || (command == Command::Exec && self.queued_writes());
        if let Some(aof) = &self.config.aof {
            if (writes || command == Command::Ping) && !self.in_exec {
                aof.check()?;
            }
        }
        if writes && !self.config.role.is_leader() {
            bail!(RedisError::ReadOnlyReplica)
        }
        Ok(())
    }

    fn handle_multi(&mut self) -> Value {
        self.mode = ClientMode::Transaction {
            queued_commands: Vec::new(),
            queued_bytes: 0,
            aborted: false,
        };
        Value::String("OK".into())
    }

    fn handle_unwatch(&mut self) -> Value {
        self.clear_watches();
        Value::String("OK".into())
    }

    // WATCH key [key ...]
    fn handle_watch(&mut self, args: &[Bytes]) -> Result<Value> {
        // A key already watched is not watched again, as in Redis'
        // `watchForKey`, so `EXEC` checks each once.
        for key in args.bulks_from(0)? {
            if self.watched_keys.insert((self.db_index(), key.to_string())) {
                self.store().add_watcher(key, Rc::clone(&self.dirty));
            }
        }
        Ok(Value::String("OK".into()))
    }

    // BLPOP key [key ...] timeout
    /// The element popped, if any, and whether it was served while blocked,
    /// its pop then being sent by the client whose write served it.
    async fn handle_blpop(&mut self, args: &[Bytes]) -> Result<(Option<(String, String)>, bool)> {
        // Inside EXEC, as in Redis, it does not wait.
        if self.in_exec {
            return Ok((self.blpop_now(args)?, false));
        }
        let (keys, timeout) = blpop_args(args)?;
        let dbs = Rc::clone(&self.config.dbs);
        let store = dbs.db(self.db_index());
        // Send the `DEL`s for keys found expired before each wait.
        let client = Rc::clone(&self.client);
        let waiter = Box::new(Waiter {
            gone: self.conn.gone_check(),
            client: Rc::clone(&client),
        });
        let popped = store.blpop(&keys, timeout, self.log.before_wait(&self.config), waiter);
        // Dropping the wait before it takes its element puts the element
        // back for other clients.
        let popped =
            unless_closed(&mut self.conn, &mut self.hung_up, Some(&client), popped).await?;
        self.log.settle_wait(&self.config);
        let Some(popped) = popped.done()?.transpose()?.flatten() else {
            return Ok((None, false));
        };
        if popped.served {
            // Sent by the client whose push served it; a later `WAIT` from
            // this client must cover it. The client that served it sends it
            // before this one runs, so it is unknown only if nothing was
            // sent to replicas.
            self.log.write_offset = popped
                .sent
                .unwrap_or_else(|| self.config.replication.offset());
            if let Some(aof) = &self.config.aof {
                // As when it pops at once, the reply needs its pop written,
                // and is the error if that fails. Written now if it is not
                // yet, so a later write in this batch that fails does not
                // turn an element already logged into an error.
                let mark = popped.logged.unwrap_or_else(|| aof.appended());
                if aof.flush_to(mark).is_err() {
                    self.log.aof_owed = self.log.aof_owed.max(mark);
                    self.log.logged = true;
                } else {
                    // The `DEL`s it sent before it blocked came first, so
                    // they are written too.
                    self.log.logged = false;
                }
            }
        }
        Ok((Some((popped.key, popped.value)), popped.served))
    }

    // WAIT numreplicas timeout
    async fn handle_wait(&mut self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(2)?;
        // As in Redis. A replica writes nothing of its own to wait for, and
        // the `GETACK` below would break its stream, which must stay its
        // leader's byte for byte.
        if !self.config.role.is_leader() {
            bail!(
                "ERR WAIT cannot be used with replica instances. Please also note that since \
                 Redis 4.0 if a replica is configured to be writable (which is not the default) \
                 writes to replicas are just local and are not propagated."
            );
        }
        let num_replicas: usize = args.bulk(0)?.parse()?;
        let timeout_ms: u64 = args.bulk(1)?.parse()?;
        let hub = &self.config.replication;
        // This client's writes must be acknowledged, not later ones.
        let target = self.log.write_offset;
        let count = |hub: &ReplicationHub| i64::try_from(hub.num_acked(target)).unwrap_or(i64::MAX);
        // Inside EXEC, as in Redis, report the count without waiting.
        if self.in_exec || hub.num_acked(target) >= num_replicas {
            return Ok(Value::Integer(count(hub)));
        }

        hub.request_acks();
        let enough = async {
            while hub.num_acked(target) < num_replicas {
                hub.ack_received().await;
            }
        };
        let waited = async {
            // A timeout of 0 waits forever, as in Redis.
            if timeout_ms == 0 {
                enough.await;
            } else {
                let _ = timeout(Duration::from_millis(timeout_ms), enough).await;
            }
        };
        let client = Rc::clone(&self.client);
        // Acknowledged before a `CLIENT UNBLOCK` runs, the wait counts as
        // served, as Redis unblocks a client once its replicas acknowledge.
        let acked = Rc::clone(hub);
        client.set_ready_check(Box::new(move || acked.num_acked(target) >= num_replicas));
        // Unblocked, it replies as when its timeout passes.
        unless_closed(&mut self.conn, &mut self.hung_up, Some(&client), waited)
            .await?
            .done()?;
        Ok(Value::Integer(count(hub)))
    }

    // WAITAOF numlocal numreplicas timeout
    async fn handle_waitaof(&mut self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(3)?;
        // Checked in Redis' order: the arguments, then the role, then the
        // AOF.
        let num_local = parse_whole(&args[0]).ok_or(RedisError::InvalidInteger)?;
        if !(0..=1).contains(&num_local) {
            bail!("ERR value is out of range, value must between 0 and 1");
        }
        let num_local = usize::from(num_local == 1);
        let num_replicas = parse_whole(&args[1])
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(RedisError::NotPositive)?;
        let wait = args.bulk(2)?.parse::<XReadBlockType>()?;
        if !self.config.role.is_leader() {
            bail!(
                "ERR WAITAOF cannot be used with replica instances. Please also note that writes \
                 to replicas are just local and are not propagated."
            );
        }
        let aof = self.config.aof.clone();
        if num_local == 1 && aof.is_none() {
            bail!("ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.");
        }
        let hub = Rc::clone(&self.config.replication);
        // This client's writes must be fsynced, not later ones.
        let fsynced = FsyncedCounts {
            aof,
            hub,
            target: self.log.write_offset,
        };
        let enough = move |fsynced: &FsyncedCounts| {
            fsynced.local() >= num_local && fsynced.replicas() >= num_replicas
        };
        // Inside EXEC, as in Redis, report the counts without waiting.
        if self.in_exec || enough(&fsynced) {
            return Ok(fsynced.reply());
        }

        fsynced
            .hub
            .publish(b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n");
        let satisfied = async {
            loop {
                // Enabled before the check, as the fsync thread may fsync
                // in between.
                let next_fsync = fsynced.aof.as_ref().map(|aof| aof.next_fsync());
                tokio::pin!(next_fsync);
                if let Some(next_fsync) = next_fsync.as_mut().as_pin_mut() {
                    next_fsync.enable();
                }
                if enough(&fsynced) {
                    return;
                }
                let fsync = async {
                    match next_fsync.as_mut().as_pin_mut() {
                        Some(next_fsync) => next_fsync.await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    () = fsynced.hub.ack_received() => {}
                    () = fsync => {}
                }
            }
        };
        let waited = async {
            match wait {
                XReadBlockType::Wait(limit) => {
                    let _ = timeout(limit, satisfied).await;
                }
                // A timeout of 0 waits forever, as in Redis.
                XReadBlockType::WaitIndefinitely | XReadBlockType::NoWait => satisfied.await,
            }
        };
        let client = Rc::clone(&self.client);
        // Satisfied before a `CLIENT UNBLOCK` runs, the wait counts as
        // served, as for `WAIT`.
        let ready = fsynced.clone();
        client.set_ready_check(Box::new(move || enough(&ready)));
        // Unblocked, it replies as when its timeout passes.
        unless_closed(&mut self.conn, &mut self.hung_up, Some(&client), waited)
            .await?
            .done()?;
        Ok(fsynced.reply())
    }

    // XLEN key
    fn handle_xlen(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(1)?;
        Ok(Value::Integer(self.store().xlen(args.bulk(0)?)?))
    }

    // XRANGE key start end [COUNT count]
    // XREVRANGE key end start [COUNT count] (`rev`)
    fn handle_xrange(&self, args: &[Bytes], rev: bool) -> Result<Value> {
        args.min_len(3)?;
        let key = args.bulk(0)?;
        let (start, end) = if rev {
            (args.bulk(2)?, args.bulk(1)?)
        } else {
            (args.bulk(1)?, args.bulk(2)?)
        };
        // Checked in Redis's order: the range, then COUNT, then the key.
        let (start, end) = StreamEntryId::parse_range(start, end)?;
        let count = parse_range_count(&args.bulks_from(3)?)?;

        let entries = self.store().stream_range(key, start, end, rev, count)?;
        Ok(match entries {
            // An empty range, or a missing key, is an empty array, as in
            // Redis, but `COUNT 0` on a stream is a null array.
            None => Value::Array(Vec::new()),
            Some(_) if count == Some(0) => Value::NullArray,
            Some(entries) => Value::Array(build_stream_entry_list(&entries)),
        })
    }

    // XREAD [COUNT count] [MAXCOUNT maxcount] [MAXSIZE maxsize]
    //       [BLOCK milliseconds] STREAMS key [key ...] id [id ...]
    async fn handle_xread(&mut self, args: &[Bytes]) -> Result<Value> {
        args.min_len(3)?;

        let mut args_iter = args.iter();
        let mut block_option = XReadBlockType::NoWait;
        let mut limits = XReadLimits::default();

        // As in Redis's `xreadCommand`, the options come in any order before
        // `STREAMS`, the last of a repeated option wins, each value is
        // checked as it is read, and an option with nothing after it is not
        // the option but an unknown word. `XREADGROUP`'s options are
        // refused by name, `NOACK` even as the last word and `GROUP` only
        // with two words after it.
        loop {
            let Some(word) = args_iter.next() else {
                bail!(RedisError::SyntaxError)
            };
            let more = args_iter.len();
            if is_option(word, b"streams") && more > 0 {
                break;
            }
            if is_option(word, b"noack") {
                bail!(RedisError::XReadGroupOnly("NOACK"))
            }
            if is_option(word, b"group") && more >= 2 {
                bail!(RedisError::XReadGroupOnly("GROUP"))
            }
            if is_option(word, b"claim") && more > 0 {
                bail!(RedisError::XReadGroupOnly("CLAIM"))
            }
            let value = match args_iter.next() {
                Some(value)
                    if [&b"block"[..], b"count", b"maxcount", b"maxsize"]
                        .iter()
                        .any(|name| is_option(word, name)) =>
                {
                    value
                }
                _ => bail!(RedisError::SyntaxError),
            };
            // Bytes that are not UTF-8 are not a number either.
            let value = std::str::from_utf8(value).ok();
            if is_option(word, b"block") {
                block_option = value.ok_or(RedisError::TimeoutNotInteger)?.parse()?;
                continue;
            }
            let n = value
                .and_then(string2ll)
                .ok_or(RedisError::InvalidInteger)?;
            // A limit too large for a `usize` is as good as none.
            let positive = (n > 0).then(|| usize::try_from(n).unwrap_or(usize::MAX));
            if is_option(word, b"count") {
                // Redis reads a count below 1 as no limit.
                limits.count = positive;
            } else if is_option(word, b"maxcount") {
                limits.max_count = Some(positive.ok_or(RedisError::MaxCountNotPositive)?);
            } else {
                limits.max_size = Some(positive.ok_or(RedisError::MaxSizeNotPositive)?);
            }
        }

        if self.in_exec {
            block_option = XReadBlockType::NoWait;
        }

        let stream_args = args_iter.collect::<Vec<_>>();
        if stream_args.len() % 2 != 0 {
            bail!(RedisError::UnbalancedXRead)
        }

        // `MAXCOUNT` caps the whole reply, so it may not be below the cap on
        // each stream.
        if let (Some(max_count), Some(count)) = (limits.max_count, limits.count) {
            if max_count < count {
                bail!(RedisError::MaxCountBelowCount)
            }
        }

        let mid = stream_args.len() / 2;
        let stream_keys = &stream_args[..mid];
        let start_ids = &stream_args[mid..];

        let streams: Vec<(&str, &str)> = stream_keys
            .iter()
            .zip(start_ids)
            .map(|(key, id)| Ok((arg_str(key)?, arg_str(id)?)))
            .collect::<Result<_>>()?;

        let dbs = Rc::clone(&self.config.dbs);
        let store = dbs.db(self.db_index());
        let client = Rc::clone(&self.client);
        let ready_check = stream_ready_check(&dbs, self.db_index(), &client);
        // Send the `DEL`s for streams found expired before each wait.
        let read = store.read_streams_blocking(
            &streams,
            block_option,
            limits,
            self.log.before_wait(&self.config),
            ready_check,
        );
        let entries = unless_closed(&mut self.conn, &mut self.hung_up, Some(&client), read).await?;
        // Also for a read that fails once woken, such as with `WRONGTYPE`.
        self.log.settle_wait(&self.config);
        let entries = entries.done()?.transpose()?.unwrap_or_default();

        if entries.is_empty() {
            Ok(Value::NullArray)
        } else {
            let values = entries
                .iter()
                .map(|(key, stream)| {
                    Value::Array(vec![
                        Value::Bulk((*key).to_string()),
                        Value::Array(build_stream_entry_list(stream)),
                    ])
                })
                .collect();
            Ok(Value::Array(values))
        }
    }

    // ZCARD key
    fn handle_zcard(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(1)?;
        Ok(Value::Integer(self.store().zcard(args.bulk(0)?)?))
    }

    // ZRANGE key start stop
    fn handle_zrange(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(3)?;
        let key = args.bulk(0)?;
        let start = args.bulk(1)?.parse::<i64>()?;
        let stop = args.bulk(2)?.parse::<i64>()?;

        Ok(Value::Array(
            self.store()
                .zrange(key, start, stop)?
                .into_iter()
                .map(Value::Bulk)
                .collect(),
        ))
    }

    // ZRANK key member
    fn handle_zrank(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(2)?;
        match self.store().zrank(args.bulk(0)?, args.bulk(1)?)? {
            Some(rank) => Ok(Value::Integer(rank)),
            None => Ok(Value::Null),
        }
    }

    // ZSCORE key member
    fn handle_zscore(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(2)?;
        match self.store().zscore(args.bulk(0)?, args.bulk(1)?)? {
            Some(score) => Ok(Value::Bulk(d2string(score))),
            None => Ok(Value::Null),
        }
    }

    // GEODIST key member1 member2 [M | KM | FT | MI]
    fn handle_geodist(&self, args: &[Bytes]) -> Result<Value> {
        args.min_len(3)?;
        // As in Redis, the unit is checked before the key is looked up.
        let meters_per_unit = match &args[3..] {
            [] => 1.0,
            [unit] => unit_in_meters(unit)?,
            _ => bail!(RedisError::SyntaxError),
        };
        let distance = self
            .store()
            .geodist(args.bulk(0)?, args.bulk(1)?, args.bulk(2)?)?;
        match distance {
            Some(d) => Ok(Value::Bulk(fixed4(d / meters_per_unit))),
            None => Ok(Value::Null),
        }
    }

    // GEOPOS key [member [member ...]]
    fn handle_geopos(&self, args: &[Bytes]) -> Result<Value> {
        let key = args.bulk(0)?;
        let members = args.bulks_from(1)?;
        let positions = self.store().geopos(key, &members)?;

        let result = positions
            .into_iter()
            .map(|pos| match pos {
                Some((lat, lon)) => {
                    Value::Array(vec![Value::Bulk(d2string(lon)), Value::Bulk(d2string(lat))])
                }
                None => Value::NullArray,
            })
            .collect();

        Ok(Value::Array(result))
    }

    // GEOSEARCH key <FROMLONLAT longitude latitude> <BYRADIUS radius <M | KM |FT | MI>>
    fn handle_geosearch(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(7)?;
        let key = args.bulk(0)?;
        let from_lon = args.bulk(2)?.parse::<f64>()?;
        let from_lat = args.bulk(3)?.parse::<f64>()?;
        let radius = args.bulk(5)?.parse::<f64>()?;
        let radius_m = radius * unit_in_meters(&args[6])?;

        let results = self.store().geosearch(key, from_lon, from_lat, radius_m)?;

        Ok(Value::Array(results.into_iter().map(Value::Bulk).collect()))
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.clear_watches();
        self.config.clients.remove(self.client.id);
    }
}

/// The meters in a distance unit, named case-insensitively, with Redis'
/// factors.
fn unit_in_meters(unit: &[u8]) -> Result<f64> {
    Ok(match unit.to_ascii_lowercase().as_slice() {
        b"m" => 1.0,
        b"km" => 1000.0,
        b"ft" => 0.3048,
        b"mi" => 1609.34,
        _ => bail!(RedisError::UnsupportedUnit),
    })
}

fn build_stream_entry_list(entries: &StreamValue) -> Vec<Value> {
    entries
        .iter()
        .map(|(id, fields)| {
            let field_values = fields
                .iter()
                .flat_map(|(field, value)| {
                    vec![Value::Bulk(field.to_string()), Value::Bulk(value.clone())]
                })
                .collect();
            Value::Array(vec![
                Value::Bulk(id.to_string()),
                Value::Array(field_values),
            ])
        })
        .collect()
}

/// Send what earlier work left to propagate, such as an element a
/// cancelled `BLPOP` put back while its client yields (see
/// [`Server::propagate_returns`]), before a snapshot that holds it is
/// taken, as for an AOF rewrite.
pub(super) fn propagate_pending(config: &Config) {
    Log::default().propagate(config, None);
}

/// # Errors
/// Returns `UnknownCommand` if the name is not a supported command.
pub fn extract_command(request: &Request) -> Result<Command> {
    let name = std::str::from_utf8(request.name()).ok();
    if let Some(command) = name.and_then(|name| Command::from_str(name).ok()) {
        return Ok(command);
    }
    let quoted = QuotedArgs(request.args().iter().map(|arg| quotable(arg)).collect());
    bail!(RedisError::UnknownCommand(quotable(request.name()), quoted))
}

/// The key of a `GET` request.
fn get_key(request: &Request) -> Option<&str> {
    match request.args() {
        [key] if request.name().eq_ignore_ascii_case(b"GET") => std::str::from_utf8(key).ok(),
        _ => None,
    }
}

/// What `WAITAOF` counts: whether this server, and how many of its
/// replicas, fsynced their AOF up to `target`.
#[derive(Clone)]
struct FsyncedCounts {
    aof: Option<Rc<AofWriter>>,
    hub: Rc<ReplicationHub>,
    target: usize,
}

impl FsyncedCounts {
    /// 1 if this server's AOF is fsynced up to the target. Without an AOF
    /// it is 0, as Redis' fsynced offset is then -1.
    fn local(&self) -> usize {
        usize::from(
            self.aof
                .as_ref()
                .is_some_and(|aof| aof.fsynced_offset() >= self.target),
        )
    }

    fn replicas(&self) -> usize {
        self.hub.num_aof_acked(self.target)
    }

    /// `WAITAOF`'s reply: the local count, then the replicas'.
    fn reply(&self) -> Value {
        let count = |n: usize| Value::Integer(i64::try_from(n).unwrap_or(i64::MAX));
        Value::Array(vec![count(self.local()), count(self.replicas())])
    }
}

/// A whole number as Redis' `string2ll` reads one.
fn parse_whole(arg: &[u8]) -> Option<i64> {
    std::str::from_utf8(arg).ok().and_then(string2ll)
}

/// The keys and timeout, in seconds, of `BLPOP key [key ...] timeout`.
fn blpop_args(args: &[Bytes]) -> Result<(Vec<&str>, f64)> {
    args.min_len(2)?;
    let timeout = args.bulk(args.len() - 1)?.parse::<f64>()?;
    // Checked in Redis' order.
    if timeout.is_nan() {
        bail!("ERR timeout is not a float or out of range");
    }
    #[allow(clippy::cast_precision_loss)]
    if timeout * 1000.0 > i64::MAX as f64 {
        bail!("ERR timeout is out of range");
    }
    if timeout < 0.0 {
        bail!("ERR timeout is negative");
    }
    let keys = args[..args.len() - 1]
        .iter()
        .map(arg_str)
        .collect::<Result<_>>()?;
    Ok((keys, timeout))
}

/// The members `ZADD` or `GEOADD` may touch under NX or XX, which the
/// caller has checked are not both given.
fn zadd_only(nx: bool, xx: bool) -> ZAddOnly {
    if nx {
        ZAddOnly::New
    } else if xx {
        ZAddOnly::Existing
    } else {
        ZAddOnly::Any
    }
}

/// The command `name` with `args` as received, but for the argument at
/// each index in `replace`, RESP-encoded.
fn rewritten_frame(name: &[u8], args: &[Bytes], replace: &[(usize, &str)]) -> Vec<u8> {
    let mut parts = Vec::with_capacity(args.len() + 1);
    parts.push(Value::BufBulk(name.to_vec()));
    parts.extend(args.iter().enumerate().map(|(i, arg)| {
        let arg = replace
            .iter()
            .find(|&&(at, _)| at == i)
            .map_or(&arg[..], |(_, new)| new.as_bytes());
        Value::BufBulk(arg.to_vec())
    }));
    let mut frame = Vec::new();
    encode_into(&Value::Array(parts), &mut frame);
    frame
}

/// The `~ threshold` ending at `trim_arg`, the threshold's index,
/// rewritten as `= exact`, as Redis propagates a `~` trim: an exact trim to
/// what this one left, which a replica or the AOF repeats however its
/// chunks fall.
fn exact_trim(trim_arg: usize, trimmed: &Trimmed) -> [(usize, &str); 2] {
    [(trim_arg - 1, "="), (trim_arg, trimmed.threshold.as_str())]
}

/// `XCFGSET`'s parameters, after the key, as Redis' `xcfgsetCommand`
/// parses them: `IDMP-DURATION` and `IDMP-MAXSIZE`, each at most once.
fn parse_xcfgset(params: &[&str]) -> Result<(Option<u64>, Option<u64>)> {
    let (mut duration, mut max_size) = (None, None);
    let mut rest = params;
    while let Some((&name, after)) = rest.split_first() {
        // Redis compares the name as a C string, which ends at a NUL.
        let name = until_nul(name);
        let Some((&value, after)) = after.split_first() else {
            bail!(RedisError::SyntaxError)
        };
        let (slot, given_twice, range, out_of_range) = if name.eq_ignore_ascii_case("idmp-duration")
        {
            (
                &mut duration,
                "IDMP-DURATION",
                idmp::DURATION_RANGE,
                RedisError::IdmpDurationRange,
            )
        } else if name.eq_ignore_ascii_case("idmp-maxsize") {
            (
                &mut max_size,
                "IDMP-MAXSIZE",
                idmp::MAX_SIZE_RANGE,
                RedisError::IdmpMaxSizeRange,
            )
        } else {
            bail!(RedisError::SyntaxError)
        };
        if slot.is_some() {
            bail!(RedisError::XCfgSetGivenTwice(given_twice));
        }
        let n = string2ll(value).ok_or(RedisError::InvalidInteger)?;
        match u64::try_from(n) {
            Ok(n) if range.contains(&n) => *slot = Some(n),
            _ => bail!(out_of_range),
        }
        rest = after;
    }
    if duration.is_none() && max_size.is_none() {
        bail!(RedisError::XCfgSetWithoutParameter);
    }
    Ok((duration, max_size))
}

/// Run `command`, a command's future, at one time, as Redis runs each
/// command at its `commandTimeSnapshot`: the store's time is set while it
/// is polled, and restored when it yields, so other clients run at their
/// own. A command that blocks, if `rerun`, takes a new time each time it
/// wakes, as Redis takes one each time it runs a blocked command again;
/// any other keeps the time it began at, as an `EXEC` does for the
/// commands in it.
async fn at_command_time<F: Future>(store: &Store, rerun: bool, command: F) -> F::Output {
    let mut command = std::pin::pin!(command);
    let mut began = None;
    poll_fn(|cx| {
        let time = match began {
            Some(time) if !rerun => time,
            _ => Store::clock_ms(),
        };
        began = Some(time);
        let _restore = RestoreTime(store, store.set_command_time(Some(time)));
        command.as_mut().poll(cx)
    })
    .await
}

/// How long a command ran, as Redis times it in `call()`: only while it
/// runs, not while it waits.
struct Timing {
    /// The time spent running, summed over every time it was polled.
    busy: Duration,
    /// How long it ran the last time it was polled, when it ended.
    last: Duration,
    /// Whether it waited, as for a blocked command.
    blocked: bool,
}

/// Run `command`, timing it. A run that marks `accepted` counts only from
/// then, not the checks before it. Each run that ends waiting is noted in
/// the latency monitor at once as `event`, as Redis' `call()` notes every
/// run of a command, including one that blocks again after it wakes.
async fn timed<F: Future>(
    command: F,
    latency: &Latency,
    accepted: &Cell<Option<std::time::Instant>>,
    event: Option<&'static str>,
) -> (F::Output, Timing) {
    let mut command = std::pin::pin!(command);
    let mut timing = Timing {
        busy: Duration::ZERO,
        last: Duration::ZERO,
        blocked: false,
    };
    let output = poll_fn(|cx| {
        // An enclosing `EXEC`'s mark is set aside while a command in it runs.
        let outer = accepted.take();
        let start = std::time::Instant::now();
        let poll = command.as_mut().poll(cx);
        let mine = accepted.replace(outer);
        let spent = mine.map_or(start, |at| at.max(start)).elapsed();
        timing.busy += spent;
        timing.last = spent;
        if poll.is_pending() {
            if let Some(event) = event {
                latency.add_sample_if_needed(event, spent);
            }
            timing.blocked = true;
        }
        poll
    })
    .await;
    (output, timing)
}

/// The command or subcommand `command` with `args` runs, whose flags hold.
fn running_spec(command: Command, args: &[Bytes]) -> &'static CommandSpec {
    let spec = command.spec();
    args.first()
        .and_then(|name| spec.subcommand(name))
        .unwrap_or(spec)
}

/// The latency monitor's event for a command, as Redis' `call()` names it.
fn latency_event(spec: &CommandSpec) -> &'static str {
    if spec.has_flag("fast") {
        "fast-command"
    } else {
        "command"
    }
}

/// Puts the store's time back when dropped, so a command that panics does
/// not leave its time set for whatever runs next.
struct RestoreTime<'a>(&'a Store, Option<std::num::NonZeroU64>);

impl Drop for RestoreTime<'_> {
    fn drop(&mut self) {
        self.0.set_command_time(self.1);
    }
}

/// `DEL key [key ...]`, RESP-encoded.
fn del_frame<'a>(keys: impl IntoIterator<Item = &'a String>) -> Vec<u8> {
    let parts = std::iter::once("DEL")
        .chain(keys.into_iter().map(String::as_str))
        .map(|part| Value::Bulk(part.to_owned()))
        .collect();
    Value::Array(parts).encode()
}

/// `LPOP key`, RESP-encoded.
fn lpop_frame(key: &str) -> Vec<u8> {
    format!("*2\r\n$4\r\nLPOP\r\n${}\r\n{key}\r\n", key.len()).into_bytes()
}

/// A list change made for a `BLPOP`, RESP-encoded.
fn list_effect_frame(effect: &ListEffect) -> Vec<u8> {
    match effect {
        ListEffect::Popped(key) => lpop_frame(key),
        ListEffect::Returned {
            key,
            replaced,
            head,
            expiry,
        } => {
            // Replicas hold the same list: the elements replaced come off
            // its head and go back with those put back among them. `LPUSH`
            // puts its last argument first, so they go in reverse.
            let push = ["LPUSH", key]
                .into_iter()
                .chain(head.iter().rev().map(String::as_str))
                .map(|part| Value::Bulk(part.to_owned()))
                .collect();
            let push = Value::Array(push).encode();
            if *replaced == 0 && expiry.is_none() {
                return push;
            }
            // Inside `MULTI` and `EXEC`, as Redis wraps what must apply as
            // one: an AOF cut between them is reverted on load, rather than
            // losing the elements replaced, or keeping a list created again
            // without its expiry.
            let mut frame = Value::Array(vec![Value::Bulk("MULTI".into())]).encode();
            if *replaced > 0 {
                let pop = ["LPOP", key, &replaced.to_string()]
                    .map(|part| Value::Bulk(part.to_owned()))
                    .into();
                frame.extend(Value::Array(pop).encode());
            }
            frame.extend(push);
            if let Some(expiry) = expiry {
                let expire = ["PEXPIREAT", key, &expiry.to_string()]
                    .map(|part| Value::Bulk(part.to_owned()))
                    .into();
                frame.extend(Value::Array(expire).encode());
            }
            frame.extend(Value::Array(vec![Value::Bulk("EXEC".into())]).encode());
            frame
        }
    }
}

/// Read the words of `args` from `from` on that name one of `options`, as
/// ZADD and GEOADD read their flags. Returns which were given, and the
/// index of the first word that is not one.
fn leading_options<const N: usize>(
    args: &[Bytes],
    from: usize,
    options: [&str; N],
) -> ([bool; N], usize) {
    let mut given = [false; N];
    let mut next = from;
    while let Some(i) = args.get(next).and_then(|word| {
        options
            .iter()
            .position(|option| is_option(word, option.as_bytes()))
    }) {
        given[i] = true;
        next += 1;
    }
    (given, next)
}

// ECHO message
/// A `SCAN` cursor, read as Redis' `string2ull`: an integer that is not
/// negative, or else what C's `strtoull` reads from the whole of `arg`,
/// which allows leading spaces and a sign, a minus wrapping around.
fn parse_cursor(arg: &[u8]) -> Option<u64> {
    // As C strings, which Redis parses, end at a NUL.
    let text = std::str::from_utf8(bytes_until_nul(arg)).ok()?;
    if let Some(n) = crate::data::string2ll(text) {
        return u64::try_from(n).ok();
    }
    let text = text.trim_start_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r']);
    let (negative, digits) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n = digits.parse::<u64>().ok()?;
    Some(if negative { n.wrapping_neg() } else { n })
}

/// `bytes` up to its first NUL, as a C string reads it.
fn bytes_until_nul(bytes: &[u8]) -> &[u8] {
    bytes
        .iter()
        .position(|&b| b == 0)
        .map_or(bytes, |end| &bytes[..end])
}

/// `OBJECT HELP`'s reply, as Redis words it.
fn object_help() -> Value {
    Value::Array(
        [
            "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "ENCODING <key>",
            "    Return the kind of internal representation used in order to store the value",
            "    associated with a <key>.",
            "FREQ <key>",
            "    Return the access frequency index of the <key>. The returned integer is",
            "    proportional to the logarithm of the recent access frequency of the key.",
            "IDLETIME <key>",
            "    Return the idle time of the <key>, that is the approximated number of",
            "    seconds elapsed since the last access to the key.",
            "REFCOUNT <key>",
            "    Return the number of references of the value associated with the specified",
            "    <key>.",
            "HELP",
            "    Print this help.",
        ]
        .into_iter()
        .map(|line| Value::String(line.to_owned()))
        .collect(),
    )
}

fn handle_echo(args: &[Bytes]) -> Result<Value> {
    args.exact_len(1)?;
    Ok(Value::BufBulk(args[0].to_vec()))
}

/// A database index argument, read as Redis' `getIntFromObjectOrReply`
/// does: an `int`, or the error it replies, which is `message` if given.
fn parse_db_index(arg: &[u8], message: Option<&str>) -> Result<i32> {
    let error = |default: String| match message {
        Some(message) => anyhow::anyhow!("ERR {message}"),
        None => anyhow::anyhow!(default),
    };
    let value = std::str::from_utf8(arg)
        .ok()
        .and_then(string2ll)
        .ok_or_else(|| error(RedisError::InvalidInteger.to_string()))?;
    i32::try_from(value).map_err(|_| {
        error(format!(
            "ERR value is out of range, value must between {} and {}",
            i32::MIN,
            i32::MAX
        ))
    })
}

/// Command handlers shared between `Server`, `Follower` and the AOF load.
pub(crate) trait StoreCommands {
    /// Every database of the server.
    fn dbs(&self) -> &Databases;

    /// The database commands run in.
    fn db_index(&self) -> usize;

    /// Make database `db` the one commands run in.
    fn select(&self, db: usize);

    /// After a `FLUSHALL` applied from the leader's stream, as Redis'
    /// `flushAllDataAndResetRDB`, stop a save under way. Nothing to do
    /// by default, as while the AOF loads.
    fn flushed_all(&self) {}

    /// The database commands run in.
    fn store(&self) -> &Store {
        self.dbs().db(self.db_index())
    }

    /// The database a client's index names, if the server has it, as
    /// Redis' `selectDb` checks it.
    fn db_at(&self, index: i32) -> Option<usize> {
        usize::try_from(index)
            .ok()
            .filter(|&index| index < self.dbs().len())
    }

    // SELECT index
    fn handle_select(&self, args: &[Bytes]) -> Result<()> {
        args.exact_len(1)?;
        let index = parse_db_index(&args[0], None)?;
        let db = self.db_at(index).context("ERR DB index is out of range")?;
        self.select(db);
        Ok(())
    }

    // SWAPDB index1 index2
    fn handle_swapdb(&self, args: &[Bytes]) -> Result<()> {
        args.exact_len(2)?;
        let first = parse_db_index(&args[0], Some("invalid first DB index"))?;
        let second = parse_db_index(&args[1], Some("invalid second DB index"))?;
        let (Some(first), Some(second)) = (self.db_at(first), self.db_at(second)) else {
            bail!("ERR DB index is out of range");
        };
        self.dbs().swap(first, second);
        Ok(())
    }

    // MOVE key db: whether it moved the key.
    fn handle_move(&self, args: &[Bytes]) -> Result<bool> {
        args.exact_len(2)?;
        let key = args.bulk(0)?;
        // Checked in Redis' order: the index, then whether it is this one.
        let index = parse_db_index(&args[1], None)?;
        let db = self.db_at(index).context("ERR DB index is out of range")?;
        if db == self.db_index() {
            bail!("ERR source and destination objects are the same");
        }
        Ok(self.store().move_to(key, self.dbs().db(db)))
    }

    // FLUSHALL [ASYNC | SYNC]
    fn handle_flushall(&self, args: &[Bytes]) -> Result<Value> {
        self.dbs().flush(flush_lazily(args)?);
        Ok(Value::String("OK".into()))
    }

    // FLUSHDB [ASYNC | SYNC]
    fn handle_flushdb(&self, args: &[Bytes]) -> Result<Value> {
        if flush_lazily(args)? {
            self.store().flush_async();
        } else {
            self.store().flush();
        }
        Ok(Value::String("OK".into()))
    }

    // RENAME key newkey, or with `nx` RENAMENX key newkey. The reply, and
    // whether the key moved, which only then is propagated.
    fn handle_rename(&self, args: &[Bytes], nx: bool) -> Result<(Value, bool)> {
        args.exact_len(2)?;
        let moved = self.store().rename(args.bulk(0)?, args.bulk(1)?, nx)?;
        let reply = if nx {
            Value::Integer(i64::from(moved))
        } else {
            Value::String("OK".into())
        };
        Ok((reply, moved))
    }

    // COPY source destination [DB destination-db] [REPLACE]. The reply,
    // and whether it copied, which only then is propagated.
    fn handle_copy(&self, args: &[Bytes]) -> Result<(Value, bool)> {
        args.min_len(2)?;
        let (from, to) = (args.bulk(0)?, args.bulk(1)?);
        let mut replace = false;
        let mut db = None;
        let mut i = 2;
        while i < args.len() {
            if is_option(&args[i], b"replace") {
                replace = true;
            } else if is_option(&args[i], b"db") && i + 1 < args.len() {
                // Checked at once, as Redis selects each one as it reads it.
                let index = parse_db_index(&args[i + 1], None)?;
                db = Some(self.db_at(index).context("ERR DB index is out of range")?);
                i += 1;
            } else {
                bail!(RedisError::SyntaxError);
            }
            i += 1;
        }
        let selected = self.db_index();
        let db = db.unwrap_or(selected);
        if from == to && db == selected {
            bail!("ERR source and destination objects are the same");
        }
        let copied = self.store().copy(from, self.dbs().db(db), to, replace);
        Ok((Value::Integer(i64::from(copied)), copied))
    }

    // DEL key [key ...]
    fn handle_del(&self, args: &[Bytes]) -> Result<Value> {
        args.min_len(1)?;
        let keys = args.iter().map(arg_str).collect::<Result<Vec<_>>>()?;
        let removed = self.store().del(&keys);
        Ok(Value::Integer(i64::try_from(removed).unwrap_or(i64::MAX)))
    }

    // XADD or XTRIM: the reply, and what to propagate.
    fn handle_stream_write(
        &self,
        command: Command,
        args: &[Bytes],
        obey: bool,
    ) -> Result<(Value, Option<Vec<u8>>)> {
        if command == Command::XAdd {
            self.handle_xadd(args, obey)
        } else {
            self.handle_xtrim(args, obey)
        }
    }

    // XADD key [NOMKSTREAM] [KEEPREF | DELREF | ACKED]
    //   [IDMPAUTO pid | IDMP pid iid]
    //   [MAXLEN | MINID [= | ~] threshold [LIMIT count]] <* | id>
    //   field value [field value ...]
    //
    // The reply, and what to propagate. `obey` is for a command from the
    // leader or the AOF.
    fn handle_xadd(&self, args: &[Bytes], obey: bool) -> Result<(Value, Option<Vec<u8>>)> {
        // Redis checks the argument count first, then the options and the
        // ID, then that fields and values pair up, then `0-0`, and only
        // then the key's type.
        args.min_len(4)?;
        let args_str = args.bulks_from(0)?;
        let key = args_str[0];
        let parsed = AddTrimArgs::parse(&args_str, true, obey)?;
        let fields = args_str.get(parsed.id_pos + 1..).unwrap_or_default();
        let entry_id = match parsed.id {
            Some(id) if fields.len() >= 2 && fields.len() % 2 == 0 => id,
            _ => bail!(RedisError::InvalidArgument),
        };
        if entry_id.is_zero() {
            bail!(RedisError::XAddIdTooSmall)
        }
        let values = fields
            .chunks(2)
            .map(|pair| (pair[0].into(), pair[1].to_string()))
            .collect();
        let auto_iid;
        let idmp = match &parsed.idmp {
            Some(IdmpArg {
                pid,
                iid: Some(iid),
            }) => Some((pid.as_bytes(), iid.as_bytes())),
            Some(IdmpArg { pid, iid: None }) => {
                auto_iid = idmp::auto_iid(
                    fields
                        .chunks(2)
                        .map(|pair| (pair[0].as_bytes(), pair[1].as_bytes())),
                );
                Some((pid.as_bytes(), &auto_iid[..]))
            }
            None => None,
        };

        // The leader propagates an entry it appended, with its ID, which a
        // replica or the AOF must then append too, even if the stream is
        // missing there, as after it expired by the replica's clock. A
        // Redis leader also propagates a duplicate, with `*`, which
        // `xadd_with` then applies as a duplicate.
        let no_mkstream = parsed.no_mkstream && !obey;
        let trim = parsed.trim.as_ref();
        let (id, trimmed) =
            match self
                .store()
                .xadd_with(key, entry_id, values, no_mkstream, trim, idmp)?
            {
                None => return Ok((Value::Null, None)),
                Some(XAdded::New { id, trimmed }) => (id, trimmed),
                // Unlike Redis, which propagates a duplicate as it came,
                // with `*`, nothing is propagated, so replicas do not count
                // it in their duplicates.
                Some(XAdded::Duplicate(id)) => return Ok((Value::Bulk(id.to_string()), None)),
            };
        let id = id.to_string();
        // An obeyed write is not propagated again, so needs no frame.
        if obey {
            return Ok((Value::Bulk(id), None));
        }
        // Replicas store the ID generated here, not their own. `IDMP` and
        // `IDMPAUTO` stay, so they record the IID too.
        let mut replace = vec![(parsed.id_pos, id.as_str())];
        if let (Some(trim), Some(trimmed)) = (trim, &trimmed) {
            if trim.approx {
                replace.extend(exact_trim(parsed.trim_arg, trimmed));
            }
        }
        let frame = rewritten_frame(b"XADD", args, &replace);
        Ok((Value::Bulk(id), Some(frame)))
    }

    // XCFGSET key [IDMP-DURATION duration] [IDMP-MAXSIZE maxsize]
    //
    // Whether anything changed, which is all that is propagated.
    fn handle_xcfgset(&self, args: &[Bytes]) -> Result<bool> {
        let key = args.bulk(0)?;
        let params = args.bulks_from(1).and_then(|params| parse_xcfgset(&params));
        self.store().xcfgset(key, params)
    }

    // XTRIM key [KEEPREF | DELREF | ACKED]
    //   MAXLEN | MINID [= | ~] threshold [LIMIT count]
    //
    // The reply, and what to propagate: nothing if nothing was removed.
    fn handle_xtrim(&self, args: &[Bytes], obey: bool) -> Result<(Value, Option<Vec<u8>>)> {
        args.min_len(3)?;
        let args_str = args.bulks_from(0)?;
        let parsed = AddTrimArgs::parse(&args_str, false, obey)?;
        let Some(trim) = parsed.trim else {
            bail!(RedisError::XTrimWithoutStrategy)
        };
        let trimmed = self.store().xtrim(args_str[0], &trim)?;
        // An obeyed write is not propagated again, so needs no frame.
        let frame = (trimmed.deleted > 0 && !obey).then(|| {
            let replace = if trim.approx {
                exact_trim(parsed.trim_arg, &trimmed).to_vec()
            } else {
                Vec::new()
            };
            rewritten_frame(b"XTRIM", args, &replace)
        });
        Ok((Value::Integer(i64::try_from(trimmed.deleted)?), frame))
    }

    // RPUSH key element [element ...]
    fn handle_rpush(&self, args: &[Bytes]) -> Result<Value> {
        args.min_len(2)?;
        let key = args.bulk(0)?;
        let elements = args.bulks_from(1)?;
        let count = self.store().rpush(key, &elements)?;
        Ok(Value::Integer(count))
    }

    // LPOP key [count]
    fn handle_lpop(&self, args: &[Bytes]) -> Result<Value> {
        let key = args.bulk(0)?;
        let count = match args.get(1) {
            Some(arg) => Some(
                std::str::from_utf8(arg)
                    .ok()
                    .and_then(string2ll)
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or(RedisError::NotPositive)?,
            ),
            None => None,
        };

        let mut elements = self.store().lpop(key, count.unwrap_or(1))?;

        // A list is never empty, so popping nothing means there is no
        // list, unless the count was zero.
        Ok(match count {
            None => elements.pop().map_or(Value::Null, Value::Bulk),
            Some(0) if self.store().exists(&[key]) > 0 => Value::Array(Vec::new()),
            Some(_) if elements.is_empty() => Value::NullArray,
            Some(_) => Value::Array(elements.into_iter().map(Value::Bulk).collect()),
        })
    }

    // LPUSH key element [element ...]
    fn handle_lpush(&self, args: &[Bytes]) -> Result<Value> {
        args.min_len(2)?;
        let key = args.bulk(0)?;
        let elements = args.bulks_from(1)?;
        let count = self.store().lpush(key, &elements)?;
        Ok(Value::Integer(count))
    }

    // BLPOP key [key ...] timeout
    /// `BLPOP` without waiting: pop from the first non-empty list, if any.
    fn blpop_now(&self, args: &[Bytes]) -> Result<Option<(String, String)>> {
        let (keys, _) = blpop_args(args)?;
        self.pop_first(keys)
    }

    /// Pop from the first of `keys` that holds a non-empty list, if any.
    fn pop_first(&self, keys: Vec<&str>) -> Result<Option<(String, String)>> {
        for key in keys {
            if let Some(value) = self.store().lpop(key, 1)?.pop() {
                return Ok(Some((key.to_owned(), value)));
            }
        }
        Ok(None)
    }

    // ZADD key [NX | XX] [GT | LT] [CH] [INCR] score member [score member ...]
    //
    // The reply, and whether a member was added or its score changed.
    fn handle_zadd(&self, args: &[Bytes]) -> Result<(Value, bool)> {
        let key = args.bulk(0)?;
        let ([nx, xx, gt, lt, ch, incr], first) =
            leading_options(args, 1, ["nx", "xx", "gt", "lt", "ch", "incr"]);
        // Checked in Redis' order: the pairs, the options, then the scores.
        let pairs = &args[first..];
        if pairs.is_empty() || !pairs.len().is_multiple_of(2) {
            bail!(RedisError::SyntaxError)
        }
        if nx && xx {
            bail!("ERR XX and NX options at the same time are not compatible")
        }
        if (gt || lt) && nx || gt && lt {
            bail!("ERR GT, LT, and/or NX options at the same time are not compatible")
        }
        if incr && pairs.len() > 2 {
            bail!("ERR INCR option supports a single increment-element pair")
        }
        // Parse every pair first, so bad input changes nothing.
        let members = pairs
            .chunks(2)
            .map(|pair| Ok((parse_score(&pair[0])?, arg_str(&pair[1])?)))
            .collect::<Result<Vec<_>>>()?;
        let rules = ZAddRules {
            only: zadd_only(nx, xx),
            compare: if gt {
                ZAddCompare::Greater
            } else if lt {
                ZAddCompare::Less
            } else {
                ZAddCompare::Any
            },
            incr,
        };
        let done = self.store().zadd_with(key, &members, rules)?;
        let reply = if incr {
            // Null when the options skipped the member.
            done.score
                .map_or(Value::Null, |score| Value::Bulk(d2string(score)))
        } else if ch {
            Value::Integer(done.added + done.updated)
        } else {
            Value::Integer(done.added)
        };
        Ok((reply, done.added + done.updated > 0))
    }

    // ZREM key member [member ...]
    fn handle_zrem(&self, args: &[Bytes]) -> Result<Value> {
        args.min_len(2)?;
        let key = args.bulk(0)?;
        let members = args.bulks_from(1)?;
        let removed = self.store().zrem(key, &members)?;
        Ok(Value::Integer(removed))
    }

    // GEOADD key [NX | XX] [CH] longitude latitude member [longitude latitude member ...]
    //
    // The reply, and what to propagate: as Redis, the `ZADD` that GEOADD
    // turns into, if it changed the set. `obey` is for a command from the
    // leader or the AOF, which is not propagated again.
    #[allow(clippy::cast_precision_loss)]
    fn handle_geoadd(&self, args: &[Bytes], obey: bool) -> Result<(Value, Option<Vec<u8>>)> {
        let key = args.bulk(0)?;
        let ([nx, xx, ch], first) = leading_options(args, 1, ["nx", "xx", "ch"]);
        let triples = &args[first..];
        if triples.is_empty() || !triples.len().is_multiple_of(3) || (nx && xx) {
            bail!(RedisError::SyntaxError)
        }

        let mut hashes = Vec::with_capacity(triples.len() / 3);
        for chunk in triples.chunks(3) {
            let longitude = parse_score(&chunk[0])?;
            let latitude = parse_score(&chunk[1])?;
            if !is_valid_coordinate(latitude, longitude) {
                bail!(RedisError::InvalidCoordinates(longitude, latitude))
            }
            hashes.push((encode(latitude, longitude), arg_str(&chunk[2])?));
        }
        let entries: Vec<_> = hashes
            .iter()
            .map(|&(hash, member)| (hash as f64, member))
            .collect();

        let rules = ZAddRules {
            only: zadd_only(nx, xx),
            ..ZAddRules::default()
        };
        let done = self.store().zadd_with(key, &entries, rules)?;
        let reply = Value::Integer(if ch {
            done.added + done.updated
        } else {
            done.added
        });
        let frame = (done.added + done.updated > 0 && !obey).then(|| {
            // `zadd key [options] hash member ...`, in lower case as Redis
            // writes it, with the options as received.
            // Written straight from the request's bytes, without copies.
            let size = 16
                + args[..first]
                    .iter()
                    .map(|arg| arg.len() + 16)
                    .sum::<usize>()
                + hashes.iter().map(|(_, m)| m.len() + 48).sum::<usize>();
            let mut frame = Vec::with_capacity(size);
            encode_header(b'*', 1 + first + 2 * hashes.len(), &mut frame);
            encode_bulk_bytes(b"zadd", &mut frame);
            for arg in &args[..first] {
                encode_bulk_bytes(arg, &mut frame);
            }
            let mut digits = itoa::Buffer::new();
            for &(hash, member) in &hashes {
                encode_bulk_bytes(digits.format(hash).as_bytes(), &mut frame);
                encode_bulk_bytes(member.as_bytes(), &mut frame);
            }
            frame
        });
        Ok((reply, frame))
    }

    /// Apply a write command from the AOF or the leader, without replying.
    /// A command that fails is logged and skipped, as Redis ignores the error
    /// reply, so one bad command stops neither the load nor the link.
    fn dispatch_write(&self, command: Command, args: &[Bytes]) -> Result<()> {
        if let Err(e) = self.apply_write(command, args) {
            eprintln!("Skipped {command}: {e}");
        }
        Ok(())
    }

    fn apply_write(&self, command: Command, args: &[Bytes]) -> Result<()> {
        let applied = match command.family() {
            Family::Connection(command) => replay_connection(self, command, args)?,
            Family::Geo(command) => replay_geo(self, command, args)?,
            Family::Keyspace(command) => replay_keyspace(self, command, args)?,
            Family::List(command) => replay_list(self, command, args)?,
            Family::PubSub(_) | Family::Transactions(_) => false,
            Family::Server(command) => replay_server(self, command, args)?,
            Family::SortedSet(command) => replay_sorted_set(self, command, args)?,
            Family::Stream(command) => replay_stream(self, command, args)?,
            Family::String(_) => match strings::replay_string_write(self.store(), command, args) {
                Some(result) => result.map(|()| true)?,
                None => false,
            },
        };
        if !applied {
            bail!("not a write command: {command}");
        }
        Ok(())
    }
}

/// Apply a write of Redis' `connection` group from the AOF or the leader, returning
/// whether it is a write.
fn replay_connection<S: StoreCommands + ?Sized>(
    store: &S,
    command: ConnectionCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        // As Redis' AOF load and master client run it.
        ConnectionCommand::Select => store.handle_select(args)?,
        _ => return Ok(false),
    }
    Ok(true)
}

/// Apply a write of Redis' `geo` group from the AOF or the leader, returning
/// whether it is a write.
fn replay_geo<S: StoreCommands + ?Sized>(
    store: &S,
    command: GeoCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        GeoCommand::GeoAdd => {
            store.handle_geoadd(args, true)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// Apply a write of Redis' `generic` group from the AOF or the leader, returning
/// whether it is a write.
fn replay_keyspace<S: StoreCommands + ?Sized>(
    store: &S,
    command: KeyspaceCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        KeyspaceCommand::Del | KeyspaceCommand::Unlink => {
            store.handle_del(args)?;
        }
        KeyspaceCommand::Restore => {
            handle_restore(store.store(), args, true)?;
        }
        KeyspaceCommand::Sort => {
            handle_sort(store.store(), args, false)?;
        }
        // A time that has passed is stored, for the leader's `DEL`.
        KeyspaceCommand::Expire
        | KeyspaceCommand::ExpireAt
        | KeyspaceCommand::PExpire
        | KeyspaceCommand::PExpireAt => {
            expire(store.store(), command.into(), args, false)?;
        }
        KeyspaceCommand::Persist => {
            store.store().persist(args.bulk(0)?);
        }
        KeyspaceCommand::Rename | KeyspaceCommand::RenameNx => {
            store.handle_rename(args, command == KeyspaceCommand::RenameNx)?;
        }
        KeyspaceCommand::Copy => {
            store.handle_copy(args)?;
        }
        KeyspaceCommand::Move => {
            store.handle_move(args)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// Apply a write of Redis' `list` group from the AOF or the leader, returning
/// whether it is a write.
fn replay_list<S: StoreCommands + ?Sized>(
    store: &S,
    command: ListCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        ListCommand::LPush => {
            store.handle_lpush(args)?;
        }
        ListCommand::RPush => {
            store.handle_rpush(args)?;
        }
        ListCommand::LPop => {
            // Older versions accepted, and so logged and relayed, any
            // count `str::parse` takes, such as `+1` or `01`.
            let count = match args.get(1) {
                Some(arg) => usize::try_from(arg_str(arg)?.parse::<u64>()?).unwrap_or(usize::MAX),
                None => 1,
            };
            store.store().lpop(args.bulk(0)?, count)?;
        }
        ListCommand::BLPop => {
            // Older files and leaders sent BLPOP itself. Replaying must
            // not block, and must not reject a timeout they accepted.
            args.min_len(2)?;
            let keys = args[..args.len() - 1].iter().map(arg_str);
            store.pop_first(keys.collect::<Result<Vec<_>>>()?)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// Apply a write of Redis' `server` group from the AOF or the leader, returning
/// whether it is a write.
fn replay_server<S: StoreCommands + ?Sized>(
    store: &S,
    command: ServerCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        // Honour a propagated ASYNC, so a replica does not stall either.
        ServerCommand::FlushAll => {
            store.handle_flushall(args)?;
            store.flushed_all();
        }
        ServerCommand::FlushDb => {
            store.handle_flushdb(args)?;
        }
        ServerCommand::SwapDb => store.handle_swapdb(args)?,
        _ => return Ok(false),
    }
    Ok(true)
}

/// Apply a write of Redis' `sorted-set` group from the AOF or the leader, returning
/// whether it is a write.
fn replay_sorted_set<S: StoreCommands + ?Sized>(
    store: &S,
    command: SortedSetCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        SortedSetCommand::ZAdd => {
            store.handle_zadd(args)?;
        }
        SortedSetCommand::ZRem => {
            store.handle_zrem(args)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// Apply a write of Redis' `stream` group from the AOF or the leader, returning
/// whether it is a write.
fn replay_stream<S: StoreCommands + ?Sized>(
    store: &S,
    command: StreamCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        StreamCommand::XAdd | StreamCommand::XTrim => {
            store.handle_stream_write(command.into(), args, true)?;
        }
        StreamCommand::XCfgSet => {
            store.handle_xcfgset(args)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

impl StoreCommands for Server {
    fn dbs(&self) -> &Databases {
        &self.config.dbs
    }

    /// The database the client selected, kept in its registry entry so
    /// `CLIENT LIST` and `CLIENT INFO` show it.
    fn db_index(&self) -> usize {
        self.client.db()
    }

    fn select(&self, db: usize) {
        self.client.set_db(db);
    }
}

/// Whether `FLUSHALL` or `FLUSHDB` frees the keys in the background, as
/// Redis' `getFlushCommandFlags` reads its argument. Without one the flush
/// is synchronous, matching Redis' default of `lazyfree-lazy-user-flush
/// no`: the keys it removes are freed before OK is sent. Values handed to
/// the background thread earlier, by an overwrite, DEL or an `ASYNC`
/// flush, may still be being freed.
fn flush_lazily(args: &[Bytes]) -> Result<bool> {
    match args {
        [] => Ok(false),
        [mode] if mode.eq_ignore_ascii_case(b"sync") => Ok(false),
        [mode] if mode.eq_ignore_ascii_case(b"async") => Ok(true),
        _ => bail!(RedisError::SyntaxError),
    }
}

/// The list changes and expiry `DEL`s taken from the store, RESP-encoded
/// (see [`changes_frame`]).
struct Changes {
    frame: Vec<u8>,
    /// Where each list change ends in `frame`.
    ends: Vec<usize>,
    /// Where the last `DEL` ends in `frame`, or zero.
    dels_end: usize,
}

/// Encode `effects` with a `DEL` for each key in `expired`, in its place
/// among them (see [`ListEffects::expired`]), as the store made them.
/// Putting an element back may replace an expired list, so its `DEL` must
/// precede the `LPUSH`. A list an element went back to keeps its expiry,
/// and may expire before the change is sent, so its `DEL` must follow:
/// sent first, it would leave replicas and the AOF a list the leader no
/// longer has. With `one_del_per_key`, as Redis sends inside a
/// transaction, each key gets its own `DEL`, so each counts toward the
/// wrap.
fn changes_frame(
    effects: &[ListEffect],
    expired: &[(usize, String)],
    one_del_per_key: bool,
) -> Changes {
    let mut frame = Vec::new();
    let mut ends = Vec::with_capacity(effects.len());
    let mut dels_end = 0;
    let mut dels = expired;
    for index in 0..=effects.len() {
        // Places past the changes taken count as the last.
        let here = if index == effects.len() {
            dels.len()
        } else {
            dels.partition_point(|&(at, _)| at <= index)
        };
        let (now, rest) = dels.split_at(here);
        dels = rest;
        if !now.is_empty() {
            if one_del_per_key {
                for (_, key) in now {
                    frame.extend(del_frame([key]));
                }
            } else {
                frame.extend(del_frame(now.iter().map(|(_, key)| key)));
            }
            dels_end = frame.len();
        }
        if let Some(effect) = effects.get(index) {
            frame.extend(list_effect_frame(effect));
            ends.push(frame.len());
        }
    }
    Changes {
        frame,
        ends,
        dels_end,
    }
}

/// `MULTI`, RESP-encoded.
pub(super) const MULTI_FRAME: &[u8] = b"*1\r\n$5\r\nMULTI\r\n";
/// `EXEC`, RESP-encoded.
pub(super) const EXEC_FRAME: &[u8] = b"*1\r\n$4\r\nEXEC\r\n";

/// What a client has sent to replicas and the AOF. Apart from the rest
/// of [`Server`], so a blocked command can propagate while it also
/// watches its connection.
#[derive(Default)]
struct Log {
    /// The running command appended to the AOF, so its reply is held on
    /// the flush: its write, the `DEL`s of keys it found expired, or
    /// elements put back that it sent. Pops for blocked clients do not
    /// count: their own replies wait on them.
    logged: bool,
    /// The AOF mark just after this client's last appended frame, which
    /// must be flushed before the replies that follow it go out. Zero once
    /// a flush has tried, so a failure is reported once, not retried by
    /// each later batch, unless that batch owes the bytes again, as a
    /// read with `appendfsync always` does once the AOF is no longer
    /// failing (while it fails, reads are refused without a flush).
    aof_owed: u64,
    /// Replication offset just after this client's last propagated write,
    /// which `WAIT` waits for, as Redis' `woff`.
    write_offset: usize,
    /// While `EXEC` runs, what its commands propagate, sent as one block
    /// when it ends.
    exec: Option<Block>,
    /// How many bytes this client has sent to replicas, for `HOTKEYS`.
    published: usize,
}

impl Log {
    /// Send `write`, a frame and the database it was made in, to replicas
    /// and buffer it for the AOF, after a `DEL` for each key dropped
    /// because it had expired and the list changes made for `BLPOP`s, in
    /// the order they happened in each database (see
    /// [`Databases::take_list_effects`]). Each goes after a `SELECT` if
    /// its sink is in another database. The AOF bytes are written by the
    /// next flush, before any reply goes out. A replica's own drops are
    /// not recorded: its leader sends the `DEL`s that count.
    fn propagate(&mut self, config: &Config, write: Option<(usize, &[u8])>) {
        let leader = config.role.is_leader();
        // Pops for blocked clients, and elements put back by those that
        // ended before taking theirs: made before the command's own write.
        for (db, mut lists) in config.dbs.take_list_effects() {
            let mut expired = std::mem::take(&mut lists.expired);
            if !leader {
                expired.clear();
            }
            let Changes {
                frame: prefix,
                ends,
                dels_end,
            } = changes_frame(&lists.effects, &expired, self.exec.is_some());
            if prefix.is_empty() {
                continue;
            }
            // The reply is the error if the flush fails for whatever this
            // command propagated, as for its own write: a client that saw
            // a key gone must not be told so while the AOF may never hold
            // the `DEL`. Elements put back count too, whichever client
            // sends them, except after an `EXEC` or for a subscribed client
            // (see `Server::execute`). Redis exits instead, so it sends no
            // reply at all. Pops for blocked clients are left to their own
            // replies (see `Server::handle_blpop`).
            let returned = lists
                .effects
                .iter()
                .any(|effect| matches!(effect, ListEffect::Returned { .. }));
            self.logged |= (!expired.is_empty() || returned) && config.aof.is_some();
            if let Some(block) = &mut self.exec {
                // Blocked clients are served once `EXEC` ends, as in Redis,
                // so their pops follow the block rather than join it.
                // Nothing else runs during `EXEC`, so no cancelled `BLPOP`
                // puts one back.
                debug_assert!(lists.effects.is_empty(), "list effects inside EXEC");
                // A `DEL` frame per expired key.
                block.push(db, &prefix, expired.len());
                continue;
            }
            // Sent apart from the command's own write, as each was made, so
            // the replication hub never takes a pending change and an
            // unrelated write as one larger publication.
            let start = self.send(config, db, &prefix);
            if leader {
                lists.sent_at(|index| start + ends[index]);
                // This client's `WAIT` covers the `DEL`s it caused, not
                // pops made for blocked clients after them, which count
                // for those clients.
                if dels_end > 0 {
                    self.write_offset = start + dels_end;
                }
            }
            if config.aof.is_some() {
                lists.logged_at(self.aof_owed);
            }
        }
        let Some((db, frame)) = write else {
            return;
        };
        self.logged |= config.aof.is_some();
        if let Some(block) = &mut self.exec {
            block.push(db, frame, 1);
            return;
        }
        self.send(config, db, frame);
        // This client's `WAIT` covers its own write.
        if leader {
            self.write_offset = config.replication.offset();
        }
    }

    /// Collect what the commands of an `EXEC` propagate, until
    /// [`end_exec`](Self::end_exec) sends it. What earlier work left to
    /// propagate, such as an element a cancelled `BLPOP` put back, is sent
    /// first, outside the block.
    fn begin_exec(&mut self, config: &Config) {
        self.propagate(config, None);
        self.exec = Some(Block::default());
    }

    /// Send what the `EXEC` propagated. More than one command goes inside
    /// `MULTI` and `EXEC`, so a crash cannot leave part of the transaction
    /// in the AOF or on a replica. As in Redis, the `DEL`s of keys found
    /// expired count and fall inside, one command goes alone, and a
    /// transaction that propagated nothing sends nothing.
    fn end_exec(&mut self, config: &Config) {
        let Some(block) = self.exec.take() else {
            return;
        };
        if block.ops() == 0 {
            return;
        }
        if config.role.is_leader() {
            let before = config.replication.offset();
            config.replication.publish_block(&block);
            self.write_offset = config.replication.offset();
            self.published += self.write_offset - before;
        }
        if let Some(aof) = &config.aof {
            aof.append_block(&block);
            self.aof_owed = aof.appended();
        }
    }

    /// Send `frame`, made in database `db`, to replicas and buffer it for
    /// the AOF. Returns the replication offset `frame` starts at, after
    /// the `SELECT` it may need.
    fn send(&mut self, config: &Config, db: usize, frame: &[u8]) -> usize {
        let start = if config.role.is_leader() {
            let before = config.replication.offset();
            let start = config.replication.publish_in(db, frame);
            self.published += config.replication.offset() - before;
            start
        } else {
            config.replication.offset()
        };
        if let Some(aof) = &config.aof {
            aof.append_in(db, frame);
            self.aof_owed = aof.appended();
        }
        start
    }

    /// Once a blocking command's wait ends, release its reply from the
    /// `DEL`s it sent before waiting if they are written by now, perhaps
    /// by another client's flush or the retry timer, so a later write in
    /// its batch that fails does not turn this reply into the error.
    fn settle_wait(&mut self, config: &Config) {
        // Inside `EXEC` nothing waits, and `aof_owed` does not yet cover
        // the block, which is appended when it ends.
        if self.exec.is_some() {
            return;
        }
        if let Some(aof) = &config.aof {
            if self.logged && aof.flush_to(self.aof_owed).is_ok() {
                self.logged = false;
            }
        }
    }

    /// What a blocking command runs before each wait: send the `DEL`s for
    /// keys found expired. No reply follows them yet, so they are flushed
    /// to the AOF now, not with the batch's replies. Once written, the
    /// reply no longer depends on them. If that fails, they stay owed, so
    /// the reply waits on them, and is the error if they still cannot be
    /// written then.
    fn before_wait<'a>(&'a mut self, config: &'a Config) -> impl FnMut() -> Result<()> + 'a {
        move || {
            self.propagate(config, None);
            if let Some(aof) = &config.aof {
                let owed = std::mem::take(&mut self.aof_owed);
                if aof.flush_to(owed).is_err() {
                    self.aof_owed = owed;
                } else {
                    // Written: a later write in this batch that fails
                    // must not turn this reply into the error.
                    self.logged = false;
                }
            }
            Ok(())
        }
    }
}

/// The client of a blocked `BLPOP`. One the I/O thread already knows is
/// gone, that `CLIENT KILL` closed, or that `CLIENT UNBLOCK` ended, is not
/// served.
struct Waiter {
    gone: Box<dyn Fn() -> bool>,
    client: Rc<Client>,
}

impl BlockedClient for Waiter {
    fn gone(&self) -> bool {
        (self.gone)() || self.client.is_killed() || !self.client.may_serve()
    }

    fn served(&self) {
        self.client.served();
    }
}

/// How a blocking command's wait ended.
enum Waited<T> {
    Done(T),
    /// `CLIENT UNBLOCK` ended it.
    Unblocked(Unblock),
}

impl<T> Waited<T> {
    /// What the wait gave, or `None` if `CLIENT UNBLOCK` ended it as if
    /// its timeout passed.
    ///
    /// # Errors
    /// `UNBLOCKED`, if `CLIENT UNBLOCK` ended it with an error, or the
    /// server became a replica.
    fn done(self) -> Result<Option<T>> {
        match self {
            Waited::Done(done) => Ok(Some(done)),
            Waited::Unblocked(Unblock::Timeout) => Ok(None),
            Waited::Unblocked(Unblock::Error) => {
                bail!("UNBLOCKED client unblocked via CLIENT UNBLOCK")
            }
            Waited::Unblocked(Unblock::RoleChange) => bail!(
                "UNBLOCKED force unblock from blocking operation, instance state changed \
                 (master -> replica?)"
            ),
        }
    }
}

/// How a blocked `XREAD` in database `index` gives `client` the check
/// `CLIENT UNBLOCK` makes of it. The database is found by its index, as
/// the read finds it, which a `SWAPDB` keeps.
fn stream_ready_check(
    dbs: &Rc<Databases>,
    index: usize,
    client: &Rc<Client>,
) -> impl FnOnce(StreamReady) {
    let (dbs, client) = (Rc::clone(dbs), Rc::clone(client));
    move |ready| {
        client.set_ready_check(Box::new(move || dbs.db(index).stream_read_ready(&ready)));
    }
}

/// Run `wait` unless the client closes `conn` while it blocks. Then the
/// wait is dropped, with the registrations it holds, `hung_up` is set and
/// this fails, as Redis unblocks a client whose socket closes. With
/// `client`, the client shows as blocked while it waits, and `CLIENT
/// UNBLOCK` may end the wait, which is then dropped too.
async fn unless_closed<T>(
    conn: &mut ClientConn,
    hung_up: &mut bool,
    client: Option<&Client>,
    wait: impl Future<Output = T>,
) -> Result<Waited<T>> {
    let mut wait = std::pin::pin!(wait);
    // A command that need not block, such as `XREAD` without `BLOCK` or
    // `BLPOP` on a non-empty list, completes even for a client that has
    // closed its side. Its reply may then be lost, as in Redis, which also
    // runs a request before it finds that the socket is gone.
    if let Poll::Ready(done) = poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx))).await {
        // Drops a ready check the wait set.
        if let Some(client) = client {
            client.set_blocked(None);
        }
        return Ok(Waited::Done(done));
    }
    if let Some(client) = client {
        client.set_blocked(Some(Blocked::Command));
    }
    let unblocked = async {
        match client {
            Some(client) => client.unblocked().await,
            None => std::future::pending().await,
        }
    };
    let waited = tokio::select! {
        // A close seen first wins over a wake-up, so a client that closes
        // while blocked takes nothing. A pending `CLIENT UNBLOCK` wins over
        // a result: one run once the wait had its result left the client
        // to take it and set no reason (see `Client::unblock`), so a reason
        // means the result came after it. A `BLPOP` unblocked first is
        // never served. A timeout not yet seen loses too, as Redis handles
        // timeouts between event loop runs, after the commands of the last.
        biased;
        () = conn.closed() => {
            *hung_up = true;
            Err(anyhow::anyhow!("Client closed the connection"))
        }
        reason = unblocked => Ok(Waited::Unblocked(reason)),
        done = &mut wait => Ok(Waited::Done(done)),
    };
    if let Some(client) = client {
        client.set_blocked(None);
    }
    waited
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;

    fn returned(head: &[&str]) -> ListEffect {
        ListEffect::Returned {
            key: "k".into(),
            replaced: 0,
            head: head.iter().map(|&e| e.to_owned()).collect::<VecDeque<_>>(),
            expiry: None,
        }
    }

    fn resp(parts: &[&str]) -> Vec<u8> {
        let parts = parts.iter().map(|&p| Value::Bulk(p.to_owned())).collect();
        Value::Array(parts).encode()
    }

    /// Each `DEL` goes in its place among the list changes: after an
    /// element put back into a list that then expired, and before one put
    /// back into a list created again after its key expired.
    #[test]
    fn expiry_dels_go_in_their_place_among_list_changes() {
        let effects = [returned(&["a"]), returned(&["b"])];
        let expired = [
            (0, "x".to_owned()),
            (1, "k".to_owned()),
            (1, "y".to_owned()),
            (5, "z".to_owned()),
        ];
        let changes = changes_frame(&effects, &expired, false);
        let expected = [
            resp(&["DEL", "x"]),
            resp(&["LPUSH", "k", "a"]),
            resp(&["DEL", "k", "y"]),
            resp(&["LPUSH", "k", "b"]),
            resp(&["DEL", "z"]),
        ];
        assert_eq!(
            String::from_utf8_lossy(&changes.frame),
            String::from_utf8_lossy(&expected.concat())
        );
        let end = |n: usize| expected[..n].iter().map(Vec::len).sum::<usize>();
        assert_eq!(changes.ends, [end(2), end(4)]);
        assert_eq!(changes.dels_end, end(5));

        // Inside a transaction, a `DEL` each.
        let changes = changes_frame(&[], &expired[1..3], true);
        assert_eq!(
            changes.frame,
            [resp(&["DEL", "k"]), resp(&["DEL", "y"])].concat()
        );
    }

    /// A list created again by an element put back gets its expiry back
    /// in the same transaction as the push.
    #[test]
    fn a_list_created_again_is_sent_with_its_expiry() {
        let effect = ListEffect::Returned {
            key: "k".into(),
            replaced: 0,
            head: ["b", "a"].map(String::from).into(),
            expiry: std::num::NonZeroU64::new(1234),
        };
        let expected = [
            resp(&["MULTI"]),
            resp(&["LPUSH", "k", "a", "b"]),
            resp(&["PEXPIREAT", "k", "1234"]),
            resp(&["EXEC"]),
        ];
        assert_eq!(
            String::from_utf8_lossy(&list_effect_frame(&effect)),
            String::from_utf8_lossy(&expected.concat())
        );
    }
}
