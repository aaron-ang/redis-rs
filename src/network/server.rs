use std::{
    borrow::Cow, cell::Cell, collections::HashSet, pin::pin, rc::Rc, sync::Arc, time::SystemTime,
};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use tokio::{
    net::{TcpListener, UnixStream},
    time::{Duration, Instant},
};
use tokio_rustls::TlsStream;

use crate::clock::Ticks;
use crate::commands::{CommandSpec, Family};
use crate::config::{Config, Live};
use crate::data::{self, idmp, Classes, Databases, Key, ListEffect, Store};
use crate::types::{self, Command, QuotedArgs, RedisError};

use super::active_expire::{self, Cycle};
use super::aof::{AofWriter, AppendFsync};
use super::args::{self, Args};
use super::block::Block;
use super::clients::{self, flag, Client, Peer};
use super::connection::{ClientState, Connection};
use super::io_threads::{ClientConn, IoThreads};
use super::loading::Loading;
use super::maxclients;
use super::maxmemory;
use super::memory;
use super::net_stats::NetClass;
use super::output_limit::ClientClass;
use super::pubsub::{Event, Monitor, Output, Subscriber};
use super::reply::Reply;
use super::request::Request;
use super::resp::{self, ParseError, Proto, Value};
use super::rewrite;
use super::role;
use super::socket::{Stream, UnixSocket};

mod acl;
mod batch;
mod connection_commands;
mod debug;
mod geo;
mod hotkeys;
mod keyspace;
mod lists;
mod monitor;
mod pubsub_commands;
mod replication_commands;
mod run;
mod server_commands;
mod sorted_sets;
mod streams;
mod strings;
mod transactions;
mod waiting;

use connection_commands::ReplyMode;
pub(super) use connection_commands::{full_name, may_replicate};
pub(super) use monitor::feed as feed_monitors;
use replication_commands::Psync;

enum ClientMode {
    Normal,
    Transaction {
        queued_commands: Vec<Request>,
        /// Argument bytes, which count against the query buffer limit, as
        /// Redis' `multi-mem`.
        queued_bytes: usize,
        /// A command was rejected while queuing, so `EXEC` must abort.
        aborted: bool,
    },
}

enum Response {
    Value(Value),
    /// Sent by reference when large.
    Bulk(Arc<[u8]>),
    Static(&'static [u8]),
    /// Several top-level replies, such as one per channel for `SUBSCRIBE`.
    Many(Vec<Value>),
    /// Messages a subscriber had waiting, then the reply that ended some of its
    /// subscriptions.
    Messages(Vec<u8>, Box<Response>),
    Array(Vec<Response>),
    /// An `EXEC` that began while `CLIENT REPLY` dropped replies: Redis then
    /// drops the array header too.
    Unframed(Vec<Response>),
    /// The reply of a command inside `EXEC` that appended to the AOF.
    Logged(Box<Response>),
    /// A `SUBSCRIBE` or `UNSUBSCRIBE` inside `EXEC`, which Redis sends as a
    /// push even while `CLIENT REPLY` drops replies.
    Pushed(Box<Response>),
    /// A reply, then the encoded messages a subscriber got while an `EXEC` ran.
    Then(Box<Response>, Vec<u8>),
    Replicate(Psync),
    /// A reply in `EXEC` made in another protocol than the client's last, as a
    /// `HELLO` in the same `EXEC` changed it.
    In(Proto, Box<Response>),
}

struct Call<'a> {
    command: Command,
    request: &'a Request,
    args: &'a [Bytes],
    /// What to send to replicas and the AOF once it succeeds. Starts as the
    /// request for a write, and `None` for any other command.
    propagate: Option<Cow<'a, [u8]>>,
    /// A read under `appendfsync always`, whose reply waits for the AOF.
    aof_read: bool,
}

impl From<Value> for Response {
    fn from(value: Value) -> Self {
        Response::Value(value)
    }
}

impl Response {
    fn is_array(&self) -> bool {
        match self {
            Response::Array(_) | Response::Unframed(_) => true,
            Response::Then(reply, _) => reply.is_array(),
            _ => false,
        }
    }

    /// Whether Redis counts the call as failed. Errors inside an `EXEC` count
    /// toward their own commands.
    fn is_error(&self) -> bool {
        match self {
            Response::Value(value) => matches!(value, Value::Error(_)),
            Response::Static(bytes) => bytes.starts_with(b"-"),
            Response::Many(values) => values.iter().any(|v| matches!(v, Value::Error(_))),
            Response::Messages(_, reply)
            | Response::Then(reply, _)
            | Response::Logged(reply)
            | Response::Pushed(reply)
            | Response::In(_, reply) => reply.is_error(),
            Response::Bulk(_)
            | Response::Array(_)
            | Response::Unframed(_)
            | Response::Replicate(_) => false,
        }
    }

    /// Leaves out those of the commands an `EXEC` ran, counted as each ended.
    fn errors(&self) -> Vec<&str> {
        match self {
            Response::Value(Value::Error(message)) => vec![message],
            Response::Static(bytes) if bytes.starts_with(b"-") => {
                let message = bytes[1..].strip_suffix(b"\r\n").unwrap_or(&bytes[1..]);
                vec![std::str::from_utf8(message).unwrap_or("ERR")]
            }
            Response::Many(values) => values
                .iter()
                .filter_map(|value| match value {
                    Value::Error(message) => Some(message.as_str()),
                    _ => None,
                })
                .collect(),
            Response::Messages(_, reply)
            | Response::Then(reply, _)
            | Response::Logged(reply)
            | Response::Pushed(reply)
            | Response::In(_, reply) => reply.errors(),
            Response::Value(_)
            | Response::Static(_)
            | Response::Bulk(_)
            | Response::Array(_)
            | Response::Unframed(_)
            | Response::Replicate(_) => Vec::new(),
        }
    }

    fn encoded_len(&self, proto: Proto) -> usize {
        match self {
            Response::Value(value) => resp::encoded_len(value, proto),
            Response::Bulk(value) => resp::header_len(value.len()) + value.len() + 2,
            Response::Static(bytes) => bytes.len(),
            Response::Many(values) => values.iter().map(|v| resp::encoded_len(v, proto)).sum(),
            Response::Messages(messages, reply) | Response::Then(reply, messages) => {
                messages.len() + reply.encoded_len(proto)
            }
            Response::Array(replies) => {
                resp::header_len(replies.len())
                    + replies
                        .iter()
                        .map(|reply| reply.encoded_len(proto))
                        .sum::<usize>()
            }
            Response::Unframed(replies) => replies.iter().map(|r| r.encoded_len(proto)).sum(),
            Response::Logged(reply) | Response::Pushed(reply) => reply.encoded_len(proto),
            Response::Replicate(_) => 0,
            Response::In(proto, reply) => reply.encoded_len(*proto),
        }
    }

    /// With `aof_error`, the replies marked [`Response::Logged`] become that
    /// error, as their AOF bytes could not be written.
    fn encode(self, out: &mut Reply, proto: Proto, aof_error: Option<&Value>) {
        match self {
            Response::Logged(reply) => match aof_error {
                Some(error) => out.push_value(error, proto),
                None => reply.encode(out, proto, None),
            },
            Response::Value(value) => out.push_value(&value, proto),
            Response::Bulk(value) => out.push_bulk_shared(value),
            Response::Static(bytes) => out.extend_from_slice(bytes),
            Response::Many(values) => {
                for value in &values {
                    out.push_value(value, proto);
                }
            }
            Response::Messages(messages, reply) => {
                out.extend_from_slice(&messages);
                reply.encode(out, proto, aof_error);
            }
            Response::Array(replies) => {
                out.push_array_header(replies.len());
                for reply in replies {
                    reply.encode(out, proto, aof_error);
                }
            }
            Response::Unframed(replies) => {
                for reply in replies {
                    reply.encode(out, proto, aof_error);
                }
            }
            Response::Pushed(reply) => reply.encode(out, proto, aof_error),
            Response::Then(reply, messages) => {
                reply.encode(out, proto, aof_error);
                out.extend_from_slice(&messages);
            }
            Response::Replicate(_) => unreachable!("PSYNC is handled before encoding"),
            Response::In(proto, reply) => reply.encode(out, proto, aof_error),
        }
    }
}

#[allow(clippy::struct_excessive_bools)] // Independent flags of one connection.
pub struct Server {
    config: Config,
    conn: ClientConn,
    mode: ClientMode,
    /// Apart from `mode`, as a RESP3 subscriber may open a transaction and stay
    /// subscribed.
    subscriber: Option<Subscriber>,
    authenticated: bool,
    /// Each key with its database.
    watched_keys: HashSet<(usize, Key)>,
    dirty: Rc<Cell<bool>>,
    response_buf: Reply,
    /// Replies held until the AOF is flushed, each with the AOF mark that must
    /// be written first, if its command appended.
    held: Vec<(Response, Option<u64>, Proto)>,
    log: Log,
    in_exec: bool,
    /// Messages an `UNSUBSCRIBE` inside `EXEC` took, sent after its reply.
    exec_messages: Vec<u8>,
    /// Bytes of this batch already charged to a subscription but not yet handed
    /// to the connection.
    exec_reply_bytes: usize,
    /// Bytes of this batch's replies made while not subscribed. A subscription
    /// later in the batch is charged for them, as Redis still has them in the
    /// output buffer.
    unheld_reply_bytes: usize,
    /// The commands the current request ran, for `tot-cmds`. One refused or
    /// queued does not count. While an `EXEC` runs, its own count is set aside
    /// and each command in it is added to the client as it ends.
    ran: usize,
    /// When the running command passed the checks made before it runs. Its time
    /// counts from then, as Redis times only `c->cmd->proc`.
    accepted: Rc<Cell<Option<Ticks>>>,
    ended: Ticks,
    /// Close without another reply: the client hung up while a command waited,
    /// or queued more than the query buffer limit in `MULTI`.
    hung_up: bool,
    client: Rc<Client>,
    reply_mode: ReplyMode,
    /// The refusal the pause check gave, for [`writable`](Self::writable).
    refused: Option<anyhow::Error>,
    /// Set once this connection feeds a replica, for `CLIENT KILL` to drop.
    replica_id: Option<usize>,
    monitor: Option<Monitor>,
    /// Shared by `subscriber` and `monitor`, or a RESP3 client's own, for
    /// pushes such as invalidations. [`sync_output`](Self::sync_output) keeps
    /// it right after each command.
    output: Option<Output>,
    /// From `REPLCONF ip-address` and `listening-port` (0 until given), by
    /// which `FAILOVER TO` names the replica.
    replica_addr: (Option<String>, u16),
    /// The running command passed every check that could refuse it, so
    /// `HOTKEYS` counts it.
    dispatched: bool,
    /// An error was replied after the last command the running one ran, so
    /// Redis' `call()` counts the running one as failed. Only `EXEC` and `DEBUG
    /// LOADAOF` run others.
    late_error: Cell<bool>,
}

fn queued_output<'a>(
    subscriber: Option<&'a Subscriber>,
    monitor: Option<&'a Monitor>,
) -> Option<&'a Output> {
    match subscriber {
        Some(subscriber) => Some(subscriber),
        None => monitor.map(|monitor| &**monitor),
    }
}

struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Accept connections until the listener fails or a `SHUTDOWN` succeeds,
/// running every command on this thread. With `io_threads` above 1, all but
/// one of those threads read and write the sockets. Must run inside a
/// [`tokio::task::LocalSet`], on the runtime from
/// [`command_runtime`](super::command_runtime).
///
/// # Errors
/// Returns an error if the I/O threads cannot start or accepting fails, or
/// the reason the server panicked (see
/// [`Shutdown::panic`](super::persistence::Shutdown::panic)).
// A list of independent background tasks, then the accept loop.
#[allow(clippy::too_many_lines)]
pub async fn serve(listener: TcpListener, mut config: Config, io_threads: usize) -> Result<()> {
    config.io_threads = io_threads;
    let threads = Rc::new(if io_threads > 1 {
        Some(IoThreads::start(io_threads - 1)?)
    } else {
        None
    });
    // For `WAITAOF` and `FACK`. Set before any task runs, so no write goes
    // untracked. An AOF loaded at startup is tracked by `load_at_startup`.
    if let Some(aof) = config.aof.writer() {
        let hub = Rc::clone(&config.replication);
        aof.track_offset(move || hub.offset());
    }
    // Buffered AOF bytes land once the file can be written again, even if no
    // command comes to retry them. It runs with the AOF off too, as `CONFIG SET
    // appendonly` may turn it on.
    let _aof_retry = {
        let config = config.clone();
        AbortOnDrop(
            tokio::task::spawn_local(async move {
                let mut ticks = tokio::time::interval(Duration::from_secs(1));
                loop {
                    ticks.tick().await;
                    if config.loading.active() {
                        continue;
                    }
                    if let Some(aof) = config.aof.writer() {
                        let _ = aof.check();
                    }
                    role::restart_stale_aof(&config);
                }
            })
            .abort_handle(),
        )
    };
    let _aof_rewrite = AbortOnDrop(rewrite::spawn_cron(config.clone()));
    // Expired IDMP IIDs go even from streams no one writes, on replicas too.
    let (dbs, loading) = (Rc::clone(&config.dbs), Rc::clone(&config.loading));
    let _idmp_expiry = AbortOnDrop(
        tokio::task::spawn_local(async move {
            let mut ticks = tokio::time::interval(Duration::from_secs(1));
            loop {
                ticks.tick().await;
                if loading.active() {
                    continue;
                }
                dbs.expire_idmp(idmp::now_ms());
            }
        })
        .abort_handle(),
    );
    // As Redis' `serverCron` at its default `hz` of 10.
    let cron = config.clone();
    let _cron = AbortOnDrop(
        tokio::task::spawn_local(async move {
            let mut ticks = tokio::time::interval(Duration::from_millis(100));
            // One tick after a stall, not one for each missed, which would
            // sample the traffic rates over next to no time.
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                // A `BGSAVE` now would save a dataset half loaded.
                if cron.loading.active() {
                    continue;
                }
                cron.dbs.db(0).update_lru_clock();
                cron.net.sample(cron.clients.commands_processed());
                maxmemory::cron(&cron);
                cron.clients
                    .check_output_limits(&cron.live.output_limit(ClientClass::Normal));
                cron.clients.close_idle(cron.live.timeout());
                cron.clients.evict(cron.maxmemory.limit());
                cron.tracker.before_sleep();
                let persistence = Rc::clone(&cron.persistence);
                persistence.start_automatic(&cron);
                persistence.start_scheduled(&cron);
            }
        })
        .abort_handle(),
    );
    let _active_expire = AbortOnDrop(active_expire::spawn_cron(config.clone()));
    let (live, pubsub) = (Arc::clone(&config.live), Rc::clone(&config.pubsub));
    config.dbs.set_notify_sink(Rc::new(
        move |class: Classes, event: &str, key: &[u8], db: usize| {
            let classes = live.notify_keyspace_events();
            for (channel, message) in data::keyspace_messages(classes, class, event, key, db) {
                let _ = pubsub.publish(&channel, message);
            }
        },
    ));
    let tracker = Rc::clone(&config.tracker);
    config
        .dbs
        .set_tracking_sink(Rc::new(move |change| tracker.invalidate(change)));
    // The baseline `MEMORY STATS` reports as allocated at startup.
    memory::note_startup();
    // On a replica it sends no pings, as the leader's are passed on and its
    // replicas must count the same offsets. It still checks their output
    // limits.
    let hub = Rc::clone(&config.replication);
    let _ping_replicas = AbortOnDrop(
        tokio::task::spawn_local(async move { hub.ping_replicas().await }).abort_handle(),
    );
    // Before accepting: this may lower `maxclients` to what the open files
    // limit allows.
    maxclients::at_startup(&config)?;
    // Every socket is bound before any client is served. TLS goes before the
    // Unix socket, so if it does not start, no socket file is left behind.
    config.tls.start()?;
    let unix = UnixSocket::bind(&config)?;
    let shutdown = Rc::clone(&config.shutdown);
    let tls = Rc::clone(&config.tls);
    loop {
        let (stream, peer): (Stream, Peer) = tokio::select! {
            accepted = listener.accept() => {
                // TODO(#12): a failed TCP accept stops the server, since `?` returns the error from
                // `serve`. Redis logs the failure and keeps accepting, as the TLS branch below
                // already does.
                let (stream, addr) = accepted?;
                let peer = Peer {
                    addr: addr.to_string(),
                    laddr: stream
                        .local_addr()
                        .map_or_else(|_| String::new(), |a| a.to_string()),
                    fd: std::os::fd::AsRawFd::as_raw_fd(&stream),
                    unix: false,
                };
                // A reply must not wait for the ACK of the previous one.
                if let Err(e) = stream.set_nodelay(true) {
                    eprintln!("Cannot set TCP_NODELAY for {addr}: {e:?}");
                }
                (stream.into(), peer)
            }
            accepted = tls.accept() => {
                let (stream, addr) = match accepted {
                    Ok(accepted) => accepted,
                    Err(e) => {
                        eprintln!("Accepting client connection: {e}");
                        continue;
                    }
                };
                let peer = Peer {
                    addr: addr.to_string(),
                    laddr: stream
                        .local_addr()
                        .map_or_else(|_| String::new(), |a| a.to_string()),
                    fd: std::os::fd::AsRawFd::as_raw_fd(&stream),
                    unix: false,
                };
                if let Err(e) = stream.set_nodelay(true) {
                    eprintln!("Cannot set TCP_NODELAY for {addr}: {e:?}");
                }
                let Some(acceptor) = tls.acceptor() else {
                    continue;
                };
                // Counted against `maxclients` from before the handshake, as in
                // Redis.
                if !maxclients::admit(&config, None) {
                    continue;
                }
                // TODO(#12): a client still in its handshake is counted only for `maxclients`, so
                // it is missing from `CLIENT LIST` and `INFO clients` `connected_clients`. Redis
                // 8.12 creates the client at accept, so it shows up and counts before the handshake
                // completes.
                let pending = config.clients.handshake();
                // In its own task, so a slow client holds up no other.
                let (config, threads) = (config.clone(), Rc::clone(&threads));
                let cap = tls.handshake_timeout();
                let accepted = SystemTime::now();
                let accepted_at = Instant::now();
                tokio::task::spawn_local(async move {
                    let shutdown = Rc::clone(&config.shutdown);
                    let handshake = tokio::select! {
                        // A shutdown wins if both are ready, so no client is
                        // served after it.
                        biased;
                        () = shutdown.exited() => return,
                        expired = handshake_expired(&config.live, &config.loading, accepted, cap) => Err(expired),
                        handshake = acceptor.accept(stream.into()) => Ok(handshake),
                    };
                    let failure = match handshake {
                        Ok(Ok(stream)) => {
                            let stream = TlsStream::from(stream).into();
                            drop(pending);
                            let threads = threads.as_ref().as_ref();
                            serve_client(&config, threads, stream, peer, accepted_at);
                            return;
                        }
                        Ok(Err(e)) => e.to_string(),
                        Err(Expired::Idle) => {
                            println!("Closing idle client");
                            return;
                        }
                        Err(Expired::Cap) => "the handshake timed out".to_owned(),
                    };
                    eprintln!(
                        "Error accepting a client connection: {failure} (addr={} laddr={})",
                        peer.addr, peer.laddr
                    );
                });
                continue;
            }
            accepted = accept_unix(unix.as_ref()) => {
                let (stream, addr) = match accepted {
                    Ok(accepted) => accepted,
                    Err(e) => {
                        eprintln!("Accepting client connection: {e}");
                        continue;
                    }
                };
                let peer = Peer {
                    addr: addr.to_owned(),
                    laddr: addr.to_owned(),
                    fd: std::os::fd::AsRawFd::as_raw_fd(&stream),
                    unix: true,
                };
                (stream.into(), peer)
            }
            () = shutdown.exited() => {
                if let Some(reason) = shutdown.panicked() {
                    return Err(anyhow::anyhow!(reason));
                }
                // Not removed after a panic, as when Redis crashes.
                if let Some(unix) = &unix {
                    unix.remove();
                }
                tls.close();
                return Ok(());
            }
        };
        if !maxclients::admit(&config, Some(&stream)) {
            continue;
        }
        serve_client(
            &config,
            threads.as_ref().as_ref(),
            stream,
            peer,
            Instant::now(),
        );
    }
}

/// Serve a client in a task of its own. Its age and idle time count from
/// `accepted`, as Redis makes a TLS client before its handshake.
fn serve_client(
    config: &Config,
    threads: Option<&IoThreads>,
    stream: Stream,
    peer: Peer,
    accepted: Instant,
) {
    let addr = &peer.addr;
    println!("Accepted new connection from {addr}");
    // Set before the socket is read, which an I/O thread may start at once.
    let authenticated = !config.acl.auth_required();
    let state = Arc::new(ClientState::new(authenticated));
    state.idle_for(accepted.elapsed());
    state.count_net(config.net.counts(), NetClass::Normal);
    let conn = match threads {
        Some(threads) => match threads.assign(stream, Arc::clone(&config.live), state) {
            Ok(conn) => conn,
            Err(e) => {
                eprintln!("Dropping connection from {addr}: {e:?}");
                return;
            }
        },
        None => ClientConn::Direct(Box::new(Connection::with_limits(
            stream,
            Arc::clone(&config.live),
            state,
        ))),
    };
    // Registered before the task runs, so the next accept counts it.
    let mut server = Server::new(config.clone(), conn, peer);
    server.client.accepted_at(accepted);
    tokio::task::spawn_local(async move {
        if let Err(e) = server.handle_conn().await {
            eprintln!("Error handling connection: {e:?}");
        }
    });
}

enum Expired {
    Idle,
    /// Past the handshake deadline, with no `timeout` set.
    Cap,
}

const HANDSHAKE_CHECK: Duration = Duration::from_millis(100);

/// Complete once a TLS handshake has run too long. Redis makes the client
/// before the handshake, so `timeout` closes one that stalls, except while a
/// dataset loads. With no `timeout`, Redis never closes it. This server does
/// after `cap`, so a peer cannot hold a socket for ever.
async fn handshake_expired(
    live: &Live,
    loading: &Loading,
    accepted: SystemTime,
    cap: Duration,
) -> Expired {
    let started = Instant::now();
    loop {
        let timeout = live.timeout();
        let wait = if timeout > 0 {
            if !loading.active() && clients::idle_past(accepted, SystemTime::now(), timeout) {
                return Expired::Idle;
            }
            HANDSHAKE_CHECK
        } else {
            let left = cap.saturating_sub(started.elapsed());
            if left.is_zero() {
                return Expired::Cap;
            }
            HANDSHAKE_CHECK.min(left)
        };
        tokio::time::sleep(wait).await;
    }
}

async fn accept_unix(unix: Option<&UnixSocket>) -> std::io::Result<(UnixStream, &str)> {
    match unix {
        Some(unix) => unix.accept().await,
        None => std::future::pending().await,
    }
}

impl Server {
    #[must_use]
    pub fn new(config: Config, conn: ClientConn, peer: Peer) -> Self {
        let authenticated = conn.state().authenticated();
        let client = config
            .clients
            .register(peer, conn.io_thread(), conn.unwritten_check());
        client.set_abort_output(conn.abort_handle());
        client.set_since_io(conn.since_io_check());
        client.set_user(Some(config.acl.default_user()));
        Server {
            config,
            conn,
            mode: ClientMode::Normal,
            subscriber: None,
            authenticated,
            watched_keys: HashSet::new(),
            dirty: Rc::clone(&client.dirty),
            response_buf: Reply::default(),
            held: Vec::new(),
            log: Log::default(),
            in_exec: false,
            exec_messages: Vec::new(),
            exec_reply_bytes: 0,
            unheld_reply_bytes: 0,
            ran: 0,
            accepted: Rc::default(),
            ended: Ticks::now(),
            hung_up: false,
            client,
            reply_mode: ReplyMode::default(),
            refused: None,
            replica_id: None,
            monitor: None,
            output: None,
            replica_addr: (None, 0),
            dispatched: false,
            late_error: Cell::new(false),
        }
    }

    /// Malformed RESP gets an error reply before the connection closes. Like
    /// Redis at its default `loglevel`, log neither this nor a disconnect.
    async fn report_read_error(&mut self, e: &anyhow::Error) {
        if let Some(parse_error) = e.downcast_ref::<ParseError>() {
            let error = format!("ERR {parse_error}");
            self.config.commandstats.error_replied(&error);
            let reply = Value::Error(error);
            self.client
                .replied(resp::encoded_len(&reply, self.client.proto()));
            if let Some(output) = self.output.as_ref() {
                // The output limit still closes a subscriber that does not
                // read.
                tokio::select! {
                    _ = self.conn.write_value(&reply) => {}
                    () = output.closed() => self.conn.abort(),
                }
            } else {
                let _ = self.conn.write_value(&reply).await;
            }
        }
    }

    /// On the I/O-thread path `flush` returns at once, and dropping the
    /// connection writes the output instead.
    async fn flush_before_close(&mut self) {
        if let Some(output) = self.output.as_ref() {
            tokio::select! {
                _ = self.conn.flush() => {}
                () = output.closed() => self.conn.abort(),
            }
        } else {
            let _ = self.conn.flush().await;
        }
    }

    fn clear_watches(&mut self) {
        // Taken, not drained, so a set grown large frees its storage.
        for (db, key) in std::mem::take(&mut self.watched_keys) {
            self.config.dbs.db(db).remove_watcher(&key, &self.dirty);
        }
        self.dirty.set(false);
    }

    /// # Errors
    /// Returns an error if the TCP connection fails.
    pub async fn handle_conn(&mut self) -> Result<()> {
        let client = Rc::clone(&self.client);
        let shutdown = Rc::clone(&self.config.shutdown);
        let loading = Rc::clone(&self.config.loading);
        // A `DEBUG RELOAD` or `DEBUG LOADAOF` of its own holds the kill off, or
        // the load would be dropped half done.
        let killed = async {
            client.killed().await;
            loading.until_released(client.id).await;
        };
        let result = tokio::select! {
            // A kill seen first wins: the client runs nothing more.
            biased;
            () = killed => Ok(()),
            // For a caller that keeps running the tasks after `serve` returns.
            () = shutdown.exited() => Ok(()),
            result = self.serve_requests() => result,
        };
        // The shutdown dropped `serve_requests` before it could unregister its
        // replica, which matters to a caller that keeps the server's state.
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

    /// Its wait was dropped before this, so an element its `BLPOP` put back is
    /// propagated as when a client hangs up.
    async fn drop_killed(&mut self) {
        eprintln!("Client {} killed", self.client.id);
        self.hung_up = true;
        self.stop_monitoring();
        if let Some(id) = self.replica_id.take() {
            self.config.replication.unregister(id);
        }
        // First, so nothing queued is sent while what it held is settled.
        self.conn.abort();
        self.settle_hang_up().await;
    }

    /// `unrun` is how many bytes of the batch are left in the query buffer, for
    /// `CLIENT LIST`.
    fn start_request(&self, known: Option<Command>, request: &Request, unrun: usize) {
        let argv_mem = request.name().len() + request.args().iter().map(Bytes::len).sum::<usize>();
        self.client
            .start_command(full_name(known, request.args()), argv_mem, unrun);
    }

    /// Propagate and log what a client that is gone left behind. It gets no
    /// replies, and its later requests are not run.
    async fn settle_hang_up(&mut self) {
        self.propagate_returns().await;
        if let Some(aof) = self.config.aof.writer() {
            // An element it put back, already visible to other clients, must
            // not wait for a later write to be logged. Nobody is left to hear
            // of a failure.
            let _ = aof.flush_to(std::mem::take(&mut self.log.aof_owed));
        }
    }

    /// Send what is owed if `request` may wait, then wait out a pause. Returns
    /// `false` if the client is gone or the server is shutting down.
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
            // Earlier pipelined replies must not wait for this command, nor
            // earlier writes for the AOF, even with their replies dropped by
            // `CLIENT REPLY`.
            self.release_replies(out);
            if !self.ready_to_hand_over(out.len())? {
                return Ok(false);
            }
            self.client.replied(out.len());
            self.conn.write_reply(out)?;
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

    // One loop over the requests of each batch read.
    #[allow(clippy::too_many_lines)]
    async fn serve_requests(&mut self) -> Result<()> {
        let mut requests = Vec::new();
        loop {
            let output = self.output.as_ref();
            let read = if let Some(output) = output {
                tokio::select! {
                    event = output.next() => {
                        // Handed over without waiting, so requests are still
                        // read while the socket takes them.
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
            self.config.slowlog.start_batch();
            // Messages published before these requests were read go first.
            // Clients are then evicted before a command runs, perhaps this one.
            if !self.forward_messages(&Event::Ready)? || !self.survives_eviction() {
                return Ok(());
            }

            if requests.len() > 1 {
                self.store()
                    .prefetch_strings(requests.iter().filter_map(batch::string_key));
            }
            // A client that subscribes in this batch had its earlier replies
            // added before it was a subscriber.
            let subscribed_before = self.subscriber.is_some();
            let mut out = std::mem::take(&mut self.response_buf);
            let batch_end = requests.last().map_or(0, Request::end);
            let mut rest = &requests[..];
            loop {
                let ran = self.run_data_commands(rest);
                let Some((request, after)) = rest[ran..].split_first() else {
                    break;
                };
                rest = after;
                let command = extract_command(request);
                let known = command.as_ref().ok().copied();
                self.start_request(known, request, batch_end - request.offset());
                self.conn.set_unrun(batch_end - request.end());
                if !self
                    .wait_to_run(known, request, &mut out, subscribed_before)
                    .await?
                {
                    return Ok(());
                }
                self.log.logged = false;
                let response = match command {
                    // Pinned, as awaiting it by value copies its large state.
                    Ok(command) if command.may_wait() => {
                        pin!(self.run_waiting(command, request)).await
                    }
                    command => self.run(command, request, None),
                };
                self.after_command(known);
                if self.killed_while_loading(known) {
                    return Ok(());
                }
                if self.hung_up {
                    self.settle_hang_up().await;
                    return Ok(());
                }
                match response {
                    Response::Replicate(psync) => {
                        self.release_replies(&mut out);
                        // Waits for the socket, as the sync writes past the
                        // connection's buffer.
                        self.client.replied(out.len());
                        self.conn.write_reply_waiting(&mut out).await?;
                        // TODO(#12): this calls `reply_bytes_handed_over` but not
                        // `output.replies_written()`, so a shared output's held count stays
                        // inflated until the next batch ends. Call `replies_written` here too, as
                        // `replies_handed_over` does.
                        self.reply_bytes_handed_over();
                        // Elements put back by a client that hung up may not be
                        // sent yet (see `propagate_returns`). They must go
                        // before this replica's feed or snapshot starts, so it
                        // gets each once. Doing so before the checks below
                        // means nothing is appended between those and the sync.
                        self.log.propagate(&self.config, None);
                        if let Some(aof) = self.config.aof.writer() {
                            // Other clients see them, so they must not wait for
                            // a later write. `sync_refusal` sees a failure.
                            let _ = aof.flush_to(std::mem::take(&mut self.log.aof_owed));
                        }
                        if let Some(error) = self.sync_refusal(&psync) {
                            self.refuse_sync(known, error);
                            continue;
                        }
                        self.client.set_flag(flag::REPLICA, true);
                        return self.start_replication(&psync).await;
                    }
                    response => self.hold(known, response),
                }
                if self.client.has(flag::CLOSE_AFTER_REPLY) {
                    // The requests after it are not run, and a monitor is sent
                    // no more.
                    break;
                }
                // `hold` has moved a `CLIENT REPLY SKIP` on.
                self.mute_monitor();
                self.hold_queued_output();
            }
            self.client.end_batch();
            self.release_replies(&mut out);
            self.before_sleep();
            // Before the batch ends, so the next is parsed with the right
            // limits for whether the client has authenticated.
            self.conn.state().set_authenticated(self.authenticated);
            if !self.ready_to_hand_over(out.len())? {
                return Ok(());
            }
            self.client.replied(out.len());
            self.conn.finish_batch(&mut out, &mut requests)?;
            if self.client.has(flag::CLOSE_AFTER_REPLY) {
                self.flush_before_close().await;
                return Ok(());
            }
            if !self.replies_handed_over(subscribed_before)? || !self.survives_eviction() {
                return Ok(());
            }
            self.response_buf = out;
        }
        Ok(())
    }

    fn before_sleep(&self) {
        active_expire::run(&self.config, Cycle::Fast);
        self.config.tracker.before_sleep();
    }

    /// A `DEBUG RELOAD` or `DEBUG LOADAOF` holds off a kill of its own client
    /// (see `handle_conn`), which then must run nothing more.
    fn killed_while_loading(&self, known: Option<Command>) -> bool {
        known == Some(Command::Debug) && self.client.is_killed()
    }

    /// Evict clients over `maxmemory-clients`. Return whether this one is left.
    /// An evicted client loses even replies handed over but not yet written,
    /// where Redis' `beforeSleep` first writes what the socket takes.
    fn survives_eviction(&mut self) -> bool {
        self.config.clients.evict(self.config.maxmemory.limit());
        if self.client.is_killed() {
            self.conn.abort();
            return false;
        }
        true
    }

    /// Return `false` if the client went over an output limit and was closed.
    /// Redis checks as it adds replies, before it writes any, so none of these
    /// go out.
    fn ready_to_hand_over(&mut self, replies: usize) -> Result<bool> {
        if self.output.as_ref().is_some_and(Output::is_closed) {
            self.forward_messages(&Event::Closed)?;
            return Ok(false);
        }
        let limit = self.config.live.output_limit(ClientClass::Normal);
        if self
            .client
            .check_output_limit(&limit, replies, Instant::now)
        {
            self.conn.abort();
            return Ok(false);
        }
        Ok(true)
    }

    fn reply_bytes_handed_over(&mut self) {
        self.exec_reply_bytes = 0;
        self.unheld_reply_bytes = 0;
    }

    /// Return whether the connection stays open.
    fn replies_handed_over(&mut self, subscribed_before: bool) -> Result<bool> {
        self.reply_bytes_handed_over();
        let Some(output) = self.output.as_ref() else {
            return Ok(true);
        };
        output.replies_written();
        // Redis checks as it adds replies to a subscriber, but only later for a
        // client that has just subscribed.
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

    fn forward_messages(&mut self, event: &Event) -> Result<bool> {
        let Some(output) = self.output.as_ref() else {
            return Ok(true);
        };
        forward(&mut self.conn, Some(&self.client), output, event)
    }

    /// Flush the AOF, then encode the held replies into `out`, so no reply
    /// reaches the client before its command's AOF bytes are written. With
    /// `appendfsync always`, a failed flush turns the reply of each command
    /// whose bytes are still unwritten into the error. That error is not
    /// counted in `errorstats` or as a failed call, as Redis exits instead.
    fn release_replies(&mut self, out: &mut Reply) {
        // Paid once: after an error reply, later batches do not retry it.
        let owed = std::mem::take(&mut self.log.aof_owed);
        let aof = self.config.aof.writer();
        let aof = aof.as_deref();
        let aof_error = aof.and_then(|aof| aof.flush_to(owed).err());
        let aof_error = aof_error.map(|e| Value::Error(e.to_string()));
        out.reserve(self.held.len());
        for (response, mark, proto) in self.held.drain(..) {
            let unwritten = mark.is_some_and(|mark| aof.is_some_and(|aof| !aof.is_written(mark)));
            match &aof_error {
                // Only `EXEC` replies with an array. In it, only the replies of
                // commands that appended get the error.
                Some(error) if unwritten && response.is_array() => {
                    response.encode(out, proto, Some(error));
                }
                Some(error) if unwritten => out.push_value(error, proto),
                _ => response.encode(out, proto, None),
            }
        }
    }

    /// A command run while a load yields must not serve blocked clients from
    /// half a dataset. They are served once the load ends.
    fn serve_blocked_lists(&self) {
        if !self.config.loading.refuses() {
            self.config.dbs.serve_blocked_lists();
        }
    }

    /// Key counts would show writes the AOF holds back. So with `appendfsync
    /// always` they are refused or held as reads are.
    fn key_counts_barrier(&mut self) -> Result<()> {
        if let Some(aof) = self.aof_always() {
            if let Some(e) = aof.unwritten_error() {
                bail!(e);
            }
            self.await_logged_writes();
        }
        Ok(())
    }

    /// The AOF under `appendfsync always`, the only policy under which reads
    /// and the replicas' streams wait for it.
    fn aof_always(&self) -> Option<Rc<AofWriter>> {
        self.config
            .aof
            .writer()
            .filter(|aof| aof.fsync() == AppendFsync::Always)
    }

    /// Make the reply wait for every write appended so far, and be the error if
    /// writing them fails. A duplicate `XADD` needs this, as it appends nothing
    /// but names an entry an earlier write appended, as do reads with
    /// `appendfsync always`.
    fn await_logged_writes(&mut self) {
        if let Some(aof) = self.config.aof.writer() {
            self.log.aof_owed = self.log.aof_owed.max(aof.appended());
            self.log.logged = true;
        }
    }

    /// See [`Log::propagate`]. What a client that has hung up left goes through
    /// [`propagate_returns`](Self::propagate_returns) instead.
    fn propagate(&mut self, frame: Option<&[u8]>) {
        if frame.is_none() && (self.hung_up || !self.config.dbs.has_pending()) {
            return;
        }
        let db = self.db_index();
        self.log
            .propagate(&self.config, frame.map(|frame| (db, frame)));
    }

    /// Propagate what a client that has hung up left, such as the element its
    /// `BLPOP` put back.
    ///
    /// Other clients served by the same push may be gone too, and put their
    /// elements back when they run. Yielding lets them, so the elements join
    /// one change (see [`ListEffect::Returned`]) rather than one each that
    /// resends those before it. If a waiter was served from the elements put
    /// back, the change goes now, as it must precede that waiter's pop.
    async fn propagate_returns(&mut self) {
        if self.config.dbs.only_returns_pending() {
            tokio::task::yield_now().await;
        }
        self.log.propagate(&self.config, None);
    }

    fn queued_writes(&self) -> bool {
        match &self.mode {
            ClientMode::Transaction {
                queued_commands, ..
            } => queued_commands
                .iter()
                .any(|cmd| extract_command(cmd).is_ok_and(|command| command.writes(cmd.args()))),
            ClientMode::Normal => false,
        }
    }

    /// As Redis judges it by command flags: without `loading`, or, for an
    /// asynchronous load, with `no_async_loading`. An `EXEC` is also refused
    /// for any command it queued.
    fn refused_while_loading(&self, command: Command, args: &[Bytes]) -> bool {
        let loading = &self.config.loading;
        let refused: fn(&CommandSpec) -> bool = if loading.refuses() {
            |spec| !spec.has_flag("loading")
        } else if loading.is_async() {
            |spec| spec.has_flag("no_async_loading")
        } else {
            return false;
        };
        if refused(running_spec(command, args)) {
            return true;
        }
        match &self.mode {
            ClientMode::Transaction {
                queued_commands, ..
            } if command == Command::Exec => queued_commands.iter().any(|request| {
                extract_command(request)
                    .is_ok_and(|queued| refused(running_spec(queued, request.args())))
            }),
            _ => false,
        }
    }

    /// An `EXEC` is refused for the flags of any command it queued.
    fn denies_oom(&self, command: Command, args: &[Bytes]) -> bool {
        if running_spec(command, args).has_flag("denyoom") {
            return true;
        }
        match &self.mode {
            ClientMode::Transaction {
                queued_commands, ..
            } if command == Command::Exec => queued_commands.iter().any(|request| {
                extract_command(request)
                    .is_ok_and(|queued| running_spec(queued, request.args()).has_flag("denyoom"))
            }),
            _ => false,
        }
    }

    /// A refusal the pause check gave stands: an AOF retry in between must not
    /// let a write that a pause would hold run at once.
    fn writable(&mut self, command: Command, args: &[Bytes]) -> Result<()> {
        match self.refused.take() {
            Some(refusal) => Err(refusal),
            None => self.check_writable(command, args),
        }
    }

    fn check_writable(&self, command: Command, args: &[Bytes]) -> Result<()> {
        // What was queued is judged again, as the state may have changed since.
        let writes = command.writes(args) || (command == Command::Exec && self.queued_writes());
        // As Redis' `writeCommandsDeniedByDiskError`, which looks at the RDB
        // before the AOF, and refuses a `PING` too. Commands in an `EXEC` were
        // checked when it started, so it is not cut short.
        if (writes || command == Command::Ping)
            && !self.in_exec
            && self.config.persistence.refuses_writes(&self.config)
        {
            bail!(RedisError::BgsaveError);
        }
        if let Some(aof) = self.config.aof.writer() {
            if (writes || command == Command::Ping) && !self.in_exec {
                aof.check()?;
            }
        }
        // TODO(#12): this lacks the `!self.in_exec` guard the disk checks above have, so a writable
        // replica refuses a `SET` queued in `MULTI` with READONLY when `CONFIG SET
        // replica-read-only yes` ran inside the same transaction. Redis checks read-only only for
        // the `EXEC` itself and runs the queued write.
        if writes && !self.config.role.is_leader() && self.config.live.replica_read_only() {
            bail!(RedisError::ReadOnlyReplica)
        }
        Ok(())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.clear_watches();
        self.config.tracker.disable(&self.client);
        self.config.clients.remove(self.client.id);
    }
}

/// Send what earlier work left to propagate before a snapshot that holds it is
/// taken: an element a cancelled `BLPOP` put back while its client yields (see
/// [`Server::propagate_returns`]), or the pops a replica made for its clients'
/// `BLPOP`s after a push from its leader.
pub(super) fn propagate_pending(config: &Config) {
    Log::default().propagate(config, None);
}

/// # Errors
/// Returns `UnknownCommand` if the name is not a supported command.
pub fn extract_command(request: &Request) -> Result<Command> {
    if let Some(command) = request.command() {
        return Ok(command);
    }
    let quoted = QuotedArgs(
        request
            .args()
            .iter()
            .map(|arg| types::quotable(arg))
            .collect(),
    );
    bail!(RedisError::UnknownCommand(
        types::quotable(request.name()),
        quoted
    ))
}

pub(super) fn running_spec(command: Command, args: &[Bytes]) -> &'static CommandSpec {
    let spec = command.spec();
    if spec.subcommands.is_none() {
        return spec;
    }
    args.first()
        .and_then(|name| spec.subcommand(name))
        .unwrap_or(spec)
}

pub(super) fn propagate_evicted(config: &Config, db: usize, key: &[u8], lazy: bool) {
    let command: &[u8] = if lazy { b"UNLINK" } else { b"DEL" };
    let frame = Value::Array(vec![
        Value::BufBulk(command.to_vec()),
        Value::BufBulk(key.to_vec()),
    ]);
    Log::default().send(config, db, &frame.encode());
}

pub(super) fn del_frame(keys: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Vec<u8> {
    let parts = std::iter::once(b"DEL".to_vec())
        .chain(keys.into_iter().map(|key| key.as_ref().to_vec()))
        .map(Value::BufBulk)
        .collect();
    Value::Array(parts).encode()
}

fn lpop_frame(key: &[u8]) -> Vec<u8> {
    Value::Array(vec![
        Value::BufBulk(b"LPOP".to_vec()),
        Value::BufBulk(key.to_vec()),
    ])
    .encode()
}

fn list_effect_frame(effect: &ListEffect) -> Vec<u8> {
    match effect {
        ListEffect::Popped(key) => lpop_frame(key),
        ListEffect::Returned {
            key,
            replaced,
            head,
            expiry,
        } => {
            // Replicas hold the same list. The elements replaced come off its
            // head and go back with those put back among them. `LPUSH` puts its
            // last argument first, so they go in reverse.
            let push = [&b"LPUSH"[..], key.as_bytes()]
                .into_iter()
                .chain(head.iter().rev().map(|element| &element[..]))
                .map(|part| Value::BufBulk(part.to_vec()))
                .collect();
            let push = Value::Array(push).encode();
            if *replaced == 0 && expiry.is_none() {
                return push;
            }
            // In a transaction, as an AOF cut between these is then reverted on
            // load. Otherwise it would lose the elements replaced, or keep a
            // list created again without its expiry.
            let mut frame = Value::Array(vec![Value::Bulk("MULTI".into())]).encode();
            if *replaced > 0 {
                let pop = [&b"LPOP"[..], key, replaced.to_string().as_bytes()]
                    .map(|part| Value::BufBulk(part.to_vec()))
                    .into();
                frame.extend(Value::Array(pop).encode());
            }
            frame.extend(push);
            if let Some(expiry) = expiry {
                let expire = [&b"PEXPIREAT"[..], key, expiry.to_string().as_bytes()]
                    .map(|part| Value::BufBulk(part.to_vec()))
                    .into();
                frame.extend(Value::Array(expire).encode());
            }
            frame.extend(Value::Array(vec![Value::Bulk("EXEC".into())]).encode());
            frame
        }
    }
}

/// Returns which options were given, and the index of the first word that is
/// not one.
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
            .position(|option| args::is_option(word, option.as_bytes()))
    }) {
        given[i] = true;
        next += 1;
    }
    (given, next)
}

/// As Redis' `getIntFromObjectOrReply`: `message` replaces its own errors.
fn parse_db_index(arg: &[u8], message: Option<&str>) -> Result<i32> {
    let error = |default: String| match message {
        Some(message) => anyhow::anyhow!("ERR {message}"),
        None => anyhow::anyhow!(default),
    };
    let value = std::str::from_utf8(arg)
        .ok()
        .and_then(data::string2ll)
        .ok_or_else(|| error(RedisError::InvalidInteger.to_string()))?;
    i32::try_from(value).map_err(|_| {
        error(format!(
            "ERR value is out of range, value must between {} and {}",
            i32::MIN,
            i32::MAX
        ))
    })
}

pub(crate) trait StoreCommands {
    fn dbs(&self) -> &Databases;

    fn db_index(&self) -> usize;

    fn select(&self, db: usize);

    /// After a `FLUSHALL` from the leader's stream, as Redis'
    /// `flushAllDataAndResetRDB`, stop a save under way and save if a `save`
    /// rule is set. While the AOF loads there is nothing to do.
    fn flushed_all(&self) {}

    fn store(&self) -> &Store {
        self.dbs().db(self.db_index())
    }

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

    /// Apply a command from the AOF, returning the error it replied, if any.
    /// One that fails or is not a write is logged and skipped, so it does not
    /// stop the load.
    fn dispatch_write(&self, command: Command, args: &[Bytes]) -> Option<String> {
        match self.replay_write(command, args) {
            Ok(true) => None,
            Ok(false) => {
                eprintln!("Skipped {command}: not a write command");
                None
            }
            Err(e) => {
                eprintln!("Skipped {command}: {e}");
                Some(e.to_string())
            }
        }
    }

    /// Returns `false` for a command this server does not replay.
    fn replay_write(&self, command: Command, args: &[Bytes]) -> Result<bool> {
        Ok(match command.family() {
            Family::Connection(command) => connection_commands::replay(self, command, args)?,
            Family::Geo(command) => geo::replay(self, command, args)?,
            Family::Keyspace(command) => keyspace::replay(self, command, args)?,
            Family::List(command) => lists::replay(self, command, args)?,
            Family::PubSub(_) | Family::Transactions(_) => false,
            Family::Server(command) => server_commands::replay(self, command, args)?,
            Family::SortedSet(command) => sorted_sets::replay(self, command, args)?,
            Family::Stream(command) => streams::replay(self, command, args)?,
            Family::String(_) => match strings::replay_string_write(self.store(), command, args) {
                Some(result) => {
                    result?;
                    true
                }
                None => false,
            },
        })
    }
}

impl StoreCommands for Server {
    fn dbs(&self) -> &Databases {
        &self.config.dbs
    }

    fn db_index(&self) -> usize {
        self.client.db()
    }

    fn select(&self, db: usize) {
        self.client.set_db(db);
    }
}

struct Changes {
    frame: Vec<u8>,
    /// Where each list change ends in `frame`.
    ends: Vec<usize>,
    /// Where the last `DEL` ends in `frame`, or zero.
    dels_end: usize,
}

/// Encode `effects` with a `DEL` for each key in `expired`, in the order the
/// store made them (see `ListEffects::expired`). The order matters both ways.
/// An element put back may replace an expired list, so that `DEL` must precede
/// the `LPUSH`. The list may also expire before the change is sent, so that
/// `DEL` must follow it.
///
/// With `one_del_per_key`, as Redis sends inside a transaction, each `DEL`
/// counts toward the need for a `MULTI` wrap.
fn changes_frame(
    effects: &[ListEffect],
    expired: &[(usize, Key)],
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

pub(super) const MULTI_FRAME: &[u8] = b"*1\r\n$5\r\nMULTI\r\n";
pub(super) const EXEC_FRAME: &[u8] = b"*1\r\n$4\r\nEXEC\r\n";

/// What a client has sent to replicas and the AOF. Apart from the rest of
/// [`Server`], so a blocked command can propagate while it also watches its
/// connection.
#[derive(Default)]
struct Log {
    /// The running command appended to the AOF, so its reply waits for the
    /// flush. Pops for blocked clients do not count, as their own replies wait
    /// on them.
    logged: bool,
    /// The AOF mark that must be flushed before this client's next replies go
    /// out. Zero once a flush has tried, so later batches do not report the
    /// same failure again.
    aof_owed: u64,
    /// The offset just after this client's last propagated write, which `WAIT`
    /// waits for, as Redis' `woff`.
    write_offset: usize,
    exec: Option<Block>,
    published: usize,
}

impl Log {
    /// Send `write`, a frame and its database, to replicas and buffer it for
    /// the AOF. The `DEL`s of expired keys and the list changes made for
    /// `BLPOP`s go first, in the order they happened in each database (see
    /// [`Databases::take_list_effects`]).
    ///
    /// A replica drops keys only for its own clients' writes (see
    /// [`ReplicaWrite`](run::ReplicaWrite)), and sends those `DEL`s to its AOF alone.
    fn propagate(&mut self, config: &Config, write: Option<(usize, &[u8])>) {
        let leader = config.role.is_leader();
        for (db, mut lists) in config.dbs.take_list_effects() {
            let expired = std::mem::take(&mut lists.expired);
            let Changes {
                frame: prefix,
                ends,
                dels_end,
            } = changes_frame(&lists.effects, &expired, self.exec.is_some());
            if prefix.is_empty() {
                continue;
            }
            // If the flush fails, the reply must be the error even for a `DEL`
            // or an element put back: a client must not be told a key is gone
            // while the AOF may never hold its `DEL`. `Server::conclude` has
            // the exceptions. Pops for blocked clients are left to their own
            // replies (see `Server::handle_blpop`).
            let returned = lists
                .effects
                .iter()
                .any(|effect| matches!(effect, ListEffect::Returned { .. }));
            self.logged |= (!expired.is_empty() || returned) && config.aof.is_on();
            if let Some(block) = &mut self.exec {
                // Blocked clients are served once `EXEC` ends, so their pops
                // follow the block. Nothing else runs during `EXEC`, so no
                // cancelled `BLPOP` puts an element back.
                debug_assert!(lists.effects.is_empty(), "list effects inside EXEC");
                block.push(db, &prefix, expired.len());
                continue;
            }
            // Sent apart from the command's own write, so the replication hub
            // never takes the two as one larger publication.
            let start = self.send(config, db, &prefix);
            if leader {
                lists.sent_at(|index| start + ends[index]);
                // This client's `WAIT` covers the `DEL`s it caused. Pops made
                // for blocked clients after them count for those clients.
                if dels_end > 0 {
                    self.write_offset = start + dels_end;
                }
            }
            if config.aof.is_on() {
                lists.logged_at(self.aof_owed);
            }
        }
        let Some((db, frame)) = write else {
            return;
        };
        self.logged |= config.aof.is_on();
        if let Some(block) = &mut self.exec {
            block.push(db, frame, 1);
            return;
        }
        self.send(config, db, frame);
        if leader {
            self.write_offset = config.replication.offset();
        }
    }

    /// Collect what the commands of an `EXEC` propagate, until
    /// [`end_exec`](Self::end_exec) sends it. What earlier work left is sent
    /// first, outside the block.
    fn begin_exec(&mut self, config: &Config) {
        self.propagate(config, None);
        self.exec = Some(Block::default());
    }

    /// More than one command goes inside `MULTI` and `EXEC`, so a crash cannot
    /// leave part of the transaction in the AOF or on a replica. As in Redis,
    /// the `DEL`s of expired keys count toward that.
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
        if let Some(aof) = config.aof.writer() {
            aof.append_block(&block);
            self.aof_owed = aof.appended();
        }
    }

    /// Returns the offset `frame` starts at, after the `SELECT` it may need.
    fn send(&mut self, config: &Config, db: usize, frame: &[u8]) -> usize {
        let start = if config.role.is_leader() {
            let before = config.replication.offset();
            let start = config.replication.publish_in(db, frame);
            self.published += config.replication.offset() - before;
            start
        } else {
            config.replication.offset()
        };
        if let Some(aof) = config.aof.writer() {
            aof.append_in(db, frame);
            self.aof_owed = aof.appended();
        }
        start
    }

    /// Once a blocking command's wait ends, its reply no longer depends on the
    /// `DEL`s it sent before waiting if they are written by now. Otherwise a
    /// later write in its batch that fails would turn this reply into the
    /// error.
    fn settle_wait(&mut self, config: &Config) {
        // Inside `EXEC` nothing waits, and `aof_owed` does not yet cover the
        // block.
        if self.exec.is_some() {
            return;
        }
        if let Some(aof) = config.aof.writer() {
            if self.logged && aof.flush_to(self.aof_owed).is_ok() {
                self.logged = false;
            }
        }
    }

    /// What a blocking command runs before each wait. No reply follows the
    /// `DEL`s of expired keys yet, so they are flushed now. If that fails they
    /// stay owed, and the reply is the error if they still cannot be written
    /// then.
    fn before_wait<'a>(&'a mut self, config: &'a Config) -> impl FnMut() -> Result<()> + 'a {
        move || {
            self.propagate(config, None);
            if let Some(aof) = config.aof.writer() {
                let owed = std::mem::take(&mut self.aof_owed);
                if aof.flush_to(owed).is_err() {
                    self.aof_owed = owed;
                } else {
                    self.logged = false;
                }
            }
            Ok(())
        }
    }
}

/// Hand the messages waiting in `output` to `conn` without waiting for the
/// socket. Return `false` if it is closed instead, for its output limit.
fn forward(
    conn: &mut ClientConn,
    client: Option<&Client>,
    output: &Output,
    event: &Event,
) -> Result<bool> {
    if let Event::Ready = event {
        if !output.is_closed() {
            let messages = output.take();
            if !messages.is_empty() {
                // This also makes the client not idle.
                if let Some(client) = client {
                    client.replied(messages.iter().map(Bytes::len).sum());
                }
                conn.write_now(&messages)?;
            }
            return Ok(true);
        }
    }
    eprintln!("Client closed for overcoming of output buffer limits");
    // What is queued is not written, as when Redis frees the client.
    conn.abort();
    Ok(false)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;

    fn returned(head: &[&str]) -> ListEffect {
        ListEffect::Returned {
            key: "k".into(),
            replaced: 0,
            head: head
                .iter()
                .map(|&e| e.as_bytes().into())
                .collect::<VecDeque<_>>(),
            expiry: None,
        }
    }

    /// Redis' cron, which would close it, does not run during a load.
    #[tokio::test(start_paused = true)]
    async fn timeout_closes_no_handshake_while_loading() {
        let live = Live::default();
        live.set_timeout(1);
        let loading = Rc::new(Loading::default());
        let accepted = SystemTime::now() - Duration::from_secs(10);
        let cap = Duration::from_secs(3600);
        let guard = loading.start(0, false);
        let expired = handshake_expired(&live, &loading, accepted, cap);
        tokio::pin!(expired);
        tokio::select! {
            _ = &mut expired => panic!("closed while loading"),
            () = tokio::time::sleep(Duration::from_secs(5)) => {}
        }
        drop(guard);
        assert!(matches!(expired.await, Expired::Idle));
    }

    fn resp(parts: &[&str]) -> Vec<u8> {
        let parts = parts.iter().map(|&p| Value::Bulk(p.to_owned())).collect();
        Value::Array(parts).encode()
    }

    /// One `DEL` follows an element put back into a list that then expired, and
    /// precedes one put back into the list created again.
    #[test]
    fn expiry_dels_go_in_their_place_among_list_changes() {
        let effects = [returned(&["a"]), returned(&["b"])];
        let expired = [
            (0, Key::from("x")),
            (1, Key::from("k")),
            (1, Key::from("y")),
            (5, Key::from("z")),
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

        let changes = changes_frame(&[], &expired[1..3], true);
        assert_eq!(
            changes.frame,
            [resp(&["DEL", "k"]), resp(&["DEL", "y"])].concat()
        );
    }

    #[test]
    fn elements_put_back_are_sent_as_bytes() {
        let effect = ListEffect::Returned {
            key: "k".into(),
            replaced: 0,
            head: [&b"\xff"[..], b"\x80a"].map(Into::into).into(),
            expiry: None,
        };
        assert_eq!(
            list_effect_frame(&effect),
            b"*4\r\n$5\r\nLPUSH\r\n$1\r\nk\r\n$2\r\n\x80a\r\n$1\r\n\xff\r\n"
        );
    }

    #[test]
    fn a_list_created_again_is_sent_with_its_expiry() {
        let effect = ListEffect::Returned {
            key: "k".into(),
            replaced: 0,
            head: [&b"b"[..], b"a"].map(Into::into).into(),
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
