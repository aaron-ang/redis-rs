use std::{
    borrow::Cow,
    cell::Cell,
    collections::HashSet,
    future::{self, Future},
    pin::pin,
    rc::Rc,
    str::FromStr,
    sync::Arc,
    task::Poll,
    time::SystemTime,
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
use crate::data::{
    self, idmp, BlockedClient, Classes, Databases, ExpiryMode, Key, ListEffect, Store,
};
use crate::types::{self, Command, QuotedArgs, RedisError};

use super::active_expire::{self, Cycle};
use super::aof::{AofWriter, AppendFsync};
use super::args::{self, Args};
use super::block::Block;
use super::clients::{self, flag, Blocked, Client, Peer, Unblock};
use super::connection::{ClientState, Connection};
use super::io_threads::{ClientConn, IoThreads};
use super::latency::Latency;
use super::loading::Loading;
use super::maxclients;
use super::maxmemory::{self, Evicted};
use super::memory;
use super::net_stats::NetClass;
use super::output_limit::ClientClass;
use super::pubsub::{Event, Monitor, Output, Subscriber};
use super::reply::Reply;
use super::request::Request;
use super::resp::{self, ParseError, Proto, Value};
use super::rewrite;
use super::role::{self, Role};
use super::slowlog::Logged;
use super::socket::{Stream, UnixSocket};

mod acl;
mod connection_commands;
mod debug;
mod geo;
mod hotkeys;
mod keyspace;
mod lists;
mod monitor;
mod pubsub_commands;
mod replication_commands;
mod server_commands;
mod sorted_sets;
mod streams;
mod strings;
mod transactions;

use connection_commands::ReplyMode;
pub(super) use connection_commands::{full_name, may_replicate};
pub(super) use monitor::feed as feed_monitors;
use replication_commands::Psync;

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
    /// A reply in `EXEC` encoded in the protocol of the client as it ran,
    /// which a `HELLO` in the same `EXEC` changed.
    In(Proto, Box<Response>),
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

    /// Whether the command replied with an error, as Redis counts a failed
    /// call. The replies in an `EXEC`'s count toward their own commands.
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

    /// The errors this reply holds, as Redis replies each with
    /// `addReplyError`, but those of the commands an `EXEC` ran, which
    /// were counted as each ended.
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

    /// The length of the reply encoded in `proto`, which counts toward a
    /// subscriber's output limit.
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

    /// Encode the reply in `proto`. With `aof_error`, the AOF bytes of the
    /// commands in EXEC that appended to it could not be made durable, so
    /// their replies, marked [`Response::Logged`], get the error.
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
    /// Its subscriptions, if it has any. Apart from `mode`, as a RESP3
    /// subscriber may open a transaction and stay subscribed.
    subscriber: Option<Subscriber>,
    authenticated: bool,
    /// The keys this client watches, each with its database, once each.
    watched_keys: HashSet<(usize, Key)>,
    dirty: Rc<Cell<bool>>,
    response_buf: Reply,
    /// Replies held until the AOF is flushed, each with the AOF mark its
    /// command must see written, if it appended. They are encoded once the
    /// bytes are written.
    held: Vec<(Response, Option<u64>, Proto)>,
    /// What this client has sent to replicas and the AOF.
    log: Log,
    /// `EXEC` is running the queued commands, so none may block.
    in_exec: bool,
    /// Messages an `UNSUBSCRIBE` inside `EXEC` took, sent after its reply.
    exec_messages: Vec<u8>,
    /// The bytes of the replies of this batch held to a subscription, from
    /// `EXEC`s or moved in by a `SUBSCRIBE`, and of the messages taken into
    /// them, which Redis would have in the output buffer already: until
    /// they are handed to the connection.
    exec_reply_bytes: usize,
    /// The bytes of the replies of this batch made while the client was
    /// not subscribed, which a subscription later in the batch is charged,
    /// as Redis has them in the output buffer then: until they are handed
    /// to the connection, which counts them itself.
    unheld_reply_bytes: usize,
    /// The commands the current request ran, for `tot-cmds`: as Redis
    /// counts in `call`, not one refused before it runs, nor one queued
    /// in `MULTI`. While an `EXEC` runs, its own count is set aside and
    /// each command in it is added to the client as it ends.
    ran: usize,
    /// When the running command passed the checks made before it runs,
    /// so its time counts from then, as Redis times only `c->cmd->proc`.
    accepted: Rc<Cell<Option<Ticks>>>,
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
    /// What waits for the client's connection besides its replies: the
    /// output `subscriber` and `monitor` share, or, for a client that
    /// speaks RESP3, its own, for the messages pushed to it, such as
    /// invalidations. Kept so by [`sync_output`](Self::sync_output) after
    /// each command.
    output: Option<Output>,
    /// The address `REPLCONF ip-address` gave, and the port `REPLCONF
    /// listening-port` gave, 0 until it does: how `FAILOVER TO` names the
    /// replica this connection becomes.
    replica_addr: (Option<String>, u16),
    /// The running command passed the checks that would refuse it, as
    /// Redis' `processCommand` does before `call`: `HOTKEYS` counts it.
    dispatched: bool,
    /// An error was replied after the last command the running one ran,
    /// which Redis' `call()` counts against the running one as failed: a
    /// refusal, inside an `EXEC`, of a queued command after the last one
    /// it ran, or a failure after the last block that `DEBUG LOADAOF`
    /// loaded ran.
    late_error: Cell<bool>,
}

/// The output waiting for a client, as a subscriber or as a monitor: one
/// that is both has one, which both share.
fn queued_output<'a>(
    subscriber: Option<&'a Subscriber>,
    monitor: Option<&'a Monitor>,
) -> Option<&'a Output> {
    match subscriber {
        Some(subscriber) => Some(subscriber),
        None => monitor.map(|monitor| &**monitor),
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
/// Returns an error if the I/O threads cannot start or accepting fails, or
/// the reason the server panicked (see
/// [`Shutdown::panic`](super::persistence::Shutdown::panic)).
// A list of independent background tasks, then the accept loop.
#[allow(clippy::too_many_lines)]
pub async fn serve(listener: TcpListener, mut config: Config, io_threads: usize) -> Result<()> {
    // What `CONFIG GET io-threads` and `INFO` report.
    config.io_threads = io_threads;
    let threads = Rc::new(if io_threads > 1 {
        Some(IoThreads::start(io_threads - 1)?)
    } else {
        None
    });
    // The AOF reaches the offsets of the stream, for `WAITAOF` and `FACK`.
    // Set before any task runs, so no write goes untracked. The AOF of
    // startup, set once loaded, is tracked by `load_at_startup`.
    if let Some(aof) = config.aof.writer() {
        let hub = Rc::clone(&config.replication);
        aof.track_offset(move || hub.offset());
    }
    // As Redis' serverCron: buffered AOF bytes land once the file can be
    // written again, even if no command comes to retry them. Stopped when
    // this returns or is dropped, so it writes nothing for a server gone.
    // So does a promoted replica's AOF restart that failed.
    // It runs with the AOF off too, which `CONFIG SET appendonly` may turn
    // on.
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
    // As Redis' serverCron at its default `hz`: AOF rewrites that were
    // scheduled, or that the AOF's growth calls for, start.
    let _aof_rewrite = AbortOnDrop(rewrite::spawn_cron(config.clone()));
    // As Redis' serverCron, on leaders and replicas alike: expired IDMP
    // IIDs go even from streams no one writes.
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
    // As Redis' serverCron at its default `hz`: the databases' key clock
    // ticks, eviction catches up with a lowered `maxmemory`, normal
    // clients are held to their output limit, as `clientsCron` holds
    // them, and a `BGSAVE` a `save` rule asks for, or one scheduled,
    // starts once it can.
    let cron = config.clone();
    let _cron = AbortOnDrop(
        tokio::task::spawn_local(async move {
            let mut ticks = tokio::time::interval(Duration::from_millis(100));
            // Once after a stall, as Redis' `serverCron` runs, not once for
            // each tick missed, which would sample the traffic rates over
            // next to no time.
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                // None of it while a dataset loads, as Redis' `serverCron`
                // does not run then: no save of a dataset half loaded.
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
                // What keys expired or were evicted reach `BCAST` clients.
                cron.tracker.before_sleep();
                let persistence = Rc::clone(&cron.persistence);
                persistence.start_automatic(&cron);
                persistence.start_scheduled(&cron);
            }
        })
        .abort_handle(),
    );
    let _active_expire = AbortOnDrop(active_expire::spawn_cron(config.clone()));
    // Keyspace notifications of the classes turned on go to the
    // subscribers of their channels.
    let (live, pubsub) = (Arc::clone(&config.live), Rc::clone(&config.pubsub));
    config.dbs.set_notify_sink(Rc::new(
        move |class: Classes, event: &str, key: &[u8], db: usize| {
            let classes = live.notify_keyspace_events();
            for (channel, message) in data::keyspace_messages(classes, class, event, key, db) {
                let _ = pubsub.publish(&channel, message);
            }
        },
    ));
    // Changes to keys clients cache invalidate them.
    let tracker = Rc::clone(&config.tracker);
    config
        .dbs
        .set_tracking_sink(Rc::new(move |change| tracker.invalidate(change)));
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
    // As Redis' `initServer`, before it listens: the open files limit is
    // raised for `maxclients`, which is lowered to what it allows.
    maxclients::at_startup(&config)?;
    // Bound before the first client is accepted, as Redis listens on
    // every socket before it serves any, TLS before the Unix socket, so a
    // TLS that does not start leaves no socket file behind.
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
                // Like Redis: a reply must not wait for the ACK of the
                // previous one.
                if let Err(e) = stream.set_nodelay(true) {
                    eprintln!("Cannot set TCP_NODELAY for {addr}: {e:?}");
                }
                (stream.into(), peer)
            }
            accepted = tls.accept() => {
                // As Redis, which logs a failed accept and goes on.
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
                // Before the handshake, as Redis admits a TLS client, and
                // counted from now on against `maxclients`.
                if !maxclients::admit(&config, None) {
                    continue;
                }
                // TODO(#12): a client still in its handshake is counted only for `maxclients`, so
                // it is missing from `CLIENT LIST` and `INFO clients` `connected_clients`. Redis
                // 8.12 creates the client at accept, so it shows up and counts before the handshake
                // completes.
                let pending = config.clients.handshake();
                // In its own task, so a slow client holds up no other, and
                // within a deadline, so one that stalls holds no socket: see
                // [`handshake_expired`]. A shutdown ends it, so no client is
                // served once the server has stopped.
                let (config, threads) = (config.clone(), Rc::clone(&threads));
                let cap = tls.handshake_timeout();
                let accepted = SystemTime::now();
                let accepted_at = Instant::now();
                tokio::task::spawn_local(async move {
                    let shutdown = Rc::clone(&config.shutdown);
                    let handshake = tokio::select! {
                        // A shutdown first, should both be ready at once.
                        biased;
                        () = shutdown.exited() => return,
                        expired = handshake_expired(&config.live, &config.loading, accepted, cap) => Err(expired),
                        handshake = acceptor.accept(stream.into()) => Ok(handshake),
                    };
                    let failure = match handshake {
                        Ok(Ok(stream)) => {
                            let stream = TlsStream::from(stream).into();
                            // Counted as a client from here on.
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
                // As Redis, which logs a failed accept and goes on.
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
            // A `SHUTDOWN` succeeded, or the server panicked: it is done.
            () = shutdown.exited() => {
                if let Some(reason) = shutdown.panicked() {
                    return Err(anyhow::anyhow!(reason));
                }
                // As Redis removes it once it shuts down, though not when
                // it crashes.
                if let Some(unix) = &unix {
                    unix.remove();
                }
                tls.close();
                return Ok(());
            }
        };
        // Before anything else is done with it, as Redis admits it.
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

/// Serve a client accepted at `accepted`, on an I/O thread if there are
/// some, in a task of its own. Its age and idle time count from then, as
/// Redis makes a TLS client before its handshake.
fn serve_client(
    config: &Config,
    threads: Option<&IoThreads>,
    stream: Stream,
    peer: Peer,
    accepted: Instant,
) {
    let addr = &peer.addr;
    println!("Accepted new connection from {addr}");
    // As Redis' `clientSetDefaultAuth`: a client starts authenticated
    // if the default user needs no password and is on. Set before the
    // socket is read, which an I/O thread may start at once.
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
    // Registered now, so the next connection accepted counts it.
    let mut server = Server::new(config.clone(), conn, peer);
    server.client.accepted_at(accepted);
    tokio::task::spawn_local(async move {
        if let Err(e) = server.handle_conn().await {
            eprintln!("Error handling connection: {e:?}");
        }
    });
}

/// Why a TLS handshake was cut off: see [`handshake_expired`].
enum Expired {
    /// Past `timeout`, as Redis closes an idle client.
    Idle,
    /// Past the handshake deadline, with no `timeout` set.
    Cap,
}

/// How often [`handshake_expired`] checks `timeout`, as the cron checks
/// the clients'.
const HANDSHAKE_CHECK: Duration = Duration::from_millis(100);

/// Complete once a TLS handshake that started at `accepted` has run too
/// long. Redis makes the client before the handshake, so `timeout` closes
/// one that stalls on the same rule as any idle client, measured from the
/// accept, as nothing it reads during the handshake counts as activity.
/// With no `timeout`, Redis never closes it; this server closes it after
/// `cap` instead, so a peer cannot hold a socket for ever. `timeout` is
/// read at each check, as a `CONFIG SET` may change it meanwhile. Nor
/// does `timeout` close one while a dataset loads, as the cron that
/// closes idle clients does not run then.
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

/// The next client on the Unix socket, if there is one; otherwise never.
async fn accept_unix(unix: Option<&UnixSocket>) -> std::io::Result<(UnixStream, &str)> {
    match unix {
        Some(unix) => unix.accept().await,
        None => std::future::pending().await,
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

    /// For malformed RESP, tell the client before the connection is closed,
    /// as Redis does. Redis logs neither this nor a plain disconnect at its
    /// default `loglevel`.
    async fn report_read_error(&mut self, e: &anyhow::Error) {
        if let Some(parse_error) = e.downcast_ref::<ParseError>() {
            let error = format!("ERR {parse_error}");
            self.config.commandstats.error_replied(&error);
            let reply = Value::Error(error);
            self.client
                .replied(resp::encoded_len(&reply, self.client.proto()));
            if let Some(output) = self.output.as_ref() {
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

    /// Write the client's output before it is closed, as Redis does. On
    /// the I/O-thread path, where `flush` returns at once, dropping the
    /// connection does.
    async fn flush_before_close(&mut self) {
        if let Some(output) = self.output.as_ref() {
            // On the direct path, its limit still closes a subscriber that
            // does not read.
            tokio::select! {
                _ = self.conn.flush() => {}
                () = output.closed() => self.conn.abort(),
            }
        } else {
            let _ = self.conn.flush().await;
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
        let loading = Rc::clone(&self.config.loading);
        // Not while a `DEBUG RELOAD` or `DEBUG LOADAOF` of its own loads,
        // as Redis' `protectClient` keeps the client until it ends: the
        // load would be dropped half done.
        let killed = async {
            client.killed().await;
            loading.until_released(client.id).await;
        };
        let result = tokio::select! {
            // A kill seen first wins: the client runs nothing more.
            biased;
            () = killed => Ok(()),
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
        if let Some(aof) = self.config.aof.writer() {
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
            // As at the end of a batch: the replies are handed over without
            // waiting for the socket, and a subscriber's are held to its
            // limit, which Redis checks with them still unwritten.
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
            self.config.slowlog.start_batch();
            // Messages published before these requests were read go first,
            // as Redis has already added them to the client's output. Then
            // clients are evicted, as Redis' `processCommand` evicts them
            // before it runs a command, which it aborts if it evicted the
            // client running it.
            if !self.forward_messages(&Event::Ready)? || !self.survives_eviction() {
                return Ok(());
            }

            if requests.len() > 1 {
                self.store()
                    .prefetch_strings(requests.iter().filter_map(string_key));
            }
            // A client that subscribes in this batch had its earlier
            // replies added before it was a subscriber.
            let subscribed_before = self.subscriber.is_some();
            let mut out = std::mem::take(&mut self.response_buf);
            let mut unrun: usize = requests.iter().map(Request::wire_len).sum();
            for request in &requests {
                let command = extract_command(request);
                let known = command.as_ref().ok().copied();
                self.start_request(known, request, unrun);
                unrun -= request.wire_len();
                // Counted against the query buffer limit if it waits.
                self.conn.set_unrun(unrun);
                if !self
                    .wait_to_run(known, request, &mut out, subscribed_before)
                    .await?
                {
                    return Ok(());
                }
                self.log.logged = false;
                let response = self.execute(command, request).await;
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
                        // Earlier replies must reach the replica before the RDB transfer.
                        self.release_replies(&mut out);
                        // Waiting for the socket, behind what the client
                        // owes, as the sync writes past the connection's
                        // buffer.
                        self.client.replied(out.len());
                        self.conn.write_reply_waiting(&mut out).await?;
                        // TODO(#12): this calls `reply_bytes_handed_over` but not
                        // `output.replies_written()`, so a shared output's held count stays
                        // inflated until the next batch ends. Call `replies_written` here too, as
                        // `replies_handed_over` does.
                        // Handed over, so not charged to a subscription
                        // after a refused sync.
                        self.reply_bytes_handed_over();
                        // A client that hung up may not have sent the
                        // elements it put back yet (see `propagate_returns`):
                        // they go out before this replica's feed starts, or
                        // before a snapshot holds them, so it gets each once.
                        // That is done before the checks below, so nothing is
                        // appended between them and the sync, and so also
                        // when they refuse the `PSYNC`.
                        self.log.propagate(&self.config, None);
                        if let Some(aof) = self.config.aof.writer() {
                            // Visible to other clients, they must not wait
                            // for a later write. A failure is seen below.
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
                    // As Redis' `CLIENT_CLOSE_AFTER_REPLY`: the requests
                    // after are not run, and a monitor is sent nothing
                    // more.
                    break;
                }
                // `hold` has moved a `CLIENT REPLY SKIP` on.
                self.mute_monitor();
                self.hold_queued_output();
            }
            self.client.end_batch();
            self.release_replies(&mut out);
            self.before_sleep();
            // Before the batch ends, so the next is parsed with the
            // limits for a client that has authenticated, or not.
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
            // As Redis' `beforeSleep` evicts clients once it has written
            // the replies.
            if !self.replies_handed_over(subscribed_before)? || !self.survives_eviction() {
                return Ok(());
            }
            self.response_buf = out;
        }
        Ok(())
    }

    /// As Redis' `beforeSleep` once a batch has run: a fast active expire
    /// cycle, if the last slow one ran out of time or many keys may have
    /// expired, then the invalidations the tracker holds for after the
    /// replies.
    fn before_sleep(&self) {
        active_expire::run(&self.config, Cycle::Fast);
        self.config.tracker.before_sleep();
    }

    /// Whether the client was killed while a `DEBUG RELOAD` or `DEBUG
    /// LOADAOF` it ran, a `known` command, held the kill off (see
    /// `handle_conn`): it then runs nothing more, as Redis frees it once
    /// the load ends. A kill during any other `DEBUG` was not held off.
    fn killed_while_loading(&self, known: Option<Command>) -> bool {
        known == Some(Command::Debug) && self.client.is_killed()
    }

    /// Evict clients over `maxmemory-clients`. Return whether this one is
    /// left: one evicted is sent nothing more, not even replies handed to
    /// the connection but not yet written, of which Redis' `beforeSleep`
    /// first writes what the socket takes.
    fn survives_eviction(&mut self) -> bool {
        self.config.clients.evict(self.config.maxmemory.limit());
        if self.client.is_killed() {
            self.conn.abort();
            return false;
        }
        true
    }

    /// Before `replies` bytes of replies are handed to the connection.
    /// Return whether the connection stays open, as it does not once
    /// closed for its output limit while the batch ran, as a subscriber in
    /// `EXEC` can be, or by these replies: freed, as Redis frees it,
    /// without them.
    fn ready_to_hand_over(&mut self, replies: usize) -> Result<bool> {
        if self.output.as_ref().is_some_and(Output::is_closed) {
            self.forward_messages(&Event::Closed)?;
            return Ok(false);
        }
        // As Redis checks a normal client's limit as it adds the replies a
        // batch makes, all before it writes any: one closed is freed
        // without them.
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

    /// The replies counted so far have been handed to the connection.
    fn reply_bytes_handed_over(&mut self) {
        self.exec_reply_bytes = 0;
        self.unheld_reply_bytes = 0;
    }

    /// The batch's replies, and the messages taken into them, have been
    /// handed to the connection: check the output limit. Return whether
    /// the connection stays open.
    fn replies_handed_over(&mut self, subscribed_before: bool) -> Result<bool> {
        self.reply_bytes_handed_over();
        let Some(output) = self.output.as_ref() else {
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
        let Some(output) = self.output.as_ref() else {
            return Ok(true);
        };
        forward(&mut self.conn, Some(&self.client), output, event)
    }

    /// Flush the AOF, then encode the held replies into `out`, so no reply
    /// reaches the client before its command's AOF bytes are written, as
    /// Redis writes `aof_buf` before the replies. One flush serves every
    /// command since the last, and a batch that appended nothing does no
    /// AOF I/O. With `appendfsync always`, a failed flush turns the reply
    /// of each command that appended into the error, unless what it
    /// appended was written before, by another flush or a retry. That
    /// error is not counted in `errorstats` or as a failed call: Redis
    /// exits instead.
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
                // An `EXEC`, the only command that replies `Array` or
                // `Unframed`: only the replies in it that appended.
                Some(error) if unwritten && response.is_array() => {
                    response.encode(out, proto, Some(error));
                }
                Some(error) if unwritten => out.push_value(error, proto),
                _ => response.encode(out, proto, None),
            }
        }
    }

    /// Serve the clients blocked on keys made ready, unless a load fills
    /// the databases: not by a command run while the load yields, from
    /// half a dataset, but once the load has ended, by the command that
    /// loads, or by the load itself. An asynchronous load fills databases
    /// of its own, and does not wait.
    fn serve_blocked_lists(&self) {
        if !self.config.loading.refuses() {
            self.config.dbs.serve_blocked_lists();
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
        // As Redis' `call()` starts counting errors anew.
        self.late_error.set(false);
        let mut timing = None;
        // Invalidations for this client that go before its reply.
        let mut before = Vec::new();
        let measure = self.begin_hotkeys(known, request);
        // Replies that what is propagated after them must not hold.
        let is_exec = matches!(command, Ok(Command::Exec));
        // A RESP3 subscriber may run any command, so its writes append.
        // `RESET` appends nothing, and its reply carries the messages.
        let pubsub = (self.subscriber.is_some() && self.client.proto() == Proto::Resp2)
            || matches!(
                command,
                Ok(Command::Subscribe | Command::Unsubscribe | Command::Reset)
            );
        let response = match command {
            Ok(command) => match args::check_arity(command, args)
                .and_then(|()| self.check_protected(command, args))
            {
                // The transaction's time holds for the commands in it.
                Ok(()) if self.in_exec => {
                    let replica = self.replica_write(command, args);
                    let (result, run) = timed(
                        self.process(command, request),
                        replica.as_ref(),
                        &latency,
                        &accepted,
                        event,
                    )
                    .await;
                    timing = Some(run);
                    result.map_err(|e| args::name_arity_error(e, command, args))
                }
                Ok(()) => {
                    // Every database shares the command's time, so any
                    // one sets it, even for a command that selects another.
                    let replica = self.replica_write(command, args);
                    let dbs = Rc::clone(&self.config.dbs);
                    let tracker = Rc::clone(&self.config.tracker);
                    let id = self.client.id;
                    let ((result, run), first) = at_command_time(
                        dbs.db(0),
                        command.may_block(),
                        (&tracker, id),
                        timed(
                            self.process(command, request),
                            replica.as_ref(),
                            &latency,
                            &accepted,
                            event,
                        ),
                    )
                    .await;
                    before = first;
                    timing = Some(run);
                    result.map_err(|e| args::name_arity_error(e, command, args))
                }
                Err(e) => Err(self.refuse(command, request, e)),
            },
            Err(e) => Err(self.reject(None, e)),
        };
        self.refuse_on_wake(known, args, &response, ran_before);
        let ran = self.ran > ran_before;
        // The error `DEBUG ERROR` replies is none, as Redis sends it raw.
        let raw_error = ran
            && known == Some(Command::Debug)
            && args.len() == 2
            && args
                .first()
                .is_some_and(|arg| arg.eq_ignore_ascii_case(b"error"));
        // The command's own time, as Redis' `c->duration`, without serving
        // the clients it unblocked or propagating it below.
        let busy = timing.as_ref().map_or(Duration::ZERO, |timing| timing.busy);
        if let (true, Some(command), Some(timing)) = (ran, known, timing) {
            let late = self.late_error.take();
            let failed = (response.as_ref().map_or(true, Response::is_error) && !raw_error) || late;
            self.record_call(command, request, &timing, failed);
        }
        // As in Redis, blocked clients are served once the command, or the
        // whole transaction, has run, with what their keys hold then.
        if !self.in_exec {
            self.serve_blocked_lists();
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
        let response = response.unwrap_or_else(|e| Value::Error(e.to_string()).into());
        // Even if `CLIENT REPLY` drops it, as Redis counts it.
        for error in response.errors().into_iter().filter(|_| !raw_error) {
            self.config.commandstats.error_replied(error);
        }
        if let Some(measure) = measure {
            self.end_hotkeys(&measure, request, &response, busy);
        }
        self.after_invalidations(before, response)
    }

    /// As Redis runs a command that a write woke again, and so refuses one
    /// woken on a replica that has turned read only since it blocked: not
    /// run, but refused, given `response` and what `self.ran` was as the
    /// command started.
    fn refuse_on_wake(
        &mut self,
        known: Option<Command>,
        args: &[Bytes],
        response: &Result<Response>,
        ran_before: usize,
    ) {
        let Some(command) = known.filter(|command| command.may_block()) else {
            return;
        };
        let read_only = matches!(
            response,
            Err(e) if matches!(e.downcast_ref(), Some(RedisError::ReadOnlyReplica))
        );
        if read_only && self.ran > ran_before {
            self.ran = ran_before;
            // Nor measured, as a refused command is not.
            self.dispatched = false;
            let spec = running_spec(command, args);
            if spec.is_implemented() {
                self.config.commandstats.rejected(spec.name);
            }
        }
    }

    /// `response`, after `before`, the invalidations of keys its command
    /// flushed or found expired, which Redis sends as they happen, so
    /// before the reply; but those of an `EXEC` go after its whole reply,
    /// as Redis sends them once the transaction ends.
    fn after_invalidations(&self, before: Vec<u8>, response: Response) -> Response {
        if before.is_empty() {
            return response;
        }
        match response {
            Response::Replicate(_) => {
                if let Some(output) = self.client.output().as_ref() {
                    output.push(Bytes::from(before));
                }
                response
            }
            response if response.is_array() => Response::Then(Box::new(response), before),
            response => Response::Messages(before, Box::new(response)),
        }
    }

    /// Remember the keys a read of a tracking client names, as Redis'
    /// `trackingRememberKeys`: not in `BCAST` mode, and in `OPTIN` or
    /// `OPTOUT` mode only as `CLIENT CACHING` said.
    fn remember_tracked_keys(&self, command: Command, request: &Request) {
        {
            let tracking = self.client.tracking();
            let caching = tracking.caching;
            if !tracking.on
                || tracking.bcast
                || (tracking.optin && !caching)
                || (tracking.optout && caching)
            {
                return;
            }
        }
        let argv = request.argv();
        let positions = super::command::key_positions(command, argv);
        self.config.tracker.remember(
            self.client.id,
            positions
                .iter()
                .filter_map(|&at| argv.get(at))
                .map(|key| &key[..]),
        );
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
        // As Redis' `rejectCommand` counts it, but for an unknown
        // subcommand, which Redis does not look up.
        let unknown = matches!(
            error.downcast_ref::<RedisError>(),
            Some(RedisError::UnknownSubcommand(..))
        );
        // Nor one an `EXEC` refuses, which Redis' `execCommand` refuses
        // without `rejectCommand`.
        let spec = running_spec(command, request.args());
        if !unknown && !self.in_exec && spec.is_implemented() {
            self.config.commandstats.rejected(spec.name);
        }
        self.reject(Some(command), error)
    }

    /// Count the running command as run, and start its time.
    fn accept(&mut self) {
        self.ran += 1;
        self.accepted.set(Some(Ticks::now()));
    }

    /// Note a command that ran, and whether it `failed`, in its
    /// `commandstats`, the latency monitor, its histogram and the slow
    /// log, as Redis' `call()` does once it returns, or, for a command that
    /// blocked, once it ends.
    fn record_call(&self, command: Command, request: &Request, timing: &Timing, failed: bool) {
        let args = request.args();
        let spec = running_spec(command, args);
        if !spec.is_implemented() {
            return;
        }
        self.config
            .commandstats
            .called(spec.name, timing.busy, failed);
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
        self.config.commandstats.slowlogged(spec.name, timing.busy);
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
        if !self.authenticated
            && self.config.acl.auth_required()
            && !command.spec().has_flag("no_auth")
        {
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

        // As Redis' `ACLCheckAllPerm`, in `processCommand` or, for the
        // commands an `EXEC` runs, its `execCommand`, as rules may have
        // changed since they were queued.
        if let Some(error) = self.acl_refusal(command, request) {
            return Err(self.refuse(command, request, error));
        }

        // As Redis' `processCommand`, keys are evicted before any command
        // when over `maxmemory`, and one that may grow the dataset is
        // refused if not enough could be, queued or not. Those an `EXEC`
        // runs were judged with it.
        // None while a dataset loads, as Redis' `isSafeToPerformEvictions`.
        if !self.in_exec
            && self.config.maxmemory.limit() != 0
            && !self.config.loading.active()
            && maxmemory::perform_evictions(&self.config) == Evicted::Fail
            && self.denies_oom(command, args)
        {
            let error = anyhow::anyhow!("OOM command not allowed when used memory > 'maxmemory'.");
            return Err(self.refuse(command, request, error));
        }

        // As Redis refuses a write for the disk or on a read-only replica
        // before it checks the client's mode, and an `EXEC` so for the
        // commands it queued.
        if let Err(error) = self.writable(command, args) {
            return Err(self.refuse(command, request, error));
        }

        // As Redis checks only what a client sends: a command `EXEC` runs
        // after a `SUBSCRIBE` in it still runs.
        if !self.in_exec && self.refused_when_subscribed(command) {
            let name = full_name(Some(command), args).unwrap_or(command.spec().name);
            let error = RedisError::CommandWithoutSubscribe(name).into();
            return Err(self.refuse(command, request, error));
        }

        if self.refused_to_monitor(command, args) {
            let error = anyhow::anyhow!("ERR Replica can't interact with the keyspace");
            return Err(self.refuse(command, request, error));
        }

        // As Redis' `processCommand`, while a dataset loads, a command
        // flagged neither `loading` nor, while it loads asynchronously,
        // `no_async_loading` is refused, and an `EXEC` so for the
        // commands it queued. Those an `EXEC` runs were judged with it.
        if !self.in_exec && self.refused_while_loading(command, args) {
            return Err(self.refuse(command, request, RedisError::Loading.into()));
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
            if let Some(e) = self.aof_always().and_then(|aof| aof.unwritten_error()) {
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
                .writes(args)
                .then(|| Cow::Borrowed(&request.raw()[..])),
        };
        // Run the command, keeping its error until expired keys it dropped
        // are propagated: they must reach replicas even if it failed.
        let response = self.dispatch(&mut call).await;
        // As Redis' `call`, whether the read failed or not.
        if self.client.tracking().on && spec.has_flag("readonly") {
            self.remember_tracked_keys(command, request);
        }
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
    /// new command is added there, and to the generated table. A new Redis
    /// group adds its module, an arm here and in `replay_write`, and its enum
    /// to the `commands` exports and their family test.
    async fn dispatch(&mut self, call: &mut Call<'_>) -> Result<Response> {
        match call.command.family() {
            Family::Connection(command) => self.connection_command(command, call),
            Family::Geo(command) => self.geo_command(command, call),
            Family::Keyspace(command) => self.keyspace_command(command, call).await,
            Family::List(command) => self.list_command(command, call).await,
            Family::PubSub(command) => self.pubsub_command(command, call),
            Family::Server(command) => self.server_command(command, call).await,
            Family::SortedSet(command) => self.sorted_set_command(command, call),
            Family::Stream(command) => self.stream_command(command, call).await,
            Family::String(command) => self.string_command(command, call),
            Family::Transactions(command) => self.transactions_command(command, call),
        }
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
    fn aof_always(&self) -> Option<Rc<AofWriter>> {
        self.config
            .aof
            .writer()
            .filter(|aof| aof.fsync() == AppendFsync::Always)
    }

    /// Make the reply wait for every write appended to the AOF so far, and
    /// be the error if writing them fails, as if this command wrote. For
    /// the reply of a duplicate `XADD`, which appends nothing but names an
    /// entry an earlier write appended, perhaps in this same batch, and
    /// for reads with `appendfsync always` (see `process`).
    fn await_logged_writes(&mut self) {
        if let Some(aof) = self.config.aof.writer() {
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
    /// is sent. A replica with `replica-read-only no` serves `BLPOP`s
    /// too, so it waits the same way, for its AOF.
    async fn propagate_returns(&mut self) {
        if self.config.dbs.only_returns_pending() {
            tokio::task::yield_now().await;
        }
        self.log.propagate(&self.config, None);
    }

    /// What [`ReplicaWrite`] needs, if `command` with `args` writes: the
    /// server may be a replica by the time it runs, as after a pause.
    fn replica_write(&self, command: Command, args: &[Bytes]) -> Option<Replica> {
        let config = &self.config;
        command.writes(args).then(|| Replica {
            role: Rc::clone(&config.role),
            live: Arc::clone(&config.live),
            dbs: Rc::clone(&config.dbs),
        })
    }

    /// Whether the commands an `EXEC` would run write, as Redis judges an
    /// `EXEC` by the flags of the commands it queued.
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

    /// Whether `command` with `args` is refused while a dataset loads, as
    /// Redis' `processCommand` judges it: without the `loading` flag, or,
    /// while it loads asynchronously, with `no_async_loading`, it or, for
    /// an `EXEC`, any command it queued.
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

    /// Whether `command` with `args` is refused when out of memory: one
    /// Redis flags `denyoom`, or an `EXEC` that would run one, as Redis
    /// judges it by the flags of the commands it queued.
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

    /// [`check_writable`](Self::check_writable), or the refusal it gave as
    /// the pause check ran: an AOF retry in between must not let a write
    /// that a pause would hold run at once.
    ///
    /// As in Redis with `replica-read-only yes`: a replica's data comes
    /// only from its leader. With `no`, its clients' writes stay on it and
    /// its AOF, and go to none of its replicas.
    ///
    /// Also, as Redis' `writeCommandsDeniedByDiskError`, writes and `PING`
    /// are refused while the AOF cannot be written, so none is applied
    /// that the file might never hold, or while the last `BGSAVE` failed
    /// under `stop-writes-on-bgsave-error`. Commands run by EXEC were
    /// checked when it started, so it is not cut short.
    fn writable(&mut self, command: Command, args: &[Bytes]) -> Result<()> {
        match self.refused.take() {
            Some(refusal) => Err(refusal),
            None => self.check_writable(command, args),
        }
    }

    fn check_writable(&self, command: Command, args: &[Bytes]) -> Result<()> {
        // A transaction that writes is discarded so even if it was queued
        // before the AOF or a `BGSAVE` failed or the server became a
        // replica.
        let writes = command.writes(args) || (command == Command::Exec && self.queued_writes());
        // As Redis' `writeCommandsDeniedByDiskError`, which looks at the
        // RDB before the AOF, and refuses a `PING` too.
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

/// Send what earlier work left to propagate, such as an element a
/// cancelled `BLPOP` put back while its client yields (see
/// [`Server::propagate_returns`]), before a snapshot that holds it is
/// taken, as for an AOF rewrite, or the pops a replica made for its
/// clients' `BLPOP`s once its leader's command pushed to their lists.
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

fn string_key(request: &Request) -> Option<&[u8]> {
    matches!(request.command()?, Command::Get | Command::Set)
        .then(|| request.args().first().map(|key| &key[..]))
        .flatten()
}

/// Run `command`, a command's future, at one time, as Redis runs each
/// command at its `commandTimeSnapshot`: the store's time is set while it
/// is polled, and restored when it yields, so other clients run at their
/// own. A command that blocks, if `rerun`, takes a new time each time it
/// wakes, as Redis takes one each time it runs a blocked command again;
/// any other keeps the time it began at, as an `EXEC` does for the
/// commands in it.
///
/// It also runs as client `id`'s for `tracker` (see
/// [`Tracker::enter`](super::Tracker::enter)) whenever it is polled, and
/// returns, with its output, the invalidations for that client that go
/// before its reply.
async fn at_command_time<F: Future>(
    store: &Store,
    rerun: bool,
    (tracker, id): (&super::Tracker, u64),
    command: F,
) -> (F::Output, Vec<u8>) {
    let mut command = pin!(command);
    let mut began = None;
    let mut before = Vec::new();
    let output = future::poll_fn(|cx| {
        let time = match began {
            Some(time) if !rerun => time,
            _ => Store::clock_ms(),
        };
        began = Some(time);
        let _restore = RestoreTime(store, store.set_command_time(Some(time)));
        let _current = tracker.enter(id, &mut before);
        command.as_mut().poll(cx)
    })
    .await;
    (output, before)
}

/// The parts of the server's config that [`ReplicaWrite`] reads each time
/// a client's write is polled, as the role or `replica-read-only` may
/// change while it waits.
struct Replica {
    role: Rc<Role>,
    live: Arc<Live>,
    dbs: Rc<Databases>,
}

/// A writable replica's client write, while it is polled, run as Redis
/// runs a write on a replica with `replica-read-only no`: an expired key
/// it finds is dropped, its `DEL` going to the AOF alone, as Redis'
/// lookups for a write force the deletion there, and a key it gives an
/// expiry is tracked for the replica to expire (see
/// [`Databases::expire_replica_keys`]). Puts the expiry mode and the
/// tracking back when dropped, as the command yields, so other clients'
/// reads still leave expired keys to the leader. A read that the write
/// makes drops an expired key too, where Redis' would leave it.
struct ReplicaWrite<'a> {
    dbs: &'a Databases,
    tracking: bool,
}

impl<'a> ReplicaWrite<'a> {
    /// Begin, on a writable replica whose clients' reads hide expired
    /// keys, or return `None`.
    fn begin(replica: &'a Replica) -> Option<Self> {
        let dbs = &*replica.dbs;
        let writable_replica = !replica.role.is_leader() && !replica.live.replica_read_only();
        if !writable_replica || dbs.expiry_mode() != ExpiryMode::Hide {
            return None;
        }
        dbs.set_expiry_mode(ExpiryMode::Drop);
        let tracking = dbs.track_replica_keys(true);
        Some(Self { dbs, tracking })
    }
}

impl Drop for ReplicaWrite<'_> {
    fn drop(&mut self) {
        if self.dbs.expiry_mode() == ExpiryMode::Drop {
            self.dbs.set_expiry_mode(ExpiryMode::Hide);
        }
        self.dbs.track_replica_keys(self.tracking);
    }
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

/// Run `command`, timing it, and as a [`ReplicaWrite`] each time it is
/// polled on a writable replica if it is a write, for which the caller
/// gives `replica`. A run that marks `accepted` counts only from then,
/// not the checks before it. Each run that ends waiting is noted in the
/// latency monitor at once as `event`, as Redis' `call()` notes every run
/// of a command, including one that blocks again after it wakes.
async fn timed<F: Future>(
    command: F,
    replica: Option<&Replica>,
    latency: &Latency,
    accepted: &Cell<Option<Ticks>>,
    event: Option<&'static str>,
) -> (F::Output, Timing) {
    let mut command = pin!(command);
    let mut timing = Timing {
        busy: Duration::ZERO,
        last: Duration::ZERO,
        blocked: false,
    };
    let output = future::poll_fn(|cx| {
        // An enclosing `EXEC`'s mark is set aside while a command in it runs.
        let outer = accepted.take();
        // The first run counts from `accepted`, which saves a clock read.
        let woke = timing.blocked.then(Ticks::now);
        let write = replica.and_then(ReplicaWrite::begin);
        let poll = command.as_mut().poll(cx);
        drop(write);
        let mine = accepted.replace(outer);
        // The later of the two: `None` is less than any time.
        let spent = mine.max(woke).map_or(Duration::ZERO, Ticks::elapsed);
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
pub(super) fn running_spec(command: Command, args: &[Bytes]) -> &'static CommandSpec {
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

/// Propagate the eviction of `key` from database `db`, as Redis'
/// `propagateDeletion`: a `DEL`, or an `UNLINK` if `lazy`, alone.
pub(super) fn propagate_evicted(config: &Config, db: usize, key: &[u8], lazy: bool) {
    let command: &[u8] = if lazy { b"UNLINK" } else { b"DEL" };
    let frame = Value::Array(vec![
        Value::BufBulk(command.to_vec()),
        Value::BufBulk(key.to_vec()),
    ]);
    Log::default().send(config, db, &frame.encode());
}

/// `DEL key [key ...]`, RESP-encoded.
pub(super) fn del_frame(keys: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Vec<u8> {
    let parts = std::iter::once(b"DEL".to_vec())
        .chain(keys.into_iter().map(|key| key.as_ref().to_vec()))
        .map(Value::BufBulk)
        .collect();
    Value::Array(parts).encode()
}

/// `LPOP key`, RESP-encoded.
fn lpop_frame(key: &[u8]) -> Vec<u8> {
    Value::Array(vec![
        Value::BufBulk(b"LPOP".to_vec()),
        Value::BufBulk(key.to_vec()),
    ])
    .encode()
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
            let push = [&b"LPUSH"[..], key.as_bytes()]
                .into_iter()
                .chain(head.iter().rev().map(|element| &element[..]))
                .map(|part| Value::BufBulk(part.to_vec()))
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
            .position(|option| args::is_option(word, option.as_bytes()))
    }) {
        given[i] = true;
        next += 1;
    }
    (given, next)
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

/// Command handlers shared between `Server`, `Follower` and the AOF load.
pub(crate) trait StoreCommands {
    /// Every database of the server.
    fn dbs(&self) -> &Databases;

    /// The database commands run in.
    fn db_index(&self) -> usize;

    /// Make database `db` the one commands run in.
    fn select(&self, db: usize);

    /// After a `FLUSHALL` applied from the leader's stream, as Redis'
    /// `flushAllDataAndResetRDB`, stop a save under way and save if a
    /// `save` rule is set. Nothing to do by default, as while the AOF
    /// loads.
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

    /// Apply a write command from the AOF, without replying, returning
    /// the error it replied, if any. A command that fails is logged and
    /// skipped, as Redis ignores the error reply, so one bad command does
    /// not stop the load. One that is not a write changes nothing, so is
    /// skipped too, without an error.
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

    /// Apply a write command without replying, returning whether it is
    /// one this server replays.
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

    /// The database the client selected, kept in its registry entry so
    /// `CLIENT LIST` and `CLIENT INFO` show it.
    fn db_index(&self) -> usize {
        self.client.db()
    }

    fn select(&self, db: usize) {
        self.client.set_db(db);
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
    /// next flush, before any reply goes out. A replica drops keys only
    /// for its own clients' writes (see [`ReplicaWrite`]), and sends
    /// those `DEL`s to its AOF alone, as Redis does.
    fn propagate(&mut self, config: &Config, write: Option<(usize, &[u8])>) {
        let leader = config.role.is_leader();
        // Pops for blocked clients, and elements put back by those that
        // ended before taking theirs: made before the command's own write.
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
            self.logged |= (!expired.is_empty() || returned) && config.aof.is_on();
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
        if let Some(aof) = config.aof.writer() {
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
        if let Some(aof) = config.aof.writer() {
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
        if let Some(aof) = config.aof.writer() {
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
            if let Some(aof) = config.aof.writer() {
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

    fn refuse(&self) {
        self.client.unblock(Unblock::ReadOnly);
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
    /// server became a replica; `READONLY`, if a replica turned read only
    /// refused it as it woke.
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
            Waited::Unblocked(Unblock::ReadOnly) => bail!(RedisError::ReadOnlyReplica),
        }
    }
}

/// Hand the messages waiting in `output` to `conn`, which writes them
/// without waiting, unless `event` closes it, as passing its output limit
/// does. Return whether the connection stays open.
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
                // Counted as written, as Redis counts every byte it
                // writes to a client, which also makes it not idle.
                if let Some(client) = client {
                    client.replied(messages.iter().map(Bytes::len).sum());
                }
                conn.write_now(&messages)?;
            }
            return Ok(true);
        }
    }
    eprintln!("Client closed for overcoming of output buffer limits");
    // As Redis frees the client, without writing what is queued.
    conn.abort();
    Ok(false)
}

/// Run `wait` unless the client closes `conn` while it blocks. Then the
/// wait is dropped, with the registrations it holds, `hung_up` is set and
/// this fails, as Redis unblocks a client whose socket closes. With
/// `client`, the client shows as blocked while it waits, and `CLIENT
/// UNBLOCK` may end the wait, which is then dropped too.
///
/// With `output`, a monitor's or a subscriber's, what it is sent goes out
/// as it comes while the client blocks, as Redis adds it to the client's
/// output: first the monitor line of the command that blocks, fed as it
/// began to, so before its reply, as Redis' `call` feeds it once the
/// command has blocked. Closed for its output limit meanwhile, or found
/// gone by a write, the client is freed as one that hung up.
async fn unless_closed<T>(
    conn: &mut ClientConn,
    hung_up: &mut bool,
    client: Option<&Client>,
    output: Option<&Output>,
    wait: impl Future<Output = T>,
) -> Result<Waited<T>> {
    let mut wait = pin!(wait);
    // A command that need not block, such as `XREAD` without `BLOCK` or
    // `BLPOP` on a non-empty list, completes even for a client that has
    // closed its side. Its reply may then be lost, as in Redis, which also
    // runs a request before it finds that the socket is gone.
    if let Poll::Ready(done) = future::poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx))).await {
        // Drops a ready check the wait set.
        if let Some(client) = client {
            client.set_blocked(None);
        }
        return Ok(Waited::Done(done));
    }
    if let Some(client) = client {
        client.set_blocked(Some(Blocked::Command));
    }
    // Closed for its output limit, or gone once written to, the client
    // is settled as one that hung up.
    let freed = || anyhow::anyhow!("Client closed while it blocked");
    let forwarded = |conn: &mut ClientConn, output: &Output, event: &Event| {
        matches!(forward(conn, client, output, event), Ok(true))
    };
    if let Some(output) = output {
        if !forwarded(conn, output, &Event::Ready) {
            if let Some(client) = client {
                client.set_blocked(None);
            }
            *hung_up = true;
            return Err(freed());
        }
    }
    let unblocked = async {
        match client {
            Some(client) => client.unblocked().await,
            None => std::future::pending().await,
        }
    };
    let mut unblocked = pin!(unblocked);
    // Read on past the read-ahead limit while it waits, as Redis reads a
    // blocked client up to its query buffer limit.
    conn.set_waiting(true);
    let waited = loop {
        let sent = async {
            match output {
                Some(output) => output.next().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            // A close seen first wins over a wake-up, so a client that
            // closes while blocked takes nothing. A pending `CLIENT
            // UNBLOCK` wins over a result: one run once the wait had its
            // result left the client to take it and set no reason (see
            // `Client::unblock`), so a reason means the result came after
            // it. A `BLPOP` unblocked first is never served. A timeout not
            // yet seen loses too, as Redis handles timeouts between event
            // loop runs, after the commands of the last. What the client is
            // sent meanwhile goes first, as Redis adds it to the output
            // before the reply.
            biased;
            () = conn.closed() => {
                *hung_up = true;
                break Err(anyhow::anyhow!("Client closed the connection"));
            }
            event = sent => {
                let output = output.expect("sent only with an output");
                if !forwarded(conn, output, &event) {
                    *hung_up = true;
                    break Err(freed());
                }
            }
            reason = &mut unblocked => break Ok(Waited::Unblocked(reason)),
            done = &mut wait => break Ok(Waited::Done(done)),
        }
    };
    conn.set_waiting(false);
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
            head: head
                .iter()
                .map(|&e| e.as_bytes().into())
                .collect::<VecDeque<_>>(),
            expiry: None,
        }
    }

    /// A TLS handshake idle past `timeout` is not closed while a dataset
    /// loads, as Redis' cron, which would close it, does not run then;
    /// once loaded, it is.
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

    /// Each `DEL` goes in its place among the list changes: after an
    /// element put back into a list that then expired, and before one put
    /// back into a list created again after its key expired.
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

        // Inside a transaction, a `DEL` each.
        let changes = changes_frame(&[], &expired[1..3], true);
        assert_eq!(
            changes.frame,
            [resp(&["DEL", "k"]), resp(&["DEL", "y"])].concat()
        );
    }

    /// Elements put back are sent with their bytes, which may be any.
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

    /// A list created again by an element put back gets its expiry back
    /// in the same transaction as the push.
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
