//! The connected clients, and the pauses that hold their commands.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    rc::Rc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::{sync::Notify, time::Instant};

use super::io_threads;
use super::pubsub::Output;
use super::OutputLimit;
use crate::acl::UserRef;
use crate::data::{Databases, ExpiryMode};
use crate::network::resp::{Proto, Value};

pub const REDIS_VERSION: &str = "8.12.0";

/// For a replica's link to its leader, replaced each time the link connects.
#[derive(Debug, Clone, Default)]
pub struct Peer {
    /// `ip:port`, `[ip]:port` for IPv6, or the socket's path and `:0`.
    pub addr: String,
    pub laddr: String,
    pub fd: i32,
    pub unix: bool,
}

impl Peer {
    /// As Redis' `islocalClient`, which decides who `local` lets run a
    /// protected command.
    #[must_use]
    pub fn is_local(&self) -> bool {
        self.unix || self.addr.starts_with("127.") || self.addr.starts_with("[::1]:")
    }
}

/// How `CLIENT LIST TYPE` and `CLIENT KILL TYPE` class a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientType {
    Normal,
    Replica,
    PubSub,
    Master,
}

impl ClientType {
    #[must_use]
    pub fn parse(name: &[u8]) -> Option<Self> {
        let types: [(&[u8], ClientType); 5] = [
            (b"normal", ClientType::Normal),
            (b"slave", ClientType::Replica),
            (b"replica", ClientType::Replica),
            (b"pubsub", ClientType::PubSub),
            (b"master", ClientType::Master),
        ];
        types
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|&(_, t)| t)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unblock {
    /// The command gives its timeout reply.
    Timeout,
    /// The command fails with `UNBLOCKED`.
    Error,
    /// The server became a replica: the command fails with `UNBLOCKED`.
    RoleChange,
    /// The replica is read only and the command, woken by its leader's write,
    /// would write: it fails with `READONLY`.
    ReadOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Blocked {
    /// Has a timeout, so `CLIENT UNBLOCK` may end it.
    Command,
    /// Waiting for a pause to end, which `CLIENT UNBLOCK` does not cut short.
    Paused,
    /// A `SHUTDOWN` waiting for replicas, which `CLIENT UNBLOCK` does not end
    /// either.
    Shutdown,
}

pub mod flag {
    pub const REPLICA: u32 = 1 << 0;
    pub const PUBSUB: u32 = 1 << 1;
    pub const MULTI: u32 = 1 << 2;
    pub const NO_EVICT: u32 = 1 << 3;
    pub const NO_TOUCH: u32 = 1 << 4;
    pub const CLOSE_AFTER_REPLY: u32 = 1 << 5;
    /// Redis also marks a monitor as a replica, but shows it as `O` and counts
    /// it as a normal client.
    pub const MONITOR: u32 = 1 << 6;
    /// A replica's link to its leader.
    pub const MASTER: u32 = 1 << 7;
}

/// In bytes, as `CLIENT LIST` shows them.
#[derive(Debug, Clone, Copy)]
pub struct ClientMemory {
    pub qbuf: usize,
    pub qbuf_free: usize,
    pub argv_mem: usize,
    pub multi_mem: usize,
    /// Replies not yet written, and `replica_queued`.
    pub omem: usize,
    /// The replication stream queued for a replica, mostly one copy shared with
    /// the other replicas.
    pub replica_queued: usize,
    /// `tot-mem`: also counts the client's own struct and reply buffer.
    pub total: usize,
}

/// `CLIENT TRACKING`'s settings. The keys a client caches are the
/// [`Tracker`](super::Tracker)'s.
#[derive(Debug, Default, Clone)]
// One for each of Redis' `CLIENT_TRACKING_*` flags.
#[allow(clippy::struct_excessive_bools)]
pub struct Tracking {
    pub on: bool,
    pub bcast: bool,
    pub optin: bool,
    pub optout: bool,
    pub noloop: bool,
    /// `CLIENT CACHING` was given for the next command.
    pub caching: bool,
    /// The client invalidations go to, or 0 for this one.
    pub redirect: i64,
    /// The client `redirect` names is gone.
    pub broken_redirect: bool,
    pub prefixes: BTreeSet<Vec<u8>>,
}

/// Shared by the connection's task and the registry.
pub struct Client {
    pub id: u64,
    peer: RefCell<Peer>,
    /// 0 for the command thread.
    io_thread: usize,
    created: Cell<Instant>,
    /// On [`io_threads::clock`].
    last_interaction: Cell<u64>,
    name: RefCell<Option<String>>,
    lib_name: RefCell<Option<String>>,
    lib_ver: RefCell<Option<String>>,
    flags: Cell<u32>,
    db: Cell<usize>,
    blocked: Cell<Option<Blocked>>,
    /// Set when a watched key changes.
    pub dirty: Rc<Cell<bool>>,
    /// Kept so that ACL rules can be checked against them when they change.
    channels: RefCell<Vec<Vec<u8>>>,
    /// How many commands are queued.
    multi: Cell<usize>,
    multi_mem: Cell<usize>,
    watched: Cell<usize>,
    /// Bytes of the batch's requests not yet done, counting the running one.
    qbuf: Cell<usize>,
    argv_mem: Cell<usize>,
    /// Bytes written or queued for the socket that it has not taken.
    unwritten: Box<dyn Fn() -> usize>,
    /// Since when the output has stayed at or past the normal soft limit.
    output_soft_since: Cell<Option<Instant>>,
    /// The full name, as `client|list`.
    last_command: Cell<Option<&'static str>>,
    tracking: RefCell<Tracking>,
    /// Where messages pushed to a subscriber, monitor or RESP3 client wait.
    output: RefCell<Option<Output>>,
    /// Set once the client is registered, and by `AUTH`. A leader link has
    /// none.
    user: RefCell<Option<UserRef>>,
    proto: Cell<Proto>,
    net_in: Cell<u64>,
    net_out: Cell<u64>,
    commands: Cell<u64>,
    /// Shared by every client, for `total_commands_processed`.
    all_commands: Rc<Cell<u64>>,
    read_events: Cell<u64>,
    pipeline_sum: Cell<u64>,
    pipeline_count: Cell<u64>,
    killed: Cell<bool>,
    kill: Notify,
    /// Drops the output queued for the client's socket.
    abort_output: RefCell<Option<Box<dyn Fn()>>>,
    /// How long since the socket last moved bytes, which the thread that reads
    /// and writes it notes.
    since_io: RefCell<Option<Box<dyn Fn() -> Duration>>>,
    /// Removes a replica from the replication hub.
    unregister_replica: RefCell<Option<Box<dyn Fn()>>>,
    /// How much of the replication stream queued for a replica is unwritten.
    replica_queued: RefCell<Option<Box<dyn Fn() -> usize>>>,
    unblock: Cell<Option<Unblock>>,
    unblock_notify: Notify,
    /// See [`set_ready_check`](Client::set_ready_check).
    ready_check: RefCell<Option<Box<dyn Fn() -> bool>>>,
}

impl Client {
    #[must_use]
    pub fn peer(&self) -> std::cell::Ref<'_, Peer> {
        self.peer.borrow()
    }

    /// Take up a leader link again over a new connection, as Redis'
    /// `replicationResurrectCachedMaster` does: the client keeps its ID, age
    /// and counters.
    pub fn relink(&self, peer: Peer) {
        *self.peer.borrow_mut() = peer;
        self.killed.set(false);
        self.touch();
    }

    #[must_use]
    pub fn client_type(&self) -> ClientType {
        if self.has(flag::MASTER) {
            ClientType::Master
        } else if self.has(flag::REPLICA) {
            ClientType::Replica
        } else if self.has(flag::PUBSUB) {
            ClientType::PubSub
        } else {
            ClientType::Normal
        }
    }

    #[must_use]
    pub fn has(&self, flag: u32) -> bool {
        self.flags.get() & flag != 0
    }

    pub fn set_flag(&self, flag: u32, on: bool) {
        let flags = self.flags.get();
        self.flags
            .set(if on { flags | flag } else { flags & !flag });
    }

    #[must_use]
    pub fn name(&self) -> Option<String> {
        self.name.borrow().clone()
    }

    /// An empty name clears it.
    pub fn set_name(&self, name: &str) {
        *self.name.borrow_mut() = (!name.is_empty()).then(|| name.to_owned());
    }

    /// Sets `lib-ver` if `ver`, else `lib-name`. An empty value clears it.
    pub fn set_lib(&self, ver: bool, value: &str) {
        let field = if ver { &self.lib_ver } else { &self.lib_name };
        *field.borrow_mut() = (!value.is_empty()).then(|| value.to_owned());
    }

    #[must_use]
    pub fn db(&self) -> usize {
        self.db.get()
    }

    pub fn set_db(&self, db: usize) {
        self.db.set(db);
    }

    #[must_use]
    pub fn age_secs(&self) -> u64 {
        self.created.get().elapsed().as_secs()
    }

    #[must_use]
    pub fn idle_past(&self, now: SystemTime, timeout: u32) -> bool {
        idle_past(
            now.checked_sub(self.idle()).unwrap_or(UNIX_EPOCH),
            now,
            timeout,
        )
    }

    /// Counts from the last command or reply, or the last bytes on the socket,
    /// even part of a request or reply.
    #[must_use]
    pub fn idle(&self) -> Duration {
        let idle = io_threads::clock().saturating_sub(self.last_interaction.get());
        let idle = Duration::from_nanos(idle);
        match &*self.since_io.borrow() {
            Some(since_io) => idle.min(since_io()),
            None => idle,
        }
    }

    /// Backdate the client to when its connection was accepted. A TLS client is
    /// made only after its handshake, but Redis counts its age from the accept.
    pub fn accepted_at(&self, at: Instant) {
        self.created.set(at);
        let ago = u64::try_from(at.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.last_interaction
            .set(io_threads::clock().saturating_sub(ago));
    }

    pub fn touch(&self) {
        self.last_interaction.set(io_threads::clock());
    }

    pub fn batch_read(&self, requests: usize, bytes: usize) {
        self.touch();
        add(&self.read_events, 1);
        add(&self.net_in, bytes);
        if requests > 0 {
            add(&self.pipeline_sum, requests);
            add(&self.pipeline_count, 1);
        }
    }

    /// A leader link sent an ACK. It counts as output but not as an
    /// interaction, so the link stays idle while only the replica sends.
    pub fn acked(&self, bytes: usize) {
        add(&self.net_out, bytes);
    }

    pub fn replied(&self, bytes: usize) {
        add(&self.net_out, bytes);
        if bytes > 0 {
            self.touch();
        }
    }

    /// `name` is `None` for an unknown command. `qbuf` counts the request and
    /// those after it in its batch.
    pub fn start_command(&self, name: Option<&'static str>, argv_mem: usize, qbuf: usize) {
        self.last_command.set(name);
        self.argv_mem.set(argv_mem);
        self.qbuf.set(qbuf);
    }

    pub fn ran_commands(&self, name: &'static str, ran: usize) {
        self.last_command.set(Some(name));
        self.count_commands(ran);
    }

    /// `ran` is 0 if the request was refused or queued. An `EXEC` counts its
    /// commands as each ends, with `count_commands`.
    pub fn end_command(&self, ran: usize) {
        self.argv_mem.set(0);
        self.count_commands(ran);
    }

    pub fn count_commands(&self, ran: usize) {
        add(&self.commands, ran);
        add(&self.all_commands, ran);
    }

    pub fn end_batch(&self) {
        self.qbuf.set(0);
        self.argv_mem.set(0);
    }

    #[must_use]
    pub(crate) fn user(&self) -> Option<UserRef> {
        self.user.borrow().clone()
    }

    pub(crate) fn set_user(&self, user: Option<UserRef>) {
        *self.user.borrow_mut() = user;
    }

    #[must_use]
    pub fn user_name(&self) -> String {
        // Redis' master client has no user, and is shown this way.
        if self.has(flag::MASTER) {
            return "(superuser)".to_owned();
        }
        self.user
            .borrow()
            .as_ref()
            .map_or_else(|| "default".to_owned(), |user| user.borrow().name.clone())
    }

    pub fn set_channels(&self, channels: &[Vec<u8>]) {
        if *self.channels.borrow() != channels {
            *self.channels.borrow_mut() = channels.to_vec();
        }
        self.set_flag(flag::PUBSUB, !channels.is_empty());
    }

    pub fn channels(&self) -> Vec<Vec<u8>> {
        self.channels.borrow().clone()
    }

    /// The number of commands queued and their bytes, or `None` outside
    /// `MULTI`.
    pub fn set_multi(&self, multi: Option<(usize, usize)>) {
        self.set_flag(flag::MULTI, multi.is_some());
        let (queued, bytes) = multi.unwrap_or_default();
        self.multi.set(queued);
        self.multi_mem.set(bytes);
    }

    pub fn set_watched(&self, n: usize) {
        self.watched.set(n);
    }

    /// How many keys the client watches.
    #[must_use]
    pub fn watched(&self) -> usize {
        self.watched.get()
    }

    #[must_use]
    pub fn blocked(&self) -> Option<Blocked> {
        self.blocked.get()
    }

    /// Ending a wait drops an `UNBLOCK` not yet seen.
    pub fn set_blocked(&self, blocked: Option<Blocked>) {
        self.blocked.set(blocked);
        if blocked.is_none() {
            self.unblock.set(None);
            self.ready_check.borrow_mut().take();
        }
    }

    /// `ready` tells [`unblock`](Self::unblock) that the wait already has its
    /// result, though the client has not run yet to take it. Dropped when the
    /// wait ends.
    pub fn set_ready_check(&self, ready: Box<dyn Fn() -> bool>) {
        *self.ready_check.borrow_mut() = Some(ready);
    }

    /// End the client's wait in a command, and return whether it was in one. It
    /// counts as unblocked at once, so a second `CLIENT UNBLOCK` finds nothing
    /// to end and the first reason stays.
    ///
    /// A wait that already has its result, such as an `XREAD` woken by an
    /// earlier `XADD`, is left to take it, since Redis would have served it by
    /// now. It stays blocked until it runs, as it may find nothing to read and
    /// wait again.
    pub fn unblock(&self, reason: Unblock) -> bool {
        if self.blocked.get() != Some(Blocked::Command) {
            return false;
        }
        if self
            .ready_check
            .borrow()
            .as_ref()
            .is_some_and(|ready| ready())
        {
            return false;
        }
        self.blocked.set(None);
        self.unblock.set(Some(reason));
        self.unblock_notify.notify_one();
        true
    }

    /// False once `CLIENT UNBLOCK` has ended the wait, so it takes no result.
    #[must_use]
    pub fn may_serve(&self) -> bool {
        self.unblock.get().is_none()
    }

    /// A wait has handed the client its result. It is no longer blocked, so a
    /// `CLIENT UNBLOCK` that runs before the client does finds nothing to end.
    pub fn served(&self) {
        self.blocked.set(None);
    }

    /// Cancel-safe.
    pub async fn unblocked(&self) -> Unblock {
        loop {
            if let Some(reason) = self.unblock.take() {
                return reason;
            }
            self.unblock_notify.notified().await;
        }
    }

    /// Output queued for the socket is dropped at once. The connection closes
    /// once the client's task runs.
    pub fn kill(&self) {
        self.killed.set(true);
        if let Some(abort) = &*self.abort_output.borrow() {
            abort();
        }
        let unregister = self.unregister_replica.borrow_mut().take();
        if let Some(unregister) = unregister {
            unregister();
        }
        self.kill.notify_one();
    }

    /// Kill a normal client whose output, with `adding` more bytes, is past
    /// `limit`, and return whether it is killed.
    ///
    /// Subscribers and monitors are checked with their messages, and replicas
    /// by the replication hub. A leader link is sent no replies. Redis checks
    /// only output that outgrows the fixed reply buffer, so less counts as
    /// none.
    pub fn check_output_limit(
        &self,
        limit: &OutputLimit,
        adding: usize,
        now: impl FnOnce() -> Instant,
    ) -> bool {
        if self.killed.get() {
            return true;
        }
        if self.client_type() != ClientType::Normal || self.has(flag::MONITOR) {
            // Its time past the soft limit starts over once it is normal.
            self.output_soft_since.set(None);
            return false;
        }
        let pending = (self.unwritten)() + adding;
        let pending = if pending > REPLY_BUFFER_SIZE {
            pending
        } else {
            0
        };
        if !limit.exceeded(pending, &self.output_soft_since, now) {
            return false;
        }
        eprintln!(
            "Client id={} addr={} scheduled to be closed ASAP for overcoming of output buffer limits.",
            self.id, self.peer.borrow().addr
        );
        self.kill();
        true
    }

    /// Lets [`kill`](Self::kill) remove a replica at once, rather than when its
    /// task runs.
    pub fn set_unregister_replica(&self, unregister: Box<dyn Fn()>) {
        *self.unregister_replica.borrow_mut() = Some(unregister);
    }

    pub fn set_replica_queued(&self, queued: Box<dyn Fn() -> usize>) {
        *self.replica_queued.borrow_mut() = Some(queued);
    }

    pub fn set_abort_output(&self, abort: Box<dyn Fn()>) {
        *self.abort_output.borrow_mut() = Some(abort);
    }

    pub fn set_since_io(&self, since_io: Box<dyn Fn() -> Duration>) {
        *self.since_io.borrow_mut() = Some(since_io);
    }

    #[must_use]
    pub fn is_killed(&self) -> bool {
        self.killed.get()
    }

    /// Cancel-safe.
    pub async fn killed(&self) {
        while !self.killed.get() {
            self.kill.notified().await;
        }
    }

    #[must_use]
    pub fn tracking(&self) -> std::cell::Ref<'_, Tracking> {
        self.tracking.borrow()
    }

    pub fn tracking_mut(&self) -> std::cell::RefMut<'_, Tracking> {
        self.tracking.borrow_mut()
    }

    #[must_use]
    pub fn output(&self) -> std::cell::Ref<'_, Option<Output>> {
        self.output.borrow()
    }

    pub fn set_output(&self, output: Option<Output>) {
        *self.output.borrow_mut() = output;
    }

    #[must_use]
    pub fn proto(&self) -> Proto {
        self.proto.get()
    }

    pub fn set_proto(&self, proto: Proto) {
        self.proto.set(proto);
    }

    #[must_use]
    pub fn memory(&self) -> ClientMemory {
        // TODO(#12): `qbuf` is set only while a command runs, so a partly read request counts 0:
        // for a half-sent 400K bulk Redis shows `qbuf=200000` and this shows `qbuf=0`. So
        // `maxmemory-clients` cannot evict a client for a large partial query buffer. Fix: report
        // the bytes the connection has buffered for the unfinished request.
        let qbuf = self.qbuf.get();
        // Redis' query buffer has a minimum size, so a small request leaves the
        // rest of it free.
        let qbuf_free = if qbuf > 0 {
            QUERY_BUFFER_ALLOC.saturating_sub(qbuf)
        } else {
            0
        };
        // Redis also counts the part of the shared replication buffer that the
        // replica has not taken.
        let replica_queued = self
            .replica_queued
            .borrow()
            .as_ref()
            .map_or(0, |queued| queued());
        let omem = (self.unwritten)() + replica_queued;
        let argv_mem = self.argv_mem.get();
        let multi_mem = self.multi_mem.get();
        ClientMemory {
            qbuf,
            qbuf_free,
            argv_mem,
            multi_mem,
            omem,
            replica_queued,
            // TODO(#12): `tot-mem` differs from Redis: an idle client counts a fixed 16K
            // `REPLY_BUFFER_SIZE`, about 17.4K `tot-mem` in all, where Redis shrinks its reply
            // buffer and shows about 2.3K, and a shared-object reply (a GET of a big string) counts
            // in full in `omem` where Redis leaves it out. `maxmemory-clients` eviction uses this
            // figure.
            total: qbuf
                + qbuf_free
                + argv_mem
                + multi_mem
                + REPLY_BUFFER_SIZE
                + omem
                + CLIENT_STRUCT_SIZE,
        }
    }

    /// The line `CLIENT LIST` shows, in the field order of Redis 8.12's
    /// `catClientInfoString`. Memory fields are estimates from what this server
    /// buffers, with Redis' fixed buffer sizes.
    #[must_use]
    pub fn info_line(&self) -> String {
        let flags = self.flags.get();
        let tracking = self.tracking.borrow();
        let mut shown = String::new();
        for (on, c) in [
            (flags & flag::MONITOR != 0, 'O'),
            (flags & flag::REPLICA != 0, 'S'),
            (flags & flag::MASTER != 0, 'M'),
            (flags & flag::PUBSUB != 0, 'P'),
            (flags & flag::MULTI != 0, 'x'),
            (self.blocked.get().is_some(), 'b'),
            (tracking.on, 't'),
            (tracking.on && tracking.broken_redirect, 'R'),
            (tracking.on && tracking.bcast, 'B'),
            (self.watched.get() > 0 && self.dirty.get(), 'd'),
            (flags & flag::CLOSE_AFTER_REPLY != 0, 'c'),
            (self.peer.borrow().unix, 'U'),
            (flags & flag::NO_EVICT != 0, 'e'),
            (flags & flag::NO_TOUCH != 0, 'T'),
        ] {
            if on {
                shown.push(c);
            }
        }
        if shown.is_empty() {
            shown.push('N');
        }
        let ClientMemory {
            qbuf,
            qbuf_free,
            argv_mem,
            multi_mem,
            omem,
            total: tot_mem,
            ..
        } = self.memory();
        let multi = if flags & flag::MULTI != 0 {
            i64::try_from(self.multi.get()).unwrap_or(i64::MAX)
        } else {
            -1
        };
        let events = if omem > 0 { "rw" } else { "r" };
        let redir = if tracking.on { tracking.redirect } else { -1 };
        let idle = self.idle().as_secs();
        let user = self.user_name();
        let peer = self.peer.borrow();
        let mut line = String::with_capacity(400);
        let _ = write!(
            line,
            "id={} addr={} laddr={} fd={} name={} age={} idle={idle} flags={shown} db={} \
             sub={} psub=0 ssub=0 multi={multi} watch={} qbuf={qbuf} qbuf-free={qbuf_free} \
             argv-mem={argv_mem} multi-mem={multi_mem} rbs={REPLY_BUFFER_SIZE} \
             rbp={REPLY_BUFFER_SIZE} obl=0 oll=0 omem={omem} omem-shared=0 \
             omem-unshared={omem} tot-mem={tot_mem} events={events} cmd={} user={user} \
             redir={redir} resp={} lib-name={} lib-ver={} io-thread={} tot-net-in={} \
             tot-net-out={} tot-cmds={} read-events={} avg-pipeline-len-sum={} \
             avg-pipeline-len-cnt={}",
            self.id,
            peer.addr,
            peer.laddr,
            peer.fd,
            self.name.borrow().as_deref().unwrap_or(""),
            self.age_secs(),
            self.db.get(),
            self.channels.borrow().len(),
            self.watched.get(),
            self.last_command.get().unwrap_or("NULL"),
            self.proto.get().version(),
            self.lib_name.borrow().as_deref().unwrap_or(""),
            self.lib_ver.borrow().as_deref().unwrap_or(""),
            self.io_thread,
            self.net_in.get(),
            self.net_out.get(),
            self.commands.get(),
            self.read_events.get(),
            self.pipeline_sum.get(),
            self.pipeline_count.get(),
        );
        line
    }
}

/// Redis' `PROTO_REPLY_CHUNK_BYTES`.
const REPLY_BUFFER_SIZE: usize = 16 * 1024;

/// What Redis allocates for a query buffer that holds one small request.
const QUERY_BUFFER_ALLOC: usize = 20474;

/// A rough size of the state Redis keeps for each client.
const CLIENT_STRUCT_SIZE: usize = 1024;

fn add(cell: &Cell<u64>, n: usize) {
    cell.set(
        cell.get()
            .saturating_add(u64::try_from(n).unwrap_or(u64::MAX)),
    );
}

/// Only printable ASCII without spaces, so `CLIENT LIST` can be split on them.
#[must_use]
pub fn valid_attr(value: &[u8]) -> bool {
    value.iter().all(|&b| (b'!'..=b'~').contains(&b))
}

#[must_use]
pub fn help() -> Value {
    const LINES: &[&str] = &[
        "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CACHING (YES|NO)",
        "    Enable/disable tracking of the keys for next command in OPTIN/OPTOUT modes.",
        "GETREDIR",
        "    Return the client ID we are redirecting to when tracking is enabled.",
        "GETNAME",
        "    Return the name of the current connection.",
        "ID",
        "    Return the ID of the current connection.",
        "INFO",
        "    Return information about the current client connection.",
        "KILL <ip:port>",
        "    Kill connection made from <ip:port>.",
        "KILL <option> <value> [<option> <value> [...]]",
        "    Kill connections. Options are:",
        "    * ADDR (<ip:port>|<unixsocket>:0)",
        "      Kill connections made from the specified address",
        "    * LADDR (<ip:port>|<unixsocket>:0)",
        "      Kill connections made to specified local address",
        "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
        "      Kill connections by type.",
        "    * USER <username>",
        "      Kill connections authenticated by <username>.",
        "    * SKIPME (YES|NO)",
        "      Skip killing current connection (default: yes).",
        "    * ID <client-id>",
        "      Kill connections by client id.",
        "    * MAXAGE <maxage>",
        "      Kill connections older than the specified age.",
        "LIST [options ...]",
        "    Return information about client connections. Options:",
        "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
        "      Return clients of specified type.",
        "UNPAUSE",
        "    Stop the current client pause, resuming traffic.",
        "PAUSE <timeout> [WRITE|ALL]",
        "    Suspend all, or just write, clients for <timeout> milliseconds.",
        "REPLY (ON|OFF|SKIP)",
        "    Control the replies sent to the current connection.",
        "SETNAME <name>",
        "    Assign the name <name> to the current connection.",
        "SETINFO <option> <value>",
        "    Set client meta attr. Options are:",
        "    * LIB-NAME: the client lib name.",
        "    * LIB-VER: the client lib version.",
        "UNBLOCK <clientid> [TIMEOUT|ERROR]",
        "    Unblock the specified blocked client.",
        "TRACKING (ON|OFF) [REDIRECT <id>] [BCAST] [PREFIX <prefix> [...]]",
        "         [OPTIN] [OPTOUT] [NOLOOP]",
        "    Control server assisted client side caching.",
        "TRACKINGINFO",
        "    Report tracking status for the current connection.",
        "NO-EVICT (ON|OFF)",
        "    Protect current client connection from eviction.",
        "NO-TOUCH (ON|OFF)",
        "    Will not touch LRU/LFU stats when this mode is on.",
        "HELP",
        "    Print this help.",
    ];
    Value::Array(
        LINES
            .iter()
            .map(|line| Value::String((*line).to_owned()))
            .collect(),
    )
}

#[derive(Debug, Clone, Copy)]
struct Pause {
    /// `None` if the end is too far off to represent.
    end: Option<Instant>,
    /// Every command waits, not only those that may write.
    all: bool,
}

#[derive(Default)]
pub struct Clients {
    last_id: Cell<u64>,
    /// How many IDs went to leader links, which are not accepted connections.
    link_ids: Cell<u64>,
    /// The connections counted before the last `CONFIG RESETSTAT`.
    connections_reset: Cell<u64>,
    /// Run by every client, connected or gone.
    commands: Rc<Cell<u64>>,
    by_id: RefCell<BTreeMap<u64, Rc<Client>>>,
    pause: Cell<Option<Pause>>,
    /// Writes wait for a `FAILOVER`. `CLIENT UNPAUSE` does not end this pause.
    failover: Cell<bool>,
    /// Writes wait while a `SHUTDOWN` waits for replicas. `CLIENT UNPAUSE` does
    /// not end this pause either.
    shutdown: Cell<bool>,
    /// Notified when a pause ends or holds fewer commands.
    pause_eased: Notify,
    /// The databases whose expiry a pause holds, to be restored.
    held_expiry: RefCell<Option<Rc<Databases>>>,
    timer: RefCell<Option<tokio::task::JoinHandle<()>>>,
    /// `maxmemory-clients`: bytes, a percentage of `maxmemory` as a negative
    /// number, or 0 for no limit.
    eviction_setting: Cell<i64>,
    evicted: Cell<u64>,
    /// Connections refused past `maxclients`.
    rejected: Cell<u64>,
    /// TLS connections accepted whose handshake is not done.
    handshaking: Cell<usize>,
}

/// Compares whole seconds, as Redis keeps both times in seconds.
#[must_use]
pub fn idle_past(then: SystemTime, now: SystemTime, timeout: u32) -> bool {
    let secs = |time: SystemTime| {
        time.duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_secs())
    };
    secs(now).saturating_sub(secs(then)) > u64::from(timeout)
}

/// A TLS connection whose handshake is not done. It counts against `maxclients`
/// until this drops, as Redis makes the client before the handshake.
pub struct Handshake(Rc<Clients>);

impl Drop for Handshake {
    fn drop(&mut self) {
        self.0.handshaking.set(self.0.handshaking.get() - 1);
    }
}

/// Redis' floor, so a tiny limit cannot cut off every client.
const MIN_CLIENT_EVICTION_LIMIT: u64 = 128 * 1024;

/// In bytes, or 0 for no limit, which a percentage of no `maxmemory` also is.
fn client_eviction_limit(setting: i64, maxmemory: u64) -> u64 {
    let limit = match setting {
        0 => return 0,
        percent if percent < 0 => {
            if maxmemory == 0 {
                return 0;
            }
            // Redis computes it in a `double`.
            #[allow(
                clippy::cast_precision_loss,
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss
            )]
            let bytes = (maxmemory as f64 * -(percent as f64) / 100.0) as u64;
            bytes
        }
        bytes => bytes.unsigned_abs(),
    };
    limit.max(MIN_CLIENT_EVICTION_LIMIT)
}

impl Clients {
    pub fn register(
        &self,
        peer: Peer,
        io_thread: usize,
        unwritten: Box<dyn Fn() -> usize>,
    ) -> Rc<Client> {
        let client = self.new_client(peer, io_thread, unwritten);
        self.link(&client);
        client
    }

    /// A leader link runs on the command thread and is sent no replies.
    pub fn register_master(&self, peer: Peer) -> Rc<Client> {
        let client = self.new_master(peer);
        self.link(&client);
        client
    }

    /// Not listed until [`link`](Self::link)ed. A leader turned replica makes
    /// one for the link to its new leader to take up.
    pub fn new_master(&self, peer: Peer) -> Rc<Client> {
        let client = self.new_client(peer, 0, Box::new(|| 0));
        client.set_flag(flag::MASTER, true);
        self.link_ids.set(self.link_ids.get() + 1);
        client
    }

    pub fn link(&self, client: &Rc<Client>) {
        self.by_id.borrow_mut().insert(client.id, Rc::clone(client));
    }

    fn new_client(
        &self,
        peer: Peer,
        io_thread: usize,
        unwritten: Box<dyn Fn() -> usize>,
    ) -> Rc<Client> {
        let id = self.last_id.get() + 1;
        self.last_id.set(id);
        let now = Instant::now();
        Rc::new(Client {
            id,
            peer: RefCell::new(peer),
            io_thread,
            created: Cell::new(now),
            last_interaction: Cell::new(io_threads::clock()),
            name: RefCell::default(),
            lib_name: RefCell::default(),
            lib_ver: RefCell::default(),
            flags: Cell::new(0),
            db: Cell::new(0),
            blocked: Cell::new(None),
            dirty: Rc::default(),
            channels: RefCell::default(),
            multi: Cell::new(0),
            multi_mem: Cell::new(0),
            watched: Cell::new(0),
            qbuf: Cell::new(0),
            argv_mem: Cell::new(0),
            unwritten,
            output_soft_since: Cell::new(None),
            last_command: Cell::new(None),
            tracking: RefCell::default(),
            output: RefCell::new(None),
            user: RefCell::new(None),
            proto: Cell::default(),
            net_in: Cell::new(0),
            net_out: Cell::new(0),
            commands: Cell::new(0),
            all_commands: Rc::clone(&self.commands),
            read_events: Cell::new(0),
            pipeline_sum: Cell::new(0),
            pipeline_count: Cell::new(0),
            killed: Cell::new(false),
            kill: Notify::new(),
            abort_output: RefCell::new(None),
            since_io: RefCell::new(None),
            unregister_replica: RefCell::new(None),
            replica_queued: RefCell::new(None),
            unblock: Cell::new(None),
            unblock_notify: Notify::new(),
            ready_check: RefCell::new(None),
        })
    }

    /// See `eviction_setting` for the encoding.
    #[must_use]
    pub fn maxmemory_clients(&self) -> i64 {
        self.eviction_setting.get()
    }

    pub fn set_maxmemory_clients(&self, setting: i64) {
        self.eviction_setting.set(setting);
    }

    #[must_use]
    pub fn evicted(&self) -> u64 {
        self.evicted.get()
    }

    #[must_use]
    pub fn handshake(self: &Rc<Self>) -> Handshake {
        self.handshaking.set(self.handshaking.get() + 1);
        Handshake(Rc::clone(self))
    }

    /// The connections that count against `maxclients`.
    #[must_use]
    pub fn admitted(&self) -> usize {
        self.len() + self.handshaking.get()
    }

    pub fn count_rejected(&self) {
        self.rejected.set(self.rejected.get() + 1);
    }

    #[must_use]
    pub fn rejected(&self) -> u64 {
        self.rejected.get()
    }

    /// A `timeout` of 0 closes none. A blocked client is exempt because its
    /// command has its own timeout.
    pub fn close_idle(&self, timeout: u32) {
        if timeout == 0 {
            return;
        }
        let now = SystemTime::now();
        for client in self.all() {
            let exempt = matches!(
                client.client_type(),
                ClientType::Replica | ClientType::Master
            ) || client.has(flag::MONITOR)
                || client.blocked().is_some()
                || client.has(flag::PUBSUB);
            if !exempt && !client.is_killed() && client.idle_past(now, timeout) {
                println!("Closing idle client");
                client.kill();
            }
        }
    }

    /// Kill clients, largest first, until normal and pubsub clients use less
    /// than `maxmemory-clients`. A `CLIENT NO-EVICT` client counts toward the
    /// total but is not evicted.
    pub fn evict(&self, maxmemory: u64) {
        let limit = client_eviction_limit(self.eviction_setting.get(), maxmemory);
        if limit == 0 {
            return;
        }
        let counted = |client: &Client| {
            !client.is_killed()
                && matches!(
                    client.client_type(),
                    ClientType::Normal | ClientType::PubSub
                )
        };
        let by_id = self.by_id.borrow();
        let mut total: u64 = by_id
            .values()
            .filter(|client| counted(client))
            .map(|client| client.memory().total as u64)
            .sum();
        if total < limit {
            return;
        }
        let mut evictable: Vec<_> = by_id
            .values()
            .filter(|client| counted(client) && !client.has(flag::NO_EVICT))
            .map(|client| (client.memory().total as u64, Rc::clone(client)))
            .collect();
        // Not held while they are killed.
        drop(by_id);
        // Of equal ones the oldest first.
        evictable.sort_by_key(|(memory, client)| (std::cmp::Reverse(*memory), client.id));
        for (memory, client) in evictable {
            eprintln!("Evicting client: {}", client.info_line());
            client.kill();
            self.evicted.set(self.evicted.get() + 1);
            total -= memory;
            if total < limit {
                return;
            }
        }
        eprintln!("Over client maxmemory after evicting all evictable clients");
    }

    /// Run from the cron, so a client that stays past the soft limit, or is
    /// past a limit just lowered, is closed though it gets no more replies.
    pub fn check_output_limits(&self, limit: &OutputLimit) {
        if limit.hard == 0 && limit.soft == 0 {
            // Forget the times past the soft limit, should one be set later.
            for client in self.by_id.borrow().values() {
                client.output_soft_since.set(None);
            }
            return;
        }
        let now = Instant::now();
        for client in self.all() {
            client.check_output_limit(limit, 0, || now);
        }
    }

    pub fn remove(&self, id: u64) {
        self.by_id.borrow_mut().remove(&id);
    }

    #[must_use]
    pub fn get(&self, id: u64) -> Option<Rc<Client>> {
        self.by_id.borrow().get(&id).cloned()
    }

    /// Oldest first.
    #[must_use]
    pub fn all(&self) -> Vec<Rc<Client>> {
        self.by_id.borrow().values().cloned().collect()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.by_id.borrow().len()
    }

    /// How many connections were accepted since the last `CONFIG RESETSTAT`.
    #[must_use]
    pub fn connections(&self) -> u64 {
        self.last_id.get() - self.link_ids.get() - self.connections_reset.get()
    }

    pub fn reset_stats(&self) {
        self.connections_reset
            .set(self.last_id.get() - self.link_ids.get());
        self.commands.set(0);
        self.evicted.set(0);
        self.rejected.set(0);
    }

    /// Includes those of a replica's leader link.
    #[must_use]
    pub fn commands_processed(&self) -> u64 {
        self.commands.get()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Pause until `end`, or for good if `None`. A pause already in effect
    /// keeps its later end, and `all` stays once given.
    ///
    /// Either kind also holds expiry: a leader hides expired keys rather than
    /// deleting them, since that would send a `DEL`.
    pub fn pause(self: &Rc<Self>, end: Option<Instant>, all: bool, dbs: &Rc<Databases>) {
        let now = Instant::now();
        let current = self.current_pause(now);
        let all = all || current.is_some_and(|p| p.all);
        let end = match (current, end) {
            (Some(Pause { end: None, .. }), _) | (_, None) => None,
            (Some(Pause { end: Some(old), .. }), Some(new)) => Some(old.max(new)),
            (None, Some(new)) => Some(new),
        };
        if end.is_some_and(|end| end <= now) {
            // A `CLIENT PAUSE` with timeout 0 sets nothing.
            return;
        }
        self.pause.set(Some(Pause { end, all }));
        self.hold_expiry(dbs);
        let unchanged = current.is_some_and(|p| p.end == end);
        if !unchanged {
            self.stop_timer();
            if let Some(end) = end {
                let clients = Rc::clone(self);
                let timer = tokio::task::spawn_local(async move {
                    tokio::time::sleep_until(end).await;
                    clients.current_pause(Instant::now());
                });
                *self.timer.borrow_mut() = Some(timer);
            }
        }
    }

    /// A replica's mode is already `Hide`, and must stay so after the pause.
    fn hold_expiry(&self, dbs: &Rc<Databases>) {
        if dbs.expiry_mode() == ExpiryMode::Drop {
            dbs.set_expiry_mode(ExpiryMode::Hide);
            *self.held_expiry.borrow_mut() = Some(Rc::clone(dbs));
        }
    }

    /// Hold writes and expiry for a `FAILOVER`.
    pub fn pause_for_failover(&self, dbs: &Rc<Databases>) {
        self.failover.set(true);
        self.hold_expiry(dbs);
    }

    /// A `CLIENT PAUSE` in effect stays.
    pub fn end_failover_pause(&self) {
        if self.failover.replace(false) {
            self.eased();
        }
    }

    /// Hold writes and expiry while a `SHUTDOWN` waits for replicas.
    pub fn pause_for_shutdown(&self, dbs: &Rc<Databases>) {
        self.shutdown.set(true);
        self.hold_expiry(dbs);
    }

    /// For a `SHUTDOWN` that failed or was aborted. A `CLIENT PAUSE` in effect
    /// stays.
    pub fn end_shutdown_pause(&self) {
        if self.shutdown.replace(false) {
            self.eased();
        }
    }

    fn stop_timer(&self) {
        if let Some(timer) = self.timer.borrow_mut().take() {
            timer.abort();
        }
    }

    pub fn unpause(&self) {
        self.pause.set(None);
        self.end_pause();
    }

    /// Ends a `CLIENT PAUSE` whose time has passed.
    fn current_pause(&self, now: Instant) -> Option<Pause> {
        let pause = self.pause.get()?;
        if pause.end.is_some_and(|end| end <= now) {
            self.pause.set(None);
            self.end_pause();
            return None;
        }
        Some(pause)
    }

    /// `CLIENT PAUSE`, `FAILOVER` and `SHUTDOWN` combined: the last two hold
    /// writes for as long as they run.
    fn effective_pause(&self, now: Instant) -> Option<Pause> {
        let pause = self.current_pause(now);
        if self.failover.get() || self.shutdown.get() {
            return Some(Pause {
                end: None,
                all: pause.is_some_and(|p| p.all),
            });
        }
        pause
    }

    /// Set the expiry mode for the role the server takes. A new leader starts
    /// deleting expired keys only once no pause is in effect, and a pause that
    /// ends on a replica leaves them hidden.
    pub fn set_role_expiry(&self, leader: bool, dbs: &Rc<Databases>) {
        let held = leader && self.effective_pause(Instant::now()).is_some();
        *self.held_expiry.borrow_mut() = held.then(|| Rc::clone(dbs));
        let mode = if leader && !held {
            ExpiryMode::Drop
        } else {
            ExpiryMode::Hide
        };
        dbs.set_expiry_mode(mode);
    }

    fn end_pause(&self) {
        self.stop_timer();
        self.eased();
    }

    /// Once no pause is left, a leader's expiry deletes again.
    fn eased(&self) {
        if !self.failover.get() && !self.shutdown.get() && self.pause.get().is_none() {
            if let Some(dbs) = self.held_expiry.borrow_mut().take() {
                if dbs.expiry_mode() == ExpiryMode::Hide {
                    dbs.set_expiry_mode(ExpiryMode::Drop);
                }
            }
        }
        self.pause_eased.notify_waiters();
    }

    /// Whether a command must wait for a pause.
    #[must_use]
    pub fn holds(&self, may_replicate: bool) -> bool {
        if self.pause.get().is_none() {
            // Checked before every command, so it does not read the clock.
            return may_replicate && (self.failover.get() || self.shutdown.get());
        }
        self.effective_pause(Instant::now())
            .is_some_and(|pause| pause.all || may_replicate)
    }

    /// Complete once [`holds`](Self::holds) would be false.
    pub async fn until_released(&self, may_replicate: bool) {
        loop {
            let eased = self.pause_eased.notified();
            let Some(pause) = self.effective_pause(Instant::now()) else {
                return;
            };
            if !(pause.all || may_replicate) {
                return;
            }
            match pause.end {
                Some(end) => {
                    tokio::select! {
                        () = eased => {}
                        () = tokio::time::sleep_until(end) => {}
                    }
                }
                None => eased.await,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clients() -> Rc<Clients> {
        Rc::new(Clients::default())
    }

    fn peer() -> Peer {
        Peer {
            addr: "127.0.0.1:5000".into(),
            laddr: "127.0.0.1:6379".into(),
            fd: 8,
            unix: false,
        }
    }

    #[test]
    fn ids_count_from_one_and_list_oldest_first() {
        let clients = clients();
        let a = clients.register(peer(), 0, Box::new(|| 0));
        let b = clients.register(peer(), 0, Box::new(|| 0));
        assert_eq!((a.id, b.id), (1, 2));
        clients.remove(1);
        let c = clients.register(peer(), 0, Box::new(|| 0));
        assert_eq!(c.id, 3);
        let ids: Vec<u64> = clients.all().iter().map(|c| c.id).collect();
        assert_eq!(ids, [2, 3]);
    }

    #[test]
    fn info_line_has_redis_fields_in_order() {
        let clients = clients();
        let client = clients.register(peer(), 2, Box::new(|| 0));
        client.set_name("worker");
        client.start_command(Some("client|list"), 10, 26);
        let line = client.info_line();
        let keys: Vec<&str> = line
            .split(' ')
            .map(|field| field.split_once('=').unwrap().0)
            .collect();
        assert_eq!(
            keys,
            [
                "id",
                "addr",
                "laddr",
                "fd",
                "name",
                "age",
                "idle",
                "flags",
                "db",
                "sub",
                "psub",
                "ssub",
                "multi",
                "watch",
                "qbuf",
                "qbuf-free",
                "argv-mem",
                "multi-mem",
                "rbs",
                "rbp",
                "obl",
                "oll",
                "omem",
                "omem-shared",
                "omem-unshared",
                "tot-mem",
                "events",
                "cmd",
                "user",
                "redir",
                "resp",
                "lib-name",
                "lib-ver",
                "io-thread",
                "tot-net-in",
                "tot-net-out",
                "tot-cmds",
                "read-events",
                "avg-pipeline-len-sum",
                "avg-pipeline-len-cnt",
            ]
        );
        assert!(line.starts_with(
            "id=1 addr=127.0.0.1:5000 laddr=127.0.0.1:6379 fd=8 name=worker age=0 idle=0 flags=N"
        ));
        assert!(line.contains(" qbuf=26 qbuf-free=20448 argv-mem=10 "));
        assert!(line.contains(" cmd=client|list user=default redir=-1 resp=2 "));
        assert!(line.contains(" io-thread=2 "));
    }

    #[test]
    fn flags_show_in_redis_order() {
        let clients = clients();
        let client = clients.register(peer(), 0, Box::new(|| 0));
        client.set_flag(flag::NO_TOUCH, true);
        client.set_flag(flag::NO_EVICT, true);
        client.set_multi(Some((2, 10)));
        client.set_channels(&[b"news".to_vec()]);
        client.set_blocked(Some(Blocked::Paused));
        assert!(client.info_line().contains(" flags=Pxbe"));
        assert!(client.info_line().contains(" multi=2 "));
        assert_eq!(client.client_type(), ClientType::PubSub);
    }

    /// Redis 8.12 shows `U` after `c` and before `e` and `T`.
    #[test]
    fn a_unix_socket_client_shows_as_u() {
        let clients = clients();
        let peer = Peer {
            addr: "/tmp/redis.sock:0".into(),
            laddr: "/tmp/redis.sock:0".into(),
            fd: 8,
            unix: true,
        };
        assert!(peer.is_local());
        let client = clients.register(peer, 0, Box::new(|| 0));
        assert!(client
            .info_line()
            .contains(" addr=/tmp/redis.sock:0 laddr=/tmp/redis.sock:0 fd=8 "));
        assert!(client.info_line().contains(" flags=U "));
        client.set_multi(Some((0, 0)));
        client.set_flag(flag::NO_EVICT, true);
        client.set_flag(flag::NO_TOUCH, true);
        assert!(client.info_line().contains(" flags=xUeT "));
    }

    #[test]
    fn a_monitor_shows_as_o_and_counts_as_normal() {
        let clients = clients();
        let client = clients.register(peer(), 0, Box::new(|| 0));
        client.set_flag(flag::MONITOR, true);
        client.set_multi(Some((0, 0)));
        assert!(client.info_line().contains(" flags=Ox "));
        assert_eq!(client.client_type(), ClientType::Normal);
    }

    /// Its ID is from the shared sequence, but it is not a connection received.
    /// Taken up again, only its connection changes.
    #[test]
    fn a_leader_link_is_a_master_client() {
        let clients = clients();
        clients.register(peer(), 0, Box::new(|| 0));
        let master = clients.register_master(peer());
        let next = clients.register(peer(), 0, Box::new(|| 0));
        assert_eq!((master.id, next.id), (2, 3));
        assert_eq!(clients.connections(), 2);
        assert_eq!(master.client_type(), ClientType::Master);
        let line = master.info_line();
        assert!(line.contains(" flags=M "), "{line}");
        assert!(line.contains(" user=(superuser) "), "{line}");

        master.kill();
        clients.remove(master.id);
        master.relink(Peer {
            laddr: "127.0.0.1:7000".into(),
            ..peer()
        });
        clients.link(&master);
        assert!(!master.is_killed());
        assert_eq!(clients.get(2).unwrap().peer().laddr, "127.0.0.1:7000");
        assert_eq!(clients.connections(), 2);
    }

    #[test]
    fn unblock_reaches_only_a_command_wait() {
        let clients = clients();
        let client = clients.register(peer(), 0, Box::new(|| 0));
        assert!(!client.unblock(Unblock::Timeout));
        client.set_blocked(Some(Blocked::Paused));
        assert!(!client.unblock(Unblock::Timeout));
        client.set_blocked(Some(Blocked::Command));
        assert!(client.unblock(Unblock::Error));
        assert!(!client.unblock(Unblock::Timeout));
        assert_eq!(client.unblock.get(), Some(Unblock::Error));
        assert!(!client.may_serve());
        client.set_blocked(None);
        client.set_blocked(Some(Blocked::Command));
        assert!(client.unblock.get().is_none());
    }

    #[test]
    fn unblock_leaves_a_wait_with_its_result_to_take_it() {
        let clients = clients();
        let client = clients.register(peer(), 0, Box::new(|| 0));
        let ready = Rc::new(Cell::new(false));
        client.set_blocked(Some(Blocked::Command));
        let check = Rc::clone(&ready);
        client.set_ready_check(Box::new(move || check.get()));
        ready.set(true);
        assert!(!client.unblock(Unblock::Error));
        assert_eq!(client.blocked(), Some(Blocked::Command));
        assert!(client.may_serve());
        // A woken wait that finds nothing waits on, and can be unblocked.
        ready.set(false);
        assert!(client.unblock(Unblock::Error));
        // The check ended with the earlier wait.
        client.set_blocked(None);
        client.set_blocked(Some(Blocked::Command));
        assert!(client.unblock(Unblock::Error));
    }

    #[test]
    fn attrs_are_printable_ascii_without_spaces() {
        assert!(valid_attr(b"lib-1.0"));
        assert!(valid_attr(b""));
        assert!(!valid_attr(b"a b"));
        assert!(!valid_attr(b"a\nb"));
        assert!(!valid_attr("é".as_bytes()));
    }

    #[test]
    fn client_types_parse_as_redis_names_them() {
        assert_eq!(ClientType::parse(b"SLAVE"), Some(ClientType::Replica));
        assert_eq!(ClientType::parse(b"Replica"), Some(ClientType::Replica));
        assert_eq!(ClientType::parse(b"master"), Some(ClientType::Master));
        assert_eq!(ClientType::parse(b"other"), None);
    }

    #[tokio::test(start_paused = true)]
    async fn pause_keeps_the_later_end_and_all() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let clients = clients();
                let dbs = Rc::new(Databases::new(2));
                let now = Instant::now();
                clients.pause(Some(now + Duration::from_millis(100)), true, &dbs);
                clients.pause(Some(now + Duration::from_millis(50)), false, &dbs);
                assert!(clients.holds(false));
                assert_eq!(dbs.expiry_mode(), ExpiryMode::Hide);
                tokio::time::sleep(Duration::from_millis(60)).await;
                assert!(clients.holds(false), "the later end stays");
                tokio::time::sleep(Duration::from_millis(50)).await;
                tokio::task::yield_now().await;
                assert!(!clients.holds(true));
                assert_eq!(dbs.expiry_mode(), ExpiryMode::Drop);
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_pause_keeps_one_timer() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let clients = clients();
                let dbs = Rc::new(Databases::new(2));
                let end = Instant::now() + Duration::from_millis(100);
                clients.pause(Some(end), false, &dbs);
                let first = clients.timer.borrow().as_ref().map(JoinHandle::id);
                clients.pause(Some(end), false, &dbs);
                let second = clients.timer.borrow().as_ref().map(JoinHandle::id);
                assert!(first.is_some());
                assert_eq!(first, second);
                clients.unpause();
                assert!(clients.timer.borrow().is_none());

                clients.pause(
                    Some(Instant::now() + Duration::from_millis(100)),
                    false,
                    &dbs,
                );
                tokio::time::sleep(Duration::from_millis(150)).await;
                assert_eq!(dbs.expiry_mode(), ExpiryMode::Drop);
                assert!(clients.timer.borrow().is_none());
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_pause_ends_with_the_expiry_of_the_role_taken_meanwhile() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let clients = clients();
                let dbs = Rc::new(Databases::new(2));
                clients.pause(None, false, &dbs);
                clients.set_role_expiry(false, &dbs);
                assert_eq!(dbs.expiry_mode(), ExpiryMode::Hide);
                clients.unpause();
                assert_eq!(dbs.expiry_mode(), ExpiryMode::Hide);

                clients.pause(None, false, &dbs);
                clients.set_role_expiry(true, &dbs);
                assert_eq!(dbs.expiry_mode(), ExpiryMode::Hide);
                clients.unpause();
                assert_eq!(dbs.expiry_mode(), ExpiryMode::Drop);

                clients.set_role_expiry(false, &dbs);
                assert_eq!(dbs.expiry_mode(), ExpiryMode::Hide);
                clients.set_role_expiry(true, &dbs);
                assert_eq!(dbs.expiry_mode(), ExpiryMode::Drop);
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn write_pause_holds_only_writes_until_unpaused() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let clients = clients();
                let dbs = Rc::new(Databases::new(2));
                clients.pause(None, false, &dbs);
                assert!(clients.holds(true));
                assert!(!clients.holds(false));
                let waiter = {
                    let clients = Rc::clone(&clients);
                    tokio::task::spawn_local(async move { clients.until_released(true).await })
                };
                tokio::task::yield_now().await;
                assert!(!waiter.is_finished());
                clients.unpause();
                waiter.await.unwrap();
                assert_eq!(dbs.expiry_mode(), ExpiryMode::Drop);
            })
            .await;
    }

    #[test]
    fn a_pause_that_ends_now_sets_nothing() {
        let clients = clients();
        let dbs = Rc::new(Databases::new(2));
        clients.pause(Some(Instant::now()), true, &dbs);
        assert!(!clients.holds(true));
        assert_eq!(dbs.expiry_mode(), ExpiryMode::Drop);
    }

    use std::time::Duration;

    use tokio::task::JoinHandle;
}
