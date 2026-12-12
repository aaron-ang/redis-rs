//! The server's replication role, which `REPLICAOF` changes at runtime,
//! and the steps of each change, as Redis' `replicationSetMaster` and
//! `replicationUnsetMaster` take them.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use tokio::task::AbortHandle;

use crate::config::Config;

use super::clients::{Client, Clients, Peer, Unblock};
use super::failover::Failover;
use super::follower::{spawn_aof_restart, Follower};
use super::replication::ReplicaType;

/// A replica's link to its leader, as `INFO` reports it.
pub struct LeaderLink {
    /// Whether the link is synced and open: `master_link_status`.
    pub up: Cell<bool>,
    /// The [`clock`](super::io_threads::clock) time bytes last arrived
    /// over it, for `master_last_io_seconds_ago`.
    pub heard: Arc<AtomicU64>,
    /// Where the link is, for `ROLE`.
    pub state: Cell<LinkState>,
    /// The bytes read over the link's connections.
    pub read: Arc<AtomicU64>,
    /// While the synced link is open, the offset of the leader's stream
    /// less the bytes `read` had counted where it began, so that the two
    /// add up to the offset read so far.
    read_base: Cell<Option<u64>>,
    /// The client the synced link runs as, as Redis' master client, while
    /// it is open, and after, as Redis' cached master, for a link that
    /// continues the stream to take up again.
    client: RefCell<Option<Rc<Client>>>,
    clients: Rc<Clients>,
    /// The connection attempts since the link was last synced, or since
    /// `REPLICAOF`, and since `REPLICAOF` alone, as Redis'
    /// `master_current_sync_attempts` and `master_total_sync_attempts`.
    attempts: Cell<(u64, u64)>,
    /// The Unix time in seconds the synced link went up, while it is.
    up_since: Cell<Option<i64>>,
    /// The Unix time in seconds the last synced link went down, as
    /// Redis' `repl_down_since`: kept across `REPLICAOF` to another
    /// leader, none until a link has synced.
    down_since: Cell<Option<i64>>,
    /// While a snapshot comes, its length, once the leader has sent it,
    /// and the bytes of it read so far, as Redis' `repl_transfer_size`
    /// and `repl_transfer_read`.
    transfer: Cell<(Option<u64>, u64)>,
    /// The time this server has spent without a link to a leader, which
    /// outlives the link.
    disconnects: Rc<Disconnects>,
}

impl LeaderLink {
    fn new(
        clients: &Rc<Clients>,
        client: Option<Rc<Client>>,
        down_since: Option<i64>,
        disconnects: Rc<Disconnects>,
    ) -> Self {
        Self {
            up: Cell::new(false),
            heard: Arc::default(),
            state: Cell::new(LinkState::Connect),
            read: Arc::default(),
            read_base: Cell::new(None),
            client: RefCell::new(client),
            clients: Rc::clone(clients),
            attempts: Cell::new((0, 0)),
            up_since: Cell::new(None),
            down_since: Cell::new(down_since),
            transfer: Cell::new((None, 0)),
            disconnects,
        }
    }

    /// Start a connection attempt, as Redis' `connectWithMaster`.
    pub(super) fn connecting(&self) {
        let (current, total) = self.attempts.get();
        self.attempts.set((current + 1, total + 1));
        self.state.set(LinkState::Connecting);
    }

    /// Start receiving the leader's snapshot, its length not yet known.
    pub(super) fn syncing(&self) {
        self.transfer.set((None, 0));
        self.state.set(LinkState::Sync);
    }

    /// Note the length of the snapshot coming, and the bytes of it read.
    pub(super) fn transferred(&self, size: u64, read: u64) {
        self.transfer.set((Some(size), read));
    }

    /// Mark the link synced and open.
    pub(super) fn went_up(&self) {
        self.up.set(true);
        self.state.set(LinkState::Connected);
        self.down_since.set(None);
        self.up_since.set(Some(unix_secs()));
        self.disconnects.reconnected();
    }

    /// Mark the link waiting to connect again. A synced link that goes
    /// down notes when, and starts its count of attempts again, as Redis'
    /// `replicationHandleMasterDisconnection`.
    pub(super) fn went_down(&self) {
        // As Redis' `replicationAbortSyncTransfer` notes a snapshot cut
        // short, and `replicationHandleMasterDisconnection` a synced link.
        if self.up.get() || self.state.get() == LinkState::Sync {
            self.disconnects.disconnected();
        }
        if self.up.replace(false) {
            self.down_since.set(Some(unix_secs()));
            self.attempts.set((0, self.attempts.get().1));
        }
        self.up_since.set(None);
        self.state.set(LinkState::Connect);
    }

    /// The connection attempts since the link last synced, and in all.
    #[must_use]
    pub fn attempts(&self) -> (u64, u64) {
        self.attempts.get()
    }

    /// How many seconds ago the synced link went up, while it is.
    #[must_use]
    pub fn up_for(&self) -> Option<i64> {
        self.up_since.get().map(|since| unix_secs() - since)
    }

    /// How many seconds ago the last synced link went down, if one has.
    #[must_use]
    pub fn down_for(&self) -> Option<i64> {
        self.down_since.get().map(|since| unix_secs() - since)
    }

    /// The seconds of each disconnection from a leader since ended, as
    /// Redis' `repl_total_disconnect_time`.
    #[must_use]
    pub fn disconnected_before(&self) -> i64 {
        self.disconnects.total.get()
    }

    /// The length of the snapshot coming, once known, and the bytes of
    /// it read.
    #[must_use]
    pub fn transfer(&self) -> (Option<u64>, u64) {
        self.transfer.get()
    }

    /// List the client the synced link runs as, over the connection at
    /// `peer`, from offset `offset` of the stream, which `read` reached at
    /// `read`. A link that continues the stream takes up the client the
    /// last one ran as, as Redis takes up its cached master; one after a
    /// full resync is a new client, as Redis discards its cached master.
    pub(super) fn open_client(&self, peer: Peer, continued: bool, offset: u64) -> Rc<Client> {
        let cached = self.client.borrow_mut().take().filter(|_| continued);
        let client = match cached {
            Some(client) => {
                client.relink(peer);
                self.clients.link(&client);
                client
            }
            None => self.clients.register_master(peer),
        };
        *self.client.borrow_mut() = Some(Rc::clone(&client));
        let read = self.read.load(Ordering::Relaxed);
        self.read_base.set(Some(offset.wrapping_sub(read)));
        client
    }

    /// Unlist the link's client, as the link closes, keeping it for the
    /// next link to take up, as Redis' `replicationCacheMaster`, which
    /// drops its query buffer and transaction.
    pub(super) fn close_client(&self) {
        self.read_base.set(None);
        if let Some(client) = &*self.client.borrow() {
            self.clients.remove(client.id);
            client.end_batch();
            client.set_multi(None);
            client.set_blocked(None);
        }
    }

    /// The offset of the leader's stream read so far, while the synced
    /// link is open, as Redis' master client's `read_reploff`.
    #[must_use]
    pub fn read_offset(&self) -> Option<u64> {
        let base = self.read_base.get()?;
        Some(base.wrapping_add(self.read.load(Ordering::Relaxed)))
    }
}

/// The Unix time in seconds, as Redis' `server.unixtime`.
fn unix_secs() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// Where a replica's link to its leader is, as Redis' `repl_state` shows
/// in `ROLE`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LinkState {
    /// Waiting to connect.
    #[default]
    Connect,
    Connecting,
    /// Connected, in the handshake before `PSYNC`.
    Handshake,
    /// Receiving the leader's snapshot.
    Sync,
    Connected,
}

impl LinkState {
    /// The state as `ROLE` names it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            LinkState::Connect => "connect",
            LinkState::Connecting => "connecting",
            LinkState::Handshake => "handshake",
            LinkState::Sync => "sync",
            LinkState::Connected => "connected",
        }
    }
}

/// The leader a replica follows, and the task that follows it.
struct Following {
    host: String,
    port: u16,
    link: Rc<LeaderLink>,
    task: AbortHandle,
}

/// The time a server has spent without a link to a leader, as Redis'
/// `repl_disconnect_start_time` and `repl_total_disconnect_time`. Neither
/// is reset: a disconnection runs from when a synced link, or a snapshot
/// coming, was cut, until the next link is synced, though the server led
/// meanwhile, as in Redis.
#[derive(Default)]
struct Disconnects {
    /// The Unix time in seconds the current disconnection began.
    since: Cell<Option<i64>>,
    /// The seconds of the disconnections since ended.
    total: Cell<i64>,
}

impl Disconnects {
    /// Note that a disconnection began now, unless one is under way.
    fn disconnected(&self) {
        if self.since.get().is_none() {
            self.since.set(Some(unix_secs()));
        }
    }

    /// End the disconnection under way, if any, adding its seconds to the
    /// total.
    fn reconnected(&self) {
        if let Some(since) = self.since.take() {
            self.total.set(self.total.get() + unix_secs() - since);
        }
    }
}

/// The server's replication role, shared by every connection: a leader,
/// or a replica of the leader it follows.
#[derive(Default)]
pub struct Role {
    following: RefCell<Option<Following>>,
    /// The replication ID under which a sync with the leader may continue
    /// from the offset this server has reached, as Redis' cached master:
    /// the ID its last leader gave it, once the dataset and the AOF follow
    /// that stream, or its own, for a leader just made a replica.
    psync_replid: RefCell<Option<String>>,
    /// Whether the AOF still holds a dataset that a full resync replaced:
    /// from the load of a leader's snapshot until the AOF restarts from it.
    aof_stale: Cell<bool>,
    /// A `FAILOVER` under way.
    pub failover: Failover,
    /// The time spent without a link to a leader, which each link adds to.
    disconnects: Rc<Disconnects>,
}

impl Role {
    #[must_use]
    pub fn kind(&self) -> ReplicaType {
        if self.following.borrow().is_some() {
            ReplicaType::Follower
        } else {
            ReplicaType::Leader
        }
    }

    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.following.borrow().is_none()
    }

    /// On a replica, its leader's host and port.
    #[must_use]
    pub fn leader(&self) -> Option<(String, u16)> {
        let following = self.following.borrow();
        following.as_ref().map(|f| (f.host.clone(), f.port))
    }

    /// On a replica, its link to its leader.
    #[must_use]
    pub fn link(&self) -> Option<Rc<LeaderLink>> {
        let following = self.following.borrow();
        following.as_ref().map(|f| Rc::clone(&f.link))
    }

    /// Whether this is a replica without a synced link to its leader.
    #[must_use]
    pub fn link_down(&self) -> bool {
        self.link().is_some_and(|link| !link.up.get())
    }

    pub(super) fn psync_replid(&self) -> Option<String> {
        self.psync_replid.borrow().clone()
    }

    pub(super) fn set_psync_replid(&self, replid: Option<String>) {
        *self.psync_replid.borrow_mut() = replid;
    }

    /// Whether the AOF still holds a dataset that a full resync replaced,
    /// as Redis' `AOF_WAIT_REWRITE`.
    pub(super) fn aof_stale(&self) -> bool {
        self.aof_stale.get()
    }

    pub(super) fn set_aof_stale(&self, stale: bool) {
        self.aof_stale.set(stale);
    }

    /// Stop following the leader, if this is a replica, and return whether
    /// it was. The follower task is cancelled, so it applies nothing more,
    /// and its link is down from now on.
    pub(super) fn stop_following(&self) -> bool {
        let Some(following) = self.following.borrow_mut().take() else {
            return false;
        };
        following.task.abort();
        following.link.went_down();
        // Gone at once, as Redis frees its master client, though the
        // follower task is dropped only once it runs again.
        following.link.close_client();
        true
    }
}

/// Follow the leader in `config.replicaof`, if any, as the server does
/// from startup. It syncs from scratch, as a Redis replica does without
/// the replication ID a snapshot file may record.
///
/// # Errors
/// Returns an error if `replicaof` is not `<host> <port>`.
pub fn start_following(config: &Config) -> Result<()> {
    if let Some(replicaof) = config.replicaof.as_deref() {
        let (host, port) = parse_replicaof(replicaof)?;
        follow(config, host, port, None, None);
    }
    Ok(())
}

/// `REPLICAOF host port`: follow that leader, as Redis'
/// `replicationSetMaster`. Return `false`, changing nothing, if this
/// already follows it.
///
/// The data stays until the leader's snapshot replaces it, and this
/// server's replicas stay, to continue once it syncs, unless the leader's
/// stream turns out to be one they cannot continue. Clients blocked in a
/// command are unblocked with an error, as the keys they wait on are now
/// the leader's to change.
pub fn replicaof(config: &Config, host: &str, port: u16) -> bool {
    let role = &config.role;
    if role
        .leader()
        .is_some_and(|(h, p)| h.eq_ignore_ascii_case(host) && p == port)
    {
        return false;
    }
    let old_link = role.link();
    if !role.stop_following() {
        // As Redis' `replicationCacheMasterUsingMyself`: a new leader that
        // was this server's replica may continue its stream. Not while the
        // AOF still holds a dataset a full resync replaced: only another
        // full resync restarts it once this is a replica.
        let replid = (!role.aof_stale.get()).then(|| config.replication.replid());
        role.set_psync_replid(replid);
    }
    // As Redis keeps its cached master as it moves to another leader, or
    // makes one for a leader that may continue its own stream, for the
    // link to the new one to take up if it continues the stream.
    let cached = match &old_link {
        Some(link) => link.client.borrow_mut().take(),
        None => role
            .psync_replid()
            .map(|_| config.clients.new_master(Peer::default())),
    };
    // As Redis keeps `repl_down_since` from one leader to the next.
    let down_since = old_link.and_then(|link| link.down_since.get());
    for client in config.clients.all() {
        client.unblock(Unblock::RoleChange);
    }
    // A `BLPOP` served before this has taken its element, as Redis replied
    // at once. If its client is gone before it runs, the element stays
    // popped: the replicas and the AOF have the pop, and the new leader
    // never had the element.
    for store in config.dbs.iter() {
        store.end_returns();
    }
    follow(config, host.to_owned(), port, cached, down_since);
    true
}

/// Follow the replica a `FAILOVER` hands over to, as Redis'
/// `replicationSetMaster` does for it.
pub(super) fn follow_for_failover(config: &Config, host: &str, port: u16) {
    // A leader follows no one, so it always starts following.
    replicaof(config, host, port);
}

/// `REPLICAOF NO ONE`: stop following the leader and take writes, as
/// Redis' `replicationUnsetMaster`. The data stays. The stream so far stays
/// valid under the leader's ID, so the leader's other replicas may continue
/// from this server, and its own replicas reconnect to learn its new ID.
/// Does nothing on a leader.
pub fn replicaof_no_one(config: &Config) {
    let role = &config.role;
    if !role.stop_following() {
        return;
    }
    role.set_psync_replid(None);
    config.replication.become_leader();
    config.clients.set_role_expiry(true, &config.dbs);
    restart_stale_aof(config);
}

/// On a leader whose AOF still holds a dataset that a full resync
/// replaced, its AOF restart having failed, or the follower stopped before
/// it began: start the AOF again from the dataset, as Redis retries
/// `restartAOFAfterSYNC` from its cron. A replica's follower restarts its
/// own, after its next full resync. Checked once a second, and on
/// promotion. A restart still in progress is left to finish. None starts
/// once a `SHUTDOWN` succeeded, though stopping the follower then makes
/// the server look like a leader: the files are left as the shutdown
/// found them.
pub(super) fn restart_stale_aof(config: &Config) {
    let role = &config.role;
    let Some(aof) = config.aof.writer() else {
        return;
    };
    // A rewrite running ends first: its worker would replace the
    // restart's manifest.
    if config.shutdown.exiting()
        || !role.is_leader()
        || !role.aof_stale.get()
        || aof.restarting()
        || aof.rewriting()
    {
        return;
    }
    let snapshot = config.dbs.snapshot();
    if let Err(e) = spawn_aof_restart(aof, snapshot, Rc::clone(role)) {
        eprintln!("{e:?}; retrying");
    }
}

/// Start the follower task for the leader at `host` and `port`, whose
/// link may take up `cached`, the client the last leader's ran as, and
/// went down at the Unix time `down_since`, if it did.
fn follow(
    config: &Config,
    host: String,
    port: u16,
    cached: Option<Rc<Client>>,
    down_since: Option<i64>,
) {
    config.replication.become_replica();
    // Expired keys stay until the leader's `DEL`, as in Redis. Set before
    // any client runs again, rather than once the task starts.
    config.clients.set_role_expiry(false, &config.dbs);
    let disconnects = Rc::clone(&config.role.disconnects);
    let link = Rc::new(LeaderLink::new(
        &config.clients,
        cached,
        down_since,
        disconnects,
    ));
    let follower = Follower::new(config, (host.clone(), port), Rc::clone(&link));
    let task = tokio::task::spawn_local(follower.run()).abort_handle();
    *config.role.following.borrow_mut() = Some(Following {
        host,
        port,
        link,
        task,
    });
}

/// Parse `replicaof`: `<host> <port>`. An IPv6 host may be bracketed.
fn parse_replicaof(replicaof: &str) -> Result<(String, u16)> {
    let mut parts = replicaof.split_whitespace();
    match (parts.next(), parts.next()) {
        (Some(host), Some(port)) => {
            let port = port.parse().context("Invalid replicaof port")?;
            let host = host
                .strip_prefix('[')
                .and_then(|h| h.strip_suffix(']'))
                .unwrap_or(host);
            Ok((host.to_owned(), port))
        }
        _ => bail!("Invalid replicaof format"),
    }
}

#[cfg(test)]
mod tests {
    use super::parse_replicaof;

    #[test]
    fn replicaof_takes_a_host_and_a_port() {
        for (replicaof, host) in [
            ("localhost 6379", "localhost"),
            ("127.0.0.1 6379", "127.0.0.1"),
            ("::1 6379", "::1"),
            ("[::1] 6379", "::1"),
        ] {
            let parsed = parse_replicaof(replicaof).unwrap();
            assert_eq!(parsed, (host.to_owned(), 6379), "{replicaof}");
        }
        assert!(parse_replicaof("localhost").is_err());
        assert!(parse_replicaof("localhost port").is_err());
    }
}
