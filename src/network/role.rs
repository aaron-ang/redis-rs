//! The server's replication role, which `REPLICAOF` changes at runtime,
//! and the steps of each change, as Redis' `replicationSetMaster` and
//! `replicationUnsetMaster` take them.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use tokio::task::AbortHandle;

use crate::config::Config;

use super::clients::Unblock;
use super::failover::Failover;
use super::follower::{spawn_aof_restart, Follower};
use super::replication::ReplicaType;

/// A replica's link to its leader, as `INFO` reports it.
#[derive(Default)]
pub struct LeaderLink {
    /// Whether the link is synced and open: `master_link_status`.
    pub up: Cell<bool>,
    /// The [`clock`](super::io_threads::clock) time bytes last arrived
    /// over it, for `master_last_io_seconds_ago`.
    pub heard: Arc<AtomicU64>,
    /// Where the link is, for `ROLE`.
    pub state: Cell<LinkState>,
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
        following.link.up.set(false);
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
        follow(config, host, port);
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
    if !role.stop_following() {
        // As Redis' `replicationCacheMasterUsingMyself`: a new leader that
        // was this server's replica may continue its stream. Not while the
        // AOF still holds a dataset a full resync replaced: only another
        // full resync restarts it once this is a replica.
        let replid = (!role.aof_stale.get()).then(|| config.replication.replid());
        role.set_psync_replid(replid);
    }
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
    follow(config, host.to_owned(), port);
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
    let Some(aof) = &config.aof else {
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
    if let Err(e) = spawn_aof_restart(Rc::clone(aof), snapshot, Rc::clone(role)) {
        eprintln!("{e:?}; retrying");
    }
}

/// Start the follower task for the leader at `host` and `port`.
fn follow(config: &Config, host: String, port: u16) {
    config.replication.become_replica();
    // Expired keys stay until the leader's `DEL`, as in Redis. Set before
    // any client runs again, rather than once the task starts.
    config.clients.set_role_expiry(false, &config.dbs);
    let link = Rc::new(LeaderLink::default());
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
