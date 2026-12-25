//! `FAILOVER`: a leader hands its role to one of its replicas, as Redis'
//! coordinated failover does. Writes wait while the replicas catch up
//! (`waiting-for-sync`). Once one has the whole stream, the leader follows
//! it and asks it with `PSYNC ... FAILOVER` to take over
//! (`failover-in-progress`). Writes resume once it replies.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use anyhow::{bail, Result};
use bytes::Bytes;
use strum::Display;
use tokio::task::AbortHandle;
use tokio::time::{self, Instant, MissedTickBehavior};

use crate::config::Config;
use crate::types::RedisError;

use super::args;
use super::role;

/// How often a failover checks its replicas and its timeout, besides each
/// acknowledgement, as Redis runs its replication cron while one is on.
const CHECK_PERIOD: Duration = Duration::from_millis(100);

/// `master_failover_state`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Display)]
pub enum FailoverState {
    #[default]
    #[strum(serialize = "no-failover")]
    None,
    #[strum(serialize = "waiting-for-sync")]
    WaitForSync,
    #[strum(serialize = "failover-in-progress")]
    InProgress,
}

/// The failover under way, if any.
#[derive(Default)]
pub struct Failover {
    state: Cell<FailoverState>,
    /// The replica it hands over to: the one asked for, or the first to
    /// catch up.
    target: RefCell<Option<(String, u16)>>,
    /// When it gives up waiting for the replica, if it has a timeout.
    end: Cell<Option<Instant>>,
    /// Hand over at the timeout even to a replica that did not catch up.
    force: Cell<bool>,
    /// The task that waits for a replica to catch up.
    task: RefCell<Option<AbortHandle>>,
}

impl Failover {
    #[must_use]
    pub fn state(&self) -> FailoverState {
        self.state.get()
    }

    /// Whether a failover is under way, in either state.
    #[must_use]
    pub fn active(&self) -> bool {
        self.state.get() != FailoverState::None
    }

    /// Whether this server, made a replica of the failover's target, is to
    /// ask it to take over.
    #[must_use]
    pub fn in_progress(&self) -> bool {
        self.state.get() == FailoverState::InProgress
    }

    /// Stop the task that waits for a replica to catch up, so it hands
    /// over to none, as the process exit stops it in Redis.
    pub(super) fn stop_watching(&self) {
        if let Some(task) = self.task.borrow_mut().take() {
            task.abort();
        }
    }
}

/// A `FAILOVER` request, as Redis' `failoverCommand` parses it.
struct Request {
    target: Option<(String, i64)>,
    timeout_ms: i64,
    force: bool,
}

fn parse(args: &[Bytes]) -> Result<Request> {
    let mut request = Request {
        target: None,
        timeout_ms: 0,
        force: false,
    };
    let mut j = 0;
    while j < args.len() {
        let arg = &args[j];
        if arg.eq_ignore_ascii_case(b"timeout") && j + 1 < args.len() && request.timeout_ms == 0 {
            request.timeout_ms = args::integer_arg(&args[j + 1])?;
            if request.timeout_ms <= 0 {
                bail!("ERR FAILOVER timeout must be greater than 0");
            }
            j += 2;
        } else if arg.eq_ignore_ascii_case(b"to") && j + 2 < args.len() && request.target.is_none()
        {
            let port = args::integer_arg(&args[j + 2])?;
            request.target = Some((String::from_utf8_lossy(&args[j + 1]).into_owned(), port));
            j += 3;
        } else if arg.eq_ignore_ascii_case(b"force") && !request.force {
            request.force = true;
            j += 1;
        } else {
            bail!(RedisError::SyntaxError);
        }
    }
    Ok(request)
}

/// `FAILOVER [TO host port [FORCE]] [ABORT] [TIMEOUT ms]`, replying `OK`
/// once the failover starts, as Redis does, before it ends.
///
/// # Errors
/// The errors Redis' `failoverCommand` replies, in its order.
pub fn failover_command(config: &Config, args: &[Bytes]) -> Result<()> {
    let failover = &config.role.failover;
    if args.len() == 1 && args[0].eq_ignore_ascii_case(b"abort") {
        if !failover.active() {
            bail!("ERR No failover in progress.");
        }
        abort(config, "Failover manually aborted");
        return Ok(());
    }
    let request = parse(args)?;
    if failover.active() {
        bail!("ERR FAILOVER already in progress.");
    }
    if !config.role.is_leader() {
        bail!("ERR FAILOVER is not valid when server is a replica.");
    }
    let hub = &config.replication;
    if hub.num_replicas() == 0 {
        bail!("ERR FAILOVER requires connected replicas.");
    }
    if request.force && (request.timeout_ms == 0 || request.target.is_none()) {
        bail!("ERR FAILOVER with force option requires both a timeout and target HOST and IP.");
    }
    let target = if let Some((host, port)) = request.target {
        match hub.replica_online(&host, port) {
            None => bail!("ERR FAILOVER target HOST and PORT is not a replica."),
            Some(false) => bail!("ERR FAILOVER target replica is not online."),
            Some(true) => {}
        }
        println!("FAILOVER requested to {host}:{port}.");
        // A replica's port fits, as it matched one.
        Some((host, u16::try_from(port).unwrap_or_default()))
    } else {
        println!("FAILOVER requested to any replica.");
        None
    };
    *failover.target.borrow_mut() = target;
    let timeout = u64::try_from(request.timeout_ms).unwrap_or_default();
    failover
        .end
        .set((timeout > 0).then(|| Instant::now() + Duration::from_millis(timeout)));
    failover.force.set(request.force);
    failover.state.set(FailoverState::WaitForSync);
    config.clients.pause_for_failover(&config.dbs);
    // As Redis, which sends no `PING` while a failover with a timeout
    // pauses writes.
    hub.hold_pings(timeout > 0);
    let watching = config.clone();
    let task = tokio::task::spawn_local(async move { watch(&watching).await });
    *failover.task.borrow_mut() = Some(task.abort_handle());
    Ok(())
}

/// Check the failover at each acknowledgement, and as often as Redis'
/// replication cron does while one is on, until it hands over or stops.
async fn watch(config: &Config) {
    let hub = Rc::clone(&config.replication);
    let mut ticks = time::interval(CHECK_PERIOD);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    while !update(config) {
        tokio::select! {
            () = hub.ack_received() => {}
            _ = ticks.tick() => {}
        }
    }
}

/// Redis' `updateFailoverStatus`: give up at the timeout, or force the
/// handover then, or hand over to a replica that has the whole stream,
/// either once every list change has been propagated. Return whether the
/// wait is over.
fn update(config: &Config) -> bool {
    let failover = &config.role.failover;
    if failover.state() != FailoverState::WaitForSync {
        return true;
    }
    // An element a `BLPOP` client that hung up put back, or an expired
    // key's `DEL`, may not be propagated yet: unlike `REPLICAOF`, the
    // hand-over runs in no client to send it, and once this server is a
    // replica its data would differ from the new leader's. So it hands
    // over only once some client has sent them, as the one that hung up
    // does as it settles. Elements popped for clients that have not taken
    // them yet stay popped once it hands over (see `role::replicaof`).
    let settled = config.dbs.list_effects_taken();
    if failover.end.get().is_some_and(|end| end <= Instant::now()) {
        if !failover.force.get() {
            abort(config, "Replica never caught up before timeout");
        } else if settled {
            let (host, port) = failover.target.borrow().clone().unwrap_or_default();
            println!("FAILOVER to {host}:{port} time out exceeded, failing over.");
            hand_over(config, &host, port);
        } else {
            return false;
        }
        return true;
    }
    if !settled {
        return false;
    }
    let target = failover.target.borrow().clone();
    let target = target.as_ref().map(|(host, port)| (host.as_str(), *port));
    let Some((host, port)) = config.replication.caught_up(target) else {
        return false;
    };
    println!("Failover target {host}:{port} is synced, failing over.");
    *failover.target.borrow_mut() = Some((host.clone(), port));
    hand_over(config, &host, port);
    true
}

/// Follow the target, whose `PSYNC` reply ends the failover (see
/// [`psync_replied`]).
fn hand_over(config: &Config, host: &str, port: u16) {
    config.role.failover.state.set(FailoverState::InProgress);
    role::follow_for_failover(config, host, port);
}

/// The target replied to `PSYNC ... FAILOVER`, taking over if `accepted`;
/// otherwise this server is the leader again.
pub(super) fn psync_replied(config: &Config, accepted: bool, refusal: &str) {
    if !config.role.failover.in_progress() {
        return;
    }
    if accepted {
        clear(config);
    } else {
        abort(config, refusal);
    }
}

/// Redis' `abortFailover`: stop the failover, the server a leader again
/// if it was following the target.
fn abort(config: &Config, reason: &str) {
    let failover = &config.role.failover;
    if !failover.active() {
        return;
    }
    let target = failover.target.borrow().clone();
    match target {
        Some((host, port)) => println!("FAILOVER to {host}:{port} aborted: {reason}"),
        None => println!("FAILOVER to any replica aborted: {reason}"),
    }
    if failover.in_progress() {
        role::replicaof_no_one(config);
    }
    clear(config);
}

/// Redis' `clearFailoverState`, which ends the pause of writes.
fn clear(config: &Config) {
    let failover = &config.role.failover;
    if let Some(task) = failover.task.borrow_mut().take() {
        task.abort();
    }
    *failover.target.borrow_mut() = None;
    failover.end.set(None);
    failover.force.set(false);
    failover.state.set(FailoverState::None);
    config.replication.hold_pings(false);
    config.clients.end_failover_pause();
}
