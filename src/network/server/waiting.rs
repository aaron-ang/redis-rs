//! The commands that may wait: `BLPOP`, `XREAD`, `WAIT`, `WAITAOF`,
//! `SHUTDOWN`, and `DEBUG`, whose loads let other clients run.
//!
//! They take the steps in [`run`](super::run), but their handler is a future.
//! All that concerns suspension is here: state that holds only while a
//! command runs is restored each time it yields, its waits are not timed, and
//! it ends if its client goes.

use std::cell::Cell;
use std::future::{self, Future};
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::clock::Ticks;
use crate::config::Live;
use crate::data::{BlockedClient, Databases, Store};
use crate::types::{Command, RedisError};

use super::super::args;
use super::super::clients::{Blocked, Client, Unblock};
use super::super::io_threads::ClientConn;
use super::super::latency::Latency;
use super::super::pubsub::{Event, Output};
use super::super::request::Request;
use super::super::role::Role;
use super::super::tracking::Tracker;
use super::run::{self, CommandTime, ReplicaWrite, Timing};
use super::{forward, running_spec, Call, Response, Server};

impl Server {
    /// [`Server::run`] for a command that may wait, outside an `EXEC`.
    pub(super) async fn run_waiting(&mut self, command: Command, request: &Request) -> Response {
        let args = request.args();
        let begun = self.begin(Some(command), request);
        let mut timing = Timing::default();
        let mut before = Vec::new();
        let result = match self.check_form(command, request) {
            Ok(()) => {
                let spec = running_spec(command, args);
                let event = spec.is_implemented().then(|| run::latency_event(spec));
                let replica = self.replica_write(command, args);
                let latency = Rc::clone(&self.config.latency);
                let accepted = Rc::clone(&self.accepted);
                let dbs = Rc::clone(&self.config.dbs);
                let tracker = Rc::clone(&self.config.tracker);
                let id = self.client.id;
                // Pinned here because each wrapper would otherwise copy its large state.
                let process = pin!(self.process_waiting(command, request));
                let ((result, run), first) = at_command_time(
                    dbs.db(0),
                    command.may_block(),
                    (&tracker, id),
                    timed(process, replica.as_ref(), &latency, &accepted, event),
                )
                .await;
                before = first;
                timing = run;
                result.map_err(|e| args::name_arity_error(e, command, args))
            }
            Err(e) => Err(e),
        };
        self.refuse_on_wake(command, args, &result, begun.ran_before);
        self.conclude(&begun, request, result, &timing, before)
    }

    async fn process_waiting(&mut self, command: Command, request: &Request) -> Result<Response> {
        if let Some(reply) = self.admit(command, request)? {
            return Ok(reply);
        }
        let mut call = self.start_call(command, request, Ticks::now())?;
        let response = self.dispatch_waiting(&mut call).await;
        self.finish_call(&call, response)
    }

    /// Needs an arm for each command in [`Command::may_wait`].
    async fn dispatch_waiting(&mut self, call: &mut Call<'_>) -> Result<Response> {
        let args = call.args;
        match call.command {
            Command::BLPop => self.blpop(call).await,
            Command::Debug => self.handle_debug(args).await,
            Command::Shutdown => self.handle_shutdown(args).await,
            Command::Wait => Ok(self.handle_wait(args).await?.into()),
            Command::WaitAof => Ok(self.handle_waitaof(args).await?.into()),
            Command::XRead => Ok(self.handle_xread(args).await?.into()),
            _ => self.dispatch(call),
        }
    }

    /// A blocked command woken on a replica that has since turned read only is
    /// refused, so uncount it: Redis runs a woken command again from its checks.
    fn refuse_on_wake(
        &mut self,
        command: Command,
        args: &[Bytes],
        response: &Result<Response>,
        ran_before: usize,
    ) {
        if !command.may_block() {
            return;
        }
        let read_only = matches!(
            response,
            Err(e) if matches!(e.downcast_ref(), Some(RedisError::ReadOnlyReplica))
        );
        if read_only && self.ran > ran_before {
            self.ran = ran_before;
            self.dispatched = false;
            let spec = running_spec(command, args);
            if spec.is_implemented() {
                self.config.commandstats.rejected(spec.name);
            }
        }
    }

    /// Even on a leader, as it may be a replica by the time the command runs.
    fn replica_write(&self, command: Command, args: &[Bytes]) -> Option<Replica> {
        let config = &self.config;
        command.writes(args).then(|| Replica {
            role: Rc::clone(&config.role),
            live: Arc::clone(&config.live),
            dbs: Rc::clone(&config.dbs),
        })
    }
}

/// As in Redis, no command waits inside `EXEC`.
pub(super) fn without_waiting<T>(command: impl Future<Output = T>) -> T {
    match pin!(command).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(done) => done,
        Poll::Pending => unreachable!("a command waited inside EXEC"),
    }
}

/// Set the store's time and the tracker's client each time `command` is
/// polled, and restore them when it yields. A blocked command takes a new time
/// each time it wakes (`rerun`), as Redis runs it again; any other keeps the
/// time it began at. Also returns the invalidations to send before its reply.
async fn at_command_time<F: Future>(
    store: &Store,
    rerun: bool,
    (tracker, id): (&Tracker, u64),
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
        let _time = CommandTime::set(store, time);
        let _current = tracker.enter(id, &mut before);
        command.as_mut().poll(cx)
    })
    .await;
    (output, before)
}

/// What [`ReplicaWrite`] reads at each poll, as the role or
/// `replica-read-only` may change while a command waits.
struct Replica {
    role: Rc<Role>,
    live: Arc<Live>,
    dbs: Rc<Databases>,
}

/// Time `command` without its waits, and hold a [`ReplicaWrite`] whenever it
/// is polled if `replica` is given. The first run counts from `accepted`, so
/// one refused or queued, which never sets it, counts as no time. Each run that
/// ends waiting goes to the latency monitor as `event`, as in Redis.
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
        let outer = accepted.take();
        // The first run counts from `accepted`, which saves a clock read.
        let woke = timing.blocked.then(Ticks::now);
        let write = replica.and_then(|r| ReplicaWrite::begin(&r.role, &r.live, &r.dbs));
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

/// The client of a blocked `BLPOP`.
pub(super) struct Waiter {
    pub gone: Box<dyn Fn() -> bool>,
    pub client: Rc<Client>,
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

pub(super) enum Waited<T> {
    Done(T),
    /// By `CLIENT UNBLOCK`, or a change of role.
    Unblocked(Unblock),
}

impl<T> Waited<T> {
    /// `None` if `CLIENT UNBLOCK` ended the wait as if it timed out.
    ///
    /// # Errors
    /// `UNBLOCKED` or `READONLY`, by why the wait ended.
    pub fn done(self) -> Result<Option<T>> {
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

/// Run `wait` until the client closes `conn`, which sets `hung_up` and fails.
/// With `client`, it shows as blocked, and `CLIENT UNBLOCK` may end the wait.
/// With `output`, a monitor's or subscriber's, messages go out while it blocks,
/// starting with the monitor line of the command itself.
pub(super) async fn unless_closed<T>(
    conn: &mut ClientConn,
    hung_up: &mut bool,
    client: Option<&Client>,
    output: Option<&Output>,
    wait: impl Future<Output = T>,
) -> Result<Waited<T>> {
    let mut wait = pin!(wait);
    // A command that need not block completes even for a client that has closed
    // its side, as in Redis, which runs a request before it finds that out.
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
    // Read past the read-ahead limit, as Redis reads a blocked client.
    conn.set_waiting(true);
    let waited = loop {
        let sent = async {
            match output {
                Some(output) => output.next().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            // The order matters. A client that closes while blocked takes
            // nothing. Messages go before the reply. A pending `CLIENT UNBLOCK`
            // came before the result: one that comes after sets no reason (see
            // `Client::unblock`). It also beats a timeout not yet seen, as Redis
            // handles timeouts after commands.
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
    use super::*;

    async fn time_of<F: Future>(command: impl FnOnce(Rc<Cell<Option<Ticks>>>) -> F) -> Timing {
        let accepted = Rc::new(Cell::new(None));
        let command = command(Rc::clone(&accepted));
        timed(command, None, &Latency::default(), &accepted, None)
            .await
            .1
    }

    #[tokio::test]
    async fn a_command_is_timed_from_when_it_is_accepted() {
        let long = Duration::from_millis(50);
        let timing = time_of(|accepted| async move {
            std::thread::sleep(long);
            accepted.set(Some(Ticks::now()));
            std::thread::sleep(Duration::from_millis(2));
        })
        .await;
        assert!(timing.busy >= Duration::from_millis(2));
        assert!(timing.busy < long, "{:?}", timing.busy);
        assert_eq!(timing.last, timing.busy);
        assert!(!timing.blocked);
    }

    #[tokio::test]
    async fn a_command_that_waited_is_timed_again_from_when_it_wakes() {
        let wait = Duration::from_millis(100);
        let timing = time_of(|accepted| async move {
            accepted.set(Some(Ticks::now()));
            tokio::time::sleep(wait).await;
            std::thread::sleep(Duration::from_millis(5));
        })
        .await;
        assert!(timing.blocked);
        assert!(timing.last >= Duration::from_millis(5));
        assert!(timing.busy >= timing.last);
        assert!(timing.busy < wait, "{:?}", timing.busy);
    }

    #[tokio::test]
    async fn a_command_never_accepted_takes_no_time() {
        let timing = time_of(|_| async {
            std::thread::sleep(Duration::from_millis(2));
        })
        .await;
        assert_eq!(timing.busy, Duration::ZERO);
    }
}
