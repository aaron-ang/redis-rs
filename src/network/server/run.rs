//! The steps every command takes:
//!
//! 1. [`Server::admit`] may refuse it, or queue it in a transaction.
//! 2. [`Server::start_call`] counts it as run.
//! 3. [`Server::dispatch`] runs its handler.
//! 4. [`Server::finish_call`] propagates its changes to replicas and the AOF.
//! 5. [`Server::conclude`] records it and serves the clients it unblocked.
//!
//! Nothing here waits. The few commands that may wait take the same steps in
//! [`waiting`](super::waiting), and [`batch`](super::batch) makes the first
//! step once for a run of data commands.

use std::borrow::Cow;
use std::num::NonZeroU64;
use std::ptr;
use std::rc::Rc;
use std::time::Duration;

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::clock::Ticks;
use crate::commands::{CommandSpec, Family};
use crate::config::Live;
use crate::data::{Databases, ExpiryMode, Store};
use crate::types::{Command, RedisError};

use super::super::args;
use super::super::command;
use super::super::maxmemory::{self, Evicted};
use super::super::request::Request;
use super::super::resp::{Proto, Value};
use super::super::role::Role;
use super::super::slowlog::Logged;
use super::hotkeys::Measure;
use super::{full_name, monitor, running_spec, Call, ClientMode, Response, Server};

/// Noted as a command begins, for [`Server::conclude`].
pub(super) struct Begun {
    /// `None` for an unknown command.
    known: Option<Command>,
    /// [`Server::ran`] before it, to tell whether it ran.
    pub ran_before: usize,
    measure: Option<Measure>,
    /// Whether its reply must not wait for what is propagated after it.
    pubsub: bool,
}

impl Server {
    /// Run a command that does not wait, or any command inside `EXEC`, where
    /// none waits. With `admitted`, its start time, the caller has already made
    /// the checks.
    pub(super) fn run(
        &mut self,
        command: Result<Command>,
        request: &Request,
        admitted: Option<Ticks>,
    ) -> Response {
        let begun = self.begin(command.as_ref().ok().copied(), request);
        let mut timing = Timing::default();
        // Invalidations for this client that go before its reply.
        let mut before = Vec::new();
        let checked = command
            .map_err(|e| self.reject(None, e))
            .and_then(|command| {
                if admitted.is_none() {
                    self.check_form(command, request)?;
                }
                Ok(command)
            });
        let result = checked.and_then(|command| {
            let result = self.run_at_one_time(command, request, admitted, &mut timing, &mut before);
            result.map_err(|e| args::name_arity_error(e, command, request.args()))
        });
        self.conclude(&begun, request, result, &timing, before)
    }

    /// Run `command` at one fixed time, like Redis' `commandTimeSnapshot`.
    fn run_at_one_time(
        &mut self,
        command: Command,
        request: &Request,
        admitted: Option<Ticks>,
        timing: &mut Timing,
        before: &mut Vec<u8>,
    ) -> Result<Response> {
        let dbs = Rc::clone(&self.config.dbs);
        let tracker = Rc::clone(&self.config.tracker);
        // A transaction's time and client hold for the commands in it.
        let _turn = (!self.in_exec).then(|| {
            let now = admitted.unwrap_or_else(Ticks::now);
            // Every database shares the time, so setting it on any one is enough.
            let time = CommandTime::set(dbs.db(0), Store::clock_ms_at(now));
            (time, tracker.enter(self.client.id, before))
        });
        // Set aside an enclosing `EXEC`'s mark.
        let outer = self.accepted.take();
        let write = (!self.config.role.is_leader() && command.writes(request.args()))
            .then(|| ReplicaWrite::begin(&self.config.role, &self.config.live, &dbs))
            .flatten();
        let result = match admitted {
            Some(began) => self.call(command, request, began),
            None => self.process(command, request),
        };
        drop(write);
        self.ended = Ticks::now();
        // Without the mark, it was refused or queued, which nothing measures.
        let accepted = self.accepted.replace(outer);
        timing.busy = accepted.map_or(Duration::ZERO, |accepted| self.ended.since(accepted));
        timing.last = timing.busy;
        result
    }

    fn process(&mut self, command: Command, request: &Request) -> Result<Response> {
        match self.admit(command, request)? {
            Some(reply) => Ok(reply),
            None => self.call(command, request, Ticks::now()),
        }
    }

    fn call(&mut self, command: Command, request: &Request, began: Ticks) -> Result<Response> {
        let mut call = self.start_call(command, request, began)?;
        // Even if it failed, the expired keys it dropped must reach replicas.
        let response = self.dispatch(&mut call);
        self.finish_call(&call, response)
    }

    pub(super) fn begin(&mut self, known: Option<Command>, request: &Request) -> Begun {
        // As Redis' `call()` starts counting errors anew.
        self.late_error.set(false);
        Begun {
            known,
            ran_before: self.ran,
            measure: self.begin_hotkeys(known, request),
            // A RESP3 subscriber may run any command, so its writes append.
            // `RESET` appends nothing, and its reply carries the messages.
            pubsub: (self.subscriber.is_some() && self.client.proto() == Proto::Resp2)
                || matches!(
                    known,
                    Some(Command::Subscribe | Command::Unsubscribe | Command::Reset)
                ),
        }
    }

    pub(super) fn check_form(&mut self, command: Command, request: &Request) -> Result<()> {
        let args = request.args();
        args::check_arity(command, args)
            .and_then(|()| self.check_protected(command, args))
            .map_err(|e| self.refuse(command, request, e))
    }

    /// The checks of Redis' `processCommand`. Returns a reply if a transaction
    /// dealt with the command, or `None` if it is to run.
    ///
    /// A new check that may concern a data command belongs in
    /// [`Server::is_open`] too.
    ///
    /// # Errors
    /// Returns why the command is refused, or how it failed in the
    /// transaction.
    pub(super) fn admit(
        &mut self,
        command: Command,
        request: &Request,
    ) -> Result<Option<Response>> {
        let args = request.args();

        if !self.authenticated
            && self.config.acl.auth_required()
            && !command.spec().has_flag("no_auth")
        {
            let error = anyhow::anyhow!("NOAUTH Authentication required.");
            return Err(self.refuse(command, request, error));
        }

        if matches!(self.mode, ClientMode::Transaction { .. })
            && command.spec().has_flag("no_multi")
        {
            let error = anyhow::anyhow!("ERR Command not allowed inside a transaction");
            return Err(self.refuse(command, request, error));
        }

        // Checked again inside `EXEC`: rules may have changed since it was queued.
        if let Some(error) = self.acl_refusal(command, request) {
            return Err(self.refuse(command, request, error));
        }

        // Any command evicts, but only one that may grow the dataset is refused.
        // `EXEC` was checked for the commands in it.
        if !self.in_exec
            && self.config.maxmemory.limit() != 0
            && !self.config.loading.active()
            && maxmemory::perform_evictions(&self.config) == Evicted::Fail
            && self.denies_oom(command, args)
        {
            let error = anyhow::anyhow!("OOM command not allowed when used memory > 'maxmemory'.");
            return Err(self.refuse(command, request, error));
        }

        // Before the check on the client's mode, as in Redis.
        if let Err(error) = self.writable(command, args) {
            return Err(self.refuse(command, request, error));
        }

        // Not inside `EXEC`: a command after a `SUBSCRIBE` in it still runs.
        if !self.in_exec && self.refused_when_subscribed(command) {
            let name = full_name(Some(command), args).unwrap_or(command.spec().name);
            let error = RedisError::CommandWithoutSubscribe(name).into();
            return Err(self.refuse(command, request, error));
        }

        if self.refused_to_monitor(command, args) {
            let error = anyhow::anyhow!("ERR Replica can't interact with the keyspace");
            return Err(self.refuse(command, request, error));
        }

        // `EXEC` was checked for the commands in it.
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
            let response = self.process_transaction(command, request);
            if runs {
                self.feed_monitors(command, request);
            }
            return response.map(Some);
        }
        Ok(None)
    }

    /// # Errors
    /// With `appendfsync always`, fails a read while the AOF is failing.
    pub(super) fn start_call<'a>(
        &mut self,
        command: Command,
        request: &'a Request,
        began: Ticks,
    ) -> Result<Call<'a>> {
        // Counted before the read refusal below, which Redis does not have.
        self.accept(began);
        let args = request.args();
        // The subcommand's: `OBJECT ENCODING` is a read, `OBJECT HELP` is not.
        let spec = running_spec(command, args);
        // A read must not show writes that a failing AOF still holds back. It does
        // not retry them, so reads do no AOF I/O.
        let aof_read = match self.aof_always() {
            Some(aof) if spec.has_flag("readonly") => {
                if let Some(e) = aof.unwritten_error() {
                    bail!(e);
                }
                true
            }
            _ => false,
        };
        self.dispatched = true;

        // Redis shows a blocking command to monitors as it starts to block.
        if command.may_block() {
            self.feed_monitors(command, request);
        }
        Ok(Call {
            command,
            request,
            args,
            aof_read,
            propagate: spec
                .has_flag("write")
                .then(|| Cow::Borrowed(&request.raw()[..])),
        })
    }

    pub(super) fn finish_call(
        &mut self,
        call: &Call<'_>,
        response: Result<Response>,
    ) -> Result<Response> {
        let (command, request) = (call.command, call.request);
        // As in Redis, even if the read failed.
        if self.client.tracking().on && running_spec(command, call.args).has_flag("readonly") {
            self.remember_tracked_keys(command, request);
        }
        if !command.may_block() {
            self.feed_monitors(command, request);
        }

        self.propagate(call.propagate.as_deref().filter(|_| response.is_ok()));
        // The reply may show writes, this client's or another's, that are not yet
        // on disk. Redis exits if it cannot write them; here the reply is
        // `MISCONF`, and the bytes stay buffered to retry.
        if call.aof_read {
            self.await_logged_writes();
        }
        response
    }

    /// `before` holds the invalidations that go before the reply.
    pub(super) fn conclude(
        &mut self,
        begun: &Begun,
        request: &Request,
        result: Result<Response>,
        timing: &Timing,
        before: Vec<u8>,
    ) -> Response {
        let args = request.args();
        let ran = self.ran > begun.ran_before;
        // Redis sends `DEBUG ERROR`'s reply raw and does not count it as an error.
        let raw_error = ran
            && begun.known == Some(Command::Debug)
            && args.len() == 2
            && args
                .first()
                .is_some_and(|arg| arg.eq_ignore_ascii_case(b"error"));
        if let (true, Some(command)) = (ran, begun.known) {
            let late = self.late_error.take();
            let failed = (result.as_ref().map_or(true, Response::is_error) && !raw_error) || late;
            self.record_call(command, request, timing, failed);
        }
        // As in Redis, only after the whole transaction.
        if !self.in_exec && self.config.dbs.has_pending() {
            self.serve_blocked_lists();
            let logged = self.log.logged;
            self.propagate(None);
            if begun.known == Some(Command::Exec) {
                // Each reply in an `EXEC` waits for the AOF on its own mark. What
                // follows the block, such as an element a finished `BLPOP` put
                // back, must not turn them all into the error.
                self.log.logged = logged;
            }
            // The next command in a batch is timed from here.
            self.ended = Ticks::now();
        }
        if !self.in_exec && begun.pubsub {
            // Its reply carries queued messages, which another client's put-back
            // must not drop.
            self.log.logged = false;
        }
        let response = result.unwrap_or_else(|e| Value::Error(e.to_string()).into());
        // Counted even if `CLIENT REPLY` drops the reply, as in Redis.
        for error in response.errors().into_iter().filter(|_| !raw_error) {
            self.config.commandstats.error_replied(error);
        }
        if let Some(measure) = &begun.measure {
            self.end_hotkeys(measure, request, &response, timing.busy);
        }
        self.after_invalidations(before, response)
    }

    /// A command that may wait also needs an arm in
    /// [`Server::dispatch_waiting`], and a new family one in `replay_write`.
    pub(super) fn dispatch(&mut self, call: &mut Call<'_>) -> Result<Response> {
        match call.command.family() {
            Family::Connection(command) => self.connection_command(command, call),
            Family::Geo(command) => self.geo_command(command, call),
            Family::Keyspace(command) => self.keyspace_command(command, call),
            Family::List(command) => self.list_command(command, call),
            Family::PubSub(command) => self.pubsub_command(command, call),
            Family::Server(command) => self.server_command(command, call),
            Family::SortedSet(command) => self.sorted_set_command(command, call),
            Family::Stream(command) => self.stream_command(command, call),
            Family::String(command) => self.string_command(command, call),
            Family::Transactions(command) => self.transactions_command(command, call),
        }
    }

    /// Redis sends the invalidations a command causes before its reply, but an
    /// `EXEC`'s after its whole reply.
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

    /// Redis' `trackingRememberKeys`.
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
        let positions = command::key_positions(command, argv);
        self.config.tracker.remember(
            self.client.id,
            positions
                .iter()
                .filter_map(|&at| argv.get(at))
                .map(|key| &key[..]),
        );
    }

    /// Redis' `rejectCommand`. A refused `EXEC` is also shown to monitors, as
    /// `execCommandAbort` does.
    pub(super) fn refuse(
        &mut self,
        command: Command,
        request: &Request,
        error: anyhow::Error,
    ) -> anyhow::Error {
        if command == Command::Exec {
            self.feed_monitors(command, request);
        }
        // Redis does not count an unknown subcommand,
        let unknown = matches!(
            error.downcast_ref::<RedisError>(),
            Some(RedisError::UnknownSubcommand(..))
        );
        // nor a command refused inside `EXEC`.
        let spec = running_spec(command, request.args());
        if !unknown && !self.in_exec && spec.is_implemented() {
            self.config.commandstats.rejected(spec.name);
        }
        self.reject(Some(command), error)
    }

    pub(super) fn accept(&mut self, began: Ticks) {
        self.ran += 1;
        self.accepted.set(Some(began));
    }

    /// Record a command in `commandstats`, the latency monitor, its histogram and
    /// the slow log.
    fn record_call(&self, command: Command, request: &Request, timing: &Timing, failed: bool) {
        let args = request.args();
        let spec = running_spec(command, args);
        // Only a subcommand can be unimplemented here.
        if !ptr::eq(spec, command.spec()) && !spec.is_implemented() {
            return;
        }
        self.config
            .commandstats
            .called(spec.name, timing.busy, failed);
        let latency = &self.config.latency;
        if latency.is_slow(timing.last) {
            latency.add_sample_if_needed(latency_event(spec), timing.last);
        }
        latency.record_call(spec.name, timing.busy);
        let slowlog = &self.config.slowlog;
        if !slowlog.would_log(timing.busy) || spec.has_flag("skip_slowlog") {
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

    /// A refusal marks an open transaction to fail, and a malformed `EXEC`
    /// discards it.
    fn reject(&mut self, command: Option<Command>, error: anyhow::Error) -> anyhow::Error {
        if let ClientMode::Transaction { aborted, .. } = &mut self.mode {
            *aborted = true;
        }
        if command == Some(Command::Exec) {
            // Not a subscribed client, which stays so.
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
}

/// Held while a client's write runs on a replica with `replica-read-only no`.
/// An expired key it finds is dropped, with a `DEL` for the AOF alone, and a
/// key it gives an expiry is tracked for the replica to expire (see
/// [`Databases::expire_replica_keys`]). Restores both modes when dropped, so
/// other clients' reads still leave expired keys to the leader. Unlike in
/// Redis, a read that the write makes drops an expired key too.
pub(super) struct ReplicaWrite<'a> {
    dbs: &'a Databases,
    tracking: bool,
}

impl<'a> ReplicaWrite<'a> {
    /// `None` unless this is a writable replica that hides expired keys.
    pub fn begin(role: &Role, live: &Live, dbs: &'a Databases) -> Option<Self> {
        let writable_replica = !role.is_leader() && !live.replica_read_only();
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

/// How long a command ran, without the time it waited.
#[derive(Default)]
pub(super) struct Timing {
    /// The sum over every poll.
    pub busy: Duration,
    /// The last poll alone.
    pub last: Duration,
    pub blocked: bool,
}

/// The latency monitor's event, as Redis names it.
pub(super) fn latency_event(spec: &CommandSpec) -> &'static str {
    if spec.has_flag("fast") {
        "fast-command"
    } else {
        "command"
    }
}

/// Sets the store's time for a command, and restores it when dropped, even by
/// a panic.
pub(super) struct CommandTime<'a>(&'a Store, Option<NonZeroU64>);

impl<'a> CommandTime<'a> {
    pub fn set(store: &'a Store, time: NonZeroU64) -> Self {
        Self(store, store.set_command_time(Some(time)))
    }
}

impl Drop for CommandTime<'_> {
    fn drop(&mut self) {
        self.0.set_command_time(self.1);
    }
}
