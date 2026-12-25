//! Runs of data commands in a batch, admitted together.
//!
//! [`Server::admit`] checks each state that may refuse or change a command: a
//! transaction, a pause, a load, `MONITOR`, tracking and so on. A data command
//! changes none of these, and nothing else runs between two of them, so a run
//! of them needs those checks once. [`Server::run`] runs them as it does any
//! other.

use crate::clock::Ticks;
use crate::commands::Family;
use crate::types::Command;

use super::super::{args, maxmemory, request::Request};
use super::{ClientMode, Server};

fn data_command(request: &Request) -> Option<Command> {
    let command = request.command()?;
    let on_data = match command.family() {
        Family::Geo(_)
        | Family::Keyspace(_)
        | Family::List(_)
        | Family::SortedSet(_)
        | Family::Stream(_)
        | Family::String(_) => !command.may_wait() && !command.has_subcommands(),
        Family::Connection(_) | Family::PubSub(_) | Family::Server(_) | Family::Transactions(_) => {
            false
        }
    };
    on_data.then_some(command)
}

pub(super) fn string_key(request: &Request) -> Option<&[u8]> {
    matches!(request.command()?, Command::Get | Command::Set)
        .then(|| request.args().first().map(|key| &key[..]))
        .flatten()
}

impl Server {
    /// Run the data commands at the front of `requests`, up to the first that may
    /// be refused. Returns how many ran.
    pub(super) fn run_data_commands(&mut self, requests: &[Request]) -> usize {
        if requests.first().and_then(data_command).is_none() || !self.is_open() {
            return 0;
        }
        let mut last = None;
        let mut ran = 0;
        // Each command is timed from the end of the one before, which halves the
        // clock reads but adds the time to hold a reply.
        self.ended = Ticks::now();
        for request in requests {
            let Some(command) = data_command(request) else {
                break;
            };
            if self.may_refuse(command, request) {
                break;
            }
            self.log.logged = false;
            let response = self.run(Ok(command), request, Some(self.ended));
            self.hold(Some(command), response);
            self.hold_queued_output();
            last = Some(command);
            ran += 1;
        }
        // Once for them all: nobody could have seen the counts in between.
        if let Some(command) = last {
            let counted = std::mem::take(&mut self.ran);
            self.client.ran_commands(command.spec().name, counted);
        }
        ran
    }

    /// The checks that depend on the command itself, or on memory and the disk,
    /// which the command before it may have changed.
    fn may_refuse(&self, command: Command, request: &Request) -> bool {
        let args = request.args();
        !maxmemory::is_settled(&self.config)
            || args::check_arity(command, args).is_err()
            // Retrying its write takes time that is not the command's own.
            || (command.is_write() && self.config.aof.writer().is_some_and(|aof| aof.write_failing()))
            || (command.is_write() && self.check_writable(command, args).is_err())
    }

    /// Whether only [`may_refuse`](Self::may_refuse) can stop this client's data
    /// commands. Every check in [`Server::admit`] that concerns them belongs here.
    fn is_open(&self) -> bool {
        let config = &self.config;
        let tracks = {
            let tracking = self.client.tracking();
            tracking.on || tracking.caching
        };
        matches!(self.mode, ClientMode::Normal)
            && (self.authenticated || !config.acl.auth_required())
            && self
                .client
                .user()
                .is_none_or(|user| user.borrow().unrestricted())
            && self.subscriber.is_none()
            && self.monitor.is_none()
            && !tracks
            && config.role.is_leader()
            && !config.pubsub.monitored()
            && config.hotkeys.tracking().is_none()
            // Also while a `FAILOVER` or a `SHUTDOWN` holds writes.
            && !config.clients.holds(true)
            && !config.shutdown.exiting()
            && !config.loading.active()
            // Reads then wait for the AOF.
            && self.aof_always().is_none()
    }
}
