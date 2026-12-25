//! `HOTKEYS`, and measuring each command for its session (see
//! [`HotKeys`](crate::network::HotKeys)).

use anyhow::Result;
use bytes::Bytes;
use tokio::time::Duration;

use crate::network::args;
use crate::network::command;
use crate::network::hotkeys::{Usage, HELP};
use crate::network::resp::Value;
use crate::types::Command;

use super::{ClientMode, Request, Response, Server};

pub(super) struct Measure {
    session: u64,
    keys: Vec<Bytes>,
    /// What the client had sent to replicas before the command.
    published: usize,
}

impl Server {
    /// The dispatcher has checked the subcommand and its arity.
    pub(super) fn handle_hotkeys(&self, args: &[Bytes]) -> Result<Value> {
        let hotkeys = &self.config.hotkeys;
        let sub = &args[0];
        let ok = || Value::String("OK".into());
        Ok(if sub.eq_ignore_ascii_case(b"start") {
            hotkeys.start(&args[1..])?;
            ok()
        } else if sub.eq_ignore_ascii_case(b"stop") {
            if hotkeys.stop() {
                ok()
            } else {
                Value::Null
            }
        } else if sub.eq_ignore_ascii_case(b"get") {
            hotkeys.get()
        } else if sub.eq_ignore_ascii_case(b"reset") {
            hotkeys.reset()?;
            ok()
        } else {
            Value::Array(
                HELP.iter()
                    .map(|line| Value::String((*line).to_owned()))
                    .collect(),
            )
        })
    }

    /// Returns `None` for a command that has no keys, or that Redis' `call`
    /// would not run because it is refused or queued.
    pub(super) fn begin_hotkeys(
        &mut self,
        command: Option<Command>,
        request: &Request,
    ) -> Option<Measure> {
        let command = command?;
        let session = self.config.hotkeys.tracking()?;
        // Queued, or refused before `Server::admit`: not counted.
        let queued = matches!(self.mode, ClientMode::Transaction { .. })
            && !matches!(command, Command::Exec | Command::Quit | Command::Reset);
        if queued || args::check_arity(command, request.args()).is_err() {
            return None;
        }
        let words = request.argv();
        let keys: Vec<Bytes> = command::key_positions(command, words)
            .into_iter()
            .filter_map(|pos| words.get(pos).cloned())
            .collect();
        if keys.is_empty() {
            return None;
        }
        self.dispatched = false;
        Some(Measure {
            session,
            keys,
            published: self.log.published,
        })
    }

    /// `time` leaves out any time spent blocked. A command refused after it was
    /// measured, such as a write on a replica, is not counted.
    pub(super) fn end_hotkeys(
        &self,
        measure: &Measure,
        request: &Request,
        response: &Response,
        time: Duration,
    ) {
        if !self.dispatched {
            return;
        }
        let hub = &self.config.replication;
        // Only what this client sent: others may send while it waits.
        let replicated = if hub.has_backlog() {
            self.log.published - measure.published
        } else {
            0
        };
        // Replies dropped by `CLIENT REPLY` do not count, but a subscriber's
        // messages do, as `hold` lets them through.
        let replied = match response {
            _ if !self.reply_mode.silenced() => response.encoded_len(self.client.proto()),
            Response::Messages(messages, _) => messages.len(),
            _ => 0,
        };
        let bytes = request.raw().len() + replied + replicated;
        self.config.hotkeys.record(
            measure.session,
            &measure.keys,
            Usage {
                cpu_us: u64::try_from(time.as_micros()).unwrap_or(u64::MAX),
                net_bytes: bytes as u64,
            },
        );
    }
}
