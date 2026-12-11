//! `HOTKEYS`, and measuring each command for its session (see
//! [`HotKeys`](crate::network::HotKeys)).

use anyhow::Result;
use bytes::Bytes;
use resp::Value;
use tokio::time::Instant;

use crate::network::args::check_arity;
use crate::network::command::key_positions;
use crate::network::hotkeys::{Usage, HELP};
use crate::types::Command;

use super::{ClientMode, Request, Response, Server};

/// A command being measured for `HOTKEYS`.
pub(super) struct Measure {
    /// The session it is measured for.
    session: u64,
    keys: Vec<Bytes>,
    start: Instant,
    /// What the client had sent to replicas before the command.
    published: usize,
}

impl Server {
    /// `HOTKEYS START | STOP | GET | RESET | HELP`. The dispatcher has
    /// checked the subcommand and its arity.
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

    /// Start measuring the command for a tracking session, if it is one
    /// Redis' `call` would run, as opposed to refuse or queue, and it has
    /// keys.
    pub(super) fn begin_hotkeys(
        &mut self,
        command: Option<Command>,
        request: &Request,
    ) -> Option<Measure> {
        let command = command?;
        let session = self.config.hotkeys.tracking()?;
        // Queued, or refused before it reaches `process`: not counted.
        let queued = matches!(self.mode, ClientMode::Transaction { .. })
            && !matches!(command, Command::Exec | Command::Quit | Command::Reset);
        if queued || check_arity(command, request.args()).is_err() {
            return None;
        }
        let words = request.argv();
        let keys: Vec<Bytes> = key_positions(command, words)
            .into_iter()
            .filter_map(|pos| words.get(pos).cloned())
            .collect();
        if keys.is_empty() {
            return None;
        }
        self.client.take_waited();
        self.dispatched = false;
        Some(Measure {
            session,
            keys,
            start: Instant::now(),
            published: self.log.published,
        })
    }

    /// Add what the command measured used to the session: its time, less
    /// any time it waited blocked, and its bytes in, out, and to replicas.
    /// A command refused after it was measured, as one that writes on a
    /// replica, is not counted.
    pub(super) fn end_hotkeys(&self, measure: &Measure, request: &Request, response: &Response) {
        if !self.dispatched {
            return;
        }
        let hub = &self.config.replication;
        let time = measure
            .start
            .elapsed()
            .saturating_sub(self.client.take_waited());
        // Only what this client sent: others may send while it waits.
        let replicated = if hub.has_backlog() {
            self.log.published - measure.published
        } else {
            0
        };
        // As Redis, which counts only what it queues for the client.
        // A subscriber's messages still go, as `hold` lets them through.
        let replied = match response {
            _ if !self.reply_mode.silenced() => response.encoded_len(),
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
