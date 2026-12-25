//! `MONITOR`: the commands every client runs, shown to the clients that
//! asked, as Redis' `replicationFeedMonitors` shows them.

use std::rc::Rc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, Result};
use bytes::Bytes;

use super::connection_commands;
use super::{Response, Server, StoreCommands};
use crate::network::args;
use crate::network::clients::flag;
use crate::network::pubsub::{Monitor, PubSub};
use crate::network::request::Request;
use crate::types::Command;

/// What a redacted argument shows instead.
const REDACTED: &[u8] = b"(redacted)";

impl Server {
    // MONITOR
    /// As Redis' `monitorCommand`. A monitor stays one until `RESET`, or
    /// until it closes.
    pub(super) fn handle_monitor(&mut self) -> Result<Response> {
        // As Redis' `CLIENT_DENY_BLOCKING`, which `EXEC` sets: its reply
        // must be one per command.
        if self.in_exec {
            bail!("ERR MONITOR isn't allowed for DENY BLOCKING client")
        }
        // As Redis, which ignores it from a monitor.
        if self.monitor.is_some() {
            return Ok(connection_commands::no_reply());
        }
        let monitor = Monitor::new(
            Rc::clone(&self.config.pubsub),
            Some(self.conn.unwritten_check()),
            self.output.as_ref(),
        );
        self.monitor = Some(monitor);
        self.client.set_flag(flag::MONITOR, true);
        Ok(Response::Static(b"+OK\r\n"))
    }

    /// Drop what this monitor is shown while `CLIENT REPLY` drops its
    /// output, as Redis drops every reply to such a client. Messages from
    /// channels still go, as Redis sends them as pushes.
    pub(super) fn mute_monitor(&self) {
        if let Some(monitor) = &self.monitor {
            monitor.set_muted(self.reply_mode.silenced());
        }
    }

    /// Put what a monitor was shown while its command ran, such as that
    /// command, after its reply, as Redis adds both to its output in turn.
    /// So too the messages a subscriber was sent, such as one it published
    /// to itself: Redis sends them after the reply, before the next.
    pub(super) fn hold_queued_output(&mut self) {
        let Some(output) = self.output.as_ref() else {
            return;
        };
        let lines = output.take_all();
        if !lines.is_empty() {
            self.held.push((
                Response::Messages(lines, Box::new(connection_commands::no_reply())),
                None,
                self.client.proto(),
            ));
        }
    }

    /// End `MONITOR` mode, as `RESET` does.
    pub(super) fn stop_monitoring(&mut self) {
        self.monitor = None;
        self.client.set_flag(flag::MONITOR, false);
    }

    /// Whether the command is one a monitor may not run, as Redis refuses
    /// a replica, which it marks a monitor as, any that reads or writes
    /// the keyspace.
    pub(super) fn refused_to_monitor(&self, command: Command, args: &[Bytes]) -> bool {
        if self.monitor.is_none() {
            return false;
        }
        let spec = command.spec();
        let spec = args
            .first()
            .and_then(|name| spec.subcommand(name))
            .unwrap_or(spec);
        spec.has_flag("readonly") || connection_commands::may_replicate(command, args)
    }

    /// Show the command that ran, or started to block, to every monitor,
    /// with the database the client has selected after it, as Redis'
    /// `call` does. Not for administrative commands, nor for the scripts
    /// Redis shows command by command instead.
    pub(super) fn feed_monitors(&self, command: Command, request: &Request) {
        // TODO(#12): a Unix-socket client shows as `[0 /tmp/x/r.sock:0]`, its `CLIENT LIST`
        // address, where Redis shows `[0 unix:/tmp/x/r.sock]`. Fix: pass `unix:<path>` when
        // `peer().unix` is set.
        if !self.config.pubsub.monitored() {
            return;
        }
        // Its own line, too, is dropped while its output is.
        self.mute_monitor();
        feed(
            &self.config.pubsub,
            self.db_index(),
            &self.client.peer().addr,
            command,
            request,
        );
    }
}

/// Show `request`, a `command` that the client at `addr` ran, to every
/// monitor in `pubsub`, with `db`, the database selected after it, unless
/// the command is administrative or one Redis does not show.
pub(in crate::network) fn feed(
    pubsub: &PubSub,
    db: usize,
    addr: &str,
    command: Command,
    request: &Request,
) {
    if !pubsub.monitored() {
        return;
    }
    let args = request.args();
    let spec = command.spec();
    let spec = args
        .first()
        .and_then(|name| spec.subcommand(name))
        .unwrap_or(spec);
    if spec.has_flag("admin") || spec.has_flag("skip_monitor") {
        return;
    }
    let line = monitor_line(
        SystemTime::now(),
        db,
        addr,
        request.name(),
        args,
        &redacted(command, args),
    );
    pubsub.feed_monitors(&line);
}

/// The line a monitor shows for a command: when it ran, the database and
/// client, and each argument quoted, with those at the indexes in
/// `redacted` (0 for the name, in ascending order) hidden. A simple
/// string, as Redis sends it.
fn monitor_line(
    now: SystemTime,
    db: usize,
    addr: &str,
    name: &[u8],
    args: &[Bytes],
    redacted: &[usize],
) -> Bytes {
    let since = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let mut line = format!(
        "+{}.{:06} [{db} {addr}]",
        since.as_secs(),
        since.subsec_micros()
    )
    .into_bytes();
    let words = std::iter::once(name).chain(args.iter().map(|arg| &arg[..]));
    // A cursor, as `redacted` is in ascending order and may be as long as
    // the request.
    let mut hidden = redacted.iter().peekable();
    for (i, word) in words.enumerate() {
        line.push(b' ');
        let word = if hidden.next_if_eq(&&i).is_some() {
            REDACTED
        } else {
            word
        };
        push_repr(&mut line, word);
    }
    line.extend_from_slice(b"\r\n");
    Bytes::from(line)
}

/// Append `bytes` quoted and escaped, as Redis' `sdscatrepr`.
fn push_repr(out: &mut Vec<u8>, bytes: &[u8]) {
    out.push(b'"');
    for &b in bytes {
        match b {
            b'\\' | b'"' => out.extend_from_slice(&[b'\\', b]),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0x07 => out.extend_from_slice(b"\\a"),
            0x08 => out.extend_from_slice(b"\\b"),
            b' '..=b'~' => out.push(b),
            _ => out.extend_from_slice(format!("\\x{b:02x}").as_bytes()),
        }
    }
    out.push(b'"');
}

/// The indexes, in ascending order and counting the name as 0, of the
/// arguments a monitor or the slow log must not show, as Redis' commands
/// redact them with `redactClientCommandArgument`: passwords, and the
/// users and rules `ACL` is given. Each as far as the command parses its
/// arguments before it fails, as Redis does.
pub(super) fn redacted(command: Command, args: &[Bytes]) -> Vec<usize> {
    match command {
        // ACL SETUSER username [rule ...] | ACL DELUSER username [...] |
        // ACL GETUSER username
        Command::Acl
            if args.len() >= 2
                && (args::is_option(&args[0], b"setuser")
                    || args::is_option(&args[0], b"deluser")) =>
        {
            (2..=args.len()).collect()
        }
        Command::Acl if args.len() == 2 && args::is_option(&args[0], b"getuser") => vec![2],
        // AUTH [username] password
        Command::Auth => match args.len() {
            1 => vec![1],
            2 => vec![1, 2],
            _ => Vec::new(),
        },
        Command::Hello => hello_redacted(args),
        Command::Migrate => migrate_redacted(args),
        _ => Vec::new(),
    }
}

/// As Redis' `helloCommand`, which takes protocols 2 and 3.
fn hello_redacted(args: &[Bytes]) -> Vec<usize> {
    let mut redacted = Vec::new();
    let Some(version) = args.first() else {
        return redacted;
    };
    if !connection_commands::parse_ll(version).is_some_and(|version| (2..=3).contains(&version)) {
        return redacted;
    }
    let mut j = 1;
    while j < args.len() {
        let more = args.len() - 1 - j;
        // The indexes count the name, as `args` does not.
        if args::is_option(&args[j], b"auth") && more >= 2 {
            redacted.extend([j + 2, j + 3]);
            j += 3;
        } else if args::is_option(&args[j], b"setname")
            && more >= 1
            && connection_commands::valid_name(&args[j + 1]).is_ok()
        {
            j += 2;
        } else {
            break;
        }
    }
    redacted
}

// MIGRATE host port key destination-db timeout [COPY] [REPLACE]
//     [AUTH password | AUTH2 username password] [KEYS key [key ...]]
/// As Redis' `migrateCommand`.
fn migrate_redacted(args: &[Bytes]) -> Vec<usize> {
    let mut redacted = Vec::new();
    // Counting the name, as the indexes do.
    let words = args.len() + 1;
    let mut j = 6;
    while j < words {
        let option = &args[j - 1];
        let more = words - 1 - j;
        if args::is_option(option, b"copy") || args::is_option(option, b"replace") {
            j += 1;
        } else if args::is_option(option, b"auth") && more >= 1 {
            redacted.push(j + 1);
            j += 2;
        } else if args::is_option(option, b"auth2") && more >= 2 {
            redacted.extend([j + 1, j + 2]);
            j += 3;
        } else {
            break;
        }
    }
    redacted
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    const NONE: [usize; 0] = [];

    fn words(words: &[&[u8]]) -> Vec<Bytes> {
        words.iter().map(|w| Bytes::copy_from_slice(w)).collect()
    }

    fn line(request: &[&[u8]], redacted: &[usize]) -> String {
        let request = words(request);
        let now = UNIX_EPOCH + Duration::from_micros(1_796_970_753_000_851);
        let line = monitor_line(
            now,
            3,
            "127.0.0.1:5000",
            &request[0],
            &request[1..],
            redacted,
        );
        String::from_utf8(line.to_vec()).unwrap()
    }

    #[test]
    fn a_line_quotes_each_word_as_redis_does() {
        assert_eq!(
            line(&[b"set", b"k", b"v\x01\"\n\\"], &[]),
            "+1796970753.000851 [3 127.0.0.1:5000] \"set\" \"k\" \"v\\x01\\\"\\n\\\\\"\r\n"
        );
        assert_eq!(
            line(&[b"SET", b"\xff\x00", b"\t\r\x07\x08 ok~"], &[]),
            "+1796970753.000851 [3 127.0.0.1:5000] \"SET\" \"\\xff\\x00\" \"\\t\\r\\a\\b ok~\"\r\n"
        );
        assert_eq!(
            line(&[b"AUTH", b"user", b"pw"], &[1, 2]),
            "+1796970753.000851 [3 127.0.0.1:5000] \"AUTH\" \"(redacted)\" \"(redacted)\"\r\n"
        );
    }

    #[test]
    fn auth_hides_what_it_takes() {
        assert_eq!(redacted(Command::Auth, &words(&[b"pw"])), [1]);
        assert_eq!(redacted(Command::Auth, &words(&[b"u", b"pw"])), [1, 2]);
        // Refused as a syntax error first.
        assert_eq!(redacted(Command::Auth, &words(&[b"a", b"b", b"c"])), NONE);
        assert_eq!(redacted(Command::Get, &words(&[b"pw"])), NONE);
    }

    #[test]
    fn acl_hides_the_users_and_rules_it_is_given() {
        let acl = |args: &[&[u8]]| redacted(Command::Acl, &words(args));
        assert_eq!(acl(&[b"SETUSER", b"u", b">pw"]), [2, 3]);
        assert_eq!(acl(&[b"deluser", b"a", b"b"]), [2, 3]);
        assert_eq!(acl(&[b"GETUSER", b"u"]), [2]);
        assert_eq!(acl(&[b"GETUSER", b"u", b"x"]), NONE);
        assert_eq!(acl(&[b"DELUSER"]), NONE);
        assert_eq!(acl(&[b"LIST"]), NONE);
    }

    #[test]
    fn hello_hides_its_credentials_as_far_as_it_parses() {
        let hello = |args: &[&[u8]]| redacted(Command::Hello, &words(args));
        assert_eq!(
            hello(&[b"3", b"auth", b"u", b"p", b"SETNAME", b"x"]),
            [3, 4]
        );
        assert_eq!(
            hello(&[b"2", b"SETNAME", b"x", b"AUTH", b"u", b"p"]),
            [5, 6]
        );
        assert_eq!(hello(&[b"2", b"AUTH", b"u"]), NONE);
        assert_eq!(hello(&[b"4", b"AUTH", b"u", b"p"]), NONE);
        assert_eq!(hello(&[b"x", b"AUTH", b"u", b"p"]), NONE);
        // Stopped by an earlier bad option, or a name it refuses.
        assert_eq!(hello(&[b"2", b"BAD", b"AUTH", b"u", b"p"]), NONE);
        assert_eq!(
            hello(&[b"2", b"SETNAME", b"a b", b"AUTH", b"u", b"p"]),
            NONE
        );
        assert_eq!(hello(&[]), NONE);
    }

    #[test]
    fn migrate_hides_its_passwords_as_far_as_it_parses() {
        let migrate = |options: &[&[u8]]| {
            let mut args: Vec<&[u8]> = vec![b"h", b"1", b"k", b"0", b"10"];
            args.extend_from_slice(options);
            redacted(Command::Migrate, &words(&args))
        };
        assert_eq!(migrate(&[b"COPY", b"auth", b"pw"]), [8]);
        assert_eq!(migrate(&[b"AUTH2", b"u", b"pw", b"REPLACE"]), [7, 8]);
        assert_eq!(migrate(&[b"AUTH", b"a", b"AUTH", b"b"]), [7, 9]);
        assert_eq!(migrate(&[b"AUTH"]), NONE);
        assert_eq!(migrate(&[b"AUTH2", b"u"]), NONE);
        assert_eq!(migrate(&[b"KEYS", b"AUTH", b"pw"]), NONE);
        assert_eq!(migrate(&[]), NONE);
    }
}
