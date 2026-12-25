//! The connection commands: `CLIENT`, `HELLO`, `RESET`, and the checks
//! for `CLIENT PAUSE` and `CLIENT REPLY` that run around every command.

use std::{rc::Rc, time::SystemTime};

use anyhow::{anyhow, bail, Result};
use bytes::Bytes;
use tokio::time::{Duration, Instant};

use super::waiting::{self, Waited};
use super::{Call, ClientMode, Response, Server, StoreCommands};
use crate::commands::ConnectionCommand;
use crate::data;
use crate::network::args::{self, Args};
use crate::network::clients::{
    self, flag, Blocked, Client, ClientType, Tracking, Unblock, REDIS_VERSION,
};
use crate::network::pubsub::{Event, Output};
use crate::network::replication::ReplicaType;
use crate::network::request::Request;
use crate::network::resp::{Proto, Value};
use crate::network::server;
use crate::types::{self, Command, RedisError};

const OK: Response = Response::Static(b"+OK\r\n");

/// What `CLIENT REPLY` set, as Redis' `CLIENT_REPLY_*` flags.
#[derive(Default)]
pub(super) struct ReplyMode {
    /// `OFF`: no replies are sent.
    off: bool,
    /// `SKIP` ran: the next command's reply is not sent.
    skip_next: bool,
    /// The running command's reply is not sent.
    skip_this: bool,
}

impl ReplyMode {
    /// Whether the client's output is dropped now: with `OFF`, or from a
    /// `SKIP` until the end of the command after it, as Redis'
    /// `CLIENT_REPLY_OFF` and `CLIENT_REPLY_SKIP` drop all of it.
    pub(super) fn silenced(&self) -> bool {
        self.off || self.skip_this
    }
}

/// No reply: `CLIENT REPLY OFF` and `SKIP` give none.
pub(super) fn no_reply() -> Response {
    Response::Many(Vec::new())
}

impl Server {
    // CLIENT subcommand [argument ...]
    /// As Redis' `clientCommand`. The arity of each subcommand is checked
    /// before, against Redis' table.
    fn handle_client(&mut self, args: &[Bytes]) -> Result<Response> {
        let client = Rc::clone(&self.client);
        let sub = args[0].to_ascii_lowercase();
        Ok(match sub.as_slice() {
            b"help" => clients::help().into(),
            b"id" => Value::Integer(id_reply(client.id)).into(),
            b"info" => Value::Verbatim((client.info_line() + "\n").into_bytes()).into(),
            b"list" => Value::Verbatim(self.client_list(&args[1..])?.into_bytes()).into(),
            b"reply" => {
                let mode = &args[1];
                if args::is_option(mode, b"on") {
                    // As Redis: it ends a skip of its own reply, but not a
                    // `SKIP` in the same `EXEC`, for the command after it.
                    self.reply_mode.off = false;
                    self.reply_mode.skip_this = false;
                    OK
                } else if args::is_option(mode, b"off") {
                    self.reply_mode.off = true;
                    no_reply()
                } else if args::is_option(mode, b"skip") {
                    if !self.reply_mode.off {
                        self.reply_mode.skip_next = true;
                    }
                    no_reply()
                } else {
                    bail!(RedisError::SyntaxError)
                }
            }
            b"no-evict" | b"no-touch" => {
                let bit = if sub == b"no-evict" {
                    flag::NO_EVICT
                } else {
                    flag::NO_TOUCH
                };
                client.set_flag(bit, on_off(&args[1])?);
                OK
            }
            b"kill" => self.client_kill(&args[1..])?,
            b"unblock" => self.client_unblock(&args[0], &args[1..])?.into(),
            b"setname" => {
                client.set_name(valid_name(&args[1])?);
                OK
            }
            b"getname" => match client.name() {
                Some(name) => Value::Bulk(name).into(),
                None => Value::Null.into(),
            },
            b"unpause" => {
                self.config.clients.unpause();
                OK
            }
            b"pause" => {
                if args.len() > 3 {
                    bail!(wrong_arguments(&args[0]))
                }
                let all = match args.get(2) {
                    None => true,
                    Some(mode) if args::is_option(mode, b"write") => false,
                    Some(mode) if args::is_option(mode, b"all") => true,
                    Some(_) => bail!("ERR CLIENT PAUSE mode must be WRITE or ALL"),
                };
                let end = pause_end(&args[1])?;
                self.config.clients.pause(end, all, &self.config.dbs);
                OK
            }
            b"tracking" => {
                self.client_tracking(&args[1..])?;
                OK
            }
            b"caching" => {
                client_caching(&mut client.tracking_mut(), &args[1])?;
                OK
            }
            b"getredir" => {
                let tracking = client.tracking();
                Value::Integer(if tracking.on { tracking.redirect } else { -1 }).into()
            }
            b"trackinginfo" => tracking_info(&client.tracking()).into(),
            b"setinfo" => {
                client_setinfo(&client, &args[1], &args[2])?;
                OK
            }
            _ => bail!(RedisError::UnknownSubcommand(
                types::quotable(&args[0]),
                Command::Client
            )),
        })
    }

    // CLIENT UNBLOCK client-id [TIMEOUT | ERROR]
    fn client_unblock(&self, typed: &[u8], args: &[Bytes]) -> Result<Value> {
        if args.len() > 2 {
            bail!(wrong_arguments(typed))
        }
        let reason = match args.get(1) {
            None => Unblock::Timeout,
            Some(r) if args::is_option(r, b"timeout") => Unblock::Timeout,
            Some(r) if args::is_option(r, b"error") => Unblock::Error,
            Some(_) => bail!("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR"),
        };
        let id = parse_ll(&args[0]).ok_or(RedisError::InvalidInteger)?;
        let unblocked = self
            .lookup_client(id)
            .is_some_and(|target| target.unblock(reason));
        Ok(Value::Integer(i64::from(unblocked)))
    }

    fn lookup_client(&self, id: i64) -> Option<Rc<Client>> {
        u64::try_from(id)
            .ok()
            .and_then(|id| self.config.clients.get(id))
    }

    // CLIENT LIST [TYPE type | ID id [id ...]]
    fn client_list(&self, args: &[Bytes]) -> Result<String> {
        let clients = &self.config.clients;
        let listed: Vec<Rc<Client>> = match args {
            [] => clients.all(),
            [option, kind] if args::is_option(option, b"type") => {
                let kind = parse_type(kind)?;
                clients
                    .all()
                    .into_iter()
                    .filter(|c| c.client_type() == kind)
                    .collect()
            }
            [option, ids @ ..] if !ids.is_empty() && args::is_option(option, b"id") => {
                let mut listed = Vec::new();
                for id in ids {
                    let id = parse_ll(id).ok_or_else(|| anyhow!("ERR Invalid client ID"))?;
                    listed.extend(self.lookup_client(id));
                }
                listed
            }
            _ => bail!(RedisError::SyntaxError),
        };
        Ok(listed
            .iter()
            .map(|client| client.info_line() + "\n")
            .collect())
    }

    // CLIENT KILL addr
    // CLIENT KILL [ID id] [TYPE type] [USER user] [ADDR addr] [LADDR laddr]
    //             [SKIPME yes|no] [MAXAGE maxage]
    fn client_kill(&mut self, args: &[Bytes]) -> Result<Response> {
        let old_form = args.len() == 1;
        let filter = if old_form {
            // The old form, which may kill this client too.
            KillFilter {
                addr: Some(&args[0]),
                ..KillFilter::default()
            }
        } else {
            self.parse_kill_filter(args)?
        };
        let mut killed = 0;
        for target in self.config.clients.all() {
            let me = target.id == self.client.id;
            if !filter.matches(&target) || (me && filter.skipme) {
                continue;
            }
            if me {
                // Closed once its reply is sent, as Redis does.
                self.close_after_reply();
            } else {
                target.kill();
                // Gone at once, as Redis frees it, though its task closes
                // the socket only once it runs.
                self.config.clients.remove(target.id);
            }
            killed += 1;
        }
        Ok(match (old_form, killed) {
            (true, 0) => bail!("ERR No such client"),
            (true, _) => OK,
            (false, killed) => Value::Integer(killed).into(),
        })
    }

    fn parse_kill_filter<'a>(&self, args: &'a [Bytes]) -> Result<KillFilter<'a>> {
        let mut filter = KillFilter {
            skipme: true,
            ..KillFilter::default()
        };
        for pair in args.chunks(2) {
            let [option, value] = pair else {
                bail!(RedisError::SyntaxError)
            };
            if args::is_option(option, b"id") {
                let id = parse_ll(value)
                    .and_then(|id| u64::try_from(id).ok())
                    .filter(|&id| id >= 1)
                    .ok_or_else(|| anyhow!("ERR client-id should be greater than 0"))?;
                filter.id = Some(id);
            } else if args::is_option(option, b"maxage") {
                let age = parse_ll(value)
                    .ok_or_else(|| anyhow!("ERR maxage is not an integer or out of range"))?;
                filter.max_age = Some(
                    u64::try_from(age)
                        .ok()
                        .filter(|&age| age > 0)
                        .ok_or_else(|| anyhow!("ERR maxage should be greater than 0"))?,
                );
            } else if args::is_option(option, b"type") {
                filter.kind = Some(parse_type(value)?);
            } else if args::is_option(option, b"addr") {
                filter.addr = Some(value);
            } else if args::is_option(option, b"laddr") {
                filter.laddr = Some(value);
            } else if args::is_option(option, b"user") {
                let known = std::str::from_utf8(value)
                    .is_ok_and(|user| self.config.acl.user(user).is_some());
                if !known {
                    bail!("ERR No such user '{}'", error_text(value))
                }
                filter.user = Some(value);
            } else if args::is_option(option, b"skipme") {
                filter.skipme = if args::is_option(value, b"yes") {
                    true
                } else if args::is_option(value, b"no") {
                    false
                } else {
                    bail!(RedisError::SyntaxError)
                };
            } else {
                bail!(RedisError::SyntaxError)
            }
        }
        Ok(filter)
    }

    // CLIENT TRACKING ON|OFF [REDIRECT id] [PREFIX prefix ...] [BCAST]
    //                        [OPTIN] [OPTOUT] [NOLOOP]
    /// As Redis' `CLIENT TRACKING`: the options are checked and kept, as
    /// `CLIENT TRACKINGINFO` reports them, and the keys the client reads
    /// from now on, or those under its `BCAST` prefixes, are invalidated
    /// when they change.
    fn client_tracking(&self, args: &[Bytes]) -> Result<()> {
        let mut redirect = 0;
        let (mut bcast, mut optin, mut optout, mut noloop) = (false, false, false, false);
        let mut prefixes: Vec<&[u8]> = Vec::new();
        let mut i = 1;
        while i < args.len() {
            let more = i + 1 < args.len();
            let word = &args[i];
            if args::is_option(word, b"redirect") && more {
                i += 1;
                if redirect != 0 {
                    bail!("ERR A client can only redirect to a single other client")
                }
                redirect = parse_ll(&args[i]).ok_or(RedisError::InvalidInteger)?;
                if self.lookup_client(redirect).is_none() {
                    bail!("ERR The client ID you want redirect to does not exist")
                }
            } else if args::is_option(word, b"bcast") {
                bcast = true;
            } else if args::is_option(word, b"optin") {
                optin = true;
            } else if args::is_option(word, b"optout") {
                optout = true;
            } else if args::is_option(word, b"noloop") {
                noloop = true;
            } else if args::is_option(word, b"prefix") && more {
                i += 1;
                prefixes.push(&args[i]);
            } else {
                bail!(RedisError::SyntaxError)
            }
            i += 1;
        }
        if args::is_option(&args[0], b"off") {
            self.config.tracker.disable(&self.client);
            *self.client.tracking_mut() = Tracking::default();
            return Ok(());
        }
        let mut tracking = self.client.tracking_mut();
        if !args::is_option(&args[0], b"on") {
            bail!(RedisError::SyntaxError)
        }
        if !bcast && !prefixes.is_empty() {
            bail!("ERR PREFIX option requires BCAST mode to be enabled")
        }
        if tracking.on && tracking.bcast != bcast {
            bail!(
                "ERR You can't switch BCAST mode on/off before disabling tracking for this \
                 client, and then re-enabling it with a different mode."
            )
        }
        if bcast && (optin || optout) {
            bail!("ERR OPTIN and OPTOUT are not compatible with BCAST")
        }
        if optin && optout {
            bail!("ERR You can't specify both OPTIN mode and OPTOUT mode")
        }
        if (optin && tracking.optout) || (optout && tracking.optin) {
            bail!(
                "ERR You can't switch OPTIN/OPTOUT mode before disabling tracking for this \
                 client, and then re-enabling it with a different mode."
            )
        }
        if bcast {
            check_prefixes(&tracking.prefixes, &prefixes)?;
        }
        // As Redis' `enableTracking`: the prefixes given before stay, and
        // so does `CACHING`.
        tracking.on = true;
        tracking.redirect = redirect;
        tracking.broken_redirect = false;
        tracking.bcast = bcast;
        tracking.optin = optin;
        tracking.optout = optout;
        tracking.noloop = noloop;
        if bcast {
            if prefixes.is_empty() {
                tracking.prefixes.insert(Vec::new());
            }
            tracking
                .prefixes
                .extend(prefixes.into_iter().map(<[u8]>::to_vec));
        }
        drop(tracking);
        self.config.tracker.enable(&self.client);
        Ok(())
    }

    // HELLO [protover [AUTH username password] [SETNAME clientname]]
    /// As Redis' `helloCommand`: the client speaks the protocol it asks
    /// for from this reply on, which is in that protocol.
    fn handle_hello(&mut self, typed: &[u8], args: &[Bytes]) -> Result<Value> {
        let mut options = args;
        let mut proto = None;
        if let Some((version, rest)) = args.split_first() {
            let version = parse_ll(version)
                .ok_or_else(|| anyhow!("ERR Protocol version is not an integer or out of range"))?;
            proto = Some(match version {
                2 => Proto::Resp2,
                3 => Proto::Resp3,
                _ => bail!("NOPROTO unsupported protocol version"),
            });
            options = rest;
        }
        let mut auth = None;
        let mut name = None;
        let mut i = 0;
        while i < options.len() {
            let more = options.len() - 1 - i;
            let option = &options[i];
            if args::is_option(option, b"auth") && more >= 2 {
                auth = Some((&options[i + 1], &options[i + 2]));
                i += 3;
            } else if args::is_option(option, b"setname") && more >= 1 {
                name = Some(valid_name(&options[i + 1])?);
                i += 2;
            } else {
                bail!("ERR Syntax error in HELLO option '{}'", error_text(option))
            }
        }
        if let Some((username, password)) = auth {
            self.authenticate(typed, username, password)?;
        }
        // As Redis' `helloCommand`, which checks the flag, not `authRequired`.
        if !self.authenticated {
            bail!(
                "NOAUTH HELLO must be called with the client already authenticated, otherwise \
                 the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the \
                 client and select the RESP protocol version at the same time"
            )
        }
        if let Some(name) = name {
            self.client.set_name(name);
        }
        if let Some(proto) = proto {
            self.set_proto(proto);
        }
        let role = match self.config.role.kind() {
            ReplicaType::Leader => "master",
            ReplicaType::Follower => "replica",
        };
        let field = |s: &str| Value::Bulk(s.to_owned());
        Ok(Value::Map(vec![
            field("server"),
            field("redis"),
            field("version"),
            field(REDIS_VERSION),
            field("proto"),
            Value::Integer(self.client.proto().version()),
            field("id"),
            Value::Integer(id_reply(self.client.id)),
            field("mode"),
            field("standalone"),
            field("role"),
            field(role),
            // TODO(#10): `modules` is always empty; Redis 8 lists `vectorset`, which ships with it.
            // List it once vector sets exist.
            field("modules"),
            Value::Array(Vec::new()),
        ]))
    }

    // RESET
    /// As Redis' `clearClientConnectionState`: the client is as when it
    /// connected, but for its `CLIENT SETINFO` values. Messages already
    /// queued for a subscriber or monitor go before the reply.
    fn handle_reset(&mut self) -> Response {
        let client = Rc::clone(&self.client);
        self.config.tracker.disable(&client);
        *client.tracking_mut() = Tracking::default();
        self.select(0);
        let messages = self.output.as_ref().map_or_else(Vec::new, Output::take_all);
        // Dropping a subscriber unsubscribes it, without a reply.
        self.subscriber = None;
        self.mode = ClientMode::Normal;
        self.stop_monitoring();
        self.set_proto(Proto::Resp2);
        self.conn.set_queued(0);
        self.clear_watches();
        self.authenticated = !self.config.acl.auth_required();
        client.set_user(Some(self.config.acl.default_user()));
        client.set_name("");
        self.reply_mode.off = false;
        self.reply_mode.skip_next = false;
        client.set_flag(flag::NO_EVICT | flag::NO_TOUCH, false);
        let reply = Response::Static(b"+RESET\r\n");
        if messages.is_empty() {
            reply
        } else {
            Response::Messages(messages, Box::new(reply))
        }
    }

    /// Encode the client's replies and messages in `proto` from now on.
    fn set_proto(&mut self, proto: Proto) {
        self.client.set_proto(proto);
        if let Some(output) = self.output.as_ref() {
            output.set_proto(proto);
        }
    }

    /// Close the connection once the replies so far are sent.
    pub(super) fn close_after_reply(&self) {
        self.client.set_flag(flag::CLOSE_AFTER_REPLY, true);
    }

    /// Whether a command waits for `CLIENT PAUSE` before it runs, and if
    /// so whether it may write. As in Redis' `processCommand`, only once
    /// it passes the checks that would refuse it.
    pub(super) fn paused(&mut self, command: Option<Command>, request: &Request) -> Option<bool> {
        self.refused = None;
        let command = command?;
        // As Redis does not pause a replica, which it marks a monitor as.
        if self.monitor.is_some() {
            return None;
        }
        let args = request.args();
        let queued_may_replicate = || match &self.mode {
            ClientMode::Transaction {
                queued_commands, ..
            } => queued_commands.iter().any(|queued| {
                server::extract_command(queued).is_ok_and(|c| may_replicate(c, queued.args()))
            }),
            ClientMode::Normal => false,
        };
        let may_replicate =
            may_replicate(command, args) || (command == Command::Exec && queued_may_replicate());
        if !self.config.clients.holds(may_replicate) {
            return None;
        }
        let refused = args::check_arity(command, args).is_err()
            || self.check_protected(command, args).is_err()
            || (!self.authenticated
                && self.config.acl.auth_required()
                && !command.spec().has_flag("no_auth"))
            || self.acl_denies(command, request)
            || self.refused_when_subscribed(command);
        if refused {
            return None;
        }
        // Kept for the command to reply with, as Redis refuses it before
        // it checks for a pause.
        self.refused = self.check_writable(command, args).err();
        self.refused.is_none().then_some(may_replicate)
    }

    /// The channels the client is subscribed to.
    pub(super) fn subscriptions(&self) -> &[Vec<u8>] {
        self.subscriber
            .as_ref()
            .map_or(&[], |subscriber| subscriber.channels())
    }

    /// Give a client that speaks RESP3 an output for the messages pushed to
    /// it, and none to one that no longer does, and show the registry the
    /// client's output, through which invalidations reach it.
    pub(super) fn sync_output(&mut self) {
        let shared = server::queued_output(self.subscriber.as_ref(), self.monitor.as_ref());
        let output = match (shared, self.output.take()) {
            (Some(shared), Some(output)) if output.same_as(shared) => Some(output),
            (Some(shared), _) => Some(shared.share()),
            (None, output) if self.client.proto() == Proto::Resp3 => {
                Some(output.unwrap_or_else(|| {
                    let output = Output::for_pushes(
                        &self.config.pubsub,
                        Some(self.conn.unwritten_check()),
                        None,
                    );
                    output.set_proto(Proto::Resp3);
                    // What an earlier subscription in the batch counted
                    // still waits to go out, as a later one must count.
                    output.hold(self.exec_reply_bytes + self.exec_messages.len());
                    output
                }))
            }
            (None, _) => None,
        };
        let shown = self.client.output();
        let same = match (&*shown, &output) {
            (Some(shown), Some(output)) => shown.same_as(output),
            (None, None) => true,
            _ => false,
        };
        drop(shown);
        if !same {
            self.client.set_output(output.as_ref().map(Output::share));
        }
        self.output = output;
    }

    /// Bring what the registry shows of this client up to date after a
    /// command.
    pub(super) fn after_command(&mut self, command: Option<Command>) {
        let client = &self.client;
        client.end_command(std::mem::take(&mut self.ran));
        client.set_channels(self.subscriptions());
        let multi = match &self.mode {
            ClientMode::Transaction {
                queued_commands,
                queued_bytes,
                ..
            } => Some((queued_commands.len(), *queued_bytes)),
            ClientMode::Normal => None,
        };
        client.set_multi(multi);
        client.set_watched(self.watched_keys.len());
        self.sync_output();
        let client = &self.client;
        // As Redis: `CLIENT CACHING` covers the next command or
        // transaction only.
        if multi.is_none() && command != Some(Command::Client) {
            client.tracking_mut().caching = false;
        }
    }

    /// Hold the reply of `command` until its AOF bytes are written, unless
    /// `CLIENT REPLY OFF` or `SKIP` drops it. Those still let a
    /// subscriber's messages through, and the confirmations of `SUBSCRIBE`
    /// and `UNSUBSCRIBE`, as Redis sends them as pushes.
    pub(super) fn hold(&mut self, command: Option<Command>, response: Response) {
        let mode = &mut self.reply_mode;
        let silenced =
            std::mem::replace(&mut mode.skip_this, std::mem::take(&mut mode.skip_next)) || mode.off;
        // Not the `QUEUED` of one sent inside `MULTI`.
        let pushed = matches!(command, Some(Command::Subscribe | Command::Unsubscribe))
            && !matches!(response, Response::Value(Value::Error(_)))
            && !matches!(self.mode, ClientMode::Transaction { .. });
        let mark = self.log.logged.then_some(self.log.aof_owed);
        let response = match response {
            // An `EXEC`, which dropped its replies as they were made, as
            // Redis checks the mode as each is added.
            response if pushed || response.is_array() => response,
            Response::Messages(messages, _) if silenced => {
                Response::Messages(messages, Box::new(no_reply()))
            }
            _ if silenced => return,
            response => response,
        };
        // Not the replies of an `EXEC`, counted as it made them.
        let exec_replies = command == Some(Command::Exec) && response.is_array();
        // TODO(#12): replies made while subscribed are left to the subscriber's outbox here, so if
        // a later `UNSUBSCRIBE` drops it, a new subscription in the same batch is not charged for
        // them (see the TODO in `handle_unsubscribe`).
        if !exec_replies && self.subscriber.is_none() {
            self.unheld_reply_bytes += response.encoded_len(self.client.proto());
        }
        self.held.push((response, mark, self.client.proto()));
    }

    /// Wait while `CLIENT PAUSE` holds the command, as Redis postpones the
    /// client: the requests it sent after wait too. Return whether the
    /// client is still connected. A subscriber is still held to its output
    /// limit meanwhile, as Redis checks it while clients are paused.
    pub(super) async fn wait_for_pause(&mut self, may_replicate: bool) -> bool {
        let clients = Rc::clone(&self.config.clients);
        self.client.set_blocked(Some(Blocked::Paused));
        let output = self.output.as_ref();
        let released = async {
            let limited = async {
                match output {
                    Some(output) => output.closed().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = clients.until_released(may_replicate) => true,
                () = limited => false,
            }
        };
        let waited =
            waiting::unless_closed(&mut self.conn, &mut self.hung_up, None, None, released).await;
        self.client.set_blocked(None);
        match waited {
            // Without a client to unblock, only the pause ends the wait.
            Ok(Waited::Done(true) | Waited::Unblocked(_)) => true,
            Ok(Waited::Done(false)) => {
                // As Redis frees the client, without what it owes.
                let _ = self.forward_messages(&Event::Closed);
                false
            }
            Err(_) => false,
        }
    }

    /// Run a command of Redis' `connection` group.
    pub(super) fn connection_command(
        &mut self,
        command: ConnectionCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            ConnectionCommand::Auth => self.handle_auth(call.request.name(), args)?.into(),
            ConnectionCommand::Client => self.handle_client(args)?,
            ConnectionCommand::Echo => handle_echo(args)?.into(),
            ConnectionCommand::Hello => self.handle_hello(call.request.name(), args)?.into(),
            ConnectionCommand::Ping => self.handle_ping(args)?.into(),
            ConnectionCommand::Quit => {
                // As Redis' `quitCommand`: the reply goes, then the
                // connection closes.
                self.close_after_reply();
                Response::Static(b"+OK\r\n")
            }
            ConnectionCommand::Reset => self.handle_reset(),
            ConnectionCommand::Select => {
                self.handle_select(args)?;
                Response::Static(b"+OK\r\n")
            }
        })
    }

    // AUTH [username] password
    fn handle_auth(&mut self, name: &[u8], args: &[Bytes]) -> Result<Value> {
        let (username, password) = match args {
            [password] => (&b"default"[..], password),
            [username, password] => (&username[..], password),
            _ => bail!(RedisError::SyntaxError),
        };
        if args.len() == 1 && self.config.acl.default_user().borrow().nopass() {
            bail!(
                "ERR AUTH <password> called without any password configured for the \
                 default user. Are you sure your configuration is correct?"
            )
        }
        self.authenticate(name, username, password)?;
        Ok(Value::String("OK".into()))
    }

    // PING [message]
    fn handle_ping(&self, args: &[Bytes]) -> Result<Value> {
        if args.len() > 1 {
            bail!(RedisError::InvalidArgument)
        }
        let message = args.first().map(|msg| Value::BufBulk(msg.to_vec()));
        // As Redis, only to a RESP2 client, which can get no push.
        if self.subscriber.is_some() && self.client.proto() == Proto::Resp2 {
            let pong = Value::Bulk("pong".into());
            Ok(Value::Array(vec![
                pong,
                message.unwrap_or(Value::Bulk(String::new())),
            ]))
        } else {
            Ok(message.unwrap_or(Value::String("PONG".into())))
        }
    }
}

impl Server {
    /// Whether the client may not run `command` while subscribed: as
    /// Redis, a RESP2 client, which cannot tell messages from replies, may
    /// run only a few.
    pub(super) fn refused_when_subscribed(&self, command: Command) -> bool {
        self.subscriber.is_some()
            && self.client.proto() == Proto::Resp2
            && !allowed_when_subscribed(command)
    }
}

/// Whether a subscribed RESP2 client may run `command`, as Redis allows.
fn allowed_when_subscribed(command: Command) -> bool {
    matches!(
        command,
        Command::Subscribe | Command::Unsubscribe | Command::Ping | Command::Quit | Command::Reset
    )
}

/// The command's full name as Redis' `lastcmd` holds it, such as
/// `client|list`, or `None` for a command or subcommand Redis lacks.
pub(in crate::network) fn full_name(
    command: Option<Command>,
    args: &[Bytes],
) -> Option<&'static str> {
    let command = command?;
    match args.first() {
        Some(sub) if command.has_subcommands() => command.subcommand(sub).map(|s| s.name),
        _ => Some(command.spec().name),
    }
}

/// Redis' reply to a `CLIENT` subcommand, named as the client typed it,
/// given more arguments than it takes.
fn wrong_arguments(subcommand: &[u8]) -> String {
    format!(
        "ERR unknown subcommand or wrong number of arguments for '{}'. Try CLIENT HELP.",
        error_text(subcommand)
    )
}

/// The commands Redis flags `MAY_REPLICATE`, a flag `COMMAND INFO` does
/// not show, so the generated table lacks it.
const MAY_REPLICATE: &[&str] = &["eval", "evalsha", "fcall", "pfcount", "publish", "spublish"];

/// Whether Redis flags the command, or its subcommand, as one that writes
/// or may replicate, which a `CLIENT PAUSE WRITE` holds.
pub(in crate::network) fn may_replicate(command: Command, args: &[Bytes]) -> bool {
    let spec = args
        .first()
        .filter(|_| command.has_subcommands())
        .and_then(|sub| command.subcommand(sub))
        .unwrap_or_else(|| command.spec());
    spec.has_flag("write") || MAY_REPLICATE.contains(&spec.name)
}

/// What a client filter in `CLIENT KILL` matches.
#[derive(Default)]
struct KillFilter<'a> {
    addr: Option<&'a [u8]>,
    laddr: Option<&'a [u8]>,
    kind: Option<ClientType>,
    id: Option<u64>,
    max_age: Option<u64>,
    /// The user `USER` names. Every client here is the default user, as
    /// `ACL WHOAMI` says, but for a replica's leader link, which runs as
    /// none, as Redis' master client.
    user: Option<&'a [u8]>,
    skipme: bool,
}

impl KillFilter<'_> {
    fn matches(&self, client: &Client) -> bool {
        let peer = client.peer();
        self.addr.is_none_or(|addr| addr == peer.addr.as_bytes())
            && self
                .laddr
                .is_none_or(|laddr| laddr == peer.laddr.as_bytes())
            && self.kind.is_none_or(|kind| kind == client.client_type())
            && self.id.is_none_or(|id| id == client.id)
            && self
                .user
                .is_none_or(|user| user == client.user_name().as_bytes())
            && self.max_age.is_none_or(|age| client.age_secs() >= age)
    }
}

/// `ON` or `OFF`, without regard to case.
fn on_off(arg: &[u8]) -> Result<bool> {
    if args::is_option(arg, b"on") {
        Ok(true)
    } else if args::is_option(arg, b"off") {
        Ok(false)
    } else {
        bail!(RedisError::SyntaxError)
    }
}

// CLIENT SETINFO LIB-NAME|LIB-VER value
fn client_setinfo(client: &Client, attr: &[u8], value: &[u8]) -> Result<()> {
    let ver = if args::is_option(attr, b"lib-name") {
        false
    } else if args::is_option(attr, b"lib-ver") {
        true
    } else {
        bail!("ERR Unrecognized option '{}'", error_text(attr))
    };
    if !clients::valid_attr(value) {
        bail!(
            "ERR {} cannot contain spaces, newlines or special characters.",
            error_text(attr)
        )
    }
    // Printable ASCII, so UTF-8.
    client.set_lib(ver, &String::from_utf8_lossy(value));
    Ok(())
}

/// `CLIENT CACHING YES|NO`.
fn client_caching(tracking: &mut Tracking, arg: &[u8]) -> Result<()> {
    if !tracking.on {
        bail!(
            "ERR CLIENT CACHING can be called only when the client is in tracking mode with \
             OPTIN or OPTOUT mode enabled"
        )
    }
    if args::is_option(arg, b"yes") {
        if !tracking.optin {
            bail!("ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.")
        }
    } else if args::is_option(arg, b"no") {
        if !tracking.optout {
            bail!("ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.")
        }
    } else {
        bail!(RedisError::SyntaxError)
    }
    tracking.caching = true;
    Ok(())
}

/// `CLIENT TRACKINGINFO`'s map.
fn tracking_info(tracking: &Tracking) -> Value {
    let bulk = |s: &str| Value::Bulk(s.to_owned());
    let mut flags = vec![bulk(if tracking.on { "on" } else { "off" })];
    if tracking.bcast {
        flags.push(bulk("bcast"));
    }
    if tracking.optin {
        flags.push(bulk("optin"));
        if tracking.caching {
            flags.push(bulk("caching-yes"));
        }
    }
    if tracking.optout {
        flags.push(bulk("optout"));
        if tracking.caching {
            flags.push(bulk("caching-no"));
        }
    }
    if tracking.noloop {
        flags.push(bulk("noloop"));
    }
    if tracking.broken_redirect {
        flags.push(bulk("broken_redirect"));
    }
    let redirect = if tracking.on { tracking.redirect } else { -1 };
    let prefixes = tracking
        .prefixes
        .iter()
        .map(|p| Value::BufBulk(p.clone()))
        .collect();
    Value::Map(vec![
        bulk("flags"),
        Value::Set(flags),
        bulk("redirect"),
        Value::Integer(redirect),
        bulk("prefixes"),
        Value::Array(prefixes),
    ])
}

/// Refuse `BCAST` prefixes that overlap those the client has or each
/// other, as Redis' `checkPrefixCollisionsOrReply`: two overlap if one
/// starts the other.
fn check_prefixes(existing: &std::collections::BTreeSet<Vec<u8>>, new: &[&[u8]]) -> Result<()> {
    let overlap = |a: &[u8], b: &[u8]| a.starts_with(b) || b.starts_with(a);
    for (i, prefix) in new.iter().enumerate() {
        if let Some(old) = existing.iter().find(|old| overlap(old, prefix)) {
            bail!(
                "ERR Prefix '{}' overlaps with an existing prefix '{}'. Prefixes for a single \
                 client must not overlap.",
                error_text(prefix),
                error_text(old)
            )
        }
        if let Some(other) = new[i + 1..].iter().find(|other| overlap(other, prefix)) {
            bail!(
                "ERR Prefix '{}' overlaps with another provided prefix '{}'. Prefixes for a \
                 single client must not overlap.",
                error_text(prefix),
                error_text(other)
            )
        }
    }
    Ok(())
}

/// A client name that `CLIENT SETNAME` or `HELLO SETNAME` may set.
pub(super) fn valid_name(name: &[u8]) -> Result<&str> {
    if !clients::valid_attr(name) {
        bail!("ERR Client names cannot contain spaces, newlines or special characters.")
    }
    // Printable ASCII, so UTF-8.
    Ok(std::str::from_utf8(name)?)
}

fn parse_type(name: &[u8]) -> Result<ClientType> {
    ClientType::parse(name).ok_or_else(|| anyhow!("ERR Unknown client type '{}'", error_text(name)))
}

/// A whole number as Redis' `string2ll` reads one.
pub(super) fn parse_ll(arg: &[u8]) -> Option<i64> {
    std::str::from_utf8(arg).ok().and_then(data::string2ll)
}

fn id_reply(id: u64) -> i64 {
    i64::try_from(id).unwrap_or(i64::MAX)
}

/// When a `CLIENT PAUSE` of `timeout` milliseconds ends, read as Redis'
/// `getTimeoutFromObjectOrReply`, which adds it to the Unix time in
/// milliseconds: `None` if that is too far for this clock.
fn pause_end(timeout: &[u8]) -> Result<Option<Instant>> {
    let ms = parse_ll(timeout).ok_or(RedisError::TimeoutNotInteger)?;
    if ms < 0 {
        bail!(RedisError::NegativeTimeout)
    }
    let now_ms = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    if ms > i64::MAX - now_ms {
        bail!(RedisError::TimeoutOutOfRange)
    }
    let ms = u64::try_from(ms).unwrap_or_default();
    Ok(Instant::now().checked_add(Duration::from_millis(ms)))
}

/// Client text quoted in an error, as Redis' `%s` in
/// `addReplyErrorFormat`, which turns line breaks into spaces.
fn error_text(text: &[u8]) -> String {
    String::from_utf8_lossy(text).replace(['\r', '\n'], " ")
}

fn handle_echo(args: &[Bytes]) -> Result<Value> {
    args.exact_len(1)?;
    Ok(Value::BufBulk(args[0].to_vec()))
}

/// Apply a write of Redis' `connection` group from the AOF or the leader:
/// `false` for a command of the group that is not a write.
pub(super) fn replay<S: StoreCommands + ?Sized>(
    store: &S,
    command: ConnectionCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        // As Redis' AOF load and master client run it.
        ConnectionCommand::Select => store.handle_select(args)?,
        _ => return Ok(false),
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_overlap_when_one_starts_another() {
        let existing = std::collections::BTreeSet::from([b"user:".to_vec()]);
        let err = check_prefixes(&existing, &[b"user:1"]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "ERR Prefix 'user:1' overlaps with an existing prefix 'user:'. Prefixes for a \
             single client must not overlap."
        );
        let err = check_prefixes(&existing, &[b"a", b"ab"]).unwrap_err();
        assert!(err
            .to_string()
            .starts_with("ERR Prefix 'a' overlaps with another provided prefix 'ab'."));
        assert!(check_prefixes(&existing, &[b"a", b"b"]).is_ok());
    }

    #[test]
    fn pause_timeouts_read_as_redis_reads_them() {
        assert!(pause_end(b"0").unwrap().is_some());
        assert_eq!(
            pause_end(b"-1").unwrap_err().to_string(),
            "ERR timeout is negative"
        );
        assert_eq!(
            pause_end(b"1.5").unwrap_err().to_string(),
            "ERR timeout is not an integer or out of range"
        );
        assert_eq!(
            pause_end(i64::MAX.to_string().as_bytes())
                .unwrap_err()
                .to_string(),
            "ERR timeout is out of range"
        );
    }

    #[test]
    fn full_names_follow_redis_lookup() {
        let args = |words: &[&'static str]| -> Vec<Bytes> {
            words
                .iter()
                .map(|w| Bytes::from_static(w.as_bytes()))
                .collect()
        };
        assert_eq!(
            full_name(Some(Command::Client), &args(&["LIST"])),
            Some("client|list")
        );
        assert_eq!(full_name(Some(Command::Client), &args(&[])), Some("client"));
        assert_eq!(full_name(Some(Command::Client), &args(&["nope"])), None);
        assert_eq!(full_name(Some(Command::Get), &args(&["k"])), Some("get"));
        assert_eq!(full_name(None, &args(&[])), None);
    }

    #[test]
    fn write_pauses_hold_writes_and_publish() {
        let none: Vec<Bytes> = Vec::new();
        assert!(may_replicate(Command::Set, &none));
        assert!(may_replicate(Command::Publish, &none));
        assert!(!may_replicate(Command::Get, &none));
        assert!(!may_replicate(
            Command::Client,
            &[Bytes::from_static(b"pause")]
        ));
    }

    #[test]
    fn tracking_info_lists_flags_as_redis() {
        let tracking = Tracking {
            on: true,
            optin: true,
            caching: true,
            noloop: true,
            redirect: 7,
            ..Tracking::default()
        };
        let Value::Map(fields) = tracking_info(&tracking) else {
            panic!()
        };
        let flags = Value::Set(
            ["on", "optin", "caching-yes", "noloop"]
                .map(|f| Value::Bulk(f.into()))
                .to_vec(),
        );
        assert_eq!(fields[1], flags);
        assert_eq!(fields[3], Value::Integer(7));
    }
}
