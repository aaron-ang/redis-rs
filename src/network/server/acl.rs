//! `ACL`, and the ACL checks every command passes before it runs, as
//! Redis' `aclCommand` and `ACLCheckAllPerm`. The users and their rules
//! are in `crate::acl`.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Result};
use bytes::Bytes;

use crate::acl::{
    self, Access, ChannelAccess, Denial, KeyAccess, LogContext, LogEntry, LogReason, Reason,
    UserRef, CATEGORIES,
};
use crate::commands::{self, CommandSpec};
use crate::fpconv;
use crate::network;
use crate::network::aof;
use crate::network::args;
use crate::network::command;
use crate::network::request::Request;
use crate::network::resp::Value;
use crate::network::server;
use crate::network::settings;
use crate::types::Command;

use super::connection_commands;
use super::{ClientMode, Server};

/// `ACL HELP`'s lines, as Redis has them.
const HELP: &[&str] = &[
    "CAT [<category>]",
    "    List all commands that belong to <category>, or all command categories",
    "    when no category is specified.",
    "DELUSER <username> [<username> ...]",
    "    Delete a list of users.",
    "DRYRUN <username> <command> [<arg> ...]",
    "    Returns whether the user can execute the given command without executing the command.",
    "GETUSER <username>",
    "    Get the user's details.",
    "GENPASS [<bits>]",
    "    Generate a secure 256-bit user password. The optional `bits` argument can",
    "    be used to specify a different size.",
    "LIST",
    "    Show users details in config file format.",
    "LOAD",
    "    Reload users from the ACL file.",
    "LOG [<count> | RESET]",
    "    Show the ACL log entries.",
    "SAVE",
    "    Save the current config to the ACL file.",
    "SETUSER <username> <attribute> [<attribute> ...]",
    "    Create or modify a user with the specified attributes.",
    "USERS",
    "    List all the registered usernames.",
    "WHOAMI",
    "    Return the current connection username.",
];

/// The longest password `ACL GENPASS` makes, in bits.
const GENPASS_MAX_BITS: i64 = 4096;

/// Unix milliseconds now.
fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// What the command in `argv`, the full command with its name, would do,
/// for the ACL checks: its keys as its key specs find them, as Redis'
/// `getKeysFromCommandWithSpecs`, and its channels, as its
/// `getChannelsFromCommand`.
fn access<'a>(spec: &CommandSpec, argv: &'a [Bytes]) -> Access<'a> {
    let keys = command::find_keys(spec, argv)
        .into_iter()
        .map(|(pos, flags)| {
            let mut perms = 0;
            if flags.contains(&"access") {
                perms |= acl::READ;
            }
            if flags
                .iter()
                .any(|f| matches!(*f, "insert" | "delete" | "update"))
            {
                perms |= acl::WRITE;
            }
            KeyAccess {
                pos,
                name: &argv[pos],
                flags: perms,
            }
        })
        .collect();
    let (channels, pattern) = match spec.name {
        "subscribe" | "ssubscribe" => (1..argv.len(), false),
        "psubscribe" => (1..argv.len(), true),
        "publish" | "spublish" => (1..argv.len().min(2), false),
        _ => (0..0, false),
    };
    let channels = channels
        .map(|pos| ChannelAccess {
            pos,
            name: &argv[pos],
            pattern,
        })
        .collect();
    // Past the command, and its subcommand if it is one.
    let first = if spec.name.contains('|') { 2 } else { 1 };
    Access {
        index: acl::command_index(spec.name.as_bytes()),
        no_auth: spec.has_flag("no_auth"),
        firstarg: argv.get(first).map(|arg| &arg[..]),
        keys,
        channels,
    }
}

/// The refusal of `user` to run the command in `argv`, if it refuses.
fn denial(user: &UserRef, spec: &CommandSpec, argv: &[Bytes]) -> Option<Denial> {
    let user = user.borrow();
    if user.unrestricted() {
        return None;
    }
    user.check(&access(spec, argv)).err()
}

impl Server {
    /// The user named `name`, if any: names are UTF-8.
    fn find_user(&self, name: &[u8]) -> Option<UserRef> {
        std::str::from_utf8(name)
            .ok()
            .and_then(|name| self.config.acl.user(name))
    }

    /// Remove the user named `name`, if any.
    fn find_remove(&self, name: &[u8]) -> Option<UserRef> {
        std::str::from_utf8(name)
            .ok()
            .and_then(|name| self.config.acl.remove(name))
    }

    /// Whether the client's ACL user refuses the command, as Redis'
    /// `ACLCheckAllPerm`, without noting it.
    pub(super) fn acl_denies(&self, command: Command, request: &Request) -> bool {
        self.client.user().is_some_and(|user| {
            denial(
                &user,
                server::running_spec(command, request.args()),
                request.argv(),
            )
            .is_some()
        })
    }

    /// The error for a command the client's ACL user refuses, noted in the
    /// ACL log, as Redis' `processCommand` does, or, for one `EXEC` runs,
    /// its `execCommand`.
    pub(super) fn acl_refusal(&self, command: Command, request: &Request) -> Option<anyhow::Error> {
        let user = self.client.user()?;
        let spec = server::running_spec(command, request.args());
        let argv = request.argv();
        let denial = denial(&user, spec, argv)?;
        let object = match denial.reason {
            Reason::Command => spec.name.as_bytes(),
            Reason::Key | Reason::Channel => &argv[denial.pos][..],
        };
        let name = user.borrow().name.clone();
        self.log_acl(denial.reason.into(), object, name.as_bytes());
        if self.in_exec {
            return Some(anyhow!(acl::exec_denial_message(denial.reason)));
        }
        let message = acl::denial_message(denial, &name, spec.name);
        Some(anyhow!("NOPERM {message}"))
    }

    /// Note a refusal in the ACL log, with this client's `CLIENT INFO`.
    pub(super) fn log_acl(&self, reason: LogReason, object: &[u8], username: &[u8]) {
        // As Redis' `CLIENT_MULTI`, which a client keeps while `EXEC` runs.
        let context = if self.in_exec || matches!(self.mode, ClientMode::Transaction { .. }) {
            LogContext::Multi
        } else {
            LogContext::Toplevel
        };
        let now = unix_ms();
        self.config.acl.log(LogEntry {
            count: 1,
            reason,
            context,
            object: object.to_vec(),
            username: username.to_vec(),
            ctime: now,
            client_info: self.client.info_line(),
            entry_id: 0,
            created: now,
        });
    }

    /// Authenticate as `username`, as Redis' `ACLAuthenticateUser`. A
    /// failure is noted in the ACL log, for `object`, the command as the
    /// client named it.
    ///
    /// # Errors
    /// `WRONGPASS` if the user does not exist or is off, or the password is
    /// wrong.
    pub(super) fn authenticate(
        &mut self,
        object: &[u8],
        username: &[u8],
        password: &[u8],
    ) -> Result<()> {
        let user = self
            .find_user(username)
            .filter(|user| user.borrow().check_password(password));
        let Some(user) = user else {
            self.log_acl(LogReason::Auth, object, username);
            bail!("WRONGPASS invalid username-password pair or user is disabled.")
        };
        self.authenticated = true;
        self.client.set_user(Some(user));
        Ok(())
    }

    /// Close the clients authenticated as `user`, as Redis'
    /// `deauthenticateAndCloseClient`: this one once its reply is sent.
    fn close_clients_of(&mut self, user: &UserRef, only: impl Fn(&super::Client) -> bool) {
        let default = self.config.acl.default_user();
        for client in self.config.clients.all() {
            let theirs = client.user().is_some_and(|u| Rc::ptr_eq(&u, user));
            if !theirs || !only(&client) {
                continue;
            }
            client.set_user(Some(Rc::clone(&default)));
            if client.id == self.client.id {
                self.authenticated = false;
                self.close_after_reply();
            } else {
                client.kill();
            }
        }
    }

    // ACL <subcommand> [<arg> ...]
    pub(super) fn handle_acl(&mut self, args: &[Bytes]) -> Result<Value> {
        let rest = &args[1..];
        let sub = args[0].to_ascii_lowercase();
        Ok(match (sub.as_slice(), rest.len()) {
            (b"setuser", 1..) => self.acl_setuser(rest)?,
            (b"deluser", 1..) => self.acl_deluser(rest)?,
            (b"getuser", 1) => self.acl_getuser(&rest[0]),
            (b"list", 0) => Value::Array(
                self.config
                    .acl
                    .users()
                    .iter()
                    .map(|user| {
                        let user = user.borrow();
                        let mut line = format!("user {} ", user.name).into_bytes();
                        line.extend(user.describe());
                        Value::BufBulk(line)
                    })
                    .collect(),
            ),
            (b"users", 0) => Value::Array(
                self.config
                    .acl
                    .names()
                    .into_iter()
                    .map(Value::Bulk)
                    .collect(),
            ),
            (b"whoami", 0) => match self.client.user() {
                Some(user) => Value::Bulk(user.borrow().name.clone()),
                None => Value::Null,
            },
            // As Redis without an `aclfile`.
            (b"load" | b"save", _) if self.config.aclfile.is_empty() => bail!(
                "ERR This Redis instance is not configured to use an ACL file. You may want to \
                 specify users via the ACL SETUSER command and then issue a CONFIG REWRITE \
                 (assuming you have a Redis configuration file set) in order to store users in \
                 the Redis configuration."
            ),
            (b"load", 0) => self.acl_load()?,
            (b"save", 0) => self.acl_save()?,
            (b"cat", 0) => Value::Array(
                CATEGORIES
                    .iter()
                    .map(|c| Value::Bulk((*c).to_owned()))
                    .collect(),
            ),
            (b"cat", 1) => acl_cat(&rest[0])?,
            (b"genpass", 0 | 1) => acl_genpass(rest.first())?,
            (b"log", 0 | 1) => self.acl_log(rest.first())?,
            (b"dryrun", 2..) => self.acl_dryrun(rest)?,
            (b"help", 0) => settings::help_reply("ACL", HELP),
            _ => bail!(
                "ERR unknown subcommand or wrong number of arguments for '{}'. Try ACL HELP.",
                settings::one_line(&args[0])
            ),
        })
    }

    // ACL LOAD
    /// As Redis' `ACLLoadFromFile`: all the file's users or, on any error,
    /// none. The clients of users gone are closed, as are subscribers
    /// whose users no longer allow their subscriptions.
    fn acl_load(&mut self) -> Result<Value> {
        let users = self
            .config
            .read_acl_file()
            .map_err(|e| anyhow!("ERR {}", e.replace(['\r', '\n'], " ")))?;
        let removed = self.config.acl.replace_all(users);
        for user in &removed {
            self.close_clients_of(user, |_| true);
        }
        for user in self.config.acl.users() {
            let Some(patterns) = user.borrow().channel_patterns() else {
                continue;
            };
            self.close_clients_of(&user, |client| {
                client
                    .channels()
                    .iter()
                    .any(|channel| !acl::subscription_allowed(&patterns, channel, false))
            });
        }
        Ok(Value::String("OK".into()))
    }

    // ACL SAVE
    /// As Redis' `ACLSaveToFile`: every user, in `ACL LIST`'s format, to a
    /// file renamed over the ACL file once synced.
    fn acl_save(&self) -> Result<Value> {
        let mut text = Vec::new();
        for user in self.config.acl.users() {
            let user = user.borrow();
            text.extend_from_slice(format!("user {} ", user.name).as_bytes());
            text.extend(user.describe());
            text.push(b'\n');
        }
        if let Err(reason) = save_acl_file(&self.config.aclfile_path(), &text) {
            eprintln!("{reason}");
            bail!(
                "ERR There was an error trying to save the ACLs. Please check the server logs \
                 for more information"
            )
        }
        Ok(Value::String("OK".into()))
    }

    // ACL SETUSER username [rule ...]
    fn acl_setuser(&mut self, args: &[Bytes]) -> Result<Value> {
        let name = &args[0];
        if acl::has_spaces(name) {
            bail!("ERR Usernames can't contain spaces or null characters")
        }
        // Kept as text here, where Redis takes any bytes but spaces and
        // NULs.
        let Ok(name) = String::from_utf8(name.to_vec()) else {
            bail!("ERR Usernames must be valid UTF-8")
        };
        let existing = self.config.acl.user(&name);
        let rules: Vec<&[u8]> = args[1..].iter().map(|arg| &arg[..]).collect();
        let changed = {
            let current = existing.as_ref().map(|user| user.borrow());
            acl::set_user(current.as_deref(), &name, &rules)
                .map_err(|e| anyhow!("ERR {}", e.replace(['\r', '\n'], " ")))?
        };
        // As Redis' `ACLKillPubsubClientsIfNeeded`: a subscriber the new
        // rules no longer allow a subscription of is closed.
        if let Some(existing) = &existing {
            let revoked = changed.revoked_channels(&existing.borrow());
            if let Some(upcoming) = revoked {
                self.close_clients_of(existing, |client| {
                    client
                        .channels()
                        .iter()
                        .any(|channel| !acl::subscription_allowed(&upcoming, channel, false))
                });
            }
        }
        self.config.acl.store(changed);
        Ok(Value::String("OK".into()))
    }

    // ACL DELUSER username [username ...]
    fn acl_deluser(&mut self, names: &[Bytes]) -> Result<Value> {
        if names.iter().any(|name| &name[..] == b"default") {
            bail!("ERR The 'default' user cannot be removed")
        }
        let mut deleted = 0;
        for name in names {
            let removed = self.find_remove(name);
            if let Some(user) = removed {
                self.close_clients_of(&user, |_| true);
                deleted += 1;
            }
        }
        Ok(Value::Integer(deleted))
    }

    // ACL GETUSER username
    fn acl_getuser(&self, name: &[u8]) -> Value {
        let Some(user) = self.find_user(name) else {
            return Value::Null;
        };
        let user = user.borrow();
        let field = |name: &str| Value::Bulk(name.to_owned());
        let describe = |(commands, keys, channels): (String, Vec<u8>, Vec<u8>)| {
            vec![
                field("commands"),
                Value::Bulk(commands),
                field("keys"),
                Value::BufBulk(keys),
                field("channels"),
                Value::BufBulk(channels),
            ]
        };
        let mut selectors = user.selector_descriptions();
        let mut reply = vec![
            field("flags"),
            Value::Set(user.flags().map(field).collect()),
            field("passwords"),
            Value::Array(user.passwords().iter().map(|p| field(p)).collect()),
        ];
        reply.extend(describe(selectors.next().expect("a root selector")));
        reply.push(field("selectors"));
        reply.push(Value::Array(
            selectors.map(|s| Value::Map(describe(s))).collect(),
        ));
        Value::Map(reply)
    }

    // ACL LOG [count | RESET]
    fn acl_log(&self, arg: Option<&Bytes>) -> Result<Value> {
        let mut count = 10;
        if let Some(arg) = arg {
            if arg.eq_ignore_ascii_case(b"reset") {
                self.config.acl.reset_log();
                return Ok(Value::String("OK".into()));
            }
            let n = connection_commands::parse_ll(arg)
                .ok_or_else(|| anyhow!("ERR value is not an integer or out of range"))?;
            count = usize::try_from(n).unwrap_or(0);
        }
        let now = unix_ms();
        let field = |name: &str| Value::Bulk(name.to_owned());
        let int = |n: u64| Value::Integer(i64::try_from(n).unwrap_or(i64::MAX));
        Ok(Value::Array(
            self.config
                .acl
                .log_entries(count)
                .into_iter()
                .map(|entry| {
                    #[allow(clippy::cast_precision_loss)] // Milliseconds as Redis' double.
                    let age = now.saturating_sub(entry.ctime) as f64 / 1000.0;
                    Value::Map(vec![
                        field("count"),
                        int(entry.count),
                        field("reason"),
                        field(entry.reason.name()),
                        field("context"),
                        field(entry.context.name()),
                        field("object"),
                        Value::BufBulk(entry.object),
                        field("username"),
                        Value::BufBulk(entry.username),
                        field("age-seconds"),
                        Value::Double(fpconv::d2string(age)),
                        field("client-info"),
                        Value::Bulk(entry.client_info),
                        field("entry-id"),
                        int(entry.entry_id),
                        field("timestamp-created"),
                        int(entry.created),
                        field("timestamp-last-updated"),
                        int(entry.ctime),
                    ])
                })
                .collect(),
        ))
    }

    // ACL DRYRUN username command [arg ...]
    fn acl_dryrun(&self, args: &[Bytes]) -> Result<Value> {
        let username = &args[0];
        let Some(user) = self.find_user(username) else {
            bail!("ERR User '{}' not found", settings::one_line(username))
        };
        let words = &args[1..];
        let not_found = || anyhow!("ERR Command '{}' not found", settings::one_line(&words[0]));
        let command = commands::parse_command(&words[0]).ok_or_else(not_found)?;
        let spec = match words.get(1) {
            Some(sub) if command.has_subcommands() => {
                command.subcommand(sub).ok_or_else(not_found)?
            }
            _ => command.spec(),
        };
        if args::check_arity(command, &words[1..]).is_err() {
            bail!("ERR wrong number of arguments for '{}' command", spec.name)
        }
        Ok(match denial(&user, spec, words) {
            None => Value::String("OK".into()),
            Some(denial) => {
                let user = user.borrow();
                let object = match denial.reason {
                    Reason::Command => &[][..],
                    Reason::Key | Reason::Channel => &words[denial.pos][..],
                };
                Value::BufBulk(acl::dryrun_message(denial, &user.name, spec.name, object))
            }
        })
    }
}

/// Write `text` to a new file beside `path`, then rename it over `path`,
/// each synced, as Redis' `ACLSaveToFile`; the new file is removed on a
/// failure.
///
/// # Errors
/// Redis' log line for the step that failed.
fn save_acl_file(path: &Path, text: &[u8]) -> std::result::Result<(), String> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(format!(".tmp-{}-{}", std::process::id(), unix_ms()));
    let tmp = PathBuf::from(tmp);
    let saved = write_and_rename(&tmp, path, text);
    if saved.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    saved
}

fn write_and_rename(tmp: &Path, path: &Path, text: &[u8]) -> std::result::Result<(), String> {
    let step =
        |what: &'static str| move |e: io::Error| format!("{what}: {}", network::strerror(&e));
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o644)
        .open(tmp)
        .map_err(step("Opening temp ACL file for ACL SAVE"))?;
    file.write_all(text)
        .map_err(step("Writing ACL file for ACL SAVE"))?;
    file.sync_all()
        .map_err(step("Syncing ACL file for ACL SAVE"))?;
    drop(file);
    fs::rename(tmp, path).map_err(step("Renaming ACL file for ACL SAVE"))?;
    let dir = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    aof::sync_dir(dir).map_err(step("Syncing ACL directory for ACL SAVE"))
}

// ACL CAT category
fn acl_cat(name: &[u8]) -> Result<Value> {
    let Some(category) = CATEGORIES
        .iter()
        .find(|c| name.eq_ignore_ascii_case(c.as_bytes()))
    else {
        let name = String::from_utf8_lossy(name);
        let name: String = name.chars().take(128).collect();
        bail!("ERR Unknown category '{}'", name.replace(['\r', '\n'], " "))
    };
    Ok(Value::Array(
        commands::acl_commands()
            .iter()
            .filter(|(_, categories)| categories.contains(category))
            .map(|(name, _)| Value::Bulk((*name).to_owned()))
            .collect(),
    ))
}

// ACL GENPASS [bits]
fn acl_genpass(bits: Option<&Bytes>) -> Result<Value> {
    let bits = match bits {
        Some(bits) => connection_commands::parse_ll(bits)
            .ok_or_else(|| anyhow!("ERR value is not an integer or out of range"))?,
        None => 256,
    };
    if bits <= 0 || bits > GENPASS_MAX_BITS {
        bail!(
            "ERR ACL GENPASS argument must be the number of bits for the output password, a \
             positive number up to {GENPASS_MAX_BITS}"
        )
    }
    Ok(Value::Bulk(acl::random_hex(
        usize::try_from(bits).unwrap_or_default(),
    )))
}
