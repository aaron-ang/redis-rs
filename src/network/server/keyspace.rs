//! The keyspace commands, Redis' `generic` group, as its `db.c`,
//! `expire.c` and `object.c` run them.

use std::borrow::Cow;

use anyhow::{bail, Context, Result};
use bytes::Bytes;

use crate::commands::KeyspaceCommand;
use crate::data;
use crate::network::args::{self, Args};
use crate::network::dump::{self, Propagate};
use crate::network::expire::{self, ExpireOutcome};
use crate::network::migrate;
use crate::network::resp::Value;
use crate::network::server;
use crate::network::sort;
use crate::types::{self, Command, RedisError};

use super::{waiting, Call, Response, Server, StoreCommands};

impl Server {
    /// Run a command of Redis' `generic` group.
    // One arm per command: it grows with each command, not in complexity.
    #[allow(clippy::too_many_lines)]
    pub(super) fn keyspace_command(
        &mut self,
        command: KeyspaceCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            KeyspaceCommand::Bless => {
                let (reply, changed) = self.handle_bless(args)?;
                // As in Redis, only a change counts as a write.
                if !changed {
                    call.propagate = None;
                }
                reply.into()
            }
            KeyspaceCommand::Copy => {
                let (reply, copied) = self.handle_copy(args)?;
                if !copied {
                    call.propagate = None;
                }
                reply.into()
            }
            KeyspaceCommand::Del | KeyspaceCommand::Unlink => {
                let reply = self.handle_del(args)?;
                // As in Redis, a write that changed nothing is not propagated.
                if matches!(reply, Value::Integer(0)) {
                    call.propagate = None;
                }
                reply.into()
            }
            KeyspaceCommand::Dump => dump::handle_dump(self.store(), args)?.into(),
            KeyspaceCommand::Exists | KeyspaceCommand::Touch => self
                .handle_exists(args, command == KeyspaceCommand::Touch)?
                .into(),
            KeyspaceCommand::Expire
            | KeyspaceCommand::ExpireAt
            | KeyspaceCommand::PExpire
            | KeyspaceCommand::PExpireAt => {
                // As Redis' `checkAlreadyExpired`, only a leader
                // deletes a key whose time has passed.
                let delete_past = self.config.role.is_leader();
                match expire::expire(self.store(), call.command, args, delete_past)? {
                    ExpireOutcome::Unchanged => {
                        call.propagate = None;
                        Value::Integer(0).into()
                    }
                    ExpireOutcome::Deleted => {
                        let key = args.key(0)?;
                        call.propagate = Some(Cow::Owned(server::del_frame([key])));
                        Value::Integer(1).into()
                    }
                    ExpireOutcome::Set(when) => {
                        // A relative time would restart when replayed.
                        if command != KeyspaceCommand::PExpireAt {
                            call.propagate = Some(Cow::Owned(expire::pexpireat_frame(args, when)));
                        }
                        Value::Integer(1).into()
                    }
                }
            }
            KeyspaceCommand::ExpireTime => {
                Value::Integer(expire::ttl(self.store(), args.key(0)?, false, true)).into()
            }
            KeyspaceCommand::Keys => self.handle_keys(args)?.into(),
            KeyspaceCommand::Migrate => {
                let tls = self.config.tls.migrate_config();
                let migrated = migrate::handle_migrate(
                    self.store(),
                    args,
                    tls.as_ref().map(Option::as_ref).map_err(|&e| e),
                )?;
                // As Redis, the keys moved are propagated as deleted.
                call.propagate = (!migrated.deleted.is_empty())
                    .then(|| Cow::Owned(server::del_frame(&migrated.deleted)));
                migrated.reply.into()
            }
            KeyspaceCommand::Move => {
                let moved = self.handle_move(args)?;
                // As in Redis, a key not moved is not propagated.
                if !moved {
                    call.propagate = None;
                }
                Value::Integer(i64::from(moved)).into()
            }
            KeyspaceCommand::Object => self.handle_object(args)?.into(),
            KeyspaceCommand::Persist => {
                let removed = self.store().persist(args.key(0)?);
                if !removed {
                    call.propagate = None;
                }
                Value::Integer(removed.into()).into()
            }
            KeyspaceCommand::PExpireTime => {
                Value::Integer(expire::ttl(self.store(), args.key(0)?, true, true)).into()
            }
            KeyspaceCommand::PTtl => {
                Value::Integer(expire::ttl(self.store(), args.key(0)?, true, false)).into()
            }
            KeyspaceCommand::RandomKey => self
                .store()
                .random_key()
                .map_or(Value::Null, |key| Value::BufBulk(key.into()))
                .into(),
            KeyspaceCommand::Rename | KeyspaceCommand::RenameNx => {
                let (reply, moved) =
                    self.handle_rename(args, command == KeyspaceCommand::RenameNx)?;
                if !moved {
                    call.propagate = None;
                }
                reply.into()
            }
            KeyspaceCommand::Restore => {
                match dump::handle_restore(self.store(), args, false)? {
                    Propagate::AsSent => {}
                    Propagate::As(frame) => call.propagate = Some(Cow::Owned(frame)),
                    Propagate::Nothing => call.propagate = None,
                }
                Response::Static(b"+OK\r\n")
            }
            KeyspaceCommand::Scan => self.handle_scan(args)?.into(),
            KeyspaceCommand::Sort | KeyspaceCommand::SortRo => {
                let sorted =
                    sort::handle_sort(self.store(), args, command == KeyspaceCommand::SortRo)?;
                // Only a `STORE` that changed something is replayed.
                if !sorted.dirty {
                    call.propagate = None;
                }
                sorted.reply.into()
            }
            KeyspaceCommand::Ttl => {
                Value::Integer(expire::ttl(self.store(), args.key(0)?, false, false)).into()
            }
            KeyspaceCommand::Type => self.handle_type(args)?.into(),
            KeyspaceCommand::Wait => waiting::without_waiting(self.handle_wait(args))?.into(),
            KeyspaceCommand::WaitAof => waiting::without_waiting(self.handle_waitaof(args))?.into(),
        })
    }

    // EXISTS key [key ...]
    // EXISTS key [key ...], or with `touch` TOUCH key [key ...]
    fn handle_exists(&self, args: &[Bytes], touch: bool) -> Result<Value> {
        args.min_len(1)?;
        let keys = args.keys_from(0)?;
        let store = self.store();
        let found = if touch {
            store.touch(&keys)
        } else {
            store.exists(&keys)
        };
        Ok(Value::Integer(i64::try_from(found).unwrap_or(i64::MAX)))
    }

    // KEYS pattern
    fn handle_keys(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(1)?;
        let keys = self.store().keys(&args[0]);
        Ok(Value::Array(
            keys.into_iter()
                .map(|key| Value::BufBulk(key.into()))
                .collect(),
        ))
    }

    // OBJECT ENCODING | FREQ | IDLETIME | REFCOUNT key, or OBJECT HELP
    fn handle_object(&self, args: &[Bytes]) -> Result<Value> {
        let store = self.store();
        let subcommand = &args[0];
        if args::is_option(subcommand, b"help") && args.len() == 1 {
            return Ok(object_help());
        }
        let Some(key) = args.get(1).filter(|_| args.len() == 2) else {
            bail!(RedisError::UnknownSubcommand(
                types::quotable(subcommand),
                Command::Object
            ));
        };
        let key = args::arg_key(key);
        Ok(if args::is_option(subcommand, b"encoding") {
            store
                .object_encoding(key)
                .map_or(Value::Null, |encoding| Value::Bulk(encoding.to_owned()))
        } else if args::is_option(subcommand, b"idletime") {
            let Some(idle) = store.object_idletime(key) else {
                return Ok(Value::Null);
            };
            if store.lfu_policy() {
                bail!(
                    "ERR An LFU maxmemory policy is selected, idle time not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust."
                );
            }
            Value::Integer(i64::try_from(idle).unwrap_or(i64::MAX))
        } else if args::is_option(subcommand, b"refcount") {
            // Values are never shared between keys as Redis counts it.
            if store.object_exists(key) {
                Value::Integer(1)
            } else {
                Value::Null
            }
        } else if args::is_option(subcommand, b"freq") {
            match store.object_freq(key) {
                Ok(freq) => freq.map_or(Value::Null, |freq| Value::Integer(freq.into())),
                Err(()) => bail!(
                    "ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust."
                ),
            }
        } else {
            bail!(RedisError::UnknownSubcommand(
                types::quotable(subcommand),
                Command::Object
            ))
        })
    }

    // SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]
    fn handle_scan(&self, args: &[Bytes]) -> Result<Value> {
        let cursor = parse_cursor(&args[0]).ok_or_else(|| anyhow::anyhow!("ERR invalid cursor"))?;
        let mut count = 10;
        let mut pattern = None;
        let mut type_ = None;
        let mut i = 1;
        while i < args.len() {
            let option = &args[i];
            let value = args.get(i + 1);
            match value {
                Some(value) if args::is_option(option, b"count") => {
                    let n = std::str::from_utf8(value)
                        .ok()
                        .and_then(data::string2ll)
                        .ok_or(RedisError::InvalidInteger)?;
                    count = usize::try_from(n)
                        .ok()
                        .filter(|&n| n >= 1)
                        .ok_or(RedisError::SyntaxError)?;
                }
                // As Redis, `*` matches every key, so it filters nothing.
                Some(value) if args::is_option(option, b"match") => {
                    pattern = (&value[..] != b"*").then_some(&value[..]);
                }
                // Read up to a NUL, as Redis compares it as a C string. An
                // unknown type matches no key, as in Redis, nor does one
                // that is not even UTF-8.
                Some(value) if args::is_option(option, b"type") => {
                    let name = data::bytes_until_nul(value);
                    type_ = Some(String::from_utf8_lossy(name).to_ascii_lowercase());
                }
                _ if args::is_option(option, b"novalues") => {
                    bail!("ERR NOVALUES option can only be used in HSCAN")
                }
                _ => bail!(RedisError::SyntaxError),
            }
            i += 2;
        }
        let (next, keys) = self.store().scan(cursor, count, pattern, type_.as_deref());
        Ok(Value::Array(vec![
            Value::Bulk(next.to_string()),
            Value::Array(
                keys.into_iter()
                    .map(|key| Value::BufBulk(key.into()))
                    .collect(),
            ),
        ]))
    }

    // TYPE key
    fn handle_type(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(1)?;
        Ok(Value::String(self.store().type_(args.key(0)?)))
    }
}

/// The keyspace writes `Server`, `Follower` and the AOF load share.
trait KeyspaceWrites: StoreCommands {
    // BLESS SET | CLEAR key NO-EVICT, BLESS GET key, or
    // BLESS SCAN cursor NO-EVICT [COUNT count], as Redis' `blessCommand`.
    // The table checked the subcommand and its arity, but not for a
    // command replayed from the AOF or the leader. Returns the reply and
    // whether a key's flag changed.
    fn handle_bless(&self, args: &[Bytes]) -> Result<(Value, bool)> {
        let store = self.store();
        args.min_len(2)?;
        let subcommand = &args[0];
        if args::is_option(subcommand, b"get") {
            let key = args.key(1)?;
            let blessed = store.blessed(key).ok_or(RedisError::NoSuchKey)?;
            let flags = if blessed {
                vec![Value::Bulk("NO-EVICT".to_owned())]
            } else {
                Vec::new()
            };
            return Ok((Value::Array(flags), false));
        }
        args.min_len(3)?;
        if args::is_option(subcommand, b"scan") {
            let cursor =
                parse_cursor(&args[1]).ok_or_else(|| anyhow::anyhow!("ERR invalid cursor"))?;
            // Only NO-EVICT is a flag today, and it must be named.
            if !args::is_option(&args[2], b"no-evict") {
                bail!(RedisError::SyntaxError);
            }
            // A ball-park default, as for `SCAN`'s own in Redis.
            let mut count = 1024;
            match &args[3..] {
                [] => {}
                [option, n] if args::is_option(option, b"count") => {
                    let n = std::str::from_utf8(n)
                        .ok()
                        .and_then(data::string2ll)
                        .ok_or(RedisError::InvalidInteger)?;
                    if n < 1 {
                        bail!(
                            "ERR value is out of range, value must between 1 and 9223372036854775807"
                        );
                    }
                    count = usize::try_from(n).unwrap_or(usize::MAX);
                }
                _ => bail!(RedisError::SyntaxError),
            }
            let (next, keys) = store.scan_blessed(cursor, count);
            let reply = Value::Array(vec![
                Value::Bulk(next.to_string()),
                Value::Array(
                    keys.into_iter()
                        .map(|key| Value::BufBulk(key.into()))
                        .collect(),
                ),
            ]);
            return Ok((reply, false));
        }
        // SET or CLEAR, the others the table knows.
        let no_evict = args::is_option(subcommand, b"set");
        if !no_evict && !args::is_option(subcommand, b"clear") {
            bail!("ERR unknown BLESS subcommand");
        }
        if !args::is_option(&args[2], b"no-evict") {
            bail!(RedisError::SyntaxError);
        }
        let key = args.key(1)?;
        let changed = store.bless(key, no_evict).ok_or(RedisError::NoSuchKey)?;
        Ok((Value::Integer(changed.into()), changed))
    }

    // DEL key [key ...]
    fn handle_del(&self, args: &[Bytes]) -> Result<Value> {
        args.min_len(1)?;
        let keys = args.keys_from(0)?;
        let removed = self.store().del(&keys);
        Ok(Value::Integer(i64::try_from(removed).unwrap_or(i64::MAX)))
    }

    // RENAME key newkey, or with `nx` RENAMENX key newkey. The reply, and
    // whether the key moved, which only then is propagated.
    fn handle_rename(&self, args: &[Bytes], nx: bool) -> Result<(Value, bool)> {
        args.exact_len(2)?;
        let moved = self.store().rename(args.key(0)?, args.key(1)?, nx)?;
        let reply = if nx {
            Value::Integer(i64::from(moved))
        } else {
            Value::String("OK".into())
        };
        Ok((reply, moved))
    }

    // COPY source destination [DB destination-db] [REPLACE]. The reply,
    // and whether it copied, which only then is propagated.
    fn handle_copy(&self, args: &[Bytes]) -> Result<(Value, bool)> {
        args.min_len(2)?;
        let (from, to) = (args.key(0)?, args.key(1)?);
        let mut replace = false;
        let mut db = None;
        let mut i = 2;
        while i < args.len() {
            if args::is_option(&args[i], b"replace") {
                replace = true;
            } else if args::is_option(&args[i], b"db") && i + 1 < args.len() {
                // Checked at once, as Redis selects each one as it reads it.
                let index = server::parse_db_index(&args[i + 1], None)?;
                db = Some(self.db_at(index).context("ERR DB index is out of range")?);
                i += 1;
            } else {
                bail!(RedisError::SyntaxError);
            }
            i += 1;
        }
        let selected = self.db_index();
        let db = db.unwrap_or(selected);
        if from == to && db == selected {
            bail!("ERR source and destination objects are the same");
        }
        let copied = self.store().copy(from, self.dbs().db(db), to, replace);
        Ok((Value::Integer(i64::from(copied)), copied))
    }

    // MOVE key db: whether it moved the key.
    fn handle_move(&self, args: &[Bytes]) -> Result<bool> {
        args.exact_len(2)?;
        let key = args.key(0)?;
        // Checked in Redis' order: the index, then whether it is this one.
        let index = server::parse_db_index(&args[1], None)?;
        let db = self.db_at(index).context("ERR DB index is out of range")?;
        if db == self.db_index() {
            bail!("ERR source and destination objects are the same");
        }
        Ok(self.store().move_to(key, self.dbs().db(db)))
    }
}

impl<T: StoreCommands + ?Sized> KeyspaceWrites for T {}

/// `OBJECT HELP`'s reply, as Redis words it.
fn object_help() -> Value {
    Value::Array(
        [
            "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "ENCODING <key>",
            "    Return the kind of internal representation used in order to store the value",
            "    associated with a <key>.",
            "FREQ <key>",
            "    Return the access frequency index of the <key>. The returned integer is",
            "    proportional to the logarithm of the recent access frequency of the key.",
            "IDLETIME <key>",
            "    Return the idle time of the <key>, that is the approximated number of",
            "    seconds elapsed since the last access to the key.",
            "REFCOUNT <key>",
            "    Return the number of references of the value associated with the specified",
            "    <key>.",
            "HELP",
            "    Print this help.",
        ]
        .into_iter()
        .map(|line| Value::String(line.to_owned()))
        .collect(),
    )
}

// ECHO message
/// A `SCAN` cursor, read as Redis' `string2ull`: an integer that is not
/// negative, or else what C's `strtoull` reads from the whole of `arg`,
/// which allows leading spaces and a sign, a minus wrapping around.
fn parse_cursor(arg: &[u8]) -> Option<u64> {
    // As C strings, which Redis parses, end at a NUL.
    let text = std::str::from_utf8(data::bytes_until_nul(arg)).ok()?;
    if let Some(n) = data::string2ll(text) {
        return u64::try_from(n).ok();
    }
    let text = text.trim_start_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r']);
    let (negative, digits) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n = digits.parse::<u64>().ok()?;
    Some(if negative { n.wrapping_neg() } else { n })
}

/// Apply a write of Redis' `generic` group from the AOF or the leader:
/// `false` for a command of the group that is not a write.
pub(super) fn replay<S: StoreCommands + ?Sized>(
    store: &S,
    command: KeyspaceCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        KeyspaceCommand::Del | KeyspaceCommand::Unlink => {
            store.handle_del(args)?;
        }
        KeyspaceCommand::Restore => {
            dump::handle_restore(store.store(), args, true)?;
        }
        KeyspaceCommand::Sort => {
            sort::handle_sort(store.store(), args, false)?;
        }
        // A time that has passed is stored, for the leader's `DEL`.
        KeyspaceCommand::Expire
        | KeyspaceCommand::ExpireAt
        | KeyspaceCommand::PExpire
        | KeyspaceCommand::PExpireAt => {
            expire::expire(store.store(), command.into(), args, false)?;
        }
        KeyspaceCommand::Persist => {
            store.store().persist(args.key(0)?);
        }
        KeyspaceCommand::Rename | KeyspaceCommand::RenameNx => {
            store.handle_rename(args, command == KeyspaceCommand::RenameNx)?;
        }
        KeyspaceCommand::Bless => {
            store.handle_bless(args)?;
        }
        KeyspaceCommand::Copy => {
            store.handle_copy(args)?;
        }
        KeyspaceCommand::Move => {
            store.handle_move(args)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}
