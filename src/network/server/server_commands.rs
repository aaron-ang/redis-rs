//! The commands of Redis' `server` group: those that save and stop it,
//! and report on it, such as `SAVE`, `BGSAVE`, `LASTSAVE`, `SHUTDOWN`,
//! `TIME`, `ROLE`, `INFO` and `BACKUP`, whose state is in `backup.rs`. Those for replication are in
//! `replication_commands.rs`, `DEBUG` in `debug.rs`, `HOTKEYS` in
//! `hotkeys.rs` and `MONITOR` in `monitor.rs`.

use std::{
    fmt::Write as _,
    sync::atomic::Ordering,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, Result};
use bytes::Bytes;
use resp::Value;
use sha2::{Digest, Sha256};

use crate::commands::ServerCommand;
use crate::network::args::{arg_str, is_option, Args};
use crate::network::backup::backup_command;
use crate::network::clients::Blocked;
use crate::network::command::handle_command;
use crate::network::failover::failover_command;
use crate::network::io_threads::clock;
use crate::network::lolwut::lolwut;
use crate::network::persistence::ShutdownFlags;
use crate::network::role::LinkState;
use crate::network::{memory, rewrite, settings};
use crate::types::{quotable, RedisError};

use super::{parse_db_index, unless_closed, Call, Response, Server, StoreCommands};

const OK: Response = Response::Static(b"+OK\r\n");
const IN_PROGRESS: &str = "ERR Background save already in progress";

impl Server {
    // SAVE
    fn handle_save(&self) -> Result<Response> {
        let persistence = &self.config.persistence;
        if persistence.bgsave_in_progress() {
            bail!(IN_PROGRESS);
        }
        self.config.replication.count_rdb_save();
        match persistence.save(&self.config) {
            Ok(()) => Ok(OK),
            Err(e) => {
                eprintln!("Error saving the DB: {e:?}");
                bail!("ERR")
            }
        }
    }

    // BGSAVE [SCHEDULE]
    fn handle_bgsave(&self, args: &[Bytes]) -> Result<Value> {
        let schedule = match args {
            [] => false,
            [option] if option.eq_ignore_ascii_case(b"schedule") => true,
            _ => bail!(RedisError::SyntaxError),
        };
        let persistence = &self.config.persistence;
        if persistence.bgsave_in_progress() {
            bail!(IN_PROGRESS);
        }
        // An AOF rewrite, or a replica's AOF restart, stands for Redis' AOF
        // child.
        if crate::network::rewrite::in_progress(&self.config) || self.in_exec {
            if schedule || self.in_exec {
                persistence.schedule();
                return Ok(Value::String("Background saving scheduled".into()));
            }
            bail!(
                "ERR Another child process is active (AOF?): can't BGSAVE right now. Use BGSAVE \
                 SCHEDULE in order to schedule a BGSAVE whenever possible."
            );
        }
        persistence.start_bgsave(&self.config);
        Ok(Value::String("Background saving started".into()))
    }

    // LASTSAVE
    fn handle_lastsave(&self) -> Value {
        Value::Integer(self.config.persistence.lastsave())
    }

    // SHUTDOWN [NOSAVE | SAVE] [NOW] [FORCE] [ABORT]
    async fn handle_shutdown(&mut self, args: &[Bytes]) -> Result<Response> {
        let mut flags = ShutdownFlags::default();
        let mut abort = false;
        for arg in args {
            let arg = arg.to_ascii_lowercase();
            match &arg[..] {
                b"nosave" => flags.nosave = true,
                b"save" => flags.save = true,
                b"now" => flags.now = true,
                b"force" => flags.force = true,
                b"abort" => abort = true,
                _ => bail!(RedisError::SyntaxError),
            }
        }
        let any_flag = flags.nosave || flags.save || flags.now || flags.force;
        if (abort && any_flag) || (flags.nosave && flags.save) {
            bail!(RedisError::SyntaxError);
        }
        let shutdown = std::rc::Rc::clone(&self.config.shutdown);
        if abort {
            if shutdown.abort(&self.config) {
                return Ok(OK);
            }
            bail!("ERR No shutdown in progress.");
        }
        // Elements put back by clients that hung up, which other clients
        // already see, go to the AOF and replicas before the final flush
        // and before the wait for replicas, as `SHUTDOWN` never finishes to
        // send them with its own write.
        self.propagate(None);
        // Blocked, but not for `CLIENT UNBLOCK` to end, as in Redis. Once
        // the server exits, it never replies.
        let config = self.config.clone();
        self.client.set_blocked(Some(Blocked::Shutdown));
        let waited = unless_closed(
            &mut self.conn,
            &mut self.hung_up,
            None,
            shutdown.shut_down(&config, flags),
        )
        .await;
        self.client.set_blocked(None);
        waited?;
        bail!("ERR Errors trying to SHUTDOWN. Check logs.")
    }

    // TIME
    #[allow(clippy::unused_self)]
    fn handle_time(&self) -> Value {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Value::Array(vec![
            Value::Bulk(now.as_secs().to_string()),
            Value::Bulk(now.subsec_micros().to_string()),
        ])
    }

    // ROLE
    fn handle_role(&self) -> Value {
        let hub = &self.config.replication;
        let offset = |offset: usize| Value::Integer(i64::try_from(offset).unwrap_or(i64::MAX));
        let role = &self.config.role;
        if let (Some((host, port)), Some(link)) = (role.leader(), role.link()) {
            let state = link.state.get();
            // As Redis' `master->reploff`: only with a link.
            let reploff = if state == LinkState::Connected {
                offset(hub.offset())
            } else {
                Value::Integer(-1)
            };
            return Value::Array(vec![
                Value::Bulk("slave".into()),
                Value::Bulk(host),
                Value::Integer(port.into()),
                Value::Bulk(state.name().into()),
                reploff,
            ]);
        }
        let replicas = hub
            .online_replicas()
            .into_iter()
            .map(|(ip, port, acked)| {
                Value::Array(vec![
                    Value::Bulk(ip),
                    Value::Bulk(port.to_string()),
                    Value::Bulk(acked.to_string()),
                ])
            })
            .collect();
        Value::Array(vec![
            Value::Bulk("master".into()),
            offset(hub.offset()),
            Value::Array(replicas),
        ])
    }

    /// Run a command of Redis' `server` group.
    pub(super) async fn server_command(
        &mut self,
        command: ServerCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            ServerCommand::Acl => self.handle_acl(args)?.into(),
            ServerCommand::Backup => backup_command(&self.config, args, self.in_exec)?.into(),
            ServerCommand::BgSave => self.handle_bgsave(args)?.into(),
            ServerCommand::BgRewriteAof => {
                Value::String(rewrite::bgrewriteaof(&self.config, self.in_exec)?.into()).into()
            }
            ServerCommand::Cmd => handle_command(args)?.into(),
            ServerCommand::Config => settings::handle_config(&self.config, args)?.into(),
            ServerCommand::DbSize => self.handle_db_size().into(),
            ServerCommand::Debug => self.handle_debug(args)?,
            ServerCommand::Hotkeys => self.handle_hotkeys(args)?.into(),
            ServerCommand::Failover => {
                failover_command(&self.config, args)?;
                Response::Static(b"+OK\r\n")
            }
            ServerCommand::FlushAll => {
                let reply = self.handle_flushall(args)?;
                // As in Redis, a save under way would not hold the
                // dataset now.
                self.config.persistence.kill_bgsave();
                reply.into()
            }
            ServerCommand::FlushDb => self.handle_flushdb(args)?.into(),
            ServerCommand::Info => self.handle_info(args)?.into(),
            ServerCommand::LastSave => self.handle_lastsave().into(),
            ServerCommand::Latency => self
                .config
                .latency
                .handle(args, &self.config.slowlog)?
                .into(),
            ServerCommand::Lolwut => Value::BufBulk(lolwut(args)?).into(),
            ServerCommand::Memory => {
                // `MEMORY STATS` counts keys; `MEMORY USAGE` is a read.
                if is_option(&args[0], b"stats") {
                    self.key_counts_barrier()?;
                }
                memory::memory(&self.config, self.store(), args)?.into()
            }
            ServerCommand::Monitor => self.handle_monitor()?,
            ServerCommand::Module => Self::handle_module(args)?.into(),
            ServerCommand::PSync => self.handle_psync(args)?,
            ServerCommand::ReplConf => {
                self.handle_replconf(args)?;
                Value::String("OK".into()).into()
            }
            ServerCommand::ReplicaOf | ServerCommand::SlaveOf => self.handle_replicaof(args)?,
            ServerCommand::SlowLog => self.config.slowlog.handle(args)?.into(),
            ServerCommand::Sync => self.handle_sync()?,
            ServerCommand::Role => self.handle_role().into(),
            ServerCommand::Save => self.handle_save()?,
            ServerCommand::Shutdown => self.handle_shutdown(args).await?,
            ServerCommand::SwapDb => {
                self.handle_swapdb(args)?;
                Response::Static(b"+OK\r\n")
            }
            ServerCommand::Time => self.handle_time().into(),
        })
    }

    fn handle_acl(&self, args: &[Bytes]) -> Result<Value> {
        let subcommand = args.bulk(0)?;
        match subcommand.to_lowercase().as_str() {
            "whoami" => Ok(Value::Bulk("default".into())),
            "getuser" => {
                let username = args.bulk(1)?;
                if let Some(user) = self.config.acl_users.borrow().get(username) {
                    let flags: Vec<Value> =
                        user.flags.names().map(|s| Value::Bulk(s.into())).collect();
                    let passwords: Vec<Value> = user
                        .passwords
                        .iter()
                        .map(|s| Value::Bulk(s.clone()))
                        .collect();
                    Ok(Value::Array(vec![
                        Value::Bulk("flags".into()),
                        Value::Array(flags),
                        Value::Bulk("passwords".into()),
                        Value::Array(passwords),
                    ]))
                } else {
                    Ok(Value::Null)
                }
            }
            "setuser" => {
                let username = args.bulk(1)?.to_string();
                let mut users = self.config.acl_users.borrow_mut();
                let user = users
                    .get_mut(&username)
                    .ok_or_else(|| anyhow::anyhow!("ERR User '{username}' does not exist"))?;
                for rule in args.iter().skip(2) {
                    let rule_str = arg_str(rule)?;
                    if let Some(password) = rule_str.strip_prefix('>') {
                        let hash = Sha256::digest(password.as_bytes());
                        let hex_hash = format!("{hash:x}");
                        user.passwords.push(hex_hash);
                        user.flags.set("nopass", false);
                    }
                }
                Ok(Value::String("OK".into()))
            }
            _ => bail!(
                "ERR Unsupported ACL subcommand: {}",
                quotable(subcommand.as_bytes()).to_ascii_uppercase()
            ),
        }
    }

    fn handle_db_size(&self) -> Value {
        Value::Integer(i64::try_from(self.store().db_size()).unwrap_or(i64::MAX))
    }

    fn handle_info(&mut self, args: &[Bytes]) -> Result<Value> {
        // Like Redis, a replica reports right after its role whether its
        // link to the leader is up.
        let role = &self.config.role;
        let link = match (role.leader(), role.link()) {
            // As in Redis, how long ago bytes last came from the leader,
            // which its pings keep from growing much past its
            // `repl-ping-replica-period` on an idle link.
            (Some((host, port)), Some(link)) => {
                let status = if link.up.get() {
                    let heard = link.heard.load(Ordering::Relaxed);
                    let ago = clock().saturating_sub(heard) / 1_000_000_000;
                    format!("up\r\nmaster_last_io_seconds_ago:{ago}")
                } else {
                    "down\r\nmaster_last_io_seconds_ago:-1".to_owned()
                };
                format!(
                    "\r\nmaster_host:{host}\r\nmaster_port:{port}\r\nmaster_link_status:{status}"
                )
            }
            _ => String::new(),
        };
        // On a replica, the ID and offset of the leader's stream it has
        // applied, which its own replicas share.
        let hub = &self.config.replication;
        let backlog = hub.backlog_status();
        // As Redis' `master_replid2` and `second_repl_offset` before the
        // ID ever changed.
        let (replid2, second_offset) = match hub.previous_replid() {
            Some((id, end)) => (id, end.to_string()),
            None => ("0".repeat(40), "-1".to_owned()),
        };
        let value = format!(
            "role:{}{link}\r\nmaster_failover_state:{}\r\nmaster_replid:{}\r\n\
             master_replid2:{replid2}\r\nmaster_repl_offset:{}\r\n\
             second_repl_offset:{second_offset}\r\n\
             repl_backlog_active:{}\r\nrepl_backlog_size:{}\r\n\
             repl_backlog_first_byte_offset:{}\r\nrepl_backlog_histlen:{}\r\n\
             connected_slaves:{}\r\n{}rdb_saves:{}{}",
            role.kind(),
            role.failover.state(),
            hub.replid(),
            hub.offset(),
            u8::from(backlog.active),
            backlog.size,
            backlog.first_byte_offset,
            backlog.histlen,
            hub.num_replicas(),
            self.config.persistence.info(&self.config.dbs),
            hub.rdb_saves(),
            rewrite::info(&self.config),
        );
        // As Redis' keyspace section, after a blank line: a line for each
        // database that holds keys. Neither average TTLs nor field expiries
        // are tracked here. Counting expiries visits every key, so only an
        // `INFO` that asks for the section gets it, as `INFO replication`
        // does not in Redis; the other sections are always given.
        let keyspace = args.is_empty()
            || args.iter().any(|section| {
                ["keyspace", "default", "all", "everything"]
                    .iter()
                    .any(|name| section.eq_ignore_ascii_case(name.as_bytes()))
            });
        if !keyspace {
            return Ok(Value::Bulk(value));
        }
        self.key_counts_barrier()?;
        let mut value = value + "\r\n\r\n# Keyspace";
        for (db, keys, expires) in self.config.dbs.keyspace() {
            let _ = write!(
                value,
                "\r\ndb{db}:keys={keys},expires={expires},avg_ttl=0,subexpiry=0"
            );
        }
        Ok(Value::Bulk(value))
    }
}

/// The server writes `Server`, `Follower` and the AOF load share.
trait ServerWrites: StoreCommands {
    // SWAPDB index1 index2
    fn handle_swapdb(&self, args: &[Bytes]) -> Result<()> {
        args.exact_len(2)?;
        let first = parse_db_index(&args[0], Some("invalid first DB index"))?;
        let second = parse_db_index(&args[1], Some("invalid second DB index"))?;
        let (Some(first), Some(second)) = (self.db_at(first), self.db_at(second)) else {
            bail!("ERR DB index is out of range");
        };
        self.dbs().swap(first, second);
        Ok(())
    }

    // FLUSHALL [ASYNC | SYNC]
    fn handle_flushall(&self, args: &[Bytes]) -> Result<Value> {
        self.dbs().flush(flush_lazily(args)?);
        Ok(Value::String("OK".into()))
    }

    // FLUSHDB [ASYNC | SYNC]
    fn handle_flushdb(&self, args: &[Bytes]) -> Result<Value> {
        if flush_lazily(args)? {
            self.store().flush_async();
        } else {
            self.store().flush();
        }
        Ok(Value::String("OK".into()))
    }
}

impl<T: StoreCommands + ?Sized> ServerWrites for T {}

/// Whether `FLUSHALL` or `FLUSHDB` frees the keys in the background, as
/// Redis' `getFlushCommandFlags` reads its argument. Without one the flush
/// is synchronous, matching Redis' default of `lazyfree-lazy-user-flush
/// no`: the keys it removes are freed before OK is sent. Values handed to
/// the background thread earlier, by an overwrite, DEL or an `ASYNC`
/// flush, may still be being freed.
fn flush_lazily(args: &[Bytes]) -> Result<bool> {
    match args {
        [] => Ok(false),
        [mode] if mode.eq_ignore_ascii_case(b"sync") => Ok(false),
        [mode] if mode.eq_ignore_ascii_case(b"async") => Ok(true),
        _ => bail!(RedisError::SyntaxError),
    }
}

/// Apply a write of Redis' `server` group from the AOF or the leader:
/// `false` for a command of the group that is not a write.
pub(super) fn replay<S: StoreCommands + ?Sized>(
    store: &S,
    command: ServerCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        // Honour a propagated ASYNC, so a replica does not stall either.
        ServerCommand::FlushAll => {
            store.handle_flushall(args)?;
            store.flushed_all();
        }
        ServerCommand::FlushDb => {
            store.handle_flushdb(args)?;
        }
        ServerCommand::SwapDb => store.handle_swapdb(args)?,
        _ => return Ok(false),
    }
    Ok(true)
}
