//! The list commands, as Redis' `t_list.c` runs them.

use std::{
    borrow::Cow,
    rc::Rc,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::commands::ListCommand;
use crate::data::{self, Element, Key};
use crate::long_double::{self, TimeoutError};
use crate::network::args::{self, Args};
use crate::network::resp::Value;
use crate::network::server;
use crate::types::RedisError;

use super::waiting::{self, Waiter};
use super::{Call, Response, Server, StoreCommands};

impl Server {
    /// Run a command of Redis' `list` group.
    pub(super) fn list_command(
        &mut self,
        command: ListCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            // Reached only inside `EXEC`: elsewhere it goes to `dispatch_waiting`.
            ListCommand::BLPop => waiting::without_waiting(self.blpop(call))?,
            ListCommand::LLen => self.handle_llen(args)?.into(),
            ListCommand::LPop => {
                // Checked only here: replaying an older AOF or leader
                // applies an LPOP whose extra arguments were ignored.
                if args.len() > 2 {
                    bail!(RedisError::InvalidArgument)
                }
                let reply = self.handle_lpop(args)?;
                let popped = match &reply {
                    Value::Array(elements) => !elements.is_empty(),
                    reply => !matches!(reply, Value::Null | Value::NullArray),
                };
                if !popped {
                    call.propagate = None;
                }
                reply.into()
            }
            ListCommand::LPush => self.handle_lpush(args)?.into(),
            ListCommand::LRange => self.handle_lrange(args)?.into(),
            ListCommand::RPush => self.handle_rpush(args)?.into(),
        })
    }

    pub(super) async fn blpop(&mut self, call: &mut Call<'_>) -> Result<Response> {
        let (popped, served) = self.handle_blpop(call.args).await?;
        // As in Redis, replicas see the pop that happened, or
        // nothing. A pop served while blocked was sent already.
        call.propagate = popped
            .as_ref()
            .filter(|_| !served)
            .map(|(key, _)| Cow::Owned(server::lpop_frame(key)));
        Ok(match popped {
            Some((key, value)) => Value::Array(vec![
                Value::BufBulk(key.into()),
                Value::BufBulk(value.to_vec()),
            ])
            .into(),
            None => Value::NullArray.into(),
        })
    }

    // LLEN key
    fn handle_llen(&self, args: &[Bytes]) -> Result<Value> {
        Ok(Value::Integer(self.store().llen(args.key(0)?)?))
    }

    // LRANGE key start stop
    fn handle_lrange(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(3)?;
        // Parsed before the key is looked up, as in Redis.
        let start = args::integer_arg(&args[1])?;
        let end = args::integer_arg(&args[2])?;
        let key = args.key(0)?;

        let values = self.store().lrange(key, start, end)?;
        Ok(Value::Array(
            values
                .into_iter()
                .map(|value| Value::BufBulk(value.to_vec()))
                .collect(),
        ))
    }

    // BLPOP key [key ...] timeout
    /// The element popped, if any, and whether it was served while blocked,
    /// its pop then being sent by the client whose write served it.
    async fn handle_blpop(&mut self, args: &[Bytes]) -> Result<(Option<(Key, Element)>, bool)> {
        // Inside EXEC, as in Redis, it does not wait.
        if self.in_exec {
            return Ok((self.blpop_now(args)?, false));
        }
        let (keys, timeout) = blpop_args(args)?;
        let dbs = Rc::clone(&self.config.dbs);
        let store = dbs.db(self.db_index());
        // Send the `DEL`s for keys found expired before each wait.
        let client = Rc::clone(&self.client);
        let waiter = Box::new(Waiter {
            gone: self.conn.gone_check(),
            client: Rc::clone(&client),
        });
        let popped = store.blpop(&keys, timeout, self.log.before_wait(&self.config), waiter);
        // Dropping the wait before it takes its element puts the element
        // back for other clients. A RESP3 subscriber gets its messages
        // while it waits, as Redis sends them.
        let output = self.output.as_ref();
        let popped = waiting::unless_closed(
            &mut self.conn,
            &mut self.hung_up,
            Some(&client),
            output,
            popped,
        )
        .await?;
        self.log.settle_wait(&self.config);
        let Some(popped) = popped.done()?.transpose()?.flatten() else {
            return Ok((None, false));
        };
        if popped.served {
            // Sent by the client whose push served it; a later `WAIT` from
            // this client must cover it. The client that served it sends it
            // before this one runs, so it is unknown only if nothing was
            // sent to replicas.
            self.log.write_offset = popped
                .sent
                .unwrap_or_else(|| self.config.replication.offset());
            if let Some(aof) = self.config.aof.writer() {
                // As when it pops at once, the reply needs its pop written,
                // and is the error if that fails. Written now if it is not
                // yet, so a later write in this batch that fails does not
                // turn an element already logged into an error.
                let mark = popped.logged.unwrap_or_else(|| aof.appended());
                if aof.flush_to(mark).is_err() {
                    self.log.aof_owed = self.log.aof_owed.max(mark);
                    self.log.logged = true;
                } else {
                    // The `DEL`s it sent before it blocked came first, so
                    // they are written too.
                    self.log.logged = false;
                }
            }
        }
        Ok((Some((popped.key, popped.value)), popped.served))
    }
}

/// The list writes `Server`, `Follower` and the AOF load share.
trait ListWrites: StoreCommands {
    // RPUSH key element [element ...]
    fn handle_rpush(&self, args: &[Bytes]) -> Result<Value> {
        args.min_len(2)?;
        let key = args.key(0)?;
        // An element may be any bytes, as in Redis.
        let count = self.store().rpush(key, &args[1..])?;
        Ok(Value::Integer(count))
    }

    // LPOP key [count]
    fn handle_lpop(&self, args: &[Bytes]) -> Result<Value> {
        let key = args.key(0)?;
        let count = match args.get(1) {
            Some(arg) => Some(
                std::str::from_utf8(arg)
                    .ok()
                    .and_then(data::string2ll)
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or(RedisError::NotPositive)?,
            ),
            None => None,
        };

        let mut elements = self.store().lpop(key, count.unwrap_or(1))?;

        // A list is never empty, so popping nothing means there is no
        // list, unless the count was zero.
        Ok(match count {
            None => elements
                .pop()
                .map_or(Value::Null, |element| Value::BufBulk(element.to_vec())),
            Some(0) if self.store().object_exists(key) => Value::Array(Vec::new()),
            Some(_) if elements.is_empty() => Value::NullArray,
            Some(_) => Value::Array(
                elements
                    .into_iter()
                    .map(|element| Value::BufBulk(element.to_vec()))
                    .collect(),
            ),
        })
    }

    // LPUSH key element [element ...]
    fn handle_lpush(&self, args: &[Bytes]) -> Result<Value> {
        args.min_len(2)?;
        let key = args.key(0)?;
        let count = self.store().lpush(key, &args[1..])?;
        Ok(Value::Integer(count))
    }

    // BLPOP key [key ...] timeout
    /// `BLPOP` without waiting: pop from the first non-empty list, if any.
    fn blpop_now(&self, args: &[Bytes]) -> Result<Option<(Key, Element)>> {
        let (keys, _) = blpop_args(args)?;
        self.pop_first(keys)
    }

    /// Pop from the first of `keys` that holds a non-empty list, if any.
    fn pop_first(&self, keys: Vec<&[u8]>) -> Result<Option<(Key, Element)>> {
        for key in keys {
            if let Some(value) = self.store().lpop(key, 1)?.pop() {
                return Ok(Some((Key::from(key), value)));
            }
        }
        Ok(None)
    }
}

impl<T: StoreCommands + ?Sized> ListWrites for T {}

/// The keys and timeout, in seconds, of `BLPOP key [key ...] timeout`.
fn blpop_args(args: &[Bytes]) -> Result<(Vec<&[u8]>, f64)> {
    args.min_len(2)?;
    // Read as Redis' `getTimeoutFromObjectOrReply` reads it, in `long
    // double`, its checks in the same order.
    let ms = match long_double::timeout_seconds_ms(&args[args.len() - 1]) {
        Ok(ms) => ms,
        Err(TimeoutError::NotFloat) => bail!("ERR timeout is not a float or out of range"),
        Err(TimeoutError::OutOfRange) => bail!(RedisError::TimeoutOutOfRange),
    };
    if ms < 0 {
        bail!(RedisError::NegativeTimeout);
    }
    // Redis adds the timeout to the command's time, in Unix milliseconds.
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |now| i64::try_from(now.as_millis()).unwrap_or(i64::MAX));
    if ms > i64::MAX - now {
        bail!(RedisError::TimeoutOutOfRange);
    }
    let keys = args[..args.len() - 1].iter().map(args::arg_key).collect();
    #[allow(clippy::cast_precision_loss, reason = "a wait, not a count")]
    Ok((keys, ms as f64 / 1000.0))
}

/// Apply a write of Redis' `list` group from the AOF or the leader:
/// `false` for a command of the group that is not a write.
pub(super) fn replay<S: StoreCommands + ?Sized>(
    store: &S,
    command: ListCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        ListCommand::LPush => {
            store.handle_lpush(args)?;
        }
        ListCommand::RPush => {
            store.handle_rpush(args)?;
        }
        ListCommand::LPop => {
            // Older versions accepted, and so logged and relayed, any
            // count `str::parse` takes, such as `+1` or `01`.
            let count = match args.get(1) {
                Some(arg) => {
                    usize::try_from(args::arg_str(arg)?.parse::<u64>()?).unwrap_or(usize::MAX)
                }
                None => 1,
            };
            store.store().lpop(args.key(0)?, count)?;
        }
        ListCommand::BLPop => {
            // Older files and leaders sent BLPOP itself. Replaying must
            // not block, and must not reject a timeout they accepted.
            args.min_len(2)?;
            let keys = args[..args.len() - 1].iter().map(args::arg_key);
            store.pop_first(keys.collect())?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}
