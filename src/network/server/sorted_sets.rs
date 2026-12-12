//! The sorted set commands, as Redis' `t_zset.c` runs them.

use anyhow::{bail, Result};
use bytes::Bytes;
use resp::Value;

use crate::commands::SortedSetCommand;
use crate::data::{ZAddCompare, ZAddOnly, ZAddRules};
use crate::fpconv::d2string;
use crate::network::args::{arg_str, float_arg, integer_arg, is_option, Args};
use crate::types::RedisError;

use super::{leading_options, Call, Response, Server, StoreCommands};

impl Server {
    /// Run a command of Redis' `sorted-set` group.
    pub(super) fn sorted_set_command(
        &mut self,
        command: SortedSetCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            SortedSetCommand::ZAdd => {
                let (reply, changed) = self.handle_zadd(args)?;
                if !changed {
                    call.propagate = None;
                }
                reply.into()
            }
            SortedSetCommand::ZCard => self.handle_zcard(args)?.into(),
            SortedSetCommand::ZRange => self.handle_zrange(args)?.into(),
            SortedSetCommand::ZRank => self.handle_zrank(args)?.into(),
            SortedSetCommand::ZRem => {
                let reply = self.handle_zrem(args)?;
                if matches!(reply, Value::Integer(0)) {
                    call.propagate = None;
                }
                reply.into()
            }
            SortedSetCommand::ZScore => self.handle_zscore(args)?.into(),
        })
    }

    // ZCARD key
    fn handle_zcard(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(1)?;
        Ok(Value::Integer(self.store().zcard(args.bulk(0)?)?))
    }

    // ZRANGE key start stop [BYSCORE | BYLEX] [REV] [LIMIT offset count]
    // [WITHSCORES]
    //
    // Only ranges by rank are served: `BYSCORE`, `BYLEX` and `REV` are a
    // syntax error. `LIMIT` needs one of the first two, so it is refused
    // as Redis refuses it for a range by rank: unless its last count is
    // -1, Redis' "no limit", which leaves the range as it was.
    fn handle_zrange(&self, args: &[Bytes]) -> Result<Value> {
        // The options first, then the indices, then the key, in Redis'
        // order.
        let mut withscores = false;
        let mut count = -1;
        let mut i = 3;
        while i < args.len() {
            let word = &args[i];
            if is_option(word, b"withscores") {
                withscores = true;
            } else if is_option(word, b"limit") && args.len() - i > 2 {
                integer_arg(&args[i + 1])?;
                count = integer_arg(&args[i + 2])?;
                i += 2;
            } else {
                bail!(RedisError::SyntaxError);
            }
            i += 1;
        }
        if count != -1 {
            bail!(
                "ERR syntax error, LIMIT is only supported in combination with \
                 either BYSCORE or BYLEX"
            );
        }
        let start = integer_arg(&args[1])?;
        let stop = integer_arg(&args[2])?;
        let key = args.bulk(0)?;

        let members = self.store().zrange(key, start, stop)?;
        let reply = if withscores {
            members
                .into_iter()
                .flat_map(|(member, score)| [Value::Bulk(member), Value::Bulk(d2string(score))])
                .collect()
        } else {
            members
                .into_iter()
                .map(|(member, _)| Value::Bulk(member))
                .collect()
        };
        Ok(Value::Array(reply))
    }

    // ZRANK key member
    fn handle_zrank(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(2)?;
        match self.store().zrank(args.bulk(0)?, args.bulk(1)?)? {
            Some(rank) => Ok(Value::Integer(rank)),
            None => Ok(Value::Null),
        }
    }

    // ZSCORE key member
    fn handle_zscore(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(2)?;
        match self.store().zscore(args.bulk(0)?, args.bulk(1)?)? {
            Some(score) => Ok(Value::Bulk(d2string(score))),
            None => Ok(Value::Null),
        }
    }
}

/// The sorted set writes `Server`, `Follower` and the AOF load share.
trait SortedSetWrites: StoreCommands {
    // ZADD key [NX | XX] [GT | LT] [CH] [INCR] score member [score member ...]
    //
    // The reply, and whether a member was added or its score changed.
    fn handle_zadd(&self, args: &[Bytes]) -> Result<(Value, bool)> {
        let key = args.bulk(0)?;
        let ([nx, xx, gt, lt, ch, incr], first) =
            leading_options(args, 1, ["nx", "xx", "gt", "lt", "ch", "incr"]);
        // Checked in Redis' order: the pairs, the options, then the scores.
        let pairs = &args[first..];
        if pairs.is_empty() || !pairs.len().is_multiple_of(2) {
            bail!(RedisError::SyntaxError)
        }
        if nx && xx {
            bail!("ERR XX and NX options at the same time are not compatible")
        }
        if (gt || lt) && nx || gt && lt {
            bail!("ERR GT, LT, and/or NX options at the same time are not compatible")
        }
        if incr && pairs.len() > 2 {
            bail!("ERR INCR option supports a single increment-element pair")
        }
        // Parse every pair first, so bad input changes nothing: every
        // score before any member, as Redis reads the scores before it
        // looks at the members.
        let scores = pairs
            .iter()
            .step_by(2)
            .map(|score| float_arg(score))
            .collect::<Result<Vec<_>>>()?;
        let members = scores
            .into_iter()
            .zip(pairs.iter().skip(1).step_by(2))
            .map(|(score, member)| Ok((score, arg_str(member)?)))
            .collect::<Result<Vec<_>>>()?;
        let rules = ZAddRules {
            only: zadd_only(nx, xx),
            compare: if gt {
                ZAddCompare::Greater
            } else if lt {
                ZAddCompare::Less
            } else {
                ZAddCompare::Any
            },
            incr,
        };
        let done = self.store().zadd_with(key, &members, rules)?;
        let reply = if incr {
            // Null when the options skipped the member.
            done.score
                .map_or(Value::Null, |score| Value::Bulk(d2string(score)))
        } else if ch {
            Value::Integer(done.added + done.updated)
        } else {
            Value::Integer(done.added)
        };
        Ok((reply, done.added + done.updated > 0))
    }

    // ZREM key member [member ...]
    fn handle_zrem(&self, args: &[Bytes]) -> Result<Value> {
        args.min_len(2)?;
        let key = args.bulk(0)?;
        let members = args.bulks_from(1)?;
        let removed = self.store().zrem(key, &members)?;
        Ok(Value::Integer(removed))
    }
}

impl<T: StoreCommands + ?Sized> SortedSetWrites for T {}

/// The members `ZADD` or `GEOADD` may touch under NX or XX, which the
/// caller has checked are not both given.
pub(super) fn zadd_only(nx: bool, xx: bool) -> ZAddOnly {
    if nx {
        ZAddOnly::New
    } else if xx {
        ZAddOnly::Existing
    } else {
        ZAddOnly::Any
    }
}

/// Apply a write of Redis' `sorted-set` group from the AOF or the leader:
/// `false` for a command of the group that is not a write.
pub(super) fn replay<S: StoreCommands + ?Sized>(
    store: &S,
    command: SortedSetCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        SortedSetCommand::ZAdd => {
            store.handle_zadd(args)?;
        }
        SortedSetCommand::ZRem => {
            store.handle_zrem(args)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}
