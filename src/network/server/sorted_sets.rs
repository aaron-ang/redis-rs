//! The sorted set commands, as Redis' `t_zset.c` runs them.

use anyhow::{anyhow, bail, Result};
use bytes::Bytes;

use crate::commands::SortedSetCommand;
use crate::data::{
    LexBound, LexRange, RangeBy, RangeQuery, ScoreRange, ZAddCompare, ZAddOnly, ZAddRules,
};
use crate::fpconv;
use crate::network::args::{self, Args};
use crate::network::resp::{Proto, Value};
use crate::network::server;
use crate::types::RedisError;

use super::{Call, Response, Server, StoreCommands};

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
        Ok(Value::Integer(self.store().zcard(args.key(0)?)?))
    }

    // ZRANGE key start stop [BYSCORE | BYLEX] [REV] [LIMIT offset count]
    // [WITHSCORES]
    fn handle_zrange(&self, args: &[Bytes]) -> Result<Value> {
        let (query, withscores) = parse_zrange(args)?;
        let members = self.store().zrange_by(args.key(0)?, &query)?;
        let reply = if withscores && self.client.proto() == Proto::Resp3 {
            // As Redis: each member with its score, in an array of two.
            members
                .into_iter()
                .map(|(member, score)| {
                    Value::Array(vec![
                        Value::BufBulk(member.to_vec()),
                        Value::Double(fpconv::d2string(score)),
                    ])
                })
                .collect()
        } else if withscores {
            members
                .into_iter()
                .flat_map(|(member, score)| {
                    [
                        Value::BufBulk(member.to_vec()),
                        Value::Double(fpconv::d2string(score)),
                    ]
                })
                .collect()
        } else {
            members
                .into_iter()
                .map(|(member, _)| Value::BufBulk(member.to_vec()))
                .collect()
        };
        Ok(Value::Array(reply))
    }

    // ZRANK key member [WITHSCORE]
    //
    // As Redis' `zrankGenericCommand`: the arity is checked before the
    // option, and the option before the key.
    fn handle_zrank(&self, args: &[Bytes]) -> Result<Value> {
        if !(2..=3).contains(&args.len()) {
            bail!(RedisError::InvalidArgument);
        }
        let withscore = match args.get(2) {
            None => false,
            Some(option) if args::is_option(option, b"WITHSCORE") => true,
            Some(_) => bail!(RedisError::SyntaxError),
        };
        Ok(match self.store().zrank(args.key(0)?, &args[1])? {
            Some((rank, score)) if withscore => Value::Array(vec![
                Value::Integer(rank),
                Value::Double(fpconv::d2string(score)),
            ]),
            Some((rank, _)) => Value::Integer(rank),
            None if withscore => Value::NullArray,
            None => Value::Null,
        })
    }

    // ZSCORE key member
    fn handle_zscore(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(2)?;
        match self.store().zscore(args.key(0)?, &args[1])? {
            Some(score) => Ok(Value::Double(fpconv::d2string(score))),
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
        let key = args.key(0)?;
        let ([nx, xx, gt, lt, ch, incr], first) =
            server::leading_options(args, 1, ["nx", "xx", "gt", "lt", "ch", "incr"]);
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
        // A bad score in any pair fails before anything changes, as Redis
        // reads every score first. A member may be any bytes, as in Redis.
        let members = pairs
            .chunks(2)
            .map(|pair| Ok((args::float_arg(&pair[0])?, &pair[1][..])))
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
                .map_or(Value::Null, |score| Value::Double(fpconv::d2string(score)))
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
        let key = args.key(0)?;
        let members: Vec<&[u8]> = args[1..].iter().map(|member| &member[..]).collect();
        let removed = self.store().zrem(key, &members)?;
        Ok(Value::Integer(removed))
    }
}

impl<T: StoreCommands + ?Sized> SortedSetWrites for T {}

/// How `ZRANGE` ranges: by rank unless `BYSCORE` or `BYLEX` says
/// otherwise.
#[derive(Clone, Copy, PartialEq)]
enum RangeType {
    Rank,
    Score,
    Lex,
}

/// `ZRANGE`'s arguments, read in the order of Redis'
/// `zrangeGenericCommand`: the options, then the range, before the key
/// is looked up. Returns the query and whether `WITHSCORES` was given.
fn parse_zrange(args: &[Bytes]) -> Result<(RangeQuery, bool)> {
    let mut withscores = false;
    let mut offset = 0;
    let mut limit = -1;
    let mut rev = false;
    let mut by = None;
    let mut i = 3;
    while i < args.len() {
        let word = &args[i];
        // Each of REV, BYSCORE and BYLEX may be given once, and only one
        // of the last two; a repeat is an unknown word.
        if args::is_option(word, b"withscores") {
            withscores = true;
        } else if args::is_option(word, b"limit") && args.len() - i > 2 {
            offset = args::integer_arg(&args[i + 1])?;
            limit = args::integer_arg(&args[i + 2])?;
            i += 2;
        } else if !rev && args::is_option(word, b"rev") {
            rev = true;
        } else if by.is_none() && args::is_option(word, b"bylex") {
            by = Some(RangeType::Lex);
        } else if by.is_none() && args::is_option(word, b"byscore") {
            by = Some(RangeType::Score);
        } else {
            bail!(RedisError::SyntaxError);
        }
        i += 1;
    }
    let by = by.unwrap_or(RangeType::Rank);
    if limit != -1 && by == RangeType::Rank {
        bail!(
            "ERR syntax error, LIMIT is only supported in combination with \
             either BYSCORE or BYLEX"
        );
    }
    if withscores && by == RangeType::Lex {
        bail!("ERR syntax error, WITHSCORES not supported in combination with BYLEX");
    }
    // A reversed range by score or member names its maximum first.
    let (min, max) = if rev && by != RangeType::Rank {
        (&args[2], &args[1])
    } else {
        (&args[1], &args[2])
    };
    let by = match by {
        RangeType::Rank => RangeBy::Rank(args::integer_arg(min)?, args::integer_arg(max)?),
        RangeType::Score => RangeBy::Score(
            score_range(min, max).ok_or_else(|| anyhow!("ERR min or max is not a float"))?,
        ),
        RangeType::Lex => RangeBy::Lex(
            lex_range(min, max)
                .ok_or_else(|| anyhow!("ERR min or max not valid string range item"))?,
        ),
    };
    Ok((
        RangeQuery {
            by,
            rev,
            offset,
            limit,
        },
        withscores,
    ))
}

/// A score interval, as Redis' `zslParseRange` reads one.
fn score_range(min: &[u8], max: &[u8]) -> Option<ScoreRange> {
    let bound = |word: &[u8]| match word.strip_prefix(b"(") {
        Some(rest) => Some((args::strtod_bound(rest)?, true)),
        None => Some((args::strtod_bound(word)?, false)),
    };
    let (min, min_open) = bound(min)?;
    let (max, max_open) = bound(max)?;
    Some(ScoreRange {
        min,
        min_open,
        max,
        max_open,
    })
}

/// A lexicographic interval, as Redis' `zslParseLexRange` reads one.
fn lex_range(min: &[u8], max: &[u8]) -> Option<LexRange> {
    // As Redis reads `-` and `+` as C strings, a NUL may follow either.
    let bound = |word: &[u8]| match word.split_first() {
        Some((b'-', rest)) if rest.first().is_none_or(|&b| b == 0) => Some(LexBound::Min),
        Some((b'+', rest)) if rest.first().is_none_or(|&b| b == 0) => Some(LexBound::Max),
        Some((b'[', rest)) => Some(LexBound::Closed(rest.to_vec())),
        Some((b'(', rest)) => Some(LexBound::Open(rest.to_vec())),
        _ => None,
    };
    Some(LexRange {
        min: bound(min)?,
        max: bound(max)?,
    })
}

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
