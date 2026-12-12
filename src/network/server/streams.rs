//! The stream commands, as Redis' `t_stream.c` runs them.

use std::{borrow::Cow, rc::Rc};

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::commands::StreamCommand;
use crate::data::{
    idmp, parse_range_count, string2ll, until_nul, AddTrimArgs, Databases, IdmpArg, StreamEntryId,
    StreamReady, StreamValue, Trimmed, XAdded, XReadLimits,
};
use crate::network::args::{arg_key, arg_str, is_option, Args};
use crate::network::clients::Client;
use crate::network::resp::{encode_into, Proto, Value};
use crate::types::{Command, RedisError, XReadBlockType};

use super::{queued_output, unless_closed, Call, Response, Server, StoreCommands};

impl Server {
    /// Run a command of Redis' `stream` group.
    pub(super) async fn stream_command(
        &mut self,
        command: StreamCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            StreamCommand::XAdd | StreamCommand::XTrim => {
                let (reply, frame) = self.handle_stream_write(call.command, args, false)?;
                // Only a duplicate replies an entry ID with no frame.
                if command == StreamCommand::XAdd
                    && frame.is_none()
                    && matches!(reply, Value::Bulk(_))
                {
                    self.await_logged_writes();
                }
                call.propagate = frame.map(Cow::Owned);
                reply.into()
            }
            StreamCommand::XCfgSet => {
                if !self.handle_xcfgset(args)? {
                    call.propagate = None;
                }
                Response::Static(b"+OK\r\n")
            }
            StreamCommand::XLen => self.handle_xlen(args)?.into(),
            StreamCommand::XRange => self.handle_xrange(args, false)?.into(),
            StreamCommand::XRead => self.handle_xread(args).await?.into(),
            StreamCommand::XRevRange => self.handle_xrange(args, true)?.into(),
        })
    }

    // XLEN key
    fn handle_xlen(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(1)?;
        Ok(Value::Integer(self.store().xlen(args.key(0)?)?))
    }

    // XRANGE key start end [COUNT count]
    // XREVRANGE key end start [COUNT count] (`rev`)
    fn handle_xrange(&self, args: &[Bytes], rev: bool) -> Result<Value> {
        args.min_len(3)?;
        let key = args.key(0)?;
        let (start, end) = if rev {
            (args.bulk(2)?, args.bulk(1)?)
        } else {
            (args.bulk(1)?, args.bulk(2)?)
        };
        // Checked in Redis's order: the range, then COUNT, then the key.
        let (start, end) = StreamEntryId::parse_range(start, end)?;
        let count = parse_range_count(&args.bulks_from(3)?)?;

        let entries = self.store().stream_range(key, start, end, rev, count)?;
        Ok(match entries {
            // An empty range, or a missing key, is an empty array, as in
            // Redis, but `COUNT 0` on a stream is a null array.
            None => Value::Array(Vec::new()),
            Some(_) if count == Some(0) => Value::NullArray,
            Some(entries) => Value::Array(build_stream_entry_list(&entries)),
        })
    }

    // XREAD [COUNT count] [MAXCOUNT maxcount] [MAXSIZE maxsize]
    //       [BLOCK milliseconds] STREAMS key [key ...] id [id ...]
    async fn handle_xread(&mut self, args: &[Bytes]) -> Result<Value> {
        args.min_len(3)?;

        let mut args_iter = args.iter();
        let mut block_option = XReadBlockType::NoWait;
        let mut limits = XReadLimits::default();

        // As in Redis's `xreadCommand`, the options come in any order before
        // `STREAMS`, the last of a repeated option wins, each value is
        // checked as it is read, and an option with nothing after it is not
        // the option but an unknown word. `XREADGROUP`'s options are
        // refused by name, `NOACK` even as the last word and `GROUP` only
        // with two words after it.
        loop {
            let Some(word) = args_iter.next() else {
                bail!(RedisError::SyntaxError)
            };
            let more = args_iter.len();
            if is_option(word, b"streams") && more > 0 {
                break;
            }
            if is_option(word, b"noack") {
                bail!(RedisError::XReadGroupOnly("NOACK"))
            }
            if is_option(word, b"group") && more >= 2 {
                bail!(RedisError::XReadGroupOnly("GROUP"))
            }
            if is_option(word, b"claim") && more > 0 {
                bail!(RedisError::XReadGroupOnly("CLAIM"))
            }
            let value = match args_iter.next() {
                Some(value)
                    if [&b"block"[..], b"count", b"maxcount", b"maxsize"]
                        .iter()
                        .any(|name| is_option(word, name)) =>
                {
                    value
                }
                _ => bail!(RedisError::SyntaxError),
            };
            // Bytes that are not UTF-8 are not a number either.
            let value = std::str::from_utf8(value).ok();
            if is_option(word, b"block") {
                block_option = value.ok_or(RedisError::TimeoutNotInteger)?.parse()?;
                continue;
            }
            let n = value
                .and_then(string2ll)
                .ok_or(RedisError::InvalidInteger)?;
            // A limit too large for a `usize` is as good as none.
            let positive = (n > 0).then(|| usize::try_from(n).unwrap_or(usize::MAX));
            if is_option(word, b"count") {
                // Redis reads a count below 1 as no limit.
                limits.count = positive;
            } else if is_option(word, b"maxcount") {
                limits.max_count = Some(positive.ok_or(RedisError::MaxCountNotPositive)?);
            } else {
                limits.max_size = Some(positive.ok_or(RedisError::MaxSizeNotPositive)?);
            }
        }

        if self.in_exec {
            block_option = XReadBlockType::NoWait;
        }

        let stream_args = args_iter.collect::<Vec<_>>();
        if stream_args.len() % 2 != 0 {
            bail!(RedisError::UnbalancedXRead)
        }

        // `MAXCOUNT` caps the whole reply, so it may not be below the cap on
        // each stream.
        if let (Some(max_count), Some(count)) = (limits.max_count, limits.count) {
            if max_count < count {
                bail!(RedisError::MaxCountBelowCount)
            }
        }

        let mid = stream_args.len() / 2;
        let stream_keys = &stream_args[..mid];
        let start_ids = &stream_args[mid..];

        let streams: Vec<(&[u8], &str)> = stream_keys
            .iter()
            .zip(start_ids)
            .map(|(key, id)| Ok((arg_key(key)?, arg_str(id)?)))
            .collect::<Result<_>>()?;

        let dbs = Rc::clone(&self.config.dbs);
        let store = dbs.db(self.db_index());
        let client = Rc::clone(&self.client);
        let ready_check = stream_ready_check(&dbs, self.db_index(), &client);
        // Send the `DEL`s for streams found expired before each wait.
        let read = store.read_streams_blocking(
            &streams,
            block_option,
            limits,
            self.log.before_wait(&self.config),
            ready_check,
        );
        // A RESP3 subscriber gets its messages while it waits.
        let output = queued_output(self.subscriber.as_ref(), self.monitor.as_ref());
        let entries = unless_closed(
            &mut self.conn,
            &mut self.hung_up,
            Some(&client),
            output,
            read,
        )
        .await?;
        // Also for a read that fails once woken, such as with `WRONGTYPE`.
        self.log.settle_wait(&self.config);
        let entries = entries.done()?.transpose()?.unwrap_or_default();
        let pairs = entries.iter().map(|(key, stream)| {
            [
                Value::BufBulk(key.to_vec()),
                Value::Array(build_stream_entry_list(stream)),
            ]
        });
        Ok(xread_reply(pairs.collect(), self.client.proto()))
    }
}

/// The reply of `XREAD`, from each stream's name and entries: as Redis, a
/// map in RESP3, in RESP2 an array of pairs, and null without entries.
fn xread_reply(pairs: Vec<[Value; 2]>, proto: Proto) -> Value {
    if pairs.is_empty() {
        Value::NullArray
    } else if proto == Proto::Resp3 {
        Value::Map(pairs.into_iter().flatten().collect())
    } else {
        Value::Array(
            pairs
                .into_iter()
                .map(|pair| Value::Array(pair.into()))
                .collect(),
        )
    }
}

/// The stream writes `Server`, `Follower` and the AOF load share.
trait StreamWrites: StoreCommands {
    // XADD or XTRIM: the reply, and what to propagate.
    fn handle_stream_write(
        &self,
        command: Command,
        args: &[Bytes],
        obey: bool,
    ) -> Result<(Value, Option<Vec<u8>>)> {
        if command == Command::XAdd {
            self.handle_xadd(args, obey)
        } else {
            self.handle_xtrim(args, obey)
        }
    }

    // XADD key [NOMKSTREAM] [KEEPREF | DELREF | ACKED]
    //   [IDMPAUTO pid | IDMP pid iid]
    //   [MAXLEN | MINID [= | ~] threshold [LIMIT count]] <* | id>
    //   field value [field value ...]
    //
    // The reply, and what to propagate. `obey` is for a command from the
    // leader or the AOF.
    fn handle_xadd(&self, args: &[Bytes], obey: bool) -> Result<(Value, Option<Vec<u8>>)> {
        // Redis checks the argument count first, then the options and the
        // ID, then that fields and values pair up, then `0-0`, and only
        // then the key's type.
        args.min_len(4)?;
        let key = args.key(0)?;
        // Fields and values may be any bytes, as in Redis.
        let args_bytes: Vec<&[u8]> = args.iter().map(|arg| &arg[..]).collect();
        let parsed = AddTrimArgs::parse(&args_bytes, true, obey)?;
        let fields = args_bytes.get(parsed.id_pos + 1..).unwrap_or_default();
        let entry_id = match parsed.id {
            Some(id) if fields.len() >= 2 && fields.len() % 2 == 0 => id,
            _ => bail!(RedisError::InvalidArgument),
        };
        if entry_id.is_zero() {
            bail!(RedisError::XAddIdTooSmall)
        }
        let values = fields
            .chunks(2)
            .map(|pair| (pair[0].into(), pair[1].into()))
            .collect();
        let auto_iid;
        let idmp = match &parsed.idmp {
            Some(IdmpArg {
                pid,
                iid: Some(iid),
            }) => Some((&pid[..], &iid[..])),
            Some(IdmpArg { pid, iid: None }) => {
                auto_iid = idmp::auto_iid(fields.chunks(2).map(|pair| (pair[0], pair[1])));
                Some((&pid[..], &auto_iid[..]))
            }
            None => None,
        };

        // The leader propagates an entry it appended, with its ID, which a
        // replica or the AOF must then append too, even if the stream is
        // missing there, as after it expired by the replica's clock. A
        // Redis leader also propagates a duplicate, with `*`, which
        // `xadd_with` then applies as a duplicate.
        let no_mkstream = parsed.no_mkstream && !obey;
        let trim = parsed.trim.as_ref();
        let (id, trimmed) =
            match self
                .store()
                .xadd_with(key, entry_id, values, no_mkstream, trim, idmp)?
            {
                None => return Ok((Value::Null, None)),
                Some(XAdded::New { id, trimmed }) => (id, trimmed),
                // Unlike Redis, which propagates a duplicate as it came,
                // with `*`, nothing is propagated, so replicas do not count
                // it in their duplicates.
                Some(XAdded::Duplicate(id)) => return Ok((Value::Bulk(id.to_string()), None)),
            };
        let id = id.to_string();
        // An obeyed write is not propagated again, so needs no frame.
        if obey {
            return Ok((Value::Bulk(id), None));
        }
        // Replicas store the ID generated here, not their own. `IDMP` and
        // `IDMPAUTO` stay, so they record the IID too.
        let mut replace = vec![(parsed.id_pos, id.as_str())];
        if let (Some(trim), Some(trimmed)) = (trim, &trimmed) {
            if trim.approx {
                replace.extend(exact_trim(parsed.trim_arg, trimmed));
            }
        }
        let frame = rewritten_frame(b"XADD", args, &replace);
        Ok((Value::Bulk(id), Some(frame)))
    }

    // XCFGSET key [IDMP-DURATION duration] [IDMP-MAXSIZE maxsize]
    //
    // Whether anything changed, which is all that is propagated.
    fn handle_xcfgset(&self, args: &[Bytes]) -> Result<bool> {
        let key = args.key(0)?;
        let params = args.bulks_from(1).and_then(|params| parse_xcfgset(&params));
        self.store().xcfgset(key, params)
    }

    // XTRIM key [KEEPREF | DELREF | ACKED]
    //   MAXLEN | MINID [= | ~] threshold [LIMIT count]
    //
    // The reply, and what to propagate: nothing if nothing was removed.
    fn handle_xtrim(&self, args: &[Bytes], obey: bool) -> Result<(Value, Option<Vec<u8>>)> {
        args.min_len(3)?;
        let key = args.key(0)?;
        let args_bytes: Vec<&[u8]> = args.iter().map(|arg| &arg[..]).collect();
        let parsed = AddTrimArgs::parse(&args_bytes, false, obey)?;
        let Some(trim) = parsed.trim else {
            bail!(RedisError::XTrimWithoutStrategy)
        };
        let trimmed = self.store().xtrim(key, &trim)?;
        // An obeyed write is not propagated again, so needs no frame.
        let frame = (trimmed.deleted > 0 && !obey).then(|| {
            let replace = if trim.approx {
                exact_trim(parsed.trim_arg, &trimmed).to_vec()
            } else {
                Vec::new()
            };
            rewritten_frame(b"XTRIM", args, &replace)
        });
        Ok((Value::Integer(i64::try_from(trimmed.deleted)?), frame))
    }
}

impl<T: StoreCommands + ?Sized> StreamWrites for T {}

fn build_stream_entry_list(entries: &StreamValue) -> Vec<Value> {
    entries
        .iter()
        .map(|(id, fields)| {
            let field_values = fields
                .iter()
                .flat_map(|(field, value)| {
                    [field, value].map(|bytes| Value::BufBulk(bytes.to_vec()))
                })
                .collect();
            Value::Array(vec![
                Value::Bulk(id.to_string()),
                Value::Array(field_values),
            ])
        })
        .collect()
}

/// The command `name` with `args` as received, but for the argument at
/// each index in `replace`, RESP-encoded.
fn rewritten_frame(name: &[u8], args: &[Bytes], replace: &[(usize, &str)]) -> Vec<u8> {
    let mut parts = Vec::with_capacity(args.len() + 1);
    parts.push(Value::BufBulk(name.to_vec()));
    parts.extend(args.iter().enumerate().map(|(i, arg)| {
        let arg = replace
            .iter()
            .find(|&&(at, _)| at == i)
            .map_or(&arg[..], |(_, new)| new.as_bytes());
        Value::BufBulk(arg.to_vec())
    }));
    let mut frame = Vec::new();
    encode_into(&Value::Array(parts), Proto::Resp2, &mut frame);
    frame
}

/// The `~ threshold` ending at `trim_arg`, the threshold's index,
/// rewritten as `= exact`, as Redis propagates a `~` trim: an exact trim to
/// what this one left, which a replica or the AOF repeats however its
/// chunks fall.
fn exact_trim(trim_arg: usize, trimmed: &Trimmed) -> [(usize, &str); 2] {
    [(trim_arg - 1, "="), (trim_arg, trimmed.threshold.as_str())]
}

/// `XCFGSET`'s parameters, after the key, as Redis' `xcfgsetCommand`
/// parses them: `IDMP-DURATION` and `IDMP-MAXSIZE`, each at most once.
fn parse_xcfgset(params: &[&str]) -> Result<(Option<u64>, Option<u64>)> {
    let (mut duration, mut max_size) = (None, None);
    let mut rest = params;
    while let Some((&name, after)) = rest.split_first() {
        // Redis compares the name as a C string, which ends at a NUL.
        let name = until_nul(name);
        let Some((&value, after)) = after.split_first() else {
            bail!(RedisError::SyntaxError)
        };
        let (slot, given_twice, range, out_of_range) = if name.eq_ignore_ascii_case("idmp-duration")
        {
            (
                &mut duration,
                "IDMP-DURATION",
                idmp::DURATION_RANGE,
                RedisError::IdmpDurationRange,
            )
        } else if name.eq_ignore_ascii_case("idmp-maxsize") {
            (
                &mut max_size,
                "IDMP-MAXSIZE",
                idmp::MAX_SIZE_RANGE,
                RedisError::IdmpMaxSizeRange,
            )
        } else {
            bail!(RedisError::SyntaxError)
        };
        if slot.is_some() {
            bail!(RedisError::XCfgSetGivenTwice(given_twice));
        }
        let n = string2ll(value).ok_or(RedisError::InvalidInteger)?;
        match u64::try_from(n) {
            Ok(n) if range.contains(&n) => *slot = Some(n),
            _ => bail!(out_of_range),
        }
        rest = after;
    }
    if duration.is_none() && max_size.is_none() {
        bail!(RedisError::XCfgSetWithoutParameter);
    }
    Ok((duration, max_size))
}

/// Apply a write of Redis' `stream` group from the AOF or the leader:
/// `false` for a command of the group that is not a write.
pub(super) fn replay<S: StoreCommands + ?Sized>(
    store: &S,
    command: StreamCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        StreamCommand::XAdd | StreamCommand::XTrim => {
            store.handle_stream_write(command.into(), args, true)?;
        }
        StreamCommand::XCfgSet => {
            store.handle_xcfgset(args)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// How a blocked `XREAD` in database `index` gives `client` the check
/// `CLIENT UNBLOCK` makes of it. The database is found by its index, as
/// the read finds it, which a `SWAPDB` keeps.
fn stream_ready_check(
    dbs: &Rc<Databases>,
    index: usize,
    client: &Rc<Client>,
) -> impl FnOnce(StreamReady) {
    let (dbs, client) = (Rc::clone(dbs), Rc::clone(client));
    move |ready| {
        client.set_ready_check(Box::new(move || dbs.db(index).stream_read_ready(&ready)));
    }
}
