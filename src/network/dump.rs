//! `DUMP` and `RESTORE`, as Redis' `dumpCommand` and `restoreCommand`.

use std::time::{Duration, UNIX_EPOCH};

use anyhow::{bail, Result};
use bytes::Bytes;
use resp::Value;

use crate::data::{check_dump, load_dump, string2ll, Store};
use crate::types::RedisError;

use super::args::{is_option, Args};
use super::resp::encode_into;

/// What a write sends to replicas and the AOF.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Propagate {
    /// The command as the client sent it.
    AsSent,
    /// Another command in its place, RESP-encoded.
    As(Vec<u8>),
    /// Nothing, as the write changed nothing.
    Nothing,
}

// DUMP key
pub(super) fn handle_dump(store: &Store, args: &[Bytes]) -> Result<Value> {
    Ok(match store.dump(args.bulk(0)?)? {
        Some(payload) => Value::BufBulk(payload),
        None => Value::Null,
    })
}

/// `RESTORE`'s options after the payload.
#[derive(Default)]
struct RestoreOptions {
    replace: bool,
    absttl: bool,
    /// `IDLETIME`, in seconds.
    idle: Option<i64>,
}

/// Parse the options as Redis does: `IDLETIME` and `FREQ` exclude each
/// other, and each value is checked as it is read. `FREQ` is not kept: as
/// in Redis under an LRU or no eviction policy, it is ignored, and
/// redis-rs has no LFU policy.
fn restore_options(args: &[Bytes]) -> Result<RestoreOptions> {
    let mut options = RestoreOptions::default();
    let mut freq = false;
    let mut i = 0;
    while i < args.len() {
        let word = &args[i][..];
        let has_value = i + 1 < args.len();
        if is_option(word, b"replace") {
            options.replace = true;
        } else if is_option(word, b"absttl") {
            options.absttl = true;
        } else if is_option(word, b"idletime") && has_value && !freq {
            i += 1;
            let idle = parse_ll(&args[i])?;
            if idle < 0 {
                bail!("ERR Invalid IDLETIME value, must be >= 0");
            }
            options.idle = Some(idle);
        } else if is_option(word, b"freq") && has_value && options.idle.is_none() {
            i += 1;
            if !(0..=255).contains(&parse_ll(&args[i])?) {
                bail!("ERR Invalid FREQ value, must be >= 0 and <= 255");
            }
            freq = true;
        } else {
            bail!(RedisError::SyntaxError);
        }
        i += 1;
    }
    Ok(options)
}

/// An integer as Redis' `getLongLongFromObject` reads it.
pub(super) fn parse_ll(arg: &Bytes) -> Result<i64> {
    std::str::from_utf8(arg)
        .ok()
        .and_then(string2ll)
        .ok_or_else(|| RedisError::InvalidInteger.into())
}

// RESTORE key ttl serialized-value [REPLACE] [ABSTTL] [IDLETIME seconds]
//   [FREQ frequency]
//
/// What to propagate. `obey` is for a command from the leader or the AOF,
/// which stores a key whose expiry has passed, as Redis does while loading
/// or as a replica, for the leader's `DEL` to remove.
pub(super) fn handle_restore(store: &Store, args: &[Bytes], obey: bool) -> Result<Propagate> {
    args.min_len(3)?;
    let key = args.bulk(0)?;
    let options = restore_options(&args[3..])?;
    // As Redis' `lookupKeyWrite`, an expired key is dropped here, and a
    // live one counts as an access even though it is refused.
    if !options.replace && store.touch(&[key]) > 0 {
        bail!(RedisError::BusyKey);
    }
    let ttl = parse_ll(&args[1])?;
    if ttl < 0 {
        bail!("ERR Invalid TTL value, must be >= 0");
    }
    let payload = &args[2][..];
    check_dump(payload)?;
    let expire_at = match ttl {
        0 => None,
        ttl if options.absttl => Some(ttl),
        ttl => Some(
            now_ms(store)
                .checked_add(ttl)
                .ok_or_else(|| anyhow::anyhow!("ERR invalid expire time in 'restore' command"))?,
        ),
    };
    let value = load_dump(payload)?;
    let replaced = options.replace && store.exists(&[key]) > 0;
    if expire_at.is_some_and(|at| !obey && at <= now_ms(store)) {
        // As Redis, which stores nothing, deleting the key it replaces,
        // and propagates that `DEL`, if any.
        if replaced {
            store.del(&[key]);
            return Ok(Propagate::As(frame(&[b"DEL", key.as_bytes()])));
        }
        return Ok(Propagate::Nothing);
    }
    let expiry = expire_at.map(|at| UNIX_EPOCH + Duration::from_millis(at.cast_unsigned()));
    store.restore(key, value, expiry, options.idle);
    Ok(match expire_at {
        // A relative TTL would restart when replayed, so it goes as the
        // time it ends, with `ABSTTL` added.
        Some(at) if !options.absttl => {
            let at = at.to_string();
            let mut parts: Vec<&[u8]> = vec![b"RESTORE", key.as_bytes(), at.as_bytes()];
            parts.extend(args[2..].iter().map(|arg| &arg[..]));
            parts.push(b"ABSTTL");
            Propagate::As(frame(&parts))
        }
        _ => Propagate::AsSent,
    })
}

/// The store's time in Unix milliseconds: the running command's, as
/// Redis' `commandTimeSnapshot` (see [`Store::set_command_time`]).
pub(super) fn now_ms(store: &Store) -> i64 {
    i64::try_from(store.now_ms()).unwrap_or(i64::MAX)
}

/// A command of `parts`, RESP-encoded.
pub(super) fn frame(parts: &[&[u8]]) -> Vec<u8> {
    let parts = parts.iter().map(|part| Value::BufBulk(part.to_vec()));
    let mut out = Vec::new();
    encode_into(&Value::Array(parts.collect()), &mut out);
    out
}
