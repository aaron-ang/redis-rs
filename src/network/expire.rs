//! The keyspace expiry commands, as Redis' `expire.c` runs them: `EXPIRE`,
//! `PEXPIRE`, `EXPIREAT` and `PEXPIREAT` with their `NX`, `XX`, `GT` and
//! `LT` options, and `TTL`, `PTTL`, `EXPIRETIME` and `PEXPIRETIME`.

use std::cmp::Ordering;

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::data::{string2ll, until_nul, Store};
use crate::types::{Command, RedisError};

use super::args::Args;
use super::resp::{encode_bulk_bytes, encode_header};

/// What an `EXPIRE` or one of its kin did.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ExpireOutcome {
    /// The key is absent, or an option ruled the change out: it replies 0
    /// and is not propagated.
    Unchanged,
    /// The key now expires at this Unix time in milliseconds.
    Set(i64),
    /// The time had passed, so the key was deleted, which propagates as a
    /// `DEL`.
    Deleted,
}

/// The options of an `EXPIRE` and its kin, as Redis'
/// `parseExtendedExpireArgumentsOrReply` reads them. `NX` goes with no
/// other, and `GT` not with `LT`.
#[derive(Clone, Copy, Default)]
struct Conditions {
    /// `NX` (`Some(false)`): only a key without an expiry. `XX`
    /// (`Some(true)`): only a key with one.
    has_expiry: Option<bool>,
    /// `GT` (`Greater`) or `LT` (`Less`): only a time after, or before,
    /// the key's.
    order: Option<Ordering>,
}

impl Conditions {
    fn parse(options: &[Bytes]) -> Result<Self> {
        let [mut nx, mut xx, mut gt, mut lt] = [false; 4];
        for option in options {
            // As Redis' `strcasecmp` and `%s`, the option ends at a NUL.
            let option = String::from_utf8_lossy(option);
            let option = until_nul(&option);
            let flag = match option.to_ascii_lowercase().as_str() {
                "nx" => &mut nx,
                "xx" => &mut xx,
                "gt" => &mut gt,
                "lt" => &mut lt,
                // As Redis' `addReplyErrorFormat`, line breaks become spaces.
                _ => bail!(
                    "ERR Unsupported option {}",
                    option.replace(['\r', '\n'], " ")
                ),
            };
            *flag = true;
        }
        if nx && (xx || gt || lt) {
            bail!("ERR NX and XX, GT or LT options at the same time are not compatible");
        }
        if gt && lt {
            bail!("ERR GT and LT options at the same time are not compatible");
        }
        let order = if gt {
            Some(Ordering::Greater)
        } else {
            lt.then_some(Ordering::Less)
        };
        Ok(Conditions {
            has_expiry: (nx || xx).then_some(xx),
            order,
        })
    }

    /// Whether a key that expires at `current`, or never, may be given
    /// `when`. A key without an expiry counts as one that never expires,
    /// so `GT` refuses it and `LT` allows it.
    fn allow(self, current: Option<i64>, when: i64) -> bool {
        if self.has_expiry.is_some_and(|has| has != current.is_some()) {
            return false;
        }
        match (self.order, current) {
            (None, _) => true,
            (Some(order), Some(current)) => when.cmp(&current) == order,
            (Some(order), None) => order == Ordering::Less,
        }
    }
}

/// The store's time in Unix milliseconds: the running command's (see
/// [`Store::set_command_time`]).
fn now_ms(store: &Store) -> i64 {
    i64::try_from(store.now_ms()).unwrap_or(i64::MAX)
}

/// `EXPIRE`, `PEXPIRE`, `EXPIREAT` or `PEXPIREAT key time [NX | XX | GT |
/// LT]`. With `delete_past`, as only a leader serving a client runs it, a
/// time that has passed deletes the key; a replica and the AOF load store
/// it instead and wait for the leader's `DEL`, as Redis'
/// `checkAlreadyExpired` does.
///
/// # Errors
/// Returns Redis' error for an option it does not know, options that
/// conflict, a time that is not an integer, or one that overflows.
pub(super) fn expire(
    store: &Store,
    command: Command,
    args: &[Bytes],
    delete_past: bool,
) -> Result<ExpireOutcome> {
    // Checked here too: a leader's stream or the AOF skip the arity check.
    args.min_len(2)?;
    let key = args.key(0)?;
    let conditions = Conditions::parse(&args[2..])?;
    let when = std::str::from_utf8(&args[1])
        .ok()
        .and_then(string2ll)
        .ok_or(RedisError::InvalidInteger)?;
    let (relative, seconds) = match command {
        Command::Expire => (true, true),
        Command::PExpire => (true, false),
        Command::ExpireAt => (false, true),
        _ => (false, false),
    };
    let invalid = || {
        anyhow::anyhow!(
            "ERR invalid expire time in '{}' command",
            command.spec().name
        )
    };
    let when = if seconds {
        when.checked_mul(1000).ok_or_else(invalid)?
    } else {
        when
    };
    let now = now_ms(store);
    // As Redis, only an overflow past the largest time is an error: a
    // negative time is one that has passed.
    let when = if relative {
        when.checked_add(now).ok_or_else(invalid)?
    } else {
        when
    };

    let Some(current) = store.expiry(key) else {
        return Ok(ExpireOutcome::Unchanged);
    };
    let current = current.map(|ms| i64::try_from(ms).unwrap_or(i64::MAX));
    if !conditions.allow(current, when) {
        return Ok(ExpireOutcome::Unchanged);
    }
    if delete_past && when <= now {
        store.del(&[key]);
        return Ok(ExpireOutcome::Deleted);
    }
    store.expire_at(key, when);
    Ok(ExpireOutcome::Set(when))
}

/// `PEXPIREAT key when [option ...]`, RESP-encoded, as Redis propagates
/// the other forms: the options stay as received.
pub(super) fn pexpireat_frame(args: &[Bytes], when: i64) -> Vec<u8> {
    let when = itoa::Buffer::new().format(when).as_bytes().to_vec();
    let mut frame = Vec::with_capacity(32 + args.iter().map(|arg| arg.len() + 16).sum::<usize>());
    encode_header(b'*', 1 + args.len(), &mut frame);
    encode_bulk_bytes(b"PEXPIREAT", &mut frame);
    encode_bulk_bytes(&args[0], &mut frame);
    encode_bulk_bytes(&when, &mut frame);
    for option in &args[2..] {
        encode_bulk_bytes(option, &mut frame);
    }
    frame
}

/// `TTL`, `PTTL`, `EXPIRETIME` or `PEXPIRETIME key`, as Redis'
/// `ttlGenericCommand`: -2 if the key is absent, -1 if it has no expiry,
/// and otherwise the time left, or the time it expires at with `absolute`,
/// never below 0. Seconds are rounded to the nearest.
pub(super) fn ttl(store: &Store, key: &[u8], millis: bool, absolute: bool) -> i64 {
    let Some(expiry) = store.expiry_untouched(key) else {
        // As Redis' `lookupKeyReadWithFlags`.
        store.notify_miss(key);
        return -2;
    };
    let Some(expiry) = expiry else {
        return -1;
    };
    let expiry = i64::try_from(expiry).unwrap_or(i64::MAX);
    let ttl = if absolute {
        expiry
    } else {
        expiry - now_ms(store)
    }
    .max(0);
    if millis {
        ttl
    } else {
        ttl.saturating_add(500) / 1000
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn args(words: &[&str]) -> Vec<Bytes> {
        words
            .iter()
            .map(|word| Bytes::copy_from_slice(word.as_bytes()))
            .collect()
    }

    fn error(store: &Store, command: Command, words: &[&str]) -> String {
        expire(store, command, &args(words), true)
            .unwrap_err()
            .to_string()
    }

    fn with_key(key: &[u8]) -> Store {
        let store = Store::default();
        store.set(key, Arc::from(&b"v"[..]), None);
        store
    }

    #[test]
    fn options_are_checked_before_the_time_and_the_key() {
        let store = Store::default();
        assert_eq!(
            error(&store, Command::Expire, &["k", "x", "foo"]),
            "ERR Unsupported option foo"
        );
        assert_eq!(
            error(&store, Command::Expire, &["k", "x", "nx", "xx"]),
            "ERR NX and XX, GT or LT options at the same time are not compatible"
        );
        assert_eq!(
            error(&store, Command::Expire, &["k", "x", "GT", "lt"]),
            "ERR GT and LT options at the same time are not compatible"
        );
        assert_eq!(
            error(&store, Command::Expire, &["k", "x"]),
            "ERR value is not an integer or out of range"
        );
        assert_eq!(
            error(&store, Command::Expire, &["k", "+1"]),
            "ERR value is not an integer or out of range"
        );
        // Line breaks in the option cannot end the error reply early.
        assert_eq!(
            error(&store, Command::Expire, &["k", "1", "a\r\n+PONG"]),
            "ERR Unsupported option a  +PONG"
        );
        // Replayed writes skip the arity check, so it is checked again.
        assert_eq!(
            error(&store, Command::Expire, &["k"]),
            "ERR wrong number of arguments"
        );
    }

    #[test]
    fn overflow_names_the_command() {
        let store = Store::default();
        let max = i64::MAX.to_string();
        assert_eq!(
            error(&store, Command::Expire, &["k", "9223372036854776"]),
            "ERR invalid expire time in 'expire' command"
        );
        assert_eq!(
            error(&store, Command::PExpire, &["k", &max]),
            "ERR invalid expire time in 'pexpire' command"
        );
        assert_eq!(
            error(&store, Command::ExpireAt, &["k", "-9223372036854776"]),
            "ERR invalid expire time in 'expireat' command"
        );
        // An absolute time in milliseconds cannot overflow.
        assert_eq!(
            expire(&store, Command::PExpireAt, &args(&["k", &max]), true).unwrap(),
            ExpireOutcome::Unchanged
        );
    }

    #[test]
    fn conditions_follow_redis() {
        let none = Conditions::default();
        assert!(none.allow(None, 5) && none.allow(Some(10), 5));
        let nx = Conditions::parse(&args(&["nx"])).unwrap();
        assert!(nx.allow(None, 5) && !nx.allow(Some(10), 5));
        let xx = Conditions::parse(&args(&["xx"])).unwrap();
        assert!(!xx.allow(None, 5) && xx.allow(Some(10), 5));
        let gt = Conditions::parse(&args(&["gt"])).unwrap();
        assert!(!gt.allow(None, 5) && !gt.allow(Some(10), 10) && gt.allow(Some(10), 11));
        let lt = Conditions::parse(&args(&["lt"])).unwrap();
        assert!(lt.allow(None, 5) && !lt.allow(Some(10), 10) && lt.allow(Some(10), 9));
        // Read up to a NUL, as Redis' `strcasecmp` reads it.
        let nx = Conditions::parse(&args(&["nx\0z"])).unwrap();
        assert!(nx.allow(None, 5) && !nx.allow(Some(10), 5));
        let xx_gt = Conditions::parse(&args(&["XX", "gt", "gt"])).unwrap();
        assert!(!xx_gt.allow(None, 5) && xx_gt.allow(Some(10), 11));
    }

    #[test]
    fn randomkey_skips_expired_keys() {
        use crate::data::ExpiryMode;
        let past = Some(std::time::SystemTime::now() - std::time::Duration::from_secs(1));
        let fill = |store: &Store| {
            for i in 0..50 {
                store.set(format!("e{i}").as_bytes(), Arc::from(&b"v"[..]), past);
            }
        };

        // A replica keeps the expired keys, and returns one only when no
        // key is live.
        let replica = Store::default();
        fill(&replica);
        replica.set_expiry_mode(ExpiryMode::Hide);
        assert!(replica
            .random_key()
            .is_some_and(|key| key.starts_with(b"e")));
        replica.set(b"live", Arc::from(&b"v"[..]), None);
        for _ in 0..20 {
            assert_eq!(replica.random_key().as_deref(), Some(&b"live"[..]));
        }
        assert_eq!(replica.db_size(), 51);

        // A leader drops the expired keys it passes.
        let leader = Store::default();
        fill(&leader);
        assert_eq!(leader.random_key(), None);
        assert_eq!(leader.db_size(), 0);
        fill(&leader);
        leader.set(b"live", Arc::from(&b"v"[..]), None);
        assert_eq!(leader.random_key().as_deref(), Some(&b"live"[..]));
        assert!(leader.db_size() <= 51);
    }

    #[test]
    fn a_past_time_deletes_the_key_only_on_a_leader() {
        let store = with_key(b"k");
        let outcome = expire(&store, Command::Expire, &args(&["k", "-1"]), false).unwrap();
        assert!(matches!(outcome, ExpireOutcome::Set(when) if when < now_ms(&store)));
        assert_eq!(store.db_size(), 1);

        let store = with_key(b"k");
        let outcome = expire(&store, Command::PExpireAt, &args(&["k", "0"]), true).unwrap();
        assert_eq!(outcome, ExpireOutcome::Deleted);
        assert_eq!(store.db_size(), 0);
    }

    #[test]
    fn expiry_is_judged_at_the_command_time() {
        use std::num::NonZeroU64;
        let at = |ms| Some(NonZeroU64::new(ms).unwrap());
        let store = with_key(b"k");
        store.expire_at(b"k", 1_000);
        // Live at the time it expires, and expired only after it.
        store.set_command_time(at(1_000));
        assert_eq!(store.expiry(b"k"), Some(Some(1_000)));
        assert_eq!(ttl(&store, b"k", true, false), 0);
        assert_eq!(
            expire(&store, Command::PExpire, &args(&["k", "500"]), true).unwrap(),
            ExpireOutcome::Set(1_500)
        );
        store.set_command_time(at(1_501));
        assert_eq!(store.expiry(b"k"), None);
        // Without a command time, the clock's.
        store.set_command_time(None);
        let before = Store::clock_ms().get();
        assert!(store.now_ms() >= before);
    }

    #[test]
    fn ttl_rounds_to_the_nearest_second() {
        let store = with_key(b"k");
        assert_eq!(ttl(&store, b"missing", false, false), -2);
        assert_eq!(ttl(&store, b"k", true, true), -1);
        store.expire_at(b"k", now_ms(&store) + 100_000);
        assert_eq!(ttl(&store, b"k", false, false), 100);
        let left = ttl(&store, b"k", true, false);
        assert!(left > 99_000 && left <= 100_000, "{left}");
        store.expire_at(b"k", 4_102_444_800_499);
        assert_eq!(ttl(&store, b"k", false, true), 4_102_444_800);
        assert_eq!(ttl(&store, b"k", true, true), 4_102_444_800_499);
        store.expire_at(b"k", 1_234_567_890_499);
        assert_eq!(ttl(&store, b"k", true, true), -2, "expired");
    }

    #[test]
    fn pexpireat_frame_keeps_the_options() {
        let frame = pexpireat_frame(&args(&["k", "10", "gt"]), 1234);
        assert_eq!(
            frame,
            b"*4\r\n$9\r\nPEXPIREAT\r\n$1\r\nk\r\n$4\r\n1234\r\n$2\r\ngt\r\n"
        );
    }
}
