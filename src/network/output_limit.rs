//! Redis' `client-output-buffer-limit`: how much output may wait for a
//! client of one class before it is closed.

use std::cell::Cell;

use tokio::time::{Duration, Instant};

use super::replication::decide;
use super::settings;

/// A class of client that `client-output-buffer-limit` sets limits for,
/// in Redis' order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientClass {
    /// A client that is neither of the others, a monitor included.
    Normal,
    Replica,
    /// A client subscribed to a channel or pattern.
    Pubsub,
}

impl ClientClass {
    pub const ALL: [ClientClass; 3] = [Self::Normal, Self::Replica, Self::Pubsub];

    /// Its name, as `CONFIG GET` shows it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Replica => "slave",
            Self::Pubsub => "pubsub",
        }
    }

    /// The class `name` gives, in any case, as Redis'
    /// `getClientTypeByName`, which knows `replica` too. `master`, which
    /// Redis knows but takes no limits for, is none.
    fn from_name(name: &[u8]) -> Option<Self> {
        [
            (&b"normal"[..], Self::Normal),
            (b"slave", Self::Replica),
            (b"replica", Self::Replica),
            (b"pubsub", Self::Pubsub),
        ]
        .into_iter()
        .find_map(|(known, class)| name.eq_ignore_ascii_case(known).then_some(class))
    }

    /// Redis' defaults: none for a normal client, `256mb 64mb 60` for a
    /// replica and `32mb 8mb 60` for a subscriber.
    #[must_use]
    pub const fn default_limit(self) -> OutputLimit {
        const MIB: usize = 1024 * 1024;
        let (hard, soft, seconds) = match self {
            Self::Normal => (0, 0, 0),
            Self::Replica => (256 * MIB, 64 * MIB, 60),
            Self::Pubsub => (32 * MIB, 8 * MIB, 60),
        };
        OutputLimit {
            hard,
            soft,
            soft_time: Duration::from_secs(seconds),
        }
    }
}

/// Parse `client-output-buffer-limit` arguments, as Redis'
/// `updateClientOutputBufferLimit`: groups of a class, a hard and a soft
/// limit, read as amounts of memory, and the soft limit's seconds, each
/// group setting its class, a later one overriding an earlier one. One
/// bad group refuses them all, with Redis' reason.
///
/// # Errors
/// Returns Redis' reason if the arguments are refused.
pub fn parse_output_limits(
    args: &[&[u8]],
) -> Result<Vec<(ClientClass, OutputLimit)>, &'static str> {
    let (groups, rest) = args.as_chunks::<4>();
    if !rest.is_empty() {
        return Err("Wrong number of arguments in buffer limit configuration.");
    }
    groups
        .iter()
        .map(|[class, hard, soft, seconds]| {
            let class = ClientClass::from_name(class)
                .ok_or("Invalid client class specified in buffer limit configuration.")?;
            let limit = (|| {
                Some(OutputLimit {
                    hard: usize::try_from(settings::memtoull(hard)?).unwrap_or(usize::MAX),
                    soft: usize::try_from(settings::memtoull(soft)?).unwrap_or(usize::MAX),
                    soft_time: Duration::from_secs(soft_seconds(seconds)?),
                })
            })()
            .ok_or("Error in hard, soft or soft_seconds setting in buffer limit configuration.")?;
            Ok((class, limit))
        })
        .collect()
}

/// Seconds as Redis reads them into the soft limit's `int`: by `strtoll`,
/// which takes leading space and a sign, and saturates, then truncated to
/// 32 bits, refused if negative or followed by anything. As `strtoll`
/// reads no digits as 0 and stops before what it skipped, an empty
/// argument is 0, and one with no digits is refused.
fn soft_seconds(arg: &[u8]) -> Option<u64> {
    // C's `isspace`, which takes a vertical tab too.
    let start = arg
        .iter()
        .take_while(|&&b| b.is_ascii_whitespace() || b == b'\x0b')
        .count();
    let (negative, digits) = match arg[start..].split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, &arg[start..]),
    };
    let len = digits.iter().take_while(|b| b.is_ascii_digit()).count();
    if len == 0 {
        return arg.is_empty().then_some(0);
    }
    if len < digits.len() {
        return None;
    }
    let magnitude = digits.iter().try_fold(0i64, |n, &b| {
        n.checked_mul(10)?.checked_add(i64::from(b - b'0'))
    });
    let n = match (magnitude, negative) {
        (Some(n), true) => -n,
        (Some(n), false) => n,
        (None, true) => i64::MIN,
        (None, false) => i64::MAX,
    };
    // As Redis stores what `strtoll` gives in an `int`.
    #[allow(clippy::cast_possible_truncation)]
    let n = n as i32;
    u64::try_from(n).ok()
}

/// The limits for one class of client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutputLimit {
    /// Output at which the client is closed at once.
    pub hard: usize,
    /// Output at which the client may stay for at most `soft_time`.
    pub soft: usize,
    /// How long the client may stay at or past `soft`: it is closed once
    /// it has been there for longer.
    pub soft_time: Duration,
}

impl OutputLimit {
    /// These limits, with each nonzero one below `floor` raised to it, as
    /// Redis' `checkClientOutputBufferLimits` raises a replica's limits to
    /// `repl-backlog-size`, so a replica that continues from the backlog
    /// is not dropped for it. A zero limit, which Redis takes as unset, is
    /// left as it is.
    pub const fn at_least(self, floor: usize) -> Self {
        Self {
            hard: decide::raised_limit(self.hard, floor),
            soft: decide::raised_limit(self.soft, floor),
            soft_time: self.soft_time,
        }
    }

    /// Whether output of `pending` bytes is past the limits, as Redis'
    /// `checkClientOutputBufferLimits`, updating `soft_since`, when the
    /// output was first seen at or past `soft` since which it has stayed
    /// there, as it does.
    /// A zero limit, which Redis takes as unset, is never reached.
    pub fn exceeded(
        &self,
        pending: usize,
        soft_since: &Cell<Option<Instant>>,
        now: impl FnOnce() -> Instant,
    ) -> bool {
        if self.hard != 0 && pending >= self.hard {
            return true;
        }
        if self.soft == 0 || pending < self.soft {
            soft_since.set(None);
            return false;
        }
        match soft_since.get() {
            None => {
                soft_since.set(Some(now()));
                false
            }
            Some(since) => now().duration_since(since) > self.soft_time,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each nonzero limit below the floor is raised to it; larger ones and
    /// zero ones are kept, as Redis raises a replica's limits.
    #[test]
    fn at_least_raises_only_the_nonzero_limits_below_the_floor() {
        let limit = OutputLimit {
            hard: 300,
            soft: 100,
            soft_time: Duration::from_secs(60),
        }
        .at_least(200);
        assert_eq!((limit.hard, limit.soft), (300, 200));
        assert_eq!(limit.soft_time, Duration::from_secs(60));
        let unset = OutputLimit {
            hard: 0,
            soft: 0,
            soft_time: Duration::ZERO,
        }
        .at_least(200);
        assert_eq!((unset.hard, unset.soft), (0, 0));
    }

    /// Seconds read as Redis reads them, by `strtoll` into an `int`.
    #[test]
    fn soft_seconds_read_as_strtoll_into_an_int() {
        assert_eq!(soft_seconds(b"60"), Some(60));
        assert_eq!(soft_seconds(b""), Some(0));
        assert_eq!(soft_seconds(b"+3"), Some(3));
        assert_eq!(soft_seconds(b" 7"), Some(7));
        assert_eq!(soft_seconds(b"\x0b7"), Some(7));
        assert_eq!(soft_seconds(b"2147483647"), Some(2_147_483_647));
        // Truncated to 32 bits: 2^32 + 5 is 5, 2^31 is negative.
        assert_eq!(soft_seconds(b"4294967301"), Some(5));
        assert_eq!(soft_seconds(b"2147483648"), None);
        // Saturated to `i64::MAX`, whose low 32 bits are -1.
        assert_eq!(soft_seconds(b"9223372036854775807"), None);
        assert_eq!(soft_seconds(b"99999999999999999999"), None);
        for refused in [&b"-1"[..], b"x", b" ", b"+", b"3x", b"3 "] {
            assert_eq!(soft_seconds(refused), None, "{refused:?}");
        }
    }

    /// Groups of four, each class's last one winning when applied, with
    /// Redis' reasons for what it refuses.
    #[test]
    fn output_limits_parse_as_redis_does() {
        let limit = |hard, soft, seconds| OutputLimit {
            hard,
            soft,
            soft_time: Duration::from_secs(seconds),
        };
        assert_eq!(
            parse_output_limits(&[b"REPLICA", b"1mb", b"2k", b"3", b"pubsub", b"", b"5", b""]),
            Ok(vec![
                (ClientClass::Replica, limit(1024 * 1024, 2000, 3)),
                (ClientClass::Pubsub, limit(0, 5, 0)),
            ])
        );
        assert_eq!(parse_output_limits(&[]), Ok(vec![]));
        assert_eq!(
            parse_output_limits(&[b"normal", b"1", b"2"]),
            Err("Wrong number of arguments in buffer limit configuration.")
        );
        assert_eq!(
            parse_output_limits(&[b"master", b"1", b"2", b"3"]),
            Err("Invalid client class specified in buffer limit configuration.")
        );
        assert_eq!(
            parse_output_limits(&[b"normal", b"1x", b"2", b"3"]),
            Err("Error in hard, soft or soft_seconds setting in buffer limit configuration.")
        );
    }
}
