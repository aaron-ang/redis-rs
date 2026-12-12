//! Redis' `client-output-buffer-limit`: how much output may wait for a
//! client of one class before it is closed.

use std::cell::Cell;

use tokio::time::{Duration, Instant};

/// The limits for one class of client.
#[derive(Clone, Copy)]
pub(super) struct OutputLimit {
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
        const fn raise(limit: usize, floor: usize) -> usize {
            if limit != 0 && limit < floor {
                floor
            } else {
                limit
            }
        }
        Self {
            hard: raise(self.hard, floor),
            soft: raise(self.soft, floor),
            soft_time: self.soft_time,
        }
    }

    /// Whether output of `pending` bytes is past the limits, as Redis'
    /// `checkClientOutputBufferLimits`, updating `soft_since`, when the
    /// output was first seen at or past `soft` since which it has stayed
    /// there, as it does.
    pub fn exceeded(
        &self,
        pending: usize,
        soft_since: &Cell<Option<Instant>>,
        now: Instant,
    ) -> bool {
        if pending >= self.hard {
            return true;
        }
        if pending < self.soft {
            soft_since.set(None);
            return false;
        }
        match soft_since.get() {
            None => {
                soft_since.set(Some(now));
                false
            }
            Some(since) => now.duration_since(since) > self.soft_time,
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
}
