//! Redis' `client-output-buffer-limit`: how much output may wait for a
//! client of one class before it is closed.

use std::cell::Cell;

use tokio::time::{Duration, Instant};

/// The limits for one class of client.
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
