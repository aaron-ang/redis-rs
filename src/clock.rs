//! Clocks cheap enough to read for every command.
//!
//! On `AArch64`, `clock_gettime` waits for every earlier instruction before it
//! reads the CPU's counter, which costs tens of nanoseconds between the short
//! commands of a pipeline. This reads the counter without that wait, so a read
//! may move by a few instructions. Other CPUs use the standard clocks.

use std::time::{Duration, SystemTime};

/// A monotonic time, like [`std::time::Instant`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Ticks(imp::Raw);

impl Ticks {
    #[must_use]
    #[inline]
    pub fn now() -> Self {
        Self(imp::now())
    }

    /// Unix time in milliseconds, for a time read just now. On `AArch64` the
    /// system clock is read once a millisecond and the counter tells when the
    /// next begins, so a change to it may show a millisecond late.
    #[must_use]
    #[inline]
    pub fn unix_ms(self) -> u64 {
        imp::unix_ms(self.0)
    }

    /// Zero if another read passed this one.
    #[must_use]
    #[inline]
    pub fn elapsed(self) -> Duration {
        Self::now().since(self)
    }

    /// Zero if `earlier` is the later.
    #[must_use]
    #[inline]
    pub fn since(self, earlier: Self) -> Duration {
        imp::between(earlier.0, self.0)
    }
}

#[cfg(target_arch = "aarch64")]
mod imp {
    use std::arch::asm;
    use std::cell::Cell;
    use std::time::Duration;

    pub type Raw = u64;

    /// A millisecond of Unix time, and the ticks it holds for.
    #[derive(Clone, Copy)]
    struct Millisecond {
        time: u64,
        read: Raw,
        end: Raw,
    }

    thread_local! {
        static THIS: Cell<Millisecond> = const {
            Cell::new(Millisecond { time: 0, read: 0, end: 0 })
        };
    }

    #[inline]
    pub fn unix_ms(ticks: Raw) -> u64 {
        let this = THIS.get();
        if (this.read..this.end).contains(&ticks) {
            return this.time;
        }
        read_unix_ms(ticks)
    }

    #[cold]
    fn read_unix_ms(read: Raw) -> u64 {
        let since = super::since_epoch();
        let time = super::to_ms(since);
        let left = 1_000_000 - u64::from(since.subsec_nanos()) % 1_000_000;
        // Rounded down: better to read the clock again than to be late.
        let end = read + left * (frequency() / 1_000) / 1_000_000;
        THIS.set(Millisecond { time, read, end });
        time
    }

    /// The virtual counter, which all CPUs share.
    #[inline]
    pub fn now() -> Raw {
        let ticks: u64;
        // SAFETY: reads a register, and nothing else.
        unsafe {
            asm!("mrs {}, cntvct_el0", out(reg) ticks, options(nomem, nostack, preserves_flags));
        }
        ticks
    }

    #[inline]
    fn frequency() -> u64 {
        let hz: u64;
        // SAFETY: as above.
        unsafe {
            asm!("mrs {}, cntfrq_el0", out(reg) hz, options(nomem, nostack, preserves_flags));
        }
        hz.max(1)
    }

    #[inline]
    pub fn between(start: Raw, end: Raw) -> Duration {
        to_duration(end.saturating_sub(start), frequency())
    }

    #[inline]
    pub fn to_duration(ticks: u64, hz: u64) -> Duration {
        // Arm's fixed rate since version 8.6, which avoids the divisions.
        if hz == 1_000_000_000 {
            return Duration::from_nanos(ticks);
        }
        // Under a second of ticks, so the product fits below 18 GHz.
        let nanos = (ticks % hz) * 1_000_000_000 / hz;
        Duration::new(ticks / hz, u32::try_from(nanos).unwrap_or(0))
    }
}

#[cfg(not(target_arch = "aarch64"))]
mod imp {
    use std::time::{Duration, Instant};

    pub type Raw = Instant;

    #[inline]
    pub fn now() -> Raw {
        Instant::now()
    }

    #[inline]
    pub fn unix_ms(_: Raw) -> u64 {
        super::to_ms(super::since_epoch())
    }

    #[inline]
    pub fn between(start: Raw, end: Raw) -> Duration {
        end.saturating_duration_since(start)
    }
}

fn since_epoch() -> Duration {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
}

fn to_ms(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    #[test]
    fn ticks_run_as_fast_as_the_monotonic_clock() {
        let (outer, ticks) = (Instant::now(), Ticks::now());
        let inner = Instant::now();
        std::thread::sleep(Duration::from_millis(50));
        let at_least = inner.elapsed();
        let measured = ticks.elapsed();
        let at_most = outer.elapsed();
        // The kernel corrects its clock's rate by less than 0.1%.
        let slack = Duration::from_micros(100);
        assert!(measured + slack >= at_least, "{measured:?} < {at_least:?}");
        assert!(measured <= at_most + slack, "{measured:?} > {at_most:?}");
    }

    #[test]
    fn a_time_yet_to_come_has_no_time_since() {
        let start = Ticks::now();
        std::thread::sleep(Duration::from_millis(1));
        assert!(Ticks::now() > start);
        #[cfg(target_arch = "aarch64")]
        assert_eq!(imp::between(9, 3), Duration::ZERO);
    }

    #[cfg(target_arch = "aarch64")]
    #[test]
    fn ticks_convert_without_overflow() {
        let hour = Duration::from_secs(3600);
        for hz in [24_000_000, 1_000_000_000] {
            assert_eq!(imp::to_duration(hz * 3600, hz), hour);
            assert_eq!(imp::to_duration(hz / 2, hz), Duration::from_millis(500));
        }
    }

    #[test]
    fn unix_time_stays_with_the_system_clock() {
        let read = || u64::try_from(since_epoch().as_millis()).unwrap();
        let end = Instant::now() + Duration::from_millis(20);
        while Instant::now() < end {
            let before = read();
            let time = Ticks::now().unix_ms();
            let after = read();
            assert!(
                time + 1 >= before && time <= after,
                "{before} {time} {after}"
            );
        }
    }
}
