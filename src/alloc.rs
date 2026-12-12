//! The allocator the server runs with: jemalloc, counting the bytes it
//! hands out, as Redis' `zmalloc` counts `used_memory`.
//!
//! Each thread adds to a counter of its own, as Redis' threads do, so the
//! count costs an add to a cache line no other thread writes, and reading
//! it sums the counters. The bytes counted for a request are jemalloc's
//! size class for it, which is what `malloc_usable_size` would report, so
//! the sum tracks jemalloc's own `stats.allocated` without asking jemalloc,
//! which locks every arena to answer.
//!
//! Work that stands in for Redis' forked child, such as encoding a
//! snapshot, runs [`uncounted`], so what it allocates is left out until it
//! ends, as Redis' `used_memory` never sees its child's memory. A buffer it
//! makes that outlives it, such as a snapshot sent to replicas, can be
//! left out for as long as it lives with [`exempt`].

use std::{
    alloc::{GlobalAlloc, Layout},
    cell::Cell,
    sync::atomic::{AtomicIsize, AtomicUsize, Ordering},
};

use tikv_jemallocator::Jemalloc;

/// Threads that get a counter of their own. Later threads share one more,
/// which they add to atomically.
const OWN_COUNTERS: usize = 64;

/// A counter on its own pair of cache lines, so threads adding to theirs do
/// not contend.
#[repr(align(128))]
struct Counter(AtomicIsize);

/// The threads' counters, then the one the threads past [`OWN_COUNTERS`]
/// share. A counter can go below zero: a thread may free what another
/// allocated.
static COUNTERS: [Counter; OWN_COUNTERS + 1] =
    [const { Counter(AtomicIsize::new(0)) }; OWN_COUNTERS + 1];

/// How many threads have taken a counter, so a read sums only those.
static THREADS: AtomicUsize = AtomicUsize::new(0);

/// A thread's place among the counters, and what it allocated while
/// [`uncounted`]. No destructor, so the allocator can reach it at any time,
/// even as the thread exits.
struct Local {
    /// Its index in [`COUNTERS`], or `usize::MAX` until it first allocates.
    counter: Cell<usize>,
    /// Whether [`uncounted`] is running on this thread.
    holding: Cell<bool>,
    /// The bytes allocated while it ran, less those freed, which count once
    /// it ends. Never below zero: a free past it counts at once.
    held: Cell<isize>,
}

thread_local! {
    static LOCAL: Local = const {
        Local {
            counter: Cell::new(usize::MAX),
            holding: Cell::new(false),
            held: Cell::new(0),
        }
    };
}

/// jemalloc's usable size for a request of `size` bytes aligned to `align`,
/// as it rounds on 64-bit Linux, with a 16-byte quantum: 8, then multiples
/// of 16 up to 128, then four sizes for each doubling. A larger alignment
/// is rounded as if it were the size, which is close enough for a count.
#[inline]
fn usable_size(size: usize, align: usize) -> usize {
    let size = size.max(align);
    if size <= 8 {
        return 8;
    }
    if size <= 128 {
        return size.next_multiple_of(16);
    }
    match size.checked_next_power_of_two() {
        Some(power) => size.next_multiple_of(power / 8),
        None => size,
    }
}

/// Add `delta` bytes to this thread's count. While [`uncounted`] runs, an
/// allocation is held back, but a free counts at once: it may be of a value
/// allocated before, such as one a snapshot held last, whose memory is
/// gone now.
#[inline]
fn count(delta: isize) {
    // Never fails: the key has no destructor.
    let _ = LOCAL.try_with(|local| {
        if !local.holding.get() {
            add(local, delta);
            return;
        }
        // A free cancels what the closure allocated first, and counts at
        // once only past that, as memory from before it began.
        let held = local.held.get().wrapping_add(delta);
        if held >= 0 {
            local.held.set(held);
        } else {
            local.held.set(0);
            add(local, held);
        }
    });
}

#[inline]
fn add(local: &Local, delta: isize) {
    let mut index = local.counter.get();
    if index == usize::MAX {
        index = THREADS.fetch_add(1, Ordering::Relaxed).min(OWN_COUNTERS);
        local.counter.set(index);
    }
    let counter = &COUNTERS[index].0;
    if index < OWN_COUNTERS {
        // Only this thread writes it, so no atomic add is needed.
        counter.store(
            counter.load(Ordering::Relaxed).wrapping_add(delta),
            Ordering::Relaxed,
        );
    } else {
        counter.fetch_add(delta, Ordering::Relaxed);
    }
}

/// The bytes allocated through [`CountingJemalloc`] and not yet freed, as
/// Redis' `zmalloc_used_memory`, or `None` if it is not the global
/// allocator, as in tests that run a server in their own process.
#[must_use]
pub fn used_memory() -> Option<usize> {
    let threads = THREADS.load(Ordering::Relaxed);
    if threads == 0 {
        return None;
    }
    let own = &COUNTERS[..threads.min(OWN_COUNTERS)];
    let sum = own
        .iter()
        .chain(std::iter::once(&COUNTERS[OWN_COUNTERS]))
        .fold(0isize, |sum, counter| {
            sum.wrapping_add(counter.0.load(Ordering::Relaxed))
        });
    Some(usize::try_from(sum).unwrap_or(0))
}

/// Run `f` with what this thread allocates left out of [`used_memory`]
/// until it returns, as Redis' `used_memory` leaves out what its forked
/// child allocates. Then it all counts, so buffers it made that outlive it
/// are not lost from the count. What it frees cancels what it allocated
/// first; past that, it frees memory from before it began, which counts
/// at once.
pub fn uncounted<R>(f: impl FnOnce() -> R) -> R {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            let _ = LOCAL.try_with(|local| {
                local.holding.set(self.0);
                if !self.0 {
                    let held = local.held.replace(0);
                    if held != 0 {
                        add(local, held);
                    }
                }
            });
        }
    }
    let outer = LOCAL.with(|local| local.holding.replace(true));
    let _restore = Restore(outer);
    f()
}

/// Bytes [`exempt`] leaves out of the limit, which [`exempt_memory`] reads.
static EXEMPT: AtomicUsize = AtomicUsize::new(0);

/// `buffer` as `Bytes` whose size is left out of `maxmemory` for as long
/// as any clone of it lives, as a snapshot Redis' child sends to replicas
/// is: see [`exempt_memory`]. It still counts in [`used_memory`].
#[must_use]
pub fn exempt(buffer: Vec<u8>) -> bytes::Bytes {
    struct Exempt(Vec<u8>);
    impl AsRef<[u8]> for Exempt {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }
    impl Drop for Exempt {
        fn drop(&mut self) {
            EXEMPT.fetch_sub(self.0.capacity(), Ordering::Relaxed);
        }
    }
    EXEMPT.fetch_add(buffer.capacity(), Ordering::Relaxed);
    bytes::Bytes::from_owner(Exempt(buffer))
}

/// The bytes of the buffers [`exempt`] made that are still alive.
#[must_use]
pub fn exempt_memory() -> usize {
    EXEMPT.load(Ordering::Relaxed)
}

/// jemalloc, counting what it hands out for [`used_memory`].
pub struct CountingJemalloc;

// SAFETY: every call goes to jemalloc as it came; only a count is kept.
unsafe impl GlobalAlloc for CountingJemalloc {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = Jemalloc.alloc(layout);
        if !ptr.is_null() {
            count(signed(usable_size(layout.size(), layout.align())));
        }
        ptr
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = Jemalloc.alloc_zeroed(layout);
        if !ptr.is_null() {
            count(signed(usable_size(layout.size(), layout.align())));
        }
        ptr
    }

    #[inline]
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        Jemalloc.dealloc(ptr, layout);
        count(-signed(usable_size(layout.size(), layout.align())));
    }

    #[inline]
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new = Jemalloc.realloc(ptr, layout, new_size);
        if !new.is_null() {
            let old = usable_size(layout.size(), layout.align());
            let grown = usable_size(new_size, layout.align());
            count(signed(grown).wrapping_sub(signed(old)));
        }
        new
    }
}

#[inline]
fn signed(n: usize) -> isize {
    isize::try_from(n).unwrap_or(isize::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The sizes match what jemalloc itself reports it would hand out.
    #[test]
    fn usable_sizes_are_jemalloc_s() {
        let sizes = (1..=4096).chain((4096..1 << 20).step_by(4093)).chain([
            1 << 20,
            (1 << 20) + 1,
            3 << 22,
            (3 << 22) + 7,
        ]);
        for size in sizes {
            // SAFETY: `nallocx` only computes a size.
            let expected = unsafe { tikv_jemalloc_sys::nallocx(size, 0) };
            assert_eq!(usable_size(size, 8), expected, "{size}");
        }
    }

    /// `uncounted` holds what is allocated until the outermost one ends.
    /// What it holds is dropped here, so no counter is taken and this
    /// process's [`used_memory`] stays `None`.
    #[test]
    fn uncounted_holds_until_the_outermost_ends() {
        LOCAL.with(|local| {
            uncounted(|| {
                count(100);
                uncounted(|| count(20));
                assert!(local.holding.get());
                assert_eq!(local.held.get(), 120);
                // A free cancels what is held first.
                count(-50);
                assert_eq!(local.held.get(), 70);
                local.held.set(0);
            });
            assert_eq!(local.held.get(), 0);
            assert!(!local.holding.get());
        });
        assert_eq!(used_memory(), None);
    }
}
