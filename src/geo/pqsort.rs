//! Sorting GEOSEARCH's results as Redis 8.12 does, so members at the same
//! distance come out in the same order: all of them with the C library's
//! `qsort`, a stable merge sort in glibc (except in 2.37 and 2.38, which
//! use an introsort), or only the first few with Redis' own `pqsort.c`, a
//! partial quicksort that is not stable.
//!
//! Parts are ported from Redis' `pqsort.c`:
//! Copyright (c) 1992, 1993 The Regents of the University of California.
//! BSD licence: see `THIRD_PARTY_NOTICES.md`.

use std::cmp::Ordering;

/// Sort `items` so the first `keep` are in the order `cmp` gives, with
/// `cmp` returning less than, equal to, or greater than zero, as a C
/// comparator does. As Redis' `georadiusGeneric`: every item is sorted
/// stably when all are kept, or else as `pqsort` leaves them, with the
/// first `keep` in order and the rest in no particular order.
pub fn sort_first<T>(items: &mut [T], keep: usize, cmp: impl Fn(&T, &T) -> i32) {
    if keep == 0 {
        return;
    }
    if keep >= items.len() {
        items.sort_by(|a, b| cmp(a, b).cmp(&0));
        return;
    }
    pqsort(items, 0, items.len(), &cmp, 0, keep - 1);
}

/// Redis' `_pqsort`, after the paper "Engineering a Sort Function", on
/// the `n` items from `base`: a quicksort that only sorts the parts
/// holding an item of `lrange..=rrange`.
fn pqsort<T>(
    v: &mut [T],
    mut base: usize,
    mut n: usize,
    cmp: &impl Fn(&T, &T) -> i32,
    lrange: usize,
    rrange: usize,
) {
    let c = |v: &[T], a: usize, b: usize| cmp(&v[a], &v[b]);
    // Whether the `len` items from `start` hold any of the range, as
    // Redis compares its byte pointers.
    let overlaps = |start: usize, len: usize| {
        !((lrange < start && rrange < start) || (lrange >= start + len && rrange >= start + len))
    };
    loop {
        if n < 7 {
            for pm in base + 1..base + n {
                let mut pl = pm;
                while pl > base && c(v, pl - 1, pl) > 0 {
                    v.swap(pl, pl - 1);
                    pl -= 1;
                }
            }
            return;
        }
        let mut pm = base + n / 2;
        if n > 7 {
            let mut pl = base;
            let mut pn = base + n - 1;
            if n > 40 {
                let d = n / 8;
                pl = med3(v, pl, pl + d, pl + 2 * d, &c);
                pm = med3(v, pm - d, pm, pm + d, &c);
                pn = med3(v, pn - 2 * d, pn - d, pn, &c);
            }
            pm = med3(v, pl, pm, pn, &c);
        }
        v.swap(base, pm);
        let (mut pa, mut pb) = (base + 1, base + 1);
        let (mut pc, mut pd) = (base + n - 1, base + n - 1);
        loop {
            while pb <= pc {
                let order = c(v, pb, base);
                if order > 0 {
                    break;
                }
                if order == 0 {
                    v.swap(pa, pb);
                    pa += 1;
                }
                pb += 1;
            }
            while pb <= pc {
                let order = c(v, pc, base);
                if order < 0 {
                    break;
                }
                if order == 0 {
                    v.swap(pc, pd);
                    pd -= 1;
                }
                pc -= 1;
            }
            if pb > pc {
                break;
            }
            v.swap(pb, pc);
            pb += 1;
            pc -= 1;
        }
        let pn = base + n;
        let r = (pa - base).min(pb - pa);
        vecswap(v, base, pb - r, r);
        let r = (pd - pc).min(pn - pd - 1);
        vecswap(v, pb, pn - r, r);
        let r = pb - pa;
        if r > 1 && overlaps(base, r) {
            pqsort(v, base, r, cmp, lrange, rrange);
        }
        let r = pd - pc;
        if r <= 1 {
            return;
        }
        // Iterated rather than recursed, as in Redis.
        base = pn - r;
        n = r;
        if !overlaps(base, n) {
            return;
        }
    }
}

/// The median of the items at `a`, `b` and `c`, as Redis' `med3` picks it.
fn med3<T>(
    v: &[T],
    a: usize,
    b: usize,
    c: usize,
    cmp: &impl Fn(&[T], usize, usize) -> i32,
) -> usize {
    if cmp(v, a, b) < 0 {
        if cmp(v, b, c) < 0 {
            b
        } else if cmp(v, a, c) < 0 {
            c
        } else {
            a
        }
    } else if cmp(v, b, c) > 0 {
        b
    } else if cmp(v, a, c) < 0 {
        a
    } else {
        c
    }
}

/// Swap the `n` items from `a` with the `n` from `b`, pairwise.
fn vecswap<T>(v: &mut [T], a: usize, b: usize, n: usize) {
    for i in 0..n {
        v.swap(a + i, b + i);
    }
}

/// A C comparator's result for `a` against `b`, as Redis' `sort_gp_asc`
/// gives it: 1 if greater, 0 if equal, and -1 otherwise, NaN included.
#[must_use]
pub fn compare_asc(a: f64, b: f64) -> i32 {
    match a.partial_cmp(&b) {
        Some(Ordering::Greater) => 1,
        Some(Ordering::Equal) => 0,
        _ => -1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pairs of a key and its position, so ties show which came first.
    fn keyed(keys: &[i32]) -> Vec<(i32, usize)> {
        keys.iter().copied().zip(0..).collect()
    }

    fn by_key(a: &(i32, usize), b: &(i32, usize)) -> i32 {
        a.0.cmp(&b.0) as i32
    }

    #[test]
    fn keeping_all_sorts_stably() {
        let mut items = keyed(&[3, 1, 2, 1, 3, 1]);
        sort_first(&mut items, 6, by_key);
        assert_eq!(items, [(1, 1), (1, 3), (1, 5), (2, 2), (3, 0), (3, 4)]);
    }

    #[test]
    fn keeping_some_sorts_the_first_ones() {
        // Long enough for every branch: the median of medians above 40.
        let keys: Vec<i32> = (0..200).map(|i| (i * 7919) % 101).collect();
        for keep in [1, 5, 50, 199] {
            let mut items = keyed(&keys);
            sort_first(&mut items, keep, by_key);
            let mut sorted = keys.clone();
            sorted.sort_unstable();
            let first: Vec<i32> = items[..keep].iter().map(|item| item.0).collect();
            assert_eq!(first, sorted[..keep], "keep {keep}");
            let mut all: Vec<i32> = items.iter().map(|item| item.0).collect();
            all.sort_unstable();
            assert_eq!(all, sorted);
        }
    }

    #[test]
    fn the_comparator_is_redis() {
        assert_eq!(compare_asc(1.0, 2.0), -1);
        assert_eq!(compare_asc(2.0, 2.0), 0);
        assert_eq!(compare_asc(3.0, 2.0), 1);
        assert_eq!(compare_asc(f64::NAN, 2.0), -1);
    }
}
