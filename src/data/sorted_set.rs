//! A sorted set as a `RankTree` of entries in score order and a map from
//! member to score. Both share their structure with clones, so the first
//! write to a set that a snapshot holds copies a path in each, not the
//! whole set.

use std::sync::Arc;

use ordered_float::OrderedFloat;

use super::{
    list::{listpack_entry_size, LISTPACK_OVERHEAD},
    rank_tree::RankTree,
    shard_map::ShardMap,
};
use crate::fpconv::d2string;

#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
struct Entry {
    score: OrderedFloat<f64>,
    /// Shared with the member map, so neither index copies its bytes.
    member: Arc<str>,
}

/// Which members `ZADD` may touch: any, only new ones (NX), or only
/// existing ones (XX).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum ZAddOnly {
    #[default]
    Any,
    New,
    Existing,
}

/// When `ZADD` may change an existing member's score: always, or only to
/// a greater (GT) or a lesser (LT) one.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum ZAddCompare {
    #[default]
    Any,
    Greater,
    Less,
}

/// `ZADD`'s options that decide what it changes. CH only changes its
/// reply, so it is not here.
#[derive(Clone, Copy, Debug, Default)]
pub struct ZAddRules {
    pub only: ZAddOnly,
    pub compare: ZAddCompare,
    /// Add the score to the member's current one (INCR).
    pub incr: bool,
}

/// What `ZADD` did to one member.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ZAddOutcome {
    /// The rules skipped it.
    Skipped,
    Added(f64),
    Updated(f64),
    /// It already had the score.
    Kept(f64),
}

/// What a whole `ZADD` did.
#[derive(Clone, Copy, Debug, Default)]
pub struct ZAdded {
    pub added: i64,
    pub updated: i64,
    /// The score of the last member the rules did not skip, which INCR
    /// replies with.
    pub score: Option<f64>,
}

/// `ZADD` would give a member a NaN score: `+inf` plus `-inf` with INCR.
#[derive(Debug)]
pub struct NanScore;

/// Redis' `zset-max-listpack-entries` default: the most members a sorted
/// set Redis keeps as a listpack holds.
const LISTPACK_MAX_ENTRIES: usize = 128;

/// Redis' `zset-max-listpack-value` default: the longest member, in bytes,
/// a sorted set Redis keeps as a listpack holds.
const LISTPACK_MAX_VALUE: usize = 64;

/// The fixed part of the estimate of a B+ tree set's bytes, as fitted to
/// what Redis 8.12 counts. With [`BTREE_PAGE_PER_MEMBER`] for each member,
/// it grows to at most [`BTREE_PAGES_MAX`], as Redis fills its first pages.
const BTREE_BASE: usize = 600;
const BTREE_PAGE_PER_MEMBER: usize = 64;
const BTREE_PAGES_MAX: usize = 4096;

/// The bytes a B+ tree set's member costs beyond its length: its score,
/// and its slots in the tree and in the member index.
const BTREE_MEMBER_OVERHEAD: usize = 12;

#[derive(Clone, Default)]
pub struct SortedSetRecord {
    by_score: RankTree<Entry>,
    by_member: ShardMap<Arc<str>, OrderedFloat<f64>>,
    /// Whether Redis would have converted this set from a listpack to its
    /// B+ tree encoding by now, for `OBJECT ENCODING`. As in Redis, a set
    /// never converts back.
    btree: bool,
}

impl SortedSetRecord {
    pub fn new() -> Self {
        Self::default()
    }

    /// Redis' `OBJECT ENCODING` for this set.
    pub fn encoding(&self) -> &'static str {
        if self.btree {
            "btree"
        } else {
            "listpack"
        }
    }

    /// The bytes Redis' `zsetAllocSize` counts for this set. A listpack's
    /// are exact: each member, then its score as `d2string` prints it. A B+
    /// tree's are estimated from the mean length of its first `samples`
    /// members, or of all of them for 0, as Redis' layout cannot be
    /// followed here.
    pub(super) fn alloc_size(&self, samples: usize) -> usize {
        let entries = self.by_score.iter_from(0);
        if !self.btree {
            return LISTPACK_OVERHEAD
                + entries
                    .map(|entry| {
                        listpack_entry_size(&entry.member)
                            + listpack_entry_size(&d2string(entry.score.0))
                    })
                    .sum::<usize>();
        }
        let len = self.by_score.len();
        let take = if samples == 0 { len } else { samples.min(len) };
        let sampled_len: usize = entries.take(take).map(|entry| entry.member.len()).sum();
        let members = (sampled_len / take.max(1)).saturating_mul(len)
            + (sampled_len % take.max(1)) * len / take.max(1)
            + len * BTREE_MEMBER_OVERHEAD;
        (BTREE_BASE + len * BTREE_PAGE_PER_MEMBER).min(BTREE_PAGES_MAX) + members
    }

    /// Convert as Redis does before a `ZADD` of `pairs` score-member
    /// pairs, the first with a member of `first_len` bytes: a new set
    /// starts as a B+ tree unless both fit a listpack (`zsetTypeCreate`),
    /// and an existing one converts if the pairs alone would overflow it
    /// (`zsetTypeMaybeConvert`).
    pub fn before_zadd(&mut self, pairs: usize, first_len: usize) {
        if self.by_score.len() == 0 {
            self.btree = pairs > LISTPACK_MAX_ENTRIES || first_len > LISTPACK_MAX_VALUE;
        } else if pairs > LISTPACK_MAX_ENTRIES {
            self.btree = true;
        }
    }

    pub fn len(&self) -> i64 {
        i64::try_from(self.by_score.len()).unwrap_or(i64::MAX)
    }

    pub fn add(&mut self, member: &str, score: f64) -> bool {
        let score = OrderedFloat(score);
        let (member, old) = match self.by_member.get_key_value(member) {
            Some((_, &old)) if old == score => return false,
            Some((key, &old)) => (Arc::clone(key), Some(old)),
            None => {
                // As Redis' `zsetAdd`, before inserting into a listpack.
                if self.by_score.len() + 1 > LISTPACK_MAX_ENTRIES
                    || member.len() > LISTPACK_MAX_VALUE
                {
                    self.btree = true;
                }
                (Arc::from(member), None)
            }
        };
        if let Some(old) = old {
            self.by_score.remove(&Entry {
                score: old,
                member: Arc::clone(&member),
            });
        }
        self.by_member.insert(Arc::clone(&member), score);
        self.by_score.insert(Entry { score, member });
        old.is_none()
    }

    /// Add or update `member` under `ZADD`'s rules, as Redis' `zsetAdd`.
    // Scores are compared exactly, as Redis does.
    #[allow(clippy::float_cmp)]
    pub fn add_with(
        &mut self,
        member: &str,
        score: f64,
        rules: ZAddRules,
    ) -> Result<ZAddOutcome, NanScore> {
        let Some(current) = self.score(member) else {
            if rules.only == ZAddOnly::Existing {
                return Ok(ZAddOutcome::Skipped);
            }
            self.add(member, score);
            return Ok(ZAddOutcome::Added(score));
        };
        if rules.only == ZAddOnly::New {
            return Ok(ZAddOutcome::Skipped);
        }
        let score = if rules.incr { score + current } else { score };
        if score.is_nan() {
            return Err(NanScore);
        }
        let skip = match rules.compare {
            ZAddCompare::Any => false,
            ZAddCompare::Greater => score <= current,
            ZAddCompare::Less => score >= current,
        };
        if skip {
            Ok(ZAddOutcome::Skipped)
        } else if score == current {
            Ok(ZAddOutcome::Kept(score))
        } else {
            self.add(member, score);
            Ok(ZAddOutcome::Updated(score))
        }
    }

    pub fn remove(&mut self, members: &[&str]) -> i64 {
        members
            .iter()
            .filter_map(|&member| {
                let (member, score) = self.by_member.remove_entry(member)?;
                self.by_score.remove(&Entry { score, member });
                Some(())
            })
            .count()
            .try_into()
            .unwrap_or(i64::MAX)
    }

    /// The members in order, borrowed.
    pub fn members(&self) -> impl Iterator<Item = &str> {
        self.by_score.iter_from(0).map(|e| &*e.member)
    }

    /// The members from index `start` to `end` inclusive, where negative
    /// indices count from the end. As in Redis, a start before the first
    /// member is clamped to it, but an end before it selects nothing.
    pub fn range(&self, start: i64, end: i64) -> Vec<String> {
        let len = i64::try_from(self.by_score.len()).unwrap_or(i64::MAX);
        let from_end = |idx: i64| {
            if idx < 0 {
                idx.saturating_add(len)
            } else {
                idx
            }
        };
        let start = from_end(start).max(0);
        let end = from_end(end).min(len - 1);
        if start > end {
            return Vec::new();
        }
        let (Ok(start), Ok(count)) = (usize::try_from(start), usize::try_from(end - start + 1))
        else {
            return Vec::new();
        };
        self.by_score
            .iter_from(start)
            .take(count)
            .map(|e| String::from(&*e.member))
            .collect()
    }

    pub fn rank(&self, member: &str) -> Option<i64> {
        let score = *self.by_member.get(member)?;
        let rank = self
            .by_score
            .count_below(|e| (e.score, &*e.member) < (score, member));
        i64::try_from(rank).ok()
    }

    pub fn score(&self, member: &str) -> Option<f64> {
        self.by_member.get(member).map(|s| s.into_inner())
    }

    /// The members and their scores, in score order.
    pub fn entries(&self) -> impl Iterator<Item = (&str, f64)> {
        self.by_score
            .iter_from(0)
            .map(|e| (&*e.member, e.score.into_inner()))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap};

    use super::*;

    #[test]
    fn test_range() {
        let mut sorted_set = SortedSetRecord::new();
        sorted_set.add("a", 1.0);
        sorted_set.add("b", 2.0);
        sorted_set.add("c", 3.0);

        assert_eq!(sorted_set.range(0, 0), vec!["a"]);
        assert_eq!(sorted_set.range(0, 1), vec!["a", "b"]);
        assert_eq!(sorted_set.range(0, 2), vec!["a", "b", "c"]);
        assert_eq!(sorted_set.range(0, 3), vec!["a", "b", "c"]);
        assert_eq!(sorted_set.range(1, 1), vec!["b"]);
        assert_eq!(sorted_set.range(1, 2), vec!["b", "c"]);
        assert_eq!(sorted_set.range(1, 3), vec!["b", "c"]);
        assert_eq!(sorted_set.range(2, 2), vec!["c"]);
        assert_eq!(sorted_set.range(2, 3), vec!["c"]);

        assert_eq!(sorted_set.range(2, 1), Vec::<String>::new());
        assert_eq!(sorted_set.range(3, 2), Vec::<String>::new());
    }

    #[test]
    fn test_negative_indices() {
        let mut sorted_set = SortedSetRecord::new();
        sorted_set.add("a", 1.0);
        sorted_set.add("b", 2.0);
        sorted_set.add("c", 3.0);

        assert_eq!(sorted_set.range(-2, -1), vec!["b", "c"]);
        assert_eq!(sorted_set.range(0, -2), vec!["a", "b"]);
        assert_eq!(sorted_set.range(-10, 0), vec!["a"]);
        // An end before the first member selects nothing, as in Redis.
        assert_eq!(sorted_set.range(0, -4), Vec::<String>::new());
        assert_eq!(sorted_set.range(-10, -5), Vec::<String>::new());
    }

    /// The members whose scores lie in `min..=max`, in order.
    fn range_by_score(set: &SortedSetRecord, min: f64, max: f64) -> Vec<String> {
        let start = set.by_score.count_below(|e| e.score < OrderedFloat(min));
        let end = set.by_score.count_below(|e| e.score <= OrderedFloat(max));
        set.by_score
            .iter_from(start)
            .take(end.saturating_sub(start))
            .map(|e| String::from(&*e.member))
            .collect()
    }

    #[test]
    fn behaves_like_an_ordered_set_and_a_map() {
        type Model = (BTreeSet<(OrderedFloat<f64>, String)>, HashMap<String, f64>);
        fn add((by_score, by_member): &mut Model, member: &str, score: f64) -> bool {
            let old = by_member.insert(member.to_owned(), score);
            if let Some(old) = old {
                by_score.remove(&(OrderedFloat(old), member.to_owned()));
            }
            by_score.insert((OrderedFloat(score), member.to_owned()));
            old.is_none()
        }
        fn remove((by_score, by_member): &mut Model, member: &str) -> bool {
            let old = by_member.remove(member);
            if let Some(old) = old {
                by_score.remove(&(OrderedFloat(old), member.to_owned()));
            }
            old.is_some()
        }

        let mut set = SortedSetRecord::new();
        let mut model = Model::default();
        // A fixed pseudo-random mix of adds, score updates and removes.
        // Scores come from a small range so that many members tie and
        // order by name.
        let mut seed: u32 = 11;
        let mut next = move |n: u32| {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (seed >> 8) % n
        };
        for step in 0..40_000 {
            let member = format!("m{}", next(8_000));
            let score = f64::from(next(500)) / 4.0;
            if next(3) == 0 {
                assert_eq!(set.remove(&[&member]) == 1, remove(&mut model, &member));
            } else {
                assert_eq!(set.add(&member, score), add(&mut model, &member, score));
            }
            assert_eq!(usize::try_from(set.len()).unwrap(), model.0.len());
            if step % 2_000 != 0 {
                continue;
            }
            set.by_score.check();
            let ordered: Vec<String> = model.0.iter().map(|(_, m)| m.clone()).collect();
            assert!(set
                .entries()
                .eq(model.0.iter().map(|(s, m)| (m.as_str(), s.into_inner()))));
            for (rank, member) in ordered.iter().enumerate().step_by(53) {
                assert_eq!(set.rank(member), Some(i64::try_from(rank).unwrap()));
                assert_eq!(set.score(member), model.1.get(member).copied());
            }
            assert_eq!(set.rank("absent"), None);
            let len = i64::try_from(ordered.len()).unwrap();
            for _ in 0..20 {
                let start = i64::from(next(9_000)) - 4_500;
                let end = i64::from(next(9_000)) - 4_500;
                let (from, to) = (start.max(-len), end.min(len - 1));
                let from = usize::try_from(if from < 0 { from + len } else { from }).unwrap();
                let to = if to < 0 { to + len } else { to };
                let expected = match usize::try_from(to) {
                    Ok(to) if from <= to => &ordered[from..=to],
                    _ => &[],
                };
                assert_eq!(set.range(start, end), expected);
            }
            for _ in 0..20 {
                let min = f64::from(next(500)) / 4.0;
                let max = min + f64::from(next(40)) / 4.0;
                let expected: Vec<String> = model
                    .0
                    .range((OrderedFloat(min), String::new())..)
                    .take_while(|(s, _)| s.into_inner() <= max)
                    .map(|(_, m)| m.clone())
                    .collect();
                assert_eq!(range_by_score(&set, min, max), expected);
            }
        }
    }

    #[test]
    fn a_write_to_a_shared_set_copies_a_path() {
        let mut set = SortedSetRecord::new();
        for i in 0..100_000 {
            set.add(&format!("m{i}"), f64::from(i));
        }
        let shared = set.clone();
        set.add("new", 0.5);
        set.add("m10", -1.0);
        set.remove(&["m20"]);
        // Three writes to the tree and three to the map, each copying a
        // path or a shard and its group, with room for rebalancing.
        assert!(set.by_score.nodes_not_shared_with(&shared.by_score) <= 12 * set.by_score.depth());
        assert!(set.by_member.parts_not_shared_with(&shared.by_member) <= 9);
        assert_eq!(shared.len(), 100_000);
        assert_eq!(shared.rank("m10"), Some(10));
        assert_eq!(shared.score("m20"), Some(20.0));
        assert_eq!(shared.score("new"), None);
        assert_eq!(set.rank("m10"), Some(0));
        assert_eq!(set.score("m20"), None);
        assert_eq!(set.range(0, 2), ["m10", "m0", "new"]);
    }

    /// `ZADD key` with `members`, as the store runs it.
    fn zadd(set: &mut SortedSetRecord, members: &[String]) {
        set.before_zadd(members.len(), members[0].len());
        for (score, member) in (0..).map(f64::from).zip(members) {
            set.add(member, score);
        }
    }

    /// Each case is what Redis 8.12 reports for the same `ZADD`s.
    #[test]
    fn the_encoding_converts_as_in_redis_and_never_back() {
        let names = |n: usize| (0..n).map(|i| format!("m{i}")).collect::<Vec<_>>();
        let mut set = SortedSetRecord::new();
        zadd(&mut set, &names(128));
        assert_eq!(set.encoding(), "listpack");
        zadd(&mut set, &["m200".to_owned()]);
        assert_eq!(set.encoding(), "btree");
        set.remove(&["m200", "m1", "m2"]);
        assert_eq!(set.encoding(), "btree");

        let long = |n: usize| "m".repeat(n);
        for (members, encoding) in [
            (names(129), "btree"),
            (vec![long(64)], "listpack"),
            (vec![long(65)], "btree"),
            (vec!["a".to_owned(), long(65)], "btree"),
            (vec![long(65), "a".to_owned()], "btree"),
        ] {
            let mut set = SortedSetRecord::new();
            zadd(&mut set, &members);
            assert_eq!(set.encoding(), encoding, "{members:?}");
        }
    }
}
