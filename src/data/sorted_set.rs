//! A sorted set as a `RankTree` of entries in score order and a map from
//! member to score. Both share their structure with clones, so the first
//! write to a set that a snapshot holds copies a path in each, not the
//! whole set.
//!
//! ```text
//! by_score     [ (score, member) | (score, member) | ... ]    ranges, ranks
//!                          |
//!                          v
//!                        bytes       one allocation per member
//!                          ^
//!                          |
//! by_member    {        member -> score, ... }                ZSCORE
//! ```
//!
//! A change of score looks up the old one in `by_member` to find the entry to
//! remove from `by_score`.

use std::sync::Arc;

use anyhow::{bail, Result};
use ordered_float::OrderedFloat;

use super::{
    db::{Store, Value},
    list::{self, LISTPACK_OVERHEAD},
    notify::Classes,
    rank_tree::RankTree,
    shard_map::ShardMap,
};
use crate::fpconv;
use crate::geo::{self, Shape};
use crate::types::RedisError;

/// Ordered by score, then by member as Redis' `sdscmp` orders them: byte
/// by byte as `memcmp`, then the shorter first. Ranges by member compare
/// members the same way, so the btree search can rely on this order.
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
struct Entry {
    score: OrderedFloat<f64>,
    /// Shared with the member map, so neither index copies its bytes,
    /// which may be any bytes, as in Redis.
    member: Arc<[u8]>,
}

/// A score interval, as Redis' `zslParseRange` reads one: each end is
/// open when its bound was given after a `(`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ScoreRange {
    pub min: f64,
    pub min_open: bool,
    pub max: f64,
    pub max_open: bool,
}

impl ScoreRange {
    fn above_min(&self, score: f64) -> bool {
        if self.min_open {
            score > self.min
        } else {
            score >= self.min
        }
    }

    fn below_max(&self, score: f64) -> bool {
        if self.max_open {
            score < self.max
        } else {
            score <= self.max
        }
    }
}

/// One end of a lexicographic interval, as Redis' `zslParseLexRangeItem`
/// reads it: `-` and `+`, which sort before and after every member, or a
/// member after `[` (closed) or `(` (open).
#[derive(Clone, Debug, PartialEq)]
pub enum LexBound {
    Min,
    Max,
    Closed(Vec<u8>),
    Open(Vec<u8>),
}

impl LexBound {
    /// Whether the bound excludes the value it names, as Redis' `minex` or
    /// `maxex`, which `-` and `+` set.
    fn open(&self) -> bool {
        !matches!(self, LexBound::Closed(_))
    }

    /// `value` compared with the bound, as Redis' `sdscmplex`.
    fn cmp_value(&self, value: &[u8]) -> std::cmp::Ordering {
        match self {
            LexBound::Min => std::cmp::Ordering::Greater,
            LexBound::Max => std::cmp::Ordering::Less,
            LexBound::Closed(bound) | LexBound::Open(bound) => value.cmp(bound),
        }
    }
}

/// A lexicographic interval for `ZRANGE ... BYLEX`.
#[derive(Clone, Debug, PartialEq)]
pub struct LexRange {
    pub min: LexBound,
    pub max: LexBound,
}

impl LexRange {
    fn above_min(&self, value: &[u8]) -> bool {
        let cmp = self.min.cmp_value(value);
        if self.min.open() {
            cmp.is_gt()
        } else {
            cmp.is_ge()
        }
    }

    fn below_max(&self, value: &[u8]) -> bool {
        let cmp = self.max.cmp_value(value);
        if self.max.open() {
            cmp.is_lt()
        } else {
            cmp.is_le()
        }
    }

    /// Whether no member can fall between the bounds, as the test at the
    /// top of Redis' `zzlIsInLexRange`.
    fn always_empty(&self) -> bool {
        use std::cmp::Ordering;
        let cmp = match (&self.min, &self.max) {
            (LexBound::Min, LexBound::Min) | (LexBound::Max, LexBound::Max) => Ordering::Equal,
            (LexBound::Min, _) | (_, LexBound::Max) => Ordering::Less,
            (LexBound::Max, _) | (_, LexBound::Min) => Ordering::Greater,
            (
                LexBound::Closed(min) | LexBound::Open(min),
                LexBound::Closed(max) | LexBound::Open(max),
            ) => min.cmp(max),
        };
        cmp.is_gt() || (cmp.is_eq() && (self.min.open() || self.max.open()))
    }
}

/// What `ZRANGE` selects: members by rank, by score, or by member.
#[derive(Clone, Debug, PartialEq)]
pub enum RangeBy {
    /// From index `start` to `stop` inclusive; negative ones count from
    /// the end. As in Redis, a start before the first member is clamped
    /// to it, but a stop before it selects nothing.
    Rank(i64, i64),
    Score(ScoreRange),
    Lex(LexRange),
}

/// A `ZRANGE` query: what to select, in which direction, and, for a range
/// by score or member, how many members to skip and the most to return,
/// where a negative `limit` sets none.
#[derive(Clone, Debug, PartialEq)]
pub struct RangeQuery {
    pub by: RangeBy,
    pub rev: bool,
    pub offset: i64,
    pub limit: i64,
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

/// Which positions a `ZRANGE` query selects.
enum Positions<'a> {
    None,
    /// `count` members from `start`, in order.
    Forward(usize, usize),
    /// `count` members from `first`, in reverse order.
    Backward(usize, usize),
    /// Members from `start`, towards the far bound of `range`, while they
    /// are within it and the query's limit is not reached.
    Walk {
        start: usize,
        range: &'a LexRange,
    },
}

#[derive(Clone, Default)]
pub struct SortedSetRecord {
    by_score: RankTree<Entry>,
    by_member: ShardMap<Arc<[u8]>, OrderedFloat<f64>>,
    /// Whether Redis would have converted this set from a listpack to its
    /// B+ tree encoding by now, for `OBJECT ENCODING` and for a score of
    /// -0, which only a B+ tree keeps. As in Redis, a set never converts
    /// back, unless it is loaded again (see [`Self::loading`]).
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
                        list::listpack_entry_size(&entry.member)
                            + list::listpack_entry_size(fpconv::d2string(entry.score.0).as_bytes())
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

    /// An empty set to load a file's or a `RESTORE` payload's set into,
    /// which keeps every score as given. Call
    /// [`finish_load`](Self::finish_load) once every member of a B+ tree
    /// is added, or [`finish_packed_load`](Self::finish_packed_load) for a
    /// listpack or ziplist.
    pub(crate) fn loading() -> Self {
        Self {
            btree: true,
            ..Self::default()
        }
    }

    /// As Redis' `zsetConvertAfterBulkInsert`: a loaded set that fits a
    /// listpack becomes one, which stores a score of -0 as 0.
    pub(crate) fn finish_load(&mut self) {
        let fits = self.by_score.len() <= LISTPACK_MAX_ENTRIES
            && self
                .by_score
                .iter_from(0)
                .all(|entry| entry.member.len() <= LISTPACK_MAX_VALUE);
        if !fits {
            return;
        }
        self.btree = false;
        let zeros: Vec<Arc<[u8]>> = self
            .by_score
            .iter_from(0)
            .filter(|entry| entry.score.0 == 0.0 && entry.score.0.is_sign_negative())
            .map(|entry| Arc::clone(&entry.member))
            .collect();
        // Replaced, not added: -0 equals 0, so `add` would keep it.
        for member in zeros {
            let zero = OrderedFloat(0.0);
            self.by_score.remove(&Entry {
                score: zero,
                member: Arc::clone(&member),
            });
            self.by_member.insert(Arc::clone(&member), zero);
            self.by_score.insert(Entry {
                score: zero,
                member,
            });
        }
    }

    /// As Redis loads a listpack or ziplist payload: as it is, scores
    /// included, so a `-0` that Redis 7.0 or earlier wrote as text stays
    /// -0, and converted to a B+ tree only for more members than a
    /// listpack holds, whatever their length.
    pub(crate) fn finish_packed_load(&mut self) {
        self.btree = self.by_score.len() > LISTPACK_MAX_ENTRIES;
    }

    pub fn len(&self) -> i64 {
        i64::try_from(self.by_score.len()).unwrap_or(i64::MAX)
    }

    pub fn add(&mut self, member: &[u8], score: f64) -> bool {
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
        // A listpack stores a whole-number score as an integer, as Redis'
        // `zzlInsertAt` does, so -0 becomes 0.
        let score = if self.btree || score.0 != 0.0 {
            score
        } else {
            OrderedFloat(0.0)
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
        member: &[u8],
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

    pub fn remove(&mut self, members: &[&[u8]]) -> i64 {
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
    pub fn members(&self) -> impl Iterator<Item = &[u8]> {
        self.by_score.iter_from(0).map(|e| &*e.member)
    }

    /// The members ranked `start` to `end`, without their scores.
    #[cfg(test)]
    pub fn range(&self, start: i64, end: i64) -> Vec<String> {
        self.query(&RangeQuery {
            by: RangeBy::Rank(start, end),
            rev: false,
            offset: 0,
            limit: -1,
        })
        .into_iter()
        .map(|(member, _)| String::from_utf8_lossy(&member).into_owned())
        .collect()
    }

    /// The members `query` selects, with their scores, in the order Redis'
    /// `zrangeGenericCommand` replies with them.
    pub fn query(&self, query: &RangeQuery) -> Vec<(Arc<[u8]>, f64)> {
        let len = self.by_score.len();
        let positions = match &query.by {
            RangeBy::Rank(start, stop) => self.rank_positions(*start, *stop, query.rev),
            // A bad offset selects nothing, as Redis checks before it
            // looks for the range.
            _ if query.offset < 0 => Positions::None,
            _ if usize::try_from(query.offset).is_ok_and(|offset| offset > 0 && offset >= len) => {
                Positions::None
            }
            RangeBy::Score(range) => self.score_positions(range, query),
            RangeBy::Lex(range) if self.btree => self.btree_lex_positions(range, query),
            RangeBy::Lex(range) => self.listpack_lex_positions(range, query),
        };
        let take = |start: usize, count: usize| {
            self.by_score
                .iter_from(start)
                .take(count)
                .map(|e| (Arc::clone(&e.member), e.score.into_inner()))
        };
        match positions {
            Positions::None => Vec::new(),
            Positions::Forward(start, count) => take(start, count).collect(),
            Positions::Backward(first, count) => {
                let mut members: Vec<_> = take(first, count).collect();
                members.reverse();
                members
            }
            Positions::Walk { start, range } => {
                let rev = query.rev;
                let keep = |member: &[u8]| {
                    if rev {
                        range.above_min(member)
                    } else {
                        range.below_max(member)
                    }
                };
                let mut members = Vec::new();
                let mut limit = query.limit;
                let mut at = Some(start);
                while let Some(i) = at {
                    if limit == 0 {
                        break;
                    }
                    let Some(entry) = self.by_score.iter_from(i).next() else {
                        break;
                    };
                    if !keep(&entry.member) {
                        break;
                    }
                    members.push((Arc::clone(&entry.member), entry.score.into_inner()));
                    // A negative limit sets none, as Redis' count never
                    // reaches zero from below.
                    if limit > 0 {
                        limit -= 1;
                    }
                    at = if rev { i.checked_sub(1) } else { Some(i + 1) };
                }
                members
            }
        }
    }

    /// The positions of members ranked `start` to `stop`, as Redis'
    /// `genericZrangebyrankCommand` sanitises them; with `rev`, ranked from
    /// the last member.
    fn rank_positions(&self, start: i64, stop: i64, rev: bool) -> Positions<'static> {
        let len = i64::try_from(self.by_score.len()).unwrap_or(i64::MAX);
        let start = if start < 0 { len + start } else { start }.max(0);
        let stop = if stop < 0 { len + stop } else { stop };
        if start > stop || start >= len {
            return Positions::None;
        }
        let stop = stop.min(len - 1);
        let count = usize::try_from(stop - start + 1).unwrap_or(0);
        if rev {
            Positions::Backward(usize::try_from(len - 1 - stop).unwrap_or(0), count)
        } else {
            Positions::Forward(usize::try_from(start).unwrap_or(0), count)
        }
    }

    /// The positions of the members with scores in `range`, after the
    /// offset, at most `limit` of them. The members are in score order, so
    /// those in range lie between two lower bounds.
    fn score_positions(&self, range: &ScoreRange, query: &RangeQuery) -> Positions<'static> {
        let low = self
            .by_score
            .count_below(|e| !range.above_min(e.score.into_inner()));
        let high = self
            .by_score
            .count_below(|e| range.below_max(e.score.into_inner()));
        if low >= high {
            return Positions::None;
        }
        let offset = usize::try_from(query.offset).unwrap_or(usize::MAX);
        let wanted = usize::try_from(query.limit).unwrap_or(usize::MAX);
        let count = (high - low).saturating_sub(offset).min(wanted);
        if count == 0 {
            return Positions::None;
        }
        if query.rev {
            Positions::Backward(high - offset - count, count)
        } else {
            Positions::Forward(low + offset, count)
        }
    }

    /// Where Redis' listpack walk for a range by member starts: the first
    /// member not below the near bound, searched from that end, which must
    /// also be within the far bound, as `zzlFirstInLexRange` and
    /// `zzlLastInLexRange` find it. The members need not be in member
    /// order, as when their scores differ, so the walk is followed as is.
    fn listpack_lex_positions<'a>(&self, range: &'a LexRange, query: &RangeQuery) -> Positions<'a> {
        let members: Vec<&[u8]> = self.by_score.iter_from(0).map(|e| &*e.member).collect();
        let (Some(first), Some(last)) = (members.first(), members.last()) else {
            return Positions::None;
        };
        if range.always_empty() || !range.above_min(last) || !range.below_max(first) {
            return Positions::None;
        }
        let found = if query.rev {
            members.iter().rposition(|m| range.below_max(m))
        } else {
            members.iter().position(|m| range.above_min(m))
        };
        let Some(found) = found else {
            return Positions::None;
        };
        let inside = if query.rev {
            range.above_min(members[found])
        } else {
            range.below_max(members[found])
        };
        if !inside {
            return Positions::None;
        }
        self.walk_from(found, range, query)
    }

    /// Where Redis' B+ tree seek for a range by member starts: the near
    /// bound, searched as a member with the first member's score, as
    /// `zbtreeIteratorSeekLex` does.
    fn btree_lex_positions<'a>(&self, range: &'a LexRange, query: &RangeQuery) -> Positions<'a> {
        let len = self.by_score.len();
        let Some(first) = self.by_score.iter_from(0).next() else {
            return Positions::None;
        };
        let score = first.score;
        let bound = if query.rev { &range.max } else { &range.min };
        let found = match (bound, query.rev) {
            (LexBound::Max, true) => len - 1,
            (LexBound::Min, false) => 0,
            (LexBound::Min, true) | (LexBound::Max, false) => return Positions::None,
            (LexBound::Closed(member) | LexBound::Open(member), rev) => {
                let at = self.by_score.count_below(|e| {
                    e.score
                        .cmp(&score)
                        .then_with(|| (*e.member).cmp(member))
                        .is_lt()
                });
                let equal = self
                    .by_score
                    .iter_from(at)
                    .next()
                    .is_some_and(|e| *e.member == **member);
                let open = bound.open();
                if rev {
                    if !equal || open {
                        let Some(at) = at.checked_sub(1) else {
                            return Positions::None;
                        };
                        at
                    } else {
                        at
                    }
                } else {
                    let at = if equal && open { at + 1 } else { at };
                    if at == len {
                        return Positions::None;
                    }
                    at
                }
            }
        };
        self.walk_from(found, range, query)
    }

    /// Skip `query.offset` members from `found`, then walk towards the far
    /// bound, as Redis does once it has found where a range by member
    /// starts.
    fn walk_from<'a>(
        &self,
        found: usize,
        range: &'a LexRange,
        query: &RangeQuery,
    ) -> Positions<'a> {
        let len = self.by_score.len();
        let offset = usize::try_from(query.offset).unwrap_or(usize::MAX);
        let start = if query.rev {
            found.checked_sub(offset)
        } else {
            found.checked_add(offset).filter(|&start| start < len)
        };
        let Some(start) = start else {
            return Positions::None;
        };
        Positions::Walk { start, range }
    }

    pub fn rank(&self, member: &[u8]) -> Option<i64> {
        self.rank_with_score(member).map(|(rank, _)| rank)
    }

    /// The rank of `member` in score order and its score, as Redis'
    /// `zsetRank` gives them for `ZRANK ... WITHSCORE`.
    pub fn rank_with_score(&self, member: &[u8]) -> Option<(i64, f64)> {
        let score = *self.by_member.get(member)?;
        let rank = self
            .by_score
            .count_below(|e| (e.score, &*e.member) < (score, member));
        Some((i64::try_from(rank).ok()?, score.into_inner()))
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.by_member.get(member).map(|s| s.into_inner())
    }

    /// The members and their scores, in score order.
    pub fn entries(&self) -> impl Iterator<Item = (&[u8], f64)> {
        self.by_score
            .iter_from(0)
            .map(|e| (&*e.member, e.score.into_inner()))
    }
}

impl Store {
    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zadd(&self, key: &[u8], members: &[(f64, &[u8])]) -> Result<i64> {
        Ok(self.zadd_with(key, members, ZAddRules::default())?.added)
    }

    /// `ZADD` with its options. Under XX, a missing key stays missing.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value,
    /// `NanScore` if INCR would make a score NaN, and an error for INCR
    /// with more than one member.
    pub fn zadd_with(
        &self,
        key: &[u8],
        members: &[(f64, &[u8])],
        rules: ZAddRules,
    ) -> Result<ZAdded> {
        // Checked before any change: then only a NaN from INCR fails
        // midway, and with one member that failure changes nothing.
        if rules.incr && members.len() > 1 {
            bail!("ERR INCR option supports a single increment-element pair")
        }
        if members.iter().any(|(score, _)| score.is_nan()) {
            bail!(RedisError::NanScore)
        }
        // Nothing to add must not leave an empty set behind.
        if members.is_empty() {
            return Ok(ZAdded::default());
        }
        // One lookup for every member, so the key cannot expire midway.
        let add = |s: &mut SortedSetRecord| {
            s.before_zadd(members.len(), members[0].1.len());
            let mut done = ZAdded::default();
            for &(score, member) in members {
                match s.add_with(member, score, rules) {
                    Ok(ZAddOutcome::Skipped) => {}
                    Ok(ZAddOutcome::Added(score)) => {
                        done.added += 1;
                        done.score = Some(score);
                    }
                    Ok(ZAddOutcome::Updated(score)) => {
                        done.updated += 1;
                        done.score = Some(score);
                    }
                    Ok(ZAddOutcome::Kept(score)) => done.score = Some(score),
                    Err(NanScore) => bail!(RedisError::NanScore),
                }
            }
            let changed = done.added + done.updated > 0;
            Ok((done, changed))
        };
        // As Redis' `zaddGenericCommand`, which reports a change only.
        let event = Some((Classes::ZSET, if rules.incr { "zincr" } else { "zadd" }));
        let done = if rules.only == ZAddOnly::Existing {
            self.with_value_get_mut(key, event, add)
        } else {
            self.with_value_mut(key, event, add)
        };
        done.inspect(|done| self.dirtied(usize::try_from(done.added + done.updated).unwrap_or(0)))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zcard(&self, key: &[u8]) -> Result<i64> {
        let Some(entry) = self.read(key) else {
            return Ok(0);
        };
        let Value::SortedSet(sorted_set) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.len())
    }

    /// The members ranked `start` to `end`, with their scores.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zrange(&self, key: &[u8], start: i64, end: i64) -> Result<Vec<(Arc<[u8]>, f64)>> {
        self.zrange_by(
            key,
            &RangeQuery {
                by: RangeBy::Rank(start, end),
                rev: false,
                offset: 0,
                limit: -1,
            },
        )
    }

    /// The members `query` selects from the set at `key`, with their
    /// scores, as `ZRANGE` replies with them.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zrange_by(&self, key: &[u8], query: &RangeQuery) -> Result<Vec<(Arc<[u8]>, f64)>> {
        let Some(entry) = self.read(key) else {
            return Ok(Vec::new());
        };
        let Value::SortedSet(sorted_set) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.query(query))
    }

    /// The rank of `member` in the sorted set at `key`, in score order,
    /// and its score.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zrank(&self, key: &[u8], member: &[u8]) -> Result<Option<(i64, f64)>> {
        let Some(entry) = self.read(key) else {
            return Ok(None);
        };
        let Value::SortedSet(sorted_set) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.rank_with_score(member))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zrem(&self, key: &[u8], members: &[&[u8]]) -> Result<i64> {
        // Removing nothing must not copy a set that a snapshot shares.
        if let Some(entry) = self.live_untouched(key) {
            if let Value::SortedSet(set) = &entry.value {
                if members.iter().all(|member| set.score(member).is_none()) {
                    // The lookup counts as an access, as Redis' does.
                    self.accessed(&entry);
                    return Ok(0);
                }
            }
        }
        self.with_value_get_mut(
            key,
            Some((Classes::ZSET, "zrem")),
            |s: &mut SortedSetRecord| {
                let removed = s.remove(members);
                Ok((removed, removed > 0))
            },
        )
        .inspect(|&removed| self.dirtied(usize::try_from(removed).unwrap_or(0)))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn zscore(&self, key: &[u8], member: &[u8]) -> Result<Option<f64>> {
        let Some(entry) = self.read(key) else {
            return Ok(None);
        };
        let Value::SortedSet(sorted_set) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(sorted_set.score(member))
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn geodist(&self, key: &[u8], member1: &[u8], member2: &[u8]) -> Result<Option<f64>> {
        let (score1, score2) = {
            let Some(entry) = self.read(key) else {
                return Ok(None);
            };
            let Value::SortedSet(sorted_set) = &entry.value else {
                bail!(RedisError::WrongType);
            };
            (sorted_set.score(member1), sorted_set.score(member2))
        };
        match (score1, score2) {
            (Some(score1), Some(score2)) => {
                let (lat1, lon1) = geo::decode_score(score1);
                let (lat2, lon2) = geo::decode_score(score2);
                let distance = geo::get_distance(lon1, lat1, lon2, lat2);
                Ok(Some(distance))
            }
            _ => Ok(None),
        }
    }

    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn geopos(&self, key: &[u8], members: &[&[u8]]) -> Result<Vec<Option<(f64, f64)>>> {
        let Some(entry) = self.read(key) else {
            return Ok(vec![None; members.len()]);
        };
        let Value::SortedSet(sorted_set) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        let positions = members
            .iter()
            .map(|member| {
                sorted_set.score(member).map(|score| {
                    let (latitude, longitude) = geo::decode_score(score);
                    (latitude, longitude)
                })
            })
            .collect();
        Ok(positions)
    }

    /// The sorted set at `key`, for GEOSEARCH to read, as Redis'
    /// `georadiusGeneric` looks it up: `None` if there is none.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-sorted-set value.
    pub fn geo_set(&self, key: &[u8]) -> Result<Option<Arc<SortedSetRecord>>> {
        match self.read(key).as_deref().map(|entry| &entry.value) {
            None => Ok(None),
            Some(Value::SortedSet(sorted_set)) => Ok(Some(Arc::clone(sorted_set))),
            Some(_) => bail!(RedisError::WrongType),
        }
    }

    /// Replace `key` with a sorted set of `members`, or delete it if there
    /// are none, as GEOSEARCHSTORE stores its results, with its events.
    /// Returns whether the store changed.
    pub fn geo_store(&self, key: &[u8], members: &[(&[u8], f64)]) -> bool {
        if members.is_empty() {
            // TODO(#12): as for `SORT ... STORE`, an expired but still stored destination is
            // dropped here as an expiry (a `DEL` is propagated and `GEOSEARCHSTORE` is not), where
            // Redis counts the delete as a change and propagates the command.
            return self.del(&[key]) > 0;
        }
        // As Redis' `zsetTypeCreate`, sized for the results.
        let mut set = SortedSetRecord::new();
        set.before_zadd(members.len(), 0);
        for &(member, score) in members {
            set.add(member, score);
        }
        // As Redis' `setKey`, a key replaced counts as accessed by its
        // lookup and keeps its clock.
        let old = self.live(key).map(|entry| entry.lru());
        let replaced = self.put_restored(key, Value::SortedSet(Arc::new(set)), None, None, None);
        if let Some(lru) = old {
            if let Some(entry) = self.entries.borrow().get(key) {
                self.stamp_replacing(entry, || Some(lru));
            }
        }
        self.notify_stored(key, replaced, "zset");
        self.notify(Classes::ZSET, "geosearchstore", key);
        // A change for each member stored, as Redis counts, the first
        // counted by `put_restored`.
        self.dirtied(members.len() - 1);
        true
    }
}

/// A member GEOSEARCH found, as Redis' `geoPoint`.
#[derive(Clone, Debug)]
pub struct GeoPoint {
    pub member: Arc<[u8]>,
    pub score: f64,
    pub longitude: f64,
    pub latitude: f64,
    /// From the center of the search, in meters.
    pub distance: f64,
}

impl SortedSetRecord {
    /// The members in `shape`, as Redis' GEOSEARCH finds them: box by
    /// box, in the order `membersOfAllNeighbors` scans the geohash boxes
    /// around the center, and in score order within a box. With a `limit`
    /// other than 0, as for `ANY`, the search stops once it has found that
    /// many.
    #[must_use]
    pub fn geo_search(&self, shape: &Shape, limit: usize) -> Vec<GeoPoint> {
        let mut found = Vec::new();
        let full = |found: &Vec<GeoPoint>| limit != 0 && found.len() >= limit;
        for (min, max) in geo::search_boxes(shape) {
            if full(&found) {
                break;
            }
            let start = self.by_score.count_below(|e| e.score < OrderedFloat(min));
            for entry in self.by_score.iter_from(start) {
                let score = entry.score.into_inner();
                if score >= max {
                    break;
                }
                let (latitude, longitude) = geo::decode_score(score);
                if let Some(distance) = shape.distance_to(longitude, latitude) {
                    found.push(GeoPoint {
                        member: Arc::clone(&entry.member),
                        score,
                        longitude,
                        latitude,
                        distance,
                    });
                    if full(&found) {
                        break;
                    }
                }
            }
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap};

    use tokio::time::Instant;

    use super::*;

    #[test]
    fn test_range() {
        let mut sorted_set = SortedSetRecord::new();
        sorted_set.add(b"a", 1.0);
        sorted_set.add(b"b", 2.0);
        sorted_set.add(b"c", 3.0);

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
        sorted_set.add(b"a", 1.0);
        sorted_set.add(b"b", 2.0);
        sorted_set.add(b"c", 3.0);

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
            .map(|e| String::from_utf8_lossy(&e.member).into_owned())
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
                assert_eq!(
                    set.remove(&[member.as_bytes()]) == 1,
                    remove(&mut model, &member)
                );
            } else {
                assert_eq!(
                    set.add(member.as_bytes(), score),
                    add(&mut model, &member, score)
                );
            }
            assert_eq!(usize::try_from(set.len()).unwrap(), model.0.len());
            if step % 2_000 != 0 {
                continue;
            }
            set.by_score.check();
            let ordered: Vec<String> = model.0.iter().map(|(_, m)| m.clone()).collect();
            assert!(set
                .entries()
                .eq(model.0.iter().map(|(s, m)| (m.as_bytes(), s.into_inner()))));
            for (rank, member) in ordered.iter().enumerate().step_by(53) {
                assert_eq!(
                    set.rank(member.as_bytes()),
                    Some(i64::try_from(rank).unwrap())
                );
                assert_eq!(set.score(member.as_bytes()), model.1.get(member).copied());
                assert_eq!(
                    set.rank_with_score(member.as_bytes()),
                    Some((i64::try_from(rank).unwrap(), model.1[member],))
                );
            }
            assert_eq!(set.rank(b"absent"), None);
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
            set.add(format!("m{i}").as_bytes(), f64::from(i));
        }
        let shared = set.clone();
        set.add(b"new", 0.5);
        set.add(b"m10", -1.0);
        set.remove(&[&b"m20"[..]]);
        // Three writes to the tree and three to the map, each copying a
        // path or a shard and its group, with room for rebalancing.
        assert!(set.by_score.nodes_not_shared_with(&shared.by_score) <= 12 * set.by_score.depth());
        assert!(set.by_member.parts_not_shared_with(&shared.by_member) <= 9);
        assert_eq!(shared.len(), 100_000);
        assert_eq!(shared.rank(b"m10"), Some(10));
        assert_eq!(shared.score(b"m20"), Some(20.0));
        assert_eq!(shared.score(b"new"), None);
        assert_eq!(set.rank(b"m10"), Some(0));
        assert_eq!(set.score(b"m20"), None);
        assert_eq!(set.range(0, 2), ["m10", "m0", "new"]);
    }

    /// `ZADD key` with `members`, as the store runs it.
    fn zadd(set: &mut SortedSetRecord, members: &[String]) {
        set.before_zadd(members.len(), members[0].len());
        for (score, member) in (0..).map(f64::from).zip(members) {
            set.add(member.as_bytes(), score);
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
        set.remove(&[&b"m200"[..], &b"m1"[..], &b"m2"[..]]);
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

    #[test]
    fn zrem_on_a_missing_key_does_not_create_it() {
        let store = Store::default();
        assert_eq!(store.zrem(b"z", &[&b"m"[..]]).unwrap(), 0);
        assert_eq!(store.type_(b"z"), "none");
    }

    #[test]
    fn a_failed_zadd_changes_nothing() {
        let store = Store::default();
        store
            .zadd(b"z", &[(1.0, &b"a"[..]), (f64::INFINITY, &b"b"[..])])
            .unwrap();
        let incr = ZAddRules {
            incr: true,
            ..ZAddRules::default()
        };
        let err = store
            .zadd_with(
                b"z",
                &[(1.0, &b"a"[..]), (f64::NEG_INFINITY, &b"b"[..])],
                incr,
            )
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "ERR INCR option supports a single increment-element pair"
        );
        let err = store
            .zadd_with(b"z", &[(f64::NEG_INFINITY, &b"b"[..])], incr)
            .unwrap_err();
        assert_eq!(err.to_string(), "ERR resulting score is not a number (NaN)");
        // A NaN given as a score is refused before the members before it
        // are added.
        let err = store
            .zadd(b"z", &[(2.0, &b"a"[..]), (f64::NAN, &b"b"[..])])
            .unwrap_err();
        assert_eq!(err.to_string(), "ERR resulting score is not a number (NaN)");
        assert_eq!(store.zscore(b"z", b"a").unwrap(), Some(1.0));
        assert_eq!(store.zscore(b"z", b"b").unwrap(), Some(f64::INFINITY));
    }

    /// Prints what sorted set commands cost with no snapshot holding the
    /// set. Run it with
    /// `cargo test --release --lib -- --ignored --nocapture zset_cost`.
    #[test]
    #[ignore = "a measurement, not a check"]
    fn zset_cost() {
        const N: u32 = 1_000_000;
        fn time(what: &str, ops: u32, f: impl FnOnce()) {
            let start = Instant::now();
            f();
            eprintln!("{what}: {:?} per call", start.elapsed() / ops);
        }
        // Scores in a fixed pseudo-random order, so inserts land all over
        // the set rather than at one end.
        let mut seed: u32 = 1;
        let mut next = move || {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            f64::from(seed >> 8)
        };
        let members: Vec<String> = (0..N).map(|i| format!("member:{i}")).collect();
        let scores: Vec<f64> = (0..N).map(|_| next()).collect();
        let store = Store::default();
        time("ZADD of a new member", N, || {
            for (member, &score) in members.iter().zip(&scores) {
                store.zadd(b"z", &[(score, member.as_bytes())]).unwrap();
            }
        });
        time("ZADD that changes a score", N, || {
            for member in &members {
                store.zadd(b"z", &[(next(), member.as_bytes())]).unwrap();
            }
        });
        time("ZSCORE", N, || {
            for member in &members {
                store.zscore(b"z", member.as_bytes()).unwrap();
            }
        });
        time("ZRANK", N, || {
            for member in &members {
                store.zrank(b"z", member.as_bytes()).unwrap();
            }
        });
        time("ZRANGE of 100 members", N / 10, || {
            for _ in 0..N / 10 {
                store.zrange(b"z", 0, 99).unwrap();
            }
        });
        time("ZRANGE of 100 members from the middle", N / 10, || {
            for _ in 0..N / 10 {
                store.zrange(b"z", 500_000, 500_099).unwrap();
            }
        });
        time("ZREM until empty", N, || {
            for member in &members {
                store.zrem(b"z", &[member.as_bytes()]).unwrap();
            }
        });
    }
}
