//! A stream's idempotent producers (IDMP), as Redis 8.12 keeps them for
//! `XADD ... IDMP pid iid` and `XADD ... IDMPAUTO pid`: for each producer
//! ID, the idempotent IDs (IIDs) it added recently and the entry each one
//! added, so that a retried `XADD` returns that entry instead of appending
//! again.
//!
//! An IID expires once its entry's millisecond is `IDMP-DURATION` seconds
//! in the past, and a producer keeps at most `IDMP-MAXSIZE` IIDs, dropping
//! its oldest. Expired IIDs go before each write that looks them up or
//! adds one, and, as in Redis' cron, from a pass every second over the
//! streams that hold any (see `Store::expire_idmp`), so an idle stream
//! frees them too.
//!
//! Copying on write after a snapshot copies a pointer per producer and the
//! index of their oldest IIDs; a producer's IIDs are copied only when that
//! producer is written.
//!
//! ```text
//! producers    pid -> ids      { iid -> entry ID, ... }      finds a duplicate
//!                     order    [ (entry ID, iid), ... ]      oldest first
//!                                    |
//!                                    v
//! oldest       { (entry ID of a producer's oldest IID, pid), ... }
//!                                                            where expiry starts
//! ```

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use ahash::RandomState;
use xxhash_rust::xxh3::Xxh3;

use super::stream::StreamEntryId;

/// Redis' defaults, `stream-idmp-duration` and `stream-idmp-maxsize`.
pub const DEFAULT_DURATION: u64 = 100;
pub const DEFAULT_MAX_SIZE: u64 = 100;

/// What `XCFGSET` accepts for `IDMP-DURATION`, in seconds, and for
/// `IDMP-MAXSIZE`, in IIDs per producer.
pub const DURATION_RANGE: RangeInclusive<u64> = 1..=86_400;
pub const MAX_SIZE_RANGE: RangeInclusive<u64> = 1..=10_000;

/// A producer ID or an IID. Both are binary: an `IDMPAUTO` IID is a hash.
type Name = Arc<[u8]>;

/// A producer ID, and its IIDs with their entries, oldest first.
pub type ProducerIids<'a> = (&'a [u8], Vec<(&'a [u8], StreamEntryId)>);

/// The IDMP configuration, IIDs, and counters of one stream.
#[derive(Clone, Debug)]
pub struct Idmp {
    duration: u64,
    max_size: u64,
    /// IIDs ever recorded, and duplicates ever found, as Redis'
    /// `iids-added` and `iids-duplicates`.
    added: u64,
    duplicates: u64,
    /// In producer ID order, as Redis saves them.
    producers: BTreeMap<Name, Arc<Producer>>,
    /// Each producer's oldest IID's entry, so expiry starts at the oldest
    /// IID of the whole stream without visiting every producer.
    oldest: BTreeSet<(StreamEntryId, Name)>,
}

/// One producer's IIDs, in the order they were recorded, which is also
/// the order of their entries.
#[derive(Clone, Debug, Default)]
struct Producer {
    ids: HashMap<Name, StreamEntryId, RandomState>,
    order: VecDeque<(StreamEntryId, Name)>,
}

impl Default for Idmp {
    fn default() -> Self {
        Self {
            duration: DEFAULT_DURATION,
            max_size: DEFAULT_MAX_SIZE,
            added: 0,
            duplicates: 0,
            producers: BTreeMap::new(),
            oldest: BTreeSet::new(),
        }
    }
}

impl Idmp {
    /// The state an RDB holds before its IIDs, which `load` then adds.
    pub(super) fn with_config(duration: u64, max_size: u64, added: u64, duplicates: u64) -> Self {
        Self {
            duration,
            max_size,
            added,
            duplicates,
            ..Self::default()
        }
    }

    pub fn duration(&self) -> u64 {
        self.duration
    }

    pub fn max_size(&self) -> u64 {
        self.max_size
    }

    pub fn added(&self) -> u64 {
        self.added
    }

    pub fn duplicates(&self) -> u64 {
        self.duplicates
    }

    /// Whether this is what a stream that never used IDMP holds, which an
    /// RDB need not record.
    pub fn is_default(&self) -> bool {
        self.duration == DEFAULT_DURATION
            && self.max_size == DEFAULT_MAX_SIZE
            && self.added == 0
            && self.duplicates == 0
            && self.producers.is_empty()
    }

    /// The newest millisecond at which an entry's IID has expired at
    /// `now_ms`, as Redis' `mstime - duration * 1000`.
    fn cutoff(&self, now_ms: u64) -> u64 {
        now_ms.saturating_sub(self.duration.saturating_mul(1000))
    }

    /// Whether some IID has expired at `now_ms`.
    pub fn expires_by(&self, now_ms: u64) -> bool {
        let cutoff = self.cutoff(now_ms);
        self.oldest
            .first()
            .is_some_and(|(id, _)| id.parts().0 <= cutoff)
    }

    /// Removes the IIDs that have expired at `now_ms`, and the producers
    /// left with none.
    pub fn expire(&mut self, now_ms: u64) {
        let cutoff = self.cutoff(now_ms);
        while let Some((id, pid)) = self.oldest.first().cloned() {
            if id.parts().0 > cutoff {
                break;
            }
            self.oldest.pop_first();
            let Some(producer) = self.producers.get_mut(&pid) else {
                continue;
            };
            let producer = Arc::make_mut(producer);
            while let Some((id, iid)) = producer.order.front() {
                if id.parts().0 > cutoff {
                    break;
                }
                producer.ids.remove(iid);
                producer.order.pop_front();
            }
            match producer.order.front() {
                Some((id, _)) => {
                    self.oldest.insert((*id, pid));
                }
                None => {
                    self.producers.remove(&pid);
                }
            }
        }
    }

    /// The entry `pid` added with `iid`, if it is still tracked.
    pub fn find(&self, pid: &[u8], iid: &[u8]) -> Option<StreamEntryId> {
        self.producers.get(pid)?.ids.get(iid).copied()
    }

    /// Counts a duplicate `XADD`.
    pub fn count_duplicate(&mut self) {
        self.duplicates += 1;
    }

    /// Records that `pid` added `id` with `iid`, as Redis'
    /// `idmpInsertEntry`. An IID still tracked, as a leader's or the
    /// AOF's `XADD` can find it, now maps to `id`, and moves to the end.
    /// Then the producer's oldest IID goes if it holds too many.
    pub fn record(&mut self, pid: &[u8], iid: &[u8], id: StreamEntryId) {
        let pid = match self.producers.get_key_value(pid) {
            Some((pid, _)) => Name::clone(pid),
            None => Name::from(pid),
        };
        let producer = Arc::make_mut(self.producers.entry(Name::clone(&pid)).or_default());
        let old_head = producer.order.front().map(|(id, _)| *id);
        if let Some(stale) = producer.ids.get_mut(iid) {
            let at = producer
                .order
                .iter()
                .position(|(old, name)| old == stale && **name == *iid);
            if let Some((_, name)) = at.and_then(|at| producer.order.remove(at)) {
                producer.order.push_back((id, name));
            }
            *stale = id;
        } else {
            let iid = Name::from(iid);
            producer.ids.insert(Name::clone(&iid), id);
            producer.order.push_back((id, iid));
            // At most one goes, and only for a new IID, as in Redis, even
            // if a loaded producer holds more than the limit.
            if u64::try_from(producer.ids.len()).unwrap_or(u64::MAX) > self.max_size {
                if let Some((_, iid)) = producer.order.pop_front() {
                    producer.ids.remove(&iid);
                }
            }
        }
        self.added += 1;
        let new_head = producer.order.front().map(|(id, _)| *id);
        if old_head != new_head {
            if let Some(old) = old_head {
                self.oldest.remove(&(old, Name::clone(&pid)));
            }
            if let Some(new) = new_head {
                self.oldest.insert((new, pid));
            }
        }
    }

    /// Adds an IID read from an RDB, after the ones `pid` already has, as
    /// Redis' loader does: one already there is skipped.
    pub(super) fn load(&mut self, pid: &[u8], iid: &[u8], id: StreamEntryId) {
        let producer = Arc::make_mut(self.producers.entry(Name::from(pid)).or_default());
        if producer.ids.contains_key(iid) {
            return;
        }
        let iid = Name::from(iid);
        producer.ids.insert(Name::clone(&iid), id);
        producer.order.push_back((id, iid));
        if producer.order.len() == 1 {
            self.oldest.insert((id, Name::from(pid)));
        }
    }

    /// Sets `XCFGSET`'s parameters. A value that changes drops every IID,
    /// as in Redis; the same value keeps them, so producers can each set
    /// it before they start. Returns whether anything changed.
    pub fn configure(&mut self, duration: Option<u64>, max_size: Option<u64>) -> bool {
        let mut changed = false;
        if let Some(duration) = duration.filter(|&d| d != self.duration) {
            self.duration = duration;
            changed = true;
        }
        if let Some(max_size) = max_size.filter(|&m| m != self.max_size) {
            self.max_size = max_size;
            changed = true;
        }
        if changed {
            self.producers.clear();
            self.oldest.clear();
        }
        changed
    }

    /// Each producer, and its IIDs with their entries, oldest first, as
    /// an RDB holds them.
    pub fn producers(&self) -> Vec<ProducerIids<'_>> {
        self.producers
            .iter()
            .map(|(pid, producer)| {
                let iids = producer
                    .order
                    .iter()
                    .map(|(id, iid)| (&**iid, *id))
                    .collect();
                (&**pid, iids)
            })
            .collect()
    }

    /// Whether no producer holds an IID: one left with none is removed.
    pub fn is_empty(&self) -> bool {
        self.producers.is_empty()
    }

    /// How many IIDs every producer holds together.
    pub fn iid_count(&self) -> usize {
        self.producers.values().map(|p| p.order.len()).sum()
    }
}

/// The time IIDs expire by, in milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// The IID `XADD ... IDMPAUTO` derives from an entry's fields and values,
/// as Redis' `createIdempotencyHash`: the 128-bit XXH3 of each field, its
/// length as 8 bytes, and its value, combined so that the order of the
/// pairs does not matter. The bytes are the hash's low then high 64 bits,
/// little-endian, as Redis stores them on the platforms it runs on, so an
/// IID loaded from Redis' RDB matches.
pub fn auto_iid<'a>(pairs: impl IntoIterator<Item = (&'a [u8], &'a [u8])>) -> [u8; 16] {
    let (mut sum_lo, mut sum_hi, mut xor_lo, mut xor_hi) = (0u64, 0u64, 0u64, 0u64);
    let mut state = Xxh3::new();
    for (field, value) in pairs {
        state.reset();
        state.update(field);
        state.update(&u64::try_from(field.len()).unwrap_or(u64::MAX).to_le_bytes());
        state.update(value);
        let hash = state.digest128();
        // Splits the hash into its low and high 64 bits.
        #[allow(clippy::cast_possible_truncation)]
        let (lo, hi) = (hash as u64, (hash >> 64) as u64);
        sum_lo = sum_lo.wrapping_add(lo);
        sum_hi = sum_hi.wrapping_add(hi);
        xor_lo ^= lo;
        xor_hi ^= hi;
    }
    let lo = sum_lo ^ xor_hi.rotate_left(1);
    let hi = sum_hi ^ xor_lo.rotate_left(1);
    let mut iid = [0; 16];
    iid[..8].copy_from_slice(&lo.to_le_bytes());
    iid[8..].copy_from_slice(&hi.to_le_bytes());
    iid
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(ms: u64) -> StreamEntryId {
        StreamEntryId::new(ms, 0)
    }

    #[test]
    fn records_and_finds_per_producer() {
        let mut idmp = Idmp::default();
        idmp.record(b"p1", b"a", id(1));
        idmp.record(b"p2", b"a", id(2));
        assert_eq!(idmp.find(b"p1", b"a"), Some(id(1)));
        assert_eq!(idmp.find(b"p2", b"a"), Some(id(2)));
        assert_eq!(idmp.find(b"p1", b"b"), None);
        assert_eq!(idmp.find(b"p3", b"a"), None);
        assert_eq!(idmp.added(), 2);
    }

    #[test]
    fn a_producer_keeps_at_most_max_size_iids() {
        let mut idmp = Idmp::default();
        assert!(idmp.configure(None, Some(2)));
        for (ms, iid) in [(1, b"a"), (2, b"b"), (3, b"c")] {
            idmp.record(b"p", iid, id(ms));
        }
        assert_eq!(idmp.find(b"p", b"a"), None);
        assert_eq!(idmp.find(b"p", b"b"), Some(id(2)));
        assert_eq!(idmp.find(b"p", b"c"), Some(id(3)));
        // The index follows the producer's new oldest IID.
        assert_eq!(idmp.oldest.first().map(|(id, _)| *id), Some(id(2)));
    }

    #[test]
    fn a_tracked_iid_moves_to_the_end_with_its_new_entry() {
        let mut idmp = Idmp::default();
        idmp.record(b"p", b"a", id(1));
        idmp.record(b"p", b"b", id(2));
        idmp.record(b"p", b"a", id(3));
        assert_eq!(idmp.find(b"p", b"a"), Some(id(3)));
        let producers = idmp.producers();
        let iids: Vec<_> = producers[0].1.iter().map(|&(iid, id)| (iid, id)).collect();
        assert_eq!(iids, [(&b"b"[..], id(2)), (&b"a"[..], id(3))]);
        assert_eq!(idmp.oldest.first().map(|(id, _)| *id), Some(id(2)));
        assert_eq!(idmp.added(), 3);
    }

    #[test]
    fn iids_expire_after_the_duration() {
        let mut idmp = Idmp::default();
        assert!(idmp.configure(Some(1), None));
        idmp.record(b"old", b"a", id(1000));
        idmp.record(b"p", b"b", id(1500));
        idmp.record(b"p", b"c", id(2500));
        assert!(!idmp.expires_by(1999));
        assert!(idmp.expires_by(2000));
        // At 2.5 s, every IID of an entry at or before 1.5 s has expired.
        idmp.expire(2500);
        assert_eq!(idmp.find(b"old", b"a"), None);
        assert_eq!(idmp.find(b"p", b"b"), None);
        assert_eq!(idmp.find(b"p", b"c"), Some(id(2500)));
        assert_eq!(idmp.producers.len(), 1);
        assert_eq!(idmp.oldest.len(), 1);
        idmp.expire(3500);
        assert!(idmp.producers.is_empty() && idmp.oldest.is_empty());
    }

    #[test]
    fn changing_the_config_drops_every_iid() {
        let mut idmp = Idmp::default();
        idmp.record(b"p", b"a", id(1));
        assert!(!idmp.configure(Some(DEFAULT_DURATION), Some(DEFAULT_MAX_SIZE)));
        assert_eq!(idmp.find(b"p", b"a"), Some(id(1)));
        assert!(idmp.configure(Some(5), None));
        assert_eq!(idmp.find(b"p", b"a"), None);
        assert!(idmp.oldest.is_empty());
        // The counters stay.
        assert_eq!(idmp.added(), 1);
    }

    #[test]
    fn a_copy_shares_the_producers_it_does_not_write() {
        let mut idmp = Idmp::default();
        idmp.record(b"p1", b"a", id(1));
        idmp.record(b"p2", b"a", id(1));
        let snapshot = idmp.clone();
        idmp.record(b"p2", b"b", id(2));
        assert!(Arc::ptr_eq(
            &idmp.producers[&b"p1"[..]],
            &snapshot.producers[&b"p1"[..]]
        ));
        assert!(!Arc::ptr_eq(
            &idmp.producers[&b"p2"[..]],
            &snapshot.producers[&b"p2"[..]]
        ));
        assert_eq!(snapshot.find(b"p2", b"b"), None);
    }

    #[test]
    fn auto_iid_ignores_pair_order_but_not_pairing() {
        let ab = auto_iid([(&b"a"[..], &b"1"[..]), (b"b", b"2")]);
        let ba = auto_iid([(&b"b"[..], &b"2"[..]), (b"a", b"1")]);
        let swapped = auto_iid([(&b"a"[..], &b"2"[..]), (b"b", b"1")]);
        // The field's length separates it from the value.
        let joined = auto_iid([(&b"a1"[..], &b""[..]), (b"b", b"2")]);
        assert_eq!(ab, ba);
        assert_ne!(ab, swapped);
        assert_ne!(ab, joined);
    }
}
