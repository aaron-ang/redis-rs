//! A stream stored in shared chunks, so that copying it on write (see
//! `ValueVariant::from_value_mut`) costs a pointer per chunk plus the last
//! chunk, not the whole stream, as with `ListRecord`.

use std::{cmp::Ordering, fmt, str::FromStr, sync::Arc, time::SystemTime};

use anyhow::Result;

use crate::types::RedisError;

/// The most entries a chunk holds. A first write after a snapshot copies a
/// pointer per chunk and the entries of the last chunk, so this balances
/// the two.
const CHUNK: usize = 128;

type Chunk = Vec<(StreamEntryId, StreamFields)>;

/// A stream's entries, in ID order, in chunks that clones share until one
/// is written.
///
/// Entries are only appended, so every chunk but the last is full and no
/// chunk is empty. A lookup by ID binary-searches the chunks by their last
/// ID, then the entries of one chunk.
#[derive(Clone)]
pub struct StreamRecord {
    chunks: Vec<Arc<Chunk>>,
    len: usize,
    last_entry_id: StreamEntryId,
}

impl StreamRecord {
    pub fn new() -> Self {
        Self {
            chunks: Vec::new(),
            len: 0,
            last_entry_id: StreamEntryId::default(),
        }
    }

    /// A stream restored from a snapshot, from its entries in increasing ID
    /// order. `last_entry_id` may be past the newest entry if entries were
    /// deleted, so new IDs keep increasing.
    ///
    /// # Errors
    /// Returns an error if `last_entry_id` is before the newest entry, as
    /// only a damaged file holds, since an `XADD` between the two would then
    /// append an entry out of order.
    pub(super) fn from_entries(
        entries: impl IntoIterator<Item = (StreamEntryId, StreamFields)>,
        last_entry_id: StreamEntryId,
    ) -> Result<Self> {
        let mut stream = Self::new();
        for (id, fields) in entries {
            debug_assert!(stream.last_id().is_none_or(|last| last < id));
            stream.push(id, fields);
        }
        if let Some(newest) = stream.last_id() {
            anyhow::ensure!(
                newest <= last_entry_id,
                "Stream last ID {last_entry_id} is before its newest entry {newest}"
            );
        }
        stream.last_entry_id = last_entry_id;
        Ok(stream)
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub(super) fn entries(&self) -> impl Iterator<Item = (&StreamEntryId, &StreamFields)> {
        self.chunks
            .iter()
            .flat_map(|chunk| chunk.iter().map(|(id, fields)| (id, fields)))
    }

    pub fn last_entry_id(&self) -> StreamEntryId {
        self.last_entry_id
    }

    pub fn xadd(&mut self, entry_id_str: &str, values: StreamFields) -> Result<StreamEntryId> {
        let entry_id = self.generate_entry_id(entry_id_str)?;
        self.validate_entry_id(entry_id)?;

        self.push(entry_id, values);
        Ok(entry_id)
    }

    /// Appends an entry whose ID is after every other.
    fn push(&mut self, id: StreamEntryId, fields: StreamFields) {
        match self.chunks.last_mut() {
            Some(chunk) if chunk.len() < CHUNK => Arc::make_mut(chunk).push((id, fields)),
            _ => {
                // A stream that already filled a chunk is likely to fill
                // this one too, so it gets room for a full chunk at once; a
                // new stream starts small.
                let mut chunk = if self.chunks.is_empty() {
                    Chunk::new()
                } else {
                    Chunk::with_capacity(CHUNK)
                };
                chunk.push((id, fields));
                self.chunks.push(Arc::new(chunk));
            }
        }
        self.len += 1;
    }

    /// How many of this stream's chunks `other` does not share.
    #[cfg(test)]
    fn chunks_not_shared_with(&self, other: &Self) -> usize {
        self.chunks
            .iter()
            .filter(|chunk| !other.chunks.iter().any(|theirs| Arc::ptr_eq(chunk, theirs)))
            .count()
    }

    /// The ID of the newest entry still in the stream.
    fn last_id(&self) -> Option<StreamEntryId> {
        Some(self.chunks.last()?.last()?.0)
    }

    /// Copies of the entries from `start` to `end`, inclusive, leaving out
    /// `start` itself if `start_exclusive`.
    pub fn xrange(
        &self,
        start: StreamEntryId,
        end: StreamEntryId,
        start_exclusive: bool,
    ) -> StreamValue {
        let before = |id: StreamEntryId| {
            if start_exclusive {
                id <= start
            } else {
                id < start
            }
        };
        // No chunk is empty, so each has a last entry.
        let first = self
            .chunks
            .partition_point(|chunk| chunk.last().is_some_and(|&(id, _)| before(id)));
        let mut result = Vec::new();
        for (i, chunk) in self.chunks[first..].iter().enumerate() {
            let from = if i == 0 {
                chunk.partition_point(|&(id, _)| before(id))
            } else {
                0
            };
            let entries = &chunk[from..];
            let to = entries.partition_point(|&(id, _)| id <= end);
            result.extend_from_slice(&entries[..to]);
            if to < entries.len() {
                break;
            }
        }
        StreamValue(result)
    }

    /// The ID an `XADD` with `entry_id` appends with: `*` for the current
    /// time, `ms-*` for the next sequence number in millisecond `ms`, or an
    /// explicit ID, which `validate_entry_id` then checks.
    ///
    /// # Errors
    /// In Redis's order, after parsing: `XAddIdTooSmall` for an explicit
    /// `0-0`; then `XAddStreamExhausted` for any ID once the last ID is the
    /// largest possible; then `XAddIdInvalidSequence` for an `ms-*` whose
    /// millisecond is before the last ID's, or equal to it while the last
    /// sequence number is already the largest possible.
    fn generate_entry_id(&self, entry_id: &str) -> Result<StreamEntryId> {
        enum Requested {
            Now,
            NextIn(u64),
            Exact(StreamEntryId),
        }

        let requested = if entry_id == "*" {
            Requested::Now
        } else {
            let (ts_str, seq_no_str) = entry_id
                .split_once('-')
                .ok_or_else(|| anyhow::anyhow!(RedisError::InvalidEntryId))?;
            if seq_no_str == "*" {
                Requested::NextIn(ts_str.parse()?)
            } else {
                Requested::Exact(entry_id.parse()?)
            }
        };
        if matches!(requested, Requested::Exact(id) if id == StreamEntryId::default()) {
            anyhow::bail!(RedisError::XAddIdTooSmall);
        }
        let last = self.last_entry_id;
        if last == StreamEntryId::MAX {
            anyhow::bail!(RedisError::XAddStreamExhausted);
        }

        match requested {
            Requested::Now => {
                let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?;
                let ts_ms = u64::try_from(now.as_millis())?;
                if ts_ms > last.ts_ms {
                    Ok(StreamEntryId::new(ts_ms, 0))
                } else {
                    // The clock is not past the last ID, so the new ID comes
                    // right after it, in the next millisecond if the last
                    // sequence number is the largest possible.
                    last.next()
                        .ok_or_else(|| anyhow::anyhow!(RedisError::XAddStreamExhausted))
                }
            }
            Requested::NextIn(ts_ms) => match ts_ms.cmp(&last.ts_ms) {
                Ordering::Less => anyhow::bail!(RedisError::XAddIdInvalidSequence),
                // Unlike `*`, `ms-*` never moves on to the next millisecond.
                Ordering::Equal => last
                    .seq_no
                    .checked_add(1)
                    .map(|seq_no| StreamEntryId::new(ts_ms, seq_no))
                    .ok_or_else(|| anyhow::anyhow!(RedisError::XAddIdInvalidSequence)),
                Ordering::Greater => Ok(StreamEntryId::new(ts_ms, 0)),
            },
            Requested::Exact(id) => Ok(id),
        }
    }

    fn validate_entry_id(&mut self, entry_id: StreamEntryId) -> Result<()> {
        // `generate_entry_id` already rejected `0-0`.
        if entry_id <= self.last_entry_id {
            anyhow::bail!(RedisError::XAddIdInvalidSequence);
        }
        self.last_entry_id = entry_id;
        Ok(())
    }
}

/// An entry's fields and values, in the order they were added. Redis keeps
/// them in order, duplicates included, and never looks one up by name.
pub type StreamFields = Vec<(String, String)>;

/// Entries copied out of a stream, in ID order.
#[derive(Clone)]
pub struct StreamValue(Vec<(StreamEntryId, StreamFields)>);

impl StreamValue {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&StreamEntryId, &StreamFields)> {
        self.0.iter().map(|(id, fields)| (id, fields))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct StreamEntryId {
    ts_ms: u64,
    seq_no: u64,
}

impl StreamEntryId {
    pub(super) fn new(ts_ms: u64, seq_no: u64) -> Self {
        Self { ts_ms, seq_no }
    }

    /// This ID moved by a stream listpack's delta encoding. The sequence
    /// delta wraps, as Redis writes it, so a later millisecond can restart
    /// the sequence; `None` if the result is not after this ID.
    pub(super) fn offset(self, ms: u64, seq: u64) -> Option<Self> {
        let id = Self::new(self.ts_ms.checked_add(ms)?, self.seq_no.wrapping_add(seq));
        (id >= self).then_some(id)
    }

    /// The ID right after this one, as Redis's `streamIncrID`: the next
    /// sequence number, or the first of the next millisecond if the sequence
    /// number is the largest possible; `None` after `MAX`.
    fn next(self) -> Option<Self> {
        match self.seq_no.checked_add(1) {
            Some(seq_no) => Some(Self::new(self.ts_ms, seq_no)),
            None => Some(Self::new(self.ts_ms.checked_add(1)?, 0)),
        }
    }

    /// The millisecond time and sequence number.
    pub(super) fn parts(self) -> (u64, u64) {
        (self.ts_ms, self.seq_no)
    }

    pub fn parse_start_range(s: &str) -> Result<Self> {
        match s {
            "-" => Ok(Self::default()),
            _ => Self::parse_range(s),
        }
    }

    pub fn parse_end_range(s: &str) -> Result<Self> {
        match s {
            "+" => Ok(Self::MAX),
            _ => Self::parse_range(s),
        }
    }

    fn parse_range(s: &str) -> Result<Self> {
        match s.split_once('-') {
            Some((ts_ms_str, seq_no_str)) => Ok(Self {
                ts_ms: ts_ms_str.parse()?,
                seq_no: seq_no_str.parse()?,
            }),
            None => Ok(Self::new(s.parse()?, 0)),
        }
    }

    pub const MAX: Self = Self {
        ts_ms: u64::MAX,
        seq_no: u64::MAX,
    };
}

impl fmt::Display for StreamEntryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.ts_ms, self.seq_no)
    }
}

impl FromStr for StreamEntryId {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (ts_str, seq_no_str) = s
            .split_once('-')
            .ok_or_else(|| anyhow::anyhow!(RedisError::InvalidEntryId))?;

        let ts = ts_str.parse()?;
        let seq_no = seq_no_str.parse()?;

        Ok(Self::new(ts, seq_no))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// Every chunk but the last is full, none is empty, and `len` adds up.
    fn check(stream: &StreamRecord) {
        let final_chunk = stream.chunks.len().saturating_sub(1);
        for (i, chunk) in stream.chunks.iter().enumerate() {
            assert!(!chunk.is_empty() && chunk.len() <= CHUNK);
            if i != final_chunk {
                assert_eq!(chunk.len(), CHUNK);
            }
        }
        assert_eq!(
            stream.chunks.iter().map(|c| c.len()).sum::<usize>(),
            stream.len
        );
    }

    fn ids(value: &StreamValue) -> Vec<StreamEntryId> {
        value.iter().map(|(id, _)| *id).collect()
    }

    #[test]
    fn behaves_like_a_sorted_map() {
        let mut stream = StreamRecord::new();
        let mut model = BTreeMap::new();
        // A fixed pseudo-random walk of IDs, with gaps in both parts, long
        // enough to fill many chunks.
        let mut seed: u32 = 1;
        let mut next = || {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            u64::from(seed >> 16)
        };
        let (mut ms, mut seq) = (1, 0);
        for i in 0..3000 {
            if next() % 3 == 0 {
                ms += next() % 4 + 1;
                seq = next() % 3;
            } else {
                seq += next() % 3 + 1;
            }
            let id = StreamEntryId::new(ms, seq);
            let fields = vec![("i".to_owned(), i.to_string())];
            assert_eq!(stream.xadd(&id.to_string(), fields.clone()).unwrap(), id);
            model.insert(id, fields);
            check(&stream);
        }
        assert_eq!(stream.len(), model.len());
        assert!(stream.entries().eq(model.iter()));

        // Bounds on, between and past entries, both inclusive and not.
        let mut bounds: Vec<StreamEntryId> = model.keys().step_by(7).copied().collect();
        bounds.extend(
            model
                .keys()
                .step_by(11)
                .map(|id| StreamEntryId::new(id.ts_ms, id.seq_no + 1)),
        );
        bounds.extend([
            StreamEntryId::default(),
            StreamEntryId::MAX,
            StreamEntryId::new(ms + 1, 0),
        ]);
        for (i, &start) in bounds.iter().enumerate().step_by(3) {
            for &end in bounds.iter().skip(i % 13).step_by(29) {
                for exclusive in [false, true] {
                    let expected: Vec<StreamEntryId> = if start <= end {
                        model
                            .range(start..=end)
                            .map(|(&id, _)| id)
                            .filter(|&id| !(exclusive && id == start))
                            .collect()
                    } else {
                        Vec::new()
                    };
                    let got = stream.xrange(start, end, exclusive);
                    assert_eq!(ids(&got), expected, "{start}..={end} exclusive={exclusive}");
                    assert!(got.iter().all(|(id, fields)| model[id] == *fields));
                }
            }
        }
        // Starts past the newest entry find nothing.
        let newest = *model.keys().next_back().unwrap();
        for start in [newest, StreamEntryId::new(ms + 1, 0), StreamEntryId::MAX] {
            for exclusive in [false, true] {
                let got = stream.xrange(start, StreamEntryId::MAX, exclusive);
                let expected = if start == newest && !exclusive {
                    vec![newest]
                } else {
                    Vec::new()
                };
                assert_eq!(ids(&got), expected, "{start}.. exclusive={exclusive}");
            }
        }
    }

    #[test]
    fn a_write_copies_only_the_last_chunk_of_a_shared_stream() {
        let fields = || vec![("f".to_owned(), "v".to_owned())];
        let mut stream = StreamRecord::new();
        for i in 1..=10 * CHUNK + 5 {
            stream.xadd(&format!("{i}-0"), fields()).unwrap();
        }
        let shared = stream.clone();
        stream.xadd("*", fields()).unwrap();
        // Only the last chunk, which had room, was copied.
        assert_eq!(stream.chunks_not_shared_with(&shared), 1);
        assert_eq!(shared.chunks_not_shared_with(&stream), 1);
        assert_eq!(shared.len(), 10 * CHUNK + 5);
        assert_eq!(stream.len(), 10 * CHUNK + 6);

        // A full last chunk stays shared, and the write starts a new one.
        for _ in 0..CHUNK - 6 {
            stream.xadd("*", fields()).unwrap();
        }
        check(&stream);
        let shared = stream.clone();
        stream.xadd("*", fields()).unwrap();
        assert_eq!(stream.chunks_not_shared_with(&shared), 1);
        assert_eq!(shared.chunks_not_shared_with(&stream), 0);
        check(&stream);
    }

    #[test]
    fn from_entries_keeps_a_last_id_past_the_newest_entry() {
        let entries = (1..=300).map(|i| (StreamEntryId::new(i, 0), vec![]));
        let mut stream = StreamRecord::from_entries(entries, StreamEntryId::new(500, 0)).unwrap();
        check(&stream);
        assert_eq!(stream.len(), 300);
        assert!(stream.xadd("400-0", vec![]).is_err());
        assert!(stream.xadd("500-1", vec![]).is_ok());
        let tail = stream.xrange(StreamEntryId::new(299, 0), StreamEntryId::MAX, true);
        assert_eq!(
            ids(&tail),
            [StreamEntryId::new(300, 0), StreamEntryId::new(500, 1)]
        );
    }

    #[test]
    fn from_entries_rejects_a_last_id_before_the_newest_entry() {
        let entries = || (1..=300).map(|i| (StreamEntryId::new(i, 0), vec![]));
        assert!(StreamRecord::from_entries(entries(), StreamEntryId::new(100, 0)).is_err());
        assert!(StreamRecord::from_entries(entries(), StreamEntryId::new(300, 0)).is_ok());
        assert!(StreamRecord::from_entries([], StreamEntryId::new(1, 0)).is_ok());
    }

    #[test]
    fn xadd_keeps_field_order_and_duplicates() {
        let mut stream = StreamRecord::new();
        let fields: StreamFields = [("z", "1"), ("a", "2"), ("z", "3")]
            .iter()
            .map(|&(k, v)| (k.into(), v.into()))
            .collect();
        stream.xadd("1-1", fields.clone()).unwrap();
        let all = stream.xrange(StreamEntryId::default(), StreamEntryId::MAX, false);
        let (_, stored) = all.iter().next().unwrap();
        assert_eq!(*stored, fields);
    }

    #[test]
    fn xadd_rejects_a_time_past_u64() {
        let mut stream = StreamRecord::new();
        let fields = || vec![("f".to_owned(), "v".to_owned())];
        assert!(stream.xadd("18446744073709551616-0", fields()).is_err());
        assert!(stream.xadd("18446744073709551616-*", fields()).is_err());
        assert!(stream.xadd("18446744073709551615-1", fields()).is_ok());
    }

    /// The Redis error message of a failed `XADD`.
    fn xadd_err(stream: &mut StreamRecord, id: &str) -> String {
        let fields = vec![("f".to_owned(), "v".to_owned())];
        stream.xadd(id, fields).unwrap_err().to_string()
    }

    const TOP_ITEM: &str =
        "ERR The ID specified in XADD is equal or smaller than the target stream top item";
    const EXHAUSTED: &str =
        "ERR The stream has exhausted the last possible ID, unable to add more items";
    const ZERO: &str = "ERR The ID specified in XADD must be greater than 0-0";

    #[test]
    fn auto_sequence_after_the_largest_sequence_number_is_rejected() {
        let fields = || vec![("f".to_owned(), "v".to_owned())];
        let mut stream = StreamRecord::new();
        let top = format!("5-{}", u64::MAX);
        stream.xadd(&top, fields()).unwrap();
        assert_eq!(xadd_err(&mut stream, "5-*"), TOP_ITEM);
        assert_eq!(xadd_err(&mut stream, "4-*"), TOP_ITEM);
        assert_eq!(xadd_err(&mut stream, &top), TOP_ITEM);
        assert_eq!(
            stream.xadd("6-*", fields()).unwrap(),
            StreamEntryId::new(6, 0)
        );
        assert_eq!(stream.len(), 2);
    }

    #[test]
    fn auto_id_after_the_largest_sequence_number_moves_to_the_next_millisecond() {
        let fields = || vec![("f".to_owned(), "v".to_owned())];
        let mut stream = StreamRecord::new();
        // A millisecond far past the clock, so `*` builds on the last ID.
        let ms = u64::MAX - 1;
        stream
            .xadd(&format!("{ms}-{}", u64::MAX), fields())
            .unwrap();
        assert_eq!(
            stream.xadd("*", fields()).unwrap(),
            StreamEntryId::new(u64::MAX, 0)
        );
        assert_eq!(
            stream.xadd("*", fields()).unwrap(),
            StreamEntryId::new(u64::MAX, 1)
        );
        assert_eq!(xadd_err(&mut stream, &format!("{ms}-*")), TOP_ITEM);
    }

    #[test]
    fn a_stream_at_the_largest_id_is_exhausted() {
        let fields = || vec![("f".to_owned(), "v".to_owned())];
        let mut stream = StreamRecord::new();
        let max = StreamEntryId::MAX.to_string();
        stream.xadd(&max, fields()).unwrap();
        for id in ["*", &format!("{}-*", u64::MAX), "0-*", "1-1", &max] {
            assert_eq!(xadd_err(&mut stream, id), EXHAUSTED, "{id}");
        }
        // Redis checks for `0-0` first.
        assert_eq!(xadd_err(&mut stream, "0-0"), ZERO);
        assert_eq!(stream.len(), 1);
        assert_eq!(stream.last_entry_id(), StreamEntryId::MAX);
    }

    #[test]
    fn next_id_carries_into_the_millisecond() {
        assert_eq!(
            StreamEntryId::new(5, 1).next(),
            Some(StreamEntryId::new(5, 2))
        );
        assert_eq!(
            StreamEntryId::new(5, u64::MAX).next(),
            Some(StreamEntryId::new(6, 0))
        );
        assert_eq!(StreamEntryId::MAX.next(), None);
    }

    #[test]
    fn xadd_zero_id_errors_match_redis() {
        let fields = || vec![("f".to_owned(), "v".to_owned())];
        let mut stream = StreamRecord::new();
        assert_eq!(xadd_err(&mut stream, "0-0"), ZERO);
        assert_eq!(
            stream.xadd("0-*", fields()).unwrap(),
            StreamEntryId::new(0, 1)
        );
        assert_eq!(xadd_err(&mut stream, "0-0"), ZERO);
        assert_eq!(xadd_err(&mut stream, "0-1"), TOP_ITEM);
    }

    #[test]
    fn test_stream_entry_id_ordering() {
        let id1 = StreamEntryId {
            ts_ms: 200,
            seq_no: 1,
        };
        let id2 = StreamEntryId {
            ts_ms: 100,
            seq_no: 1,
        };
        let id3 = StreamEntryId {
            ts_ms: 50,
            seq_no: 2,
        };
        let id4 = StreamEntryId {
            ts_ms: 50,
            seq_no: 1,
        };

        let mut ids = vec![id3, id1, id2, id4];
        ids.sort();
        assert_eq!(ids, vec![id4, id3, id2, id1]);
    }
}
