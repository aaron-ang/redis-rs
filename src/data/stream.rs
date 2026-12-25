//! A stream stored in shared chunks, so that copying it on write (see
//! `ValueVariant::from_value_mut`) costs a pointer per chunk plus the last
//! chunk, not the whole stream, as with `ListRecord`.
//!
//! ```text
//! chunks      [ Arc  | Arc  | ... | Arc  | Arc  ]
//!                |      |            |      |
//!                v      v            v      v
//! entries     [ <= C ][  C  ] ... [  C  ][ <= C ]        C = CHUNK
//!                ^                          ^
//!          trims remove                XADD appends
//!
//! IDs         increasing ----------------------->
//! ```
//!
//! Parts are ported from Redis' `util.c`:
//! Copyright (c) 2009-current Redis Ltd., 2012 Twitter, Inc.
//! BSD licence: see `THIRD_PARTY_NOTICES.md`.

use std::{cell::Cell, cmp::Ordering, collections::VecDeque, fmt, str::FromStr, sync::Arc};

use anyhow::{bail, Result};

use super::{
    db::{ExpiryMode, Key, Store, Value},
    idmp::Idmp,
    list::{self, LISTPACK_OVERHEAD},
    notify::Classes,
};
use crate::types::RedisError;

/// The most entries a chunk holds. A first write after a snapshot copies a
/// pointer per chunk and the entries of the last chunk, so this balances
/// the two. It is Redis's default `stream-node-max-entries`, so that an
/// approximate trim, which removes whole chunks as Redis removes whole
/// nodes, removes about as much, and a `LIMIT` of a node removes one.
const CHUNK: usize = 100;

type Chunk = Vec<(StreamEntryId, StreamFields)>;

/// Redis' `stream-node-max-entries` and `stream-node-max-bytes` defaults:
/// when a stream's listpack node is full, so a new one starts.
const NODE_MAX_ENTRIES: usize = 100;
const NODE_MAX_BYTES: usize = 4096;

/// The bytes Redis counts for a stream's struct and its radix tree of one
/// node, as fitted to what Redis 8.12 counts.
const STREAM_SIZE: usize = 232;

/// About the bytes the radix tree grows by for each further node.
const STREAM_NODE_SIZE: usize = 43;

/// Redis' `STREAM_ITEM_FLAG_SAMEFIELDS`: an entry with its node's master
/// fields stores only their values.
const SAMEFIELDS: i64 = 2;

/// A stream listpack node as Redis' `streamAppendItem` builds it, for
/// [`StreamRecord::alloc_size`].
struct NodeLayout<'a> {
    master: StreamEntryId,
    fields: &'a StreamFields,
    entries: usize,
    bytes: usize,
}

impl<'a> NodeLayout<'a> {
    /// A node whose master entry is `id`'s: its count, its deleted count,
    /// its fields and their number, then a terminating 0.
    fn new(id: StreamEntryId, fields: &'a StreamFields) -> Self {
        let names: usize = fields
            .iter()
            .map(|(f, _)| list::listpack_entry_size(f))
            .sum();
        let bytes = LISTPACK_OVERHEAD
            + list::listpack_int_size(1)
            + list::listpack_int_size(0)
            + list::listpack_int_size(i64::try_from(fields.len()).unwrap_or(i64::MAX))
            + names
            + list::listpack_int_size(0);
        Self {
            master: id,
            fields,
            entries: 0,
            bytes,
        }
    }

    /// Whether Redis starts a new node rather than append an entry whose
    /// fields and values are `added` bytes long.
    fn full(&self, added: usize) -> bool {
        self.bytes + added >= NODE_MAX_BYTES || self.entries >= NODE_MAX_ENTRIES
    }

    /// Append an entry: its flags, its ID as deltas from the master's, its
    /// values, with its fields and their number unless they are the
    /// master's, and the number of listpack entries it took.
    fn append(&mut self, id: StreamEntryId, fields: &StreamFields) {
        let same = fields.len() == self.fields.len()
            && fields
                .iter()
                .zip(self.fields)
                .all(|((a, _), (b, _))| a == b);
        let ms = id.ts_ms.wrapping_sub(self.master.ts_ms).cast_signed();
        let seq = id.seq_no.wrapping_sub(self.master.seq_no).cast_signed();
        let n = i64::try_from(fields.len()).unwrap_or(i64::MAX);
        let mut bytes = list::listpack_int_size(if same { SAMEFIELDS } else { 0 })
            + list::listpack_int_size(ms)
            + list::listpack_int_size(seq);
        let mut count = n + 3;
        if same {
            bytes += fields
                .iter()
                .map(|(_, v)| list::listpack_entry_size(v))
                .sum::<usize>();
        } else {
            bytes += list::listpack_int_size(n)
                + fields
                    .iter()
                    .map(|(f, v)| list::listpack_entry_size(f) + list::listpack_entry_size(v))
                    .sum::<usize>();
            count += n + 1;
        }
        self.bytes += bytes + list::listpack_int_size(count);
        self.entries += 1;
    }
}

/// A stream's entries, in ID order, in chunks that clones share until one
/// is written.
///
/// Entries are appended at the back and trimmed from the front, so every
/// chunk but the first and the last is full and no chunk is empty. A lookup
/// by ID binary-searches the chunks by their last ID, then the entries of
/// one chunk.
#[derive(Clone)]
pub struct StreamRecord {
    chunks: VecDeque<Arc<Chunk>>,
    len: usize,
    last_entry_id: StreamEntryId,
    /// The idempotent producers of `XADD ... IDMP`, shared with clones
    /// until written; `None` for a stream that never used them, which
    /// holds `Idmp::default()`.
    idmp: Option<Arc<Idmp>>,
}

impl StreamRecord {
    pub fn new() -> Self {
        Self {
            chunks: VecDeque::new(),
            len: 0,
            last_entry_id: StreamEntryId::default(),
            idmp: None,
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

    /// The bytes Redis counts for this stream, estimated by laying its
    /// entries out in listpack nodes as Redis' `streamAppendItem` would.
    /// Only the entries of the first `samples` nodes, or all for 0, are
    /// laid out; the rest are reckoned at their mean. Redis also counts the
    /// entries `XDEL` left flagged in its nodes, and its IDMP history,
    /// which this leaves out.
    pub(super) fn alloc_size(&self, samples: usize) -> usize {
        let mut nodes = 0;
        let mut bytes = 0;
        let mut laid = 0;
        let mut node: Option<NodeLayout> = None;
        for (&id, fields) in self.entries() {
            let added: usize = fields.iter().map(|(f, v)| f.len() + v.len()).sum();
            if node.as_ref().is_none_or(|node| node.full(added)) {
                if samples != 0 && nodes == samples {
                    break;
                }
                bytes += node.map_or(0, |node| node.bytes);
                node = Some(NodeLayout::new(id, fields));
                nodes += 1;
            }
            if let Some(node) = &mut node {
                node.append(id, fields);
            }
            laid += 1;
        }
        bytes += node.map_or(0, |node| node.bytes);
        let laid_out = bytes + nodes.saturating_sub(1) * STREAM_NODE_SIZE;
        let laid = laid.max(1);
        STREAM_SIZE
            + (laid_out / laid).saturating_mul(self.len)
            + (laid_out % laid) * self.len / laid
    }

    /// Appends an entry with the ID `XADD` asks for, and returns the ID.
    /// `*` dates the entry at `now_ms`, in Unix milliseconds.
    ///
    /// # Errors
    /// Returns the `XADD` errors of `generate_entry_id` and
    /// `validate_entry_id`.
    pub fn add(&mut self, id: XAddId, values: StreamFields, now_ms: u64) -> Result<StreamEntryId> {
        let entry_id = self.generate_entry_id(id, now_ms)?;
        self.validate_entry_id(entry_id)?;

        self.push(entry_id, values);
        Ok(entry_id)
    }

    /// `add` with the ID as `XADD` spells it.
    ///
    /// # Errors
    /// Returns `InvalidStreamId`, or an error from `add`.
    #[cfg(test)]
    pub fn xadd(&mut self, id: &str, values: StreamFields) -> Result<StreamEntryId> {
        self.add(id.parse()?, values, super::idmp::now_ms())
    }

    /// The stream's idempotent producers, if it ever had any.
    pub(super) fn idmp(&self) -> Option<&Idmp> {
        self.idmp.as_deref()
    }

    pub(super) fn set_idmp(&mut self, idmp: Idmp) {
        self.idmp = Some(Arc::new(idmp));
    }

    /// The entry `pid` already added with `iid`, which `XADD ... IDMP`
    /// returns instead of appending, counted as a duplicate. IIDs that have
    /// expired at `now_ms`, if given, are dropped first.
    pub fn idmp_duplicate(
        &mut self,
        pid: &[u8],
        iid: &[u8],
        now_ms: Option<u64>,
    ) -> Option<StreamEntryId> {
        let idmp = self.idmp.as_mut()?;
        if let Some(now_ms) = now_ms.filter(|&now| idmp.expires_by(now)) {
            Arc::make_mut(idmp).expire(now_ms);
        }
        let id = idmp.find(pid, iid)?;
        Arc::make_mut(idmp).count_duplicate();
        Some(id)
    }

    /// Counts a duplicate `XADD` the leader or the AOF found, even if this
    /// stream no longer tracks its IID.
    pub fn idmp_count_duplicate(&mut self) {
        Arc::make_mut(self.idmp.get_or_insert_with(Arc::default)).count_duplicate();
    }

    /// Drops the IIDs that have expired at `now_ms`, copying them only if
    /// some have. Returns whether any IIDs remain.
    pub fn idmp_expire(self: &mut Arc<Self>, now_ms: u64) -> bool {
        let Some(idmp) = self.idmp.as_deref() else {
            return false;
        };
        if idmp.expires_by(now_ms) {
            if let Some(idmp) = Arc::make_mut(self).idmp.as_mut() {
                Arc::make_mut(idmp).expire(now_ms);
            }
        }
        self.idmp.as_deref().is_some_and(|idmp| !idmp.is_empty())
    }

    /// Records that `pid` appended `id` with `iid`, after dropping the IIDs
    /// that have expired at `now_ms`.
    pub fn idmp_record(&mut self, pid: &[u8], iid: &[u8], id: StreamEntryId, now_ms: u64) {
        let idmp = Arc::make_mut(self.idmp.get_or_insert_with(Arc::default));
        idmp.expire(now_ms);
        idmp.record(pid, iid, id);
    }

    /// `XCFGSET`: see `Idmp::configure`. Returns whether anything changed.
    pub fn idmp_configure(&mut self, duration: Option<u64>, max_size: Option<u64>) -> bool {
        let current = self.idmp.as_deref();
        let (now_duration, now_max_size) = current.map_or(
            (super::idmp::DEFAULT_DURATION, super::idmp::DEFAULT_MAX_SIZE),
            |idmp| (idmp.duration(), idmp.max_size()),
        );
        if duration.is_none_or(|d| d == now_duration) && max_size.is_none_or(|m| m == now_max_size)
        {
            return false;
        }
        Arc::make_mut(self.idmp.get_or_insert_with(Arc::default)).configure(duration, max_size)
    }

    /// Appends an entry whose ID is after every other.
    fn push(&mut self, id: StreamEntryId, fields: StreamFields) {
        match self.chunks.back_mut() {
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
                self.chunks.push_back(Arc::new(chunk));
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
    pub(super) fn last_id(&self) -> Option<StreamEntryId> {
        Some(self.chunks.back()?.last()?.0)
    }

    /// The ID of the oldest entry still in the stream.
    pub(super) fn first_id(&self) -> Option<StreamEntryId> {
        Some(self.chunks.front()?.first()?.0)
    }

    /// Copies of the entries from `start` to `end`, inclusive, leaving out
    /// `start` itself if `start_exclusive`. Only tests use it;
    /// `XRANGE` reads through `Store::stream_range`.
    #[cfg(test)]
    pub fn xrange(
        &self,
        start: StreamEntryId,
        end: StreamEntryId,
        start_exclusive: bool,
    ) -> StreamValue {
        let start = if start_exclusive {
            match start.next() {
                Some(next) => next,
                None => return StreamValue::default(),
            }
        } else {
            start
        };
        StreamValue(self.range(start, end).cloned().collect())
    }

    /// Copies of the entries after `start`, oldest first, as `XREAD`
    /// returns them for the stream at `key`, within what is left of
    /// `budget`; `None` if no entry is after `start`, so the stream is not
    /// part of the reply.
    ///
    /// As in Redis, a stream with an entry after `start` is part of the
    /// reply even if `budget` has no room left for any entry once its
    /// name is counted, and then answers with no entries.
    pub fn entries_after(
        &self,
        key: &[u8],
        start: StreamEntryId,
        budget: &mut XReadBudget,
    ) -> Option<StreamValue> {
        let start = start.next()?;
        if self.last_id()? < start {
            return None;
        }
        budget.begin_stream(key);
        let mut taken = 0;
        let entries = self
            .range(start, StreamEntryId::MAX)
            .take_while(|entry| {
                let fits = budget.take(taken, entry);
                taken += usize::from(fits);
                fits
            })
            .cloned()
            .collect();
        budget.end_stream(taken);
        Some(StreamValue(entries))
    }

    /// Copies of the entries from `start` to `end`, inclusive, newest first
    /// if `rev`, and at most `count` of them, as `XRANGE` and `XREVRANGE`
    /// return them. Only the entries returned are copied.
    pub fn range_count(
        &self,
        start: StreamEntryId,
        end: StreamEntryId,
        rev: bool,
        count: Option<usize>,
    ) -> StreamValue {
        let count = count.unwrap_or(usize::MAX);
        let range = self.range(start, end);
        StreamValue(if rev {
            range.rev().take(count).cloned().collect()
        } else {
            range.take(count).cloned().collect()
        })
    }

    /// The entries from `start` to `end`, inclusive, in ID order.
    fn range(
        &self,
        start: StreamEntryId,
        end: StreamEntryId,
    ) -> impl DoubleEndedIterator<Item = &(StreamEntryId, StreamFields)> {
        // No chunk is empty, so each has a first and a last entry. The
        // chunks from `first` to before `past` hold the range.
        let first = self
            .chunks
            .partition_point(|chunk| chunk.last().is_some_and(|&(id, _)| id < start));
        let past = self
            .chunks
            .partition_point(|chunk| chunk.first().is_some_and(|&(id, _)| id <= end))
            .max(first);
        self.chunks
            .range(first..past)
            .enumerate()
            .flat_map(move |(i, chunk)| {
                let from = if i == 0 {
                    chunk.partition_point(|&(id, _)| id < start)
                } else {
                    0
                };
                let to = if first + i + 1 == past {
                    chunk.partition_point(|&(id, _)| id <= end)
                } else {
                    chunk.len()
                };
                // `start` may be after `end`.
                &chunk[from..to.max(from)]
            })
    }

    /// Removes the oldest entries as `trim` asks, as Redis's `streamTrim`
    /// does, with chunks for its nodes. A chunk wholly past the threshold
    /// goes at once, which drops one pointer even if a snapshot shares the
    /// chunk; an exact trim then removes entries from the first chunk left.
    /// So a trim costs what it removes, plus at most a chunk.
    pub fn trim(&mut self, trim: &Trim) -> Trimmed {
        let mut deleted = 0;
        let mut max_deleted = None;
        while let Some(chunk) = self.chunks.front_mut() {
            let entries = chunk.len();
            let remove = match trim.to {
                TrimTo::MaxLen(max_len) => {
                    let len = u64::try_from(self.len).unwrap_or(u64::MAX);
                    usize::try_from(len.saturating_sub(max_len)).map_or(entries, |n| n.min(entries))
                }
                TrimTo::MinId(min_id) => chunk.partition_point(|&(id, _)| id < min_id),
            };
            let over_limit = trim.limit != 0
                && u64::try_from(deleted + entries).unwrap_or(u64::MAX) > trim.limit;
            // Redis removes only whole nodes for `~`, unless it must look at
            // each entry's consumer group references.
            let whole_only = trim.approx && trim.refs == RefStrategy::KeepRef;
            if remove == 0 || over_limit || (remove < entries && whole_only) {
                break;
            }
            max_deleted = Some(chunk[remove - 1].0);
            if remove == entries {
                self.chunks.pop_front();
            } else {
                Arc::make_mut(chunk).drain(..remove);
            }
            self.len -= remove;
            deleted += remove;
            if remove < entries {
                break;
            }
        }
        let threshold = match trim.to {
            TrimTo::MaxLen(_) => self.len.to_string(),
            // The ID after the last one removed, or else the oldest left, as
            // Redis's `streamRewriteTrimArgument`, so that the exact trim
            // removes just as much where it is replayed.
            TrimTo::MinId(_) => max_deleted
                .and_then(StreamEntryId::next)
                .or_else(|| self.first_id())
                .unwrap_or_default()
                .to_string(),
        };
        Trimmed { deleted, threshold }
    }

    /// The ID an `XADD` asking for `requested` appends with: `now_ms` for
    /// `Auto`, the next sequence number in the millisecond for
    /// `NextIn`, or the explicit ID, which `validate_entry_id` then checks.
    ///
    /// # Errors
    /// In Redis's order: `XAddIdTooSmall` for an explicit `0-0`; then
    /// `XAddStreamExhausted` for any ID once the last ID is the largest
    /// possible; then `XAddIdInvalidSequence` for an `ms-*` whose
    /// millisecond is before the last ID's, or equal to it while the last
    /// sequence number is already the largest possible.
    fn generate_entry_id(&self, requested: XAddId, now_ms: u64) -> Result<StreamEntryId> {
        if requested.is_zero() {
            anyhow::bail!(RedisError::XAddIdTooSmall);
        }
        let last = self.last_entry_id;
        if last == StreamEntryId::MAX {
            anyhow::bail!(RedisError::XAddStreamExhausted);
        }

        match requested {
            XAddId::Auto => {
                if now_ms > last.ts_ms {
                    Ok(StreamEntryId::new(now_ms, 0))
                } else {
                    // The clock is not past the last ID, so the new ID comes
                    // right after it, in the next millisecond if the last
                    // sequence number is the largest possible.
                    last.next()
                        .ok_or_else(|| anyhow::anyhow!(RedisError::XAddStreamExhausted))
                }
            }
            XAddId::NextIn(ts_ms) => match ts_ms.cmp(&last.ts_ms) {
                Ordering::Less => anyhow::bail!(RedisError::XAddIdInvalidSequence),
                // Unlike `*`, `ms-*` never moves on to the next millisecond.
                Ordering::Equal => last
                    .seq_no
                    .checked_add(1)
                    .map(|seq_no| StreamEntryId::new(ts_ms, seq_no))
                    .ok_or_else(|| anyhow::anyhow!(RedisError::XAddIdInvalidSequence)),
                Ordering::Greater => Ok(StreamEntryId::new(ts_ms, 0)),
            },
            XAddId::Exact(id) => Ok(id),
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
/// Names are shared, so entries loaded with a node's master field names
/// (`SAMEFIELDS`) point at one copy, as Redis' listpack stores them once.
pub type StreamFields = Vec<(Arc<[u8]>, Arc<[u8]>)>;

/// Entries copied out of a stream, in ID order unless reversed.
#[derive(Clone, Default)]
pub struct StreamValue(Vec<(StreamEntryId, StreamFields)>);

impl StreamValue {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&StreamEntryId, &StreamFields)> {
        self.0.iter().map(|(id, fields)| (id, fields))
    }
}

/// The limits of one `XREAD`: `COUNT` for each stream, and `MAXCOUNT` and
/// `MAXSIZE` across all of them, which Redis 8.10 added.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct XReadLimits {
    /// The most entries each stream answers with.
    pub count: Option<usize>,
    /// The most entries the reply holds across all streams.
    pub max_count: Option<usize>,
    /// The reply size, in bytes of RESP, at which no further entry is
    /// added. The entry that reaches it is still part of the reply.
    pub max_size: Option<usize>,
}

/// What is left of an `XREAD`'s limits as it builds its reply, stream by
/// stream, as Redis's `xreadCommand` and `streamReplyWithRange` track it.
///
/// Redis measures `MAXSIZE` against the bytes of the reply written so far,
/// here in RESP2, the only protocol this server speaks.
/// An array whose length is only known at its end, such as the reply itself
/// and each stream's entries, counts once its length is written, so a
/// stream's array of entries counts its header only from the next stream
/// on. The limits are checked before each stream and each entry, but
/// `MAXSIZE` never before the first entry, so a reply always holds at least
/// one entry, and the entry that reaches the limit is included.
#[derive(Debug)]
pub struct XReadBudget {
    limits: XReadLimits,
    /// Entries in the reply so far, across finished streams.
    entries: usize,
    /// Bytes of the reply written so far, as Redis counts them.
    bytes: usize,
}

impl XReadBudget {
    pub fn new(limits: XReadLimits) -> Self {
        Self {
            limits,
            entries: 0,
            bytes: 0,
        }
    }

    /// Whether the reply is full, so no further stream is read. Redis
    /// checks this before each stream.
    pub fn is_spent(&self) -> bool {
        self.count_reached(0) || self.size_reached(0)
    }

    /// Whether `MAXCOUNT` is reached with `pending` entries of the current
    /// stream not yet counted in `entries`.
    fn count_reached(&self, pending: usize) -> bool {
        self.limits
            .max_count
            .is_some_and(|max| self.entries + pending >= max)
    }

    /// Whether `MAXSIZE` is reached with `pending` entries of the current
    /// stream not yet counted in `entries`.
    fn size_reached(&self, pending: usize) -> bool {
        self.limits
            .max_size
            .is_some_and(|max| self.entries + pending > 0 && self.bytes >= max)
    }

    /// Count a stream's two-element array and its name.
    fn begin_stream(&mut self, key: &[u8]) {
        self.bytes += array_len(2) + bulk_len(key.len());
    }

    /// Count `entry`, which follows `taken` entries of the current stream,
    /// and return true, if the limits leave room for it.
    fn take(&mut self, taken: usize, (id, fields): &(StreamEntryId, StreamFields)) -> bool {
        if self.limits.count.is_some_and(|count| taken >= count)
            || self.count_reached(taken)
            || self.size_reached(taken)
        {
            return false;
        }
        // Only `MAXSIZE` reads the bytes, so skip the walk over the fields
        // without it.
        if self.limits.max_size.is_none() {
            return true;
        }
        self.bytes += array_len(2)
            + bulk_len(id.text_len())
            + array_len(fields.len() * 2)
            + fields
                .iter()
                .map(|(field, value)| bulk_len(field.len()) + bulk_len(value.len()))
                .sum::<usize>();
        true
    }

    /// Count the current stream's `taken` entries, and the header of their
    /// array, which is written after them.
    fn end_stream(&mut self, taken: usize) {
        self.entries += taken;
        self.bytes += array_len(taken);
    }
}

/// The bytes of a RESP array header for `n` elements, `*<n>\r\n`.
fn array_len(n: usize) -> usize {
    3 + digits10(n as u64)
}

/// The bytes of a RESP bulk string of `n` bytes, `$<n>\r\n<data>\r\n`.
fn bulk_len(n: usize) -> usize {
    5 + digits10(n as u64) + n
}

/// The number of decimal digits of `n`.
fn digits10(n: u64) -> usize {
    n.checked_ilog10().map_or(1, |log| log as usize + 1)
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

    /// The length of this ID as text, `ms-seq`.
    fn text_len(self) -> usize {
        digits10(self.ts_ms) + 1 + digits10(self.seq_no)
    }

    /// The millisecond time and sequence number.
    pub(super) fn parts(self) -> (u64, u64) {
        (self.ts_ms, self.seq_no)
    }

    /// The ID right before this one, as Redis's `streamDecrID`: the
    /// previous sequence number, or the last of the previous millisecond if
    /// the sequence number is 0; `None` before `0-0`.
    pub(super) fn prev(self) -> Option<Self> {
        match self.seq_no.checked_sub(1) {
            Some(seq_no) => Some(Self::new(self.ts_ms, seq_no)),
            None => Some(Self::new(self.ts_ms.checked_sub(1)?, u64::MAX)),
        }
    }

    /// An ID as `XREAD` takes it, as Redis's `streamParseStrictIDOrReply`
    /// with no sequence number meaning 0: `ms-seq` or `ms`, but not `-` or
    /// `+`.
    ///
    /// # Errors
    /// Returns `InvalidStreamId` if `s` is not such an ID.
    pub fn parse_strict(s: &str) -> Result<Self> {
        match parse_id(s, 0, true, false)? {
            ParsedId::Id(id) => Ok(id),
            ParsedId::NextIn(_) => unreachable!("only XADD parses `ms-*`"),
        }
    }

    /// The first and last IDs `XRANGE` and `XREVRANGE` return, from their
    /// bounds, as Redis's `xrangeGenericCommand`. `-` and `+` are the
    /// smallest and largest IDs, a bound with no sequence number covers
    /// its whole millisecond, and a bound after `(` is exclusive.
    ///
    /// # Errors
    /// In Redis's order: `InvalidStreamId` if `start` is not an ID, then
    /// `InvalidStartInterval` if it is an exclusive `MAX`; then the same
    /// for `end`, with `InvalidEndInterval` for an exclusive `0-0`.
    pub fn parse_range(start: &str, end: &str) -> Result<(Self, Self)> {
        let (mut first, exclusive) = parse_bound(start, 0)?;
        if exclusive {
            first = first
                .next()
                .ok_or_else(|| anyhow::anyhow!(RedisError::InvalidStartInterval))?;
        }
        let (mut last, exclusive) = parse_bound(end, u64::MAX)?;
        if exclusive {
            last = last
                .prev()
                .ok_or_else(|| anyhow::anyhow!(RedisError::InvalidEndInterval))?;
        }
        Ok((first, last))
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

/// The ID an `XADD` asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum XAddId {
    /// `*`: from the clock.
    Auto,
    /// `ms-*`: the next sequence number in millisecond `ms`.
    NextIn(u64),
    /// An explicit ID; `ms` alone means `ms-0`.
    Exact(StreamEntryId),
}

impl XAddId {
    /// Whether this is an explicit `0-0`, which `XADD` always refuses.
    pub fn is_zero(self) -> bool {
        self == Self::Exact(StreamEntryId::default())
    }
}

impl FromStr for XAddId {
    type Err = anyhow::Error;

    /// As Redis's `XADD`: `*`, or else a strict ID, which may end in `-*`.
    fn from_str(s: &str) -> Result<Self> {
        // Redis compares the ID as a C string, which ends at a NUL.
        if until_nul(s) == "*" {
            return Ok(Self::Auto);
        }
        Ok(match parse_id(s, 0, true, true)? {
            ParsedId::Id(id) => Self::Exact(id),
            ParsedId::NextIn(ms) => Self::NextIn(ms),
        })
    }
}

/// What a trim keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrimTo {
    /// `MAXLEN`: at most this many entries.
    MaxLen(u64),
    /// `MINID`: no entry before this ID.
    MinId(StreamEntryId),
}

/// How a trim treats consumer group references to the entries it removes.
/// This server has no consumer groups, so `DELREF` and `ACKED` differ from
/// `KEEPREF` only in that Redis then trims entry by entry, even with `~`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefStrategy {
    KeepRef,
    DelRef,
    Acked,
}

/// A trim, as `XADD` and `XTRIM` ask for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Trim {
    pub to: TrimTo,
    /// `~`: remove only whole chunks, as Redis removes only whole nodes.
    pub approx: bool,
    /// The most entries to remove, or 0 for no limit.
    pub limit: u64,
    pub refs: RefStrategy,
}

/// What a trim removed.
#[derive(Debug, Default)]
pub struct Trimmed {
    pub deleted: usize,
    /// The threshold of the exact trim that leaves the stream as this one
    /// did, as Redis propagates a `~` trim.
    pub threshold: String,
}

/// The options of `XADD` and `XTRIM`, as Redis's
/// `streamParseAddOrTrimArgsOrReply` parses them.
#[derive(Debug)]
pub struct AddTrimArgs {
    /// The index of `XADD`'s ID among the arguments after the command name,
    /// or their count if there is none.
    pub id_pos: usize,
    pub id: Option<XAddId>,
    pub no_mkstream: bool,
    pub trim: Option<Trim>,
    /// The index of the trim's threshold, which follows its `~` or `=`.
    pub trim_arg: usize,
    /// `XADD`'s `IDMP pid iid` or `IDMPAUTO pid`.
    pub idmp: Option<IdmpArg>,
}

/// The producer `XADD` names with `IDMP` or `IDMPAUTO`, and the IID it
/// gives with `IDMP`; `None` for `IDMPAUTO`, which derives the IID from
/// the entry's fields and values.
#[derive(Debug, PartialEq, Eq)]
pub struct IdmpArg {
    pub pid: Vec<u8>,
    pub iid: Option<Vec<u8>>,
}

impl IdmpArg {
    /// `IDMPAUTO`'s producer ID, or `IDMP`'s producer ID and IID, which
    /// may be any bytes, as in Redis.
    ///
    /// # Errors
    /// Returns Redis' error for an empty one.
    fn parse(args: &[&[u8]]) -> Result<Self> {
        match *args {
            [b""] => bail!(RedisError::IdmpAutoEmptyProducer),
            [pid] => Ok(Self {
                pid: pid.to_vec(),
                iid: None,
            }),
            [b"", _] => bail!(RedisError::IdmpEmptyProducer),
            [_, b""] => bail!(RedisError::IdmpEmptyIid),
            [pid, iid] => Ok(Self {
                pid: pid.to_vec(),
                iid: Some(iid.to_vec()),
            }),
            _ => unreachable!("IDMP takes two arguments, IDMPAUTO one"),
        }
    }
}

impl AddTrimArgs {
    /// Parses `args`, the arguments after the command name, the key first.
    /// They are bytes, since `XADD`'s fields and values, and the producer
    /// and IID of `IDMP`, may be any bytes, as in Redis.
    /// For `XADD` the options end at the ID. `obey` is for a command from
    /// the leader or the AOF, which takes any `LIMIT` and ignores it, since
    /// the trim it carries was rewritten to be exact.
    ///
    /// `IDMP` and `IDMPAUTO` require an ID of `*`, except from the leader
    /// or the AOF, which receive the ID the leader appended with.
    ///
    /// # Errors
    /// Returns the errors Redis does, in its order.
    pub fn parse(args: &[&[u8]], xadd: bool, obey: bool) -> Result<Self> {
        let mut parsed = Self {
            id_pos: args.len(),
            id: None,
            no_mkstream: false,
            trim: None,
            trim_arg: 0,
            idmp: None,
        };
        let mut approx = false;
        let mut limit = 0;
        let mut limit_given = false;
        let mut refs = None;
        let mut i = 1;
        while i < args.len() {
            let more = args.len() - 1 - i;
            // Redis compares options as C strings, which end at a NUL.
            let opt = bytes_until_nul(args[i]);
            let is = |name: &str| opt.eq_ignore_ascii_case(name.as_bytes());
            if (is("maxlen") || is("minid")) && more > 0 {
                if parsed.trim.is_some() {
                    bail!(RedisError::TrimStrategyConflict);
                }
                approx = false;
                if more >= 2 {
                    match bytes_until_nul(args[i + 1]) {
                        b"~" => {
                            approx = true;
                            i += 1;
                        }
                        b"=" => i += 1,
                        _ => {}
                    }
                }
                let to = if is("maxlen") {
                    let max_len = integer_arg(args[i + 1])?;
                    TrimTo::MaxLen(u64::try_from(max_len).map_err(|_| RedisError::NegativeMaxLen)?)
                } else {
                    TrimTo::MinId(StreamEntryId::parse_strict(id_arg(args[i + 1])?)?)
                };
                i += 1;
                parsed.trim = Some(Trim {
                    to,
                    approx,
                    limit: 0,
                    refs: RefStrategy::KeepRef,
                });
                parsed.trim_arg = i;
            } else if is("limit") && more > 0 {
                let n = integer_arg(args[i + 1])?;
                limit = u64::try_from(n).map_err(|_| RedisError::NegativeLimit)?;
                limit_given = true;
                i += 1;
            } else if is("keepref") && refs.is_none() {
                refs = Some(RefStrategy::KeepRef);
            } else if is("delref") && refs.is_none() {
                refs = Some(RefStrategy::DelRef);
            } else if is("acked") && refs.is_none() {
                refs = Some(RefStrategy::Acked);
            } else if xadd && is("nomkstream") {
                parsed.no_mkstream = true;
            } else if xadd && ((is("idmpauto") && more > 0) || (is("idmp") && more >= 2)) {
                if parsed.idmp.is_some() {
                    bail!(RedisError::IdmpGivenTwice);
                }
                let taken = if is("idmpauto") { 1 } else { 2 };
                parsed.idmp = Some(IdmpArg::parse(&args[i + 1..=i + taken])?);
                i += taken;
            } else if xadd {
                // An ID, or else not an option.
                parsed.id_pos = i;
                parsed.id = Some(xadd_id(args[i])?);
                if parsed.idmp.is_some() && !args[i].starts_with(b"*") && !obey {
                    bail!(RedisError::IdmpExplicitId);
                }
                break;
            } else {
                bail!(RedisError::SyntaxError);
            }
            i += 1;
        }

        if limit != 0 && parsed.trim.is_none() {
            bail!(RedisError::LimitWithoutStrategy);
        }
        if !xadd && parsed.trim.is_none() {
            bail!(RedisError::XTrimWithoutStrategy);
        }
        if obey {
            limit = 0;
        } else if limit_given {
            if !approx {
                bail!(RedisError::LimitWithoutApprox);
            }
        } else if approx {
            // Redis's default: 100 nodes of `stream-node-max-entries`.
            limit = 100 * 100;
        }
        if let Some(trim) = &mut parsed.trim {
            trim.limit = limit;
            trim.refs = refs.unwrap_or(RefStrategy::KeepRef);
        }
        Ok(parsed)
    }
}

/// The `COUNT` of `XRANGE` and `XREVRANGE`, from the arguments after the
/// range, as Redis's `xrangeGenericCommand`: the last `COUNT` given counts,
/// and a negative one is 0.
///
/// # Errors
/// Returns `SyntaxError` for anything but `COUNT n`, or `InvalidInteger`
/// if `n` is not an integer.
pub fn parse_range_count(args: &[&str]) -> Result<Option<usize>> {
    let mut count = None;
    let mut rest = args;
    while let Some((&opt, after)) = rest.split_first() {
        match after.split_first() {
            Some((&n, after)) if until_nul(opt).eq_ignore_ascii_case("count") => {
                let n = string2ll(n).ok_or(RedisError::InvalidInteger)?;
                count = Some(usize::try_from(n.max(0)).unwrap_or(usize::MAX));
                rest = after;
            }
            _ => bail!(RedisError::SyntaxError),
        }
    }
    Ok(count)
}

enum ParsedId {
    Id(StreamEntryId),
    NextIn(u64),
}

/// A stream ID, as Redis's `streamGenericParseIDOrReply`: `ms-seq`, or
/// `ms` with `missing_seq` as the sequence number. Unless `strict`, `-` and
/// `+` are the smallest and largest IDs. If `seq_star`, `ms-*` asks for the
/// next sequence number.
fn parse_id(s: &str, missing_seq: u64, strict: bool, seq_star: bool) -> Result<ParsedId> {
    let invalid = || anyhow::anyhow!(RedisError::InvalidStreamId);
    // Redis copies the ID into a 128-byte buffer, and reads it as a C
    // string, which ends at the first NUL.
    if s.len() > 127 {
        return Err(invalid());
    }
    let s = until_nul(s);
    match s {
        "-" | "+" if strict => return Err(invalid()),
        "-" => return Ok(ParsedId::Id(StreamEntryId::default())),
        "+" => return Ok(ParsedId::Id(StreamEntryId::MAX)),
        _ => {}
    }
    let (ms, seq) = match s.split_once('-') {
        Some((ms, seq)) => (ms, Some(seq)),
        None => (s, None),
    };
    let ms = string2ull(ms).ok_or_else(invalid)?;
    let seq = match seq {
        Some("*") if seq_star => return Ok(ParsedId::NextIn(ms)),
        Some(seq) => string2ull(seq).ok_or_else(invalid)?,
        None => missing_seq,
    };
    Ok(ParsedId::Id(StreamEntryId::new(ms, seq)))
}

/// `s` up to its first NUL, where Redis, reading it as a C string, stops.
pub(crate) fn until_nul(s: &str) -> &str {
    s.split('\0').next().unwrap_or_default()
}

/// `bytes` up to its first NUL, as a C string reads it.
pub(crate) fn bytes_until_nul(bytes: &[u8]) -> &[u8] {
    bytes
        .iter()
        .position(|&b| b == 0)
        .map_or(bytes, |end| &bytes[..end])
}

/// An integer argument as Redis's `string2ll` reads it, which bytes that
/// are not UTF-8 never are.
fn integer_arg(arg: &[u8]) -> Result<i64> {
    std::str::from_utf8(arg)
        .ok()
        .and_then(string2ll)
        .ok_or_else(|| RedisError::InvalidInteger.into())
}

/// An ID argument as text. Redis reads an ID of at most 127 bytes as a C
/// string, so bytes after a NUL, UTF-8 or not, do not count, and an ID
/// that is not UTF-8 before it is invalid.
fn id_arg(arg: &[u8]) -> Result<&str> {
    if arg.len() > 127 {
        bail!(RedisError::InvalidStreamId);
    }
    std::str::from_utf8(bytes_until_nul(arg)).map_err(|_| RedisError::InvalidStreamId.into())
}

/// `XADD`'s ID argument. Redis compares it with `*` as a C string before
/// it reads an ID, so `*` and a NUL mean `*` whatever follows, even past
/// the length an ID may have.
fn xadd_id(arg: &[u8]) -> Result<XAddId> {
    if bytes_until_nul(arg) == b"*" {
        Ok(XAddId::Auto)
    } else {
        id_arg(arg)?.parse()
    }
}

/// An `XRANGE` bound and whether it is exclusive, as Redis's
/// `streamParseIntervalIDOrReply`: after `(` it is a strict ID.
fn parse_bound(s: &str, missing_seq: u64) -> Result<(StreamEntryId, bool)> {
    let (s, exclusive) = match s.strip_prefix('(') {
        Some(rest) if !rest.is_empty() => (rest, true),
        _ => (s, false),
    };
    match parse_id(s, missing_seq, exclusive, false)? {
        ParsedId::Id(id) => Ok((id, exclusive)),
        ParsedId::NextIn(_) => unreachable!("only XADD parses `ms-*`"),
    }
}

/// A number as Redis's `string2ll` reads it: an `i64` in canonical form,
/// with no sign but `-`, no leading zero, and no `-0`.
pub(crate) fn string2ll(s: &str) -> Option<i64> {
    s.parse::<i64>().ok().filter(|n| n.to_string() == s)
}

/// A number as Redis's `string2ull` reads it: as `strtoull` in base 10,
/// which skips leading white space, takes a sign, and negates modulo 2^64
/// after a `-`, except that a negative number in canonical form, which
/// `string2ll` reads first, is out of range.
fn string2ull(s: &str) -> Option<u64> {
    if string2ll(s).is_some_and(|n| n < 0) {
        return None;
    }
    let s = s.trim_start_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r']);
    let (negative, digits) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n = digits.bytes().try_fold(0u64, |n, b| {
        n.checked_mul(10)?.checked_add(u64::from(b - b'0'))
    })?;
    Some(if negative { n.wrapping_neg() } else { n })
}

/// What an `XADD` did.
#[derive(Debug)]
pub enum XAdded {
    /// Appended the entry with this ID, and then trimmed this much.
    New {
        id: StreamEntryId,
        trimmed: Option<Trimmed>,
    },
    /// Found the IID already added, by this entry, so appended nothing.
    Duplicate(StreamEntryId),
}

impl Store {
    /// Drops the IDMP IIDs that have expired at `now_ms` from every stream
    /// that holds any, as Redis' `handleExpiredIdmpEntries` does every
    /// second, so a stream no one writes frees them too. A replica does it
    /// by its own clock, as in Redis: a duplicate its leader still finds
    /// arrives with `*`, which applies as a duplicate whether or not the
    /// IID is still tracked here (see [`Store::xadd_with`]). As in Redis,
    /// this is not a change for `WATCH`.
    pub fn expire_idmp(&self, now_ms: u64) {
        // Nothing expires while the leader's writes or the AOF apply.
        if self.expiry_mode() == ExpiryMode::Ignore {
            return;
        }
        let mut entries = self.entries.borrow_mut();
        self.idmp_keys.borrow_mut().retain(|key| {
            match entries.get_mut(key).map(|entry| &mut entry.value) {
                Some(Value::Stream(stream)) => stream.idmp_expire(now_ms),
                _ => false,
            }
        });
    }

    /// `XADD` with its options: unless the stream exists, `None` if
    /// `no_mkstream`; otherwise what it did. `idmp` is the producer and IID
    /// of `IDMP` or `IDMPAUTO`: for an ID of `*`, an IID the producer
    /// already added returns that entry instead of appending. An explicit
    /// ID, which only the leader or the AOF sends with them, always appends.
    /// From the leader or the AOF, `*` with them never appends: it returns
    /// the entry if the IID is still tracked here, and `None` otherwise.
    ///
    /// # Errors
    /// Returns `WrongType` or an `XADD` error from `StreamRecord::add`.
    pub fn xadd_with(
        &self,
        key: &[u8],
        entry_id: XAddId,
        values: StreamFields,
        no_mkstream: bool,
        trim: Option<&Trim>,
        idmp: Option<(&[u8], &[u8])>,
    ) -> Result<Option<XAdded>> {
        // Applying the leader's writes or the AOF, IIDs expire by the time
        // of the entries appended, which is the leader's clock when it
        // appended them, so they expire about as they did there. An entry
        // the leader dated ahead of its clock does not count past the clock
        // here, which is about the leader's when it is applied live.
        let replaying = self.expiry_mode() == ExpiryMode::Ignore;
        // A leader, Redis or this one, gives a new entry its ID before it
        // propagates it, so `*` with `IDMP` or `IDMPAUTO` from the leader
        // or the AOF is a duplicate the leader found. The IID may have
        // expired here first: by the entries applied since, while the
        // leader's cron had not yet expired it, or by this replica's own
        // clock. It is still a duplicate: it appends and creates nothing.
        let leader_duplicate = replaying && idmp.is_some() && entry_id == XAddId::Auto;
        // As in Redis, where `*` reads `commandTimeSnapshot` and IIDs expire
        // by `server.mstime`, which a command sets to the same time.
        let now = self.now_ms();
        // As in Redis, a duplicate counts as a change, though nothing is
        // appended.
        let duplicate = Cell::new(false);
        let add = |stream: &mut StreamRecord| {
            let clock = (!replaying).then_some(now);
            if let Some((pid, iid)) = idmp.filter(|_| entry_id == XAddId::Auto) {
                if let Some(id) = stream.idmp_duplicate(pid, iid, clock) {
                    // As in Redis, a duplicate does not count as a change
                    // for `WATCH`.
                    duplicate.set(true);
                    return Ok((Some(XAdded::Duplicate(id)), false));
                }
                if leader_duplicate {
                    stream.idmp_count_duplicate();
                    duplicate.set(true);
                    return Ok((None, false));
                }
            }
            let id = stream.add(entry_id, values, now)?;
            if let Some((pid, iid)) = idmp {
                let clock = clock.unwrap_or_else(|| id.parts().0.min(now));
                stream.idmp_record(pid, iid, id, clock);
            }
            let trimmed = trim.map(|trim| stream.trim(trim));
            Ok((Some(XAdded::New { id, trimmed }), true))
        };
        let added = if no_mkstream || leader_duplicate {
            self.with_value_get_mut(key, None, add)?
        } else {
            self.with_value_mut(key, None, add)?
        };
        // As Redis' `xaddCommand`: an entry trimmed others out too.
        if let Some(XAdded::New { trimmed, .. }) = &added {
            self.notify(Classes::STREAM, "xadd", key);
            if trimmed.as_ref().is_some_and(|trimmed| trimmed.deleted > 0) {
                self.notify(Classes::STREAM, "xtrim", key);
            }
        }
        if duplicate.get() || matches!(added, Some(XAdded::New { .. })) {
            // Entries trimmed by the same `XADD` do not count, as in Redis.
            self.dirtied(1);
        }
        if let Some(XAdded::New { .. }) = &added {
            if idmp.is_some() {
                self.idmp_keys.borrow_mut().insert(Key::from(key));
            }
            // A replica may append the leader's entry to a stream that
            // expired here but whose `DEL` has not arrived, or the stream
            // may expire before a woken reader runs. As in Redis, which
            // looks the key up as the leader's client once the leader's
            // command ends, the stream still counts and the read runs
            // again: it finds the stream missing, and keeps waiting unless
            // another key fails it. A client's entry is checked only when
            // the reader runs, so a stream that expires before then does
            // not serve it.
            self.notify_stream_waiters(key);
        }
        Ok(added)
    }

    /// `XCFGSET`: applies `params`, the `IDMP-DURATION` and `IDMP-MAXSIZE`
    /// given or the error parsing them, to the stream at `key`. The key is
    /// looked up first, as in Redis, so a missing key or one of another
    /// type takes precedence over a bad parameter. Returns whether anything
    /// changed. As in Redis, a change does not count for `WATCH`.
    ///
    /// # Errors
    /// Returns `NoSuchKey`, `WrongType`, or the error in `params`.
    pub fn xcfgset(&self, key: &[u8], params: Result<(Option<u64>, Option<u64>)>) -> Result<bool> {
        let changed = self.with_value_get_mut(key, None, |stream: &mut StreamRecord| {
            let (duration, max_size) = params?;
            Ok((Some(stream.idmp_configure(duration, max_size)), false))
        })?;
        if changed == Some(true) {
            self.dirtied(1);
        }
        changed.ok_or_else(|| RedisError::NoSuchKey.into())
    }

    /// `XTRIM`: trims the stream at `key`, if there is one.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    pub fn xtrim(&self, key: &[u8], trim: &Trim) -> Result<Trimmed> {
        self.with_value_get_mut(
            key,
            Some((Classes::STREAM, "xtrim")),
            |stream: &mut StreamRecord| {
                let trimmed = stream.trim(trim);
                let changed = trimmed.deleted > 0;
                Ok((trimmed, changed))
            },
        )
        .inspect(|trimmed| self.dirtied(trimmed.deleted))
    }

    /// A plain `XADD`, with the ID as `XADD` spells it.
    ///
    /// # Errors
    /// Returns `InvalidStreamId`, or an error from `xadd_with`.
    #[cfg(test)]
    pub fn add_stream_entry(
        &self,
        key: &[u8],
        entry_id: &str,
        values: StreamFields,
    ) -> Result<StreamEntryId> {
        match self.xadd_with(key, entry_id.parse()?, values, false, None, None)? {
            Some(XAdded::New { id, .. }) => Ok(id),
            _ => bail!("XADD creates a missing stream"),
        }
    }

    /// `XRANGE` from bounds as it takes them.
    ///
    /// # Errors
    /// Returns an error from `StreamEntryId::parse_range` or `stream_range`.
    #[cfg(test)]
    pub fn get_range_stream_entries(
        &self,
        key: &[u8],
        start: &str,
        end: &str,
        rev: bool,
    ) -> Result<StreamValue> {
        let (start, end) = StreamEntryId::parse_range(start, end)?;
        let entries = self.stream_range(key, start, end, rev, None)?;
        Ok(entries.unwrap_or_default())
    }

    /// `XLEN`: the number of entries in the stream at `key`, or 0 if the
    /// key is absent or has expired.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    pub fn xlen(&self, key: &[u8]) -> Result<i64> {
        let Some(entry) = self.read(key) else {
            return Ok(0);
        };
        let Value::Stream(stream) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(i64::try_from(stream.len()).unwrap_or(i64::MAX))
    }

    /// The entries of the stream at `key` from `start` to `end`, inclusive,
    /// newest first if `rev`, as `XREVRANGE` returns them, and at most
    /// `count` of them; `None` if the key is missing.
    ///
    /// # Errors
    /// Returns `WrongType` if the key holds a non-stream value.
    pub fn stream_range(
        &self,
        key: &[u8],
        start: StreamEntryId,
        end: StreamEntryId,
        rev: bool,
        count: Option<usize>,
    ) -> Result<Option<StreamValue>> {
        let Some(entry) = self.read(key) else {
            return Ok(None);
        };
        let Value::Stream(stream) = &entry.value else {
            bail!(RedisError::WrongType);
        };
        Ok(Some(stream.range_count(start, end, rev, count)))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashSet};
    use std::num::NonZeroU64;

    use tokio::time::Instant;

    use crate::data::idmp;

    use super::*;

    /// Every chunk but the first and the last is full, none is empty, the
    /// IDs increase, and `len` adds up.
    fn check(stream: &StreamRecord) {
        let final_chunk = stream.chunks.len().saturating_sub(1);
        assert!(stream
            .entries()
            .zip(stream.entries().skip(1))
            .all(|((a, _), (b, _))| a < b));
        for (i, chunk) in stream.chunks.iter().enumerate() {
            assert!(!chunk.is_empty() && chunk.len() <= CHUNK);
            if i != 0 && i != final_chunk {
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

    /// A stream of the entries `1-0` to `n-0`.
    fn numbered(n: u64) -> StreamRecord {
        let mut stream = StreamRecord::new();
        for i in 1..=n {
            stream.push(StreamEntryId::new(i, 0), vec![]);
        }
        stream.last_entry_id = StreamEntryId::new(n, 0);
        stream
    }

    fn all_ids(stream: &StreamRecord) -> Vec<StreamEntryId> {
        stream.entries().map(|(id, _)| *id).collect()
    }

    fn trim(to: TrimTo, approx: bool, limit: u64, refs: RefStrategy) -> Trim {
        Trim {
            to,
            approx,
            limit,
            refs,
        }
    }

    #[test]
    fn range_count_takes_from_the_right_end() {
        let stream = numbered(3 * CHUNK as u64 + 10);
        let model: Vec<StreamEntryId> = all_ids(&stream);
        let bounds = [0, 1, 5, 127, 128, 129, 200, 300, 394, 400];
        for &lo in &bounds {
            for &hi in &bounds {
                let (start, end) = (StreamEntryId::new(lo, 0), StreamEntryId::new(hi, 0));
                let inside: Vec<_> = model
                    .iter()
                    .copied()
                    .filter(|id| (start..=end).contains(id))
                    .collect();
                for count in [None, Some(0), Some(1), Some(130), Some(1000)] {
                    let n = count.unwrap_or(usize::MAX);
                    let forward: Vec<_> = inside.iter().copied().take(n).collect();
                    let backward: Vec<_> = inside.iter().rev().copied().take(n).collect();
                    let got = stream.range_count(start, end, false, count);
                    assert_eq!(ids(&got), forward, "{lo}..={hi} {count:?}");
                    let got = stream.range_count(start, end, true, count);
                    assert_eq!(ids(&got), backward, "rev {lo}..={hi} {count:?}");
                }
            }
        }
    }

    #[test]
    fn exact_trims_match_a_model_and_replay_alike() {
        let n = 5 * CHUNK as u64 + 37;
        let original = numbered(n);
        let model = all_ids(&original);
        let mut cases = Vec::new();
        for max_len in [0, 1, 37, 127, 128, 129, 300, n - 1, n, n + 5] {
            cases.push(TrimTo::MaxLen(max_len));
        }
        for min in [0, 1, 2, 100, 129, 130, 257, n, n + 1] {
            cases.push(TrimTo::MinId(StreamEntryId::new(min, 0)));
        }
        cases.push(TrimTo::MinId(StreamEntryId::new(5, 1)));
        for to in cases {
            for refs in [
                RefStrategy::KeepRef,
                RefStrategy::DelRef,
                RefStrategy::Acked,
            ] {
                // Without consumer groups, `~` with references to check is
                // exact too.
                for approx in [false, refs != RefStrategy::KeepRef] {
                    let mut stream = original.clone();
                    let trimmed = stream.trim(&trim(to, approx, 0, refs));
                    check(&stream);
                    let kept: Vec<_> = match to {
                        TrimTo::MaxLen(max) => {
                            let skip = model.len().saturating_sub(usize::try_from(max).unwrap());
                            model[skip..].to_vec()
                        }
                        TrimTo::MinId(min) => {
                            model.iter().copied().filter(|&id| id >= min).collect()
                        }
                    };
                    assert_eq!(all_ids(&stream), kept, "{to:?} {refs:?}");
                    assert_eq!(trimmed.deleted, model.len() - kept.len());
                    // The original, which a snapshot would hold, is intact,
                    // and shares all but at most one chunk.
                    assert_eq!(all_ids(&original), model);
                    assert!(stream.chunks_not_shared_with(&original) <= 1);
                    assert_replays(&original, &stream, to, &trimmed);
                }
            }
        }
    }

    /// The exact trim `trimmed` gives for `to` leaves `original` as `trim`
    /// left `trimmed_stream`.
    fn assert_replays(
        original: &StreamRecord,
        trimmed_stream: &StreamRecord,
        to: TrimTo,
        trimmed: &Trimmed,
    ) {
        let exact = match to {
            TrimTo::MaxLen(_) => TrimTo::MaxLen(trimmed.threshold.parse().unwrap()),
            TrimTo::MinId(_) => {
                TrimTo::MinId(StreamEntryId::parse_strict(&trimmed.threshold).unwrap())
            }
        };
        let mut replica = original.clone();
        replica.trim(&trim(exact, false, 0, RefStrategy::KeepRef));
        assert_eq!(
            all_ids(&replica),
            all_ids(trimmed_stream),
            "{to:?} as {exact:?}"
        );
    }

    #[test]
    fn approximate_trims_remove_only_whole_chunks_within_the_limit() {
        let c = CHUNK as u64;
        let original = numbered(3 * c + 10);
        let keep_ref = RefStrategy::KeepRef;
        let cases = [
            // Two chunks go; a third would leave fewer than asked for.
            (TrimTo::MaxLen(c + 5), 0, 2 * c),
            (TrimTo::MaxLen(c + 10), 0, 2 * c),
            (TrimTo::MaxLen(0), 0, 3 * c + 10),
            (TrimTo::MaxLen(3 * c), 0, 0),
            // The limit stops at a chunk that would pass it.
            (TrimTo::MaxLen(0), c, c),
            (TrimTo::MaxLen(0), 2 * c + 9, 2 * c),
            (TrimTo::MaxLen(0), c - 1, 0),
            // As in Redis, with its default node size, `LIMIT 100` removes
            // one chunk.
            (TrimTo::MaxLen(0), 100, 100),
            // A chunk goes only once all of it is before the ID.
            (TrimTo::MinId(StreamEntryId::new(c, 0)), 0, 0),
            (TrimTo::MinId(StreamEntryId::new(c + 1, 0)), 0, c),
            (TrimTo::MinId(StreamEntryId::new(2 * c + 50, 0)), 0, 2 * c),
            (TrimTo::MinId(StreamEntryId::MAX), 0, 3 * c + 10),
        ];
        for (to, limit, deleted) in cases {
            let mut stream = original.clone();
            let trimmed = stream.trim(&trim(to, true, limit, keep_ref));
            check(&stream);
            assert_eq!(trimmed.deleted as u64, deleted, "{to:?} limit {limit}");
            assert_eq!(stream.len() as u64, 3 * c + 10 - deleted);
            assert_eq!(stream.chunks_not_shared_with(&original), 0);
            assert_replays(&original, &stream, to, &trimmed);
        }

        // With references to check, `~` removes entries one by one, but the
        // limit still counts whole chunks.
        let mut stream = original.clone();
        let to = TrimTo::MaxLen(c + 5);
        let trimmed = stream.trim(&trim(to, true, 2 * c, RefStrategy::DelRef));
        assert_eq!(trimmed.deleted as u64, 2 * c);
        let trimmed = stream.trim(&trim(to, true, 0, RefStrategy::Acked));
        assert_eq!(trimmed.deleted, 5);
        assert_eq!(stream.len() as u64, c + 5);
    }

    #[test]
    fn a_trimmed_stream_keeps_its_last_id_and_takes_new_entries() {
        let n = 2 * CHUNK as u64;
        let mut stream = numbered(n);
        let trimmed = stream.trim(&trim(TrimTo::MaxLen(5), false, 0, RefStrategy::KeepRef));
        assert_eq!(trimmed.threshold, "5");
        assert_eq!(stream.last_entry_id(), StreamEntryId::new(n, 0));
        for i in 0..2 * CHUNK as u64 {
            stream.xadd(&format!("{}-0", n + 100 + i), vec![]).unwrap();
            check(&stream);
        }
        assert_eq!(stream.len(), 5 + 2 * CHUNK);
        let tail = stream.range_count(StreamEntryId::default(), StreamEntryId::MAX, false, Some(6));
        assert_eq!(
            ids(&tail)[..],
            [n - 4, n - 3, n - 2, n - 1, n, n + 100].map(|ms| id(ms, 0))
        );

        // Trimming everything leaves an empty stream with the same last ID,
        // and `MINID` then propagates as nothing.
        let mut empty = stream.clone();
        let trimmed = empty.trim(&trim(
            TrimTo::MinId(StreamEntryId::MAX),
            false,
            0,
            RefStrategy::KeepRef,
        ));
        assert_eq!(empty.len(), 0);
        assert_eq!(empty.last_id(), None);
        assert_eq!(empty.last_entry_id(), stream.last_entry_id());
        assert_eq!(
            trimmed.threshold,
            stream.last_entry_id().next().unwrap().to_string()
        );
    }

    fn parse_args(args: &str, xadd: bool, obey: bool) -> Result<AddTrimArgs, String> {
        let args: Vec<&[u8]> = args.split(' ').map(str::as_bytes).collect();
        AddTrimArgs::parse(&args, xadd, obey).map_err(|e| e.to_string())
    }

    #[test]
    fn xadd_options_parse_as_redis() {
        let p = parse_args("k * f v", true, false).unwrap();
        assert_eq!((p.id_pos, p.id, p.trim), (1, Some(XAddId::Auto), None));

        let p = parse_args("k NoMkStream maxlen ~ 5 1-1 f v", true, false).unwrap();
        assert!(p.no_mkstream);
        assert_eq!((p.id_pos, p.trim_arg), (5, 4));
        assert_eq!(
            p.trim,
            Some(trim(TrimTo::MaxLen(5), true, 10_000, RefStrategy::KeepRef))
        );

        let p = parse_args("k delref MINID = 5 limit 0 6", true, true).unwrap();
        assert_eq!((p.id_pos, p.trim_arg), (7, 4));
        assert_eq!(
            p.trim,
            Some(trim(TrimTo::MinId(id(5, 0)), false, 0, RefStrategy::DelRef))
        );
        // A leader's LIMIT is ignored, even with `=`.
        let p = parse_args("k maxlen ~ 5 limit 9 *", true, true).unwrap();
        assert_eq!(p.trim.unwrap().limit, 0);
        let p = parse_args("k acked maxlen ~ 5 limit 9 *", true, false).unwrap();
        assert_eq!(
            p.trim,
            Some(trim(TrimTo::MaxLen(5), true, 9, RefStrategy::Acked))
        );
        // The last trim option counts, and `=` or `~` resets.
        let p = parse_args("k maxlen 5 *", true, false).unwrap();
        assert_eq!(p.trim_arg, 2);
        // With no ID, the arguments run out.
        let p = parse_args("k maxlen 1 nomkstream", true, false).unwrap();
        assert_eq!((p.id_pos, p.id), (4, None));

        let errors = [
            ("k keepref keepref * f v", INVALID_ID),
            ("k maxlen", INVALID_ID),
            (
                "k maxlen ~ * f v",
                "ERR value is not an integer or out of range",
            ),
            (
                "k maxlen 01 * f v",
                "ERR value is not an integer or out of range",
            ),
            ("k maxlen -1 * f v", "ERR The MAXLEN argument must be >= 0."),
            (
                "k maxlen 1 limit -1 * f v",
                "ERR The LIMIT argument must be >= 0.",
            ),
            ("k minid + * f v", INVALID_ID),
            (
                "k maxlen 1 minid 1 * f v",
                "ERR syntax error, MAXLEN and MINID options at the same time are not compatible",
            ),
            (
                "k limit 5 * f v",
                "ERR syntax error, LIMIT cannot be used without specifying a trimming strategy",
            ),
            (
                "k limit 0 * f v",
                "ERR syntax error, LIMIT cannot be used without the special ~ option",
            ),
            (
                "k maxlen = 1 limit 5 * f v",
                "ERR syntax error, LIMIT cannot be used without the special ~ option",
            ),
        ];
        for (args, expected) in errors {
            assert_eq!(
                parse_args(args, true, false).unwrap_err(),
                expected,
                "{args}"
            );
        }
    }

    #[test]
    fn xadd_options_parse_from_any_bytes() {
        let parse = |args: &[&[u8]]| AddTrimArgs::parse(args, true, false);
        // Options and IDs end at a NUL, as C strings do.
        let p = parse(&[
            b"k",
            b"MAXLEN\0\xff",
            b"~\0\xff",
            b"5",
            b"9-1\0\xff",
            b"\xff",
            b"\xfe",
        ])
        .unwrap();
        assert_eq!((p.id_pos, p.id), (4, Some(XAddId::Exact(id(9, 1)))));
        assert_eq!(
            p.trim,
            Some(trim(TrimTo::MaxLen(5), true, 10_000, RefStrategy::KeepRef))
        );
        // `*` and a NUL is `*`, however long, where an ID is at most 127
        // bytes.
        let star = [&b"*\0"[..], &[0xff; 200]].concat();
        assert_eq!(
            parse(&[b"k", &star, b"f", b"v"]).unwrap().id,
            Some(XAddId::Auto)
        );
        let long = [&b"5-1\0"[..], &[b'a'; 200]].concat();
        let errors: [(&[&[u8]], &str); 4] = [
            (&[b"k", &long, b"f", b"v"], INVALID_ID),
            (&[b"k", b"\xff", b"f", b"v"], INVALID_ID),
            (&[b"k", b"MINID", b"\xff", b"*", b"f", b"v"], INVALID_ID),
            (
                &[b"k", b"MAXLEN", b"\xff", b"*", b"f", b"v"],
                "ERR value is not an integer or out of range",
            ),
        ];
        for (args, expected) in errors {
            assert_eq!(parse(args).unwrap_err().to_string(), expected);
        }
        // A producer and an IID are any bytes, NULs included.
        let p = parse(&[b"k", b"IDMP", b"\xff\0p", b"\xfe", b"*", b"f", b"v"]).unwrap();
        assert_eq!(
            p.idmp,
            Some(IdmpArg {
                pid: b"\xff\0p".to_vec(),
                iid: Some(b"\xfe".to_vec()),
            })
        );
    }

    #[test]
    fn xadd_idmp_options_parse_as_redis() {
        let idmp = |pid: &str, iid: Option<&str>| {
            Some(IdmpArg {
                pid: pid.into(),
                iid: iid.map(Into::into),
            })
        };
        let p = parse_args("k IdMp p i * f v", true, false).unwrap();
        assert_eq!((p.id_pos, p.idmp), (4, idmp("p", Some("i"))));
        let p = parse_args("k nomkstream idmpauto p maxlen 1 * f v", true, false).unwrap();
        assert_eq!((p.id_pos, p.idmp), (6, idmp("p", None)));
        // `IDMP` takes the next two arguments, whatever they are.
        let p = parse_args("k idmp * * * f v", true, false).unwrap();
        assert_eq!((p.id_pos, p.idmp), (4, idmp("*", Some("*"))));
        // The leader and the AOF send the ID the leader appended.
        let p = parse_args("k idmp p i 5-1 f v", true, true).unwrap();
        assert_eq!(p.id, Some(XAddId::Exact(id(5, 1))));

        let errors = [
            (
                "k idmp p i 1-1 f v",
                "ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs",
            ),
            (
                "k idmpauto p 5-* f v",
                "ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs",
            ),
            (
                "k idmp  i * f v",
                "ERR syntax error, IDMP requires a non-empty producer ID",
            ),
            (
                "k idmp p  * f v",
                "ERR syntax error, IDMP requires a non-empty idempotent ID",
            ),
            (
                "k idmpauto  * f v",
                "ERR syntax error, IDMPAUTO requires a non-empty producer ID",
            ),
            (
                "k idmp p i idmp p j * f v",
                "ERR syntax error, IDMP/IDMPAUTO specified multiple times",
            ),
            (
                "k idmpauto p idmp p i * f v",
                "ERR syntax error, IDMP/IDMPAUTO specified multiple times",
            ),
            // Too few arguments left to be options, so read as the ID.
            ("k idmp p", INVALID_ID),
            ("k idmpauto", INVALID_ID),
            // `IDMP p *` takes `*` as the IID, then `f` as the ID.
            ("k idmp p * f v", INVALID_ID),
            ("k idmp p i *a f v", INVALID_ID),
        ];
        for (args, expected) in errors {
            assert_eq!(
                parse_args(args, true, false).unwrap_err(),
                expected,
                "{args}"
            );
        }
        // Not options of `XTRIM`.
        assert_eq!(
            parse_args("k idmpauto p maxlen 1", false, false).unwrap_err(),
            "ERR syntax error"
        );
    }

    #[test]
    fn xtrim_options_parse_as_redis() {
        let p = parse_args("k minid ~ 5-1 limit 3", false, false).unwrap();
        assert_eq!(p.trim_arg, 3);
        assert_eq!(
            p.trim,
            Some(trim(TrimTo::MinId(id(5, 1)), true, 3, RefStrategy::KeepRef))
        );
        let syntax = "ERR syntax error";
        for (args, expected) in [
            ("k keepref keepref maxlen 1", syntax),
            ("k nomkstream maxlen 1", syntax),
            ("k maxlen 1 extra", syntax),
            ("k maxlen", syntax),
            (
                "k limit 0",
                "ERR syntax error, XTRIM must be called with a trimming strategy",
            ),
        ] {
            assert_eq!(
                parse_args(args, false, false).unwrap_err(),
                expected,
                "{args}"
            );
        }
    }

    #[test]
    fn xrange_count_parses_as_redis() {
        let parse = |s: &str| {
            let args: Vec<&str> = s.split(' ').filter(|a| !a.is_empty()).collect();
            parse_range_count(&args).map_err(|e| e.to_string())
        };
        assert_eq!(parse(""), Ok(None));
        assert_eq!(parse("COUNT 2"), Ok(Some(2)));
        assert_eq!(parse("count 0"), Ok(Some(0)));
        assert_eq!(parse("count -5"), Ok(Some(0)));
        assert_eq!(parse("count 1 count 7"), Ok(Some(7)));
        let not_int = "ERR value is not an integer or out of range";
        for s in ["count x", "count 01", "count +1", "count 1.5"] {
            assert_eq!(parse(s), Err(not_int.to_owned()), "{s}");
        }
        for s in ["count", "foo 1", "count 1 foo"] {
            assert_eq!(parse(s), Err("ERR syntax error".to_owned()), "{s}");
        }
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
            let fields = vec![(b"i"[..].into(), i.to_string().as_bytes().into())];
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
        let fields = || vec![(b"f"[..].into(), b"v"[..].into())];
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
            .map(|&(k, v)| (k.as_bytes().into(), v.as_bytes().into()))
            .collect();
        stream.xadd("1-1", fields.clone()).unwrap();
        let all = stream.xrange(StreamEntryId::default(), StreamEntryId::MAX, false);
        let (_, stored) = all.iter().next().unwrap();
        assert_eq!(*stored, fields);
    }

    #[test]
    fn xadd_rejects_a_time_past_u64() {
        let mut stream = StreamRecord::new();
        let fields = || vec![(b"f"[..].into(), b"v"[..].into())];
        assert!(stream.xadd("18446744073709551616-0", fields()).is_err());
        assert!(stream.xadd("18446744073709551616-*", fields()).is_err());
        assert!(stream.xadd("18446744073709551615-1", fields()).is_ok());
    }

    /// The Redis error message of a failed `XADD`.
    fn xadd_err(stream: &mut StreamRecord, id: &str) -> String {
        let fields = vec![(b"f"[..].into(), b"v"[..].into())];
        stream.xadd(id, fields).unwrap_err().to_string()
    }

    const TOP_ITEM: &str =
        "ERR The ID specified in XADD is equal or smaller than the target stream top item";
    const EXHAUSTED: &str =
        "ERR The stream has exhausted the last possible ID, unable to add more items";
    const ZERO: &str = "ERR The ID specified in XADD must be greater than 0-0";

    #[test]
    fn auto_sequence_after_the_largest_sequence_number_is_rejected() {
        let fields = || vec![(b"f"[..].into(), b"v"[..].into())];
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
        let fields = || vec![(b"f"[..].into(), b"v"[..].into())];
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
        let fields = || vec![(b"f"[..].into(), b"v"[..].into())];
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
    fn prev_id_borrows_from_the_millisecond() {
        assert_eq!(
            StreamEntryId::new(5, 2).prev(),
            Some(StreamEntryId::new(5, 1))
        );
        assert_eq!(
            StreamEntryId::new(6, 0).prev(),
            Some(StreamEntryId::new(5, u64::MAX))
        );
        assert_eq!(StreamEntryId::default().prev(), None);
    }

    const INVALID_ID: &str = "ERR Invalid stream ID specified as stream command argument";

    fn id(ms: u64, seq: u64) -> StreamEntryId {
        StreamEntryId::new(ms, seq)
    }

    #[test]
    fn numbers_parse_as_redis_string2ull() {
        let cases = [
            ("0", Some(0)),
            ("5", Some(5)),
            ("05", Some(5)),
            ("+5", Some(5)),
            (" \t5", Some(5)),
            ("18446744073709551615", Some(u64::MAX)),
            // `strtoull` negates modulo 2^64, but only after `string2ll`
            // has turned down the number.
            (" -1", Some(u64::MAX)),
            ("-01", Some(u64::MAX)),
            ("-18446744073709551615", Some(1)),
            ("-1", None),
            ("-9223372036854775808", None),
            ("18446744073709551616", None),
            ("", None),
            ("+", None),
            ("-", None),
            ("5 ", None),
            ("5a", None),
            ("--1", None),
        ];
        for (s, expected) in cases {
            assert_eq!(string2ull(s), expected, "{s:?}");
        }
    }

    #[test]
    fn xadd_ids_parse_strictly() {
        let parse = |s: &str| s.parse::<XAddId>().map_err(|e| e.to_string());
        assert_eq!(parse("*"), Ok(XAddId::Auto));
        assert_eq!(parse("5-*"), Ok(XAddId::NextIn(5)));
        assert_eq!(parse("5"), Ok(XAddId::Exact(id(5, 0))));
        assert_eq!(parse("5-3"), Ok(XAddId::Exact(id(5, 3))));
        assert!(parse("0").unwrap().is_zero());
        assert!(parse("0-0").unwrap().is_zero());
        assert!(!parse("0-*").unwrap().is_zero());
        // Redis reads the ID as a C string, which ends at a NUL.
        assert_eq!(parse("5\0x"), Ok(XAddId::Exact(id(5, 0))));
        assert_eq!(parse("*\0x"), Ok(XAddId::Auto));
        for s in [
            "-", "+", "abc", "5-", "-5", "5-**", "*-1", "**", "5-1-1", "\0",
        ] {
            assert_eq!(parse(s), Err(INVALID_ID.to_owned()), "{s:?}");
        }
        assert_eq!(parse(&"1".repeat(128)), Err(INVALID_ID.to_owned()));
    }

    #[test]
    fn xread_ids_parse_strictly_with_sequence_zero() {
        let parse = |s: &str| StreamEntryId::parse_strict(s).map_err(|e| e.to_string());
        assert_eq!(parse("5"), Ok(id(5, 0)));
        assert_eq!(parse("5-1"), Ok(id(5, 1)));
        for s in ["-", "+", "(5", "5-*", "$x"] {
            assert_eq!(parse(s), Err(INVALID_ID.to_owned()), "{s:?}");
        }
    }

    #[test]
    fn xread_budget_counts_reply_bytes_as_redis() {
        let mut stream = StreamRecord::new();
        let wide = (0..5)
            .map(|i| {
                (
                    format!("f{i}").as_bytes().into(),
                    "v".repeat(10).as_bytes().into(),
                )
            })
            .collect::<StreamFields>();
        stream.push(id(1, 0), wide);
        stream.push(
            id(10_000_000_000, 12),
            vec![(b"f"[..].into(), b"v"[..].into())],
        );
        let read = |max_size| {
            let mut budget = XReadBudget::new(XReadLimits {
                max_size: Some(max_size),
                ..XReadLimits::default()
            });
            let found = stream.entries_after(b"k", StreamEntryId::default(), &mut budget);
            (found.map(|found| found.0.len()), budget.bytes)
        };
        // `*2`, `$1 k`, then `*2`, `$3 1-0`, `*10`, five `$2 fN` and five
        // `$10 v..v`: 11 + 143 bytes before the second entry.
        assert_eq!(read(1), (Some(1), 154 + 4));
        assert_eq!(read(154), (Some(1), 154 + 4));
        // The second entry, `*2`, `$14 10000000000-12`, `*2`, `$1 f` and
        // `$1 v`, takes 43 bytes, then the header of the two entries, `*2`, 4.
        assert_eq!(read(155), (Some(2), 154 + 43 + 4));
        // Nothing after the newest entry leaves the stream out.
        let mut budget = XReadBudget::new(XReadLimits::default());
        assert!(stream
            .entries_after(b"k", id(10_000_000_000, 12), &mut budget)
            .is_none());
        assert_eq!(budget.bytes, 0);
    }

    #[test]
    fn range_bounds_parse_as_redis_xrange() {
        let parse = |start: &str, end: &str| {
            StreamEntryId::parse_range(start, end).map_err(|e| e.to_string())
        };
        let max = StreamEntryId::MAX;
        assert_eq!(parse("-", "+"), Ok((id(0, 0), max)));
        // A bound with no sequence number covers its whole millisecond.
        assert_eq!(parse("5", "5"), Ok((id(5, 0), id(5, u64::MAX))));
        // Exclusive bounds move one ID inwards, across milliseconds too.
        assert_eq!(parse("(5-1", "(6-0"), Ok((id(5, 2), id(5, u64::MAX))));
        assert_eq!(parse("(5", "(6"), Ok((id(5, 1), id(6, u64::MAX - 1))));
        assert_eq!(parse("(0", "+"), Ok((id(0, 1), max)));
        // `(` alone is not a bound, nor is `(` before `-` or `+`.
        for (start, end) in [
            ("(", "+"),
            ("-", "("),
            ("(-", "+"),
            ("-", "(+"),
            ("((5", "+"),
        ] {
            assert_eq!(
                parse(start, end),
                Err(INVALID_ID.to_owned()),
                "{start} {end}"
            );
        }
        let start = "ERR invalid start ID for the interval";
        let end = "ERR invalid end ID for the interval";
        let top = format!("({max}");
        assert_eq!(parse(&top, "+"), Err(start.to_owned()));
        assert_eq!(parse("-", "(0-0"), Err(end.to_owned()));
        assert_eq!(parse("-", "(0"), Ok((id(0, 0), id(0, u64::MAX - 1))));
        // Redis checks the start bound fully before the end bound.
        assert_eq!(parse(&top, "abc"), Err(start.to_owned()));
        assert_eq!(parse("abc", "(0-0"), Err(INVALID_ID.to_owned()));
        assert_eq!(parse("-", "abc"), Err(INVALID_ID.to_owned()));
    }

    #[test]
    fn xadd_zero_id_errors_match_redis() {
        let fields = || vec![(b"f"[..].into(), b"v"[..].into())];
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

    #[test]
    fn xadd_rejects_other_types() {
        let store = Store::default();
        store.set(b"s", Arc::from(&b"v"[..]), None);
        let err = store.add_stream_entry(b"s", "1-1", vec![(b"f"[..].into(), b"v"[..].into())]);
        assert!(err.unwrap_err().to_string().starts_with("WRONGTYPE"));
        assert_eq!(store.type_(b"s"), "string");
    }

    /// How many IIDs the stream at `key` tracks, and how many duplicates
    /// it counted, if it ever used IDMP.
    fn idmp_counts(store: &Store, key: &[u8]) -> Option<(usize, u64)> {
        let entries = store.entries.borrow();
        let Value::Stream(stream) = &entries.get(key)?.value else {
            return None;
        };
        stream
            .idmp()
            .map(|idmp| (idmp.iid_count(), idmp.duplicates()))
    }

    /// `XADD key IDMP p iid id f v`.
    fn idmp_xadd(store: &Store, key: &[u8], id: XAddId, iid: &str) -> Option<XAdded> {
        let fields = vec![(b"f"[..].into(), b"v"[..].into())];
        let idmp = Some((&b"p"[..], iid.as_bytes()));
        store.xadd_with(key, id, fields, false, None, idmp).unwrap()
    }

    /// A leader sends a duplicate it found with `*`. Applied after an entry
    /// that expired the IID here, as when the leader's cron has not yet
    /// expired it there, it still appends nothing, and on a missing key it
    /// creates nothing.
    #[test]
    fn a_replayed_duplicate_appends_nothing_even_if_its_iid_expired() {
        let store = Store::default();
        store.set_expiry_mode(ExpiryMode::Ignore);
        let at = |ms| XAddId::Exact(StreamEntryId::new(ms, 0));
        idmp_xadd(&store, b"s", at(1_000), "i");
        // `IDMP-DURATION` after `1000-0`, so `i` expires.
        idmp_xadd(&store, b"s", at(101_000), "j");
        assert_eq!(idmp_counts(&store, b"s"), Some((1, 0)));
        assert!(idmp_xadd(&store, b"s", XAddId::Auto, "i").is_none());
        assert_eq!(store.xlen(b"s").unwrap(), 2);
        // Counted, as the leader counted it.
        assert_eq!(idmp_counts(&store, b"s"), Some((1, 1)));
        assert!(matches!(
            idmp_xadd(&store, b"s", XAddId::Auto, "j"),
            Some(XAdded::Duplicate(id)) if id == StreamEntryId::new(101_000, 0)
        ));
        assert!(idmp_xadd(&store, b"t", XAddId::Auto, "i").is_none());
        assert_eq!(store.type_(b"t"), "none");
    }

    /// The cron pass frees expired IIDs of a stream no one writes, and
    /// stops visiting a stream once it has none, or once it is gone.
    #[test]
    fn the_idmp_cron_frees_expired_iids_of_an_idle_stream() {
        let store = Store::default();
        let now = idmp::now_ms();
        idmp_xadd(&store, b"s", XAddId::Auto, "i");
        idmp_xadd(&store, b"gone", XAddId::Auto, "i");
        store.del(&[b"gone"]);
        let later = now + idmp::DEFAULT_DURATION * 1000 + 1000;
        // Nothing expires while the leader's writes or the AOF apply.
        store.set_expiry_mode(ExpiryMode::Ignore);
        store.expire_idmp(later);
        assert_eq!(idmp_counts(&store, b"s"), Some((1, 0)));
        store.set_expiry_mode(ExpiryMode::Hide);
        store.expire_idmp(now);
        assert_eq!(idmp_counts(&store, b"s"), Some((1, 0)));
        assert_eq!(store.idmp_keys.borrow().len(), 1);
        // A snapshot keeps the IIDs it shares.
        let shared = store.entries.borrow()[b"s"].value.clone();
        store.expire_idmp(later);
        assert_eq!(idmp_counts(&store, b"s"), Some((0, 0)));
        assert!(store.idmp_keys.borrow().is_empty());
        let Value::Stream(shared) = shared else {
            unreachable!()
        };
        assert_eq!(shared.idmp().map(idmp::Idmp::iid_count), Some(1));
    }

    /// As in Redis, where `streamNextID` reads `commandTimeSnapshot` and
    /// IIDs expire by `server.mstime`, which a command sets to the same
    /// time, `XADD *` dates its entry, and expires IIDs, at the command
    /// time.
    #[test]
    fn xadd_runs_at_the_command_time() {
        let store = Store::default();
        let time = |ms| Some(NonZeroU64::new(ms).unwrap());
        store.set_command_time(time(5_000));
        assert!(matches!(
            idmp_xadd(&store, b"s", XAddId::Auto, "i"),
            Some(XAdded::New { id, .. }) if id == StreamEntryId::new(5_000, 0)
        ));
        // A millisecond before its duration ends, `i` has not expired.
        store.set_command_time(time(5_000 + idmp::DEFAULT_DURATION * 1000 - 1));
        assert!(matches!(
            idmp_xadd(&store, b"s", XAddId::Auto, "i"),
            Some(XAdded::Duplicate(id)) if id == StreamEntryId::new(5_000, 0)
        ));
        store.set_command_time(time(5_000 + idmp::DEFAULT_DURATION * 1000));
        assert!(matches!(
            idmp_xadd(&store, b"s", XAddId::Auto, "i"),
            Some(XAdded::New { id, .. })
                if id == StreamEntryId::new(5_000 + idmp::DEFAULT_DURATION * 1000, 0)
        ));
        store.set_command_time(None);
    }

    /// Streams loaded with IIDs are visited too, so they expire unwritten.
    #[test]
    fn the_idmp_cron_visits_loaded_streams() {
        const IDMP_RDB: &[u8] = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/redis-8.12-idmp.rdb"
        ));
        let store = Store::default();
        store.load_rdb(IDMP_RDB).unwrap();
        assert_eq!(idmp_counts(&store, b"s").map(|(iids, _)| iids), Some(4));
        // The fixture's IIDs last a second: the one stamped with the clock
        // when it was made has expired, and those after its far-future
        // entry have not.
        store.expire_idmp(idmp::now_ms());
        assert_eq!(idmp_counts(&store, b"s").map(|(iids, _)| iids), Some(3));
    }

    #[test]
    fn failed_xadd_does_not_create_the_key() {
        let store = Store::default();
        let err = store.add_stream_entry(b"s", "0-0", vec![(b"f"[..].into(), b"v"[..].into())]);
        assert!(err.is_err());
        assert_eq!(store.type_(b"s"), "none");
    }

    #[test]
    fn a_stream_moved_or_copied_is_visited_by_the_idmp_cron() {
        let store = Store::default();
        idmp_xadd(&store, b"s", XAddId::Auto, "i");
        store.idmp_keys.borrow_mut().clear();
        assert!(store.rename(b"s", b"t", false).unwrap());
        assert!(store.copy(b"t", &store, b"u", false));
        let tracked: HashSet<Key> = store.idmp_keys.borrow().iter().cloned().collect();
        assert_eq!(tracked, HashSet::from([Key::from("t"), Key::from("u")]));
        store.expire_idmp(idmp::now_ms() + idmp::DEFAULT_DURATION * 1000 + 1000);
        assert_eq!(idmp_counts(&store, b"t"), Some((0, 0)));
        assert_eq!(idmp_counts(&store, b"u"), Some((0, 0)));
    }

    /// Prints what stream commands cost with no snapshot holding the
    /// stream. Run it with
    /// `cargo test --release --lib -- --ignored --nocapture stream_cost`.
    #[test]
    #[ignore = "a measurement, not a check"]
    fn stream_cost() {
        const N: u32 = 1_000_000;
        fn time(what: &str, ops: u32, f: impl FnOnce()) {
            let start = Instant::now();
            f();
            eprintln!("{what}: {:?} per call", start.elapsed() / ops);
        }
        let store = Store::default();
        let ids: Vec<String> = (1..=N).map(|i| format!("{i}-1")).collect();
        time("XADD of one entry", N, || {
            for id in &ids {
                let fields = vec![(b"field"[..].into(), b"value"[..].into())];
                store.add_stream_entry(b"s", id, fields).unwrap();
            }
        });
        time("XRANGE of 100 entries", N / 10, || {
            for _ in 0..N / 10 {
                store
                    .get_range_stream_entries(b"s", "-", "100-1", false)
                    .unwrap();
            }
        });
        time("XRANGE of 100 entries from the middle", N / 10, || {
            for _ in 0..N / 10 {
                store
                    .get_range_stream_entries(b"s", "500000", "500099-1", false)
                    .unwrap();
            }
        });
        time("XRANGE of the last entry", N, || {
            for _ in 0..N {
                store
                    .get_range_stream_entries(b"s", "1000000", "+", false)
                    .unwrap();
            }
        });
    }
}
