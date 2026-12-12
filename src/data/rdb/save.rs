//! Writing RDB snapshots, as a leader sends to a replica on a full resync.
//!
//! Each value uses the simplest encoding that Redis still loads: plain
//! strings, a list as quicklist nodes as Redis saves them, a sorted set
//! as the listpack Redis would hold it in, or else with binary scores, and
//! a stream as listpack nodes. With `rdbcompression` on, a string longer
//! than 20 bytes is LZF-compressed when that saves at least 4 bytes, as
//! Redis does. The checksum is zero, which Redis reads as "saved without a
//! checksum" and does not verify.

use std::borrow::Borrow;
use std::io::Write;

use anyhow::{Context, Result};

use super::crc64::crc64;
use super::lzf;
use super::{
    AUX, ENC_INT16, ENC_INT32, ENC_INT8, ENC_LZF, EOF, EXPIRETIME_MS, FREQ, IDLE, KEY_NOEVICT,
    QUICKLIST_NODE_PACKED, QUICKLIST_NODE_PLAIN, RDB_VERSION, REPL_STREAM_DB, SELECTDB,
    STREAM_ITEM_SAMEFIELDS, TYPE_LIST_QUICKLIST_2, TYPE_STREAM_LISTPACKS, TYPE_STREAM_LISTPACKS_4,
    TYPE_STRING, TYPE_ZSET_2, TYPE_ZSET_LISTPACK,
};
use crate::data::evict::Usage;
use crate::data::idmp::Idmp;
use crate::data::list::{as_integer, ListRecord};
use crate::data::sorted_set::SortedSetRecord;
use crate::data::stream::{StreamEntryId, StreamFields, StreamRecord};
use crate::data::string2ll;
use crate::data::{Entry, Value};
use crate::fpconv::d2string;

/// Version 11 is the newest that every type written here belongs to, but
/// for a stream with idempotent-producer state, which needs a type that
/// only Redis 8.6 and later read. Redis checks only that the version is
/// not newer than its own, so the header can stay at 11.
const HEADER: &[u8] = b"REDIS0011";

/// Limits on one stream node, as Redis' defaults `stream-node-max-entries`
/// and `stream-node-max-bytes`. A node closes once it reaches either one.
const STREAM_NODE_ENTRIES: usize = 100;
const STREAM_NODE_BYTES: usize = 4096;

/// Write every key in `entries`, with its expiry, as database 0, saving
/// none of their eviction clocks (see [`save_dbs`]).
#[cfg(test)]
pub(in crate::data) fn save(
    w: &mut impl Write,
    entries: impl IntoIterator<Item = (impl AsRef<[u8]>, impl Borrow<Entry>)>,
    stream_db: Option<usize>,
) -> Result<()> {
    save_dbs(w, [(0, entries)], stream_db, Usage::None, true)
}

/// Write the keys of each database in `dbs`, with their expiries, a
/// database that has none left out, as Redis does. Owned entries drop as
/// soon as they are written. With `stream_db`, record it in the
/// `repl-stream-db` aux field, as Redis does: the database the replication
/// stream is in at the snapshot, which a replica loading it starts the
/// stream in. Each key's eviction clock is saved as `usage` says, and
/// strings are compressed if `compress`, as Redis' `rdbcompression`.
pub(in crate::data) fn save_dbs<E>(
    w: &mut impl Write,
    dbs: impl IntoIterator<Item = (usize, E)>,
    stream_db: Option<usize>,
    usage: Usage,
    compress: bool,
) -> Result<()>
where
    E: IntoIterator,
    E::Item: KeyEntry,
{
    let w = &mut Out { w, compress };
    w.write_all(HEADER)?;
    if let Some(db) = stream_db {
        w.write_all(&[AUX])?;
        write_string(w, REPL_STREAM_DB)?;
        write_string(w, db.to_string().as_bytes())?;
    }
    for (db, entries) in dbs {
        let mut entries = entries.into_iter().peekable();
        if entries.peek().is_none() {
            continue;
        }
        w.write_all(&[SELECTDB])?;
        write_len(w, db)?;
        for item in entries {
            let (key, entry) = item.parts();
            write_entry(w, key, entry, usage)?;
        }
    }
    w.write_all(&[EOF])?;
    w.write_all(&[0; 8])?;
    Ok(())
}

/// Where a snapshot or payload goes, and whether its strings are
/// compressed (see [`write_string`]).
struct Out<W> {
    w: W,
    compress: bool,
}

impl<W: Write> Write for Out<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.w.write(buf)
    }

    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        self.w.write_all(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.w.flush()
    }
}

/// A key and its entry, owned or borrowed, as [`save_dbs`] takes them.
pub(in crate::data) trait KeyEntry {
    fn parts(&self) -> (&[u8], &Entry);
}

impl<K: AsRef<[u8]>, E: Borrow<Entry>> KeyEntry for (K, E) {
    fn parts(&self) -> (&[u8], &Entry) {
        (self.0.as_ref(), self.1.borrow())
    }
}

/// One key, with its expiry and what `usage` saves of its eviction clock.
fn write_entry(w: &mut Out<impl Write>, key: &[u8], entry: &Entry, usage: Usage) -> Result<()> {
    if let Some(expiry) = entry.expiry {
        // Redis reads the time as signed: a later one, which only the
        // library can set, is saved as the latest it can hold.
        let ms = i64::try_from(expiry.get()).unwrap_or(i64::MAX);
        w.write_all(&[EXPIRETIME_MS])?;
        w.write_all(&ms.to_le_bytes())?;
    }
    // As Redis' `rdbSaveKeyValuePair`, its idle time or access count
    // comes after its expiry.
    if let Some(idle) = usage.idle(entry.lru()) {
        w.write_all(&[IDLE])?;
        write_u64(w, idle)?;
    }
    if let Some(freq) = usage.freq(entry.lru()) {
        w.write_all(&[FREQ, freq])?;
    }
    // A blessed key is flagged by the opcode alone, after those.
    if entry.no_evict {
        w.write_all(&[KEY_NOEVICT])?;
    }
    w.write_all(&[value_type(&entry.value)])?;
    write_string(w, key)?;
    write_value(w, &entry.value)
}

/// `value` as `DUMP` serializes it, as Redis' `createDumpPayload`: its
/// type and its encoding as in a snapshot, then the RDB version of the
/// Redis this follows, and the CRC-64 of all that, both little-endian.
/// Strings are compressed if `compress`, as Redis' `rdbcompression`.
pub(in crate::data) fn dump(value: &Value, compress: bool) -> Result<Vec<u8>> {
    let mut payload = vec![value_type(value)];
    write_value(
        &mut Out {
            w: &mut payload,
            compress,
        },
        value,
    )?;
    payload.extend_from_slice(&RDB_VERSION.to_le_bytes());
    let crc = crc64(&payload);
    payload.extend_from_slice(&crc.to_le_bytes());
    Ok(payload)
}

/// The RDB type byte `value` is written with.
fn value_type(value: &Value) -> u8 {
    match value {
        Value::String(_) => TYPE_STRING,
        Value::List(_) => TYPE_LIST_QUICKLIST_2,
        Value::SortedSet(set) if set.encoding() == "listpack" => TYPE_ZSET_LISTPACK,
        Value::SortedSet(_) => TYPE_ZSET_2,
        Value::Stream(stream) if idmp_state(stream).is_some() => TYPE_STREAM_LISTPACKS_4,
        // TODO(#12): a stream without IDMP state is written as type 15, where Redis 8.12 writes
        // type 27 (`TYPE_STREAM_LISTPACKS_5` here, with the consumer-group and active-time fields),
        // so its `DUMP` bytes differ from Redis even though its listpacks match.
        Value::Stream(_) => TYPE_STREAM_LISTPACKS,
    }
}

/// `value` in the encoding its [`value_type`] names.
fn write_value(w: &mut Out<impl Write>, value: &Value) -> Result<()> {
    match value {
        Value::String(s) => write_string(w, s),
        Value::List(list) => write_list(w, list),
        Value::SortedSet(set) => write_sorted_set(w, set),
        Value::Stream(stream) => write_stream(w, stream),
    }
}

fn write_len(w: &mut impl Write, len: usize) -> Result<()> {
    write_u64(w, u64::try_from(len)?)
}

/// A length or counter in the shortest of the RDB's four widths.
fn write_u64(w: &mut impl Write, len: u64) -> Result<()> {
    match len {
        0..0x40 => w.write_all(&[u8::try_from(len)?])?,
        0x40..0x4000 => w.write_all(&(u16::try_from(len)? | 0x4000).to_be_bytes())?,
        0x4000..=0xffff_ffff => {
            w.write_all(&[0x80])?;
            w.write_all(&u32::try_from(len)?.to_be_bytes())?;
        }
        _ => {
            w.write_all(&[0x81])?;
            w.write_all(&len.to_be_bytes())?;
        }
    }
    Ok(())
}

/// A string, as an integer if it is one Redis would store that way, as
/// `rdbSaveRawString` does: up to 11 bytes, the canonical decimal form of a
/// number that fits in 32 bits. Otherwise, when compressing, a string over
/// 20 bytes that LZF shrinks by at least 4 bytes is stored compressed, as
/// `rdbSaveLzfStringObject` stores it: the compressed length, the original
/// length, then the compressed bytes.
fn write_string(w: &mut Out<impl Write>, bytes: &[u8]) -> Result<()> {
    if bytes.len() <= 11 {
        if let Some(n) = std::str::from_utf8(bytes).ok().and_then(string2ll) {
            if let Ok(n) = i8::try_from(n) {
                w.write_all(&[ENC_INT8])?;
                w.write_all(&n.to_le_bytes())?;
                return Ok(());
            }
            if let Ok(n) = i16::try_from(n) {
                w.write_all(&[ENC_INT16])?;
                w.write_all(&n.to_le_bytes())?;
                return Ok(());
            }
            if let Ok(n) = i32::try_from(n) {
                w.write_all(&[ENC_INT32])?;
                w.write_all(&n.to_le_bytes())?;
                return Ok(());
            }
        }
    }
    if w.compress && bytes.len() > 20 {
        if let Some(compressed) = lzf::compress(bytes, bytes.len() - 4) {
            w.write_all(&[ENC_LZF])?;
            write_len(w, compressed.len())?;
            write_len(w, bytes.len())?;
            w.write_all(&compressed)?;
            return Ok(());
        }
    }
    write_len(w, bytes.len())?;
    w.write_all(bytes)?;
    Ok(())
}

/// A list as Redis' `rdbSaveObject` saves one, as type
/// `TYPE_LIST_QUICKLIST_2`: node by node, so the nodes, and with them
/// `OBJECT ENCODING`, load back as they were. A packed node is a listpack
/// of its elements; a plain node is its one element as is.
fn write_list(w: &mut Out<impl Write>, list: &ListRecord) -> Result<()> {
    let nodes = list.node_layout();
    write_len(w, nodes.len())?;
    let mut elements = list.iter();
    for (count, plain) in nodes {
        if plain {
            write_len(w, QUICKLIST_NODE_PLAIN)?;
            let element = elements.next().context("A list node past its elements")?;
            write_string(w, element)?;
            continue;
        }
        write_len(w, QUICKLIST_NODE_PACKED)?;
        let mut lp = Listpack::default();
        for element in elements.by_ref().take(count) {
            // As Redis' `lpAppend`, a string that reads as an integer is
            // stored as one.
            match as_integer(element) {
                Some(n) => lp.int(n),
                None => lp.string(element),
            }
        }
        write_string(w, &lp.finish()?)?;
    }
    anyhow::ensure!(elements.next().is_none(), "A list longer than its nodes");
    Ok(())
}

/// A sorted set as Redis' `rdbSaveObject` saves one. A set Redis would
/// hold as a listpack is that listpack, as type `TYPE_ZSET_LISTPACK`:
/// each member, then its score as `d2string` prints it, in order, each
/// stored as an integer if it reads as one, as `zzlInsertAt` stores them.
/// So a score of -0, which a set loaded from an older listpack keeps, stays
/// the text `-0`. Any other set is type `TYPE_ZSET_2`: its length, then
/// each member and its binary score, from the last member to the first.
fn write_sorted_set(w: &mut Out<impl Write>, set: &SortedSetRecord) -> Result<()> {
    if set.encoding() == "listpack" {
        let mut lp = Listpack::default();
        for (member, score) in set.entries() {
            for element in [member, d2string(score).as_bytes()] {
                match as_integer(element) {
                    Some(n) => lp.int(n),
                    None => lp.string(element),
                }
            }
        }
        return write_string(w, &lp.finish()?);
    }
    write_len(w, usize::try_from(set.len())?)?;
    // From the highest score down, as Redis walks its set from the tail.
    let entries: Vec<_> = set.entries().collect();
    for (member, score) in entries.into_iter().rev() {
        write_string(w, member)?;
        w.write_all(&score.to_le_bytes())?;
    }
    Ok(())
}

/// The stream's idempotent-producer state, unless it is what a stream that
/// never used it holds, which the older stream type implies.
fn idmp_state(stream: &StreamRecord) -> Option<&Idmp> {
    stream.idmp().filter(|idmp| !idmp.is_default())
}

/// Nodes keyed by their first entry's ID, then the length, the last ID, and
/// no consumer groups. A stream with idempotent-producer state is written
/// as type `TYPE_STREAM_LISTPACKS_4`, which also holds the first ID, the
/// greatest deleted ID and the count of entries ever added: here the
/// oldest entry's ID, `0-0` and the length, as Redis assumes when it loads
/// the older type. Then come every IID the state holds.
fn write_stream(w: &mut Out<impl Write>, stream: &StreamRecord) -> Result<()> {
    let entries: Vec<_> = stream.entries().collect();
    let mut nodes = Vec::new();
    let mut rest = &entries[..];
    while let Some(&(master, _)) = rest.first() {
        let (node, used) = stream_node(rest)?;
        nodes.push((*master, node));
        rest = &rest[used..];
    }
    write_len(w, nodes.len())?;
    for (master, node) in nodes {
        let (ms, seq) = master.parts();
        write_string(w, &[ms.to_be_bytes(), seq.to_be_bytes()].concat())?;
        write_string(w, &node)?;
    }
    write_len(w, entries.len())?;
    write_id(w, stream.last_entry_id())?;
    let idmp = idmp_state(stream);
    if idmp.is_some() {
        write_id(w, stream.first_id().unwrap_or_default())?;
        write_id(w, StreamEntryId::default())?;
        write_len(w, entries.len())?;
    }
    write_len(w, 0)?;
    if let Some(idmp) = idmp {
        write_idmp(w, idmp)?;
    }
    Ok(())
}

fn write_id(w: &mut impl Write, id: StreamEntryId) -> Result<()> {
    let (ms, seq) = id.parts();
    write_u64(w, ms)?;
    write_u64(w, seq)
}

/// As Redis' `rdbSaveStreamIdmpEntries` and the fields around it: the
/// configuration, each producer's IIDs with their entries, oldest first,
/// then the counters. Unlike Redis, which drops the IIDs that have expired
/// by the clock, every IID still held is written: a replica, whose IIDs
/// expire by the leader's entries, still finds one the clock expired, and
/// a replica synced from its snapshot must find it too. Redis drops them
/// as it loads.
fn write_idmp(w: &mut Out<impl Write>, idmp: &Idmp) -> Result<()> {
    write_u64(w, idmp.duration())?;
    write_u64(w, idmp.max_size())?;
    let producers = idmp.producers();
    write_len(w, producers.len())?;
    for (pid, iids) in producers {
        write_string(w, pid)?;
        write_len(w, iids.len())?;
        for (iid, id) in iids {
            write_string(w, iid)?;
            write_id(w, id)?;
        }
    }
    write_u64(w, idmp.added())?;
    write_u64(w, idmp.duplicates())
}

/// The listpack of one node, holding entries from the start of `entries`
/// until it reaches a node limit, and how many entries it took. The layout
/// is the one `read_stream_node` documents. The master entry takes the
/// first entry's ID and field names, and entries with the same names store
/// only their values.
fn stream_node(entries: &[(&StreamEntryId, &StreamFields)]) -> Result<(Vec<u8>, usize)> {
    let (master, master_fields) = entries[0];
    let (master_ms, master_seq) = master.parts();
    let mut items = Listpack::default();
    let mut used = 0;
    for &(id, fields) in entries {
        if used == STREAM_NODE_ENTRIES || items.body.len() >= STREAM_NODE_BYTES {
            break;
        }
        used += 1;
        let (ms, seq) = id.parts();
        let same = fields.len() == master_fields.len()
            && fields
                .iter()
                .zip(master_fields)
                .all(|((a, _), (b, _))| a == b);
        items.int(if same { STREAM_ITEM_SAMEFIELDS } else { 0 });
        // Both deltas are stored as wrapping differences, as Redis does:
        // the time can be more than `i64::MAX` past the master's, and the
        // sequence restarts in a later millisecond.
        items.int(ms.wrapping_sub(master_ms).cast_signed());
        items.int(seq.wrapping_sub(master_seq).cast_signed());
        if same {
            for (_, value) in fields {
                items.string(value);
            }
        } else {
            items.int(i64::try_from(fields.len())?);
            for (field, value) in fields {
                items.string(field);
                items.string(value);
            }
        }
        // The entry's element count, so the listpack can be read backwards.
        let values = fields.len();
        let count = if same { values } else { 2 * values + 1 };
        items.int(i64::try_from(count + 3)?);
    }

    let mut lp = Listpack::default();
    lp.int(i64::try_from(used)?);
    lp.int(0); // Deleted entries.
    lp.int(i64::try_from(master_fields.len())?);
    for (field, _) in master_fields {
        lp.string(field);
    }
    lp.int(0);
    lp.body.extend_from_slice(&items.body);
    lp.count += items.count;
    Ok((lp.finish()?, used))
}

/// A listpack under construction: `<total-bytes u32><count u16> <entry>*
/// 0xff`, where each entry is `<encoding+data><backlen>`.
#[derive(Default)]
struct Listpack {
    body: Vec<u8>,
    count: usize,
}

impl Listpack {
    fn int(&mut self, i: i64) {
        let start = self.body.len();
        match i {
            0..=127 => self.body.push(u8::try_from(i).unwrap_or_default()),
            -4096..=4095 => {
                let raw = u16::try_from(i & 0x1fff).unwrap_or_default();
                self.body.extend_from_slice(&(raw | 0xc000).to_be_bytes());
            }
            _ => {
                let (tag, width) = match i {
                    -0x8000..=0x7fff => (0xf1, 2),
                    -0x80_0000..=0x7f_ffff => (0xf2, 3),
                    -0x8000_0000..=0x7fff_ffff => (0xf3, 4),
                    _ => (0xf4, 8),
                };
                self.body.push(tag);
                self.body.extend_from_slice(&i.to_le_bytes()[..width]);
            }
        }
        self.end_entry(start);
    }

    fn string(&mut self, bytes: &[u8]) {
        let start = self.body.len();
        let len = bytes.len();
        if len < 64 {
            self.body.push(0x80 | u8::try_from(len).unwrap_or_default());
        } else if len < 4096 {
            let header = u16::try_from(len).unwrap_or_default() | 0xe000;
            self.body.extend_from_slice(&header.to_be_bytes());
        } else {
            self.body.push(0xf0);
            self.body
                .extend_from_slice(&u32::try_from(len).unwrap_or(u32::MAX).to_le_bytes());
        }
        self.body.extend_from_slice(bytes);
        self.end_entry(start);
    }

    /// Append the backlen of the entry that began at `start`: its length in
    /// 7-bit groups, most significant first, with the high bit set on every
    /// byte but the first. The width follows Redis' thresholds exactly,
    /// since Redis checks it.
    fn end_entry(&mut self, start: usize) {
        let len = self.body.len() - start;
        let width = match len {
            0..=127 => 1,
            128..16_383 => 2,
            16_383..2_097_151 => 3,
            2_097_151..268_435_455 => 4,
            _ => 5,
        };
        for i in (0..width).rev() {
            let group = u8::try_from((len >> (7 * i)) & 0x7f).unwrap_or_default();
            self.body
                .push(if i == width - 1 { group } else { group | 0x80 });
        }
        self.count += 1;
    }

    /// # Errors
    /// Returns an error if the listpack is too large for its 32-bit size.
    fn finish(self) -> Result<Vec<u8>> {
        let total = 4 + 2 + self.body.len() + 1;
        let size = u32::try_from(total).context("Node too large for a listpack")?;
        // Past `u16::MAX - 1`, the count is 65535: "unknown, walk the list".
        let count = u16::try_from(self.count).unwrap_or(u16::MAX);
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(&size.to_le_bytes());
        out.extend_from_slice(&count.to_le_bytes());
        out.extend_from_slice(&self.body);
        out.push(0xff);
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::{Duration, UNIX_EPOCH};

    use super::super::{load, load_dbs, packed};
    use super::*;
    use crate::data::list::ListRecord;
    use crate::data::Key;

    fn fields(kv: &[(&str, &str)]) -> StreamFields {
        kv.iter()
            .map(|&(k, v)| (k.as_bytes().into(), v.as_bytes().into()))
            .collect()
    }

    fn round_trip(entries: &HashMap<Key, Entry>) -> HashMap<Key, Entry> {
        let mut rdb = Vec::new();
        save(&mut rdb, entries.iter(), None).unwrap();
        load(&rdb[..]).unwrap()
    }

    /// An expiry past the largest signed millisecond, which Redis cannot
    /// hold, is saved as that largest one, so it loads back as live rather
    /// than as a negative, passed time.
    #[test]
    fn an_expiry_past_the_signed_range_saves_as_the_largest() {
        let largest = i64::MAX.unsigned_abs();
        let entries: HashMap<Key, Entry> = [largest - 1, largest, largest + 1, u64::MAX]
            .into_iter()
            .map(|ms| {
                let mut entry = Entry::new(Value::String(b"v"[..].into()), None);
                entry.expiry = std::num::NonZeroU64::new(ms);
                (Key::from(ms.to_string()), entry)
            })
            .collect();
        let loaded = round_trip(&entries);
        for (key, entry) in &entries {
            let saved = entry.expiry.map(|ms| ms.get().min(largest));
            assert_eq!(loaded[key].expiry.map(std::num::NonZeroU64::get), saved);
        }
    }

    /// As Redis 8.12 writes a key: its expiry, then its idle time or its
    /// decayed access count, then the `NO-EVICT` flag, then the key. The
    /// loader passes on what was saved.
    #[test]
    fn eviction_clocks_are_saved_before_the_key_and_loaded() {
        let saved = |usage: Usage, lru: u32| {
            let mut entry = Entry::new(
                Value::String(b"v".to_vec().into()),
                Some(UNIX_EPOCH + Duration::from_millis(1)),
            );
            entry.no_evict = true;
            entry.touch(lru);
            let mut rdb = Vec::new();
            save_dbs(&mut rdb, [(0, [("k", &entry)])], None, usage, true).unwrap();
            let mut hints = Vec::new();
            let stamp = |_: &Entry, idle, freq| hints.push((idle, freq));
            load_dbs(&rdb[..], stamp).unwrap();
            let start = rdb.iter().position(|&b| b == EXPIRETIME_MS).unwrap() + 9;
            (rdb[start..rdb.len() - 9].to_vec(), hints)
        };
        let key = [KEY_NOEVICT, TYPE_STRING, 1, b'k', 1, b'v'];
        let (bytes, hints) = saved(Usage::Idle { lru_clock: 5000 }, 4000);
        // 1000 as a 14-bit length.
        assert_eq!(bytes, [&[IDLE, 0x43, 0xe8][..], &key].concat());
        assert_eq!(hints, [(Some(1000), None)]);
        let freq = Usage::Freq {
            minutes: 100,
            decay_time: 1,
        };
        let (bytes, hints) = saved(freq, (97 << 8) + 10);
        assert_eq!(bytes, [&[FREQ, 7][..], &key].concat());
        assert_eq!(hints, [(None, Some(7))]);
        let (bytes, hints) = saved(Usage::None, 4000);
        assert_eq!(bytes, key);
        assert_eq!(hints, [(None, None)]);
    }

    /// The stream database a snapshot is saved with loads back, beside the
    /// keys; a snapshot saved without one has none.
    #[test]
    fn the_stream_database_round_trips() {
        let entries = HashMap::from([(
            Key::from("k"),
            Entry::new(Value::String(b"v"[..].into()), None),
        )]);
        for stream_db in [None, Some(0), Some(3), Some(1000)] {
            let mut rdb = Vec::new();
            save(&mut rdb, entries.iter(), stream_db).unwrap();
            let (loaded, loaded_db) = load_dbs(&rdb[..], |_, _, _| {}).unwrap();
            assert_eq!(loaded_db, stream_db);
            assert_eq!(loaded[&0].len(), 1);
        }
    }

    /// A `DUMP` payload carries Redis' footer, and strings that read as
    /// integers are written as Redis writes them.
    #[test]
    fn dump_writes_redis_payloads_and_restores_them() {
        use super::super::{check_dump, restore};

        let int = dump(&Value::String(b"-129"[..].into()), true).unwrap();
        assert_eq!(int[..4], [0, ENC_INT16, 0x7f, 0xff]);
        // Not canonical, so kept as text.
        let text = dump(&Value::String(b"012"[..].into()), true).unwrap();
        assert_eq!(text[..5], [0, 3, b'0', b'1', b'2']);
        for payload in [&int, &text] {
            check_dump(payload).unwrap();
        }
        let Value::String(value) = restore(&int).unwrap() else {
            panic!("not a string");
        };
        assert_eq!(&value[..], b"-129");

        let list: ListRecord = ["a", "b"].iter().map(|s| (*s).to_owned()).collect();
        let payload = dump(&Value::List(Arc::new(list)), true).unwrap();
        let Value::List(list) = restore(&payload).unwrap() else {
            panic!("not a list");
        };
        assert!(list.iter().eq([&b"a"[..], b"b"]));

        let mut bad = payload.clone();
        bad[0] ^= 1;
        assert!(check_dump(&bad).is_err());
        assert!(check_dump(&payload[..9]).is_err());
        // A newer RDB version is refused.
        let mut newer = payload.clone();
        let at = newer.len() - 10;
        newer[at] = 0xff;
        assert!(check_dump(&newer).is_err());
    }

    #[test]
    fn a_list_of_many_chunks_round_trips_in_order() {
        let items: Vec<String> = (0..1000).map(|i| i.to_string()).collect();
        let list: ListRecord = items.iter().cloned().collect();
        let entries = HashMap::from([(
            Key::from("l"),
            Entry::new(Value::List(Arc::new(list)), None),
        )]);
        let loaded = round_trip(&entries);
        let Value::List(list) = &loaded[&b"l"[..]].value else {
            panic!("l is not a list")
        };
        assert_eq!(list.len(), items.len());
        assert!(list.iter().eq(items.iter().map(String::as_bytes)));
        assert!(list
            .range(120, 260)
            .iter()
            .map(|element| &element[..])
            .eq(items[120..=260].iter().map(String::as_bytes)));
    }

    /// A list built as Redis builds it from pushes and pops.
    fn pushed(elements: &[String], pops: usize) -> ListRecord {
        let mut list = ListRecord::default();
        for element in elements {
            list.before_push([element.as_bytes()]);
            list.push_back(element.as_bytes().into());
        }
        for _ in 0..pops {
            list.pop_front();
        }
        list
    }

    /// A quicklist keeps its nodes through a snapshot, as Redis saves each
    /// node, packed or plain: two packed nodes that would fit one listpack
    /// together load back as two, so as a quicklist, and a plain node
    /// stays plain. A listpack stays a listpack. As in Redis, a quicklist
    /// of a single small packed node still loads back as a listpack.
    #[test]
    fn a_list_keeps_its_nodes_through_a_snapshot() {
        let text = |n: usize| "x".repeat(n);
        let lists = [
            (
                "two packed nodes",
                pushed(&[text(9000), text(4090), text(4084)], 1),
            ),
            ("a plain node", pushed(&[text(10), text(9000), text(10)], 0)),
            (
                "integers",
                pushed(
                    &[
                        "1",
                        "-5000",
                        "12345678901",
                        "007",
                        "-0",
                        "+1",
                        "9223372036854775808",
                        "-9223372036854775808",
                    ]
                    .map(String::from),
                    0,
                ),
            ),
        ];
        let entries: HashMap<Key, Entry> = lists
            .iter()
            .map(|(name, list)| {
                let entry = Entry::new(Value::List(Arc::new(list.clone())), None);
                (Key::from(*name), entry)
            })
            .collect();
        let loaded = round_trip(&entries);
        for (name, list) in &lists {
            let Value::List(back) = &loaded[name.as_bytes()].value else {
                panic!("{name} is not a list")
            };
            assert_eq!(back.encoding(), list.encoding(), "{name}");
            assert_eq!(back.node_layout(), list.node_layout(), "{name}");
            assert!(back.iter().eq(list.iter()), "{name}");
        }
        assert_eq!(lists[0].1.encoding(), "quicklist");
        assert_eq!(lists[2].1.encoding(), "listpack");
    }

    /// A quicklist left with one packed node that fits a listpack, as after
    /// pushing a large element and a smaller one and popping the large one,
    /// loads back as a listpack, as Redis 8.12 does after DEBUG RELOAD.
    #[test]
    fn a_quicklist_of_one_small_node_loads_as_a_listpack() {
        let text = |n: usize| "x".repeat(n);
        for size in [5000, 8100] {
            let list = pushed(&[text(9000), text(size)], 1);
            assert_eq!(list.encoding(), "quicklist", "{size}");
            let entries = HashMap::from([(
                Key::from("l"),
                Entry::new(Value::List(Arc::new(list.clone())), None),
            )]);
            let Value::List(back) = &round_trip(&entries)[&b"l"[..]].value else {
                panic!("not a list")
            };
            assert_eq!(back.encoding(), "listpack", "{size}");
            assert!(back.iter().eq(list.iter()), "{size}");
        }
    }

    #[test]
    fn a_stream_of_many_chunks_round_trips_in_order() {
        let mut stream = StreamRecord::new();
        for i in 1..=1000 {
            stream
                .xadd(&format!("{i}-{}", i % 5), fields(&[("n", &i.to_string())]))
                .unwrap();
        }
        let entries = HashMap::from([(
            Key::from("x"),
            Entry::new(Value::Stream(Arc::new(stream.clone())), None),
        )]);
        let loaded = round_trip(&entries);
        let Value::Stream(x) = &loaded[&b"x"[..]].value else {
            panic!("x is not a stream")
        };
        assert_eq!(x.len(), 1000);
        assert_eq!(x.last_entry_id(), stream.last_entry_id());
        assert!(x.entries().eq(stream.entries()));
        let range = |s: &StreamRecord| {
            s.xrange(
                StreamEntryId::new(120, 0),
                StreamEntryId::new(260, 0),
                false,
            )
            .iter()
            .map(|(id, f)| (*id, f.clone()))
            .collect::<Vec<_>>()
        };
        assert_eq!(range(x).len(), 141);
        assert_eq!(range(x), range(&stream));
    }

    /// Entries flagged `SAMEFIELDS` share their node's master field names,
    /// as Redis' listpack does, rather than each holding a copy: a node of
    /// short entries under long names would otherwise load into far more
    /// memory than its payload.
    #[test]
    fn samefields_entries_share_the_master_field_names() {
        let name = "f".repeat(64 * 1024);
        let mut stream = StreamRecord::new();
        for i in 1..=50 {
            stream
                .xadd(&format!("{i}-0"), fields(&[(&name, "v")]))
                .unwrap();
        }
        let entries = HashMap::from([(
            Key::from("x"),
            Entry::new(Value::Stream(Arc::new(stream)), None),
        )]);
        let loaded = round_trip(&entries);
        let Value::Stream(x) = &loaded[&b"x"[..]].value else {
            panic!("x is not a stream")
        };
        let names: Vec<*const u8> = x.entries().map(|(_, f)| f[0].0.as_ptr()).collect();
        assert_eq!(names.len(), 50);
        assert!(names.iter().all(|&p| p == names[0]), "names are copied");
        assert!(x.entries().all(|(_, f)| *f[0].0 == *name.as_bytes()));
    }

    #[test]
    fn every_type_loads_back() {
        let expiry = Some(UNIX_EPOCH + Duration::from_millis(1_700_000_000_123));
        let long = "x".repeat(5000);
        let mut set = SortedSetRecord::new();
        set.add(b"a", 1.5);
        set.add(b"inf", f64::INFINITY);
        let mut stream = StreamRecord::new();
        // Enough entries for several nodes; a later millisecond restarts
        // the sequence, and some entries have their own field names.
        for i in 0..250 {
            let ms = 1 + i / 3;
            let id = format!("{ms}-{}", i % 3 + if ms % 2 == 1 { 10 } else { 0 });
            let kv = if i % 7 == 0 {
                fields(&[("other", &long), ("n", "-5000")])
            } else {
                fields(&[("name", "v"), ("n", &i.to_string())])
            };
            stream.xadd(&id, kv).unwrap();
        }
        let entries = HashMap::from([
            (
                Key::from("s"),
                Entry::new(Value::String(Arc::from(&b"v"[..])), expiry),
            ),
            (
                Key::from("big"),
                Entry::new(Value::String(long.as_bytes().into()), None),
            ),
            (
                Key::from("l"),
                Entry::new(
                    Value::List(Arc::new(ListRecord::from(["a".into(), long.clone()]))),
                    None,
                ),
            ),
            (
                Key::from("z"),
                Entry::new(Value::SortedSet(Arc::new(set)), None),
            ),
            (
                Key::from("x"),
                Entry::new(Value::Stream(Arc::new(stream.clone())), None),
            ),
        ]);

        let loaded = round_trip(&entries);
        assert_eq!(loaded.len(), entries.len());
        assert_eq!(loaded[&b"s"[..]].expiry, entries[&b"s"[..]].expiry);
        assert!(loaded[&b"big"[..]].expiry.is_none());
        let Value::String(big) = &loaded[&b"big"[..]].value else {
            panic!("big is not a string")
        };
        assert_eq!(&**big, long.as_bytes());
        let Value::List(list) = &loaded[&b"l"[..]].value else {
            panic!("l is not a list")
        };
        assert!(list.iter().eq([&b"a"[..], long.as_bytes()]));
        let Value::SortedSet(z) = &loaded[&b"z"[..]].value else {
            panic!("z is not a sorted set")
        };
        assert_eq!(z.score(b"a"), Some(1.5));
        assert_eq!(z.score(b"inf"), Some(f64::INFINITY));
        let Value::Stream(x) = &loaded[&b"x"[..]].value else {
            panic!("x is not a stream")
        };
        assert_eq!(x.last_entry_id(), stream.last_entry_id());
        let all = |s: &StreamRecord| {
            s.entries()
                .map(|(id, f)| (*id, f.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(all(x), all(&stream));
    }

    #[test]
    fn a_time_gap_past_i64_loads_back() {
        let mut stream = StreamRecord::new();
        for id in ["1-0", "9223372036854775809-0", "18446744073709551615-7"] {
            stream.xadd(id, fields(&[("f", "v")])).unwrap();
        }
        let entries = HashMap::from([(
            Key::from("x"),
            Entry::new(Value::Stream(Arc::new(stream.clone())), None),
        )]);
        let Value::Stream(x) = &round_trip(&entries)[&b"x"[..]].value else {
            panic!("x is not a stream")
        };
        let ids = |s: &StreamRecord| s.entries().map(|(id, _)| *id).collect::<Vec<_>>();
        assert_eq!(ids(x), ids(&stream));
    }

    #[test]
    fn stream_nodes_stop_at_the_byte_limit() {
        let mut stream = StreamRecord::new();
        let value = "v".repeat(1000);
        for i in 1..=10 {
            stream
                .xadd(&format!("{i}-0"), fields(&[("f", &value)]))
                .unwrap();
        }
        let entries: Vec<_> = stream.entries().collect();
        let (node, used) = stream_node(&entries).unwrap();
        // The node closes with the entry that takes it past the limit.
        assert_eq!(used, 5);
        assert!(node.len() < STREAM_NODE_BYTES + 2 * value.len());
    }

    #[test]
    fn listpack_entries_decode_at_every_width() {
        let ints = [
            0,
            127,
            128,
            -1,
            -4096,
            4095,
            4096,
            -32_768,
            32_767,
            -8_388_608,
            8_388_607,
            i64::from(i32::MIN),
            i64::from(i32::MAX),
            i64::MIN,
            i64::MAX,
        ];
        // String lengths at each header width, and entries whose backlen
        // sits on Redis' width thresholds.
        let lens = [0, 63, 64, 4095, 4096, 16_378, 16_379, 2_097_146];
        let mut lp = Listpack::default();
        for &i in &ints {
            lp.int(i);
        }
        for &len in &lens {
            lp.string(&vec![b'x'; len]);
        }
        let decoded = packed::listpack(&lp.finish().unwrap()).unwrap();
        let (int_part, str_part) = decoded.split_at(ints.len());
        for (element, &i) in int_part.iter().zip(&ints) {
            assert_eq!(*element, packed::Element::Int(i));
        }
        for (element, &len) in str_part.iter().zip(&lens) {
            assert_eq!(*element, packed::Element::Bytes(vec![b'x'; len]));
        }
    }

    #[test]
    fn backlen_uses_redis_widths() {
        // A 16383-byte entry takes three backlen bytes, starting 0x00.
        let mut lp = Listpack::default();
        lp.string(&vec![b'x'; 16_378]);
        let blob = lp.finish().unwrap();
        assert_eq!(blob[blob.len() - 4..], [0x00, 0xff, 0xff, 0xff]);
    }
}
