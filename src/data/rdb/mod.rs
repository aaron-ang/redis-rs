//! Loading RDB snapshots written by Redis.
//!
//! The format is a header, then a sequence of opcodes and keys until an EOF
//! opcode. See `rdb.h` and `rdb.c` in the Redis source for the reference.
//! Every database is kept. Data the store cannot hold, such as hashes or
//! consumer groups, fails the load, rather than being dropped without
//! notice.

mod crc64;
mod encoding;
mod lzf;
mod packed;
mod save;

pub use encoding::lzf_decompress;
pub use lzf::compress as lzf_compress;
#[cfg(test)]
pub(super) use save::save;
pub(super) use save::{dump, save_dbs};

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Read;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, ensure, Context, Result};
use byteorder::{LittleEndian, ReadBytesExt};
use crc::{Digest, Table};

use self::crc64::CRC64;
use self::packed::Element;
use super::idmp::{self, Idmp};
use super::list::ListRecord;
use super::sorted_set::SortedSetRecord;
use super::stream::{StreamEntryId, StreamFields, StreamRecord};
use super::{Entry, Key, Value};
use crate::types::RedisError;

const MAGIC: &[u8] = b"REDIS";

/// The RDB version of Redis 8.12. A `DUMP` payload carries it, and one
/// from a later version is refused, as Redis does.
const RDB_VERSION: u16 = 17;

// Opcodes.
const KEY_NOEVICT: u8 = 241;
const HASH_TEMPLATE: u8 = 242;
const KEY_META: u8 = 243;
const SLOT_INFO: u8 = 244;
const FUNCTION2: u8 = 245;
const FUNCTION_PRE_GA: u8 = 246;
const MODULE_AUX: u8 = 247;
const IDLE: u8 = 248;
const FREQ: u8 = 249;
const AUX: u8 = 250;
const RESIZEDB: u8 = 251;
const EXPIRETIME_MS: u8 = 252;
const EXPIRETIME: u8 = 253;
const SELECTDB: u8 = 254;
const EOF: u8 = 255;

/// Integer and LZF string encodings, by the first byte of a length prefix.
const ENC_INT8: u8 = 0xc0;
const ENC_INT16: u8 = 0xc1;
const ENC_INT32: u8 = 0xc2;
const ENC_LZF: u8 = 0xc3;

// Value types the store can hold.
const TYPE_STRING: u8 = 0;
const TYPE_LIST: u8 = 1;
const TYPE_ZSET: u8 = 3;
const TYPE_ZSET_2: u8 = 5;
const TYPE_LIST_ZIPLIST: u8 = 10;
const TYPE_ZSET_ZIPLIST: u8 = 12;
const TYPE_LIST_QUICKLIST: u8 = 14;
const TYPE_STREAM_LISTPACKS: u8 = 15;
const TYPE_ZSET_LISTPACK: u8 = 17;
const TYPE_LIST_QUICKLIST_2: u8 = 18;
const TYPE_STREAM_LISTPACKS_2: u8 = 19;
const TYPE_STREAM_LISTPACKS_3: u8 = 21;
const TYPE_STREAM_LISTPACKS_4: u8 = 26;
const TYPE_STREAM_LISTPACKS_5: u8 = 27;

/// Quicklist 2 node containers.
const QUICKLIST_NODE_PLAIN: usize = 1;
const QUICKLIST_NODE_PACKED: usize = 2;

/// Stream entry flags.
const STREAM_ITEM_DELETED: i64 = 1 << 0;
const STREAM_ITEM_SAMEFIELDS: i64 = 1 << 1;

/// The aux field that holds the database a replication stream was in when
/// the snapshot was taken, as Redis writes it.
const REPL_STREAM_DB: &[u8] = b"repl-stream-db";

/// The aux field that holds the memory the server that wrote the snapshot
/// used, which Redis reports while it loads.
const USED_MEM: &[u8] = b"used-mem";

/// The keys of each database that holds any, by index.
pub(crate) type Databases = BTreeMap<usize, HashMap<Key, Entry>>;

/// Read an RDB snapshot and return the keys of database 0, unstamped.
#[cfg(test)]
pub(super) fn load<R: Read>(r: R) -> Result<HashMap<Key, Entry>> {
    Ok(load_dbs(r, |_, _, _| {})?.0.remove(&0).unwrap_or_default())
}

/// Read an RDB snapshot and return the keys of every database, and the
/// database its `repl-stream-db` aux field names, if it has one. Each key
/// is passed to `stamp` with the idle time in seconds and the access count
/// saved for it, if any, to set its eviction clock, as Redis' `rdbLoad`
/// calls `objectSetLRUOrLFU`.
pub(super) fn load_dbs<R: Read>(
    r: R,
    mut stamp: impl FnMut(&Entry, Option<i64>, Option<u8>),
) -> Result<(Databases, Option<usize>)> {
    let mut loader = Loader::new(r)?;
    while loader.step(&mut stamp)? != Step::Done {}
    Ok(loader.finish())
}

/// What one [`Loader::step`] read.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// A key, kept or skipped.
    Key,
    /// An opcode that is not a key, such as an aux field.
    Other,
    /// The end of the snapshot, its checksum checked.
    Done,
}

/// An RDB snapshot read a step at a time, as [`load_dbs`] reads it, so
/// its caller may do other work between steps, as Redis' `rdbLoad`
/// processes events while it loads.
pub(crate) struct Loader<R> {
    r: Checksummed<R>,
    version: u16,
    dbs: Databases,
    db: usize,
    stream_db: Option<usize>,
    expiry: Option<SystemTime>,
    no_evict: bool,
    idle: Option<i64>,
    freq: Option<u8>,
    used_mem: Option<u64>,
}

impl<R: Read> Loader<R> {
    /// Read the header of the snapshot `r` holds.
    ///
    /// # Errors
    /// Returns a [`BadHeader`] if it is not RDB, or of a version this
    /// server cannot read, or an error if it cannot be read.
    pub(crate) fn new(r: R) -> Result<Self> {
        let mut r = Checksummed {
            inner: r,
            crc: CRC64.digest(),
            read: 0,
        };
        let mut header = [0; 9];
        r.read_exact(&mut header)?;
        let version = std::str::from_utf8(&header[MAGIC.len()..])
            .ok()
            .filter(|digits| digits.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|digits| digits.parse::<u16>().ok());
        let Some(version) = version.filter(|_| header.starts_with(MAGIC)) else {
            let header = String::from_utf8_lossy(&header);
            bail!(BadHeader(format!("Not an RDB file: {header}")));
        };
        if !(1..=RDB_VERSION).contains(&version) {
            bail!(BadHeader(format!(
                "Can't handle RDB format version {version}"
            )));
        }
        Ok(Self {
            r,
            version,
            dbs: Databases::new(),
            db: 0,
            stream_db: None,
            expiry: None,
            no_evict: false,
            idle: None,
            freq: None,
            used_mem: None,
        })
    }

    /// The bytes read so far, the header's among them.
    pub(crate) fn read_bytes(&self) -> u64 {
        self.r.read
    }

    /// The memory the server that wrote the snapshot used, as its
    /// `used-mem` aux field says, once read.
    pub(crate) fn used_mem(&self) -> Option<u64> {
        self.used_mem
    }

    /// Read the next opcode, and the key it starts, if any, which is
    /// passed to `stamp` as [`load_dbs`] passes it.
    ///
    /// # Errors
    /// Returns an error if the snapshot cannot be read or parsed, holds
    /// data the store cannot hold, or its checksum does not match.
    pub(crate) fn step(
        &mut self,
        mut stamp: impl FnMut(&Entry, Option<i64>, Option<u8>),
    ) -> Result<Step> {
        let r = &mut self.r;
        match r.read_u8()? {
            // As Redis, which has written a checksum since version 5, and
            // writes zero for none.
            EOF => {
                if self.version >= 5 {
                    let expected = r.crc.clone().finalize();
                    let stored = r.inner.read_u64::<LittleEndian>()?;
                    r.read += 8;
                    if stored != 0 && stored != expected {
                        eprintln!(
                            "Wrong RDB checksum expected: ({expected:x}) but got ({stored:x}). \
                            Aborting now."
                        );
                        bail!(Corrupt("RDB CRC error"));
                    }
                }
                return Ok(Step::Done);
            }
            SELECTDB => self.db = encoding::read_len(r)?,
            RESIZEDB => {
                encoding::read_len(r)?;
                encoding::read_len(r)?;
            }
            AUX => {
                let key = encoding::read_bytes(r)?;
                let value = encoding::read_bytes(r)?;
                if key == REPL_STREAM_DB {
                    // Redis writes -1 when no stream database is known.
                    self.stream_db = std::str::from_utf8(&value)
                        .ok()
                        .and_then(|db| db.parse().ok());
                } else if key.eq_ignore_ascii_case(USED_MEM) {
                    self.used_mem = std::str::from_utf8(&value)
                        .ok()
                        .and_then(|n| n.parse().ok());
                }
            }
            SLOT_INFO => {
                for _ in 0..3 {
                    encoding::read_len(r)?;
                }
            }
            // As in Redis, which reads both as signed, a time before 1970
            // has passed, and a millisecond time of -1 is no expiry.
            EXPIRETIME_MS => {
                let ms = r.read_i64::<LittleEndian>()?;
                self.expiry = (ms != -1).then(|| unix_time(Duration::from_millis, ms));
            }
            EXPIRETIME => {
                let secs = r.read_i32::<LittleEndian>()?;
                self.expiry = Some(unix_time(Duration::from_secs, secs.into()));
            }
            // Eviction hints, which apply to the next key. As in Redis,
            // which reads the idle time into a signed number, one past
            // its range counts as none.
            IDLE => self.idle = i64::try_from(encoding::read_u64(r)?).ok(),
            FREQ => self.freq = Some(r.read_u8()?),
            // `BLESS SET key NO-EVICT`, for the next key.
            KEY_NOEVICT => self.no_evict = true,
            FUNCTION2 | FUNCTION_PRE_GA => {
                bail!("RDB holds functions, which redis-rs does not support")
            }
            MODULE_AUX | KEY_META => {
                bail!("RDB holds module data, which redis-rs does not support")
            }
            HASH_TEMPLATE => bail!("RDB holds hashes, which redis-rs does not support"),
            value_type => {
                let key = Key::from(encoding::read_bytes(r)?);
                let value = read_value(r, value_type)
                    .with_context(|| format!("Failed to load RDB key {key:?}"))?;
                let expiry = self.expiry.take();
                let no_evict = std::mem::take(&mut self.no_evict);
                let (idle, freq) = (self.idle.take(), self.freq.take());
                // Redis never keeps an empty list or sorted set, and skips one on load.
                let empty = match &value {
                    Value::List(list) => list.is_empty(),
                    Value::SortedSet(set) => set.len() == 0,
                    _ => false,
                };
                if !empty {
                    let mut entry = Entry::new(value, expiry);
                    entry.no_evict = no_evict;
                    stamp(&entry, idle, freq);
                    self.dbs.entry(self.db).or_default().insert(key, entry);
                }
                return Ok(Step::Key);
            }
        }
        Ok(Step::Other)
    }

    /// The keys of every database, and the database the `repl-stream-db`
    /// aux field names, if any, as [`load_dbs`] returns them.
    pub(crate) fn finish(self) -> (Databases, Option<usize>) {
        (self.dbs, self.stream_db)
    }
}

/// A snapshot that is not RDB, or of a version this server cannot read,
/// which Redis' `rdbLoad` refuses before it reads any of it.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct BadHeader(String);

/// A snapshot that is corrupt, rather than cut short, as Redis'
/// `rdbReportCorruptRDB` reports it: a replica that loads it as it
/// arrives exits, as Redis does, rather than syncing again. Only a
/// checksum that does not match is marked so; other malformed data counts
/// as cut short.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct Corrupt(&'static str);

/// Reads from `inner`, keeping the checksum of all it has read, as Redis'
/// `rdbLoadProgressCallback` does.
struct Checksummed<R> {
    inner: R,
    crc: Digest<'static, u64, Table<16>>,
    /// The bytes read through it.
    read: u64,
}

impl<R: Read> Read for Checksummed<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.crc.update(&buf[..n]);
        self.read += n as u64;
        Ok(n)
    }
}

/// The time `n` units after 1970, where `unit` makes a `Duration` of them.
/// A negative `n` gives 1970 itself, which an `Entry` holds as a time that
/// has passed.
fn unix_time(unit: fn(u64) -> Duration, n: i64) -> SystemTime {
    u64::try_from(n).map_or(UNIX_EPOCH, |n| UNIX_EPOCH + unit(n))
}

/// Check a `DUMP` payload's footer, as Redis' `verifyDumpPayload`: the RDB
/// version must not be newer than Redis 8.12's, and the CRC-64, unless it
/// is zero, must match.
///
/// # Errors
/// Returns `DumpPayload` if the footer is missing or wrong.
pub(super) fn check_dump(payload: &[u8]) -> Result<()> {
    let Some(body_len) = payload.len().checked_sub(10) else {
        bail!(RedisError::DumpPayload);
    };
    let footer = &payload[body_len..];
    let version = u16::from_le_bytes([footer[0], footer[1]]);
    let crc = u64::from_le_bytes(footer[2..].try_into()?);
    if version > RDB_VERSION || (crc != 0 && crc != CRC64.checksum(&payload[..body_len + 2])) {
        bail!(RedisError::DumpPayload);
    }
    Ok(())
}

/// The value in a `DUMP` payload whose footer [`check_dump`] accepted: its
/// type, then the value as a snapshot holds it.
///
/// # Errors
/// Returns `BadDataFormat` if the value cannot be read, or is of a type the
/// store cannot hold, or is an empty list or sorted set, which Redis never
/// keeps.
pub(super) fn restore(payload: &[u8]) -> Result<Value> {
    let mut r = &payload[..payload.len().saturating_sub(10)];
    let value = r
        .read_u8()
        .map_err(anyhow::Error::from)
        .and_then(|value_type| read_value(&mut r, value_type))
        .map_err(|_| RedisError::BadDataFormat)?;
    let empty = match &value {
        Value::List(list) => list.is_empty(),
        Value::SortedSet(set) => set.len() == 0,
        _ => false,
    };
    ensure!(!empty, RedisError::BadDataFormat);
    Ok(value)
}

fn read_value<R: Read>(r: &mut R, value_type: u8) -> Result<Value> {
    Ok(match value_type {
        TYPE_STRING => Value::String(encoding::read_string(r)?),
        TYPE_LIST => Value::List(Arc::new(
            (0..encoding::read_len(r)?)
                .map(|_| Ok(Arc::<[u8]>::from(encoding::read_bytes(r)?)))
                .collect::<Result<_>>()?,
        )),
        TYPE_LIST_ZIPLIST => Value::List(Arc::new(bytes_all(packed::ziplist(
            &encoding::read_bytes(r)?,
        )?))),
        TYPE_LIST_QUICKLIST => {
            let mut list = ListRecord::default();
            for _ in 0..encoding::read_len(r)? {
                list.push_loaded_node(
                    bytes_all(packed::ziplist(&encoding::read_bytes(r)?)?),
                    false,
                );
            }
            list.finish_load();
            Value::List(Arc::new(list))
        }
        TYPE_LIST_QUICKLIST_2 => {
            let mut list = ListRecord::default();
            for _ in 0..encoding::read_len(r)? {
                match encoding::read_len(r)? {
                    QUICKLIST_NODE_PLAIN => {
                        list.push_loaded_node(vec![encoding::read_bytes(r)?.into()], true);
                    }
                    QUICKLIST_NODE_PACKED => {
                        list.push_loaded_node(
                            bytes_all(packed::listpack(&encoding::read_bytes(r)?)?),
                            false,
                        );
                    }
                    other => bail!("Invalid quicklist node container: {other}"),
                }
            }
            list.finish_load();
            Value::List(Arc::new(list))
        }
        TYPE_ZSET | TYPE_ZSET_2 => {
            // As Redis, which decides on a listpack only once every member
            // is in, so a long member late in the file still keeps -0.
            let mut set = SortedSetRecord::loading();
            for _ in 0..encoding::read_len(r)? {
                let member = encoding::read_bytes(r)?;
                let score = if value_type == TYPE_ZSET {
                    encoding::read_text_double(r)?
                } else {
                    r.read_f64::<LittleEndian>()?
                };
                // As Redis, which `RESTORE` now feeds client input.
                ensure!(!score.is_nan(), "Zset with NAN score detected");
                ensure!(set.add(&member, score), "Duplicate zset fields detected");
            }
            set.finish_load();
            Value::SortedSet(Arc::new(set))
        }
        TYPE_ZSET_ZIPLIST => Value::SortedSet(Arc::new(sorted_set(packed::ziplist(
            &encoding::read_bytes(r)?,
        )?)?)),
        TYPE_ZSET_LISTPACK => Value::SortedSet(Arc::new(sorted_set(packed::listpack(
            &encoding::read_bytes(r)?,
        )?)?)),
        TYPE_STREAM_LISTPACKS
        | TYPE_STREAM_LISTPACKS_2
        | TYPE_STREAM_LISTPACKS_3
        | TYPE_STREAM_LISTPACKS_4
        | TYPE_STREAM_LISTPACKS_5 => Value::Stream(Arc::new(read_stream(r, value_type)?)),
        // TODO(#10): sets and hashes fail the load, as do stream consumer groups (see
        // `read_stream`) and functions (the `FUNCTION2` opcode). Redis 8.12 loads them; each needs
        // its data type or feature first.
        2 | 11 | 20 | 34 | 35 => bail!("sets are not supported"),
        4 | 9 | 13 | 16 | 22..=25 | 29..=32 => bail!("hashes are not supported"),
        other => bail!("RDB value type {other} is not supported"),
    })
}

/// The elements of a packed list, which may be any bytes, as in Redis.
fn bytes_all<C: FromIterator<Arc<[u8]>>>(elements: Vec<Element>) -> C {
    elements
        .into_iter()
        .map(|element| element.into_bytes().into())
        .collect()
}

/// A packed sorted set: member and score, alternating.
fn sorted_set(elements: Vec<Element>) -> Result<SortedSetRecord> {
    ensure!(
        elements.len().is_multiple_of(2),
        "Sorted set has a member without a score"
    );
    let mut set = SortedSetRecord::loading();
    let mut elements = elements.into_iter();
    while let (Some(member), Some(score)) = (elements.next(), elements.next()) {
        let score = score.to_f64()?;
        ensure!(!score.is_nan(), "Zset with NAN score detected");
        ensure!(
            set.add(&member.into_bytes(), score),
            "Duplicate zset fields detected"
        );
    }
    set.finish_packed_load();
    Ok(set)
}

fn read_stream<R: Read>(r: &mut R, value_type: u8) -> Result<StreamRecord> {
    // Sorted here, since `from_entries` takes entries in ID order and a
    // file need not hold its nodes in order.
    let mut entries = BTreeMap::new();
    for _ in 0..encoding::read_len(r)? {
        let master = encoding::read_bytes(r)?;
        ensure!(master.len() == 16, "Stream node key is not a stream ID");
        let master = StreamEntryId::new(
            u64::from_be_bytes(master[..8].try_into()?),
            u64::from_be_bytes(master[8..].try_into()?),
        );
        read_stream_node(
            master,
            packed::listpack(&encoding::read_bytes(r)?)?,
            &mut entries,
        )?;
    }

    let _length = encoding::read_u64(r)?;
    let last_id = read_stream_id(r)?;
    if value_type >= TYPE_STREAM_LISTPACKS_2 {
        let _first_id = read_stream_id(r)?;
        let _max_deleted_id = read_stream_id(r)?;
        let _entries_added = encoding::read_u64(r)?;
    }
    ensure!(
        encoding::read_len(r)? == 0,
        "stream consumer groups are not supported"
    );
    let mut stream = StreamRecord::from_entries(entries, last_id)?;
    if value_type >= TYPE_STREAM_LISTPACKS_4 {
        let idmp = read_idmp(r)?;
        // Redis writes this section for every stream, used or not.
        if !idmp.is_default() {
            stream.set_idmp(idmp);
        }
    }
    Ok(stream)
}

fn read_stream_id<R: Read>(r: &mut R) -> Result<StreamEntryId> {
    let ms = encoding::read_u64(r)?;
    let seq = encoding::read_u64(r)?;
    Ok(StreamEntryId::new(ms, seq))
}

/// One stream listpack. It starts with a master entry,
/// `<count><deleted><num-fields><field>*<0>`, followed by `count + deleted`
/// entries of `<flags><ms-delta><seq-delta>[<num-fields>]<field/value>*<lp-count>`.
/// Entries flagged `SAMEFIELDS` omit the field names and their count.
fn read_stream_node(
    master: StreamEntryId,
    elements: Vec<Element>,
    out: &mut BTreeMap<StreamEntryId, StreamFields>,
) -> Result<()> {
    let mut elements = elements.into_iter();
    let mut next = || elements.next().context("Truncated stream listpack");

    let live = next()?.to_int()?;
    let deleted = next()?.to_int()?;
    // Kept once and shared by every `SAMEFIELDS` entry, as Redis keeps
    // them once in the listpack: copying them per entry would let a small
    // node of long names and short entries load into a large allocation.
    let master_fields = (0..next()?.to_int()?)
        .map(|_| Ok(Arc::<[u8]>::from(next()?.into_bytes())))
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        next()?.to_int()? == 0,
        "Stream master entry is not terminated"
    );

    ensure!(live >= 0 && deleted >= 0, "Negative stream node counters");
    let total = live
        .checked_add(deleted)
        .context("Stream node counters overflow")?;
    for _ in 0..total {
        let flags = next()?.to_int()?;
        // Redis stores both deltas as wrapping differences: the time can be
        // more than `i64::MAX` past the master's, and the sequence restarts
        // in a later millisecond.
        let ms_delta = next()?.to_int()?.cast_unsigned();
        let seq_delta = next()?.to_int()?.cast_unsigned();
        let fields = if flags & STREAM_ITEM_SAMEFIELDS == 0 {
            let mut fields = Vec::new();
            for _ in 0..next()?.to_int()? {
                fields.push((next()?.into_bytes().into(), next()?.into_bytes().into()));
            }
            fields
        } else {
            let mut fields = Vec::with_capacity(master_fields.len());
            for field in &master_fields {
                fields.push((Arc::clone(field), next()?.into_bytes().into()));
            }
            fields
        };
        let _lp_count = next()?;
        if flags & STREAM_ITEM_DELETED == 0 {
            let id = master
                .offset(ms_delta, seq_delta)
                .context("Stream entry ID is before its node's")?;
            ensure!(
                out.insert(id, fields).is_none(),
                "Duplicate stream entry ID"
            );
        }
    }
    ensure!(next().is_err(), "Trailing elements in stream listpack");
    Ok(())
}

/// A stream's idempotent producers (IDMP), as Redis' `rdbLoadStreamIdmpEntries`
/// reads them: the configuration, each producer's IIDs with their entries,
/// then the counters.
///
/// Unlike Redis, IIDs that have expired by the clock are kept: they expire
/// by the rule of the writes that follow, the clock for a client's and the
/// entries' time for the leader's or the AOF's. A replica loading its
/// leader's snapshot, or the base of an AOF, must keep every IID the
/// leader still had then, however long the transfer took, or it would
/// append an entry for a duplicate the leader then sends.
fn read_idmp<R: Read>(r: &mut R) -> Result<Idmp> {
    let duration = encoding::read_u64(r)?;
    let max_size = encoding::read_u64(r)?;
    ensure!(
        idmp::DURATION_RANGE.contains(&duration),
        "Stream IDMP duration {duration} out of range"
    );
    ensure!(
        idmp::MAX_SIZE_RANGE.contains(&max_size),
        "Stream IDMP maxsize {max_size} out of range"
    );
    let mut producers = Vec::new();
    let mut seen = HashSet::new();
    for _ in 0..encoding::read_len(r)? {
        let pid = encoding::read_bytes(r)?;
        // As Redis, which fails to insert the producer a second time.
        ensure!(seen.insert(pid.clone()), "Stream IDMP producer repeated");
        let mut iids = Vec::new();
        for _ in 0..encoding::read_len(r)? {
            iids.push((encoding::read_bytes(r)?, read_stream_id(r)?));
        }
        producers.push((pid, iids));
    }
    let added = encoding::read_u64(r)?;
    let duplicates = encoding::read_u64(r)?;
    let mut idmp = Idmp::with_config(duration, max_size, added, duplicates);
    for (pid, iids) in producers {
        for (iid, id) in iids {
            idmp.load(&pid, &iid, id);
        }
    }
    Ok(idmp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_stream_nodes_are_refused() {
        let master = StreamEntryId::new(1, 0);
        for (live, deleted) in [(i64::MAX, 1), (-1, 0), (0, -1)] {
            let elements = [live, deleted, 0, 0]
                .into_iter()
                .map(Element::Int)
                .collect();
            let mut out = BTreeMap::new();
            assert!(read_stream_node(master, elements, &mut out).is_err());
        }
        // Two live entries with the same ID: flags, deltas, no fields, lp-count.
        let elements = [2, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0, 4]
            .into_iter()
            .map(Element::Int)
            .collect();
        let mut out = BTreeMap::new();
        let e = read_stream_node(master, elements, &mut out).unwrap_err();
        assert_eq!(e.to_string(), "Duplicate stream entry ID");
        // A node with no entries is valid.
        let elements = [0, 0, 0, 0].into_iter().map(Element::Int).collect();
        let mut out = BTreeMap::new();
        read_stream_node(master, elements, &mut out).unwrap();
        assert!(out.is_empty());
    }

    /// As Redis' `rdbLoadRio`: from version 5 the checksum is verified,
    /// unless it is zero, as Redis writes it with `rdbchecksum no`.
    #[test]
    fn the_checksum_is_verified_from_version_5() {
        let rdb = |version: &[u8], crc: u64| {
            let body = [&b"REDIS"[..], version, &[EOF]].concat();
            let crc = if crc == 1 { CRC64.checksum(&body) } else { crc };
            [body, crc.to_le_bytes().to_vec()].concat()
        };
        assert!(load(&rdb(b"0011", 1)[..]).is_ok());
        assert!(load(&rdb(b"0011", 0)[..]).is_ok());
        let e = load(&rdb(b"0011", 2)[..]).err().unwrap();
        assert_eq!(
            e.downcast_ref::<Corrupt>().unwrap().to_string(),
            "RDB CRC error"
        );
        assert!(load(&rdb(b"0004", 2)[..]).is_ok());
        // Cut short, rather than corrupt.
        let e = load(&rdb(b"0011", 1)[..14]).err().unwrap();
        assert!(e.downcast_ref::<Corrupt>().is_none());
    }

    /// As Redis' `rdbLoadRio`, which reads no further.
    #[test]
    fn unknown_versions_are_refused() {
        for (rdb, message) in [
            (&b"REDIS0000\xff"[..], "Can't handle RDB format version 0"),
            (b"REDIS0018\xff", "Can't handle RDB format version 18"),
            (b"NOTREDIS0\xff", "Not an RDB file: NOTREDIS0"),
        ] {
            let e = load(rdb).err().unwrap();
            assert_eq!(e.downcast_ref::<BadHeader>().unwrap().to_string(), message);
        }
    }

    #[test]
    fn missing_database_section_is_empty() {
        // What Redis writes after saving an empty dataset: header, EOF, checksum.
        let rdb = [&b"REDIS0011"[..], &[EOF], &[0; 8]].concat();
        assert!(load(&rdb[..]).unwrap().is_empty());
    }

    #[test]
    fn empty_lists_and_sorted_sets_are_skipped() {
        let rdb = [
            &b"REDIS0011"[..],
            &[SELECTDB, 0],
            &[TYPE_LIST, 1, b'l', 0],
            &[TYPE_ZSET_2, 1, b'z', 0],
            &[TYPE_STRING, 1, b's', 1, b'v'],
            &[EOF],
            &[0; 8],
        ]
        .concat();
        let entries = load(&rdb[..]).unwrap();
        assert_eq!(entries.keys().collect::<Vec<_>>(), ["s"]);
    }

    /// As Redis' `rdbLoadMillisecondTime` and `rdbLoadTime`, expiry times
    /// are signed. A negative one has passed, so the key counts as expired,
    /// except a millisecond time of -1, which Redis holds as no expiry.
    #[test]
    fn expiry_times_are_signed() {
        let key = |name: u8| [TYPE_STRING, 1, name, 1, b'v'];
        let rdb = [
            &b"REDIS0011"[..],
            &[SELECTDB, 0],
            &[EXPIRETIME_MS],
            &(1u64 << 63).to_le_bytes(),
            &key(b'a'),
            &[EXPIRETIME_MS],
            &u64::MAX.to_le_bytes(),
            &key(b'b'),
            &[EXPIRETIME],
            &u32::MAX.to_le_bytes(),
            &key(b'c'),
            &[EXPIRETIME_MS],
            &i64::MAX.to_le_bytes(),
            &key(b'd'),
            &[EOF],
            &[0; 8],
        ]
        .concat();
        let entries = load(&rdb[..]).unwrap();
        let expiry = |key: &[u8]| entries[key].expiry.map(std::num::NonZeroU64::get);
        assert_eq!(expiry(b"a"), Some(1));
        assert_eq!(expiry(b"b"), None);
        assert_eq!(expiry(b"c"), Some(1));
        assert_eq!(expiry(b"d"), Some(i64::MAX.unsigned_abs()));
        // `a` and `c` count as expired, so reads skip them.
        let store = crate::Store::default();
        store.load_rdb(&rdb).unwrap();
        let mut keys = store.keys(b"*");
        keys.sort();
        assert_eq!(keys, ["b", "d"]);
    }

    /// Written by redis-server 8.12; see `tests/fixtures/make-all-types-rdb.sh`.
    const ALL_TYPES: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/redis-8.12-all-types.rdb"
    ));

    fn list(entries: &HashMap<Key, Entry>, key: &[u8]) -> Vec<String> {
        let Value::List(list) = &entries[key].value else {
            panic!("{} is not a list", key.escape_ascii());
        };
        list.iter()
            .map(|element| String::from_utf8(element.to_vec()).unwrap())
            .collect()
    }

    fn sorted_set<'a>(entries: &'a HashMap<Key, Entry>, key: &[u8]) -> &'a SortedSetRecord {
        let Value::SortedSet(set) = &entries[key].value else {
            panic!("{} is not a sorted set", key.escape_ascii());
        };
        set
    }

    fn stream<'a>(entries: &'a HashMap<Key, Entry>, key: &[u8]) -> &'a StreamRecord {
        let Value::Stream(stream) = &entries[key].value else {
            panic!("{} is not a stream", key.escape_ascii());
        };
        stream
    }

    #[test]
    fn loads_every_supported_type_from_redis() {
        let entries = load(ALL_TYPES).unwrap();
        // Database 1's key is not loaded.
        let mut keys: Vec<_> = entries.keys().map(Key::as_bytes).collect();
        keys.sort_unstable();
        let expected = [
            "big", "bin", "int", "long", "plain", "s1", "s2", "s3", "small", "str", "ttlkey",
            "zbig", "zsmall",
        ]
        .map(str::as_bytes);
        assert_eq!(keys, expected);

        let string = |key: &[u8]| match &entries[key].value {
            Value::String(s) => s.clone(),
            _ => panic!("{} is not a string", key.escape_ascii()),
        };
        assert_eq!(&*string(b"str"), b"hello");
        assert_eq!(&*string(b"int"), b"-42");
        assert_eq!(&*string(b"big"), "abc".repeat(300).as_bytes()); // LZF
        assert_eq!(&*string(b"bin"), "café".as_bytes());
        assert!(entries[&b"ttlkey"[..]].expiry.is_some());
        assert!(entries[&b"str"[..]].expiry.is_none());

        assert_eq!(list(&entries, b"small"), ["a", "1", "-5", "b"]);
        let long = list(&entries, b"long"); // Many nodes, some LZF-compressed.
        assert_eq!(long.len(), 40);
        assert_eq!(long[39], format!("item-40-{}", "x".repeat(40)));
        let plain = list(&entries, b"plain"); // A plain (unpacked) node.
        assert_eq!(plain, ["short", &"p".repeat(500), "tail"]);

        let zsmall = sorted_set(&entries, b"zsmall"); // Listpack.
        assert_eq!(zsmall.range(0, -1), ["c", "a", "b"]);
        assert_eq!(zsmall.score(b"a"), Some(1.5));
        let zbig = sorted_set(&entries, b"zbig"); // Skiplist, binary scores.
        assert_eq!(zbig.len(), 203);
        assert_eq!(zbig.score(b"top"), Some(f64::INFINITY));
        assert_eq!(zbig.score(b"bottom"), Some(f64::NEG_INFINITY));
        assert_eq!(zbig.score(b"frac"), Some(0.125));

        // Several nodes, a deleted entry, and entries with their own fields.
        let s2 = stream(&entries, b"s2");
        let all = s2.xrange(StreamEntryId::default(), StreamEntryId::MAX, false);
        let ids: Vec<_> = all.iter().map(|(id, _)| id.to_string()).collect();
        assert_eq!(ids.len(), 10);
        assert!(!ids.contains(&"1700000000003-0".to_string()));
        let owned = |kv: &[(&str, &str)]| -> StreamFields {
            kv.iter()
                .map(|&(k, v)| (k.as_bytes().into(), v.as_bytes().into()))
                .collect()
        };
        let (_, last) = all.iter().last().unwrap();
        assert_eq!(*last, owned(&[("other", "field")]));
        // Fields come back in the order XADD gave them.
        let (_, first) = all.iter().next().unwrap();
        assert_eq!(*first, owned(&[("name", "n1"), ("count", "1")]));

        // Every entry deleted: the last ID still holds, so new IDs grow.
        let s3 = stream(&entries, b"s3");
        assert!(s3
            .xrange(StreamEntryId::default(), StreamEntryId::MAX, false)
            .is_empty());
        assert_eq!(s3.last_entry_id(), StreamEntryId::new(5, 1));
    }

    /// Written by redis-server 8.12; see `tests/fixtures/make-idmp-rdb.sh`.
    const IDMP: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/redis-8.12-idmp.rdb"
    ));

    /// What the IDMP fixture holds, however it was loaded.
    fn check_idmp_fixture(entries: &HashMap<Key, Entry>) {
        let s = stream(entries, b"s");
        assert_eq!(s.len(), 6);
        let idmp = s.idmp().expect("s has IDMP state");
        assert_eq!((idmp.duration(), idmp.max_size()), (1, 50));
        assert_eq!((idmp.added(), idmp.duplicates()), (4, 1));
        let future = |seq| StreamEntryId::new(4_000_000_000_000, seq);
        // The IID stamped with the clock when the file was written is
        // kept, to expire on the next write.
        let old = idmp.find(b"old", b"i0").expect("old/i0 is kept");
        assert!(old.parts().0 < 4_000_000_000_000);
        assert!(idmp.expires_by(idmp::now_ms()));
        assert_eq!(idmp.find(b"p1", b"i1"), Some(future(1)));
        assert_eq!(idmp.find(b"p1", b"i2"), Some(future(2)));
        // `IDMPAUTO`'s IID matches Redis', in any order of the pairs.
        let iid = idmp::auto_iid([(&b"b"[..], &b"2"[..]), (b"a", b"1")]);
        assert_eq!(idmp.find(b"p2", &iid), Some(future(3)));
        assert_eq!(idmp.producers().len(), 3);

        let t = stream(entries, b"t");
        let idmp = t.idmp().expect("t has IDMP config");
        assert_eq!((idmp.duration(), idmp.max_size()), (100, 7));
        assert_eq!(idmp.producers().len(), 0);
    }

    #[test]
    fn loads_idempotent_producers_from_redis() {
        let entries = load(IDMP).unwrap();
        check_idmp_fixture(&entries);
        // A stream that never used IDMP holds no state.
        let all = load(ALL_TYPES).unwrap();
        assert!(stream(&all, b"s1").idmp().is_none());
    }

    #[test]
    fn a_repeated_idmp_producer_is_corrupt() {
        // Duration and maxsize 1, then two producers "p", each with IID
        // "i" at 1-0, then both counters 0.
        let producer = [1, b'p', 1, 1, b'i', 1, 0];
        let section = [&[1, 1, 2][..], &producer, &producer, &[0, 0]].concat();
        assert!(read_idmp(&mut &section[..]).is_err());
        let section = [&[1, 1, 1][..], &producer, &[0, 0]].concat();
        let idmp = read_idmp(&mut &section[..]).unwrap();
        assert_eq!(idmp.find(b"p", b"i"), Some(StreamEntryId::new(1, 0)));
    }

    #[test]
    fn idempotent_producers_round_trip() {
        let entries = load(IDMP).unwrap();
        let mut rdb = Vec::new();
        save(&mut rdb, entries.iter(), None).unwrap();
        check_idmp_fixture(&load(&rdb[..]).unwrap());
    }

    #[test]
    fn rejects_other_files() {
        assert!(load(&b"NOTREDIS0\xff"[..]).is_err());
    }
}
