use std::{
    collections::HashMap,
    fmt,
    io::Read,
    str::FromStr,
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

use anyhow::Result;
use byteorder::{BigEndian, LittleEndian, ReadBytesExt};
use strum::{Display, EnumString};
use thiserror::Error;

use crate::data::{RecordType, RedisData, Store};

// ============================================================================
// CONSTANTS
// ============================================================================

const MAGIC: &str = "REDIS";

// ============================================================================
// CORE PROTOCOL TYPES
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Display, EnumString)]
#[strum(ascii_case_insensitive, serialize_all = "UPPERCASE")]
pub enum Command {
    Acl,
    Auth,
    BLPop,
    #[strum(serialize = "COMMAND")]
    Cmd,
    Config,
    DbSize,
    Discard,
    Echo,
    Exec,
    FlushAll,
    GeoAdd,
    GeoDist,
    GeoPos,
    GeoSearch,
    Get,
    Incr,
    Info,
    Keys,
    LLen,
    LPop,
    LPush,
    LRange,
    Multi,
    Ping,
    Publish,
    PSync,
    ReplConf,
    RPush,
    Set,
    Subscribe,
    Type,
    Unsubscribe,
    Unwatch,
    Wait,
    Watch,
    XAdd,
    XRange,
    XRead,
    ZAdd,
    ZCard,
    ZRange,
    ZRank,
    ZRem,
    ZScore,
}

impl Command {
    #[must_use]
    pub fn is_write(self) -> bool {
        matches!(
            self,
            Command::BLPop
                | Command::GeoAdd
                | Command::Incr
                | Command::LPop
                | Command::LPush
                | Command::RPush
                | Command::Set
                | Command::XAdd
                | Command::ZAdd
                | Command::ZRem
        )
    }
}

#[derive(Debug)]
pub struct QuotedArgs(pub Vec<String>);

impl fmt::Display for QuotedArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let formatted: String = self
            .0
            .iter()
            .map(|s| format!("'{s}'"))
            .collect::<Vec<_>>()
            .join(" ");
        write!(f, "{formatted}")
    }
}

#[derive(Error, Debug)]
pub enum RedisError {
    #[error("ERR unknown command '{0}', with args beginning with: {1}")]
    UnknownCommand(String, QuotedArgs),
    #[error("ERR syntax error")]
    SyntaxError,
    #[error("ERR wrong number of arguments for command")]
    InvalidArgument,
    #[error("ERR value is not an integer or out of range")]
    InvalidInteger,
    #[error("WRONGTYPE Operation against a key holding the wrong kind of value")]
    WrongType,
    #[error("ERR no such key")]
    KeyNotFound,
    #[error("ERR invalid entry ID format")]
    InvalidEntryId,
    #[error("ERR The ID specified in XADD must be greater than 0-0")]
    XAddIdTooSmall,
    #[error("ERR The ID specified in XADD is equal or smaller than the target stream top item")]
    XAddIdInvalidSequence,
    #[error("ERR {0} without MULTI")]
    CommandWithoutMulti(Command),
    #[error(
        "ERR Can't execute '{0}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
    )]
    CommandWithoutSubscribe(Command),
    #[error("ERR invalid longitude,latitude pair {0},{1}")]
    InvalidCoordinates(f64, f64),
    #[error("ERR WATCH inside MULTI is not allowed")]
    WatchInsideMulti,
}

// ============================================================================
// CORE DATA TYPES
// ============================================================================

#[derive(Clone, PartialEq, Eq, Hash)]
pub enum StringRecord {
    /// Binary-safe value. Shared so replies can send it without copying.
    String(Arc<[u8]>),
    Integer(i64),
}

impl StringRecord {
    pub fn incr(&mut self) -> Result<i64> {
        match self {
            StringRecord::String(s) => {
                let val = std::str::from_utf8(s)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or(RedisError::InvalidInteger)?
                    .checked_add(1)
                    .ok_or(RedisError::InvalidInteger)?;
                *s = Arc::from(itoa::Buffer::new().format(val).as_bytes());
                Ok(val)
            }
            StringRecord::Integer(i) => {
                *i = i.checked_add(1).ok_or(RedisError::InvalidInteger)?;
                Ok(*i)
            }
        }
    }
}

impl fmt::Display for StringRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StringRecord::String(s) => f.write_str(&String::from_utf8_lossy(s)),
            StringRecord::Integer(i) => write!(f, "{i}"),
        }
    }
}

impl From<&[u8]> for StringRecord {
    fn from(value: &[u8]) -> Self {
        StringRecord::String(Arc::from(value))
    }
}

impl From<&str> for StringRecord {
    fn from(value: &str) -> Self {
        value.as_bytes().into()
    }
}

#[derive(PartialEq)]
pub enum XReadBlockType {
    NoWait,
    Wait(Duration),
    WaitIndefinitely,
}

impl FromStr for XReadBlockType {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "0" => Ok(XReadBlockType::WaitIndefinitely),
            s => {
                let ms = s.parse::<u64>()?;
                Ok(XReadBlockType::Wait(Duration::from_millis(ms)))
            }
        }
    }
}

// ============================================================================
// FILE FORMAT TYPES (RDB PARSING)
// ============================================================================

pub struct Instance {
    _version: [u8; 4],
    _metadata: HashMap<StringRecord, StringRecord>,
    databases: HashMap<usize, Arc<Store>>,
    _checksum: [u8; 8],
}

struct InstanceBuilder {
    version: [u8; 4],
    metadata: HashMap<StringRecord, StringRecord>,
    databases: HashMap<usize, Arc<Store>>,
    checksum: [u8; 8],
}

impl InstanceBuilder {
    fn new(version: [u8; 4]) -> Self {
        Self {
            version,
            metadata: HashMap::new(),
            databases: HashMap::new(),
            checksum: [0; 8],
        }
    }

    fn build(self) -> Instance {
        Instance {
            _version: self.version,
            _metadata: self.metadata,
            databases: self.databases,
            _checksum: self.checksum,
        }
    }
}

impl Instance {
    pub fn new<T: Read>(mut buf: T) -> Result<Self> {
        Self::validate_magic(&mut buf)?;
        let version = Self::read_version(&mut buf)?;
        let mut builder = InstanceBuilder::new(version);
        Self::read_sections(&mut buf, &mut builder)?;
        Ok(builder.build())
    }

    fn validate_magic<T: Read>(buf: &mut T) -> Result<()> {
        let mut magic = [0u8; MAGIC.len()];
        buf.read_exact(&mut magic)?;
        anyhow::ensure!(
            magic == MAGIC.as_bytes(),
            "Invalid magic string: {}",
            String::from_utf8_lossy(&magic)
        );
        Ok(())
    }

    fn read_version<T: Read>(buf: &mut T) -> Result<[u8; 4]> {
        let mut version = [0u8; 4];
        buf.read_exact(&mut version)?;
        Ok(version)
    }

    fn read_sections<T: Read>(buf: &mut T, builder: &mut InstanceBuilder) -> Result<()> {
        loop {
            match buf.read_u8()?.into() {
                SectionId::Metadata => {
                    let name = read_string(buf)?;
                    let value = read_string(buf)?;
                    builder.metadata.insert(name, value);
                }
                SectionId::Database => {
                    let (index, store) = Self::read_database(buf)?;
                    builder.databases.insert(index, store.to_shared());
                }
                SectionId::EndOfFile => {
                    buf.read_exact(&mut builder.checksum)?;
                    return Ok(());
                }
            }
        }
    }

    fn read_database<T: Read>(buf: &mut T) -> Result<(usize, Store)> {
        let index = read_numeric_length(buf)?;
        anyhow::ensure!(
            buf.read_u8()? == 0xFBu8,
            "Expected hash table size information (0xFB)"
        );

        let num_entries = read_numeric_length(buf)?;
        let _num_entries_with_expire = read_numeric_length(buf)?;

        let mut entries = HashMap::with_capacity(num_entries);
        for _ in 0..num_entries {
            let (key, value) = Self::read_entry(buf)?;
            entries.insert(key, value);
        }

        Ok((index, Store::new_with_entries(entries)))
    }

    fn read_entry<T: Read>(buf: &mut T) -> Result<(String, RedisData)> {
        let expires_on = match buf.read_u8()? {
            0 => None,
            0xFC => Some(UNIX_EPOCH + Duration::from_millis(buf.read_u64::<LittleEndian>()?)),
            0xFD => {
                Some(UNIX_EPOCH + Duration::from_secs(u64::from(buf.read_u32::<LittleEndian>()?)))
            }
            flag => anyhow::bail!("Invalid value flag: {flag}"),
        };

        if expires_on.is_some() {
            let _value_type = buf.read_u8()?;
        }

        // Keys are UTF-8 in the store; reject others rather than merging them lossily.
        let key = match read_string(buf)? {
            StringRecord::String(bytes) => std::str::from_utf8(&bytes)?.to_string(),
            StringRecord::Integer(i) => i.to_string(),
        };
        let value = read_string(buf)?;
        Ok((key, RedisData::new(RecordType::String(value), expires_on)))
    }

    /// The database at `index`. Redis writes no section for an empty
    /// database, so a missing one is empty, not an error.
    #[must_use]
    pub fn get_db(&self, index: usize) -> Arc<Store> {
        self.databases
            .get(&index)
            .cloned()
            .unwrap_or_else(|| Store::default().to_shared())
    }
}

enum SectionId {
    Metadata,
    Database,
    EndOfFile,
}

impl From<u8> for SectionId {
    fn from(value: u8) -> Self {
        match value {
            0xFA => SectionId::Metadata,
            0xFE => SectionId::Database,
            0xFF => SectionId::EndOfFile,
            _ => unreachable!(),
        }
    }
}

enum LengthValue {
    Length(usize),
    IntegerAsString8,
    IntegerAsString16,
    IntegerAsString32,
    CompressedString,
}

// ============================================================================
// HELPER FUNCTIONS
// ============================================================================

fn read_string<T: Read>(buf: &mut T) -> Result<StringRecord> {
    match read_length(buf)? {
        LengthValue::Length(length) => {
            let mut bytes = vec![0u8; length];
            buf.read_exact(&mut bytes)?;
            Ok(StringRecord::String(Arc::from(bytes)))
        }
        LengthValue::IntegerAsString8 => Ok(StringRecord::Integer(buf.read_i8()?.into())),
        LengthValue::IntegerAsString16 => Ok(StringRecord::Integer(
            buf.read_i16::<LittleEndian>()?.into(),
        )),
        LengthValue::IntegerAsString32 => Ok(StringRecord::Integer(
            buf.read_i32::<LittleEndian>()?.into(),
        )),
        LengthValue::CompressedString => {
            let compressed_len = read_numeric_length(buf)?;
            let len = read_numeric_length(buf)?;
            let mut compressed = vec![0u8; compressed_len];
            buf.read_exact(&mut compressed)?;
            Ok(StringRecord::String(Arc::from(lzf_decompress(
                &compressed,
                len,
            )?)))
        }
    }
}

fn read_length<T: Read>(buf: &mut T) -> Result<LengthValue> {
    let first_byte = buf.read_u8()?;
    let first_two_bits = first_byte >> 6;
    let remaining_six_bits = first_byte & 0b0011_1111;

    match first_two_bits {
        0b00 => Ok(LengthValue::Length(remaining_six_bits as usize)),
        0b01 => {
            let second_byte = buf.read_u8()?;
            Ok(LengthValue::Length(
                ((remaining_six_bits as usize) << 8) | second_byte as usize,
            ))
        }
        0b10 => Ok(LengthValue::Length(buf.read_u32::<BigEndian>()? as usize)),
        0b11 => match remaining_six_bits {
            0 => Ok(LengthValue::IntegerAsString8),
            1 => Ok(LengthValue::IntegerAsString16),
            2 => Ok(LengthValue::IntegerAsString32),
            3 => Ok(LengthValue::CompressedString),
            _ => anyhow::bail!("Invalid length type: {remaining_six_bits}"),
        },
        _ => unreachable!(),
    }
}

fn read_numeric_length<T: Read>(buf: &mut T) -> Result<usize> {
    match read_length(buf)? {
        LengthValue::Length(length) => Ok(length),
        _ => anyhow::bail!("Expected a numeric length, received special length"),
    }
}

/// Decompress an LZF block, as written by Redis' `rdbcompression`, into
/// exactly `len` bytes.
///
/// Each control byte starts either a literal run (`000LLLLL`: copy `L + 1`
/// bytes) or a back-reference (`LLLOOOOO`, plus one length byte when
/// `LLL == 7` and one offset byte: copy `L + 2` bytes from `O + 1` back).
fn lzf_decompress(input: &[u8], len: usize) -> Result<Vec<u8>> {
    const CORRUPT: &str = "Corrupt LZF-compressed RDB string";
    let mut out = Vec::with_capacity(len);
    let mut input = input.iter().copied();
    let mut next = || input.next().ok_or_else(|| anyhow::anyhow!(CORRUPT));
    while out.len() < len {
        let ctrl = usize::from(next()?);
        if ctrl < 1 << 5 {
            for _ in 0..=ctrl {
                out.push(next()?);
            }
            continue;
        }
        let mut run = ctrl >> 5;
        if run == 7 {
            run += usize::from(next()?);
        }
        let back = ((ctrl & 0x1f) << 8) + usize::from(next()?) + 1;
        let start = out
            .len()
            .checked_sub(back)
            .ok_or_else(|| anyhow::anyhow!(CORRUPT))?;
        // Byte by byte: the source may overlap the bytes being written.
        for i in start..start + run + 2 {
            out.push(out[i]);
        }
    }
    if out.len() != len || next().is_ok() {
        anyhow::bail!(CORRUPT);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lzf_decompresses_literals_and_back_references() {
        // "abcabcabcabc": literal "abc", then a 9-byte copy from 3 back.
        let compressed = [2, b'a', b'b', b'c', (7 << 5), 0, 2];
        assert_eq!(lzf_decompress(&compressed, 12).unwrap(), b"abcabcabcabc");
    }

    #[test]
    fn lzf_reads_compressed_rdb_string() {
        // Encoding 0b11_000011 (compressed), clen 7, len 12, then the block.
        let rdb = [0xC3, 7, 12, 2, b'a', b'b', b'c', (7 << 5), 0, 2];
        let StringRecord::String(value) = read_string(&mut &rdb[..]).unwrap() else {
            panic!("expected a string");
        };
        assert_eq!(&value[..], b"abcabcabcabc");
    }

    #[test]
    fn missing_database_section_is_empty() {
        // What Redis writes after saving an empty dataset: header, EOF, checksum.
        let rdb = [&b"REDIS0011"[..], &[0xFF], &[0; 8]].concat();
        let store = Instance::new(&rdb[..]).unwrap().get_db(0);
        assert_eq!(store.keys("*").unwrap(), Vec::<String>::new());
    }

    #[test]
    fn integer_encodings_are_signed() {
        for (rdb, expected) in [
            (&[0xC0, 0xD6][..], -42),
            (&[0xC1, 0x18, 0xFC][..], -1000),
            (&[0xC2, 0x60, 0x79, 0xFE, 0xFF][..], -100_000),
        ] {
            let StringRecord::Integer(i) = read_string(&mut &rdb[..]).unwrap() else {
                panic!("expected an integer");
            };
            assert_eq!(i, expected);
        }
    }

    #[test]
    fn lzf_rejects_corrupt_input() {
        for (input, len) in [
            (&[2, b'a'][..], 3),             // truncated literal
            (&[0, b'a', 0x20, 5][..], 3),    // reference before start
            (&[0, b'a', 0, b'b'][..], 1),    // trailing bytes
            (&[2, b'a', b'b', b'c'][..], 2), // overshoots len
        ] {
            assert!(lzf_decompress(input, len).is_err(), "{input:?}");
        }
    }
}
