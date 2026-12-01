use std::{fmt, str::FromStr, sync::Arc, time::Duration};

use anyhow::Result;
use strum::{Display, EnumString};
use thiserror::Error;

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
    Select,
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

    /// Whether the command can wait for other clients or replicas.
    #[must_use]
    pub fn may_block(self) -> bool {
        matches!(self, Command::BLPop | Command::Wait | Command::XRead)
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

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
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
