use std::{fmt, str::FromStr, time::Duration};

use anyhow::Result;
use strum::{Display, EnumString};
use thiserror::Error;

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
    Del,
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
    XRevRange,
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
                | Command::Del
                | Command::FlushAll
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
    #[error("READONLY You can't write against a read only replica.")]
    ReadOnlyReplica,
    #[error("EXECABORT Transaction discarded because of previous errors.")]
    ExecAbort,
    #[error("MISCONF Errors writing to the AOF file: {0}")]
    AofWrite(String),
    #[error("ERR wrong number of arguments for command")]
    InvalidArgument,
    #[error("ERR value is not an integer or out of range")]
    InvalidInteger,
    #[error("ERR value is not a valid float")]
    InvalidFloat,
    #[error("WRONGTYPE Operation against a key holding the wrong kind of value")]
    WrongType,
    #[error("ERR Invalid stream ID specified as stream command argument")]
    InvalidStreamId,
    #[error("ERR invalid start ID for the interval")]
    InvalidStartInterval,
    #[error("ERR invalid end ID for the interval")]
    InvalidEndInterval,
    #[error("ERR The ID specified in XADD must be greater than 0-0")]
    XAddIdTooSmall,
    #[error("ERR The ID specified in XADD is equal or smaller than the target stream top item")]
    XAddIdInvalidSequence,
    #[error("ERR The stream has exhausted the last possible ID, unable to add more items")]
    XAddStreamExhausted,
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
