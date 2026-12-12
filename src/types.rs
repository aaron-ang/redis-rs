use std::{
    fmt,
    str::FromStr,
    sync::LazyLock,
    time::{Duration, Instant},
};

use anyhow::Result;
use strum::{Display, EnumString, VariantArray};
use thiserror::Error;

use crate::commands::{self, CommandSpec};

#[derive(Debug, Clone, Copy, PartialEq, Display, EnumString, VariantArray)]
#[strum(ascii_case_insensitive, serialize_all = "UPPERCASE")]
pub enum Command {
    Acl,
    Append,
    Auth,
    BgRewriteAof,
    BgSave,
    BLPop,
    Client,
    #[strum(serialize = "COMMAND")]
    Cmd,
    Config,
    Copy,
    DbSize,
    Debug,
    Decr,
    DecrBy,
    Del,
    DelEx,
    Digest,
    Discard,
    Dump,
    Echo,
    Exec,
    Exists,
    Expire,
    ExpireAt,
    ExpireTime,
    Failover,
    FlushAll,
    FlushDb,
    GeoAdd,
    GeoDist,
    GeoPos,
    GeoSearch,
    Get,
    GetDel,
    GetEx,
    GetRange,
    GetSet,
    Hello,
    Hotkeys,
    Incr,
    IncrBy,
    IncrByFloat,
    IncrEx,
    Info,
    Keys,
    LastSave,
    Latency,
    Lcs,
    LLen,
    Lolwut,
    LPop,
    LPush,
    LRange,
    Memory,
    MGet,
    Migrate,
    Module,
    Monitor,
    Move,
    MSet,
    MSetEx,
    MSetNx,
    Multi,
    Object,
    Persist,
    PExpire,
    PExpireAt,
    PExpireTime,
    Ping,
    PSetEx,
    PTtl,
    Publish,
    PSync,
    Quit,
    RandomKey,
    Rename,
    RenameNx,
    ReplConf,
    ReplicaOf,
    Reset,
    Restore,
    Role,
    RPush,
    Save,
    Scan,
    Select,
    Set,
    SetEx,
    SetNx,
    SetRange,
    Shutdown,
    SlaveOf,
    SlowLog,
    Sort,
    #[strum(serialize = "SORT_RO")]
    SortRo,
    StrLen,
    Subscribe,
    SubStr,
    SwapDb,
    Sync,
    Time,
    Touch,
    Ttl,
    Type,
    Unlink,
    Unsubscribe,
    Unwatch,
    Wait,
    WaitAof,
    Watch,
    XAdd,
    XCfgSet,
    XLen,
    XRange,
    XRead,
    XRevRange,
    XTrim,
    ZAdd,
    ZCard,
    ZRange,
    ZRank,
    ZRem,
    ZScore,
}

impl Command {
    /// Redis' metadata for the command, which drives its arity check and
    /// `COMMAND`'s replies.
    #[must_use]
    pub(crate) fn spec(self) -> &'static CommandSpec {
        commands::spec(self)
    }

    /// Whether Redis flags the command as a write.
    #[must_use]
    pub fn is_write(self) -> bool {
        self.spec().has_flag("write")
    }

    /// Redis' arity: the exact number of words, counting the name, or, if
    /// negative, the least number. For a command with subcommands, see
    /// [`Command::subcommand`].
    #[must_use]
    pub fn arity(self) -> i32 {
        self.spec().arity
    }

    /// Whether the first argument names a subcommand.
    #[must_use]
    pub fn has_subcommands(self) -> bool {
        self.spec().subcommands.is_some()
    }

    /// The subcommand Redis has by that name. Every subcommand Redis has is
    /// found, so one not implemented here passes the arity check and
    /// reaches the handler, which reports it.
    #[must_use]
    pub(crate) fn subcommand(self, name: &[u8]) -> Option<&'static CommandSpec> {
        self.spec().subcommand(name)
    }

    /// Whether the command can wait for other clients or replicas.
    #[must_use]
    pub fn may_block(self) -> bool {
        matches!(
            self,
            Command::BLPop | Command::Shutdown | Command::Wait | Command::WaitAof | Command::XRead
        )
    }
}

/// The arguments an unknown command is quoted with, formatted as Redis
/// does: each in quotes and followed by a space, stopping once 128 bytes
/// are written. Empty when there are none.
#[derive(Debug)]
pub struct QuotedArgs(pub Vec<String>);

/// How much of a name or argument Redis quotes in an error.
const QUOTED_MAX: usize = 128;

impl fmt::Display for QuotedArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            return Ok(());
        }
        let mut quoted = String::new();
        for arg in &self.0 {
            if quoted.len() >= QUOTED_MAX {
                break;
            }
            let arg = truncate(arg, QUOTED_MAX - quoted.len());
            quoted.push('\'');
            quoted.push_str(arg);
            quoted.push_str("' ");
        }
        write!(f, ", with args beginning with: {quoted}")
    }
}

/// Text from a client, made safe to quote in an error reply: at most 128
/// bytes, as Redis' `%.128s`, with line breaks turned into spaces.
#[must_use]
pub fn quotable(text: &[u8]) -> String {
    let text = String::from_utf8_lossy(text);
    truncate(&text, QUOTED_MAX).replace(['\r', '\n'], " ")
}

/// The longest prefix of `s` of at most `max` bytes that ends on a character.
fn truncate(s: &str, max: usize) -> &str {
    let mut end = max.min(s.len());
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

#[derive(Error, Debug)]
pub enum RedisError {
    #[error("ERR unknown command '{0}'{1}")]
    UnknownCommand(String, QuotedArgs),
    /// The subcommand, then the command in uppercase.
    #[error("ERR unknown subcommand '{0}'. Try {1} HELP.")]
    UnknownSubcommand(String, Command),
    #[error("ERR syntax error")]
    SyntaxError,
    #[error("READONLY You can't write against a read only replica.")]
    ReadOnlyReplica,
    #[error("EXECABORT Transaction discarded because of previous errors.")]
    ExecAbort,
    #[error("MISCONF Errors writing to the AOF file: {0}")]
    AofWrite(String),
    /// Raised by a handler, which does not know its command's name.
    /// `Server::execute` turns it into `WrongArity`.
    #[error("ERR wrong number of arguments")]
    InvalidArgument,
    /// The command's name as Redis spells it, such as `xadd` or `config|get`.
    #[error("ERR wrong number of arguments for '{0}' command")]
    WrongArity(String),
    #[error("ERR value is not an integer or out of range")]
    InvalidInteger,
    #[error("ERR value is out of range, must be positive")]
    NotPositive,
    #[error("ERR unsupported unit provided. please use M, KM, FT, MI")]
    UnsupportedUnit,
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
    #[error("ERR syntax error, MAXLEN and MINID options at the same time are not compatible")]
    TrimStrategyConflict,
    #[error("ERR The MAXLEN argument must be >= 0.")]
    NegativeMaxLen,
    #[error("ERR The LIMIT argument must be >= 0.")]
    NegativeLimit,
    #[error("ERR syntax error, LIMIT cannot be used without specifying a trimming strategy")]
    LimitWithoutStrategy,
    #[error("ERR syntax error, XTRIM must be called with a trimming strategy")]
    XTrimWithoutStrategy,
    #[error("ERR syntax error, LIMIT cannot be used without the special ~ option")]
    LimitWithoutApprox,
    #[error("ERR syntax error, IDMP/IDMPAUTO specified multiple times")]
    IdmpGivenTwice,
    #[error("ERR syntax error, IDMP requires a non-empty producer ID")]
    IdmpEmptyProducer,
    #[error("ERR syntax error, IDMP requires a non-empty idempotent ID")]
    IdmpEmptyIid,
    #[error("ERR syntax error, IDMPAUTO requires a non-empty producer ID")]
    IdmpAutoEmptyProducer,
    #[error("ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs")]
    IdmpExplicitId,
    #[error("ERR DUMP payload version or checksum are wrong")]
    DumpPayload,
    #[error("ERR Bad data format")]
    BadDataFormat,
    #[error("BUSYKEY Target key name already exists.")]
    BusyKey,
    #[error("ERR no such key")]
    NoSuchKey,
    #[error("ERR At least one parameter must be specified")]
    XCfgSetWithoutParameter,
    /// The parameter, as Redis spells it in the error.
    #[error("ERR {0} specified multiple times")]
    XCfgSetGivenTwice(&'static str),
    #[error("ERR IDMP-DURATION must be between 1 and 86400 seconds")]
    IdmpDurationRange,
    #[error("ERR IDMP-MAXSIZE must be between 1 and 10000 entries")]
    IdmpMaxSizeRange,
    #[error(
        "ERR Unbalanced 'xread' list of streams: for each stream key an ID, '+', or '$' must be specified."
    )]
    UnbalancedXRead,
    #[error("ERR MAXCOUNT must be a positive integer")]
    MaxCountNotPositive,
    #[error("ERR MAXSIZE must be a positive integer")]
    MaxSizeNotPositive,
    #[error("ERR MAXCOUNT must be greater than or equal to COUNT")]
    MaxCountBelowCount,
    /// An `XREADGROUP` option given to `XREAD`, such as `GROUP`.
    #[error("ERR The {0} option is only supported by XREADGROUP. You called XREAD instead.")]
    XReadGroupOnly(&'static str),
    #[error("ERR {0} without MULTI")]
    CommandWithoutMulti(Command),
    /// A command, by its full name such as `client|info`, that a
    /// subscribed RESP2 client may not run.
    #[error(
        "ERR Can't execute '{0}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
    )]
    CommandWithoutSubscribe(&'static str),
    /// Six decimals, as Redis' `%f`.
    #[error("ERR invalid longitude,latitude pair {0:.6},{1:.6}")]
    InvalidCoordinates(f64, f64),
    #[error("ERR WATCH inside MULTI is not allowed")]
    WatchInsideMulti,
    #[error("ERR timeout is not an integer or out of range")]
    TimeoutNotInteger,
    #[error("ERR timeout is negative")]
    NegativeTimeout,
    #[error("ERR timeout is out of range")]
    TimeoutOutOfRange,
    #[error("ERR resulting score is not a number (NaN)")]
    NanScore,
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
        // Redis adds the timeout to its monotonic clock in milliseconds and
        // rejects a deadline past `i64::MAX`. This clock starts at 1 ms when
        // first read, as Redis's is never 0, so `i64::MAX` is always out of
        // range.
        static EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);
        // Read as Redis reads a timeout in milliseconds.
        let ms = crate::data::string2ll(s).ok_or(RedisError::TimeoutNotInteger)?;
        let now = i64::try_from(EPOCH.elapsed().as_millis())
            .unwrap_or(i64::MAX)
            .saturating_add(1);
        match u64::try_from(ms) {
            Ok(0) => Ok(XReadBlockType::WaitIndefinitely),
            Ok(_) if ms > i64::MAX - now => Err(RedisError::TimeoutOutOfRange.into()),
            Ok(ms) => Ok(XReadBlockType::Wait(Duration::from_millis(ms))),
            Err(_) => Err(RedisError::NegativeTimeout.into()),
        }
    }
}
