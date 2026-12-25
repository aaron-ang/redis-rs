use std::{
    fmt,
    str::FromStr,
    sync::LazyLock,
    time::{Duration, Instant},
};

use anyhow::Result;
use thiserror::Error;

use crate::commands::{self, CommandSpec};
use crate::data;

pub use crate::commands::Command;

impl Command {
    #[must_use]
    pub(crate) fn spec(self) -> &'static CommandSpec {
        commands::spec(self)
    }

    #[must_use]
    pub fn is_write(self) -> bool {
        self.spec().has_flag("write")
    }

    /// Unlike [`is_write`](Self::is_write), checks the subcommand that `args`
    /// names, as Redis flags each one separately.
    #[must_use]
    pub fn writes(self, args: &[impl AsRef<[u8]>]) -> bool {
        let spec = self.spec();
        args.first()
            .filter(|_| self.has_subcommands())
            .and_then(|name| spec.subcommand(name.as_ref()))
            .unwrap_or(spec)
            .has_flag("write")
    }

    /// The exact number of words, counting the name, or, if negative, the
    /// least.
    #[must_use]
    pub fn arity(self) -> i32 {
        self.spec().arity
    }

    #[must_use]
    pub fn has_subcommands(self) -> bool {
        self.spec().subcommands.is_some()
    }

    /// Finds every subcommand Redis has, so one not implemented here passes the
    /// arity check and reaches the handler, which reports it.
    #[must_use]
    pub(crate) fn subcommand(self, name: &[u8]) -> Option<&'static CommandSpec> {
        self.spec().subcommand(name)
    }

    /// Whether the command can wait for other clients or replicas.
    #[must_use]
    pub fn may_block(self) -> bool {
        // Redis does not flag `SHUTDOWN` as `blocking`, though it waits for
        // lagging replicas.
        self.is_blocking() || self == Command::Shutdown
    }

    /// Whether other clients may run before the command ends. `DEBUG` serves
    /// them while it loads a dataset.
    #[must_use]
    pub fn may_wait(self) -> bool {
        self.may_block() || self == Command::Debug
    }
}

/// The arguments an unknown command is quoted with, in Redis' format. The limit
/// is checked before the quotes are added, so the text may pass it.
#[derive(Debug)]
pub struct QuotedArgs(pub Vec<String>);

/// How many bytes of a name or argument Redis quotes in an error.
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

/// Client text made safe for an error reply: cut to 128 bytes, with line
/// breaks, which would end the reply, turned into spaces.
#[must_use]
pub fn quotable(text: &[u8]) -> String {
    // TODO(#12): non-UTF-8 bytes become U+FFFD here, so unknown-command and unknown-subcommand
    // errors echo `\xef\xbf\xbd` where Redis echoes the raw bytes. ACL SETUSER errors decode
    // lossily the same way in `src/acl.rs`, where Redis echoes the raw bytes cut at a NUL. Fix:
    // quote raw bytes, which needs error replies to carry bytes rather than `String`.
    let text = String::from_utf8_lossy(text);
    truncate(&text, QUOTED_MAX).replace(['\r', '\n'], " ")
}

/// Cuts at a character boundary, so the result may be shorter than `max`.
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
    #[error("LOADING Redis is loading the dataset in memory")]
    Loading,
    #[error("EXECABORT Transaction discarded because of previous errors.")]
    ExecAbort,
    #[error("MISCONF Errors writing to the AOF file: {0}")]
    AofWrite(String),
    /// While `stop-writes-on-bgsave-error` refuses writes.
    #[error(
        "MISCONF Redis is configured to save RDB snapshots, but it's currently unable to \
        persist to disk. Commands that may modify the data set are disabled, because this \
        instance is configured to report errors during writes if RDB snapshotting fails \
        (stop-writes-on-bgsave-error option). Please check the Redis logs for details about \
        the RDB error."
    )]
    BgsaveError,
    /// Raised by a handler, which does not know its command's name.
    /// `args::name_arity_error` turns it into `WrongArity`.
    #[error("ERR wrong number of arguments")]
    InvalidArgument,
    /// The full name, such as `xadd` or `config|get`.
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
    #[error("ERR The {0} option is only supported by XREADGROUP. You called XREAD instead.")]
    XReadGroupOnly(&'static str),
    #[error("ERR {0} without MULTI")]
    CommandWithoutMulti(Command),
    /// The full name, such as `client|info`.
    #[error(
        "ERR Can't execute '{0}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
    )]
    CommandWithoutSubscribe(&'static str),
    /// Six decimals, as C's `%f`.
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
        // rejects a deadline past `i64::MAX`. This clock starts at 1 ms, as
        // Redis' is never 0, so `i64::MAX` is always out of range.
        static EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);
        let ms = data::string2ll(s).ok_or(RedisError::TimeoutNotInteger)?;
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
