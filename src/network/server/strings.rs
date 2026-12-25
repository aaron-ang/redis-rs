//! The string commands, as Redis' `t_string.c` runs them: their options,
//! replies, and what each sends to replicas and the AOF.

use std::{
    borrow::Cow,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{anyhow, bail, Result};
use bytes::Bytes;

use crate::commands::StringCommand;
use crate::data::{self, Classes, Current, Store, Ttl};
use crate::long_double::{self, Status};
use crate::types::{Command, RedisError};

use super::super::args::{self, Args};
use super::super::request::Request;
use super::super::resp::{self, Value};
use super::StoreCommands;
use super::{Call, Response, Server};

/// What a write sends to replicas and the AOF.
pub(super) enum Propagate {
    /// Nothing: the command changed nothing.
    Nothing,
    /// The request as received.
    AsReceived,
    /// The command rewritten, RESP-encoded.
    Frame(Vec<u8>),
}

impl Propagate {
    /// What to propagate, given the request as received.
    pub(super) fn resolve(self, received: Option<Cow<'_, [u8]>>) -> Option<Cow<'_, [u8]>> {
        match self {
            Propagate::Nothing => None,
            Propagate::AsReceived => received,
            Propagate::Frame(frame) => Some(Cow::Owned(frame)),
        }
    }
}

/// `parts` as one RESP command.
pub(super) fn frame<'a>(parts: impl IntoIterator<Item = &'a [u8]>) -> Vec<u8> {
    let parts: Vec<&[u8]> = parts.into_iter().collect();
    let mut frame = Vec::with_capacity(16 + parts.iter().map(|p| p.len() + 16).sum::<usize>());
    resp::encode_header(b'*', parts.len(), &mut frame);
    for part in parts {
        resp::encode_bulk_bytes(part, &mut frame);
    }
    frame
}

/// `expiry` in Unix milliseconds, as `PXAT` takes it.
fn unix_ms(expiry: SystemTime) -> String {
    expiry
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .to_string()
}

/// `name key value PXAT unix-time-milliseconds`, RESP-encoded.
fn set_pxat_frame(name: &[u8], key: &[u8], value: &[u8], expiry: SystemTime) -> Vec<u8> {
    frame([name, key, value, b"PXAT", unix_ms(expiry).as_bytes()])
}

/// `DEL key`, RESP-encoded.
fn del_key_frame(key: &[u8]) -> Vec<u8> {
    frame([&b"DEL"[..], key])
}

/// How long a digest is: the 64-bit XXH3 hash in hexadecimal.
const DIGEST_HEX_LENGTH: usize = 16;

/// The digest of a string value, as Redis' `stringDigest`: its XXH3 hash
/// in lowercase hexadecimal, zero-padded.
fn digest(value: &[u8]) -> String {
    format!("{:016x}", xxhash_rust::xxh3::xxh3_64(value))
}

/// A condition on the value a key holds, as `SET` and `DELEX` take it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Condition<'a> {
    Nx,
    Xx,
    IfEq(&'a [u8]),
    IfNe(&'a [u8]),
    IfDeq(&'a [u8]),
    IfDne(&'a [u8]),
}

impl Condition<'_> {
    /// Whether the condition holds for `current`, the string the key holds.
    /// Only for the conditions on its value.
    ///
    /// # Errors
    /// Returns an error if a digest is not 16 characters long, as Redis'
    /// `validateHexDigest`.
    fn holds(self, current: &[u8]) -> Result<bool> {
        Ok(match self {
            Condition::Nx | Condition::Xx => true,
            Condition::IfEq(value) => current == value,
            Condition::IfNe(value) => current != value,
            Condition::IfDeq(match_digest) | Condition::IfDne(match_digest) => {
                if match_digest.len() != DIGEST_HEX_LENGTH {
                    bail!("ERR must be exactly {DIGEST_HEX_LENGTH} hexadecimal characters");
                }
                // As `strcasecmp`: the digest has no NUL to stop at.
                let equal = digest(current)
                    .as_bytes()
                    .eq_ignore_ascii_case(match_digest);
                equal == matches!(self, Condition::IfDeq(_))
            }
        })
    }

    /// Whether this is a condition on the key's value.
    fn on_value(self) -> bool {
        !matches!(self, Condition::Nx | Condition::Xx)
    }
}

/// The ways an expiry is given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ExpireKind {
    Ex,
    Px,
    ExAt,
    PxAt,
}

impl ExpireKind {
    fn in_seconds(self) -> bool {
        matches!(self, ExpireKind::Ex | ExpireKind::ExAt)
    }

    fn relative(self) -> bool {
        matches!(self, ExpireKind::Ex | ExpireKind::Px)
    }
}

/// Which command's options to read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OptionsFor {
    Set,
    MSetEx,
    GetEx,
}

/// The options of `SET`, `MSETEX` or `GETEX`, as Redis'
/// `parseExtendedStringArgumentsOrReply` reads them.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct StringOptions<'a> {
    pub condition: Option<Condition<'a>>,
    pub get: bool,
    pub keep_ttl: bool,
    pub expire: Option<(ExpireKind, &'a [u8])>,
    /// `GETEX`'s `PERSIST`.
    pub persist: bool,
}

impl<'a> StringOptions<'a> {
    /// Read `words` as options. As in Redis, an option may repeat, the last
    /// one counting, but options that exclude each other are a syntax
    /// error. With `lenient`, reading stops without an error at anything
    /// after the first option that does not continue them, as older
    /// versions read no further and so logged and relayed such a command.
    pub(super) fn parse(words: &'a [Bytes], target: OptionsFor, lenient: bool) -> Result<Self> {
        let mut options = StringOptions::default();
        let mut i = 0;
        while i < words.len() {
            match options.read(&words[i], words.get(i + 1), target) {
                Some(taken) => i += taken,
                None if lenient && i > 0 => break,
                None => bail!(RedisError::SyntaxError),
            }
        }
        Ok(options)
    }

    /// Read the option `word`, followed by `next` if it takes a value.
    /// Returns how many words it took, or `None` if it is not an option
    /// here.
    fn read(
        &mut self,
        word: &'a [u8],
        next: Option<&'a Bytes>,
        target: OptionsFor,
    ) -> Option<usize> {
        let set = target == OptionsFor::Set;
        let getex = target == OptionsFor::GetEx;
        let condition = |condition: Condition<'a>| {
            // Only one kind of condition, but the same one may repeat.
            let free = self.condition.is_none_or(|given| {
                std::mem::discriminant(&given) == std::mem::discriminant(&condition)
            });
            free.then_some(condition)
        };
        if getex && args::is_option(word, b"persist") {
            if self.expire.is_some() {
                return None;
            }
            self.persist = true;
            return Some(1);
        }
        if !getex && args::is_option(word, b"nx") {
            self.condition = Some(condition(Condition::Nx)?);
            return Some(1);
        }
        if !getex && args::is_option(word, b"xx") {
            self.condition = Some(condition(Condition::Xx)?);
            return Some(1);
        }
        if set && args::is_option(word, b"get") {
            self.get = true;
            return Some(1);
        }
        if !getex && args::is_option(word, b"keepttl") {
            if self.expire.is_some() {
                return None;
            }
            self.keep_ttl = true;
            return Some(1);
        }
        let kind = [
            (&b"ex"[..], ExpireKind::Ex),
            (b"px", ExpireKind::Px),
            (b"exat", ExpireKind::ExAt),
            (b"pxat", ExpireKind::PxAt),
        ]
        .into_iter()
        .find(|(name, _)| args::is_option(word, name))
        .map(|(_, kind)| kind);
        if let Some(kind) = kind {
            let free = !self.keep_ttl
                && !self.persist
                && self.expire.is_none_or(|(given, _)| given == kind);
            let next = next.filter(|_| free)?;
            self.expire = Some((kind, next));
            return Some(2);
        }
        if !set {
            return None;
        }
        let value: fn(&'a [u8]) -> Condition<'a> = if args::is_option(word, b"ifeq") {
            Condition::IfEq
        } else if args::is_option(word, b"ifne") {
            Condition::IfNe
        } else if args::is_option(word, b"ifdeq") {
            Condition::IfDeq
        } else if args::is_option(word, b"ifdne") {
            Condition::IfDne
        } else {
            return None;
        };
        let next = next?;
        self.condition = Some(condition(value(next))?);
        Some(2)
    }

    /// When the key is to expire, if an expiry was given, a relative one
    /// counting from `now_ms`. `name` is the command's, for the error.
    fn expiry(&self, name: &str, lenient: bool, now_ms: u64) -> Result<Option<SystemTime>> {
        self.expire
            .map(|(kind, word)| expire_time(kind, word, name, lenient, now_ms))
            .transpose()
    }
}

/// The time `word` names, given as `kind`, as Redis'
/// `getExpireMillisecondsOrReply` reads it: a relative time counts from
/// `now_ms`, the command's time in Unix milliseconds. With `lenient`, the
/// number is read as older versions did, which logged and relayed such
/// forms as `+5`.
fn expire_time(
    kind: ExpireKind,
    word: &[u8],
    name: &str,
    lenient: bool,
    now_ms: u64,
) -> Result<SystemTime> {
    let n = if lenient {
        args::arg_str(&Bytes::copy_from_slice(word))?
            .parse::<i64>()
            .map_err(|_| RedisError::InvalidInteger)?
    } else {
        args::integer_arg(word)?
    };
    let invalid = || anyhow!("ERR invalid expire time in '{name}' command");
    if n <= 0 || (kind.in_seconds() && n > i64::MAX / 1000) {
        return Err(invalid());
    }
    let mut ms = if kind.in_seconds() { n * 1000 } else { n };
    if kind.relative() {
        let now = i64::try_from(now_ms).unwrap_or(i64::MAX);
        ms = ms.checked_add(now).ok_or_else(invalid)?;
    }
    let ms = u64::try_from(ms).map_err(|_| invalid())?;
    UNIX_EPOCH
        .checked_add(Duration::from_millis(ms))
        .ok_or_else(invalid)
}

/// `SET` and the commands Redis runs as it: `SETNX`, `SETEX`, `PSETEX`
/// and `GETSET`.
pub(super) struct SetCommand<'a> {
    command: Command,
    key: &'a [u8],
    value: &'a [u8],
    /// `value`, if it was copied as the request was parsed.
    copied: Option<Arc<[u8]>>,
    /// Set once run, for the caller to drop.
    replaced: Option<Arc<[u8]>>,
    options: StringOptions<'a>,
}

/// What a `SET` did.
#[derive(Debug, PartialEq, Eq)]
enum SetOutcome {
    /// Its condition did not hold.
    Aborted,
    /// Its expiry had passed, so the key was deleted if it existed.
    Expired { deleted: bool },
    /// The value was stored, to expire then if given.
    Stored(Option<SystemTime>),
}

impl<'a> SetCommand<'a> {
    /// Read the arguments of `command`. With `lenient`, `SET`'s options are
    /// read as a replica or the AOF load reads them (see
    /// [`StringOptions::parse`]).
    pub(super) fn parse(command: Command, args: &'a [Bytes], lenient: bool) -> Result<Self> {
        let mut options = StringOptions::default();
        let (key, value) = match command {
            Command::Set => {
                args.min_len(2)?;
                options = StringOptions::parse(&args[2..], OptionsFor::Set, lenient)?;
                (&args[0], &args[1])
            }
            Command::SetNx => {
                args.exact_len(2)?;
                options.condition = Some(Condition::Nx);
                (&args[0], &args[1])
            }
            Command::SetEx | Command::PSetEx => {
                args.exact_len(3)?;
                let kind = if command == Command::SetEx {
                    ExpireKind::Ex
                } else {
                    ExpireKind::Px
                };
                options.expire = Some((kind, &args[1]));
                (&args[0], &args[2])
            }
            Command::GetSet => {
                args.exact_len(2)?;
                options.get = true;
                (&args[0], &args[1])
            }
            _ => bail!("not a SET command: {command}"),
        };
        Ok(SetCommand {
            command,
            key: args::arg_key(key),
            value,
            copied: None,
            replaced: None,
            options,
        })
    }

    /// Run the command, as Redis' `setGenericCommand`. Returns the old
    /// value, if `GET` asked for it and there was one, and what was done.
    /// With `delete_expired`, as on a leader, an expiry already past
    /// deletes the key rather than storing it; a replica and the AOF load
    /// store it, and the leader's `DEL` follows.
    fn run(
        &mut self,
        store: &Store,
        delete_expired: bool,
        lenient: bool,
    ) -> Result<(Option<Arc<[u8]>>, SetOutcome)> {
        let now_ms = store.now_ms();
        let expiry = self
            .options
            .expiry(self.command.spec().name, lenient, now_ms)?;
        // One lookup decides the command, so the key cannot expire
        // between a condition that found it and the write.
        let reads = self.options.get || self.options.condition.is_some_and(Condition::on_value);
        let current = if reads {
            store.current(self.key)
        } else if store.is_held(self.key) {
            Current::Other
        } else {
            Current::Missing
        };
        if self.options.get && matches!(current, Current::Missing) {
            // Redis looks the key up again to read it.
            store.notify_miss(self.key);
        }
        let old = match &current {
            Current::String(value) if self.options.get => Some(Arc::clone(value)),
            Current::Other if self.options.get => bail!(RedisError::WrongType),
            _ => None,
        };
        let found = !matches!(current, Current::Missing);
        if self.options.get && found {
            // As Redis, whose `GET` reads the key in a lookup of its own
            // before the write's, which an LFU count sees twice.
            store.looked_up_again(self.key);
        }
        let aborted = match self.options.condition {
            Some(Condition::Nx) => found,
            Some(Condition::Xx | Condition::IfEq(_) | Condition::IfDeq(_)) => !found,
            _ => false,
        };
        if aborted {
            return Ok((old, SetOutcome::Aborted));
        }
        if let Some(condition) = self.options.condition.filter(|c| c.on_value() && found) {
            let holds = match &current {
                Current::String(value) => condition.holds(value)?,
                Current::Other => bail!(RedisError::WrongType),
                Current::Missing => false,
            };
            if !holds {
                return Ok((old, SetOutcome::Aborted));
            }
        }
        let now = UNIX_EPOCH + Duration::from_millis(now_ms);
        if expiry.is_some_and(|at| delete_expired && at <= now) {
            let deleted = found && store.del(&[self.key]) > 0;
            return Ok((old, SetOutcome::Expired { deleted }));
        }
        let ttl = match expiry {
            Some(at) => Ttl::At(at),
            None if self.options.keep_ttl => Ttl::Keep,
            None => Ttl::Clear,
        };
        let value = self.copied.take().unwrap_or_else(|| self.value.into());
        let (replaced, string) = store.replace_string(self.key, value, ttl);
        self.replaced = string;
        store.notify_stored(self.key, replaced, "string");
        store.notify(Classes::STRING, "set", self.key);
        if expiry.is_some() {
            store.notify(Classes::GENERIC, "expire", self.key);
        }
        Ok((old, SetOutcome::Stored(expiry)))
    }

    /// Apply the command from the AOF or the leader.
    pub(super) fn replay(mut self, store: &Store) -> Result<()> {
        self.run(store, false, true).map(drop)
    }

    /// What a leader propagates for an outcome, as Redis rewrites it.
    fn propagate(&self, request: &Request, outcome: &SetOutcome) -> Propagate {
        match outcome {
            SetOutcome::Aborted | SetOutcome::Expired { deleted: false } => Propagate::Nothing,
            SetOutcome::Expired { deleted: true } => Propagate::Frame(del_key_frame(self.key)),
            // A relative time would restart when replayed. A `SET` with
            // `PXAT` goes as received, `GET` and all.
            SetOutcome::Stored(Some(at)) => {
                if self.command == Command::Set
                    && matches!(self.options.expire, Some((ExpireKind::PxAt, _)))
                {
                    Propagate::AsReceived
                } else {
                    // Redis rewrites a `SET` of five words in place, so it
                    // keeps the name as sent, and builds any other anew.
                    let name = if self.command == Command::Set && request.args().len() == 4 {
                        request.name()
                    } else {
                        b"SET"
                    };
                    Propagate::Frame(set_pxat_frame(name, self.key, self.value, *at))
                }
            }
            SetOutcome::Stored(None) if self.command == Command::GetSet => {
                Propagate::Frame(frame([&b"SET"[..], self.key, self.value]))
            }
            SetOutcome::Stored(None) if self.command == Command::Set && self.options.get => {
                // Without its `GET`s, which replicas have no reply to send.
                Propagate::Frame(without_get(request))
            }
            SetOutcome::Stored(None) => Propagate::AsReceived,
        }
    }
}

/// `SET`'s request without the `GET` options. A value given to another
/// option stays, even if it reads `GET`.
fn without_get(request: &Request) -> Vec<u8> {
    let args = request.args();
    let mut kept: Vec<&[u8]> = vec![request.name(), &args[0], &args[1]];
    let mut i = 2;
    while i < args.len() {
        let word = &args[i];
        if args::is_option(word, b"get") {
            i += 1;
            continue;
        }
        kept.push(word);
        let takes_value = ["ex", "px", "exat", "pxat", "ifeq", "ifne", "ifdeq", "ifdne"]
            .iter()
            .any(|name| args::is_option(word, name.as_bytes()));
        if takes_value {
            if let Some(value) = args.get(i + 1) {
                kept.push(value);
            }
            i += 1;
        }
        i += 1;
    }
    frame(kept)
}

/// `MSETEX numkeys key value [key value ...] [NX | XX]
/// [EX seconds | PX milliseconds | EXAT unix-time-seconds |
/// PXAT unix-time-milliseconds | KEEPTTL]`.
pub(super) struct MSetEx<'a> {
    pairs: Vec<(&'a [u8], &'a [u8])>,
    options: StringOptions<'a>,
    /// The words up to the options: the count and the pairs.
    head: &'a [Bytes],
}

impl<'a> MSetEx<'a> {
    pub(super) fn parse(args: &'a [Bytes], lenient: bool) -> Result<Self> {
        let count = args.first().ok_or(RedisError::InvalidArgument)?;
        let count = std::str::from_utf8(count)
            .ok()
            .and_then(data::string2ll)
            .filter(|n| (1..=i64::from(i32::MAX)).contains(n))
            .ok_or_else(|| anyhow!("ERR invalid numkeys value"))?;
        let words = usize::try_from(count)? * 2;
        if words + 1 > args.len() {
            bail!("ERR wrong number of key-value pairs");
        }
        let options = StringOptions::parse(&args[words + 1..], OptionsFor::MSetEx, lenient)?;
        let pairs = args[1..=words]
            .chunks(2)
            .map(|pair| (args::arg_key(&pair[0]), &pair[1][..]))
            .collect();
        Ok(MSetEx {
            pairs,
            options,
            head: &args[..=words],
        })
    }

    /// Run the command, as Redis' `msetexCommand`. Returns what was done to
    /// the keys' time to live, or `None` if `NX` or `XX` failed for any
    /// key, so none was set.
    fn run(&self, store: &Store, lenient: bool) -> Result<Option<Ttl>> {
        let expiry = self.options.expiry("msetex", lenient, store.now_ms())?;
        let wanted = match self.options.condition {
            Some(Condition::Nx) => Some(false),
            Some(Condition::Xx) => Some(true),
            _ => None,
        };
        if !look_up(store, self.pairs.iter().map(|&(key, _)| key), wanted) {
            return Ok(None);
        }
        // As Redis, an expiry already past is set, not refused.
        let ttl = match expiry {
            Some(at) => Ttl::At(at),
            None if self.options.keep_ttl => Ttl::Keep,
            None => Ttl::Clear,
        };
        for &(key, value) in &self.pairs {
            if wanted.is_some() {
                // As Redis, whose `setKey` looks each key up again after
                // the condition did, which an LFU count sees twice.
                store.looked_up_again(key);
            }
            let replaced = store.store_string(key, value.into(), ttl);
            store.notify_stored(key, replaced, "string");
            if matches!(ttl, Ttl::At(_)) {
                store.notify(Classes::GENERIC, "expire", key);
            }
            store.notify(Classes::STRING, "set", key);
        }
        Ok(Some(ttl))
    }

    pub(super) fn replay(&self, store: &Store) -> Result<()> {
        self.run(store, true).map(drop)
    }

    /// What a leader propagates once the keys are set: a relative expiry
    /// as `PXAT`, after the condition, and the other options dropped.
    fn propagate(&self, request: &Request, ttl: Ttl) -> Propagate {
        let relative = self.options.expire.is_some_and(|(kind, _)| kind.relative());
        let Ttl::At(at) = ttl else {
            return Propagate::AsReceived;
        };
        if !relative {
            return Propagate::AsReceived;
        }
        let ms = unix_ms(at);
        let condition: &[&[u8]] = match self.options.condition {
            Some(Condition::Nx) => &[b"NX"],
            Some(Condition::Xx) => &[b"XX"],
            _ => &[],
        };
        let parts = std::iter::once(request.name())
            .chain(self.head.iter().map(|word| &word[..]))
            .chain(condition.iter().copied())
            .chain([&b"PXAT"[..], ms.as_bytes()]);
        Propagate::Frame(frame(parts))
    }
}

/// The key/value pairs of `MSET` or `MSETNX`.
fn mset_pairs(args: &[Bytes]) -> Result<Vec<(&[u8], &[u8])>> {
    // An odd number of words, counting the name, as Redis checks.
    if args.is_empty() || args.len() % 2 == 1 {
        bail!(RedisError::InvalidArgument);
    }
    Ok(args
        .chunks(2)
        .map(|pair| (args::arg_key(&pair[0]), &pair[1][..]))
        .collect())
}

/// Look up each of `keys` for a write, before any is written, so a key
/// named twice is not expired by the value written for it first. With
/// `exists`, as for `NX` or `XX`, whether every key exists (or none does);
/// as Redis, the lookups stop at the first key that does not.
fn look_up<'a>(
    store: &Store,
    mut keys: impl Iterator<Item = &'a [u8]>,
    exists: Option<bool>,
) -> bool {
    keys.all(|key| {
        let found = !matches!(store.current(key), Current::Missing);
        exists.is_none_or(|exists| found == exists)
    })
}

/// `MSET key value [key value ...]`, or with `nx`, `MSETNX`, which sets
/// nothing if any key exists. Returns whether the keys were set.
pub(super) fn mset(store: &Store, args: &[Bytes], nx: bool) -> Result<bool> {
    let pairs = mset_pairs(args)?;
    if !look_up(
        store,
        pairs.iter().map(|&(key, _)| key),
        nx.then_some(false),
    ) {
        return Ok(false);
    }
    for (key, value) in pairs {
        let replaced = store.store_string(key, value.into(), Ttl::Clear);
        store.notify_stored(key, replaced, "string");
        store.notify(Classes::STRING, "set", key);
    }
    Ok(true)
}

/// `INCR`, `DECR`, `INCRBY` or `DECRBY`: the new value. With `lenient`,
/// for replay, the value is read as older versions read it (see
/// [`Store::replay_incr_by`]).
pub(super) fn incr_decr(
    store: &Store,
    command: Command,
    args: &[Bytes],
    lenient: bool,
) -> Result<i64> {
    let key = args.key(0)?;
    let delta = match command {
        Command::Incr => 1,
        Command::Decr => -1,
        Command::IncrBy => args::integer_arg(args.get(1).ok_or(RedisError::InvalidArgument)?)?,
        Command::DecrBy => {
            let n = args::integer_arg(args.get(1).ok_or(RedisError::InvalidArgument)?)?;
            n.checked_neg()
                .ok_or_else(|| anyhow!("ERR decrement would overflow"))?
        }
        _ => bail!("not an INCR command: {command}"),
    };
    if lenient {
        store.replay_incr_by(key, delta)
    } else {
        store.incr_by(key, delta)
    }
}

/// `SETRANGE key offset value`: the new length, and whether it wrote.
pub(super) fn set_range(
    store: &Store,
    args: &[Bytes],
    max_len: Option<usize>,
) -> Result<(i64, bool)> {
    // Replay reaches here without the arity check clients get.
    args.exact_len(3)?;
    let key = args.key(0)?;
    let offset = args::integer_arg(&args[1])?;
    let offset = usize::try_from(offset).map_err(|_| anyhow!("ERR offset is out of range"))?;
    let bytes = &args[2];
    let len = store.set_range(key, offset, bytes, max_len)?;
    Ok((i64::try_from(len)?, !bytes.is_empty()))
}

/// `DELEX key [IFEQ value | IFNE value | IFDEQ digest | IFDNE digest]`:
/// whether the key was deleted.
pub(super) fn delex(store: &Store, args: &[Bytes]) -> Result<bool> {
    let key = args.key(0)?;
    if args.len() == 1 {
        return Ok(store.del(&[key]) > 0);
    }
    if args.len() != 3 {
        bail!(RedisError::InvalidArgument);
    }
    let current = match store.get_string(key) {
        Ok(Some(current)) => current,
        Ok(None) => return Ok(false),
        Err(_) => bail!("ERR Key should be of string type if conditions are specified"),
    };
    let (word, value) = (&args[1], &args[2][..]);
    let condition = if args::is_option(word, b"ifeq") {
        Condition::IfEq(value)
    } else if args::is_option(word, b"ifne") {
        Condition::IfNe(value)
    } else if args::is_option(word, b"ifdeq") {
        Condition::IfDeq(value)
    } else if args::is_option(word, b"ifdne") {
        Condition::IfDne(value)
    } else {
        bail!("ERR Invalid condition. Use IFEQ, IFNE, IFDEQ, or IFDNE");
    };
    Ok(condition.holds(&current)? && store.del(&[key]) > 0)
}

/// The string `key` holds for an increment, looked up for a write, or
/// `None` if missing.
fn number_at(store: &Store, key: &[u8]) -> Result<Option<Arc<[u8]>>> {
    match store.current(key) {
        Current::Missing => Ok(None),
        Current::String(value) => Ok(Some(value)),
        Current::Other => bail!(RedisError::WrongType),
    }
}

/// `INCRBYFLOAT key increment`, as Redis' `incrbyfloatCommand`: the new
/// value, formatted as Redis formats a long double. The key keeps its
/// expiry. A leader propagates `SET key value KEEPTTL`, so replicas and
/// the AOF store the same string whatever their long double.
pub(super) fn incr_by_float(store: &Store, args: &[Bytes]) -> Result<(Arc<[u8]>, Propagate)> {
    // Replay reaches here without the arity check clients get.
    args.exact_len(2)?;
    let key = args.key(0)?;
    let current = number_at(store, key)?;
    let value: Arc<[u8]> = long_double::incr_by_float(current.as_deref(), &args[1])?.into();
    if store
        .store_string(key, Arc::clone(&value), Ttl::Keep)
        .is_none()
    {
        store.notify(Classes::NEW, "new", key);
    }
    store.notify(Classes::STRING, "incrbyfloat", key);
    let propagate = Propagate::Frame(frame([&b"SET"[..], key, &value, b"KEEPTTL"]));
    Ok((value, propagate))
}

/// What `INCREX` adds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Increment<'a> {
    /// `BYINT`, or 1 by default.
    Int(i64),
    /// `BYFLOAT`, as received.
    Float(&'a [u8]),
}

/// `INCREX key [BYFLOAT increment | BYINT increment] [LBOUND lowerbound]
/// [UBOUND upperbound] [SATURATE] [EX seconds | PX milliseconds |
/// EXAT unix-time-seconds | PXAT unix-time-milliseconds | PERSIST] [ENX]`.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct IncrEx<'a> {
    key: &'a [u8],
    increment: Increment<'a>,
    /// The bounds, as received: their type depends on the increment's.
    lower: Option<&'a [u8]>,
    upper: Option<&'a [u8]>,
    saturate: bool,
    expiry: ExpiryChange,
}

/// What `INCREX` does to the key's expiry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExpiryChange {
    /// None given: the key keeps its expiry.
    Keep,
    /// `PERSIST`: the key no longer expires.
    Persist,
    /// The key is to expire then.
    At {
        at: SystemTime,
        /// Whether it was given as a time rather than a duration.
        absolute: bool,
        /// `ENX`: only if the key has no expiry.
        enx: bool,
    },
}

/// Check `INCREX`'s bounds, read as the increment's type, as Redis does
/// once it has read every option.
fn check_bounds(increment: Increment, lower: Option<&[u8]>, upper: Option<&[u8]>) -> Result<()> {
    if matches!(increment, Increment::Float(_)) {
        return long_double::check_increx_args(None, lower, upper).map_err(Status::error);
    }
    let bound = |word: Option<&[u8]>, name: &str, default: i64| {
        word.map_or(Ok(default), |word| {
            std::str::from_utf8(word)
                .ok()
                .and_then(data::string2ll)
                .ok_or_else(|| anyhow!("ERR {name} is not an integer or out of range"))
        })
    };
    let lower = bound(lower, "LBOUND", i64::MIN)?;
    let upper = bound(upper, "UBOUND", i64::MAX)?;
    if lower > upper {
        bail!("ERR LBOUND can't be greater than UBOUND");
    }
    Ok(())
}

/// The values an `INCREX` replies: the new value and the increment
/// applied, or if the result was rejected, the current value and 0.
enum IncrExResult {
    Int { value: i64, delta: i64 },
    Float { value: Vec<u8>, delta: Vec<u8> },
}

impl<'a> IncrEx<'a> {
    /// Read the arguments, as Redis' `parseIncrExArgumentsOrReply`, with
    /// its errors in its order. A relative expiry counts from `now_ms`, the
    /// command's time.
    pub(super) fn parse(args: &'a [Bytes], now_ms: u64) -> Result<Self> {
        let key = args.key(0)?;
        let mut increment = None;
        let (mut lower, mut upper, mut expire_option) = (None, None, None);
        let (mut saturate, mut persist, mut enx) = (false, false, false);
        let mut i = 1;
        while i < args.len() {
            let word = &args[i];
            let next = args.get(i + 1).map(|next| &next[..]);
            let expiry_free = expire_option.is_none() && !persist;
            let kind = [
                (&b"ex"[..], ExpireKind::Ex),
                (b"px", ExpireKind::Px),
                (b"exat", ExpireKind::ExAt),
                (b"pxat", ExpireKind::PxAt),
            ]
            .into_iter()
            .find(|(name, _)| args::is_option(word, name))
            .map(|(_, kind)| kind);
            match next {
                Some(next) if increment.is_none() && args::is_option(word, b"byint") => {
                    let n = std::str::from_utf8(next)
                        .ok()
                        .and_then(data::string2ll)
                        .ok_or_else(|| {
                            anyhow!("ERR Increment is not an integer or out of range")
                        })?;
                    increment = Some(Increment::Int(n));
                }
                Some(next) if increment.is_none() && args::is_option(word, b"byfloat") => {
                    long_double::check_increx_args(Some(next), None, None).map_err(|status| {
                        match status {
                            Status::InvalidIncrement => {
                                anyhow!("ERR Increment is not a valid float")
                            }
                            status => status.error(),
                        }
                    })?;
                    increment = Some(Increment::Float(next));
                }
                Some(next) if lower.is_none() && args::is_option(word, b"lbound") => {
                    lower = Some(next);
                }
                Some(next) if upper.is_none() && args::is_option(word, b"ubound") => {
                    upper = Some(next);
                }
                Some(next) if expiry_free && kind.is_some() => {
                    expire_option = kind.map(|kind| (kind, next));
                }
                _ if !saturate && args::is_option(word, b"saturate") => {
                    saturate = true;
                    i += 1;
                    continue;
                }
                _ if !enx && !persist && args::is_option(word, b"enx") => {
                    enx = true;
                    i += 1;
                    continue;
                }
                _ if expiry_free && !enx && args::is_option(word, b"persist") => {
                    persist = true;
                    i += 1;
                    continue;
                }
                _ => bail!(RedisError::SyntaxError),
            }
            i += 2;
        }
        let increment = increment.unwrap_or(Increment::Int(1));
        check_bounds(increment, lower, upper)?;
        if enx && expire_option.is_none() {
            bail!("ERR ENX flag requires an expiration");
        }
        let expiry = match expire_option {
            Some((kind, word)) => ExpiryChange::At {
                at: expire_time(kind, word, "increx", false, now_ms)?,
                absolute: !kind.relative(),
                enx,
            },
            None if persist => ExpiryChange::Persist,
            None => ExpiryChange::Keep,
        };
        Ok(IncrEx {
            key,
            increment,
            lower,
            upper,
            saturate,
            expiry,
        })
    }

    /// The integer bounds, which `parse` has checked.
    fn int_bounds(&self) -> (i64, i64) {
        let read = |word: Option<&[u8]>, default| {
            word.and_then(|word| std::str::from_utf8(word).ok().and_then(data::string2ll))
                .unwrap_or(default)
        };
        (read(self.lower, i64::MIN), read(self.upper, i64::MAX))
    }

    /// Add to `current`, as Redis' `increxCommand`. Returns the reply's
    /// values, and the new value to store unless the result was rejected.
    fn add(&self, current: Option<&[u8]>) -> Result<(IncrExResult, Option<Vec<u8>>)> {
        match self.increment {
            Increment::Float(incr) => {
                let out = long_double::increx(current, incr, self.lower, self.upper, self.saturate)
                    .map_err(Status::error)?;
                let stored = (!out.rejected).then(|| out.value.clone());
                Ok((
                    IncrExResult::Float {
                        value: out.value,
                        delta: out.delta,
                    },
                    stored,
                ))
            }
            Increment::Int(incr) => {
                let old = match current {
                    Some(value) => std::str::from_utf8(value)
                        .ok()
                        .and_then(data::string2ll)
                        .ok_or(RedisError::InvalidInteger)?,
                    None => 0,
                };
                let (lower, upper) = self.int_bounds();
                let sum = old.checked_add(incr);
                let value = match sum {
                    Some(sum) if (lower..=upper).contains(&sum) => sum,
                    _ if !self.saturate => {
                        let rejected = IncrExResult::Int {
                            value: old,
                            delta: 0,
                        };
                        return Ok((rejected, None));
                    }
                    None if incr >= 0 => upper,
                    None => lower,
                    Some(sum) => sum.clamp(lower, upper),
                };
                let delta = value
                    .checked_sub(old)
                    .ok_or_else(|| anyhow!("ERR applied increment would overflow"))?;
                let stored = itoa::Buffer::new().format(value).as_bytes().to_vec();
                Ok((IncrExResult::Int { value, delta }, Some(stored)))
            }
        }
    }

    /// Run the command. With `delete_past`, as on a leader serving a
    /// client, an expiry given as a time that has passed deletes the key;
    /// a replica and the AOF load set it. Returns the reply and what to
    /// propagate: a `SET` of the result, or a `DEL`.
    fn run(&self, store: &Store, delete_past: bool) -> Result<(Value, Propagate)> {
        let current = number_at(store, self.key)?;
        let (result, stored) = self.add(current.as_deref())?;
        let event = match result {
            IncrExResult::Int { .. } => "incrby",
            IncrExResult::Float { .. } => "incrbyfloat",
        };
        let reply = match result {
            IncrExResult::Int { value, delta } => {
                Value::Array(vec![Value::Integer(value), Value::Integer(delta)])
            }
            // As Redis' `addReplyHumanLongDouble`: doubles in RESP3.
            IncrExResult::Float { value, delta } => Value::Array(vec![
                Value::Double(String::from_utf8_lossy(&value).into_owned()),
                Value::Double(String::from_utf8_lossy(&delta).into_owned()),
            ]),
        };
        let Some(stored) = stored else {
            return Ok((reply, Propagate::Nothing));
        };
        let has_expiry = current.is_some() && store.expiry_untouched(self.key).flatten().is_some();
        // With `ENX`, a key that has an expiry keeps it.
        let expiry = match self.expiry {
            ExpiryChange::At { enx: true, .. } if has_expiry => ExpiryChange::Keep,
            expiry => expiry,
        };
        let now = UNIX_EPOCH + Duration::from_millis(store.now_ms());
        let past = matches!(expiry, ExpiryChange::At { at, absolute: true, .. } if at <= now);
        if delete_past && past {
            if current.is_none() {
                return Ok((reply, Propagate::Nothing));
            }
            store.del(&[self.key]);
            return Ok((reply, Propagate::Frame(del_key_frame(self.key))));
        }
        let (ttl, tail): (Ttl, Vec<Vec<u8>>) = match expiry {
            ExpiryChange::Persist => (Ttl::Clear, vec![]),
            ExpiryChange::At { at, .. } => (
                Ttl::At(at),
                vec![b"PXAT".to_vec(), unix_ms(at).into_bytes()],
            ),
            ExpiryChange::Keep => (Ttl::Keep, vec![b"KEEPTTL".to_vec()]),
        };
        let key = self.key;
        let propagate = frame(
            [&b"SET"[..], key, &stored]
                .into_iter()
                .chain(tail.iter().map(Vec::as_slice)),
        );
        if store.store_string(self.key, stored.into(), ttl).is_none() {
            store.notify(Classes::NEW, "new", self.key);
        }
        store.notify(Classes::STRING, event, self.key);
        match expiry {
            ExpiryChange::At { .. } => store.notify(Classes::GENERIC, "expire", self.key),
            ExpiryChange::Persist if has_expiry => {
                store.notify(Classes::GENERIC, "persist", self.key);
            }
            _ => {}
        }
        Ok((reply, Propagate::Frame(propagate)))
    }
}

/// `expiry` in Unix milliseconds, as `Store::expire_at` takes it.
fn unix_ms_i64(expiry: SystemTime) -> i64 {
    expiry.duration_since(UNIX_EPOCH).map_or(0, |since| {
        i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
    })
}

/// `GETEX key [EX seconds | PX milliseconds | EXAT unix-time-seconds |
/// PXAT unix-time-milliseconds | PERSIST]`, as Redis' `getexCommand`: the
/// value, and what to propagate, which is never the command as received.
/// With `delete_past`, as on a leader serving a client, an absolute time
/// that has passed deletes the key; a replica and the AOF load set it.
///
/// # Errors
/// As Redis, in its order: a syntax error, then `WRONGTYPE`, then an
/// invalid expire time. A missing key replies null before the time is
/// read.
pub(super) fn getex(
    store: &Store,
    args: &[Bytes],
    delete_past: bool,
) -> Result<(Option<Arc<[u8]>>, Propagate)> {
    let key = args.key(0)?;
    let options = StringOptions::parse(&args[1..], OptionsFor::GetEx, false)?;
    let Some(value) = store.get_string(key)? else {
        return Ok((None, Propagate::Nothing));
    };
    let now_ms = store.now_ms();
    let propagate = match options.expiry("getex", false, now_ms)? {
        Some(at)
            if delete_past
                && options.expire.is_some_and(|(kind, _)| !kind.relative())
                && at <= UNIX_EPOCH + Duration::from_millis(now_ms) =>
        {
            store.del(&[key]);
            Propagate::Frame(del_key_frame(key))
        }
        Some(at) => {
            store.expire_at(key, unix_ms_i64(at));
            Propagate::Frame(frame([&b"PEXPIREAT"[..], key, unix_ms(at).as_bytes()]))
        }
        None if options.persist && store.persist(key) => {
            Propagate::Frame(frame([&b"PERSIST"[..], key]))
        }
        None => Propagate::Nothing,
    };
    Ok((Some(value), propagate))
}

/// The options of `LCS key1 key2 [LEN] [IDX] [MINMATCHLEN len]
/// [WITHMATCHLEN]`.
#[derive(Debug, Default, PartialEq, Eq)]
struct LcsOptions {
    len: bool,
    idx: bool,
    with_match_len: bool,
    min_match_len: u64,
}

impl LcsOptions {
    fn parse(words: &[Bytes]) -> Result<Self> {
        let mut options = LcsOptions::default();
        let mut i = 0;
        while i < words.len() {
            let word = &words[i];
            if args::is_option(word, b"idx") {
                options.idx = true;
            } else if args::is_option(word, b"len") {
                options.len = true;
            } else if args::is_option(word, b"withmatchlen") {
                options.with_match_len = true;
            } else if args::is_option(word, b"minmatchlen") && i + 1 < words.len() {
                // As Redis, a negative length counts as 0.
                let n = args::integer_arg(&words[i + 1])?;
                options.min_match_len = u64::try_from(n).unwrap_or(0);
                i += 1;
            } else {
                bail!(RedisError::SyntaxError);
            }
            i += 1;
        }
        if options.len && options.idx {
            bail!("ERR If you want both the length and indexes, please just use IDX.");
        }
        Ok(options)
    }
}

/// Redis' error for an `LCS` table it cannot allocate.
const LCS_NO_MEMORY: &str = "ERR Insufficient memory, failed allocating transient memory for LCS";

/// `LCS`, as Redis' `lcsCommand`: the longest common subsequence of two
/// strings, its length, or with `IDX` the ranges that match. A missing key
/// counts as an empty string. `max_table` caps the bytes of the table it
/// builds, as Redis' `proto-max-bulk-len` does.
///
/// # Errors
/// As Redis, in its order: a key of another type, the options, then the
/// size of the table.
pub(super) fn lcs(store: &Store, args: &[Bytes], max_table: usize) -> Result<Value> {
    args.min_len(2)?;
    let string = |key: &Bytes| -> Result<Arc<[u8]>> {
        match store.get_string(args::arg_key(key)) {
            Ok(value) => Ok(value.unwrap_or_else(|| Arc::from(&b""[..]))),
            Err(_) => bail!("ERR The specified keys must contain string values"),
        }
    };
    // Both keys are looked up before either type is checked.
    let (a, b) = (string(&args[0]), string(&args[1]));
    let (a, b) = (a?, b?);
    let options = LcsOptions::parse(&args[2..])?;
    let too_long = usize::try_from(u32::MAX - 1).unwrap_or(usize::MAX);
    if a.len() >= too_long || b.len() >= too_long {
        bail!("ERR String too long for LCS");
    }
    let width = b.len() + 1;
    let cells = (a.len() + 1)
        .checked_mul(width)
        .ok_or_else(|| anyhow!(LCS_NO_MEMORY))?;
    if cells.saturating_mul(std::mem::size_of::<u32>()) > max_table {
        bail!("ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len");
    }
    // With an empty string the result is known: skip building the table.
    if a.is_empty() || b.is_empty() {
        return Ok(lcs_reply(&options, 0, Vec::new(), Vec::new()));
    }
    let mut table: Vec<u32> = Vec::new();
    table
        .try_reserve_exact(cells)
        .map_err(|_| anyhow!(LCS_NO_MEMORY))?;
    table.resize(cells, 0);
    // `table[i * width + j]` is the length of the LCS of `a[..i]` and `b[..j]`.
    for i in 1..=a.len() {
        for j in 1..=b.len() {
            table[i * width + j] = if a[i - 1] == b[j - 1] {
                table[(i - 1) * width + j - 1] + 1
            } else {
                table[(i - 1) * width + j].max(table[i * width + j - 1])
            };
        }
    }
    let total = i64::from(table[a.len() * width + b.len()]);
    if options.len {
        return Ok(Value::Integer(total));
    }
    let (common, matches) = lcs_walk(&a, &b, &table, &options);
    Ok(lcs_reply(&options, total, common, matches))
}

/// The `LCS` reply the options ask for: the length, the matches with `IDX`,
/// or the common subsequence.
fn lcs_reply(options: &LcsOptions, total: i64, common: Vec<u8>, matches: Vec<Value>) -> Value {
    if options.len {
        Value::Integer(total)
    } else if options.idx {
        Value::Map(vec![
            Value::Bulk("matches".into()),
            Value::Array(matches),
            Value::Bulk("len".into()),
            Value::Integer(total),
        ])
    } else {
        Value::BufBulk(common)
    }
}

/// Walk `table` back from its end, as Redis does: the common subsequence,
/// and the ranges that match, last first, as `IDX` replies them.
fn lcs_walk(a: &[u8], b: &[u8], table: &[u32], options: &LcsOptions) -> (Vec<u8>, Vec<Value>) {
    let width = b.len() + 1;
    let at = |i: usize, j: usize| table[i * width + j];
    let mut common = Vec::new();
    let mut matches = Vec::new();
    // The range being matched: where it starts and ends in `a`, then in `b`.
    let mut range: Option<(usize, usize, usize, usize)> = None;
    let int = |n: usize| Value::Integer(i64::try_from(n).unwrap_or(i64::MAX));
    let (mut i, mut j) = (a.len(), b.len());
    while i > 0 && j > 0 {
        let mut emit = false;
        if a[i - 1] == b[j - 1] {
            common.push(a[i - 1]);
            match &mut range {
                None => range = Some((i - 1, i - 1, j - 1, j - 1)),
                // Extend the range back while the match is contiguous.
                Some((a_start, _, b_start, _)) if *a_start == i && *b_start == j => {
                    *a_start -= 1;
                    *b_start -= 1;
                }
                Some(_) => emit = true,
            }
            // At the first byte of either string the walk ends, so emit.
            if range.is_some_and(|(a_start, _, b_start, _)| a_start == 0 || b_start == 0) {
                emit = true;
            }
            i -= 1;
            j -= 1;
        } else {
            if at(i - 1, j) > at(i, j - 1) {
                i -= 1;
            } else {
                j -= 1;
            }
            emit = range.is_some();
        }
        if !emit {
            continue;
        }
        if let Some((a_start, a_end, b_start, b_end)) = range.take() {
            let len = a_end - a_start + 1;
            if options.idx && u64::try_from(len).unwrap_or(u64::MAX) >= options.min_match_len {
                let mut entry = vec![
                    Value::Array(vec![int(a_start), int(a_end)]),
                    Value::Array(vec![int(b_start), int(b_end)]),
                ];
                if options.with_match_len {
                    entry.push(int(len));
                }
                matches.push(Value::Array(entry));
            }
        }
    }
    common.reverse();
    (common, matches)
}

/// The part of `value` from `start` to `end`, both included, counted from
/// its end if negative, as Redis' `getrangeCommand`.
fn substring(value: &[u8], start: i64, end: i64) -> &[u8] {
    let len = i64::try_from(value.len()).unwrap_or(i64::MAX);
    if start < 0 && end < 0 && start > end {
        return &[];
    }
    let start = if start < 0 { start + len } else { start }.max(0);
    let end = if end < 0 { end + len } else { end }.max(0).min(len - 1);
    if start > end || len == 0 {
        return &[];
    }
    // Both are within the value now.
    let (start, end) = (
        usize::try_from(start).unwrap_or(0),
        usize::try_from(end).unwrap_or(0),
    );
    &value[start..=end]
}

/// `MGET key [key ...]`: each value, any other type reading as missing.
fn mget(store: &Store, args: &[Bytes]) -> Result<Value> {
    args.iter()
        .map(|key| {
            let key = args::arg_key(key);
            Ok(match store.get_string(key) {
                Ok(Some(value)) => Value::BufBulk(value.to_vec()),
                _ => Value::Null,
            })
        })
        .collect::<Result<Vec<_>>>()
        .map(Value::Array)
}

/// A stored string as a reply, or a null reply if missing.
fn bulk_or_null(value: Option<Arc<[u8]>>) -> Response {
    match value {
        Some(value) => Response::Bulk(value),
        None => Value::Null.into(),
    }
}

impl Server {
    /// The longest string a client's write may make, as Redis'
    /// `proto-max-bulk-len`.
    fn max_string_len(&self) -> usize {
        self.config.live.max_bulk_len()
    }

    /// Run a string command.
    fn handle_string_command(
        &self,
        command: Command,
        request: &Request,
    ) -> Result<(Response, Propagate)> {
        let args = request.args();
        let store = self.store();
        match command {
            Command::Set | Command::SetNx | Command::SetEx | Command::PSetEx | Command::GetSet => {
                self.handle_set(command, request)
            }
            Command::MSet | Command::MSetNx => {
                let nx = command == Command::MSetNx;
                mset(store, args, nx).map(|set| match (nx, set) {
                    (false, _) => (Response::Static(b"+OK\r\n"), Propagate::AsReceived),
                    (true, true) => (Value::Integer(1).into(), Propagate::AsReceived),
                    (true, false) => (Value::Integer(0).into(), Propagate::Nothing),
                })
            }
            Command::MSetEx => MSetEx::parse(args, false).and_then(|msetex| {
                Ok(match msetex.run(store, false)? {
                    Some(ttl) => (Value::Integer(1).into(), msetex.propagate(request, ttl)),
                    None => (Value::Integer(0).into(), Propagate::Nothing),
                })
            }),
            Command::Incr | Command::Decr | Command::IncrBy | Command::DecrBy => {
                incr_decr(store, command, args, false)
                    .map(|n| (Value::Integer(n).into(), Propagate::AsReceived))
            }
            Command::Append => args.key(0).and_then(|key| {
                let len = store.append(key, &args[1], Some(self.max_string_len()))?;
                Ok((
                    Value::Integer(i64::try_from(len)?).into(),
                    Propagate::AsReceived,
                ))
            }),
            Command::SetRange => {
                set_range(store, args, Some(self.max_string_len())).map(|(len, wrote)| {
                    let propagate = if wrote {
                        Propagate::AsReceived
                    } else {
                        Propagate::Nothing
                    };
                    (Value::Integer(len).into(), propagate)
                })
            }
            Command::GetDel => args.key(0).and_then(|key| {
                let value = store.get_string(key)?;
                let propagate = if value.is_some() && store.del(&[key]) > 0 {
                    Propagate::Frame(del_key_frame(key))
                } else {
                    Propagate::Nothing
                };
                Ok((bulk_or_null(value), propagate))
            }),
            Command::GetEx => {
                let leader = self.config.role.is_leader();
                getex(store, args, leader)
                    .map(|(value, propagate)| (bulk_or_null(value), propagate))
            }
            Command::IncrByFloat => incr_by_float(store, args)
                .map(|(value, propagate)| (Response::Bulk(value), propagate)),
            Command::IncrEx => {
                let leader = self.config.role.is_leader();
                IncrEx::parse(args, store.now_ms())
                    .and_then(|increx| increx.run(store, leader))
                    .map(|(reply, propagate)| (reply.into(), propagate))
            }
            Command::Lcs => lcs(store, args, self.max_string_len())
                .map(|reply| (reply.into(), Propagate::Nothing)),
            Command::DelEx => delex(store, args).map(|deleted| {
                let propagate = match (deleted, args.len()) {
                    (false, _) => Propagate::Nothing,
                    // Without a condition, it runs as `DEL`, sent as is.
                    (true, 1) => Propagate::AsReceived,
                    (true, _) => Propagate::Frame(del_key_frame(&args[0])),
                };
                (Value::Integer(i64::from(deleted)).into(), propagate)
            }),
            Command::Digest => args.key(0).and_then(|key| {
                let value = store.get_string(key)?;
                let reply = match value {
                    Some(value) => Value::Bulk(digest(&value)),
                    None => Value::Null,
                };
                Ok((reply.into(), Propagate::Nothing))
            }),
            Command::GetRange | Command::SubStr => self
                .handle_getrange(args)
                .map(|reply| (reply, Propagate::Nothing)),
            Command::MGet => mget(store, args).map(|reply| (reply.into(), Propagate::Nothing)),
            Command::StrLen => args.key(0).and_then(|key| {
                let len = store.with_string(key, |value| value.map_or(0, |v| v.len()))?;
                Ok((
                    Value::Integer(i64::try_from(len)?).into(),
                    Propagate::Nothing,
                ))
            }),
            _ => bail!("not a string command: {command}"),
        }
    }

    /// `SET`, `SETNX`, `SETEX`, `PSETEX` or `GETSET`.
    fn handle_set(&self, command: Command, request: &Request) -> Result<(Response, Propagate)> {
        let mut set = SetCommand::parse(command, request.args(), false)?;
        if command == Command::Set {
            set.copied = request.take_value();
        }
        // So a batch holds no more in replaced values than in copies.
        let holdable = set.copied.as_ref().map_or(0, |value| value.len());
        let leader = self.config.role.is_leader();
        let (old, outcome) = set.run(self.store(), leader, false)?;
        if let Some(replaced) = set.replaced.take().filter(|old| old.len() <= holdable) {
            request.drop_with(replaced);
        }
        let propagate = set.propagate(request, &outcome);
        // With `GET`, the old value is the only reply, whatever was done.
        let reply = match (command, &outcome) {
            _ if set.options.get => bulk_or_null(old),
            (Command::SetNx, SetOutcome::Aborted) => Value::Integer(0).into(),
            (Command::SetNx, _) => Value::Integer(1).into(),
            (_, SetOutcome::Aborted) => Value::Null.into(),
            _ => Response::Static(b"+OK\r\n"),
        };
        Ok((reply, propagate))
    }

    /// `GETRANGE key start end`, or the deprecated `SUBSTR`.
    fn handle_getrange(&self, args: &[Bytes]) -> Result<Response> {
        let key = args.key(0)?;
        let start = args::integer_arg(&args[1])?;
        let end = args::integer_arg(&args[2])?;
        let part = self.store().with_string(key, |value| {
            value.map(|value| substring(value, start, end).to_vec())
        })?;
        Ok(Value::BufBulk(part.unwrap_or_default()).into())
    }

    /// Run a command of Redis' `string` group.
    pub(super) fn string_command(
        &mut self,
        command: StringCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            StringCommand::Get => self.handle_get(args)?,
            StringCommand::Append
            | StringCommand::Decr
            | StringCommand::DecrBy
            | StringCommand::DelEx
            | StringCommand::Digest
            | StringCommand::GetDel
            | StringCommand::GetEx
            | StringCommand::GetRange
            | StringCommand::GetSet
            | StringCommand::Incr
            | StringCommand::IncrBy
            | StringCommand::IncrByFloat
            | StringCommand::IncrEx
            | StringCommand::Lcs
            | StringCommand::MGet
            | StringCommand::MSet
            | StringCommand::MSetEx
            | StringCommand::MSetNx
            | StringCommand::PSetEx
            | StringCommand::Set
            | StringCommand::SetEx
            | StringCommand::SetNx
            | StringCommand::SetRange
            | StringCommand::StrLen
            | StringCommand::SubStr => {
                let (reply, sent) = self.handle_string_command(call.command, call.request)?;
                call.propagate = sent.resolve(call.propagate.take());
                // A write that changed nothing still replies with what
                // it read, such as `SET ... NX GET`, so with
                // `appendfsync always` it waits for the AOF as a read.
                if call.propagate.is_none() && self.aof_always().is_some() {
                    self.await_logged_writes();
                }
                reply
            }
        })
    }

    // GET key
    fn handle_get(&self, args: &[Bytes]) -> Result<Response> {
        let key = args.key(0)?;
        self.store().with_string(key, |rec| match rec {
            // Shares the stored value: the guard is held only for a refcount increment.
            Some(value) => Response::Bulk(Arc::clone(value)),
            None => Value::Null.into(),
        })
    }
}

/// Apply a string write from the AOF or the leader, in the forms a leader
/// propagates. Returns `None` for any other command.
pub(super) fn replay_string_write(
    store: &Store,
    command: Command,
    args: &[Bytes],
) -> Option<Result<()>> {
    let result = match command {
        Command::Set | Command::SetNx | Command::SetEx | Command::PSetEx | Command::GetSet => {
            SetCommand::parse(command, args, true).and_then(|set| set.replay(store))
        }
        Command::MSet | Command::MSetNx => mset(store, args, command == Command::MSetNx).map(drop),
        Command::MSetEx => MSetEx::parse(args, true).and_then(|msetex| msetex.replay(store)),
        Command::Incr | Command::Decr | Command::IncrBy | Command::DecrBy => {
            incr_decr(store, command, args, true).map(drop)
        }
        Command::Append => args
            .key(0)
            .and_then(|key| {
                store.append(key, args.get(1).ok_or(RedisError::InvalidArgument)?, None)
            })
            .map(drop),
        Command::SetRange => set_range(store, args, None).map(drop),
        Command::GetDel => args.key(0).map(|key| {
            store.del(&[key]);
        }),
        Command::DelEx => delex(store, args).map(drop),
        // Never propagated as received, but Redis runs it from an AOF.
        Command::GetEx => getex(store, args, false).map(drop),
        Command::IncrByFloat => incr_by_float(store, args).map(drop),
        Command::IncrEx => IncrEx::parse(args, store.now_ms())
            .and_then(|increx| increx.run(store, false).map(drop)),
        _ => return None,
    };
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::super::super::request;
    use super::*;

    fn now() -> u64 {
        Store::clock_ms().get()
    }

    fn words(parts: &[&'static str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|part| Bytes::from_static(part.as_bytes()))
            .collect()
    }

    fn parse(parts: &[&'static str]) -> Result<StringOptions<'static>> {
        let words = Box::leak(words(parts).into_boxed_slice());
        StringOptions::parse(words, OptionsFor::Set, false)
    }

    #[test]
    fn options_parse_as_redis() {
        let options = parse(&["nx", "GET", "ex", "10"]).unwrap();
        assert_eq!(options.condition, Some(Condition::Nx));
        assert!(options.get);
        assert_eq!(options.expire, Some((ExpireKind::Ex, &b"10"[..])));
        // The same option may repeat; the last counts.
        let options = parse(&["EX", "1", "EX", "2", "IFEQ", "a", "IFEQ", "b"]).unwrap();
        assert_eq!(options.expire, Some((ExpireKind::Ex, &b"2"[..])));
        assert_eq!(options.condition, Some(Condition::IfEq(b"b")));
        // Options that exclude each other, or lack their value, do not.
        for bad in [
            &["NX", "XX"][..],
            &["EX", "1", "PX", "2"],
            &["KEEPTTL", "EX", "1"],
            &["PXAT", "1", "KEEPTTL"],
            &["IFEQ", "a", "IFNE", "b"],
            &["NX", "IFDEQ", "0123456789abcdef"],
            &["EX"],
            &["IFEQ"],
            &["foo"],
        ] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
        // A NUL ends an option's name, as `strcasecmp` reads it.
        assert_eq!(parse(&["nx\0junk"]).unwrap().condition, Some(Condition::Nx));
    }

    #[test]
    fn msetex_takes_no_get_or_value_conditions() {
        for bad in [&["GET"][..], &["IFEQ", "a"]] {
            let words = words(bad);
            assert!(StringOptions::parse(&words, OptionsFor::MSetEx, false).is_err());
        }
        let words = words(&["XX", "KEEPTTL"]);
        let options = StringOptions::parse(&words, OptionsFor::MSetEx, false).unwrap();
        assert_eq!(options.condition, Some(Condition::Xx));
        assert!(options.keep_ttl);
    }

    #[test]
    fn lenient_parse_stops_after_the_first_option() {
        let words = words(&["PX", "100", "junk", "more"]);
        let options = StringOptions::parse(&words, OptionsFor::Set, true).unwrap();
        assert_eq!(options.expire, Some((ExpireKind::Px, &b"100"[..])));
        let words = super::tests::words(&["junk"]);
        assert!(StringOptions::parse(&words, OptionsFor::Set, true).is_err());
    }

    #[test]
    fn expire_times_are_checked_as_redis_does() {
        let error = |kind, word: &str| {
            expire_time(kind, word.as_bytes(), "set", false, now())
                .unwrap_err()
                .to_string()
        };
        assert_eq!(
            error(ExpireKind::Ex, "0"),
            "ERR invalid expire time in 'set' command"
        );
        assert_eq!(
            error(ExpireKind::Px, "-1"),
            "ERR invalid expire time in 'set' command"
        );
        assert_eq!(
            error(ExpireKind::Ex, "9223372036854776"),
            "ERR invalid expire time in 'set' command"
        );
        // Fits once multiplied, but not once now is added.
        assert_eq!(
            error(ExpireKind::Ex, "9223372036854775"),
            "ERR invalid expire time in 'set' command"
        );
        assert_eq!(
            error(ExpireKind::Ex, "+5"),
            "ERR value is not an integer or out of range"
        );
        assert_eq!(
            error(ExpireKind::Ex, "1.5"),
            "ERR value is not an integer or out of range"
        );
        let at = expire_time(ExpireKind::ExAt, b"10", "set", false, now()).unwrap();
        assert_eq!(at, UNIX_EPOCH + Duration::from_secs(10));
        let at = expire_time(ExpireKind::PxAt, b"10", "set", false, now()).unwrap();
        assert_eq!(at, UNIX_EPOCH + Duration::from_millis(10));
        // Older versions relayed what `str::parse` takes.
        assert!(expire_time(ExpireKind::PxAt, b"+10", "set", true, now()).is_ok());
    }

    #[test]
    fn digests_are_xxh3_in_hex() {
        // As Redis 8.12 replies to `SET k v` then `DIGEST k`.
        assert_eq!(digest(b"v"), "f7042be43fb80714");
        assert_eq!(digest(b"").len(), DIGEST_HEX_LENGTH);
        assert!(Condition::IfDeq(b"F7042BE43FB80714").holds(b"v").unwrap());
        assert!(!Condition::IfDne(b"f7042be43fb80714").holds(b"v").unwrap());
        assert_eq!(
            Condition::IfDeq(b"abc")
                .holds(b"v")
                .unwrap_err()
                .to_string(),
            "ERR must be exactly 16 hexadecimal characters"
        );
    }

    #[test]
    fn substring_counts_from_either_end() {
        let value = b"Hello World";
        assert_eq!(substring(value, 0, 4), b"Hello");
        assert_eq!(substring(value, -5, -1), b"World");
        assert_eq!(substring(value, -1, -5), b"");
        assert_eq!(substring(value, 5, 3), b"");
        assert_eq!(substring(value, 0, -100), b"H");
        assert_eq!(substring(value, -100, 100), value);
        assert_eq!(substring(b"", 0, -1), b"");
        assert_eq!(substring(value, i64::MIN, i64::MAX), value);
    }

    #[test]
    fn without_get_keeps_option_values() {
        let raw = frame(["set", "k", "v", "GET", "IFEQ", "get", "get"].map(str::as_bytes));
        let mut requests = Vec::new();
        request::split_requests(&mut bytes::BytesMut::from(&raw[..]), &mut requests).unwrap();
        let request = requests.pop().unwrap();
        assert_eq!(
            without_get(&request),
            frame([&b"set"[..], b"k", b"v", b"IFEQ", b"get"])
        );
    }

    /// Relative expiries count from the command time, not the clock.
    #[test]
    fn relative_expiries_count_from_the_command_time() {
        let store = Store::default();
        let at = 1_000_000;
        store.set_command_time(std::num::NonZeroU64::new(at));
        let args = words(&["k", "v", "EX", "100"]);
        let mut set = SetCommand::parse(Command::Set, &args, false).unwrap();
        set.run(&store, true, false).unwrap();
        assert_eq!(store.expiry(b"k"), Some(Some(at + 100_000)));
        let args = words(&["1", "m", "v", "PX", "500"]);
        let msetex = MSetEx::parse(&args, false).unwrap();
        msetex.run(&store, false).unwrap();
        assert_eq!(store.expiry(b"m"), Some(Some(at + 500)));
        store.set_command_time(None);
    }

    /// Replay skips the arity check, so a short write is an error, not a
    /// panic.
    #[test]
    fn replay_refuses_short_writes() {
        let store = Store::default();
        for command in [
            Command::Set,
            Command::SetNx,
            Command::SetEx,
            Command::PSetEx,
            Command::GetSet,
            Command::MSet,
            Command::MSetNx,
            Command::MSetEx,
            Command::Incr,
            Command::Decr,
            Command::IncrBy,
            Command::DecrBy,
            Command::Append,
            Command::SetRange,
            Command::GetDel,
            Command::DelEx,
        ] {
            // Some of these are whole writes, so only check none panics.
            for args in [&[][..], &["k"], &["k", "1"]] {
                assert!(replay_string_write(&store, command, &words(args)).is_some());
            }
        }
        for (command, args) in [
            (Command::SetRange, &["k", "1"][..]),
            (Command::MSet, &[]),
            (Command::MSetNx, &[]),
            (Command::MSet, &["k"]),
        ] {
            let result = replay_string_write(&store, command, &words(args)).unwrap();
            assert!(result.is_err(), "{command} {args:?}");
        }
    }
}
