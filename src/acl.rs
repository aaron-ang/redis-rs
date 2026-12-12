//! ACL users, their rules, and the checks a command must pass to run, as
//! Redis 8.12's `acl.c` has them.
//!
//! A user has a root selector and any number of others, each with the
//! commands, keys and channels it allows. A command runs if any selector
//! allows it whole. Commands are known by their place in Redis' full
//! command table (see [`acl_commands`]), so rules may name a command or
//! subcommand this server lacks, as they may in Redis.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::rc::Rc;
use std::sync::LazyLock;

use sha2::{Digest, Sha256};

use crate::commands::acl_commands;
use crate::pattern::string_match;

/// Redis' ACL categories, in its order, which `ACL CAT` lists.
pub(crate) const CATEGORIES: &[&str] = &[
    "keyspace",
    "read",
    "write",
    "set",
    "sortedset",
    "list",
    "hash",
    "string",
    "array",
    "bitmap",
    "hyperloglog",
    "geo",
    "stream",
    "pubsub",
    "admin",
    "fast",
    "slow",
    "blocking",
    "dangerous",
    "connection",
    "transaction",
    "scripting",
];

/// A key pattern's permission to read keys, as Redis' `ACL_READ_PERMISSION`.
pub(crate) const READ: u8 = 1;
/// A key pattern's permission to write keys.
pub(crate) const WRITE: u8 = 2;
const READ_WRITE: u8 = READ | WRITE;

/// How many entries of the ACL log are kept by default, as Redis'
/// `acllog-max-len`.
pub(crate) const DEFAULT_LOG_MAX_LEN: usize = 128;

/// Entries alike within this many milliseconds are counted as one, as
/// Redis' `ACL_LOG_GROUPING_MAX_TIME_DELTA`.
const LOG_GROUPING_MS: u64 = 60_000;

/// The place of the command or subcommand named `name`, in any case, as
/// `get` or `config|get`, in Redis' command table, as `ACLLookupCommand`.
#[must_use]
pub(crate) fn command_index(name: &[u8]) -> Option<usize> {
    let name = std::str::from_utf8(name).ok()?.to_ascii_lowercase();
    acl_commands()
        .binary_search_by(|(entry, _)| (*entry).cmp(name.as_str()))
        .ok()
}

/// The places of each command's subcommands, by the command's place.
static SUBCOMMANDS: LazyLock<Vec<Vec<usize>>> = LazyLock::new(|| {
    let table = acl_commands();
    let mut subs = vec![Vec::new(); table.len()];
    for (i, (name, _)) in table.iter().enumerate() {
        if let Some((parent, _)) = name.split_once('|') {
            if let Some(parent) = command_index(parent.as_bytes()) {
                subs[parent].push(i);
            }
        }
    }
    subs
});

/// The bit past every command's: set by `+@all`, it lets a selector run
/// commands Redis may add later, and is how `-@all` and `+@all` describe.
fn future_bit() -> usize {
    acl_commands().len()
}

/// The words of the command bitmap.
fn bitmap_words() -> usize {
    future_bit() / 64 + 1
}

/// Why a rule was refused, as the `errno` Redis' `ACLSetUser` sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RuleError {
    /// `EINVAL`.
    Syntax,
    /// `ENOENT`.
    UnknownName,
    /// `EEXIST`.
    KeyAfterAll,
    /// `EISDIR`.
    ChannelAfterAll,
    /// `ENODEV`.
    NoSuchPassword,
    /// `EBADMSG`.
    BadHash,
    /// `ECHILD`.
    SubcommandFirstArg,
}

impl RuleError {
    /// Redis' text for the error, as `ACLSetUserStringError`.
    #[must_use]
    pub(crate) fn message(self) -> &'static str {
        match self {
            RuleError::Syntax => "Syntax error",
            RuleError::UnknownName => "Unknown command or category name in ACL",
            RuleError::KeyAfterAll => {
                "Adding a pattern after the * pattern (or the 'allkeys' flag) is not valid \
                 and does not have any effect. Try 'resetkeys' to start with an empty list of \
                 patterns"
            }
            RuleError::ChannelAfterAll => {
                "Adding a pattern after the * pattern (or the 'allchannels' flag) is not valid \
                 and does not have any effect. Try 'resetchannels' to start with an empty list \
                 of channels"
            }
            RuleError::NoSuchPassword => {
                "The password you are trying to remove from the user does not exist"
            }
            RuleError::BadHash => {
                "The password hash must be exactly 64 characters and contain only lowercase \
                 hexadecimal characters"
            }
            RuleError::SubcommandFirstArg => "Allowing first-arg of a subcommand is not supported",
        }
    }
}

/// Whether the text has white space or a NUL, which Redis refuses in
/// user names and patterns, as `ACLStringHasSpaces`.
#[must_use]
pub(crate) fn has_spaces(text: &[u8]) -> bool {
    text.iter()
        .any(|&b| matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c | 0))
}

/// The SHA-256 of a password, in lowercase hex, as Redis stores it.
#[must_use]
pub(crate) fn hash_password(password: &[u8]) -> String {
    format!("{:x}", Sha256::digest(password))
}

/// A key pattern and what it lets a command do with the keys it matches.
#[derive(Clone, Debug, PartialEq, Eq)]
struct KeyPattern {
    pattern: Vec<u8>,
    flags: u8,
}

impl KeyPattern {
    /// The rule that adds it, as Redis' `sdsCatPatternString`.
    fn describe(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(match self.flags {
            READ => b"%R~",
            WRITE => b"%W~",
            _ => b"~",
        });
        out.extend_from_slice(&self.pattern);
    }
}

/// What one selector of a user allows, as Redis' `aclSelector`.
#[derive(Clone, Debug)]
#[allow(clippy::struct_excessive_bools)] // Redis' independent selector flags.
struct Selector {
    /// The user's own permissions, outside any parentheses.
    root: bool,
    allkeys: bool,
    allchannels: bool,
    allcommands: bool,
    /// A bit per command of [`acl_commands`], and the future bit.
    allowed: Vec<u64>,
    /// The first arguments allowed of commands otherwise not, by command.
    firstargs: BTreeMap<usize, Vec<Vec<u8>>>,
    patterns: Vec<KeyPattern>,
    channels: Vec<Vec<u8>>,
    /// The command rules, in order, to describe the bitmap with.
    rules: String,
}

impl Selector {
    fn new(root: bool) -> Self {
        Selector {
            root,
            allkeys: false,
            allchannels: false,
            allcommands: false,
            allowed: vec![0; bitmap_words()],
            firstargs: BTreeMap::new(),
            patterns: Vec::new(),
            channels: Vec::new(),
            rules: String::new(),
        }
    }

    fn bit(&self, i: usize) -> bool {
        self.allowed[i / 64] & (1 << (i % 64)) != 0
    }

    /// As Redis' `ACLSetSelectorCommandBit`: clearing a bit means the
    /// selector no longer allows every command.
    fn set_bit(&mut self, i: usize, value: bool) {
        if value {
            self.allowed[i / 64] |= 1 << (i % 64);
        } else {
            self.allowed[i / 64] &= !(1 << (i % 64));
            self.allcommands = false;
        }
    }

    /// Allow or block a command, and with it its subcommands, as Redis'
    /// `ACLChangeSelectorPerm`.
    fn change_perm(&mut self, i: usize, allow: bool) {
        self.set_bit(i, allow);
        self.firstargs.remove(&i);
        for &sub in &SUBCOMMANDS[i] {
            self.set_bit(sub, allow);
        }
    }

    /// Keep `rule` last among the command rules, dropping one it replaces,
    /// and those of the subcommands of the command it names, as Redis'
    /// `ACLUpdateCommandRules`.
    fn update_rules(&mut self, rule: &str, allow: bool) {
        let rule = rule.to_ascii_lowercase();
        let kept: Vec<&str> = self
            .rules
            .split(' ')
            .filter(|existing| !existing.is_empty())
            .filter(|existing| {
                let name = &existing[1..];
                !(name == rule
                    || (name.len() > rule.len()
                        && name.starts_with(rule.as_str())
                        && name.as_bytes()[rule.len()] == b'|'))
            })
            .collect();
        let mut rules = kept.join(" ");
        if !rules.is_empty() {
            rules.push(' ');
        }
        rules.push(if allow { '+' } else { '-' });
        rules.push_str(&rule);
        self.rules = rules;
    }

    /// Apply one rule, as Redis' `ACLSetSelector`.
    fn apply(&mut self, op: &[u8]) -> Result<(), RuleError> {
        let is = |word: &str| op.eq_ignore_ascii_case(word.as_bytes());
        if is("allkeys") || is("~*") {
            self.allkeys = true;
            self.patterns.clear();
        } else if is("resetkeys") {
            self.allkeys = false;
            self.patterns.clear();
        } else if is("allchannels") || is("&*") {
            self.allchannels = true;
            self.channels.clear();
        } else if is("resetchannels") {
            self.allchannels = false;
            self.channels.clear();
        } else if is("allcommands") || is("+@all") {
            self.allowed.fill(u64::MAX);
            self.allcommands = true;
            self.rules.clear();
            self.firstargs.clear();
        } else if is("nocommands") || is("-@all") {
            self.allowed.fill(0);
            self.allcommands = false;
            self.rules.clear();
            self.firstargs.clear();
        } else if op.first().is_some_and(|&b| b == b'~' || b == b'%') {
            self.add_key_pattern(op)?;
        } else if op.first() == Some(&b'&') {
            if self.allchannels {
                return Err(RuleError::ChannelAfterAll);
            }
            let pattern = &op[1..];
            if has_spaces(pattern) {
                return Err(RuleError::Syntax);
            }
            if !self.channels.iter().any(|c| c == pattern) {
                self.channels.push(pattern.to_vec());
            }
            self.allchannels = false;
        } else if op.first() == Some(&b'+') && op.get(1) != Some(&b'@') {
            self.allow_command(&op[1..])?;
        } else if op.first() == Some(&b'-') && op.get(1) != Some(&b'@') {
            let i = command_index(&op[1..]).ok_or(RuleError::UnknownName)?;
            self.change_perm(i, false);
            self.update_rules(acl_commands()[i].0, false);
        } else if matches!(op.first(), Some(b'+' | b'-')) {
            let allow = op[0] == b'+';
            let name = &op[2..];
            let category = CATEGORIES
                .iter()
                .find(|c| name.eq_ignore_ascii_case(c.as_bytes()))
                .ok_or(RuleError::UnknownName)?;
            self.update_rules(&format!("@{category}"), allow);
            for (i, (_, categories)) in acl_commands().iter().enumerate() {
                if categories.contains(category) {
                    self.change_perm(i, allow);
                }
            }
        } else {
            return Err(RuleError::Syntax);
        }
        Ok(())
    }

    /// `~pattern`, `%R~pattern`, `%W~pattern` or `%RW~pattern`.
    fn add_key_pattern(&mut self, op: &[u8]) -> Result<(), RuleError> {
        if self.allkeys {
            return Err(RuleError::KeyAfterAll);
        }
        let mut flags = 0;
        let mut offset = 1;
        if op[0] == b'%' {
            let mut ok = true;
            while offset < op.len() {
                let c = op[offset];
                if c.eq_ignore_ascii_case(&b'r') && flags & READ == 0 {
                    flags |= READ;
                } else if c.eq_ignore_ascii_case(&b'w') && flags & WRITE == 0 {
                    flags |= WRITE;
                } else if c == b'~' {
                    offset += 1;
                    break;
                } else {
                    ok = false;
                    break;
                }
                offset += 1;
            }
            if flags == 0 || !ok {
                return Err(RuleError::Syntax);
            }
        } else {
            flags = READ_WRITE;
        }
        let pattern = &op[offset.min(op.len())..];
        if has_spaces(pattern) {
            return Err(RuleError::Syntax);
        }
        match self.patterns.iter_mut().find(|p| p.pattern == pattern) {
            Some(existing) => existing.flags |= flags,
            None => self.patterns.push(KeyPattern {
                pattern: pattern.to_vec(),
                flags,
            }),
        }
        self.allkeys = false;
        Ok(())
    }

    /// `+command`, `+command|subcommand` or `+command|first-arg`.
    fn allow_command(&mut self, name: &[u8]) -> Result<(), RuleError> {
        let Some(bar) = name.iter().rposition(|&b| b == b'|') else {
            let i = command_index(name).ok_or(RuleError::UnknownName)?;
            self.change_perm(i, true);
            self.update_rules(acl_commands()[i].0, true);
            return Ok(());
        };
        let (base, sub) = (&name[..bar], &name[bar + 1..]);
        let i = command_index(base).ok_or(RuleError::UnknownName)?;
        if acl_commands()[i].0.contains('|') {
            return Err(RuleError::SubcommandFirstArg);
        }
        if sub.is_empty() {
            return Err(RuleError::Syntax);
        }
        if SUBCOMMANDS[i].is_empty() {
            // As Redis allows `SELECT 0` alone with `+select|0`.
            let firstargs = self.firstargs.entry(i).or_default();
            if !firstargs.iter().any(|arg| arg.eq_ignore_ascii_case(sub)) {
                firstargs.push(sub.to_vec());
            }
        } else {
            let sub = command_index(name).ok_or(RuleError::UnknownName)?;
            self.change_perm(sub, true);
        }
        self.update_rules(&String::from_utf8_lossy(name), true);
        Ok(())
    }

    /// The command rules that make its bitmap, as Redis'
    /// `ACLDescribeSelectorCommandRules`.
    fn describe_commands(&self) -> String {
        let mut out = String::from(if self.bit(future_bit()) {
            "+@all"
        } else {
            "-@all"
        });
        if !self.rules.is_empty() {
            out.push(' ');
            out.push_str(&self.rules);
        }
        out
    }

    /// The key patterns, as `ACL GETUSER` shows them.
    fn describe_keys(&self) -> Vec<u8> {
        if self.allkeys {
            return b"~*".to_vec();
        }
        let mut out = Vec::new();
        for (i, pattern) in self.patterns.iter().enumerate() {
            if i > 0 {
                out.push(b' ');
            }
            pattern.describe(&mut out);
        }
        out
    }

    /// The channel patterns, as `ACL GETUSER` shows them.
    fn describe_channels(&self) -> Vec<u8> {
        if self.allchannels {
            return b"&*".to_vec();
        }
        let mut out = Vec::new();
        for (i, channel) in self.channels.iter().enumerate() {
            if i > 0 {
                out.push(b' ');
            }
            out.push(b'&');
            out.extend_from_slice(channel);
        }
        out
    }

    /// The rules that make the selector, as Redis' `ACLDescribeSelector`.
    fn describe(&self, out: &mut Vec<u8>) {
        if self.allkeys {
            out.extend_from_slice(b"~* ");
        } else {
            for pattern in &self.patterns {
                pattern.describe(out);
                out.push(b' ');
            }
        }
        if self.allchannels {
            out.extend_from_slice(b"&* ");
        } else {
            out.extend_from_slice(b"resetchannels ");
            for channel in &self.channels {
                out.push(b'&');
                out.extend_from_slice(channel);
                out.push(b' ');
            }
        }
        out.extend_from_slice(self.describe_commands().as_bytes());
    }

    /// Whether the selector allows the command, as Redis'
    /// `ACLSelectorCheckCmd`.
    fn check(&self, access: &Access) -> Result<(), Denial> {
        if !self.allcommands && !access.no_auth {
            let allowed = access.index.is_some_and(|i| {
                self.bit(i)
                    || access.firstarg.is_some_and(|arg| {
                        self.firstargs
                            .get(&i)
                            .is_some_and(|args| args.iter().any(|a| a.eq_ignore_ascii_case(arg)))
                    })
            });
            if !allowed {
                return Err(Denial {
                    reason: Reason::Command,
                    pos: 0,
                });
            }
        }
        if !self.allkeys {
            for key in &access.keys {
                if !self.key_allowed(key.name, key.flags) {
                    return Err(Denial {
                        reason: Reason::Key,
                        pos: key.pos,
                    });
                }
            }
        }
        if !self.allchannels {
            for channel in &access.channels {
                if !channel_allowed(&self.channels, channel.name, channel.pattern) {
                    return Err(Denial {
                        reason: Reason::Channel,
                        pos: channel.pos,
                    });
                }
            }
        }
        Ok(())
    }

    /// Whether a key may be used as `flags` ask, as Redis'
    /// `ACLSelectorCheckKey`.
    fn key_allowed(&self, key: &[u8], flags: u8) -> bool {
        self.allkeys
            || self
                .patterns
                .iter()
                .any(|p| p.flags & flags == flags && string_match(&p.pattern, key, false))
    }
}

/// Whether a channel is among the patterns, as Redis'
/// `ACLCheckChannelAgainstList`: a channel is matched against each, but a
/// pattern a client subscribes to only by its text.
fn channel_allowed(patterns: &[Vec<u8>], channel: &[u8], is_pattern: bool) -> bool {
    patterns.iter().any(|p| {
        if is_pattern {
            p == channel
        } else {
            string_match(p, channel, false)
        }
    })
}

/// Why a command was refused. Ordered as Redis picks the one to report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Reason {
    Command,
    Key,
    Channel,
}

/// A refusal, with the word of the command it is for: 0 for the command
/// itself, or the key or channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Denial {
    pub reason: Reason,
    pub pos: usize,
}

/// A key a command uses, at word `pos`, and how: [`READ`], [`WRITE`] or
/// both, or neither.
pub(crate) struct KeyAccess<'a> {
    pub pos: usize,
    pub name: &'a [u8],
    pub flags: u8,
}

/// A channel a command publishes or subscribes to, at word `pos`, or a
/// pattern it subscribes to.
pub(crate) struct ChannelAccess<'a> {
    pub pos: usize,
    pub name: &'a [u8],
    pub pattern: bool,
}

/// What a command would do, for the checks.
pub(crate) struct Access<'a> {
    /// The command's place in [`acl_commands`].
    pub index: Option<usize>,
    /// The command runs before a client authenticates, so needs no
    /// permission, as Redis' `CMD_NO_AUTH`.
    pub no_auth: bool,
    /// Its first argument past the command and subcommand, which
    /// `+command|first-arg` allows.
    pub firstarg: Option<&'a [u8]>,
    pub keys: Vec<KeyAccess<'a>>,
    pub channels: Vec<ChannelAccess<'a>>,
}

/// An ACL user, as Redis' `user`.
#[derive(Clone, Debug)]
pub(crate) struct User {
    pub name: String,
    enabled: bool,
    nopass: bool,
    skip_sanitize_payload: bool,
    /// Hashes, in the order added.
    passwords: Vec<String>,
    /// The root selector, then the others.
    selectors: Vec<Selector>,
}

impl User {
    /// A user as Redis creates one: off, with no password and no
    /// permissions.
    #[must_use]
    pub(crate) fn new(name: &str) -> Self {
        User {
            name: name.to_owned(),
            enabled: false,
            nopass: false,
            skip_sanitize_payload: false,
            passwords: Vec::new(),
            selectors: vec![Selector::new(true)],
        }
    }

    /// The default user as Redis creates it: on, with no password and
    /// every permission.
    #[must_use]
    pub(crate) fn default_user() -> Self {
        let mut user = User::new("default");
        for op in ["+@all", "~*", "&*", "on", "nopass"] {
            user.apply(op.as_bytes())
                .expect("the default user's rules are valid");
        }
        user
    }

    #[must_use]
    pub(crate) fn nopass(&self) -> bool {
        self.nopass
    }

    /// Whether the password lets a client authenticate as the user, as
    /// Redis' `ACLCheckUserCredentials`.
    #[must_use]
    pub(crate) fn check_password(&self, password: &[u8]) -> bool {
        if !self.enabled {
            return false;
        }
        if self.nopass {
            return true;
        }
        let hash = hash_password(password);
        self.passwords.iter().any(|p| p == &hash)
    }

    fn root(&mut self) -> &mut Selector {
        &mut self.selectors[0]
    }

    /// Apply one rule, as Redis' `ACLSetUser`.
    ///
    /// # Errors
    /// Why the rule is refused; the user may then be half changed.
    pub(crate) fn apply(&mut self, op: &[u8]) -> Result<(), RuleError> {
        let is = |word: &str| op.eq_ignore_ascii_case(word.as_bytes());
        if op.is_empty() {
        } else if is("on") {
            self.enabled = true;
        } else if is("off") {
            self.enabled = false;
        } else if is("skip-sanitize-payload") {
            self.skip_sanitize_payload = true;
        } else if is("sanitize-payload") {
            self.skip_sanitize_payload = false;
        } else if is("nopass") {
            self.nopass = true;
            self.passwords.clear();
        } else if is("resetpass") {
            self.nopass = false;
            self.passwords.clear();
        } else if op[0] == b'>' || op[0] == b'#' {
            let hash = if op[0] == b'>' {
                hash_password(&op[1..])
            } else {
                valid_hash(&op[1..])?
            };
            if !self.passwords.contains(&hash) {
                self.passwords.push(hash);
            }
            self.nopass = false;
        } else if op[0] == b'<' || op[0] == b'!' {
            let hash = if op[0] == b'<' {
                hash_password(&op[1..])
            } else {
                valid_hash(&op[1..])?
            };
            let i = self
                .passwords
                .iter()
                .position(|p| p == &hash)
                .ok_or(RuleError::NoSuchPassword)?;
            self.passwords.remove(i);
        } else if op[0] == b'(' && op[op.len() - 1] == b')' {
            let mut selector = Selector::new(false);
            for word in split_words(&op[1..op.len() - 1]) {
                selector.apply(word)?;
            }
            self.selectors.push(selector);
        } else if is("clearselectors") {
            self.selectors.truncate(1);
        } else if is("reset") {
            for op in [
                "resetpass",
                "resetkeys",
                "resetchannels",
                "off",
                "sanitize-payload",
                "clearselectors",
                "-@all",
            ] {
                self.apply(op.as_bytes())
                    .expect("the reset rules are valid");
            }
        } else {
            self.root().apply(op)?;
        }
        Ok(())
    }

    /// The user's rules as `ACL LIST` shows them, after `user <name> `,
    /// as Redis' `ACLDescribeUser`.
    #[must_use]
    pub(crate) fn describe(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for flag in self.flags() {
            out.extend_from_slice(flag.as_bytes());
            out.push(b' ');
        }
        for password in &self.passwords {
            out.push(b'#');
            out.extend_from_slice(password.as_bytes());
            out.push(b' ');
        }
        for selector in &self.selectors {
            if selector.root {
                selector.describe(&mut out);
            } else {
                out.extend_from_slice(b" (");
                selector.describe(&mut out);
                out.push(b')');
            }
        }
        out
    }

    /// The user's flags, in Redis' order.
    pub(crate) fn flags(&self) -> impl Iterator<Item = &'static str> {
        [
            (self.enabled, "on"),
            (!self.enabled, "off"),
            (self.nopass, "nopass"),
            (self.skip_sanitize_payload, "skip-sanitize-payload"),
            (!self.skip_sanitize_payload, "sanitize-payload"),
        ]
        .into_iter()
        .filter_map(|(on, name)| on.then_some(name))
    }

    #[must_use]
    pub(crate) fn passwords(&self) -> &[String] {
        &self.passwords
    }

    /// Each selector's commands, keys and channels, as `ACL GETUSER`
    /// shows them: the root's first.
    pub(crate) fn selector_descriptions(
        &self,
    ) -> impl Iterator<Item = (String, Vec<u8>, Vec<u8>)> + '_ {
        self.selectors.iter().map(|s| {
            (
                s.describe_commands(),
                s.describe_keys(),
                s.describe_channels(),
            )
        })
    }

    /// Whether the user may run anything, so no command needs checking.
    #[must_use]
    pub(crate) fn unrestricted(&self) -> bool {
        let root = &self.selectors[0];
        root.allcommands && root.allkeys && root.allchannels
    }

    /// Whether the user may run the command, as Redis'
    /// `ACLCheckAllUserCommandPerm`: if any selector allows it. If none
    /// does, the refusal reported is the command's if no selector allows
    /// that, else the last key or channel none allows.
    ///
    /// # Errors
    /// The refusal to report.
    pub(crate) fn check(&self, access: &Access) -> Result<(), Denial> {
        if self.unrestricted() {
            return Ok(());
        }
        let mut relevant = Denial {
            reason: Reason::Command,
            pos: 0,
        };
        for selector in &self.selectors {
            match selector.check(access) {
                Ok(()) => return Ok(()),
                Err(denial) => {
                    if denial.reason > relevant.reason
                        || (denial.reason == relevant.reason && denial.pos > relevant.pos)
                    {
                        relevant = denial;
                    }
                }
            }
        }
        Err(relevant)
    }

    /// The channel patterns its subscriptions must be among, as Redis'
    /// `getUpcomingChannelList`, or `None` if it may subscribe to any.
    #[must_use]
    pub(crate) fn channel_patterns(&self) -> Option<Vec<Vec<u8>>> {
        if self.selectors.iter().any(|s| s.allchannels) {
            return None;
        }
        Some(
            self.selectors
                .iter()
                .flat_map(|s| s.channels.iter().cloned())
                .collect(),
        )
    }

    /// Whether the user may still have every subscription `old` allowed,
    /// so its subscribers need not be checked: `None` if so, else the
    /// channel patterns its subscriptions must be among.
    #[must_use]
    pub(crate) fn revoked_channels(&self, old: &User) -> Option<Vec<Vec<u8>>> {
        let upcoming = self.channel_patterns()?;
        let kept = old
            .selectors
            .iter()
            .all(|s| !s.allchannels && s.channels.iter().all(|c| upcoming.contains(c)));
        (!kept).then_some(upcoming)
    }
}

/// Whether a subscription to `channel`, or to a pattern, is among the
/// channel patterns [`User::revoked_channels`] gives.
#[must_use]
pub(crate) fn subscription_allowed(upcoming: &[Vec<u8>], channel: &[u8], is_pattern: bool) -> bool {
    channel_allowed(upcoming, channel, is_pattern)
}

/// A password hash given with `#` or `!`: 64 lowercase hex digits.
fn valid_hash(hash: &[u8]) -> Result<String, RuleError> {
    if hash.len() == 64 && hash.iter().all(|&b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        Ok(String::from_utf8_lossy(hash).into_owned())
    } else {
        Err(RuleError::BadHash)
    }
}

/// The words of a selector's rules, split at white space.
fn split_words(text: &[u8]) -> impl Iterator<Item = &[u8]> {
    text.split(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r'))
        .filter(|word| !word.is_empty())
}

/// Join a selector given across several words, such as `(~x*` and
/// `+get)`, as Redis' `ACLMergeSelectorArguments`.
///
/// # Errors
/// The word that opens a selector never closed.
pub(crate) fn merge_selectors(args: &[&[u8]]) -> Result<Vec<Vec<u8>>, usize> {
    let mut merged = Vec::with_capacity(args.len());
    let mut open: Option<(usize, Vec<u8>)> = None;
    for (i, &op) in args.iter().enumerate() {
        if let Some((_, selector)) = &mut open {
            selector.push(b' ');
            selector.extend_from_slice(op);
            if op.last() == Some(&b')') {
                merged.push(open.take().expect("open").1);
            }
            continue;
        }
        if op.first() == Some(&b'(') && op.last() != Some(&b')') {
            open = Some((i, op.to_vec()));
            continue;
        }
        merged.push(op.to_vec());
    }
    match open {
        Some((i, _)) => Err(i),
        None => Ok(merged),
    }
}

/// Apply `ACL SETUSER`'s rules to a copy of `user`, or to a new user, as
/// Redis' `ACLStringSetUser`: the rules apply all or none.
///
/// # Errors
/// Redis' reply to the first rule refused.
pub(crate) fn set_user(user: Option<&User>, name: &str, args: &[&[u8]]) -> Result<User, String> {
    let merged = merge_selectors(args).map_err(|i| {
        format!(
            "Unmatched parenthesis in acl selector starting at '{}'.",
            String::from_utf8_lossy(args[i])
        )
    })?;
    let mut changed = user.cloned().unwrap_or_else(|| User::new(name));
    for op in &merged {
        changed.apply(op).map_err(|e| {
            format!(
                "Error in ACL SETUSER modifier '{}': {}",
                String::from_utf8_lossy(op),
                e.message()
            )
        })?;
    }
    Ok(changed)
}

/// A user declared at startup, as a `user` directive declares one in
/// Redis' configuration: its rules, selectors merged, are applied once the
/// server starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ConfiguredUser {
    pub(crate) name: String,
    rules: Vec<Vec<u8>>,
}

impl ConfiguredUser {
    /// The user `words`, its name then its rules, declare, as Redis'
    /// `ACLAppendUserForLoading`: the rules must apply to a new user, but
    /// for the names of commands not known yet, which are refused when
    /// the users are loaded.
    ///
    /// # Errors
    /// Redis' error for the declaration.
    pub(crate) fn parse(words: &[&[u8]]) -> Result<Self, String> {
        let name = words[0];
        // As Redis names the word at the refused rule's index among the
        // merged rules, but counts it among the directive's words, the
        // first two of which are `user` and the name.
        let word = |i: usize| {
            let directive = [&b"user"[..]].into_iter().chain(words.iter().copied());
            String::from_utf8_lossy(directive.clone().nth(i).unwrap_or(name)).into_owned()
        };
        let declaration =
            |i: usize, message: &str| format!("Error in user declaration '{}': {message}", word(i));
        let Ok(text) = std::str::from_utf8(name) else {
            return Err(declaration(1, "Usernames must be valid UTF-8"));
        };
        // As Redis names the word at the open parenthesis's index among
        // the rules, counted among the directive's words.
        let rules = merge_selectors(&words[1..]).map_err(|i| declaration(i, "Wrong format"))?;
        let mut user = User::new(text);
        for (i, rule) in rules.iter().enumerate() {
            match user.apply(rule) {
                Ok(()) | Err(RuleError::UnknownName) => {}
                Err(e) => return Err(declaration(i, e.message())),
            }
        }
        Ok(ConfiguredUser {
            name: text.to_owned(),
            rules,
        })
    }

    /// The error for a second declaration of the user `name`, found
    /// before its rules are read, as Redis' `ACLAppendUserForLoading`.
    #[must_use]
    pub(crate) fn duplicate(name: &str) -> String {
        format!(
            "Error in user declaration '{name}': Duplicate user found. A user can only be \
             defined once in config files"
        )
    }
}

/// The users an ACL file declares, by name, as Redis' `ACLLoadFromFile`
/// reads `text`, from the file `filename`: a `user` line for each, blank
/// lines and `#` comments skipped. With the default user left out, it is
/// as it starts.
///
/// # Errors
/// Every problem found, on one line, as Redis gives them, when any is.
pub(crate) fn parse_acl_file(
    text: &[u8],
    filename: &str,
) -> Result<BTreeMap<String, User>, String> {
    let mut users = BTreeMap::new();
    let mut errors = String::new();
    for (i, line) in text.split(|&b| b == b'\n').enumerate() {
        let n = i + 1;
        let line = trim_end(trim_start(line, b" \t\r\n"), b" \t\r\n");
        if line.is_empty() || line[0] == b'#' {
            continue;
        }
        // Split at each space, as Redis' `sdssplitlen`, so two spaces
        // make an empty word, which is no rule.
        let words: Vec<&[u8]> = line.split(|&b| b == b' ').collect();
        if words[0] != b"user" || words.len() < 2 {
            let _ = write!(
                errors,
                "{filename}:{n} should start with user keyword followed by the username. "
            );
            continue;
        }
        let name = match std::str::from_utf8(words[1]) {
            Ok(name) if !has_spaces(words[1]) => name,
            _ => {
                let _ = write!(
                    errors,
                    "'{filename}:{n}: username '{}' contains invalid characters. ",
                    String::from_utf8_lossy(words[1])
                );
                continue;
            }
        };
        if users.contains_key(name) {
            let _ = write!(
                errors,
                "WARNING: Duplicate user '{name}' found on line {n}. "
            );
            continue;
        }
        let mut user = User::new(name);
        let Ok(rules) = merge_selectors(&words[2..]) else {
            // Where Redis 8.12 crashes.
            let _ = write!(
                errors,
                "{filename}:{n}: Unmatched parenthesis in selector definition."
            );
            continue;
        };
        let mut syntax_error = false;
        for rule in &rules {
            let rule = trim_end(trim_start(rule, b"\t\r\n"), b"\t\r\n");
            match user.apply(rule) {
                // Every unknown name, as they hold no secret.
                Err(RuleError::UnknownName) => {
                    let _ = write!(
                        errors,
                        "{filename}:{n}: Error in applying operation '{}': {}. ",
                        String::from_utf8_lossy(rule),
                        RuleError::UnknownName.message()
                    );
                }
                // Only the first other error, which may cause the rest.
                Err(e) if !syntax_error => {
                    let _ = write!(errors, "{filename}:{n}: {}. ", e.message());
                    syntax_error = true;
                }
                Ok(()) | Err(_) => {}
            }
        }
        users.insert(name.to_owned(), user);
    }
    if !errors.is_empty() {
        errors.push_str(
            "WARNING: ACL errors detected, no change to the previously active ACL rules was \
             performed",
        );
        return Err(errors);
    }
    users
        .entry("default".to_owned())
        .or_insert_with(User::default_user);
    Ok(users)
}

/// `text` without any of `chars` at its start.
fn trim_start<'a>(text: &'a [u8], chars: &[u8]) -> &'a [u8] {
    let start = text
        .iter()
        .position(|b| !chars.contains(b))
        .unwrap_or(text.len());
    &text[start..]
}

/// `text` without any of `chars` at its end.
fn trim_end<'a>(text: &'a [u8], chars: &[u8]) -> &'a [u8] {
    let end = text
        .iter()
        .rposition(|b| !chars.contains(b))
        .map_or(0, |i| i + 1);
    &text[..end]
}

/// A user, shared by the clients authenticated as it, which see its rules
/// change.
pub(crate) type UserRef = Rc<RefCell<User>>;

/// What an ACL log entry is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LogReason {
    Command,
    Key,
    Channel,
    Auth,
}

impl LogReason {
    #[must_use]
    pub(crate) fn name(self) -> &'static str {
        match self {
            LogReason::Command => "command",
            LogReason::Key => "key",
            LogReason::Channel => "channel",
            LogReason::Auth => "auth",
        }
    }
}

impl From<Reason> for LogReason {
    fn from(reason: Reason) -> Self {
        match reason {
            Reason::Command => LogReason::Command,
            Reason::Key => LogReason::Key,
            Reason::Channel => LogReason::Channel,
        }
    }
}

/// Where the refused command was sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LogContext {
    Toplevel,
    Multi,
}

impl LogContext {
    #[must_use]
    pub(crate) fn name(self) -> &'static str {
        match self {
            LogContext::Toplevel => "toplevel",
            LogContext::Multi => "multi",
        }
    }
}

/// One entry of the ACL log, as Redis' `ACLLogEntry`.
#[derive(Debug, Clone)]
pub(crate) struct LogEntry {
    pub count: u64,
    pub reason: LogReason,
    pub context: LogContext,
    /// The command, key or channel refused, or the command that failed to
    /// authenticate.
    pub object: Vec<u8>,
    pub username: Vec<u8>,
    /// Unix milliseconds of the last time it happened.
    pub ctime: u64,
    /// The client's `CLIENT INFO` line, the last time it happened.
    pub client_info: String,
    pub entry_id: u64,
    /// Unix milliseconds of the first time it happened.
    pub created: u64,
}

impl LogEntry {
    /// Whether `other` counts as this entry happening again, as Redis'
    /// `ACLLogMatchEntry`.
    fn matches(&self, other: &LogEntry) -> bool {
        self.reason == other.reason
            && self.context == other.context
            && self.ctime.abs_diff(other.ctime) <= LOG_GROUPING_MS
            && self.object == other.object
            && self.username == other.username
    }
}

/// The ACL users, the ACL log and its stats, which every client shares.
pub(crate) struct Acl {
    /// By name, which `ACL LIST` orders them by.
    users: RefCell<BTreeMap<String, UserRef>>,
    default: UserRef,
    /// The newest first.
    log: RefCell<VecDeque<LogEntry>>,
    next_entry_id: Cell<u64>,
    log_max_len: Cell<usize>,
    /// Refusals for auth, command, key and channel, for `INFO`.
    denied: [Cell<u64>; 4],
}

impl Default for Acl {
    fn default() -> Self {
        let default = Rc::new(RefCell::new(User::default_user()));
        let mut users = BTreeMap::new();
        users.insert("default".to_owned(), Rc::clone(&default));
        Acl {
            users: RefCell::new(users),
            default,
            log: RefCell::default(),
            next_entry_id: Cell::new(0),
            log_max_len: Cell::new(DEFAULT_LOG_MAX_LEN),
            denied: Default::default(),
        }
    }
}

impl Acl {
    /// The user named `name`.
    #[must_use]
    pub(crate) fn user(&self, name: &str) -> Option<UserRef> {
        self.users.borrow().get(name).cloned()
    }

    /// The default user, which clients start as.
    #[must_use]
    pub(crate) fn default_user(&self) -> UserRef {
        Rc::clone(&self.default)
    }

    /// Whether a client that has not authenticated must, as Redis'
    /// `authRequired`: unless the default user needs no password and is on.
    #[must_use]
    pub(crate) fn auth_required(&self) -> bool {
        let default = self.default.borrow();
        !default.nopass || !default.enabled
    }

    /// The users' names, in order.
    #[must_use]
    pub(crate) fn names(&self) -> Vec<String> {
        self.users.borrow().keys().cloned().collect()
    }

    /// The users, in order of name.
    #[must_use]
    pub(crate) fn users(&self) -> Vec<UserRef> {
        self.users.borrow().values().cloned().collect()
    }

    /// Put `user` in place of the user of its name, which clients
    /// authenticated as it then are, or add it.
    pub(crate) fn store(&self, user: User) {
        if let Some(existing) = self.user(&user.name) {
            *existing.borrow_mut() = user;
        } else {
            let name = user.name.clone();
            self.users
                .borrow_mut()
                .insert(name, Rc::new(RefCell::new(user)));
        }
    }

    /// Apply the users declared at startup, as Redis'
    /// `ACLLoadConfiguredUsers`: the default user, if declared, is reset
    /// first.
    ///
    /// # Errors
    /// Redis' log line for the first rule refused.
    pub(crate) fn load_configured(&self, users: &[ConfiguredUser]) -> Result<(), String> {
        for configured in users {
            if has_spaces(configured.name.as_bytes()) {
                return Err("Spaces not allowed in ACL usernames".to_owned());
            }
            let mut user = if configured.name == "default" {
                let mut user = User::default_user();
                user.apply(b"reset").expect("reset is a rule");
                user
            } else {
                User::new(&configured.name)
            };
            for rule in &configured.rules {
                user.apply(rule).map_err(|e| {
                    format!(
                        "Error loading ACL rule '{}' for the user named '{}': {}",
                        String::from_utf8_lossy(rule),
                        configured.name,
                        e.message()
                    )
                })?;
            }
            self.store(user);
        }
        Ok(())
    }

    /// Put `users` in place of every user, as Redis' `ACL LOAD` does: a
    /// user kept is changed in place, for its clients to see. Return the
    /// users removed, whose clients are to be closed.
    pub(crate) fn replace_all(&self, mut users: BTreeMap<String, User>) -> Vec<UserRef> {
        let mut current = self.users.borrow_mut();
        let mut removed = Vec::new();
        current.retain(|name, user| {
            if let Some(new) = users.remove(name) {
                *user.borrow_mut() = new;
                true
            } else {
                removed.push(Rc::clone(user));
                false
            }
        });
        for (name, user) in users {
            current.insert(name, Rc::new(RefCell::new(user)));
        }
        removed
    }

    /// Remove the user named `name`, returning it.
    pub(crate) fn remove(&self, name: &str) -> Option<UserRef> {
        self.users.borrow_mut().remove(name)
    }

    /// Note a refusal in the log, or count it again in an entry alike
    /// among the newest, as Redis' `addACLLogEntry`.
    pub(crate) fn log(&self, mut entry: LogEntry) {
        let stat = match entry.reason {
            LogReason::Auth => 0,
            LogReason::Command => 1,
            LogReason::Key => 2,
            LogReason::Channel => 3,
        };
        self.denied[stat].set(self.denied[stat].get() + 1);
        let max_len = self.log_max_len.get();
        let mut log = self.log.borrow_mut();
        if max_len == 0 {
            log.clear();
            return;
        }
        if let Some(i) = log.iter().take(10).position(|e| e.matches(&entry)) {
            let mut found = log.remove(i).expect("found");
            found.client_info = entry.client_info;
            found.ctime = entry.ctime;
            found.count += 1;
            log.push_front(found);
            return;
        }
        entry.entry_id = self.next_entry_id.get();
        self.next_entry_id.set(entry.entry_id + 1);
        log.push_front(entry);
        log.truncate(max_len);
    }

    /// The newest `count` entries of the log.
    #[must_use]
    pub(crate) fn log_entries(&self, count: usize) -> Vec<LogEntry> {
        self.log.borrow().iter().take(count).cloned().collect()
    }

    /// Empty the log, as `ACL LOG RESET`; the entry IDs go on.
    pub(crate) fn reset_log(&self) {
        self.log.borrow_mut().clear();
    }

    #[must_use]
    pub(crate) fn log_max_len(&self) -> usize {
        self.log_max_len.get()
    }

    /// Set `acllog-max-len`, dropping the oldest entries past it.
    pub(crate) fn set_log_max_len(&self, len: usize) {
        self.log_max_len.set(len);
        self.log.borrow_mut().truncate(len);
    }

    /// `INFO`'s `acl_access_denied_*` fields, in Redis' order.
    #[must_use]
    pub(crate) fn info_fields(&self) -> [(&'static str, u64); 5] {
        [
            ("acl_access_denied_auth", self.denied[0].get()),
            ("acl_access_denied_cmd", self.denied[1].get()),
            ("acl_access_denied_key", self.denied[2].get()),
            ("acl_access_denied_channel", self.denied[3].get()),
            ("acl_access_denied_tls_cert", 0),
        ]
    }
}

/// Redis' reply to a refused command, as `getAclErrorMessage`.
#[must_use]
pub(crate) fn denial_message(denial: Denial, user: &str, command: &str) -> String {
    match denial.reason {
        Reason::Command => {
            format!("User {user} has no permissions to run the '{command}' command")
        }
        Reason::Key => "No permissions to access a key".to_owned(),
        Reason::Channel => "No permissions to access a channel".to_owned(),
    }
}

/// [`denial_message`] as `ACL DRYRUN` gives it, naming the key or channel
/// `object`, which may be any bytes.
#[must_use]
pub(crate) fn dryrun_message(denial: Denial, user: &str, command: &str, object: &[u8]) -> Vec<u8> {
    let kind = match denial.reason {
        Reason::Command => return denial_message(denial, user, command).into_bytes(),
        Reason::Key => "key",
        Reason::Channel => "channel",
    };
    [
        format!("User {user} has no permissions to access the '").as_bytes(),
        object,
        format!("' {kind}").as_bytes(),
    ]
    .concat()
}

/// Redis' reply to a command `EXEC` runs that the client's rules no longer
/// allow, as `execCommand`.
#[must_use]
pub(crate) fn exec_denial_message(reason: Reason) -> String {
    let why = match reason {
        Reason::Command => "no permission to execute the command or subcommand",
        Reason::Key => "no permission to touch the specified keys",
        Reason::Channel => "no permission to access one of the channels used as arguments",
    };
    format!(
        "NOPERM ACLs rules changed between the moment the transaction was accumulated and the \
         EXEC call. This command is no longer allowed for the following reason: {why}"
    )
}

/// `bits` random bits in hex, rounded up to whole digits, as `ACL
/// GENPASS` makes them.
#[must_use]
pub(crate) fn random_hex(bits: usize) -> String {
    use std::io::Read;
    let digits = bits.div_ceil(4);
    let mut bytes = vec![0; digits.div_ceil(2)];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut random| random.read_exact(&mut bytes))
        .expect("/dev/urandom is readable");
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out.truncate(digits);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(rules: &[&str]) -> User {
        let args: Vec<&[u8]> = rules.iter().map(|r| r.as_bytes()).collect();
        set_user(None, "u", &args).unwrap()
    }

    fn line(user: &User) -> String {
        String::from_utf8(user.describe()).unwrap()
    }

    fn access<'a>(name: &str, keys: &[(&'a str, u8)], channels: &[&'a str]) -> Access<'a> {
        Access {
            index: command_index(name.as_bytes()),
            no_auth: false,
            firstarg: None,
            keys: keys
                .iter()
                .enumerate()
                .map(|(i, &(name, flags))| KeyAccess {
                    pos: i + 1,
                    name: name.as_bytes(),
                    flags,
                })
                .collect(),
            channels: channels
                .iter()
                .enumerate()
                .map(|(i, name)| ChannelAccess {
                    pos: i + 1,
                    name: name.as_bytes(),
                    pattern: false,
                })
                .collect(),
        }
    }

    #[test]
    fn a_new_user_is_off_with_nothing_allowed() {
        assert_eq!(line(&user(&[])), "off sanitize-payload resetchannels -@all");
        assert_eq!(
            line(&User::default_user()),
            "on nopass sanitize-payload ~* &* +@all"
        );
    }

    #[test]
    fn rules_describe_as_redis_lists_them() {
        let u = user(&[
            "on",
            ">pw",
            "~foo*",
            "%R~r*",
            "%W~w*",
            "&ch*",
            "+get",
            "+set",
            "+config|get",
            "-@dangerous",
            "+@hash",
            "+select|0",
        ]);
        assert_eq!(
            line(&u),
            "on sanitize-payload \
             #30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170c4 ~foo* %R~r* \
             %W~w* resetchannels &ch* -@all +get +set +config|get -@dangerous +@hash +select|0"
        );
    }

    #[test]
    fn a_rule_replaces_its_earlier_self_and_its_subcommands() {
        let u = user(&["+config|get", "+get", "-config", "+GET"]);
        assert_eq!(
            line(&u),
            "off sanitize-payload resetchannels -@all -config +get"
        );
        let u = user(&["+@all", "-@dangerous", "+@DANGEROUS"]);
        assert_eq!(
            line(&u),
            "off sanitize-payload resetchannels +@all +@dangerous"
        );
    }

    #[test]
    fn selectors_follow_the_root() {
        let u = user(&["on", "nopass", "(~x* +get)", "(%R~y* +@read", "+@write)"]);
        assert_eq!(
            line(&u),
            "on nopass sanitize-payload resetchannels -@all (~x* resetchannels -@all +get) \
             (%R~y* resetchannels -@all +@read +@write)"
        );
    }

    #[test]
    fn refused_rules_give_redis_errors() {
        let refused = |rules: &[&str]| {
            let args: Vec<&[u8]> = rules.iter().map(|r| r.as_bytes()).collect();
            set_user(None, "u", &args).unwrap_err()
        };
        let modifier = |op: &str, e: RuleError| {
            format!("Error in ACL SETUSER modifier '{op}': {}", e.message())
        };
        assert_eq!(
            refused(&["~*", "~foo"]),
            modifier("~foo", RuleError::KeyAfterAll)
        );
        assert_eq!(
            refused(&["&*", "&x"]),
            modifier("&x", RuleError::ChannelAfterAll)
        );
        for op in ["+nosuch", "+@nosuch", "+config|nosuch", "-get|x", "+"] {
            assert_eq!(refused(&[op]), modifier(op, RuleError::UnknownName));
        }
        for op in ["%X~a", "%~a", "%RR~a", "whatever", "+get|", "~a b"] {
            assert_eq!(refused(&[op]), modifier(op, RuleError::Syntax));
        }
        assert_eq!(
            refused(&["+config|get|x"]),
            modifier("+config|get|x", RuleError::SubcommandFirstArg)
        );
        assert_eq!(
            refused(&["<nopw"]),
            modifier("<nopw", RuleError::NoSuchPassword)
        );
        assert_eq!(refused(&["#abc"]), modifier("#abc", RuleError::BadHash));
        assert_eq!(
            refused(&["(+get"]),
            "Unmatched parenthesis in acl selector starting at '(+get'."
        );
    }

    #[test]
    fn commands_and_categories_bite() {
        let u = user(&["+@all", "-@dangerous", "~*"]);
        assert!(u.check(&access("get", &[("k", READ)], &[])).is_ok());
        let denied = u.check(&access("flushall", &[], &[])).unwrap_err();
        assert_eq!(denied.reason, Reason::Command);
        // A container's category covers its subcommands, as in Redis.
        let u = user(&["-@all", "+@slow"]);
        assert!(u.check(&access("config|set", &[], &[])).is_ok());
        let u = user(&["+config|get"]);
        assert!(u.check(&access("config|get", &[], &[])).is_ok());
        assert!(u.check(&access("config|set", &[], &[])).is_err());
    }

    #[test]
    fn a_first_argument_allows_its_command() {
        let u = user(&["+select|0"]);
        let mut select = access("select", &[], &[]);
        select.firstarg = Some(b"0");
        assert!(u.check(&select).is_ok());
        select.firstarg = Some(b"1");
        assert!(u.check(&select).is_err());
    }

    #[test]
    fn key_patterns_check_how_keys_are_used() {
        let u = user(&["+@all", "%R~r*", "%W~w*", "~k*"]);
        assert!(u.check(&access("get", &[("r1", READ)], &[])).is_ok());
        assert!(u.check(&access("set", &[("r1", WRITE)], &[])).is_err());
        assert!(u.check(&access("set", &[("w1", WRITE)], &[])).is_ok());
        assert!(u.check(&access("get", &[("w1", READ)], &[])).is_err());
        assert!(u
            .check(&access("copy", &[("k1", READ), ("k2", WRITE)], &[]))
            .is_ok());
        let denied = u
            .check(&access("copy", &[("r1", READ), ("r2", WRITE)], &[]))
            .unwrap_err();
        assert_eq!(
            denied,
            Denial {
                reason: Reason::Key,
                pos: 2
            }
        );
    }

    #[test]
    fn channels_match_patterns_but_patterns_only_literally() {
        let u = user(&["+@all", "&news.*"]);
        assert!(u.check(&access("publish", &[], &["news.a"])).is_ok());
        let denied = u.check(&access("publish", &[], &["sport"])).unwrap_err();
        assert_eq!(denied.reason, Reason::Channel);
        assert!(channel_allowed(&[b"news.*".to_vec()], b"news.*", true));
        assert!(!channel_allowed(&[b"news.*".to_vec()], b"news.a", true));
    }

    #[test]
    fn the_last_key_any_selector_refuses_is_reported() {
        let u = user(&["+@all", "~a", "(+get ~b)"]);
        let denied = u
            .check(&access("mget", &[("x", READ), ("y", READ)], &[]))
            .unwrap_err();
        assert_eq!(denied.pos, 1);
        // A key outranks a command no selector allows.
        let u = user(&["+set", "~a", "(+get ~b)"]);
        let denied = u.check(&access("get", &[("c", READ)], &[])).unwrap_err();
        assert_eq!(denied.reason, Reason::Key);
    }

    #[test]
    fn passwords_and_on_off_decide_authentication() {
        let u = user(&[">pw"]);
        assert!(!u.check_password(b"pw"), "off");
        let u = user(&["on", ">pw"]);
        assert!(u.check_password(b"pw"));
        assert!(!u.check_password(b"other"));
        let u = user(&["on", "nopass"]);
        assert!(u.check_password(b"anything"));
    }

    #[test]
    fn revoking_a_channel_is_noticed() {
        let old = user(&["&foo"]);
        assert!(user(&["&foo", "&bar"]).revoked_channels(&old).is_none());
        assert!(user(&["&*"]).revoked_channels(&old).is_none());
        assert_eq!(
            user(&["&bar"]).revoked_channels(&old),
            Some(vec![b"bar".to_vec()])
        );
    }

    #[test]
    fn the_log_groups_alike_entries() {
        let acl = Acl::default();
        let entry = |object: &str, ctime: u64| LogEntry {
            count: 1,
            reason: LogReason::Command,
            context: LogContext::Toplevel,
            object: object.as_bytes().to_vec(),
            username: b"u".to_vec(),
            ctime,
            client_info: String::new(),
            entry_id: 0,
            created: ctime,
        };
        acl.log(entry("get", 0));
        acl.log(entry("set", 1));
        acl.log(entry("get", 2));
        let entries = acl.log_entries(10);
        assert_eq!(entries.len(), 2);
        assert_eq!((entries[0].count, entries[0].entry_id), (2, 0));
        assert_eq!(entries[1].entry_id, 1);
        acl.log(entry("get", 2 + LOG_GROUPING_MS + 1));
        assert_eq!(acl.log_entries(10).len(), 3);
        assert_eq!(acl.info_fields()[1], ("acl_access_denied_cmd", 4));
        acl.set_log_max_len(1);
        assert_eq!(acl.log_entries(10).len(), 1);
    }

    #[test]
    fn genpass_rounds_up_to_whole_digits() {
        assert_eq!(random_hex(256).len(), 64);
        assert_eq!(random_hex(5).len(), 2);
        assert_eq!(random_hex(4096).len(), 1024);
    }
}
