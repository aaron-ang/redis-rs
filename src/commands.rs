//! Redis' metadata for each command and subcommand: arity, flags, ACL
//! categories, key specs and docs. The table in [`table`] is generated
//! from Redis by `scripts/gen_command_table.py`, and is the one source of
//! the arity checked before every command and of `COMMAND`'s replies.

mod table;

pub use table::{
    Command, ConnectionCommand, Family, GeoCommand, KeyspaceCommand, ListCommand, PubSubCommand,
    ServerCommand, SortedSetCommand, StreamCommand, StringCommand, TransactionsCommand,
};

/// One command or subcommand, as Redis' `COMMAND INFO` and `COMMAND DOCS`
/// describe it.
#[derive(Debug)]
pub(crate) struct CommandSpec {
    /// The full name in lowercase, as `get` or `config|get`.
    pub name: &'static str,
    /// The exact number of words, counting the name, or, if negative, the
    /// least number.
    pub arity: i32,
    pub flags: &'static [&'static str],
    /// The legacy key range: first and last key position and step.
    pub first_key: i32,
    pub last_key: i32,
    pub key_step: i32,
    /// Without the leading `@`.
    pub acl_categories: &'static [&'static str],
    pub tips: &'static [&'static str],
    pub key_specs: &'static [KeySpec],
    /// All of Redis' subcommands, sorted by name, for a container command
    /// such as `CONFIG`. Only some are implemented here: see
    /// [`CommandSpec::is_implemented`].
    pub subcommands: Option<&'static [CommandSpec]>,
    pub docs: Docs,
}

/// Where a command's keys are, as Redis' key specs say.
#[derive(Debug)]
pub(crate) struct KeySpec {
    pub notes: Option<&'static str>,
    /// Ordered as Redis lists them: `RO`, `RW`, `OW`, `RM`, then the rest.
    pub flags: &'static [&'static str],
    pub begin_search: BeginSearch,
    pub find_keys: FindKeys,
}

/// Where a key spec's search starts.
#[derive(Debug)]
pub(crate) enum BeginSearch {
    Index(i32),
    Keyword {
        keyword: &'static str,
        startfrom: i32,
    },
    /// For a command that finds these keys itself, such as `SORT`'s
    /// `STORE` key, which may come anywhere among its options.
    Unknown,
}

/// How a key spec finds the keys from where its search starts.
#[derive(Debug)]
pub(crate) enum FindKeys {
    Range {
        lastkey: i32,
        keystep: i32,
        limit: i32,
    },
    /// See [`BeginSearch::Unknown`].
    Unknown,
    /// The number of keys is a word, `keynumidx` words past the start, and
    /// the first key is `firstkey` words past the start.
    Keynum {
        keynumidx: i32,
        firstkey: i32,
        keystep: i32,
    },
}

/// What `COMMAND DOCS` reports, besides the subcommands.
#[derive(Debug)]
pub(crate) struct Docs {
    pub summary: Option<&'static str>,
    pub since: Option<&'static str>,
    pub group: &'static str,
    pub complexity: Option<&'static str>,
    pub doc_flags: &'static [&'static str],
    pub deprecated_since: Option<&'static str>,
    pub replaced_by: Option<&'static str>,
    /// Each version and what changed in it.
    pub history: Option<&'static [(&'static str, &'static str)]>,
    pub arguments: Option<&'static [Arg]>,
}

/// One argument in `COMMAND DOCS`.
#[derive(Debug)]
pub(crate) struct Arg {
    pub name: &'static str,
    /// Redis' argument type, as `key`, `string` or `oneof`.
    pub kind: &'static str,
    /// Absent for `oneof` and `block` arguments.
    pub display_text: Option<&'static str>,
    pub key_spec_index: Option<i64>,
    pub token: Option<&'static str>,
    pub summary: Option<&'static str>,
    pub since: Option<&'static str>,
    pub deprecated_since: Option<&'static str>,
    pub flags: &'static [&'static str],
    /// The arguments inside a `oneof` or `block` argument.
    pub arguments: Option<&'static [Arg]>,
}

impl Arg {
    /// Every optional field unset, to fill in the table's entries.
    pub const NONE: Arg = Arg {
        name: "",
        kind: "",
        display_text: None,
        key_spec_index: None,
        token: None,
        summary: None,
        since: None,
        deprecated_since: None,
        flags: &[],
        arguments: None,
    };
}

/// The subcommands this server implements. Redis' other subcommands are
/// in the table, so their arity is checked before their handler refuses
/// them, but `COMMAND` does not show them.
const IMPLEMENTED_SUBCOMMANDS: &[&str] = &[
    "acl|cat",
    "acl|deluser",
    "acl|dryrun",
    "acl|genpass",
    "acl|getuser",
    "acl|help",
    "acl|list",
    "acl|load",
    "acl|log",
    "acl|save",
    "acl|setuser",
    "acl|users",
    "acl|whoami",
    "client|caching",
    "client|getname",
    "client|getredir",
    "client|help",
    "client|id",
    "client|info",
    "client|kill",
    "client|list",
    "client|no-evict",
    "client|no-touch",
    "client|pause",
    "client|reply",
    "client|setinfo",
    "client|setname",
    "client|tracking",
    "client|trackinginfo",
    "client|unblock",
    "client|unpause",
    "command|count",
    "command|docs",
    "command|getkeys",
    "command|getkeysandflags",
    "command|help",
    "command|info",
    "command|list",
    "config|get",
    "config|help",
    "config|resetstat",
    "config|set",
    "hotkeys|get",
    "hotkeys|help",
    "hotkeys|reset",
    "hotkeys|start",
    "hotkeys|stop",
    "latency|doctor",
    "latency|graph",
    "latency|help",
    "latency|histogram",
    "latency|history",
    "latency|latest",
    "latency|reset",
    "memory|doctor",
    "memory|help",
    "memory|malloc-stats",
    "memory|purge",
    "memory|stats",
    "memory|usage",
    "module|help",
    "module|list",
    "module|load",
    "module|loadex",
    "module|unload",
    "object|encoding",
    "object|freq",
    "object|help",
    "object|idletime",
    "object|refcount",
    "slowlog|get",
    "slowlog|help",
    "slowlog|len",
    "slowlog|reset",
];

/// The metadata of `command`.
pub(crate) fn spec(command: Command) -> &'static CommandSpec {
    // The table follows the enum's declaration order, as a test checks.
    &table::COMMANDS[command as usize]
}

impl CommandSpec {
    /// The subcommand named `name`, without regard to case, of all Redis has.
    pub fn subcommand(&self, name: &[u8]) -> Option<&'static CommandSpec> {
        let prefix_len = self.name.len() + 1;
        self.subcommands?
            .iter()
            .find(|sub| sub.name.as_bytes()[prefix_len..].eq_ignore_ascii_case(name))
    }

    /// The subcommands implemented here, which `COMMAND` shows.
    pub fn implemented_subcommands(&self) -> impl Iterator<Item = &'static CommandSpec> {
        self.subcommands
            .unwrap_or_default()
            .iter()
            .filter(|sub| sub.is_implemented())
    }

    /// Whether this server runs the command. Every top-level command in the
    /// table is implemented, and some subcommands.
    pub fn is_implemented(&self) -> bool {
        !self.name.contains('|') || IMPLEMENTED_SUBCOMMANDS.contains(&self.name)
    }

    pub fn has_flag(&self, flag: &str) -> bool {
        self.flags.contains(&flag)
    }
}

/// Every command and subcommand Redis has, but for those of modules, with
/// its ACL categories, sorted by name: what ACL rules and `ACL CAT` know,
/// as some name commands this server lacks.
pub(crate) fn acl_commands() -> &'static [(&'static str, &'static [&'static str])] {
    &table::ACL_COMMANDS
}

/// The command or implemented subcommand named as `COMMAND INFO` takes
/// it, `get` or `config|get`, without regard to case.
pub(crate) fn lookup(name: &[u8]) -> Option<&'static CommandSpec> {
    let mut parts = name.split(|&b| b == b'|');
    let command = parse_command(parts.next()?)?.spec();
    match (parts.next(), parts.next()) {
        (None, _) => Some(command),
        (Some(sub), None) => command.subcommand(sub).filter(|sub| sub.is_implemented()),
        (Some(_), Some(_)) => None,
    }
}

/// The command named `name`, without regard to case.
pub(crate) fn parse_command(name: &[u8]) -> Option<Command> {
    std::str::from_utf8(name).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use strum::VariantArray;

    use super::*;

    #[test]
    fn table_follows_the_command_enum() {
        assert_eq!(table::COMMANDS.len(), Command::VARIANTS.len());
        for &command in Command::VARIANTS {
            assert_eq!(
                spec(command).name,
                command.to_string().to_ascii_lowercase(),
                "{command:?}"
            );
        }
    }

    #[test]
    fn family_holds_the_command_in_its_redis_group() {
        for &command in Command::VARIANTS {
            let (family, back) = match command.family() {
                Family::Connection(c) => ("connection", Command::from(c)),
                Family::Geo(c) => ("geo", c.into()),
                Family::Keyspace(c) => ("generic", c.into()),
                Family::List(c) => ("list", c.into()),
                Family::PubSub(c) => ("pubsub", c.into()),
                Family::Server(c) => ("server", c.into()),
                Family::SortedSet(c) => ("sorted-set", c.into()),
                Family::Stream(c) => ("stream", c.into()),
                Family::String(c) => ("string", c.into()),
                Family::Transactions(c) => ("transactions", c.into()),
            };
            assert_eq!(back, command);
            assert_eq!(family, spec(command).docs.group, "{command:?}");
        }
    }

    #[test]
    fn blocking_follows_the_flag() {
        for &command in Command::VARIANTS {
            let flagged = spec(command).has_flag("blocking");
            assert_eq!(command.is_blocking(), flagged, "{command:?}");
        }
        let may_block: Vec<Command> = Command::VARIANTS
            .iter()
            .copied()
            .filter(|c| c.may_block())
            .collect();
        assert_eq!(
            may_block,
            [
                Command::BLPop,
                Command::Shutdown,
                Command::Wait,
                Command::WaitAof,
                Command::XRead
            ]
        );
    }

    #[test]
    fn implemented_subcommands_are_in_the_table() {
        for full in IMPLEMENTED_SUBCOMMANDS {
            assert!(lookup(full.as_bytes()).is_some(), "{full}");
        }
    }

    #[test]
    fn lookup_takes_one_level_of_subcommand() {
        assert_eq!(lookup(b"GET").map(|s| s.name), Some("get"));
        assert_eq!(lookup(b"Config|Get").map(|s| s.name), Some("config|get"));
        // Redis has it, but it is not implemented here.
        assert!(lookup(b"config|rewrite").is_none());
        assert!(lookup(b"get|x").is_none());
        assert!(lookup(b"config|").is_none());
        assert!(lookup(b"|get").is_none());
        assert!(lookup(b"config|get|x").is_none());
        assert!(lookup(b"").is_none());
    }

    /// A command with subcommands writes as the subcommand it runs does,
    /// so `BLESS SET` and `BLESS CLEAR` propagate, and `BLESS GET` not.
    #[test]
    fn a_subcommand_writes_by_its_own_flag() {
        assert!(!Command::Bless.is_write());
        for (args, writes) in [
            (&["set", "k", "NO-EVICT"][..], true),
            (&["CLEAR", "k", "NO-EVICT"], true),
            (&["get", "k"], false),
            (&["scan", "0", "NO-EVICT"], false),
            (&["bogus"], false),
            (&[], false),
        ] {
            assert_eq!(Command::Bless.writes(args), writes, "{args:?}");
        }
        assert!(Command::Set.writes(&["k", "v"]));
        assert!(!Command::Get.writes(&["k"]));
    }

    #[test]
    fn write_flag_matches_the_commands_that_propagate() {
        let writes: Vec<Command> = Command::VARIANTS
            .iter()
            .copied()
            .filter(|c| c.is_write())
            .collect();
        assert_eq!(
            writes,
            [
                Command::Append,
                Command::BLPop,
                Command::Copy,
                Command::Decr,
                Command::DecrBy,
                Command::Del,
                Command::DelEx,
                Command::Expire,
                Command::ExpireAt,
                Command::FlushAll,
                Command::FlushDb,
                Command::GeoAdd,
                Command::GeoSearchStore,
                Command::GetDel,
                Command::GetEx,
                Command::GetSet,
                Command::Incr,
                Command::IncrBy,
                Command::IncrByFloat,
                Command::IncrEx,
                Command::LPop,
                Command::LPush,
                Command::Migrate,
                Command::Move,
                Command::MSet,
                Command::MSetEx,
                Command::MSetNx,
                Command::Persist,
                Command::PExpire,
                Command::PExpireAt,
                Command::PSetEx,
                Command::Rename,
                Command::RenameNx,
                Command::Restore,
                Command::RPush,
                Command::Set,
                Command::SetEx,
                Command::SetNx,
                Command::SetRange,
                Command::Sort,
                Command::SwapDb,
                Command::Unlink,
                Command::XAdd,
                Command::XCfgSet,
                Command::XTrim,
                Command::ZAdd,
                Command::ZRem,
            ]
        );
    }
}
