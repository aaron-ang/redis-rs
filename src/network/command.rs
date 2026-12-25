//! `COMMAND` and its subcommands, answered from the metadata table in
//! [`crate::commands`] with Redis' reply shapes.

use anyhow::{bail, Result};
use bytes::Bytes;
use strum::VariantArray;

use crate::commands::{self, Arg, BeginSearch, CommandSpec, FindKeys, KeySpec};
use crate::data;
use crate::network::resp::Value;
use crate::pattern;
use crate::types::{self, Command, RedisError};

use super::args;

/// `COMMAND [subcommand ...]`. The arity of each subcommand is already
/// checked.
pub(super) fn handle_command(args: &[Bytes]) -> Result<Value> {
    let Some(subcommand) = args.first() else {
        return Ok(all_info());
    };
    let rest = &args[1..];
    match subcommand.to_ascii_uppercase().as_slice() {
        b"COUNT" => Ok(Value::Integer(i64::try_from(Command::VARIANTS.len())?)),
        b"DOCS" if rest.is_empty() => Ok(Value::Map(
            Command::VARIANTS
                .iter()
                .flat_map(|command| named_docs(command.spec()))
                .collect(),
        )),
        b"DOCS" => Ok(Value::Map(
            rest.iter()
                .filter_map(|name| commands::lookup(name))
                .flat_map(named_docs)
                .collect(),
        )),
        b"GETKEYS" => get_keys(rest, false),
        b"GETKEYSANDFLAGS" => get_keys(rest, true),
        b"HELP" => Ok(help()),
        b"INFO" if rest.is_empty() => Ok(all_info()),
        b"INFO" => Ok(Value::Array(
            rest.iter()
                .map(|name| commands::lookup(name).map_or(Value::Null, info))
                .collect(),
        )),
        b"LIST" => list(rest),
        _ => bail!(
            "ERR Unsupported COMMAND subcommand: {}",
            types::quotable(subcommand).to_ascii_uppercase()
        ),
    }
}

fn status(s: &str) -> Value {
    Value::String(s.to_owned())
}

fn bulk(s: &str) -> Value {
    Value::Bulk(s.to_owned())
}

fn statuses(items: &[&str]) -> Value {
    Value::Array(items.iter().map(|s| status(s)).collect())
}

/// Flags, as Redis' `addReplyCommandFlags`: a set.
fn flags(items: &[&str]) -> Value {
    Value::Set(items.iter().map(|s| status(s)).collect())
}

fn map(entries: Vec<(&str, Value)>) -> Value {
    Value::Map(
        entries
            .into_iter()
            .flat_map(|(key, value)| [bulk(key), value])
            .collect(),
    )
}

fn all_info() -> Value {
    Value::Array(
        Command::VARIANTS
            .iter()
            .map(|command| info(command.spec()))
            .collect(),
    )
}

/// A command's entry in `COMMAND INFO`, as Redis' `addReplyCommandInfo`.
fn info(spec: &CommandSpec) -> Value {
    let categories: Vec<Value> = spec
        .acl_categories
        .iter()
        .map(|category| Value::String(format!("@{category}")))
        .collect();
    Value::Array(vec![
        bulk(spec.name),
        Value::Integer(spec.arity.into()),
        flags(spec.flags),
        Value::Integer(spec.first_key.into()),
        Value::Integer(spec.last_key.into()),
        Value::Integer(spec.key_step.into()),
        Value::Set(categories),
        Value::Set(spec.tips.iter().map(|tip| bulk(tip)).collect()),
        Value::Set(spec.key_specs.iter().map(key_spec).collect()),
        // As Redis' `addReplyCommandSubCommands`: a set when there are
        // none.
        if spec.subcommands.is_some() {
            Value::Array(spec.implemented_subcommands().map(info).collect())
        } else {
            Value::Set(Vec::new())
        },
    ])
}

fn key_spec(spec: &KeySpec) -> Value {
    let mut entries = Vec::with_capacity(4);
    if let Some(notes) = spec.notes {
        entries.push(("notes", bulk(notes)));
    }
    entries.push(("flags", flags(spec.flags)));
    let (kind, search) = match spec.begin_search {
        BeginSearch::Unknown => ("unknown", Vec::new()),
        BeginSearch::Index(index) => ("index", vec![("index", Value::Integer(index.into()))]),
        BeginSearch::Keyword { keyword, startfrom } => (
            "keyword",
            vec![
                ("keyword", bulk(keyword)),
                ("startfrom", Value::Integer(startfrom.into())),
            ],
        ),
    };
    entries.push((
        "begin_search",
        map(vec![("type", bulk(kind)), ("spec", map(search))]),
    ));
    let (kind, find) = match spec.find_keys {
        FindKeys::Unknown => ("unknown", Vec::new()),
        FindKeys::Range {
            lastkey,
            keystep,
            limit,
        } => (
            "range",
            vec![
                ("lastkey", Value::Integer(lastkey.into())),
                ("keystep", Value::Integer(keystep.into())),
                ("limit", Value::Integer(limit.into())),
            ],
        ),
        FindKeys::Keynum {
            keynumidx,
            firstkey,
            keystep,
        } => (
            "keynum",
            vec![
                ("keynumidx", Value::Integer(keynumidx.into())),
                ("firstkey", Value::Integer(firstkey.into())),
                ("keystep", Value::Integer(keystep.into())),
            ],
        ),
    };
    entries.push((
        "find_keys",
        map(vec![("type", bulk(kind)), ("spec", map(find))]),
    ));
    map(entries)
}

/// A command's name, then its docs, as one entry of `COMMAND DOCS`' map.
fn named_docs(spec: &CommandSpec) -> [Value; 2] {
    [bulk(spec.name), docs(spec)]
}

/// A command's docs, as Redis' `addReplyCommandDocs`.
fn docs(spec: &CommandSpec) -> Value {
    let docs = &spec.docs;
    let mut entries = Vec::new();
    if let Some(summary) = docs.summary {
        entries.push(("summary", bulk(summary)));
    }
    if let Some(since) = docs.since {
        entries.push(("since", bulk(since)));
    }
    entries.push(("group", bulk(docs.group)));
    if let Some(complexity) = docs.complexity {
        entries.push(("complexity", bulk(complexity)));
    }
    if !docs.doc_flags.is_empty() {
        entries.push(("doc_flags", flags(docs.doc_flags)));
    }
    if let Some(since) = docs.deprecated_since {
        entries.push(("deprecated_since", bulk(since)));
    }
    if let Some(replaced_by) = docs.replaced_by {
        entries.push(("replaced_by", bulk(replaced_by)));
    }
    if let Some(history) = docs.history {
        let history = history
            .iter()
            .map(|(since, change)| Value::Array(vec![bulk(since), bulk(change)]))
            .collect();
        entries.push(("history", Value::Set(history)));
    }
    if let Some(arguments) = docs.arguments {
        entries.push(("arguments", args_docs(arguments)));
    }
    if spec.subcommands.is_some() {
        let subcommands = spec
            .implemented_subcommands()
            .flat_map(named_docs)
            .collect();
        entries.push(("subcommands", Value::Map(subcommands)));
    }
    map(entries)
}

/// Arguments in `COMMAND DOCS`, as Redis' `addReplyCommandArgList`.
fn args_docs(arguments: &[Arg]) -> Value {
    Value::Array(
        arguments
            .iter()
            .map(|arg| {
                let mut entries = vec![("name", bulk(arg.name)), ("type", bulk(arg.kind))];
                if let Some(text) = arg.display_text {
                    entries.push(("display_text", bulk(text)));
                }
                if let Some(index) = arg.key_spec_index {
                    entries.push(("key_spec_index", Value::Integer(index)));
                }
                for (name, value) in [
                    ("token", arg.token),
                    ("summary", arg.summary),
                    ("since", arg.since),
                    ("deprecated_since", arg.deprecated_since),
                ] {
                    if let Some(value) = value {
                        entries.push((name, bulk(value)));
                    }
                }
                if !arg.flags.is_empty() {
                    entries.push(("flags", flags(arg.flags)));
                }
                if let Some(arguments) = arg.arguments {
                    entries.push(("arguments", args_docs(arguments)));
                }
                map(entries)
            })
            .collect(),
    )
}

fn help() -> Value {
    statuses(&[
        "COMMAND <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "(no subcommand)",
        "    Return details about all Redis commands.",
        "COUNT",
        "    Return the total number of commands in this Redis server.",
        "LIST",
        "    Return a list of all commands in this Redis server.",
        "INFO [<command-name> ...]",
        "    Return details about multiple Redis commands.",
        "    If no command names are given, documentation details for all",
        "    commands are returned.",
        "DOCS [<command-name> ...]",
        "    Return documentation details about multiple Redis commands.",
        "    If no command names are given, documentation details for all",
        "    commands are returned.",
        "GETKEYS <full-command>",
        "    Return the keys from a full Redis command.",
        "GETKEYSANDFLAGS <full-command>",
        "    Return the keys and the access flags from a full Redis command.",
        "HELP",
        "    Print this help.",
    ])
}

/// `COMMAND LIST [FILTERBY MODULE name | ACLCAT category | PATTERN glob]`:
/// each command's name followed by its implemented subcommands', as
/// `config|get`.
fn list(options: &[Bytes]) -> Result<Value> {
    let specs = Command::VARIANTS.iter().flat_map(|command| {
        let spec = command.spec();
        std::iter::once(spec).chain(spec.implemented_subcommands())
    });
    // As Redis, a lone FILTERBY with its two arguments, or nothing.
    let specs: Vec<&CommandSpec> = match options {
        [] => specs.collect(),
        [filterby, kind, arg] if args::is_option(filterby, b"filterby") => {
            if args::is_option(kind, b"module") {
                // No modules are loaded.
                Vec::new()
            } else if args::is_option(kind, b"aclcat") {
                // An unknown category matches nothing.
                specs
                    .filter(|spec| {
                        spec.acl_categories
                            .iter()
                            .any(|category| args::is_option(arg, category.as_bytes()))
                    })
                    .collect()
            } else if args::is_option(kind, b"pattern") {
                // Redis matches names without regard to case.
                specs
                    .filter(|spec| pattern::string_match(arg, spec.name.as_bytes(), true))
                    .collect()
            } else {
                bail!(RedisError::SyntaxError)
            }
        }
        _ => bail!(RedisError::SyntaxError),
    };
    Ok(Value::Array(
        specs.into_iter().map(|spec| bulk(spec.name)).collect(),
    ))
}

/// Ordered as Redis lists key flags.
const OW_UPDATE: &[&str] = &["OW", "update"];
const RW_UPDATE: &[&str] = &["RW", "update"];
const RW_ACCESS_UPDATE: &[&str] = &["RW", "access", "update"];
const RO_ACCESS: &[&str] = &["RO", "access"];
const RW_ACCESS_DELETE: &[&str] = &["RW", "access", "delete"];
const RW_DELETE: &[&str] = &["RW", "delete"];
const RM_DELETE: &[&str] = &["RM", "delete"];
const NO_FLAGS: &[&str] = &[];

/// A key's position among the command's words, and its flags.
pub(crate) type Key = (usize, &'static [&'static str]);

/// A command's own rule for finding its keys in its words.
type GetKeys = fn(&[Bytes]) -> Vec<Key>;

/// `COMMAND GETKEYS` and `GETKEYSANDFLAGS`, as Redis'
/// `getKeysSubcommandImpl`. `argv` is the full command, with its name.
fn get_keys(argv: &[Bytes], with_flags: bool) -> Result<Value> {
    let command = argv.first().and_then(|name| commands::parse_command(name));
    let spec = match (command, argv.get(1)) {
        (Some(command), Some(sub)) if command.has_subcommands() => {
            command.subcommand(sub).filter(|sub| sub.is_implemented())
        }
        (command, _) => command.map(Command::spec),
    };
    let Some(spec) = spec else {
        bail!("ERR Invalid command specified")
    };
    let has_keys = spec
        .key_specs
        .iter()
        .any(|key| !key.flags.contains(&"not_key"));
    let proc = getkeys_proc(spec);
    if proc.is_none() && !has_keys {
        bail!("ERR The command has no key arguments")
    }
    let words = i64::try_from(argv.len())?;
    let arity = i64::from(spec.arity);
    if (arity > 0 && words != arity) || words < -arity {
        bail!("ERR Invalid number of arguments specified for command")
    }
    let keys = find_keys(spec, argv);
    if keys.is_empty() {
        if spec.has_flag("no_mandatory_keys") {
            return Ok(Value::Array(Vec::new()));
        }
        bail!("ERR Invalid arguments specified for command")
    }
    Ok(Value::Array(
        keys.into_iter()
            .map(|(pos, flags)| {
                let key = Value::BufBulk(argv[pos].to_vec());
                if with_flags {
                    Value::Array(vec![key, self::flags(flags)])
                } else {
                    key
                }
            })
            .collect(),
    ))
}

/// Where the keys are among the words of `argv`, the full command with its
/// name, as Redis' `getKeysFromCommandWithSpecs`: none for a command
/// without keys, or whose words do not give them.
pub(crate) fn key_positions(command: Command, argv: &[Bytes]) -> Vec<usize> {
    let spec = match argv.get(1) {
        Some(sub) if command.has_subcommands() => command.subcommand(sub),
        _ => Some(command.spec()),
    };
    spec.map_or_else(Vec::new, |spec| {
        find_keys(spec, argv)
            .into_iter()
            .map(|(pos, _)| pos)
            .collect()
    })
}

/// The keys of `argv`, the full command with its name: as Redis, from the
/// key specs if their flags hold, else by the command's own rule.
pub(crate) fn find_keys(spec: &CommandSpec, argv: &[Bytes]) -> Vec<Key> {
    let has_keys = spec
        .key_specs
        .iter()
        .any(|key| !key.flags.contains(&"not_key"));
    let variable_flags = spec
        .key_specs
        .iter()
        .any(|key| key.flags.contains(&"variable_flags"));
    (has_keys && !variable_flags)
        .then(|| keys_from_specs(spec, argv))
        .flatten()
        .or_else(|| getkeys_proc(spec).map(|proc| proc(argv)))
        .unwrap_or_default()
}

/// The keys the command's key specs find, as Redis'
/// `getKeysUsingKeySpecs`, or `None` if a spec cannot find them all.
fn keys_from_specs(spec: &CommandSpec, argv: &[Bytes]) -> Option<Vec<Key>> {
    let words = i64::try_from(argv.len()).ok()?;
    let mut keys = Vec::new();
    for key_spec in spec.key_specs {
        if key_spec.flags.contains(&"not_key") {
            continue;
        }
        let first = match key_spec.begin_search {
            // As Redis' `getKeysUsingKeySpecs`, which leaves these keys to
            // the command's own rule.
            BeginSearch::Unknown => return None,
            BeginSearch::Index(index) => i64::from(index),
            BeginSearch::Keyword { keyword, startfrom } => {
                // Forward up to the next-to-last word, or back down to the
                // second: a keyword is followed by a key. As in Redis, a
                // `startfrom` of 0 starts past the end and finds nothing.
                let startfrom = i64::from(startfrom);
                let found = match startfrom {
                    1.. => (startfrom..words - 1).find(|&i| word_is(argv, i, keyword)),
                    ..0 => (2..=words + startfrom)
                        .rev()
                        .find(|&i| word_is(argv, i, keyword)),
                    0 => None,
                };
                // Without the keyword, the spec has no keys.
                match found {
                    Some(i) => i + 1,
                    None => continue,
                }
            }
        };
        let (first, last, keystep) = match key_spec.find_keys {
            FindKeys::Range {
                lastkey,
                keystep,
                limit,
            } => {
                let lastkey = i64::from(lastkey);
                let last = if lastkey >= 0 {
                    first + lastkey
                } else if limit == 0 {
                    words + lastkey
                } else {
                    // Redis only has a limit with a last key of -1: the keys
                    // in the first 1/limit of the words left.
                    first + ((words - first) / i64::from(limit) + lastkey)
                };
                (first, last, keystep)
            }
            FindKeys::Unknown => return None,
            FindKeys::Keynum {
                keynumidx,
                firstkey,
                keystep,
            } => {
                // As Redis: a count that is not a canonical integer, or is
                // negative or too large for the words, fails the spec.
                let numkeys = usize::try_from(first + i64::from(keynumidx))
                    .ok()
                    .and_then(|i| argv.get(i))
                    .and_then(|word| std::str::from_utf8(word).ok())
                    .and_then(data::string2ll)
                    .filter(|&n| n >= 0)?;
                let step = i64::from(keystep);
                let first = first + i64::from(firstkey);
                if step <= 0 || first < 0 || numkeys - 1 > (words - 1 - first) / step {
                    return None;
                }
                (first, first + (numkeys - 1) * step, keystep)
            }
        };
        // A key out of bounds is a syntax error.
        if last >= words || last < first || first >= words {
            return None;
        }
        let first = usize::try_from(first).ok()?;
        let last = usize::try_from(last).ok()?;
        let step = usize::try_from(keystep).ok().filter(|&step| step > 0)?;
        keys.extend(
            (first..=last)
                .step_by(step)
                .map(|pos| (pos, key_spec.flags)),
        );
        if key_spec.flags.contains(&"incomplete") {
            return None;
        }
    }
    Some(keys)
}

/// Whether word `i` of `argv` is `keyword`, as Redis' `strcasecmp`.
fn word_is(argv: &[Bytes], i: i64, keyword: &str) -> bool {
    usize::try_from(i)
        .ok()
        .and_then(|i| argv.get(i))
        .is_some_and(|word| args::is_option(word, keyword.as_bytes()))
}

/// The command's own key rule, which Redis uses when its key specs cannot
/// give the keys or their flags.
fn getkeys_proc(spec: &CommandSpec) -> Option<GetKeys> {
    match spec.name {
        "delex" => Some(delex_keys),
        "migrate" => Some(migrate_keys),
        "msetex" => Some(msetex_keys),
        "set" => Some(set_keys),
        "sort" => Some(sort_keys),
        "sort_ro" => Some(sort_ro_keys),
        "xread" => Some(xread_keys),
        _ => None,
    }
}

/// As Redis' `migrateGetKeys`: the key, or with `KEYS`, every word after
/// it, unless the key is not empty, which `MIGRATE` then refuses.
fn migrate_keys(argv: &[Bytes]) -> Vec<Key> {
    let (mut first, mut num) = (3, 1);
    let mut i = 6;
    while i < argv.len() {
        let word = &argv[i];
        if args::is_option(word, b"keys") {
            if argv[3].is_empty() {
                first = i + 1;
                num = argv.len() - first;
            } else {
                num = 0;
            }
            break;
        }
        if args::is_option(word, b"auth") {
            i += 1;
        } else if args::is_option(word, b"auth2") {
            i += 2;
        }
        i += 1;
    }
    (first..first + num)
        .map(|pos| (pos, RW_ACCESS_DELETE))
        .collect()
}

/// As Redis' `sortGetKeys`: the key, and the last `STORE` key, skipping
/// the values of `LIMIT`, `GET` and `BY`.
fn sort_keys(argv: &[Bytes]) -> Vec<Key> {
    let mut keys = vec![(1, RO_ACCESS)];
    let mut store = None;
    let mut i = 2;
    while i < argv.len() {
        let word = &argv[i];
        if args::is_option(word, b"limit") {
            i += 2;
        } else if args::is_option(word, b"get") || args::is_option(word, b"by") {
            i += 1;
        } else if args::is_option(word, b"store") && i + 1 < argv.len() {
            store = Some(i + 1);
            i += 1;
        }
        i += 1;
    }
    keys.extend(store.map(|pos| (pos, OW_UPDATE)));
    keys
}

/// As Redis' `sortROGetKeys`: only the key.
fn sort_ro_keys(_argv: &[Bytes]) -> Vec<Key> {
    vec![(1, RO_ACCESS)]
}

/// As Redis' `delexGetKeys`: a condition reads the value before the key
/// is deleted.
fn delex_keys(argv: &[Bytes]) -> Vec<Key> {
    let condition = argv.iter().skip(2).any(|word| {
        [&b"ifeq"[..], b"ifne", b"ifdeq", b"ifdne"]
            .iter()
            .any(|name| args::is_option(word, name))
    });
    vec![(1, if condition { RW_DELETE } else { RM_DELETE })]
}

/// As Redis' `msetexGetKeys`, for a count its key spec cannot read: the
/// count as C's `atoi` reads it, and the keys without flags.
fn msetex_keys(argv: &[Bytes]) -> Vec<Key> {
    let Some(count) = argv.get(1) else {
        return Vec::new();
    };
    let num = atoi(count);
    let pairs = (argv.len() - 2) / 2;
    match usize::try_from(num) {
        Ok(num) if num >= 1 && num <= pairs => (0..num).map(|i| (2 + 2 * i, NO_FLAGS)).collect(),
        _ => Vec::new(),
    }
}

/// `word` as glibc's `atoi`: `strtol` in base 10, which skips leading
/// white space, takes a sign and stops at the first other byte, then cut
/// to an `int`.
pub(super) fn atoi(word: &[u8]) -> i32 {
    let word = word
        .iter()
        .position(|b| !b" \t\n\x0b\x0c\r".contains(b))
        .map_or(&[][..], |start| &word[start..]);
    let (negative, digits) = match word.first() {
        Some(b'-') => (true, &word[1..]),
        Some(b'+') => (false, &word[1..]),
        _ => (false, word),
    };
    let mut n: i64 = 0;
    for &b in digits.iter().take_while(|b| b.is_ascii_digit()) {
        let digit = i64::from(b - b'0');
        n = if negative {
            n.saturating_mul(10).saturating_sub(digit)
        } else {
            n.saturating_mul(10).saturating_add(digit)
        };
    }
    // `strtol` saturates, and the cast to `int` keeps the low 32 bits.
    #[allow(clippy::cast_possible_truncation)]
    let n = n as i32;
    n
}

/// As Redis' `setGetKeys`: `GET` reads the old value, and a condition
/// compares it.
fn set_keys(argv: &[Bytes]) -> Vec<Key> {
    let mut get = false;
    let mut condition = false;
    for word in argv.iter().skip(3) {
        if args::is_option(word, b"get") {
            get = true;
        } else if [&b"ifeq"[..], b"ifne", b"ifdeq", b"ifdne"]
            .iter()
            .any(|name| args::is_option(word, name))
        {
            condition = true;
        }
    }
    let flags = match (get, condition) {
        (true, _) => RW_ACCESS_UPDATE,
        (false, true) => RW_UPDATE,
        (false, false) => OW_UPDATE,
    };
    vec![(1, flags)]
}

/// As Redis' `xreadGetKeys`: the keys are the first half of the words
/// after the first `STREAMS` that is not an option's value.
fn xread_keys(argv: &[Bytes]) -> Vec<Key> {
    let mut streams = None;
    let mut i = 1;
    while i < argv.len() {
        let word = &argv[i];
        if ["block", "count", "maxcount", "maxsize", "claim"]
            .iter()
            .any(|option| args::is_option(word, option.as_bytes()))
        {
            i += 1;
        } else if args::is_option(word, b"group") {
            i += 2;
        } else if args::is_option(word, b"streams") {
            streams = Some(i);
            break;
        } else if !args::is_option(word, b"noack") {
            break;
        }
        i += 1;
    }
    let Some(streams) = streams else {
        return Vec::new();
    };
    let num = argv.len() - streams - 1;
    if num == 0 || !num.is_multiple_of(2) {
        return Vec::new();
    }
    (streams + 1..=streams + num / 2)
        .map(|pos| (pos, RO_ACCESS))
        .collect()
}
