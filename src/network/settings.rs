//! `CONFIG GET` and `CONFIG SET`, over the table of options in
//! [`crate::config::options`].

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::config::options::{lookup, settings, Set, Setting};
use crate::config::{parse_save_rules, Config, SaveRule};
use crate::data::{string2ll, Classes, INVALID_CLASSES};
use crate::network::resp::Value;
use crate::network::{parse_output_limits, ClientClass, OutputLimit, ShutdownFlags};
use crate::pattern::string_match;
use crate::types::quotable;

use super::args::Args;

/// A checked `CONFIG SET` argument, to apply once all are checked.
enum Checked {
    Integer(i64, fn(&Config, i64)),
    Bool(bool, fn(&Config, bool)),
    Unsigned(u64, fn(&Config, u64)),
    Toggle(bool, fn(&Config, bool, bool) -> Result<(), &'static str>),
    Enum(usize, fn(&Config, usize)),
    OutputLimits(Vec<(ClientClass, OutputLimit)>),
    SaveRules(Vec<SaveRule>, fn(&Config, Vec<SaveRule>)),
    Classes(Classes, fn(&Config, Classes)),
    ShutdownFlags(ShutdownFlags, fn(&Config, ShutdownFlags)),
}

// CONFIG GET parameter [parameter ...] | CONFIG SET parameter value
//     [parameter value ...] | CONFIG HELP
pub(super) fn handle_config(config: &Config, args: &[Bytes], in_exec: bool) -> Result<Value> {
    let subcommand = args.bulk(0)?;
    match subcommand.to_ascii_lowercase().as_str() {
        "get" => Ok(config_get(config, &args[1..])),
        "set" => config_set(config, &args[1..], in_exec),
        "help" => Ok(help()),
        _ => bail!(
            "ERR Unsupported CONFIG subcommand: {}",
            quotable(subcommand.as_bytes()).to_ascii_uppercase()
        ),
    }
}

/// As Redis' `configGetCommand`: a name without glob characters is looked
/// up as given, aliases included, and shown as given; a pattern matches
/// every name and alias. Each name is shown once, matched without regard
/// to case.
fn config_get(config: &Config, patterns: &[Bytes]) -> Value {
    fn add<'a>(
        matches: &mut Vec<(&'a [u8], &'static Setting)>,
        name: &'a [u8],
        setting: &'static Setting,
    ) {
        if !matches
            .iter()
            .any(|(seen, _)| seen.eq_ignore_ascii_case(name))
        {
            matches.push((name, setting));
        }
    }
    let mut matches = Vec::new();
    for pattern in patterns {
        if !pattern.iter().any(|b| b"[*?".contains(b)) {
            if let Some(setting) = lookup(pattern) {
                add(&mut matches, pattern, setting);
            }
            continue;
        }
        for setting in settings() {
            for name in setting.names {
                if string_match(pattern, name.as_bytes(), true) {
                    add(&mut matches, name.as_bytes(), setting);
                }
            }
        }
    }
    Value::Map(
        matches
            .into_iter()
            .flat_map(|(name, setting)| {
                [
                    Value::BufBulk(name.to_vec()),
                    Value::Bulk((setting.get)(config)),
                ]
            })
            .collect(),
    )
}

/// As Redis' `configSetCommand`: the first unknown, refused or repeated
/// setting fails it, then the first value that does not parse, and only
/// then are all applied, those that may fail first, so one that fails
/// leaves every other as it was. `in_exec` says it runs inside `EXEC`.
fn config_set(config: &Config, pairs: &[Bytes], in_exec: bool) -> Result<Value> {
    let (pairs, odd) = pairs.as_chunks::<2>();
    if pairs.is_empty() || !odd.is_empty() {
        bail!("ERR wrong number of arguments for 'config|set' command");
    }
    let mut settings: Vec<&Setting> = Vec::with_capacity(pairs.len());
    for pair in pairs {
        let name = &pair[0];
        let Some(setting) = lookup(name) else {
            bail!(
                "ERR Unknown option or number of arguments for CONFIG SET - '{}'",
                one_line(name)
            );
        };
        let failure = if let Set::Refused(reason) = setting.set {
            Some(reason)
        } else if settings.iter().any(|seen| std::ptr::eq(*seen, setting)) {
            Some("duplicate parameter")
        } else {
            None
        };
        if let Some(reason) = failure {
            bail!(set_failed(&one_line(name), reason));
        }
        settings.push(setting);
    }
    let mut checked = Vec::with_capacity(settings.len());
    for (setting, pair) in settings.iter().zip(pairs) {
        let fail = |reason: String| set_failed(own_name(setting, &pair[0]), &reason);
        let value = &pair[1];
        checked.push(check(setting, value, fail)?);
    }
    for ((value, setting), pair) in checked.iter().zip(&settings).zip(pairs) {
        if let Checked::Toggle(on, apply) = *value {
            if let Err(reason) = apply(config, on, in_exec) {
                bail!(set_failed(own_name(setting, &pair[0]), reason));
            }
        }
    }
    for value in checked {
        match value {
            Checked::Integer(n, apply) => apply(config, n),
            Checked::Bool(on, apply) => apply(config, on),
            Checked::Enum(i, apply) => apply(config, i),
            Checked::Unsigned(bytes, apply) => apply(config, bytes),
            Checked::OutputLimits(limits) => config.set_output_limits(&limits),
            Checked::SaveRules(rules, apply) => apply(config, rules),
            Checked::Toggle(..) => {}
            Checked::Classes(classes, apply) => apply(config, classes),
            Checked::ShutdownFlags(flags, apply) => apply(config, flags),
        }
    }
    Ok(Value::String("OK".to_owned()))
}

/// The arguments in a value of a setting that takes several, split at
/// each space as Redis' `sdssplitlen` splits it: an empty value is none,
/// and two spaces in a row make an empty one.
fn split_at_spaces(value: &[u8]) -> Vec<&[u8]> {
    if value.is_empty() {
        Vec::new()
    } else {
        value.split(|&b| b == b' ').collect()
    }
}

/// `yes` or `no`, in any case, or Redis' reason it is neither.
fn yes_no(value: &[u8]) -> Result<bool, String> {
    if value.eq_ignore_ascii_case(b"yes") {
        Ok(true)
    } else if value.eq_ignore_ascii_case(b"no") {
        Ok(false)
    } else {
        Err("argument must be 'yes' or 'no'".to_owned())
    }
}

/// `value` checked as `setting` takes it, or the error `fail` makes of
/// Redis' reason it is refused.
fn check(
    setting: &Setting,
    value: &[u8],
    fail: impl Fn(String) -> anyhow::Error,
) -> Result<Checked> {
    Ok(match setting.set {
        Set::Integer { min, max, apply } => {
            let n = std::str::from_utf8(value)
                .ok()
                .and_then(string2ll)
                .ok_or_else(|| fail("argument couldn't be parsed into an integer".to_owned()))?;
            Checked::Integer(within(n, min, max).map_err(fail)?, apply)
        }
        Set::Memory { min, max, apply } => {
            let n = memtoull(value)
                .ok_or_else(|| fail("argument must be a memory value".to_owned()))?;
            // As Redis reads the amount into a `long long`.
            #[allow(clippy::cast_possible_wrap)]
            let n = n as i64;
            Checked::Integer(within(n, min, max).map_err(fail)?, apply)
        }
        Set::MemoryOrPercent(apply) => {
            Checked::Integer(memory_or_percent(value).map_err(fail)?, apply)
        }
        Set::Bool(apply) => Checked::Bool(yes_no(value).map_err(fail)?, apply),
        Set::Toggle(apply) => Checked::Toggle(yes_no(value).map_err(fail)?, apply),
        Set::UnsignedMemory(apply) => {
            let bytes = memtoull(value)
                .ok_or_else(|| fail("argument must be a memory value".to_owned()))?;
            Checked::Unsigned(bytes, apply)
        }
        Set::Enum { values, apply } => {
            let Some(i) = values
                .iter()
                .position(|name| value.eq_ignore_ascii_case(name.as_bytes()))
            else {
                bail!(fail(format!(
                    "argument(s) must be one of the following: {}",
                    values.join(", ")
                )));
            };
            Checked::Enum(i, apply)
        }
        Set::OutputLimits => Checked::OutputLimits(
            parse_output_limits(&split_at_spaces(value))
                .map_err(|reason| fail(reason.to_owned()))?,
        ),
        Set::SaveRules(apply) => {
            let rules = parse_save_rules(&split_at_spaces(value))
                .ok_or_else(|| fail("Invalid save parameters".to_owned()))?;
            Checked::SaveRules(rules, apply)
        }
        Set::Classes(apply) => Checked::Classes(
            Classes::parse(value).ok_or_else(|| fail(INVALID_CLASSES.to_owned()))?,
            apply,
        ),
        Set::ShutdownFlags(apply) => Checked::ShutdownFlags(
            ShutdownFlags::parse(&split_at_spaces(value))
                .map_err(|reason| fail(reason.to_owned()))?,
            apply,
        ),
        Set::Refused(_) => unreachable!("refused above"),
    })
}

/// `n`, if it is in `min..=max`, or Redis' reason it is not.
fn within(n: i64, min: i64, max: i64) -> Result<i64, String> {
    if (min..=max).contains(&n) {
        Ok(n)
    } else {
        Err(format!(
            "argument must be between {min} and {max} inclusive"
        ))
    }
}

/// An amount of memory, as Redis' `memtoull` reads it: digits, then `b`,
/// `k`, `kb`, `m`, `mb`, `g` or `gb` in any case, or nothing, where `k`,
/// `m` and `g` are powers of 1000 and the others of 1024. As in Redis, no
/// digits count as 0, and more than `u64` holds, before or after the
/// unit, as `u64::MAX`.
pub(crate) fn memtoull(value: &[u8]) -> Option<u64> {
    let digits = value.iter().take_while(|b| b.is_ascii_digit()).count();
    let (number, unit) = value.split_at(digits);
    let unit: u64 = match unit.to_ascii_lowercase().as_slice() {
        b"" | b"b" => 1,
        b"k" => 1000,
        b"kb" => 1024,
        b"m" => 1000 * 1000,
        b"mb" => 1024 * 1024,
        b"g" => 1000 * 1000 * 1000,
        b"gb" => 1024 * 1024 * 1024,
        _ => return None,
    };
    // Redis copies the digits into a buffer of 128 bytes first.
    if digits >= 128 {
        return None;
    }
    let number = number
        .iter()
        .try_fold(0u64, |n, &b| {
            n.checked_mul(10)?.checked_add(u64::from(b - b'0'))
        })
        .unwrap_or(u64::MAX);
    Some(number.saturating_mul(unit))
}

/// An amount of memory, or a percentage of `maxmemory` such as `10%`,
/// which is kept as its negative, as Redis' `numericParseString` and
/// `numericBoundaryCheck` read a `PERCENT_CONFIG` memory setting, or
/// Redis' reason it is neither. As in Redis, an amount past `i64::MAX`
/// wraps, so one that wraps to a negative reads as a percentage, and a
/// percentage is checked to be at most 100 only after.
pub(crate) fn memory_or_percent(value: &[u8]) -> Result<i64, String> {
    let n = if let Some(bytes) = memtoull(value) {
        // As Redis reads the amount into a `long long`.
        #[allow(clippy::cast_possible_wrap)]
        let n = bytes as i64;
        n
    } else {
        match value {
            [digits @ .., b'%'] if !digits.is_empty() => std::str::from_utf8(digits)
                .ok()
                .and_then(string2ll)
                .filter(|&n| n >= 0)
                .map(|n| -n),
            _ => None,
        }
        .ok_or_else(|| "argument must be a memory or percent value".to_owned())?
    };
    if n < -100 {
        return Err("percentage argument must be less or equal to 100".to_owned());
    }
    Ok(n)
}

/// A `PERCENT_CONFIG` memory setting as Redis' `CONFIG GET` shows it: a
/// percentage, kept as its negative, with a `%`.
pub(crate) fn memory_or_percent_text(n: i64) -> String {
    if n < 0 {
        format!("{}%", n.unsigned_abs())
    } else {
        n.to_string()
    }
}

/// The name of `setting` that `given` matched, in Redis' case, as Redis
/// names a setting in an error once the value is checked: an alias is a
/// setting of its own there.
fn own_name(setting: &Setting, given: &[u8]) -> &'static str {
    let names = setting.names.iter();
    let mut matched = names.filter(|name| name.as_bytes().eq_ignore_ascii_case(given));
    matched.next().unwrap_or(&setting.names[0])
}

fn set_failed(name: &str, reason: &str) -> anyhow::Error {
    anyhow::anyhow!("ERR CONFIG SET failed (possibly related to argument '{name}') - {reason}")
}

/// `CONFIG HELP`, as Redis words it.
fn help() -> Value {
    help_reply(
        "CONFIG",
        &[
            "GET <pattern>",
            "    Return parameters matching the glob-like <pattern> and their values.",
            "SET <directive> <value>",
            "    Set the configuration <directive> to <value>.",
            "RESETSTAT",
            "    Reset statistics reported by the INFO command.",
            "REWRITE",
            "    Rewrite the configuration file.",
        ],
    )
}

/// Client text to quote in an error, which must stay on one line: Redis
/// turns line breaks in error replies into spaces.
pub(super) fn one_line(text: &[u8]) -> String {
    String::from_utf8_lossy(text).replace(['\r', '\n'], " ")
}

/// A `HELP` reply, as Redis' `addReplyHelp` gives it: status replies,
/// between a heading naming `command` and the lines for `HELP` itself.
pub(super) fn help_reply(command: &str, lines: &[&str]) -> Value {
    let heading = format!("{command} <subcommand> [<arg> [value] [opt] ...]. Subcommands are:");
    let help = ["HELP", "    Print this help."];
    Value::Array(
        std::iter::once(heading)
            .chain(lines.iter().chain(&help).map(|&line| line.to_owned()))
            .map(Value::String)
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use super::*;
    use crate::config::AofOptions;
    use crate::data::Databases;

    fn call(config: &Config, args: &[&str]) -> Result<Value> {
        let args: Vec<Bytes> = args
            .iter()
            .map(|arg| Bytes::from(arg.to_string()))
            .collect();
        handle_config(config, &args, false)
    }

    fn shown(config: &Config, name: &str) -> Value {
        call(config, &["GET", name]).unwrap()
    }

    fn pair(name: &str, value: &str) -> Value {
        Value::Map(vec![
            Value::BufBulk(name.as_bytes().to_vec()),
            Value::Bulk(value.to_owned()),
        ])
    }

    /// As Redis, whose aliases are settings of their own: an error about a
    /// value names the alias it was given under, in Redis' case.
    #[test]
    fn a_bad_value_is_reported_under_the_name_given() {
        let dbs = Rc::new(Databases::new(1));
        let config = Config::new(0, None, None, AofOptions::default(), dbs, None);
        let range = "argument must be between 0 and 2147483647 inclusive";
        for (given, named) in [
            ("replica-priority", "replica-priority"),
            ("SLAVE-Priority", "slave-priority"),
        ] {
            let error = call(&config, &["SET", given, "-1"]).unwrap_err();
            assert_eq!(error.to_string(), set_failed(named, range).to_string());
        }
    }

    /// Every setting `CONFIG SET` may change takes each end of its range,
    /// or each of its values, which `CONFIG GET` then shows, and every
    /// other refuses, as Redis words it, and keeps its value.
    #[test]
    fn every_setting_round_trips_or_is_refused() {
        let dbs = Rc::new(Databases::new(1));
        let config = Config::new(0, None, None, AofOptions::default(), dbs, None);
        for setting in settings() {
            let name = setting.names[0];
            let values = match setting.set {
                Set::Integer { min, max, .. } | Set::Memory { min, max, .. } => {
                    vec![min.to_string(), max.to_string()]
                }
                Set::Bool(_) => vec!["no".to_owned(), "yes".to_owned()],
                Set::MemoryOrPercent(_) => {
                    vec!["100%".to_owned(), i64::MAX.to_string(), "0".to_owned()]
                }
                Set::UnsignedMemory(_) => vec![u64::MAX.to_string(), "0".to_owned()],
                // Only the value it has: turning the AOF on needs a server's
                // runtime and directory, which the integration tests have.
                Set::Toggle(_) => vec![(setting.get)(&config)],
                Set::Enum { values, .. } => values.iter().map(|&v| v.to_owned()).collect(),
                Set::OutputLimits => vec![
                    "normal 1 2 3 slave 4 5 6 pubsub 7 8 9".to_owned(),
                    "normal 0 0 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60"
                        .to_owned(),
                ],
                Set::SaveRules(_) => vec![String::new(), "3600 1 300 100 60 10000".to_owned()],
                Set::Classes(_) => vec!["KEA".to_owned(), String::new()],
                Set::ShutdownFlags(_) => vec!["save now force".to_owned(), "default".to_owned()],
                Set::Refused(reason) => {
                    let before = shown(&config, name);
                    // A value it does not have, so a wrongly applied one shows.
                    let value = if (setting.get)(&config) == "1" {
                        "2"
                    } else {
                        "1"
                    };
                    let error = call(&config, &["SET", name, value]).unwrap_err();
                    assert_eq!(error.to_string(), set_failed(name, reason).to_string());
                    assert_eq!(shown(&config, name), before, "{name}");
                    continue;
                }
            };
            for value in values {
                assert_eq!(
                    call(&config, &["SET", name, &value]).unwrap(),
                    Value::String("OK".to_owned()),
                    "{name} {value}"
                );
                // `hz` is kept from 1 to 500, as Redis' `updateHZ` keeps it,
                // and less than 16 KiB of backlog counts as 16 KiB, as in
                // Redis.
                let value = match (name, value.as_str()) {
                    ("hz", "0") => "1".to_owned(),
                    ("hz", _) => "500".to_owned(),
                    ("repl-backlog-size", "1") => "16384".to_owned(),
                    // Shown as Redis' `keyspaceEventsFlagsToString` writes it.
                    ("notify-keyspace-events", "KEA") => "AKE".to_owned(),
                    _ => value,
                };
                assert_eq!(shown(&config, name), pair(name, &value), "{name}");
            }
        }
    }

    /// Amounts read as Redis' `memtoull` reads them, overflow included.
    #[test]
    fn memory_amounts_read_as_redis_reads_them() {
        let cases: &[(&str, Option<u64>)] = &[
            ("0", Some(0)),
            ("1", Some(1)),
            ("2b", Some(2)),
            ("3k", Some(3000)),
            ("3KB", Some(3072)),
            ("1m", Some(1_000_000)),
            ("1Mb", Some(1024 * 1024)),
            ("2g", Some(2_000_000_000)),
            ("2gB", Some(2 * 1024 * 1024 * 1024)),
            // No digits count as 0.
            ("", Some(0)),
            ("mb", Some(0)),
            // Past `u64`, before or after the unit, `u64::MAX`.
            ("99999999999999999999", Some(u64::MAX)),
            ("99999999999999999999k", Some(u64::MAX)),
            ("18446744073709552k", Some(u64::MAX)),
            ("18446744073709551k", Some(18_446_744_073_709_551_000)),
            ("18446744073709551615", Some(u64::MAX)),
            ("-1", None),
            ("+1", None),
            (" 1", None),
            ("1.5mb", None),
            ("1tb", None),
            ("1kbb", None),
            ("abc", None),
        ];
        for &(value, expected) in cases {
            assert_eq!(memtoull(value.as_bytes()), expected, "{value:?}");
        }
        // Redis copies the digits into 128 bytes, ending in a NUL.
        assert_eq!(memtoull("0".repeat(127).as_bytes()), Some(0));
        assert_eq!(memtoull("0".repeat(128).as_bytes()), None);
    }

    /// The flags a signal shuts down with, as Redis 8.12 reads and shows
    /// them, checked against it.
    #[test]
    fn shutdown_flags_read_and_show_as_redis_does() {
        const NOT_ONE: &str =
            "argument(s) must be one of the following: default, save, nosave, now, force";
        const BOTH: &str = "shutdown options SAVE and NOSAVE can't be used simultaneously";
        let dbs = Rc::new(Databases::new(1));
        let config = Config::new(0, None, None, AofOptions::default(), dbs, None);
        let name = "shutdown-on-sigint";
        assert_eq!(shown(&config, name), pair(name, "default"));
        for (value, expected) in [
            ("save", "save"),
            ("SAVE NOW", "save now"),
            ("force now save", "save now force"),
            ("default", "default"),
            ("default nosave", "nosave"),
            ("now now", "now"),
            ("nosave force", "nosave force"),
            ("Default", "default"),
            ("default default", "default"),
            ("now force", "now force"),
        ] {
            assert_eq!(
                call(&config, &["SET", name, value]).unwrap(),
                Value::String("OK".to_owned()),
                "{value:?}"
            );
            assert_eq!(shown(&config, name), pair(name, expected), "{value:?}");
        }
        for (value, reason) in [
            ("", NOT_ONE),
            ("save nosave", BOTH),
            ("save  now", NOT_ONE),
            ("bogus", NOT_ONE),
            ("save,now", NOT_ONE),
            (" save", NOT_ONE),
            ("save ", NOT_ONE),
        ] {
            let error = call(&config, &["SET", name, value]).unwrap_err();
            assert_eq!(error.to_string(), set_failed(name, reason).to_string());
            assert_eq!(shown(&config, name), pair(name, "now force"), "{value:?}");
        }
        assert_eq!(
            shown(&config, "shutdown-on-sigterm"),
            pair("shutdown-on-sigterm", "default")
        );
    }
}
