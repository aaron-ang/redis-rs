//! `CONFIG GET` and `CONFIG SET`, over the table of options in
//! [`crate::config::options`].

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::config::options::{self, Set, Setting};
use crate::config::{self, Config, SaveRule};
use crate::data::{self, Classes, INVALID_CLASSES};
use crate::network::resp::Value;
use crate::network::{
    self, AuthClients, ClientClass, OutputLimit, ShutdownFlags, TlsField, TlsValue,
};
use crate::pattern;
use crate::types;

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
    Applied(Box<Checked>, fn(&Config) -> Result<(), String>),
    Tls(TlsField, TlsValue),
}

// CONFIG GET parameter [parameter ...] | CONFIG SET parameter value
//     [parameter value ...] | CONFIG RESETSTAT | CONFIG HELP
pub(super) fn handle_config(config: &Config, args: &[Bytes], in_exec: bool) -> Result<Value> {
    let subcommand = args.bulk(0)?;
    match subcommand.to_ascii_lowercase().as_str() {
        "get" => Ok(config_get(config, &args[1..])),
        "set" => config_set(config, &args[1..], in_exec),
        "resetstat" => {
            reset_stats(config);
            Ok(Value::String("OK".into()))
        }
        "help" => Ok(help()),
        _ => bail!(
            "ERR Unsupported CONFIG subcommand: {}",
            types::quotable(subcommand.as_bytes()).to_ascii_uppercase()
        ),
    }
}

/// As Redis' `configResetStatCommand`: count the statistics `INFO` shows,
/// and the commands' latency histograms, from zero again. The latency
/// monitor and the slow log keep theirs, as do the ACL's.
fn reset_stats(config: &Config) {
    config.clients.reset_stats();
    super::active_expire::reset_stats(config);
    config.maxmemory.reset_stats();
    config.replication.reset_rdb_saves();
    config.aof_rewrites.reset_stats();
    config.commandstats.reset();
    config.net.reset();
    config.latency.reset_histograms();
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
            if let Some(setting) = options::lookup(pattern) {
                add(&mut matches, pattern, setting);
            }
            continue;
        }
        for setting in options::settings().iter().filter(|setting| !setting.hidden) {
            for name in setting.names {
                if pattern::string_match(pattern, name.as_bytes(), true) {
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
/// setting fails it, then, as [`set_all`] sets them, the first value
/// that does not parse, or the first that fails to apply, which leaves
/// every setting as it was. `in_exec` says it runs inside `EXEC`.
fn config_set(config: &Config, pairs: &[Bytes], in_exec: bool) -> Result<Value> {
    let (pairs, odd) = pairs.as_chunks::<2>();
    if pairs.is_empty() || !odd.is_empty() {
        bail!("ERR wrong number of arguments for 'config|set' command");
    }
    let mut settings: Vec<&Setting> = Vec::with_capacity(pairs.len());
    for pair in pairs {
        let name = &pair[0];
        let Some(setting) = options::lookup(name) else {
            bail!(
                "ERR Unknown option or number of arguments for CONFIG SET - '{}'",
                one_line(name)
            );
        };
        // TODO(#12): Redis refuses the configs flagged `DENY_LOADING_CONFIG` (such as `dir` and
        // `repl-diskless-load`) while a load runs; here `CONFIG SET` accepts them during a load.
        // Fix: refuse such settings while `config.loading` is active, with Redis' error.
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
    // Each named as given, but in Redis' case, as Redis names a setting
    // once its value is checked.
    let named: Vec<(&Setting, &str)> = settings
        .iter()
        .zip(pairs)
        .map(|(setting, pair)| (*setting, own_name(setting, &pair[0])))
        .collect();
    let values: Vec<&[u8]> = pairs.iter().map(|pair| &pair[1][..]).collect();
    set_all(config, &named, &values, in_exec)?;
    Ok(Value::String("OK".to_owned()))
}

/// Set each of `settings`, with the name to give it in an error, to its
/// value in `values`, as Redis' `configSetCommand` does once it has found
/// them: every value is checked, then the old ones are kept, then every
/// value is set, in the order given, then those with something to apply,
/// the toggles and each [`Set::Applied`], are applied, in the order given
/// too, so each sees every other value set. One that fails puts every
/// setting back, as [`restore`] does.
///
/// # Errors
/// Returns Redis' error for the first value that does not parse, or the
/// first value that fails to apply.
fn set_all(
    config: &Config,
    settings: &[(&Setting, &str)],
    values: &[&[u8]],
    in_exec: bool,
) -> Result<()> {
    let mut checked = Vec::with_capacity(settings.len());
    for (&(setting, name), value) in settings.iter().zip(values) {
        let fail = |reason: String| set_failed(name, &reason);
        checked.push(check(setting, value, fail)?);
    }
    let old: Vec<String> = settings
        .iter()
        .map(|(setting, _)| (setting.get)(config))
        .collect();
    for value in &checked {
        value.set(config);
    }
    for (value, &(_, name)) in checked.iter().zip(settings) {
        if let Err(reason) = value.apply(config, in_exec) {
            restore(config, settings, &old, in_exec);
            bail!(set_failed(name, &reason));
        }
    }
    // As Redis' `clientsCron` checks every client against new output
    // limits, idle ones included: only once they hold, so a `CONFIG SET`
    // that fails disconnects none.
    if checked
        .iter()
        .any(|value| matches!(value, Checked::OutputLimits(_)))
    {
        config.pubsub.check_limits();
    }
    Ok(())
}

/// Put each of `settings` back to its value in `old`, as Redis'
/// `restoreBackupConfig`: every value is set, then the toggles and each
/// [`Set::Applied`] are applied again, each with its old value, which
/// undoes one that was applied. What fails is logged, as Redis logs it.
fn restore(config: &Config, settings: &[(&Setting, &str)], old: &[String], in_exec: bool) {
    let mut checked = Vec::with_capacity(settings.len());
    for (&(setting, name), old) in settings.iter().zip(old) {
        match check(setting, old.as_bytes(), |reason| anyhow::anyhow!(reason)) {
            Ok(value) => {
                value.set(config);
                checked.push((name, value));
            }
            Err(reason) => eprintln!(
                "Failed restoring failed CONFIG SET command. Error setting {name} to \
                 '{old}': {reason}"
            ),
        }
    }
    for (name, value) in checked {
        if let Err(reason) = value.apply(config, in_exec) {
            eprintln!(
                "Failed applying restored CONFIG SET command. Error applying {name}: {reason}"
            );
        }
    }
}

impl Checked {
    /// Set the value, as Redis' `performInterfaceSet`, but for a toggle,
    /// which [`Checked::apply`] sets as it applies it.
    fn set(&self, config: &Config) {
        match self {
            Checked::Integer(n, apply) => apply(config, *n),
            Checked::Bool(on, apply) => apply(config, *on),
            Checked::Enum(i, apply) => apply(config, *i),
            Checked::Unsigned(bytes, apply) => apply(config, *bytes),
            Checked::OutputLimits(limits) => config.store_output_limits(limits),
            Checked::SaveRules(rules, apply) => apply(config, rules.clone()),
            Checked::Toggle(..) => {}
            Checked::Classes(classes, apply) => apply(config, *classes),
            Checked::ShutdownFlags(flags, apply) => apply(config, *flags),
            Checked::Applied(value, _) => value.set(config),
            Checked::Tls(field, value) => config.tls.store(*field, value),
        }
    }

    /// Apply the value, as Redis' `apply` functions, which only a toggle
    /// and a [`Set::Applied`] have here. A toggle that does not change
    /// does nothing.
    ///
    /// # Errors
    /// Returns Redis' reason the value cannot be applied.
    fn apply(&self, config: &Config, in_exec: bool) -> Result<(), String> {
        match self {
            Checked::Toggle(on, apply) => apply(config, *on, in_exec).map_err(ToOwned::to_owned),
            Checked::Applied(_, apply) => apply(config),
            _ => Ok(()),
        }
    }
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
    check_set(setting.set, value, &fail)
}

/// `value` checked as `set` takes it, as [`check`].
fn check_set(set: Set, value: &[u8], fail: &impl Fn(String) -> anyhow::Error) -> Result<Checked> {
    Ok(match set {
        Set::Applied { set, apply } => {
            Checked::Applied(Box::new(check_set(*set, value, fail)?), apply)
        }
        Set::Integer { min, max, apply } => {
            let n = std::str::from_utf8(value)
                .ok()
                .and_then(data::string2ll)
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
        Set::Enum { values, apply } => Checked::Enum(one_of(values, value).map_err(fail)?, apply),
        Set::OutputLimits => Checked::OutputLimits(
            network::parse_output_limits(&split_at_spaces(value))
                .map_err(|reason| fail(reason.to_owned()))?,
        ),
        Set::SaveRules(apply) => {
            let rules = config::parse_save_rules(&split_at_spaces(value))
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
        Set::Tls(field) => Checked::Tls(
            field,
            match field {
                TlsField::Port => {
                    let n = std::str::from_utf8(value)
                        .ok()
                        .and_then(data::string2ll)
                        .ok_or_else(|| {
                            fail("argument couldn't be parsed into an integer".to_owned())
                        })?;
                    let port = within(n, 0, u16::MAX.into()).map_err(fail)?;
                    TlsValue::Port(u16::try_from(port).unwrap_or_default())
                }
                TlsField::AuthClients => TlsValue::AuthClients(AuthClients::from_index(
                    one_of(&AuthClients::NAMES, value).map_err(fail)?,
                )),
                TlsField::Replication | TlsField::Cluster => {
                    TlsValue::Bool(yes_no(value).map_err(fail)?)
                }
                // As Redis keeps an empty one as none. A name that is not
                // UTF-8 is refused, where Redis takes any bytes, rather
                // than changed into one that names another file.
                _ => TlsValue::Text(if value.is_empty() {
                    None
                } else {
                    Some(
                        String::from_utf8(value.to_vec())
                            .map_err(|_| fail("argument must be valid UTF-8".to_owned()))?,
                    )
                }),
            },
        ),
        Set::Refused(_) => unreachable!("refused above"),
    })
}

/// The index of `value` in `values`, in any case, or Redis' reason it is
/// none of them.
fn one_of(values: &[&str], value: &[u8]) -> Result<usize, String> {
    values
        .iter()
        .position(|name| value.eq_ignore_ascii_case(name.as_bytes()))
        .ok_or_else(|| {
            format!(
                "argument(s) must be one of the following: {}",
                values.join(", ")
            )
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
                .and_then(data::string2ll)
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
        for setting in options::settings() {
            let name = setting.names[0];
            // One applied as it is set, as the value it sets.
            let set = match setting.set {
                Set::Applied { set, .. } => *set,
                set => set,
            };
            let values = match set {
                Set::Applied { .. } => unreachable!("not nested"),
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
                // `tls-port`, `tls-replication` and `tls-cluster` too, whose
                // context needs files.
                Set::Toggle(_)
                | Set::Tls(TlsField::Port | TlsField::Replication | TlsField::Cluster) => {
                    vec![(setting.get)(&config)]
                }
                // Any file or list while TLS is off, which only the
                // integration tests turn on.
                Set::Tls(TlsField::AuthClients) => {
                    AuthClients::NAMES.iter().map(|&v| v.to_owned()).collect()
                }
                Set::Tls(_) => vec!["x".to_owned(), String::new()],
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

    /// What the toggles and the number of [`rollback_settings`] were
    /// set to, in order, and their values. Each toggle and apply returns a
    /// `Result`, as [`Set`] takes them, whether or not it fails.
    #[allow(clippy::unnecessary_wraps)]
    mod fake {
        use std::cell::{Cell, RefCell};

        use crate::config::Config;

        thread_local! {
            pub(super) static LOG: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
            pub(super) static FIRST: Cell<bool> = const { Cell::new(false) };
            pub(super) static SECOND: Cell<bool> = const { Cell::new(false) };
            pub(super) static NUMBER: Cell<i64> = const { Cell::new(1) };
        }

        fn log(entry: String) {
            LOG.with_borrow_mut(|log| log.push(entry));
        }

        pub(super) fn first(_: &Config, on: bool, _: bool) -> Result<(), &'static str> {
            log(format!("first {on}"));
            FIRST.set(on);
            Ok(())
        }

        /// Fails to turn on, as a toggle whose start fails.
        pub(super) fn second(_: &Config, on: bool, _: bool) -> Result<(), &'static str> {
            log(format!("second {on}"));
            if on && !SECOND.get() {
                return Err("cannot start");
            }
            SECOND.set(on);
            Ok(())
        }

        pub(super) fn number(_: &Config, n: i64) {
            log(format!("number {n}"));
            NUMBER.set(n);
        }

        pub(super) fn resize(_: &Config) -> Result<(), String> {
            log(format!("resize {}", NUMBER.get()));
            Ok(())
        }

        pub(super) fn yes_no(on: bool) -> String {
            if on { "yes" } else { "no" }.to_owned()
        }
    }

    /// Two toggles, a number, and a number applied once set, apart from
    /// the table of options.
    fn rollback_settings() -> [(&'static Setting, &'static str); 4] {
        static SETTINGS: [Setting; 4] = [
            Setting {
                names: &["first"],
                hidden: false,
                get: |_| fake::yes_no(fake::FIRST.get()),
                set: Set::Toggle(fake::first),
            },
            Setting {
                names: &["number"],
                hidden: false,
                get: |_| fake::NUMBER.get().to_string(),
                set: Set::Integer {
                    min: 0,
                    max: 9,
                    apply: fake::number,
                },
            },
            Setting {
                names: &["second"],
                hidden: false,
                get: |_| fake::yes_no(fake::SECOND.get()),
                set: Set::Toggle(fake::second),
            },
            Setting {
                names: &["size"],
                hidden: false,
                get: |_| fake::NUMBER.get().to_string(),
                set: Set::Applied {
                    set: &Set::Integer {
                        min: 0,
                        max: 9,
                        apply: fake::number,
                    },
                    apply: fake::resize,
                },
            },
        ];
        [
            (&SETTINGS[0], "first"),
            (&SETTINGS[1], "number"),
            (&SETTINGS[2], "second"),
            (&SETTINGS[3], "size"),
        ]
    }

    /// As Redis' `configSetCommand`: every value is set, then those that
    /// may fail are applied in the order given, and when one fails, as
    /// `restoreBackupConfig`, every value is set back and applied again,
    /// a toggle that had started stopping again.
    #[test]
    fn a_failed_apply_puts_back_every_setting() {
        let dbs = Rc::new(Databases::new(1));
        let config = Config::new(0, None, None, AofOptions::default(), dbs, None);
        let all = rollback_settings();
        let settings = &all[..3];
        let values: [&[u8]; 3] = [b"yes", b"5", b"yes"];
        let error = set_all(&config, settings, &values, false).unwrap_err();
        assert_eq!(
            error.to_string(),
            set_failed("second", "cannot start").to_string()
        );
        assert_eq!(
            fake::LOG.take(),
            [
                "number 5",
                "first true",
                "second true",
                // Put back: the values set, then those applied, applied again.
                "number 1",
                "first false",
                "second false",
            ]
        );
        assert!(!fake::FIRST.get());
        assert!(!fake::SECOND.get());
        assert_eq!(fake::NUMBER.get(), 1);
        // None failing, each is set, then applied, once.
        let values: [&[u8]; 3] = [b"yes", b"7", b"no"];
        assert!(set_all(&config, settings, &values, false).is_ok());
        assert_eq!(fake::LOG.take(), ["number 7", "first true", "second false"]);
    }

    /// A value applied once set, as `repl-backlog-size` resizes the
    /// backlog, is applied in the order given, so a toggle given before
    /// it that fails stops it, and applied again once put back.
    #[test]
    fn a_value_applied_once_set_is_applied_in_order() {
        let dbs = Rc::new(Databases::new(1));
        let config = Config::new(0, None, None, AofOptions::default(), dbs, None);
        let [_, _, second, size] = rollback_settings();
        fake::SECOND.set(false);
        fake::NUMBER.set(1);
        let values: [&[u8]; 2] = [b"yes", b"3"];
        assert!(set_all(&config, &[second, size], &values, false).is_err());
        assert_eq!(
            fake::LOG.take(),
            [
                "number 3",
                "second true",
                // Put back, then applied with the old value.
                "number 1",
                "second false",
                "resize 1",
            ]
        );
        let values: [&[u8]; 2] = [b"4", b"yes"];
        assert!(set_all(&config, &[size, second], &values, false).is_err());
        assert_eq!(
            fake::LOG.take(),
            [
                "number 4",
                "resize 4",
                "second true",
                "number 1",
                "resize 1",
                "second false",
            ]
        );
    }

    /// What `CONFIG GET` shows of each setting `CONFIG SET` takes back, as
    /// a failed `CONFIG SET` puts its old values back.
    #[test]
    fn every_value_shown_is_one_config_set_takes() {
        let dbs = Rc::new(Databases::new(1));
        let config = Config::new(0, None, None, AofOptions::default(), dbs, None);
        for setting in options::settings() {
            if let Set::Refused(_) = setting.set {
                continue;
            }
            let shown = (setting.get)(&config);
            let fail = |reason: String| set_failed(setting.names[0], &reason);
            assert!(
                check(setting, shown.as_bytes(), fail).is_ok(),
                "{} {shown:?}",
                setting.names[0]
            );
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
