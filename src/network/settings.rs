//! `CONFIG GET` and `CONFIG SET`, over the table of options in
//! [`crate::config::options`].

use anyhow::{bail, Result};
use bytes::Bytes;
use resp::Value;

use crate::config::options::{lookup, settings, Set, Setting};
use crate::config::Config;
use crate::data::string2ll;
use crate::pattern::string_match;
use crate::types::quotable;

use super::args::Args;

/// A checked `CONFIG SET` argument, to apply once all are checked.
#[derive(Clone, Copy)]
enum Checked {
    Integer(i64, fn(&Config, i64)),
    Bool(bool, fn(&Config, bool)),
}

// CONFIG GET parameter [parameter ...] | CONFIG SET parameter value
//     [parameter value ...] | CONFIG HELP
pub(super) fn handle_config(config: &Config, args: &[Bytes]) -> Result<Value> {
    let subcommand = args.bulk(0)?;
    match subcommand.to_ascii_lowercase().as_str() {
        "get" => Ok(config_get(config, &args[1..])),
        "set" => config_set(config, &args[1..]),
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
    Value::Array(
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
/// then are all applied.
fn config_set(config: &Config, pairs: &[Bytes]) -> Result<Value> {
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
        // As Redis names the setting itself here, not as it was given.
        let fail = |reason: String| set_failed(setting.names[0], &reason);
        let value = &pair[1];
        checked.push(match setting.set {
            Set::Integer { min, max, apply } => {
                let n = std::str::from_utf8(value)
                    .ok()
                    .and_then(string2ll)
                    .ok_or_else(|| {
                        fail("argument couldn't be parsed into an integer".to_owned())
                    })?;
                if !(min..=max).contains(&n) {
                    bail!(fail(format!(
                        "argument must be between {min} and {max} inclusive"
                    )));
                }
                Checked::Integer(n, apply)
            }
            Set::Bool(apply) => {
                let on = if value.eq_ignore_ascii_case(b"yes") {
                    true
                } else if value.eq_ignore_ascii_case(b"no") {
                    false
                } else {
                    bail!(fail("argument must be 'yes' or 'no'".to_owned()));
                };
                Checked::Bool(on, apply)
            }
            Set::Refused(_) => unreachable!("refused above"),
        });
    }
    for value in checked {
        match value {
            Checked::Integer(n, apply) => apply(config, n),
            Checked::Bool(on, apply) => apply(config, on),
        }
    }
    Ok(Value::String("OK".to_owned()))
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
        handle_config(config, &args)
    }

    fn shown(config: &Config, name: &str) -> Value {
        call(config, &["GET", name]).unwrap()
    }

    fn pair(name: &str, value: &str) -> Value {
        Value::Array(vec![
            Value::BufBulk(name.as_bytes().to_vec()),
            Value::Bulk(value.to_owned()),
        ])
    }

    /// Every setting `CONFIG SET` may change takes each end of its range,
    /// which `CONFIG GET` then shows, and every other refuses, as Redis
    /// words it, and keeps its value.
    #[test]
    fn every_setting_round_trips_or_is_refused() {
        let dbs = Rc::new(Databases::new(1));
        let config = Config::new(0, None, None, AofOptions::default(), dbs, None);
        for setting in settings() {
            let name = setting.names[0];
            let values = match setting.set {
                Set::Integer { min, max, .. } => vec![min.to_string(), max.to_string()],
                Set::Bool(_) => vec!["no".to_owned(), "yes".to_owned()],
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
                // `hz` is kept from 1 to 500, as Redis' `updateHZ` keeps it.
                let value = match (name, value.as_str()) {
                    ("hz", "0") => "1".to_owned(),
                    ("hz", _) => "500".to_owned(),
                    _ => value,
                };
                assert_eq!(shown(&config, name), pair(name, &value), "{name}");
            }
        }
    }
}
