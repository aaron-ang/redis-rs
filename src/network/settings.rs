//! `CONFIG GET` and `CONFIG SET`, over a table of the settings this server
//! has, each named as Redis names it.

use std::time::Duration;

use anyhow::{bail, Result};
use bytes::Bytes;
use resp::Value;

use crate::config::Config;
use crate::data::{idmp, string2ll};
use crate::pattern::string_match;
use crate::types::quotable;

use super::args::Args;

/// A setting `CONFIG GET` reads and `CONFIG SET` may change.
pub(super) struct Setting {
    /// Its name, then any aliases, which Redis also matches.
    names: &'static [&'static str],
    get: fn(&Config) -> String,
    set: Set,
}

/// How `CONFIG SET` changes a setting. Every argument is checked before
/// any is applied, so a `CONFIG SET` that fails changes nothing.
enum Set {
    /// A whole number in `min..=max`.
    Integer {
        min: i64,
        max: i64,
        apply: fn(&Config, i64),
    },
    /// `yes` or `no`.
    Bool(fn(&Config, bool)),
    /// Refused, for Redis' reason, or because it is not settable here yet.
    Refused(&'static str),
}

/// A checked `CONFIG SET` argument, to apply once all are checked.
#[derive(Clone, Copy)]
enum Checked {
    Integer(i64, fn(&Config, i64)),
    Bool(bool, fn(&Config, bool)),
}

/// As Redis refuses settings fixed at startup.
const IMMUTABLE: &str = "can't set immutable config";
/// As Redis refuses settings that `enable-protected-configs` guards, which
/// is off by default.
const PROTECTED: &str = "can't set protected config";
/// Settings Redis lets clients change, but this server does not yet.
const NOT_SETTABLE: &str = "can't set this config on this server yet";

fn yes_no(on: bool) -> String {
    if on { "yes" } else { "no" }.to_owned()
}

/// The settings, in order of name.
static SETTINGS: &[Setting] = &[
    Setting {
        names: &["appenddirname"],
        get: |config| config.appenddirname.clone(),
        set: Set::Refused(IMMUTABLE),
    },
    Setting {
        names: &["appendfilename"],
        get: |config| config.appendfilename.clone(),
        set: Set::Refused(IMMUTABLE),
    },
    Setting {
        names: &["appendfsync"],
        get: |config| config.appendfsync.clone(),
        set: Set::Refused(NOT_SETTABLE),
    },
    Setting {
        names: &["appendonly"],
        get: |config| yes_no(config.appendonly),
        set: Set::Refused(NOT_SETTABLE),
    },
    Setting {
        names: &["auto-aof-rewrite-min-size"],
        get: |config| config.auto_aof_rewrite_min_size.to_string(),
        set: Set::Refused(NOT_SETTABLE),
    },
    Setting {
        names: &["auto-aof-rewrite-percentage"],
        get: |config| config.auto_aof_rewrite_percentage.to_string(),
        set: Set::Refused(NOT_SETTABLE),
    },
    Setting {
        names: &["client-query-buffer-limit"],
        get: |config| config.input_limits.query_buffer.to_string(),
        set: Set::Refused(NOT_SETTABLE),
    },
    Setting {
        names: &["databases"],
        get: |config| config.dbs.len().to_string(),
        set: Set::Refused(IMMUTABLE),
    },
    Setting {
        names: &["dbfilename"],
        get: |config| config.dbfilename.clone(),
        set: Set::Refused(PROTECTED),
    },
    Setting {
        names: &["dir"],
        get: |config| config.dir.to_string_lossy().into_owned(),
        set: Set::Refused(PROTECTED),
    },
    Setting {
        names: &["enable-debug-command"],
        get: |config| config.enable_debug_command.name().to_owned(),
        set: Set::Refused(IMMUTABLE),
    },
    Setting {
        names: &["enable-module-command"],
        get: |config| config.enable_module_command.name().to_owned(),
        set: Set::Refused(IMMUTABLE),
    },
    Setting {
        names: &["latency-monitor-threshold"],
        get: |config| config.latency.threshold().to_string(),
        set: Set::Integer {
            min: 0,
            max: i64::MAX,
            apply: |config, ms| config.latency.set_threshold(ms),
        },
    },
    Setting {
        names: &["latency-tracking"],
        get: |config| yes_no(config.latency.tracking()),
        set: Set::Bool(|config, on| config.latency.set_tracking(on)),
    },
    Setting {
        names: &["off-cpu-tracking"],
        get: |config| yes_no(config.slowlog.off_cpu_tracking()),
        set: Set::Bool(|config, on| config.slowlog.set_off_cpu_tracking(on)),
    },
    Setting {
        names: &["proto-max-bulk-len"],
        get: |config| config.input_limits.max_bulk_len.to_string(),
        set: Set::Refused(NOT_SETTABLE),
    },
    Setting {
        names: &["repl-backlog-size"],
        get: |config| config.replication.backlog_size().to_string(),
        set: Set::Refused(NOT_SETTABLE),
    },
    Setting {
        names: &["repl-backlog-ttl"],
        get: |config| config.replication.backlog_ttl().as_secs().to_string(),
        set: Set::Refused(NOT_SETTABLE),
    },
    Setting {
        names: &["repl-ping-replica-period", "repl-ping-slave-period"],
        get: |config| config.replication.ping_period().as_secs().to_string(),
        set: Set::Refused(NOT_SETTABLE),
    },
    Setting {
        names: &["repl-timeout"],
        get: |config| config.replication.timeout().as_secs().to_string(),
        set: Set::Refused(NOT_SETTABLE),
    },
    Setting {
        names: &["shutdown-timeout"],
        get: |config| config.shutdown.timeout().as_secs().to_string(),
        set: Set::Integer {
            min: 0,
            max: i32::MAX as i64,
            apply: |config, secs| {
                let secs = u64::try_from(secs).unwrap_or_default();
                config.shutdown.set_timeout(Duration::from_secs(secs));
            },
        },
    },
    Setting {
        names: &["slowlog-entry-max-argc"],
        get: |config| config.slowlog.max_argc().to_string(),
        set: Set::Integer {
            min: 2,
            max: i32::MAX as i64,
            apply: |config, argc| config.slowlog.set_max_argc(argc),
        },
    },
    Setting {
        names: &["slowlog-entry-max-string-len"],
        get: |config| config.slowlog.max_string_len().to_string(),
        set: Set::Integer {
            min: 1,
            max: i64::MAX,
            apply: |config, len| config.slowlog.set_max_string_len(len),
        },
    },
    Setting {
        names: &["slowlog-log-slower-than"],
        get: |config| config.slowlog.log_slower_than().to_string(),
        set: Set::Integer {
            min: -1,
            max: i64::MAX,
            apply: |config, us| config.slowlog.set_log_slower_than(us),
        },
    },
    Setting {
        names: &["slowlog-max-len"],
        get: |config| config.slowlog.max_len().to_string(),
        set: Set::Integer {
            min: 0,
            max: i64::MAX,
            apply: |config, len| config.slowlog.set_max_len(len),
        },
    },
    Setting {
        names: &["stream-idmp-duration"],
        get: |_| idmp::DEFAULT_DURATION.to_string(),
        set: Set::Refused(NOT_SETTABLE),
    },
    Setting {
        names: &["stream-idmp-maxsize"],
        get: |_| idmp::DEFAULT_MAX_SIZE.to_string(),
        set: Set::Refused(NOT_SETTABLE),
    },
];

/// The setting named `name`, or one of its aliases, without regard to case.
fn lookup(name: &[u8]) -> Option<&'static Setting> {
    SETTINGS.iter().find(|setting| {
        setting
            .names
            .iter()
            .any(|known| known.as_bytes().eq_ignore_ascii_case(name))
    })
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
        for setting in SETTINGS {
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
    use super::*;

    #[test]
    fn settings_are_in_order_of_name() {
        for pair in SETTINGS.windows(2) {
            assert!(pair[0].names[0] < pair[1].names[0], "{}", pair[1].names[0]);
        }
    }

    #[test]
    fn lookup_finds_names_and_aliases_without_regard_to_case() {
        let ping = lookup(b"REPL-PING-SLAVE-PERIOD").unwrap();
        assert_eq!(ping.names[0], "repl-ping-replica-period");
        assert!(lookup(b"slowlog-max-len").is_some());
        assert!(lookup(b"nosuch").is_none());
    }
}
