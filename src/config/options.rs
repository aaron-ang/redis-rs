//! The options this server has, each named as Redis names it, with how
//! `CONFIG GET` shows it and whether `CONFIG SET` may change it.

use std::time::Duration;

use crate::config::Config;
use crate::data::idmp;

/// A setting `CONFIG GET` reads and `CONFIG SET` may change.
pub(crate) struct Setting {
    /// Its name, then any aliases, which Redis also matches.
    pub(crate) names: &'static [&'static str],
    pub(crate) get: fn(&Config) -> String,
    pub(crate) set: Set,
}

/// How `CONFIG SET` changes a setting. Every argument is checked before
/// any is applied, so a `CONFIG SET` that fails changes nothing.
pub(crate) enum Set {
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
pub(crate) static SETTINGS: &[Setting] = &[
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
pub(crate) fn lookup(name: &[u8]) -> Option<&'static Setting> {
    SETTINGS.iter().find(|setting| {
        setting
            .names
            .iter()
            .any(|known| known.as_bytes().eq_ignore_ascii_case(name))
    })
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
