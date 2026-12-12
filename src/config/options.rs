//! The options this server has, each declared once in [`OPTIONS`]: its
//! name and aliases as Redis has them, its command-line flag, how startup
//! applies the flag's value, how `CONFIG GET` shows it, and whether and
//! how `CONFIG SET` changes it.
//!
//! Adding an option means adding its entry here, plus the code that reads
//! it and, if it is new state, the field that holds it.

use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::{ffi::OsString, rc::Rc, str::FromStr, sync::LazyLock, time::Duration};

use anyhow::Result;
use clap::builder::{OsStringValueParser, PathBufValueParser, StringValueParser, TypedValueParser};
use clap::error::ErrorKind;
use clap::{value_parser, Arg, ArgAction, ArgMatches, Command};

use crate::acl::ConfiguredUser;
use crate::config::{
    parse_save_rules, save_rules_text, AofOptions, Config, DisklessLoad, ProtectedAction, SaveRule,
};
use crate::data::{idmp, Classes, Databases, Policy, INVALID_CLASSES};
use crate::network::{
    memory_or_percent, memory_or_percent_text, memtoull, parse_output_limits, AppendFsync,
    AuthClients, ClientClass, InputLimits, ReplicationHub, ShutdownFlags, TlsField,
};

/// One option.
pub(crate) struct ConfigOption {
    /// Its name, then any aliases, as Redis names them. Its flag, if it
    /// has one, is `--` and the name.
    names: &'static [&'static str],
    /// Its command-line flag, if it has one.
    flag: Option<&'static (dyn CliFlag + Sync)>,
    /// How `CONFIG GET` and `CONFIG SET` treat it, or `None` if they do
    /// not know it.
    runtime: Option<Runtime>,
}

/// How `CONFIG GET` shows an option and how `CONFIG SET` changes it.
struct Runtime {
    get: fn(&Config) -> String,
    set: Set,
}

/// A setting `CONFIG GET` reads and `CONFIG SET` may change, with every
/// name it goes by.
#[derive(Clone, Copy)]
pub(crate) struct Setting {
    /// Its name, then any aliases, which Redis also matches.
    pub(crate) names: &'static [&'static str],
    pub(crate) get: fn(&Config) -> String,
    pub(crate) set: Set,
    /// Whether only its exact name finds it, as Redis' `HIDDEN_CONFIG`:
    /// a `CONFIG GET` pattern never matches it.
    pub(crate) hidden: bool,
}

/// The options Redis flags `HIDDEN_CONFIG`, its test hooks among them.
const HIDDEN: &[&str] = &["key-load-delay", "loading-process-events-interval-bytes"];

/// How `CONFIG SET` changes a setting. Every argument is checked before
/// any is applied, so a `CONFIG SET` that fails changes nothing.
#[derive(Clone, Copy)]
pub(crate) enum Set {
    /// A whole number in `min..=max`.
    Integer {
        min: i64,
        max: i64,
        apply: fn(&Config, i64),
    },
    /// An amount of memory in `min..=max`, read as Redis' `memtoull`
    /// reads it, such as `64mb`.
    Memory {
        min: i64,
        max: i64,
        apply: fn(&Config, i64),
    },
    /// An amount of memory up to `u64::MAX`, read as Redis' `memtoull`
    /// reads it, as Redis takes its `unsigned long long` memory settings.
    UnsignedMemory(fn(&Config, u64)),
    /// An amount of memory, or a percentage of `maxmemory` such as `10%`,
    /// which `apply` is given as its negative, as [`memory_or_percent`]
    /// reads it.
    MemoryOrPercent(fn(&Config, i64)),
    /// `yes` or `no`.
    Bool(fn(&Config, bool)),
    /// `yes` or `no`, which starts or stops something and may fail, as a
    /// setting with one of Redis' `apply` functions: applied after every
    /// other value of its `CONFIG SET` is set, and applied again with its
    /// old value when that `CONFIG SET` fails, which must undo it. `apply`
    /// is told whether it runs inside `EXEC`, does nothing for a value
    /// that does not change, and returns Redis' reason for a failure.
    Toggle(fn(&Config, bool, bool) -> Result<(), &'static str>),
    /// A value `set` reads and sets, as Redis' `performInterfaceSet`, then
    /// `apply` acts on, as one of Redis' `apply` functions: after every
    /// other value of its `CONFIG SET` is set, in the order given, and
    /// again, once its old value is set back, when that `CONFIG SET`
    /// fails. `apply` returns Redis' reason for a failure.
    Applied {
        set: &'static Set,
        apply: fn(&Config) -> Result<(), String>,
    },
    /// One of `values`, in any case, which `apply` is given the index of.
    Enum {
        values: &'static [&'static str],
        apply: fn(&Config, usize),
    },
    /// `client-output-buffer-limit`'s groups of a class and its limits,
    /// as [`parse_output_limits`] reads them.
    OutputLimits,
    /// `save`'s rules, as Redis' `setConfigSaveOption` reads them from
    /// the value split at each space.
    SaveRules(fn(&Config, Vec<SaveRule>)),
    /// Keyspace notification classes, as `notify-keyspace-events` names
    /// them (see [`Classes::parse`]).
    Classes(fn(&Config, Classes)),
    /// The flags of a signal's shutdown, as [`ShutdownFlags::parse`]
    /// reads them from the value split at each space.
    ShutdownFlags(fn(&Config, ShutdownFlags)),
    /// A `tls-*` setting, stored with no I/O: see
    /// [`Tls::store`](crate::network::Tls::store). Each but
    /// `tls-auth-clients` is wrapped in [`Set::Applied`], whose apply
    /// builds the context again or binds the listener again.
    Tls(TlsField),
    /// Refused, for Redis' reason, or because it is not settable here yet.
    Refused(&'static str),
}

/// A command-line flag whose value `parser` reads as a `T`, which `apply`
/// sets in the config at startup. A flag left out keeps the config's
/// default, unless it has a `default` of its own.
struct Flag<T, P> {
    /// Its help, as `--help` shows it.
    help: Option<&'static str>,
    /// The value it takes when left out, which `--help` shows.
    default: Option<&'static str>,
    parser: fn() -> P,
    apply: fn(&mut Config, T),
}

/// A [`Flag`], whatever type its value has.
trait CliFlag {
    /// The flag, for the option named `name`.
    fn arg(&self, name: &'static str) -> Arg;
    /// Set the flag's value, if it was given or has a default, in `config`.
    fn apply(&self, name: &str, matches: &ArgMatches, config: &mut Config);
}

impl<T, P> CliFlag for Flag<T, P>
where
    T: Clone + Send + Sync + 'static,
    P: TypedValueParser<Value = T>,
{
    fn arg(&self, name: &'static str) -> Arg {
        let arg = Arg::new(name)
            .long(name)
            .value_name(name.to_ascii_uppercase().replace('-', "_"))
            .help(self.help)
            // A value such as `-5`, as `key-load-delay` takes, is a value,
            // not a flag.
            .allow_negative_numbers(true)
            .value_parser((self.parser)());
        match self.default {
            Some(default) => arg.default_value(default),
            None => arg,
        }
    }

    fn apply(&self, name: &str, matches: &ArgMatches, config: &mut Config) {
        if let Some(value) = matches.get_one::<T>(name) {
            (self.apply)(config, value.clone());
        }
    }
}

/// `--save`, which takes any number of values, as Redis' `save` does, and
/// may be given more than once.
struct SaveFlag;

impl CliFlag for SaveFlag {
    fn arg(&self, name: &'static str) -> Arg {
        Arg::new(name)
            .long(name)
            .value_names(["SECONDS", "CHANGES"])
            .help(
                "Start a `BGSAVE` once CHANGES writes are unsaved and the last save is \
                more than SECONDS old, for each pair, as Redis' `save`; with no pairs, \
                or \"\", never",
            )
            .num_args(0..)
            .allow_negative_numbers(true)
            .action(ArgAction::Append)
            .value_parser(StringValueParser::new())
    }

    /// As Redis reads `save` directives from its command line: one value
    /// is split into words (see [`split_args`]), the first directive
    /// replaces the default rules and each later one adds to them, but
    /// for `""`, or no value at all, which removes every rule.
    fn apply(&self, name: &str, matches: &ArgMatches, config: &mut Config) {
        let Some(directives) = matches.get_occurrences::<String>(name) else {
            return;
        };
        let mut rules = config.live.save_rules();
        for (i, directive) in directives.enumerate() {
            let values: Vec<&String> = directive.collect();
            let words: Vec<&[u8]> = match values.as_slice() {
                [] => vec![b""],
                [value] if !value.is_empty() => split_args(value.as_bytes()),
                values => values.iter().map(|value| value.as_bytes()).collect(),
            };
            let Some(new) = parse_save_rules(&words) else {
                command()
                    .error(ErrorKind::ValueValidation, "Invalid save parameters")
                    .exit();
            };
            // Only `""` removes the rules the earlier directives added.
            if i == 0 || words == [b""] {
                rules.clear();
            }
            rules.extend(new);
        }
        config.live.set_save_rules(rules);
    }
}

/// The words in `value`, as Redis' `sdssplitargs` splits a multi-value
/// option given as one: each ends at a space, tab, CR or LF, and white
/// space before one, a vertical tab or form feed too, is skipped. Unlike
/// `sdssplitargs`, quotes and escapes are kept as they are, so a quoted
/// word, which Redis would unquote, is refused: no `save` number or
/// shutdown flag needs quotes.
fn split_args(value: &[u8]) -> Vec<&[u8]> {
    // TODO(#12): quotes are kept, so a quoted value Redis accepts (for example `--save '"3600 1"'`)
    // is refused here. Redis splits with `sdssplitargs`, which unquotes; the inline parser's
    // `split_args` in `src/network/request.rs` already does that and could be shared.
    value
        .split(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r'))
        .map(|word| {
            let start = word
                .iter()
                .position(|b| !matches!(b, 0x0b | 0x0c))
                .unwrap_or(word.len());
            &word[start..]
        })
        .filter(|word| !word.is_empty())
        .collect()
}

/// `--shutdown-on-sigint` or `--shutdown-on-sigterm`, which take the flags
/// [`ShutdownFlags::parse`] reads, as separate values or as one to split
/// into words (see [`split_args`]), as Redis takes a directive with several
/// arguments. Given more than once, the last counts, as in Redis.
struct ShutdownFlagsFlag {
    signal: &'static str,
    apply: fn(&Config, ShutdownFlags),
}

impl CliFlag for ShutdownFlagsFlag {
    fn arg(&self, name: &'static str) -> Arg {
        Arg::new(name)
            .long(name)
            .value_name("FLAGS")
            .help(format!(
                "The flags a {} shuts down with, as `SHUTDOWN`'s: default (none), save, \
                nosave, now or force, one or more",
                self.signal
            ))
            .num_args(1..)
            .action(ArgAction::Append)
            .value_parser(StringValueParser::new())
    }

    fn apply(&self, name: &str, matches: &ArgMatches, config: &mut Config) {
        let Some(occurrences) = matches.get_occurrences::<String>(name) else {
            return;
        };
        for values in occurrences {
            let values: Vec<&String> = values.collect();
            let words: Vec<&[u8]> = match values.as_slice() {
                [one] if !one.is_empty() => split_args(one.as_bytes()),
                many => many.iter().map(|value| value.as_bytes()).collect(),
            };
            match ShutdownFlags::parse(&words) {
                Ok(flags) => (self.apply)(config, flags),
                Err(reason) => clap::Error::raw(
                    ErrorKind::InvalidValue,
                    format!("invalid value for '--{name}': {reason}\n"),
                )
                .exit(),
            }
        }
    }
}

/// `--user`, a user's name then its rules, as Redis' `user` directive,
/// given once for each user. Its words are joined into one value first
/// (see [`join_user_words`]).
struct UserFlag;

impl CliFlag for UserFlag {
    fn arg(&self, name: &'static str) -> Arg {
        Arg::new(name)
            .long(name)
            .value_name("NAME RULES")
            .help(
                "A user, by name, with its ACL rules, such as `alice on >secret ~app:* +@read`, \
                as Redis' `user` directive; given once for each user",
            )
            .num_args(1)
            .allow_hyphen_values(true)
            .action(ArgAction::Append)
            .value_parser(OsStringValueParser::new())
    }

    fn apply(&self, name: &str, matches: &ArgMatches, config: &mut Config) {
        let Some(occurrences) = matches.get_occurrences::<OsString>(name) else {
            return;
        };
        for values in occurrences {
            // Each word ended by a NUL, as [`join_user_words`] joins them.
            let mut words: Vec<&[u8]> = values
                .flat_map(|value| value.as_bytes().split(|&b| b == 0))
                .collect();
            if words.last().is_some_and(|last| last.is_empty()) {
                words.pop();
            }
            // A duplicate is found before the rules are read, as in Redis.
            let declared = match words.first() {
                Some(first) if config.users.iter().any(|u| u.name.as_bytes() == *first) => {
                    Err(ConfiguredUser::duplicate(&String::from_utf8_lossy(first)))
                }
                Some(_) => ConfiguredUser::parse(&words),
                None => Err("a user needs a name".to_owned()),
            };
            match declared {
                Ok(user) => config.users.push(user),
                Err(reason) => clap::Error::raw(
                    ErrorKind::InvalidValue,
                    format!("invalid value for '--{name}': {reason}\n"),
                )
                .exit(),
            }
        }
    }
}

/// The command line `args`, with the words after each `--user` joined
/// into one value, each kept whole and ended by a NUL, which no argument
/// holds. As Redis reads a directive from its command line, the words run
/// up to the next argument that starts with `--`, the first word taken
/// whatever it starts with: so a rule may start with `-`, as `-@all` does,
/// and the flags after the words are still flags. `--user=NAME` starts
/// the words with its name.
fn join_user_words(args: impl IntoIterator<Item = impl Into<OsString>>) -> Vec<OsString> {
    let mut joined: Vec<OsString> = Vec::new();
    let mut words: Option<Vec<u8>> = None;
    for arg in args {
        let arg: OsString = arg.into();
        let bytes = arg.as_bytes();
        if let Some(open) = &mut words {
            if open.is_empty() || !bytes.starts_with(b"--") {
                open.extend_from_slice(bytes);
                open.push(0);
                continue;
            }
            joined.push(OsString::from_vec(std::mem::take(open)));
            words = None;
        }
        if bytes == b"--user" {
            words = Some(Vec::new());
        } else if let Some(name) = bytes.strip_prefix(b"--user=") {
            joined.push("--user".into());
            let mut open = name.to_vec();
            open.push(0);
            words = Some(open);
            continue;
        }
        joined.push(arg);
    }
    if let Some(open) = words {
        joined.push(OsString::from_vec(open));
    }
    joined
}

/// As Redis refuses settings fixed at startup.
const IMMUTABLE: &str = "can't set immutable config";
/// As Redis refuses settings that `enable-protected-configs` guards, which
/// is off by default.
const PROTECTED: &str = "can't set protected config";
/// Settings Redis lets clients change, but this server does not yet.
const NOT_SETTABLE: &str = "can't set this config on this server yet";

/// `--client-output-buffer-limit`, which may be given more than once,
/// each time with the groups [`parse_output_limits`] reads, as separate
/// values or as one to split at spaces, as Redis takes a directive with
/// several arguments.
struct OutputLimitsFlag;

impl CliFlag for OutputLimitsFlag {
    fn arg(&self, name: &'static str) -> Arg {
        Arg::new(name)
            .long(name)
            .value_name("CLASS HARD SOFT SECONDS")
            .help(
                "Output a client of a class (normal, replica or pubsub) may have waiting: \
                closed at the hard limit, or past the soft one for longer than the seconds, \
                such as `pubsub 32mb 8mb 60`",
            )
            .num_args(1..)
            .action(ArgAction::Append)
    }

    fn apply(&self, name: &str, matches: &ArgMatches, config: &mut Config) {
        let Some(occurrences) = matches.get_occurrences::<String>(name) else {
            return;
        };
        for values in occurrences {
            let values: Vec<&str> = values.map(String::as_str).collect();
            let args: Vec<&[u8]> = match values.as_slice() {
                [one] if !one.is_empty() => one.split_whitespace().map(str::as_bytes).collect(),
                many => many.iter().map(|value| value.as_bytes()).collect(),
            };
            match parse_output_limits(&args) {
                Ok(limits) => config.set_output_limits(&limits),
                Err(reason) => clap::Error::raw(
                    clap::error::ErrorKind::InvalidValue,
                    format!("invalid value for '--{name}': {reason}\n"),
                )
                .exit(),
            }
        }
    }
}

/// `client-output-buffer-limit` as `CONFIG GET` shows it: each class's
/// hard and soft limits and seconds, in bytes.
fn output_limits(config: &Config) -> String {
    ClientClass::ALL
        .map(|class| {
            let limit = config.live.output_limit(class);
            format!(
                "{} {} {} {}",
                class.name(),
                limit.hard,
                limit.soft,
                limit.soft_time.as_secs()
            )
        })
        .join(" ")
}

fn yes_no(on: bool) -> String {
    if on { "yes" } else { "no" }.to_owned()
}

/// Change the replication hub, which only startup does, while no one else
/// holds it.
fn change_hub(config: &mut Config, change: impl FnOnce(ReplicationHub) -> ReplicationHub) {
    let hub = Rc::get_mut(&mut config.replication).expect("only startup changes the hub");
    *hub = change(std::mem::take(hub));
}

/// The options, with the flags in the order `--help` lists them.
static OPTIONS: &[ConfigOption] = &[
    ConfigOption {
        names: &["port"],
        flag: Some(&Flag {
            help: None,
            default: Some("6379"),
            parser: || value_parser!(u16),
            apply: |config, port| config.port = port,
        }),
        runtime: None,
    },
    ConfigOption {
        names: &["unixsocket"],
        flag: Some(&Flag {
            help: Some(
                "A Unix socket to accept clients on too, relative to `dir` unless absolute, \
                as Redis' `unixsocket`; empty for none",
            ),
            default: None,
            parser: StringValueParser::new,
            apply: |config, path| config.unixsocket = path,
        }),
        runtime: Some(Runtime {
            get: |config| config.unixsocket.clone(),
            set: Set::Refused(IMMUTABLE),
        }),
    },
    ConfigOption {
        names: &["unixsocketperm"],
        flag: Some(&Flag {
            help: Some(
                "The Unix socket's permissions, in octal, as Redis' `unixsocketperm`: from 0, \
                which leaves them as the umask makes them, to 777",
            ),
            default: None,
            parser: || parse_unixsocketperm,
            apply: |config, perm| config.unixsocketperm = perm,
        }),
        runtime: Some(Runtime {
            get: |config| format!("{:o}", config.unixsocketperm),
            set: Set::Refused(IMMUTABLE),
        }),
    },
    ConfigOption {
        names: &["tls-port"],
        flag: Some(&Flag {
            help: Some(
                "A port to accept TLS clients on, as Redis' `tls-port`: from 0, for none, \
                to 65535",
            ),
            default: None,
            parser: || value_parser!(u16),
            apply: |config, port| config.tls.settings_mut().port = port,
        }),
        runtime: Some(Runtime {
            get: |config| config.tls.settings().port.to_string(),
            set: Set::Applied {
                set: &Set::Tls(TlsField::Port),
                apply: |config| config.tls.apply_port().map_err(Into::into),
            },
        }),
    },
    ConfigOption {
        names: &["tls-cert-file"],
        flag: Some(&Flag {
            help: Some("The server's TLS certificate chain, in PEM, as Redis' `tls-cert-file`"),
            default: None,
            parser: StringValueParser::new,
            apply: |config, value| config.tls.settings_mut().cert_file = non_empty(value),
        }),
        runtime: Some(Runtime {
            get: |config| config.tls.settings().cert_file.clone().unwrap_or_default(),
            set: Set::Applied {
                set: &Set::Tls(TlsField::CertFile),
                apply: |config| config.tls.apply_context().map_err(Into::into),
            },
        }),
    },
    ConfigOption {
        names: &["tls-key-file"],
        flag: Some(&Flag {
            help: Some("The private key of its certificate, in PEM, as Redis' `tls-key-file`"),
            default: None,
            parser: StringValueParser::new,
            apply: |config, value| config.tls.settings_mut().key_file = non_empty(value),
        }),
        runtime: Some(Runtime {
            get: |config| config.tls.settings().key_file.clone().unwrap_or_default(),
            set: Set::Applied {
                set: &Set::Tls(TlsField::KeyFile),
                apply: |config| config.tls.apply_context().map_err(Into::into),
            },
        }),
    },
    ConfigOption {
        names: &["tls-ca-cert-file"],
        flag: Some(&Flag {
            help: Some(
                "The CA certificates, in PEM, that TLS clients' certificates are checked \
                against, as Redis' `tls-ca-cert-file`",
            ),
            default: None,
            parser: StringValueParser::new,
            apply: |config, value| config.tls.settings_mut().ca_cert_file = non_empty(value),
        }),
        runtime: Some(Runtime {
            get: |config| {
                config
                    .tls
                    .settings()
                    .ca_cert_file
                    .clone()
                    .unwrap_or_default()
            },
            set: Set::Applied {
                set: &Set::Tls(TlsField::CaCertFile),
                apply: |config| config.tls.apply_context().map_err(Into::into),
            },
        }),
    },
    ConfigOption {
        names: &["tls-ca-cert-dir"],
        flag: Some(&Flag {
            help: Some("A directory of more of them, as Redis' `tls-ca-cert-dir`"),
            default: None,
            parser: StringValueParser::new,
            apply: |config, value| config.tls.settings_mut().ca_cert_dir = non_empty(value),
        }),
        runtime: Some(Runtime {
            get: |config| {
                config
                    .tls
                    .settings()
                    .ca_cert_dir
                    .clone()
                    .unwrap_or_default()
            },
            set: Set::Applied {
                set: &Set::Tls(TlsField::CaCertDir),
                apply: |config| config.tls.apply_context().map_err(Into::into),
            },
        }),
    },
    ConfigOption {
        names: &["tls-auth-clients"],
        flag: Some(&Flag {
            help: Some(
                "Whether a TLS client must show a certificate the CA signed (yes), may \
                (optional) or is not asked for one (no), as Redis' `tls-auth-clients`",
            ),
            default: None,
            parser: || parse_auth_clients,
            apply: |config, auth| config.tls.settings_mut().auth_clients = auth,
        }),
        runtime: Some(Runtime {
            get: |config| config.tls.settings().auth_clients.name().to_owned(),
            set: Set::Tls(TlsField::AuthClients),
        }),
    },
    ConfigOption {
        names: &["tls-protocols"],
        flag: Some(&Flag {
            help: Some(
                "The TLS versions to allow, as Redis' `tls-protocols`, such as \
                \"TLSv1.2 TLSv1.3\"; empty for both",
            ),
            default: None,
            parser: StringValueParser::new,
            apply: |config, value| config.tls.settings_mut().protocols = non_empty(value),
        }),
        runtime: Some(Runtime {
            get: |config| config.tls.settings().protocols.clone().unwrap_or_default(),
            set: Set::Applied {
                set: &Set::Tls(TlsField::Protocols),
                apply: |config| {
                    config
                        .tls
                        .apply_if_changed(TlsField::Protocols)
                        .map_err(Into::into)
                },
            },
        }),
    },
    ConfigOption {
        names: &["tls-ciphersuites"],
        flag: Some(&Flag {
            help: Some(
                "The TLS 1.3 cipher suites to allow, split at colons, as Redis' \
                `tls-ciphersuites`; empty for every one",
            ),
            default: None,
            parser: StringValueParser::new,
            apply: |config, value| config.tls.settings_mut().ciphersuites = non_empty(value),
        }),
        runtime: Some(Runtime {
            get: |config| {
                config
                    .tls
                    .settings()
                    .ciphersuites
                    .clone()
                    .unwrap_or_default()
            },
            set: Set::Applied {
                set: &Set::Tls(TlsField::Ciphersuites),
                apply: |config| {
                    config
                        .tls
                        .apply_if_changed(TlsField::Ciphersuites)
                        .map_err(Into::into)
                },
            },
        }),
    },
    ConfigOption {
        names: &["tls-replication"],
        flag: Some(&Flag {
            help: Some("Whether to connect to the leader over TLS, as Redis' `tls-replication`"),
            default: None,
            parser: || parse_yes_no,
            apply: |config, on| config.tls.settings_mut().replication = on,
        }),
        runtime: Some(Runtime {
            get: |config| yes_no(config.tls.settings().replication),
            set: Set::Applied {
                set: &Set::Tls(TlsField::Replication),
                apply: |config| {
                    config
                        .tls
                        .apply_if_changed(TlsField::Replication)
                        .map_err(Into::into)
                },
            },
        }),
    },
    ConfigOption {
        names: &["tls-cluster"],
        flag: Some(&Flag {
            help: Some(
                "Whether MIGRATE connects to its target over TLS, as Redis' `tls-cluster`, \
                which has no cluster bus to secure here",
            ),
            default: None,
            parser: || parse_yes_no,
            apply: |config, on| config.tls.settings_mut().cluster = on,
        }),
        runtime: Some(Runtime {
            get: |config| yes_no(config.tls.settings().cluster),
            set: Set::Applied {
                set: &Set::Tls(TlsField::Cluster),
                apply: |config| {
                    config
                        .tls
                        .apply_if_changed(TlsField::Cluster)
                        .map_err(Into::into)
                },
            },
        }),
    },
    ConfigOption {
        names: &["replicaof"],
        flag: Some(&Flag {
            help: None,
            default: None,
            parser: StringValueParser::new,
            apply: |config, leader| config.replicaof = Some(leader),
        }),
        runtime: None,
    },
    ConfigOption {
        names: &["dir"],
        flag: Some(&Flag {
            help: None,
            default: None,
            parser: PathBufValueParser::new,
            apply: |config, dir| config.dir = dir,
        }),
        runtime: Some(Runtime {
            get: |config| config.dir.to_string_lossy().into_owned(),
            set: Set::Refused(PROTECTED),
        }),
    },
    ConfigOption {
        names: &["dbfilename"],
        flag: Some(&Flag {
            help: Some(
                "The RDB file's name in `dir`: a file name, not a path, as Redis' \
                `dbfilename`",
            ),
            default: None,
            parser: || parse_dbfilename,
            apply: |config, name| config.dbfilename = name,
        }),
        runtime: Some(Runtime {
            get: |config| config.dbfilename.clone(),
            set: Set::Refused(PROTECTED),
        }),
    },
    ConfigOption {
        names: &["save"],
        flag: Some(&SaveFlag),
        runtime: Some(Runtime {
            get: |config| save_rules_text(&config.live.save_rules()),
            set: Set::SaveRules(|config, rules| config.live.set_save_rules(rules)),
        }),
    },
    ConfigOption {
        names: &["stop-writes-on-bgsave-error"],
        flag: Some(&Flag {
            help: Some(
                "Whether writes are refused with `MISCONF` while the last `BGSAVE` \
                failed and a `save` rule is set, as Redis' `stop-writes-on-bgsave-error`",
            ),
            default: None,
            parser: || parse_yes_no,
            apply: |config, on| config.live.set_stop_writes_on_bgsave_error(on),
        }),
        runtime: Some(Runtime {
            get: |config| yes_no(config.live.stop_writes_on_bgsave_error()),
            set: Set::Bool(|config, on| config.live.set_stop_writes_on_bgsave_error(on)),
        }),
    },
    ConfigOption {
        names: &["rdb-del-sync-files"],
        flag: Some(&Flag {
            help: Some(
                "Whether a replica without `save` rules removes the RDB file a full \
                sync wrote once it has loaded it, as Redis' `rdb-del-sync-files`",
            ),
            default: None,
            parser: || parse_yes_no,
            apply: |config, on| config.live.set_rdb_del_sync_files(on),
        }),
        runtime: Some(Runtime {
            get: |config| yes_no(config.live.rdb_del_sync_files()),
            set: Set::Bool(|config, on| config.live.set_rdb_del_sync_files(on)),
        }),
    },
    ConfigOption {
        names: &["appendonly"],
        flag: Some(&Flag {
            help: None,
            default: None,
            parser: || parse_yes_no,
            apply: |config, on| config.aof.set_enabled(on),
        }),
        runtime: Some(Runtime {
            get: |config| yes_no(config.aof.enabled()),
            set: Set::Toggle(crate::network::set_appendonly),
        }),
    },
    ConfigOption {
        names: &["appenddirname"],
        flag: Some(&Flag {
            help: None,
            default: None,
            parser: StringValueParser::new,
            apply: |config, name| config.appenddirname = name,
        }),
        runtime: Some(Runtime {
            get: |config| config.appenddirname.clone(),
            set: Set::Refused(IMMUTABLE),
        }),
    },
    ConfigOption {
        names: &["appendfilename"],
        flag: Some(&Flag {
            help: None,
            default: None,
            parser: StringValueParser::new,
            apply: |config, name| config.appendfilename = name,
        }),
        runtime: Some(Runtime {
            get: |config| config.appendfilename.clone(),
            set: Set::Refused(IMMUTABLE),
        }),
    },
    ConfigOption {
        names: &["appendfsync"],
        flag: Some(&Flag {
            help: None,
            default: None,
            parser: || parse_appendfsync,
            apply: |config, policy| config.live.set_appendfsync(policy),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.appendfsync().name().to_owned(),
            set: Set::Enum {
                // In Redis' order, which its error lists them in.
                values: &["everysec", "always", "no"],
                apply: |config, i| {
                    let policy = AppendFsync::ALL[i];
                    config.live.set_appendfsync(policy);
                    if let Some(aof) = config.aof.writer() {
                        aof.set_fsync(policy);
                    }
                },
            },
        }),
    },
    ConfigOption {
        names: &["auto-aof-rewrite-percentage"],
        flag: Some(&Flag {
            help: Some(
                "How much the AOF must grow since the last rewrite, in percent, \
                for another to start, or 0 never to: from 0 to `INT_MAX`, as Redis allows",
            ),
            default: None,
            parser: || value_parser!(u32).range(0..=i64::from(i32::MAX)),
            apply: |config, percentage| config.live.set_auto_aof_rewrite_percentage(percentage),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.auto_aof_rewrite_percentage().to_string(),
            set: Set::Integer {
                min: 0,
                max: i32::MAX as i64,
                apply: |config, percentage| {
                    config.live.set_auto_aof_rewrite_percentage(
                        u32::try_from(percentage).unwrap_or_default(),
                    );
                },
            },
        }),
    },
    ConfigOption {
        names: &["auto-aof-rewrite-min-size"],
        flag: Some(&Flag {
            help: Some("The size the AOF must pass for that, such as `64mb`"),
            default: None,
            parser: || parse_memory_or_zero,
            apply: |config, size| config.live.set_auto_aof_rewrite_min_size(size as u64),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.auto_aof_rewrite_min_size().to_string(),
            set: Set::Memory {
                min: 0,
                max: i64::MAX,
                apply: |config, size| {
                    config
                        .live
                        .set_auto_aof_rewrite_min_size(u64::try_from(size).unwrap_or_default());
                },
            },
        }),
    },
    ConfigOption {
        names: &["backupdirname"],
        flag: Some(&Flag {
            help: Some(
                "The directory in `dir` that `BACKUP` pins its files in: a directory \
                name, not a path, as Redis' `backupdirname`",
            ),
            default: None,
            parser: || parse_backupdirname,
            apply: |config, name| config.backupdirname = name,
        }),
        runtime: Some(Runtime {
            get: |config| config.backupdirname.clone(),
            set: Set::Refused(IMMUTABLE),
        }),
    },
    ConfigOption {
        names: &["backup-sealed-ttl"],
        flag: Some(&Flag {
            help: Some(
                "Seconds a sealed backup is kept before it is cleaned up, or 0 to keep \
                it until `BACKUP CLEANUP`, as Redis' `backup-sealed-ttl`",
            ),
            default: None,
            parser: || value_parser!(u64).range(0..=i64::MAX.unsigned_abs()),
            apply: |config, secs| config.backup.set_sealed_ttl(secs),
        }),
        runtime: Some(Runtime {
            get: |config| config.backup.sealed_ttl().to_string(),
            set: Set::Integer {
                min: 0,
                max: i64::MAX,
                apply: |config, secs| {
                    config
                        .backup
                        .set_sealed_ttl(u64::try_from(secs).unwrap_or_default());
                },
            },
        }),
    },
    ConfigOption {
        names: &["databases"],
        flag: Some(&Flag {
            help: Some("Number of databases, as Redis' `databases`: from 1 to 2147483647"),
            default: Some("16"),
            parser: || parse_databases,
            apply: |config, count| config.dbs = Rc::new(Databases::new(count)),
        }),
        runtime: Some(Runtime {
            get: |config| config.dbs.len().to_string(),
            set: Set::Refused(IMMUTABLE),
        }),
    },
    // After `databases`, whose flag replaces the databases that keep it.
    ConfigOption {
        names: &["rdbcompression"],
        flag: Some(&Flag {
            help: Some(
                "Whether snapshots and `DUMP` payloads LZF-compress strings longer than \
                20 bytes, as Redis' `rdbcompression`",
            ),
            default: None,
            parser: || parse_yes_no,
            apply: |config, on| config.dbs.set_rdb_compression(on),
        }),
        runtime: Some(Runtime {
            get: |config| yes_no(config.dbs.rdb_compression()),
            set: Set::Bool(|config, on| config.dbs.set_rdb_compression(on)),
        }),
    },
    // After `databases`, which replaces the databases that keep the policy.
    ConfigOption {
        names: &["maxmemory"],
        flag: Some(&Flag {
            help: Some(
                "Most memory the dataset may use before keys are evicted or writes \
                refused, such as `100mb`, or 0 for no limit, as Redis' `maxmemory`",
            ),
            default: None,
            parser: || parse_maxmemory,
            apply: |config, bytes| config.maxmemory.set_limit(bytes),
        }),
        runtime: Some(Runtime {
            get: |config| config.maxmemory.limit().to_string(),
            set: Set::UnsignedMemory(|config, bytes| config.maxmemory.set_limit(bytes)),
        }),
    },
    ConfigOption {
        names: &["maxmemory-clients"],
        flag: Some(&Flag {
            help: Some(
                "Most memory the clients together may use before the largest are \
                evicted, such as `64mb`, or a percentage of `maxmemory` such as `5%`, \
                or 0 for no limit, as Redis' `maxmemory-clients`",
            ),
            default: None,
            parser: || parse_maxmemory_clients,
            apply: |config, n| config.clients.set_maxmemory_clients(n),
        }),
        runtime: Some(Runtime {
            get: |config| memory_or_percent_text(config.clients.maxmemory_clients()),
            set: Set::MemoryOrPercent(|config, n| config.clients.set_maxmemory_clients(n)),
        }),
    },
    ConfigOption {
        names: &["maxmemory-policy"],
        flag: Some(&Flag {
            help: Some(
                "Which keys are evicted over `maxmemory`, as Redis' `maxmemory-policy`: \
                `noeviction` (the default), `allkeys-lru`, `volatile-ttl` and so on",
            ),
            default: None,
            parser: || parse_policy,
            apply: |config, policy| config.dbs.set_policy(policy),
        }),
        runtime: Some(Runtime {
            get: |config| config.dbs.policy().name().to_owned(),
            set: Set::Enum {
                values: &Policy::NAMES,
                apply: |config, index| {
                    config.dbs.set_policy(Policy::ALL[index]);
                    config.maxmemory.clear_pool();
                },
            },
        }),
    },
    ConfigOption {
        names: &["maxmemory-samples"],
        flag: Some(&Flag {
            help: Some("Keys sampled from each database for each eviction: from 1 to 64"),
            default: None,
            parser: || value_parser!(u32).range(1..=64),
            apply: |config, samples| config.maxmemory.set_samples(samples),
        }),
        runtime: Some(Runtime {
            get: |config| config.maxmemory.samples().to_string(),
            set: Set::Integer {
                min: 1,
                max: 64,
                apply: |config, n| config.maxmemory.set_samples(u32::try_from(n).unwrap_or(5)),
            },
        }),
    },
    ConfigOption {
        names: &["maxmemory-eviction-tenacity"],
        flag: Some(&Flag {
            help: Some(
                "How long eviction may run before each command, before it goes on in \
                the background: from 0 to 100, which is no limit",
            ),
            default: None,
            parser: || value_parser!(u32).range(0..=100),
            apply: |config, tenacity| config.maxmemory.set_tenacity(tenacity),
        }),
        runtime: Some(Runtime {
            get: |config| config.maxmemory.tenacity().to_string(),
            set: Set::Integer {
                min: 0,
                max: 100,
                apply: |config, n| {
                    config
                        .maxmemory
                        .set_tenacity(u32::try_from(n).unwrap_or(10));
                },
            },
        }),
    },
    ConfigOption {
        names: &["lfu-log-factor"],
        flag: Some(&Flag {
            help: Some(
                "How much rarer each further access counts under an LFU policy: from 0 \
                to `INT_MAX`",
            ),
            default: None,
            parser: || value_parser!(u32).range(0..=i64::from(i32::MAX)),
            apply: |config, factor| config.dbs.set_lfu_log_factor(factor),
        }),
        runtime: Some(Runtime {
            get: |config| config.dbs.lfu_log_factor().to_string(),
            set: Set::Integer {
                min: 0,
                max: i32::MAX as i64,
                apply: |config, n| {
                    config
                        .dbs
                        .set_lfu_log_factor(u32::try_from(n).unwrap_or(10));
                },
            },
        }),
    },
    ConfigOption {
        names: &["lfu-decay-time"],
        flag: Some(&Flag {
            help: Some(
                "Minutes after which an LFU access count drops by one, or 0 for never: \
                from 0 to `INT_MAX`",
            ),
            default: None,
            parser: || value_parser!(u32).range(0..=i64::from(i32::MAX)),
            apply: |config, minutes| config.dbs.set_lfu_decay_time(minutes),
        }),
        runtime: Some(Runtime {
            get: |config| config.dbs.lfu_decay_time().to_string(),
            set: Set::Integer {
                min: 0,
                max: i32::MAX as i64,
                apply: |config, n| config.dbs.set_lfu_decay_time(u32::try_from(n).unwrap_or(1)),
            },
        }),
    },
    ConfigOption {
        names: &["replica-ignore-maxmemory", "slave-ignore-maxmemory"],
        flag: Some(&Flag {
            help: Some("Whether a replica leaves eviction to its leader, as by default"),
            default: None,
            parser: || parse_yes_no,
            apply: |config, on| config.maxmemory.set_replica_ignore(on),
        }),
        runtime: Some(Runtime {
            get: |config| yes_no(config.maxmemory.replica_ignore()),
            set: Set::Bool(|config, on| config.maxmemory.set_replica_ignore(on)),
        }),
    },
    ConfigOption {
        names: &["lazyfree-lazy-eviction"],
        flag: Some(&Flag {
            help: Some(
                "Whether evicted values are freed in the background, their deletion \
                propagated as `UNLINK`",
            ),
            default: None,
            parser: || parse_yes_no,
            apply: |config, on| config.maxmemory.set_lazy(on),
        }),
        runtime: Some(Runtime {
            get: |config| yes_no(config.maxmemory.lazy()),
            set: Set::Bool(|config, on| config.maxmemory.set_lazy(on)),
        }),
    },
    ConfigOption {
        names: &["proto-max-bulk-len"],
        flag: Some(&Flag {
            help: Some("Longest argument a request may have, such as `512mb`"),
            default: None,
            parser: || parse_limit,
            apply: |config, len| config.live.set_max_bulk_len(len),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.max_bulk_len().to_string(),
            set: Set::Memory {
                min: 1024 * 1024,
                max: i64::MAX,
                apply: |config, len| {
                    config
                        .live
                        .set_max_bulk_len(usize::try_from(len).unwrap_or(usize::MAX));
                },
            },
        }),
    },
    ConfigOption {
        names: &["client-output-buffer-limit"],
        flag: Some(&OutputLimitsFlag),
        runtime: Some(Runtime {
            get: output_limits,
            set: Set::OutputLimits,
        }),
    },
    ConfigOption {
        names: &["client-query-buffer-limit"],
        flag: Some(&Flag {
            help: Some(
                "Most bytes a client may have buffered unparsed or queued in MULTI \
                before it is disconnected, such as `1gb`",
            ),
            default: None,
            parser: || parse_limit,
            apply: |config, limit| {
                let limits = config.live.input_limits();
                config.live.set_input_limits(InputLimits {
                    query_buffer: limit,
                    ..limits
                });
            },
        }),
        runtime: Some(Runtime {
            get: |config| config.live.input_limits().query_buffer.to_string(),
            set: Set::Refused(NOT_SETTABLE),
        }),
    },
    ConfigOption {
        names: &["maxclients"],
        flag: Some(&Flag {
            help: Some(
                "Most clients connected at once, past which a connection is refused, as \
                Redis' `maxclients`: from 1, lowered at startup to what the open files \
                limit allows",
            ),
            default: Some("10000"),
            parser: || value_parser!(u32).range(1..=i64::from(u32::MAX)),
            apply: |config, maxclients| config.live.set_maxclients(maxclients),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.maxclients().to_string(),
            set: Set::Applied {
                set: &Set::Integer {
                    min: 1,
                    max: u32::MAX as i64,
                    apply: |config, maxclients| {
                        let maxclients = u32::try_from(maxclients).unwrap_or(u32::MAX);
                        config.live.set_maxclients(maxclients);
                    },
                },
                apply: crate::network::update_maxclients,
            },
        }),
    },
    ConfigOption {
        names: &["timeout"],
        flag: Some(&Flag {
            help: Some(
                "Seconds a client may be idle before it is closed, or 0 for ever, as Redis' \
                `timeout`. Replicas, the link to a leader, and blocked and subscribed \
                clients are never closed for it",
            ),
            default: None,
            parser: || value_parser!(u32).range(0..=i64::from(i32::MAX)),
            apply: |config, seconds| config.live.set_timeout(seconds),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.timeout().to_string(),
            set: Set::Integer {
                min: 0,
                max: i32::MAX as i64,
                apply: |config, seconds| {
                    config
                        .live
                        .set_timeout(u32::try_from(seconds).unwrap_or_default());
                },
            },
        }),
    },
    ConfigOption {
        names: &["repl-diskless-load"],
        flag: Some(&Flag {
            help: Some(
                "How a replica loads the snapshot of a full sync, as Redis' \
                `repl-diskless-load`: `disabled` (the default) writes it to the RDB \
                file first, `on-empty-db`, `swapdb` or `flushdb`",
            ),
            default: None,
            parser: || parse_diskless_load,
            apply: |config, mode| config.live.set_repl_diskless_load(mode),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.repl_diskless_load().name().to_owned(),
            set: Set::Enum {
                values: &DisklessLoad::NAMES,
                apply: |config, i| config.live.set_repl_diskless_load(DisklessLoad::ALL[i]),
            },
        }),
    },
    ConfigOption {
        names: &["tracking-table-max-keys"],
        flag: Some(&Flag {
            help: Some(
                "Most keys `CLIENT TRACKING` remembers clients reading before it \
                invalidates some to make room, or 0 for no limit",
            ),
            default: None,
            parser: || value_parser!(u64).range(0..=i64::MAX.unsigned_abs()),
            apply: |config, max| config.tracker.set_max_keys(max),
        }),
        runtime: Some(Runtime {
            get: |config| config.tracker.max_keys().to_string(),
            set: Set::Integer {
                min: 0,
                max: i64::MAX,
                apply: |config, max| {
                    config
                        .tracker
                        .set_max_keys(u64::try_from(max).unwrap_or_default());
                },
            },
        }),
    },
    ConfigOption {
        names: &["loading-process-events-interval-bytes"],
        flag: Some(&Flag {
            help: Some(
                "How many bytes of a dataset load before clients are served again, as \
                Redis' `loading-process-events-interval-bytes`: from 1024 to `INT_MAX`",
            ),
            default: None,
            parser: || value_parser!(u64).range(1024..=u64::from(i32::MAX.unsigned_abs())),
            apply: |config, bytes| config.live.set_loading_process_events_interval_bytes(bytes),
        }),
        runtime: Some(Runtime {
            get: |config| {
                config
                    .live
                    .loading_process_events_interval_bytes()
                    .to_string()
            },
            set: Set::Integer {
                min: 1024,
                max: i32::MAX as i64,
                apply: |config, n| {
                    config
                        .live
                        .set_loading_process_events_interval_bytes(n.unsigned_abs());
                },
            },
        }),
    },
    ConfigOption {
        names: &["key-load-delay"],
        flag: Some(&Flag {
            help: Some(
                "Microseconds to wait after each key a dataset load reads, or, if \
                negative, one microsecond once in that many keys, as Redis' test hook \
                `key-load-delay`: from `INT_MIN` to `INT_MAX`",
            ),
            default: None,
            parser: || value_parser!(i32),
            apply: |config, delay| config.live.set_key_load_delay(delay),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.key_load_delay().to_string(),
            set: Set::Integer {
                min: i32::MIN as i64,
                max: i32::MAX as i64,
                apply: |config, n| {
                    config
                        .live
                        .set_key_load_delay(i32::try_from(n).unwrap_or(0));
                },
            },
        }),
    },
    ConfigOption {
        names: &["repl-ping-replica-period", "repl-ping-slave-period"],
        flag: Some(&Flag {
            help: Some(
                "Seconds a leader's stream to its replicas may carry nothing before \
                it pings them, as Redis' `repl-ping-replica-period`: from 1 to `INT_MAX`, \
                as Redis allows",
            ),
            default: None,
            parser: || value_parser!(u64).range(1..=u64::from(u32::MAX >> 1)),
            apply: |config, secs| {
                change_hub(config, |hub| {
                    hub.with_ping_period(Duration::from_secs(secs))
                });
            },
        }),
        runtime: Some(Runtime {
            get: |config| config.replication.ping_period().as_secs().to_string(),
            set: Set::Refused(NOT_SETTABLE),
        }),
    },
    ConfigOption {
        names: &["repl-timeout"],
        flag: Some(&Flag {
            help: Some(
                "Seconds a replica may go without taking what its leader sends, or a \
                leader without being heard from by its replica, before the link is \
                dropped, as Redis' `repl-timeout`: from 1 to `INT_MAX`, as Redis allows",
            ),
            default: None,
            parser: || value_parser!(u64).range(1..=u64::from(u32::MAX >> 1)),
            apply: |config, secs| {
                change_hub(config, |hub| hub.with_timeout(Duration::from_secs(secs)));
            },
        }),
        runtime: Some(Runtime {
            get: |config| config.replication.timeout().as_secs().to_string(),
            set: Set::Integer {
                min: 1,
                max: i32::MAX as i64,
                apply: |config, secs| {
                    let secs = u64::try_from(secs).unwrap_or(1);
                    config.replication.set_timeout(Duration::from_secs(secs));
                },
            },
        }),
    },
    ConfigOption {
        names: &["repl-backlog-size"],
        flag: Some(&Flag {
            help: Some(
                "Most of the replication stream kept for replicas to continue from, \
                such as `1mb`. Less than 16 KiB counts as 16 KiB, as in Redis",
            ),
            default: None,
            parser: || parse_memory,
            apply: |config, size| {
                change_hub(config, |hub| {
                    let ttl = hub.backlog_ttl();
                    hub.with_backlog(size, ttl)
                });
            },
        }),
        runtime: Some(Runtime {
            get: |config| config.replication.backlog_size().to_string(),
            set: Set::Applied {
                set: &Set::Memory {
                    min: 1,
                    max: i64::MAX,
                    apply: |config, size| {
                        let size = usize::try_from(size).unwrap_or(usize::MAX);
                        config.replication.store_backlog_size(size);
                    },
                },
                apply: |config| {
                    config.replication.resize_backlog();
                    Ok(())
                },
            },
        }),
    },
    ConfigOption {
        names: &["repl-backlog-ttl"],
        flag: Some(&Flag {
            help: Some("Seconds a leader with no replicas keeps its backlog, or 0 for ever"),
            default: None,
            parser: || value_parser!(u64),
            apply: |config, secs| {
                change_hub(config, |hub| {
                    let size = hub.backlog_size();
                    hub.with_backlog(size, Duration::from_secs(secs))
                });
            },
        }),
        runtime: Some(Runtime {
            get: |config| config.replication.backlog_ttl().as_secs().to_string(),
            set: Set::Refused(NOT_SETTABLE),
        }),
    },
    ConfigOption {
        names: &["replica-ignore-disk-write-errors"],
        flag: Some(&Flag {
            help: Some(
                "Whether a replica applies its leader's writes while it cannot write \
                them to its AOF, rather than exit as it does by default",
            ),
            default: None,
            parser: || parse_yes_no,
            apply: |config, on| config.live.set_replica_ignore_disk_write_errors(on),
        }),
        runtime: Some(Runtime {
            get: |config| yes_no(config.live.replica_ignore_disk_write_errors()),
            set: Set::Bool(|config, on| config.live.set_replica_ignore_disk_write_errors(on)),
        }),
    },
    ConfigOption {
        names: &["replica-priority", "slave-priority"],
        flag: Some(&Flag {
            help: Some(
                "The priority a replica reports to Sentinel in `INFO`, as Redis' \
                `replica-priority`: lower is preferred, and 0 never promoted",
            ),
            default: None,
            parser: || value_parser!(u32).range(0..=i64::from(i32::MAX)),
            apply: |config, priority| config.live.set_replica_priority(priority),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.replica_priority().to_string(),
            set: Set::Integer {
                min: 0,
                max: i32::MAX as i64,
                apply: |config, priority| {
                    let priority = u32::try_from(priority).unwrap_or_default();
                    config.live.set_replica_priority(priority);
                },
            },
        }),
    },
    ConfigOption {
        names: &["replica-read-only", "slave-read-only"],
        flag: Some(&Flag {
            help: Some(
                "Whether a replica refuses writes from its clients, as Redis' \
                `replica-read-only`. Writes a replica takes stay on it and its AOF",
            ),
            default: None,
            parser: || parse_yes_no,
            apply: |config, on| config.live.set_replica_read_only(on),
        }),
        runtime: Some(Runtime {
            get: |config| yes_no(config.live.replica_read_only()),
            set: Set::Bool(|config, on| config.live.set_replica_read_only(on)),
        }),
    },
    ConfigOption {
        names: &["replica-announced"],
        flag: Some(&Flag {
            help: Some(
                "Whether a replica asks Sentinel to announce it, which it reports in \
                `INFO`, as Redis' `replica-announced`",
            ),
            default: None,
            parser: || parse_yes_no,
            apply: |config, on| config.live.set_replica_announced(on),
        }),
        runtime: Some(Runtime {
            get: |config| yes_no(config.live.replica_announced()),
            set: Set::Bool(|config, on| config.live.set_replica_announced(on)),
        }),
    },
    ConfigOption {
        names: &["shutdown-timeout"],
        flag: Some(&Flag {
            help: Some(
                "Seconds a `SHUTDOWN` waits for lagging replicas, as Redis' \
                `shutdown-timeout`, or 0 not to wait",
            ),
            default: None,
            parser: || value_parser!(u64).range(0..=u64::from(u32::MAX >> 1)),
            apply: |config, secs| config.shutdown.set_timeout(Duration::from_secs(secs)),
        }),
        runtime: Some(Runtime {
            get: |config| config.shutdown.timeout().as_secs().to_string(),
            set: Set::Integer {
                min: 0,
                max: i32::MAX as i64,
                apply: |config, secs| {
                    let secs = u64::try_from(secs).unwrap_or_default();
                    config.shutdown.set_timeout(Duration::from_secs(secs));
                },
            },
        }),
    },
    ConfigOption {
        names: &["shutdown-on-sigint"],
        flag: Some(&ShutdownFlagsFlag {
            signal: "SIGINT",
            apply: |config, flags| config.live.set_shutdown_on_sigint(flags),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.shutdown_on_sigint().names(),
            set: Set::ShutdownFlags(|config, flags| config.live.set_shutdown_on_sigint(flags)),
        }),
    },
    ConfigOption {
        names: &["shutdown-on-sigterm"],
        flag: Some(&ShutdownFlagsFlag {
            signal: "SIGTERM",
            apply: |config, flags| config.live.set_shutdown_on_sigterm(flags),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.shutdown_on_sigterm().names(),
            set: Set::ShutdownFlags(|config, flags| config.live.set_shutdown_on_sigterm(flags)),
        }),
    },
    ConfigOption {
        names: &["enable-debug-command"],
        flag: Some(&Flag {
            help: Some(
                "Who may run `DEBUG`: `no` (the default), `yes`, or `local` for \
                clients on the loopback address, as Redis' `enable-debug-command`",
            ),
            default: Some("no"),
            parser: || ProtectedAction::from_str,
            apply: |config, who| config.enable_debug_command = who,
        }),
        runtime: Some(Runtime {
            get: |config| config.enable_debug_command.name().to_owned(),
            set: Set::Refused(IMMUTABLE),
        }),
    },
    ConfigOption {
        names: &["enable-module-command"],
        flag: Some(&Flag {
            help: Some(
                "Who may run `MODULE LOAD`, `LOADEX` and `UNLOAD`, as Redis' \
                `enable-module-command`",
            ),
            default: Some("no"),
            parser: || ProtectedAction::from_str,
            apply: |config, who| config.enable_module_command = who,
        }),
        runtime: Some(Runtime {
            get: |config| config.enable_module_command.name().to_owned(),
            set: Set::Refused(IMMUTABLE),
        }),
    },
    ConfigOption {
        names: &["io-threads"],
        flag: Some(&Flag {
            help: Some("Threads for socket I/O, counting the one that runs commands, as in Redis"),
            default: Some("1"),
            parser: || value_parser!(u16).range(1..=128),
            apply: |config, threads| config.io_threads = usize::from(threads),
        }),
        runtime: None,
    },
    ConfigOption {
        names: &["hz"],
        flag: Some(&Flag {
            help: Some(
                "How many times a second background tasks such as the active expire cycle \
                run, as Redis' `hz`: kept from 1 to 500",
            ),
            default: None,
            parser: || value_parser!(i64).range(0..=i64::from(i32::MAX)),
            apply: |config, hz| config.active_expire.set_hz(hz),
        }),
        runtime: Some(Runtime {
            get: |config| config.active_expire.hz().to_string(),
            set: Set::Integer {
                min: 0,
                max: i32::MAX as i64,
                apply: |config, hz| config.active_expire.set_hz(hz),
            },
        }),
    },
    ConfigOption {
        names: &["active-expire-effort"],
        flag: Some(&Flag {
            help: Some(
                "How hard the active expire cycle works to drop expired keys, as Redis' \
                `active-expire-effort`: from 1 to 10",
            ),
            default: None,
            parser: || value_parser!(i64).range(1..=10),
            apply: |config, effort| config.active_expire.set_effort(effort),
        }),
        runtime: Some(Runtime {
            get: |config| config.active_expire.effort().to_string(),
            set: Set::Integer {
                min: 1,
                max: 10,
                apply: |config, effort| config.active_expire.set_effort(effort),
            },
        }),
    },
    ConfigOption {
        names: &["notify-keyspace-events"],
        flag: Some(&Flag {
            help: Some(
                "The keyspace notifications to publish, as Redis' `notify-keyspace-events`: \
                a class character for each, such as `KEA`",
            ),
            default: None,
            parser: || {
                StringValueParser::new()
                    .try_map(|value| Classes::parse(value.as_bytes()).ok_or(INVALID_CLASSES))
            },
            apply: |config, classes| config.live.set_notify_keyspace_events(classes),
        }),
        runtime: Some(Runtime {
            get: |config| config.live.notify_keyspace_events().to_string(),
            set: Set::Classes(|config, classes| config.live.set_notify_keyspace_events(classes)),
        }),
    },
    ConfigOption {
        names: &["latency-monitor-threshold"],
        flag: None,
        runtime: Some(Runtime {
            get: |config| config.latency.threshold().to_string(),
            set: Set::Integer {
                min: 0,
                max: i64::MAX,
                apply: |config, ms| config.latency.set_threshold(ms),
            },
        }),
    },
    ConfigOption {
        names: &["aclfile"],
        flag: Some(&Flag {
            help: Some(
                "The ACL file users are loaded from at startup, and that `ACL LOAD` and \
                `ACL SAVE` use, relative to `dir` unless absolute, as Redis' `aclfile`",
            ),
            default: None,
            parser: StringValueParser::new,
            apply: |config, path| config.aclfile = path,
        }),
        runtime: Some(Runtime {
            get: |config| config.aclfile.clone(),
            set: Set::Refused(IMMUTABLE),
        }),
    },
    ConfigOption {
        names: &["user"],
        flag: Some(&UserFlag),
        runtime: None,
    },
    ConfigOption {
        names: &["acllog-max-len"],
        flag: None,
        runtime: Some(Runtime {
            get: |config| config.acl.log_max_len().to_string(),
            set: Set::Integer {
                min: 0,
                max: i64::MAX,
                apply: |config, len| {
                    config
                        .acl
                        .set_log_max_len(usize::try_from(len).unwrap_or(usize::MAX));
                },
            },
        }),
    },
    ConfigOption {
        names: &["latency-tracking"],
        flag: None,
        runtime: Some(Runtime {
            get: |config| yes_no(config.latency.tracking()),
            set: Set::Bool(|config, on| config.latency.set_tracking(on)),
        }),
    },
    ConfigOption {
        names: &["off-cpu-tracking"],
        flag: None,
        runtime: Some(Runtime {
            get: |config| yes_no(config.slowlog.off_cpu_tracking()),
            set: Set::Bool(|config, on| config.slowlog.set_off_cpu_tracking(on)),
        }),
    },
    ConfigOption {
        names: &["slowlog-entry-max-argc"],
        flag: None,
        runtime: Some(Runtime {
            get: |config| config.slowlog.max_argc().to_string(),
            set: Set::Integer {
                min: 2,
                max: i32::MAX as i64,
                apply: |config, argc| config.slowlog.set_max_argc(argc),
            },
        }),
    },
    ConfigOption {
        names: &["slowlog-entry-max-string-len"],
        flag: None,
        runtime: Some(Runtime {
            get: |config| config.slowlog.max_string_len().to_string(),
            set: Set::Integer {
                min: 1,
                max: i64::MAX,
                apply: |config, len| config.slowlog.set_max_string_len(len),
            },
        }),
    },
    ConfigOption {
        names: &["slowlog-log-slower-than"],
        flag: None,
        runtime: Some(Runtime {
            get: |config| config.slowlog.log_slower_than().to_string(),
            set: Set::Integer {
                min: -1,
                max: i64::MAX,
                apply: |config, us| config.slowlog.set_log_slower_than(us),
            },
        }),
    },
    ConfigOption {
        names: &["slowlog-max-len"],
        flag: None,
        runtime: Some(Runtime {
            get: |config| config.slowlog.max_len().to_string(),
            set: Set::Integer {
                min: 0,
                max: i64::MAX,
                apply: |config, len| config.slowlog.set_max_len(len),
            },
        }),
    },
    ConfigOption {
        names: &["stream-idmp-duration"],
        flag: None,
        runtime: Some(Runtime {
            get: |_| idmp::DEFAULT_DURATION.to_string(),
            set: Set::Refused(NOT_SETTABLE),
        }),
    },
    ConfigOption {
        names: &["stream-idmp-maxsize"],
        flag: None,
        runtime: Some(Runtime {
            get: |_| idmp::DEFAULT_MAX_SIZE.to_string(),
            set: Set::Refused(NOT_SETTABLE),
        }),
    },
];

/// The settings `CONFIG GET` and `CONFIG SET` know, in order of name.
pub(crate) fn settings() -> &'static [Setting] {
    static SETTINGS: LazyLock<Vec<Setting>> = LazyLock::new(|| {
        let mut settings: Vec<Setting> = OPTIONS
            .iter()
            .filter_map(|option| {
                option.runtime.as_ref().map(|runtime| Setting {
                    names: option.names,
                    get: runtime.get,
                    set: runtime.set,
                    hidden: HIDDEN.contains(&option.names[0]),
                })
            })
            .collect();
        settings.sort_unstable_by_key(|setting| setting.names[0]);
        settings
    });
    &SETTINGS
}

/// The setting named `name`, or one of its aliases, without regard to case.
pub(crate) fn lookup(name: &[u8]) -> Option<&'static Setting> {
    settings().iter().find(|setting| {
        setting
            .names
            .iter()
            .any(|known| known.as_bytes().eq_ignore_ascii_case(name))
    })
}

/// The command line, with a flag for each option that has one.
fn command() -> Command {
    OPTIONS
        .iter()
        .filter_map(|option| option.flag.map(|flag| flag.arg(option.names[0])))
        .fold(
            Command::new(env!("CARGO_PKG_NAME")).version(env!("CARGO_PKG_VERSION")),
            Command::arg,
        )
}

impl Config {
    /// The config the command line `args` asks for, its first item the
    /// program's name: each flag given, or with a default, applied in
    /// turn, with no dataset loaded yet (see
    /// [`load_at_startup`](crate::load_at_startup)). On a bad flag, or
    /// `--help` or `--version`, print as clap does and exit.
    ///
    /// # Errors
    /// Returns an error if the ACL users cannot be loaded (see
    /// [`Config::load_acl`]).
    pub fn from_args(args: impl IntoIterator<Item = impl Into<OsString>>) -> Result<Self> {
        let matches = command().get_matches_from(join_user_words(args));
        let config = Self::from_matches(&matches);
        config.load_acl()?;
        Ok(config)
    }

    /// The config `matches` asks for, without loading a dataset.
    fn from_matches(matches: &ArgMatches) -> Self {
        // Every field the flags set starts at its default, the port and
        // databases at their flags'.
        let dbs = Rc::new(Databases::new(1));
        let mut config = Config::new(0, None, None, AofOptions::default(), dbs, None);
        for option in OPTIONS {
            if let Some(flag) = option.flag {
                flag.apply(option.names[0], matches, &mut config);
            }
        }
        config
    }
}

/// An empty file name or list as none, as Redis keeps its `tls-*` ones.
fn non_empty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

/// `tls-auth-clients`' mode, in any case.
fn parse_auth_clients(s: &str) -> Result<AuthClients, String> {
    AuthClients::NAMES
        .iter()
        .position(|name| s.eq_ignore_ascii_case(name))
        .map(AuthClients::from_index)
        .ok_or_else(|| format!("expected one of {}", AuthClients::NAMES.join(", ")))
}

/// `yes` or `no`, in any case, as Redis reads a boolean option.
fn parse_yes_no(s: &str) -> Result<bool, String> {
    match s.to_ascii_lowercase().as_str() {
        "yes" => Ok(true),
        "no" => Ok(false),
        other => Err(format!("expected 'yes' or 'no', got '{other}'")),
    }
}

/// Take a `dbfilename` only as a file name, as Redis' `isValidDBfilename`:
/// a save renames over it, so a path could name any file, an AOF's
/// among them.
fn parse_dbfilename(s: &str) -> Result<String, String> {
    if s.contains(['/', '\\']) {
        return Err("dbfilename can't be a path, just a filename".into());
    }
    Ok(s.to_owned())
}

/// Take a `backupdirname` only as a directory name, as Redis'
/// `isValidBackupdirname`: `BACKUP` removes every file in it.
fn parse_backupdirname(s: &str) -> Result<String, String> {
    if s.is_empty() {
        return Err("backupdirname can't be empty".into());
    }
    if s.contains(['/', '\\']) {
        return Err("backupdirname can't be a path, just a dirname".into());
    }
    Ok(s.to_owned())
}

/// Parse a database count, from 1 up to `i32::MAX` as Redis accepts.
fn parse_databases(s: &str) -> Result<usize, String> {
    s.parse::<i32>()
        .ok()
        .filter(|&n| n >= 1)
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(|| format!("argument must be between 1 and 2147483647 inclusive: '{s}'"))
}

/// Parse `unixsocketperm` as Redis reads an octal setting, with
/// `strtoll` in base 8: white space, then a sign and digits, all of them
/// read, up to 777.
fn parse_unixsocketperm(s: &str) -> Result<u32, String> {
    const MAX: i64 = 0o777;
    let unparsed = || "argument couldn't be parsed as an octal number".to_owned();
    let trimmed = s.trim_start_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r']);
    let (negative, digits) = match trimmed.as_bytes().first() {
        Some(b'-') => (true, &trimmed[1..]),
        Some(b'+') => (false, &trimmed[1..]),
        _ => (false, trimmed),
    };
    let n = if s.is_empty() {
        // `strtoll` reads nothing from an empty string, which ends there.
        0
    } else {
        if digits.is_empty() || !digits.bytes().all(|b| (b'0'..=b'7').contains(&b)) {
            return Err(unparsed());
        }
        let n = i64::from_str_radix(digits, 8).map_err(|_| unparsed())?;
        if negative {
            -n
        } else {
            n
        }
    };
    if !(0..=MAX).contains(&n) {
        return Err(format!("argument must be between 0 and {MAX:o} inclusive"));
    }
    u32::try_from(n).map_err(|_| unparsed())
}

/// Parse an `appendfsync` policy, in any case.
fn parse_appendfsync(s: &str) -> Result<AppendFsync, String> {
    s.parse().map_err(|e: anyhow::Error| e.to_string())
}

/// Parse `repl-diskless-load`, in any case.
fn parse_diskless_load(s: &str) -> Result<DisklessLoad, String> {
    DisklessLoad::from_name(s).ok_or_else(|| {
        format!(
            "argument(s) must be one of the following: {}",
            DisklessLoad::NAMES.join(", ")
        )
    })
}

/// Parse `maxmemory` as Redis' `memtoull` reads it.
fn parse_maxmemory(s: &str) -> Result<u64, String> {
    memtoull(s.as_bytes()).ok_or_else(|| "argument must be a memory value".to_owned())
}

/// Parse `maxmemory-clients`, as `CONFIG SET` reads it.
fn parse_maxmemory_clients(s: &str) -> Result<i64, String> {
    memory_or_percent(s.as_bytes())
}

/// Parse `maxmemory-policy`, in any case.
fn parse_policy(s: &str) -> Result<Policy, String> {
    Policy::from_name(s.as_bytes()).ok_or_else(|| {
        format!(
            "argument(s) must be one of the following: {}",
            Policy::NAMES.join(", ")
        )
    })
}

/// Parse an input limit, an amount of memory of at least 1 MiB, as Redis
/// requires.
fn parse_limit(s: &str) -> Result<usize, String> {
    const MIN: usize = 1024 * 1024;
    let bytes = parse_memory(s)?;
    if bytes < MIN {
        return Err(format!("must be at least {MIN} bytes"));
    }
    Ok(bytes)
}

/// Parse a positive amount of memory as Redis does, such as `1048576`,
/// `64kb` or `1gb` (`k`, `m` and `g` are powers of 1000).
fn parse_memory(s: &str) -> Result<usize, String> {
    parse_memory_or_zero(s)
        .ok()
        .filter(|&n| n > 0)
        .ok_or_else(|| format!("invalid memory amount '{s}'"))
}

/// Parse an amount of memory as [`parse_memory`] does, or 0.
fn parse_memory_or_zero(s: &str) -> Result<usize, String> {
    let digits = s.bytes().take_while(u8::is_ascii_digit).count();
    let (number, unit) = s.split_at(digits);
    let unit: usize = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" => 1000,
        "kb" => 1024,
        "m" => 1000 * 1000,
        "mb" => 1024 * 1024,
        "g" => 1000 * 1000 * 1000,
        "gb" => 1024 * 1024 * 1024,
        _ => return Err(format!("invalid memory amount '{s}'")),
    };
    let bytes = number
        .parse::<usize>()
        .ok()
        .and_then(|n| n.checked_mul(unit))
        .ok_or_else(|| format!("invalid memory amount '{s}'"))?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_words_run_up_to_the_next_double_dash_flag() {
        let joined = join_user_words([
            "redis-rs", "--user", "alice", "on", "-@all", "+get", "--port", "0", "--user",
        ]);
        assert_eq!(
            joined,
            [
                "redis-rs",
                "--user",
                "alice\0on\0-@all\0+get\0",
                "--port",
                "0",
                "--user",
                ""
            ]
            .map(OsString::from)
        );
        // The first word is taken whatever it starts with, and each word
        // stays whole.
        let joined = join_user_words(["--user", "--odd", "a b", "--user=bob", "on"]);
        assert_eq!(
            joined,
            ["--user", "--odd\0a b\0", "--user", "bob\0on\0"].map(OsString::from)
        );
    }

    #[test]
    fn settings_are_in_order_of_name() {
        for pair in settings().windows(2) {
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

    #[test]
    fn a_database_count_is_between_one_and_i32_max() {
        assert_eq!(parse_databases("1"), Ok(1));
        assert_eq!(parse_databases("16"), Ok(16));
        assert_eq!(parse_databases("2147483647"), Ok(2_147_483_647));
        assert!(parse_databases("0").is_err());
        assert!(parse_databases("-1").is_err());
        assert!(parse_databases("2147483648").is_err());
        assert!(parse_databases("x").is_err());
    }

    #[test]
    fn parses_memory_amounts_as_redis_does() {
        assert_eq!(parse_limit("1048576"), Ok(1024 * 1024));
        assert_eq!(parse_limit("1mb"), Ok(1024 * 1024));
        assert_eq!(parse_limit("2M"), Ok(2_000_000));
        assert_eq!(parse_limit("1GB"), Ok(1024 * 1024 * 1024));
        assert_eq!(parse_limit("1024kb"), Ok(1024 * 1024));
        assert!(parse_limit("1048575").is_err());
        assert!(parse_limit("1k").is_err());
        assert!(parse_limit("-1mb").is_err());
        assert!(parse_limit("mb").is_err());
        assert!(parse_limit("1tb").is_err());
        assert!(parse_limit("99999999999999999999gb").is_err());
    }

    #[test]
    fn a_backlog_size_may_be_small_but_not_zero() {
        assert_eq!(parse_memory("16kb"), Ok(16 * 1024));
        assert_eq!(parse_memory("1"), Ok(1));
        assert!(parse_memory("0").is_err());
        assert!(parse_memory("0mb").is_err());
        // `auto-aof-rewrite-min-size` may be 0.
        assert_eq!(parse_memory_or_zero("0"), Ok(0));
        assert_eq!(parse_memory_or_zero("64mb"), Ok(64 * 1024 * 1024));
        assert!(parse_memory_or_zero("-1").is_err());
    }

    /// The config the command line `args`, after the program's name, asks
    /// for, without a dataset.
    fn parsed(args: &[&str]) -> Config {
        let args = std::iter::once("redis-rs").chain(args.iter().copied());
        Config::from_matches(&command().get_matches_from(args))
    }

    /// Every setting's value in `config`, by name, as `CONFIG GET` shows it.
    fn shown(config: &Config) -> Vec<(&'static str, String)> {
        settings()
            .iter()
            .map(|setting| (setting.names[0], (setting.get)(config)))
            .collect()
    }

    /// `client-output-buffer-limit` takes one argument split at spaces, as
    /// Redis splits a config line, or each argument apart, and may repeat,
    /// a later class overriding an earlier one.
    #[test]
    fn client_output_buffer_limit_is_read_at_startup() {
        let shown = |args: &[&str]| {
            output_limits(&parsed(&[&["--client-output-buffer-limit"], args].concat()))
        };
        assert_eq!(
            shown(&["pubsub 1mb 512kb 5"]),
            "normal 0 0 0 slave 268435456 67108864 60 pubsub 1048576 524288 5"
        );
        assert_eq!(
            shown(&["normal", "1", "2", "3", "replica", "4", "5", "6"]),
            "normal 1 2 3 slave 4 5 6 pubsub 33554432 8388608 60"
        );
        let repeated = parsed(&[
            "--client-output-buffer-limit",
            "normal 1 2 3",
            "--client-output-buffer-limit",
            "normal 4 5 6 pubsub 7 8 9",
        ]);
        assert_eq!(
            output_limits(&repeated),
            "normal 4 5 6 slave 268435456 67108864 60 pubsub 7 8 9"
        );
    }

    #[test]
    fn names_are_unique_without_regard_to_case() {
        let mut seen = std::collections::HashSet::new();
        for name in OPTIONS.iter().flat_map(|option| option.names) {
            assert!(seen.insert(name.to_ascii_lowercase()), "{name}");
            assert_eq!(*name, name.to_ascii_lowercase(), "{name}");
        }
    }

    #[test]
    fn every_option_has_a_flag_or_a_setting() {
        for option in OPTIONS {
            assert!(
                option.flag.is_some() || option.runtime.is_some(),
                "{}",
                option.names[0]
            );
        }
    }

    #[test]
    fn the_command_line_is_well_formed() {
        command().debug_assert();
    }

    /// The flags and their help, as `--help` lists them.
    #[test]
    fn help_lists_every_flag() {
        // Line by line, ignoring trailing whitespace: clap pads empty help
        // with spaces that editors strip, and CRLF checkouts add carriage
        // returns.
        fn lines(text: &str) -> Vec<&str> {
            text.lines().map(str::trim_end).collect()
        }
        // Each help on the line after its flag and unwrapped, as the
        // binary prints it while clap puts each on the next line, whether
        // or not clap's `wrap_help` is on, as the benchmarks' divan turns
        // it on in test builds.
        let help = command()
            .term_width(0)
            .next_line_help(true)
            .render_help()
            .to_string();
        assert_eq!(
            lines(&help),
            lines(include_str!("../../tests/fixtures/cli-help.txt"))
        );
    }

    /// No flag leaves the config as `Config::new` makes it, but for the
    /// port, which has no default there.
    #[test]
    fn flag_defaults_are_the_config_defaults() {
        let dbs = Rc::new(Databases::default());
        let config = Config::new(0, None, None, AofOptions::default(), dbs, None);
        let parsed = parsed(&[]);
        assert_eq!(shown(&parsed), shown(&config));
        assert_eq!(parsed.port, 6379);
        assert_eq!(parsed.replicaof, None);
        assert_eq!(parsed.io_threads, config.io_threads);
    }

    /// Each setting with a flag, given the value `CONFIG GET` shows for it,
    /// keeps that value, as Redis' `CONFIG REWRITE` relies on.
    #[test]
    fn a_value_shown_is_one_a_flag_takes() {
        let defaults = parsed(&[]);
        for option in OPTIONS.iter().filter(|option| option.flag.is_some()) {
            let Some(runtime) = &option.runtime else {
                continue;
            };
            let name = option.names[0];
            let value = (runtime.get)(&defaults);
            let config = parsed(&[&format!("--{name}"), &value]);
            assert_eq!((runtime.get)(&config), value, "{name}");
        }
    }

    /// `--repl-backlog-size` raises a replica's output limits to it when
    /// larger, as Redis does, and keeps `--repl-backlog-ttl` whichever
    /// comes first.
    #[test]
    fn a_large_backlog_raises_the_replica_limits() {
        const MB: usize = 1024 * 1024;
        let defaults = parsed(&[]).replication.replica_limits();
        assert_eq!(defaults, (256 * MB, 64 * MB));
        for args in [
            ["--repl-backlog-size", "512mb", "--repl-backlog-ttl", "5"],
            ["--repl-backlog-ttl", "5", "--repl-backlog-size", "512mb"],
        ] {
            let config = parsed(&args);
            assert_eq!(config.replication.replica_limits(), (512 * MB, 512 * MB));
            assert_eq!(config.replication.backlog_size(), 512 * MB);
            assert_eq!(config.replication.backlog_ttl(), Duration::from_secs(5));
        }
        // Between the two, it raises only the soft limit.
        let between = parsed(&["--repl-backlog-size", "100mb"]);
        assert_eq!(between.replication.replica_limits(), (256 * MB, 100 * MB));
    }

    /// As Redis 8.12 reads `unixsocketperm` at startup.
    #[test]
    fn unixsocketperm_reads_as_redis_reads_it() {
        let unparsed = Err("argument couldn't be parsed as an octal number".to_owned());
        let out_of_range = Err("argument must be between 0 and 777 inclusive".to_owned());
        let cases = [
            ("777", Ok(0o777)),
            ("0700", Ok(0o700)),
            ("07", Ok(0o7)),
            ("+7", Ok(0o7)),
            ("-0", Ok(0)),
            (" 7", Ok(0o7)),
            ("", Ok(0)),
            ("1000", out_of_range.clone()),
            ("-1", out_of_range.clone()),
            (" -1", out_of_range),
            ("888", unparsed.clone()),
            ("abc", unparsed.clone()),
            ("0o7", unparsed.clone()),
            ("0x7", unparsed.clone()),
            ("7 ", unparsed.clone()),
            ("+", unparsed.clone()),
            (" ", unparsed.clone()),
            ("77777777777777777777777", unparsed),
        ];
        for (value, expected) in cases {
            assert_eq!(parse_unixsocketperm(value), expected, "{value:?}");
        }
    }

    /// Each flag sets its option, which `CONFIG GET` then shows.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn every_flag_sets_its_option() {
        let cases: &[(&str, &str, &str)] = &[
            ("port", "7000", ""),
            ("unixsocket", "/tmp/redis.sock", "/tmp/redis.sock"),
            ("unixsocketperm", "0770", "770"),
            ("tls-port", "6380", "6380"),
            ("tls-cert-file", "server.crt", "server.crt"),
            ("tls-key-file", "server.key", "server.key"),
            ("tls-ca-cert-file", "ca.crt", "ca.crt"),
            ("tls-ca-cert-dir", "certs", "certs"),
            ("tls-auth-clients", "OPTIONAL", "optional"),
            ("tls-protocols", "TLSv1.3", "TLSv1.3"),
            (
                "tls-ciphersuites",
                "TLS_AES_128_GCM_SHA256",
                "TLS_AES_128_GCM_SHA256",
            ),
            ("tls-replication", "YES", "yes"),
            ("tls-cluster", "yes", "yes"),
            ("replicaof", "127.0.0.1 7001", ""),
            ("dir", "/var/data", "/var/data"),
            ("dbfilename", "x.rdb", "x.rdb"),
            ("save", "100 5", "100 5"),
            ("stop-writes-on-bgsave-error", "no", "no"),
            ("rdb-del-sync-files", "yes", "yes"),
            ("appendonly", "YES", "yes"),
            ("appenddirname", "ad", "ad"),
            ("appendfilename", "af.aof", "af.aof"),
            ("appendfsync", "always", "always"),
            ("auto-aof-rewrite-percentage", "55", "55"),
            ("auto-aof-rewrite-min-size", "1mb", "1048576"),
            ("backupdirname", "bd", "bd"),
            ("backup-sealed-ttl", "60", "60"),
            ("databases", "5", "5"),
            ("rdbcompression", "no", "no"),
            ("maxmemory", "10K", "10000"),
            ("maxmemory-clients", "10%", "10%"),
            ("maxmemory-policy", "ALLKEYS-LFU", "allkeys-lfu"),
            ("maxmemory-samples", "64", "64"),
            ("maxmemory-eviction-tenacity", "100", "100"),
            ("lfu-log-factor", "0", "0"),
            ("lfu-decay-time", "7", "7"),
            ("replica-ignore-maxmemory", "no", "no"),
            ("lazyfree-lazy-eviction", "yes", "yes"),
            ("proto-max-bulk-len", "2mb", "2097152"),
            (
                "client-output-buffer-limit",
                "pubsub 1mb 2k 3",
                "normal 0 0 0 slave 268435456 67108864 60 pubsub 1048576 2000 3",
            ),
            ("client-query-buffer-limit", "3M", "3000000"),
            ("maxclients", "77", "77"),
            ("timeout", "30", "30"),
            ("repl-diskless-load", "SWAPDB", "swapdb"),
            ("tracking-table-max-keys", "5", "5"),
            ("loading-process-events-interval-bytes", "1024", "1024"),
            ("key-load-delay", "-5", "-5"),
            ("repl-ping-replica-period", "7", "7"),
            ("repl-timeout", "33", "33"),
            // Less than 16 KiB counts as 16 KiB.
            ("repl-backlog-size", "1k", "16384"),
            ("repl-backlog-ttl", "0", "0"),
            ("replica-ignore-disk-write-errors", "yes", "yes"),
            ("replica-priority", "7", "7"),
            ("replica-read-only", "no", "no"),
            ("replica-announced", "NO", "no"),
            ("shutdown-timeout", "4", "4"),
            ("shutdown-on-sigint", "save now", "save now"),
            ("shutdown-on-sigterm", "NOSAVE", "nosave"),
            ("enable-debug-command", "local", "local"),
            ("enable-module-command", "yes", "yes"),
            ("io-threads", "3", ""),
            // Kept from 1 to 500, as Redis' `updateHZ` keeps it.
            ("hz", "1000", "500"),
            ("active-expire-effort", "4", "4"),
            ("notify-keyspace-events", "KEA", "AKE"),
            ("aclfile", "users.acl", "users.acl"),
            ("user", "alice", ""),
        ];
        let flags: Vec<&str> = OPTIONS
            .iter()
            .filter(|option| option.flag.is_some())
            .map(|option| option.names[0])
            .collect();
        let named: Vec<&str> = cases.iter().map(|&(name, ..)| name).collect();
        assert_eq!(named, flags, "a case for each flag, in order");
        for &(name, value, expected) in cases {
            let config = parsed(&[&format!("--{name}"), value]);
            match lookup(name.as_bytes()) {
                Some(setting) => assert_eq!((setting.get)(&config), expected, "{name}"),
                None => assert_eq!(expected, "", "{name} is not a setting"),
            }
        }
        // Flags given as separate words, or more than once, the last
        // counting, as Redis takes a directive with several arguments.
        let config = parsed(&["--shutdown-on-sigint", "force", "save"]);
        assert_eq!(config.live.shutdown_on_sigint().names(), "save force");
        let config = parsed(&[
            "--shutdown-on-sigterm",
            "save",
            "--shutdown-on-sigterm",
            "nosave",
        ]);
        assert_eq!(config.live.shutdown_on_sigterm().names(), "nosave");
        let config = parsed(&["--port", "7000", "--replicaof", "h 1", "--io-threads", "3"]);
        assert_eq!(config.port, 7000);
        assert_eq!(config.replicaof.as_deref(), Some("h 1"));
        assert_eq!(config.io_threads, 3);
    }
}
