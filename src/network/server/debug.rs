//! `DEBUG` and `MODULE`, as Redis' `debug.c` and `module.c` run them, and
//! the `enable-debug-command` and `enable-module-command` options that
//! guard them.
//!
//! `DEBUG` has the subcommands that clients and test suites use. Those
//! that crash the server, tune jemalloc, or report on Redis' own C
//! structures, cluster or scripting are left out, and reply as unknown.
//! `MODULE` lists no modules, since this server cannot load C modules.

use std::{
    fmt::Write as _, fs::File, io::BufReader, rc::Rc, sync::atomic::AtomicBool, time::Duration,
};

use anyhow::{anyhow, bail, Result};
use bytes::Bytes;

use crate::data::{self, dataset_digest, Store, TOO_LONG};
use crate::network::aof::{self, Replayed};
use crate::network::resp::{Proto, Value};
use crate::network::{appendonly, command, loading, rewrite, AofReplayer, AofWriter};
use crate::types::{self, Command, RedisError};

use super::super::args;
use super::StoreCommands;
use super::{Response, Server};

/// What `DEBUG RELOAD` replies when the RDB file could not be loaded.
const RELOAD_FAILED: &str = "ERR Error trying to load the RDB dump, check server logs.";

/// What `DEBUG LOADAOF` replies when the AOF could not be loaded.
const LOADAOF_FAILED: &str = "ERR Error trying to load the AOF files, check server logs.";

/// Redis' `DEBUG HELP`, keeping only the subcommands this server has, in
/// Redis' order and words.
const DEBUG_HELP: &[&str] = &[
    "DEBUG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "CHANGE-REPL-ID",
    "    Change the replication IDs of the instance.",
    "    Dangerous: should be used only for testing the replication subsystem.",
    "DIGEST",
    "    Output a hex signature representing the current DB content.",
    "DIGEST-VALUE <key> [<key> ...]",
    "    Output a hex signature of the values of all the specified keys.",
    "ERROR <string>",
    "    Return a Redis protocol error with <string> as message. Useful for clients",
    "    unit tests to simulate Redis errors.",
    "LEAK <string>",
    "    Create a memory leak of the input string.",
    "LOG <message>",
    "    Write <message> to the server log.",
    "LOADAOF",
    "    Flush the AOF buffers on disk and reload the AOF in memory.",
    "OBJECT <key>",
    "    Show low level info about `key` and associated value.",
    "POPULATE <count> [<prefix>] [<size>]",
    "    Create <count> string keys named key:<num>. If <prefix> is specified then",
    "    it is used instead of the 'key' prefix. These are not propagated to",
    "    replicas. Cluster slots are not respected so keys not belonging to the",
    "    current node can be created in cluster mode.",
    "PROTOCOL <type>",
    "    Reply with a test value of the specified type. <type> can be: string,",
    "    integer, double, bignum, null, array, set, map, attrib, push, verbatim,",
    "    true, false.",
    "RELOAD [option ...]",
    "    Save the RDB on disk and reload it back to memory. Valid <option> values:",
    "    * MERGE: conflicting keys will be loaded from RDB.",
    "    * NOFLUSH: the existing database will not be removed before load, but",
    "      conflicting keys will generate an exception and kill the server.",
    "    * NOSAVE: the database will be loaded from an existing RDB file.",
    "    Examples:",
    "    * DEBUG RELOAD: verify that the server is able to persist, flush and reload",
    "      the database.",
    "    * DEBUG RELOAD NOSAVE: replace the current database with the contents of an",
    "      existing RDB file.",
    "    * DEBUG RELOAD NOSAVE NOFLUSH MERGE: add the contents of an existing RDB",
    "      file to the database.",
    "SET-ACTIVE-EXPIRE <0|1>",
    "    Setting it to 0 disables expiring keys (and hash-fields) in background ",
    "    when they are not accessed (otherwise the Redis behavior). Setting it",
    "    to 1 reenables back the default.",
    "QUICKLIST-PACKED-THRESHOLD <size>",
    "    Sets the threshold for elements to be inserted as plain vs packed nodes",
    "    Default value is 1GB, allows values up to 4GB. Setting to 0 restores to default.",
    "SLEEP <seconds>",
    "    Stop the server for <seconds>. Decimals allowed.",
    "LISTPACK <key>",
    "    Show low level info about the listpack encoding of <key>.",
    "QUICKLIST <key> [<0|1>]",
    "    Show low level info about the quicklist encoding of <key>.",
    "    The optional argument (0 by default) sets the level of detail",
    "HOTKEYS-SHIFT-START <milliseconds>",
    "    Move the start of the current HOTKEYS tracking <milliseconds> into the past.",
    "HELP",
    "    Print this help.",
];

/// Redis' `MODULE HELP`.
const MODULE_HELP: &[&str] = &[
    "MODULE <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "LIST",
    "    Return a list of loaded modules.",
    "LOAD <path> [<arg> ...]",
    "    Load a module library from <path>, passing to it any optional arguments.",
    "LOADEX <path> [[CONFIG NAME VALUE] [CONFIG NAME VALUE]] [ARGS ...]",
    "    Load a module library from <path>, while passing it module configurations and optional arguments.",
    "UNLOAD <name>",
    "    Unload a module.",
    "HELP",
    "    Print this help.",
];

/// The `DEBUG PROTOCOL` types, as its error lists them.
const PROTOCOL_TYPES: &str =
    "string|integer|double|bignum|null|array|set|map|attrib|push|verbatim|true|false";

fn help(lines: &[&str]) -> Value {
    Value::Array(
        lines
            .iter()
            .map(|line| Value::String((*line).to_owned()))
            .collect(),
    )
}

impl Server {
    /// Refuse `DEBUG`, or `MODULE LOAD`, `LOADEX` or `UNLOAD`, unless the
    /// option that guards it lets this client run it, as Redis'
    /// `processCommand` does for its protected commands. As there, it
    /// comes after the arity check and before authentication.
    pub(super) fn check_protected(&self, command: Command, args: &[Bytes]) -> Result<()> {
        let (option, name, setting) = match command {
            Command::Debug => (
                self.config.enable_debug_command,
                "DEBUG",
                "enable-debug-command",
            ),
            Command::Module
                if args.first().is_some_and(|sub| {
                    [&b"load"[..], b"loadex", b"unload"]
                        .iter()
                        .any(|name| sub.eq_ignore_ascii_case(name))
                }) =>
            {
                (
                    self.config.enable_module_command,
                    "MODULE",
                    "enable-module-command",
                )
            }
            _ => return Ok(()),
        };
        if option.allows(self.client.peer().is_local()) {
            return Ok(());
        }
        bail!(
            "ERR {name} command not allowed. If the {setting} option is set to \"local\", you can run it from a local connection, otherwise you need to set this option in the configuration file, and then restart the server."
        )
    }

    /// `MODULE LIST | LOAD | LOADEX | UNLOAD | HELP`. No module is ever
    /// loaded: this server cannot load Redis' C modules.
    pub(super) fn handle_module(args: &[Bytes]) -> Result<Value> {
        let sub = &args[0];
        Ok(if sub.eq_ignore_ascii_case(b"list") {
            Value::Array(Vec::new())
        } else if sub.eq_ignore_ascii_case(b"load") || sub.eq_ignore_ascii_case(b"loadex") {
            eprintln!(
                "Module {} failed to load: modules are not supported",
                String::from_utf8_lossy(&args[1])
            );
            bail!("ERR Error loading the extension. Please check the server logs.")
        } else if sub.eq_ignore_ascii_case(b"unload") {
            bail!("ERR Error unloading module: no such module with that name")
        } else {
            help(MODULE_HELP)
        })
    }

    /// `DEBUG <subcommand> [<arg> ...]`.
    // One arm per subcommand.
    #[allow(clippy::too_many_lines)]
    pub(super) async fn handle_debug(&self, args: &[Bytes]) -> Result<Response> {
        let sub = &args[0];
        let is = |name: &str| sub.eq_ignore_ascii_case(name.as_bytes());
        // Counted with `DEBUG` itself, as Redis' `argc`.
        let words = args.len() + 1;
        let store = self.store();
        let reply = if is("help") && words == 2 {
            help(DEBUG_HELP)
        } else if is("reload") {
            self.debug_reload(&args[1..]).await?
        } else if is("loadaof") {
            self.debug_loadaof().await?
        } else if is("object") && words == 3 {
            debug_object(store, args::arg_key(&args[1]))?
        } else if is("listpack") && words == 3 {
            let key = args::arg_key(&args[1]);
            match store.object_encoding(key) {
                None => bail!("ERR no such key"),
                Some("listpack") => {
                    println!("{}: listpack", key.escape_ascii());
                    Value::String("Listpack structure printed on stdout".into())
                }
                Some(_) => bail!("ERR Not a listpack encoded object."),
            }
        } else if is("quicklist") && (words == 3 || words == 4) {
            let key = args::arg_key(&args[1]);
            match store.object_encoding(key) {
                None => bail!("ERR no such key"),
                Some("quicklist") => {
                    let layout = store.list_layout(key).unwrap_or_default();
                    println!(
                        "{}: quicklist of nodes (elements, plain) {layout:?}",
                        key.escape_ascii()
                    );
                    Value::String("Quicklist structure printed on stdout".into())
                }
                Some(_) => bail!("ERR Not a quicklist encoded object."),
            }
        } else if is("populate") && (3..=5).contains(&words) {
            let count = positive(&args[1])?;
            let size = match args.get(3) {
                Some(size) => usize::try_from(positive(size)?)?,
                None => 0,
            };
            // Unlike Redis, which allocates any size and aborts when it
            // cannot, a value longer than a client could write is refused.
            if size > self.config.live.max_bulk_len() {
                bail!(TOO_LONG);
            }
            let prefix = args.get(2).map_or(&b"key"[..], |prefix| &prefix[..]);
            store.populate(count, prefix, size);
            Value::String("OK".into())
        } else if is("digest") && words == 2 {
            let mut digest = dataset_digest::Sha::default();
            for db in self.config.dbs.iter() {
                db.add_to_digest(&mut digest);
            }
            Value::String(dataset_digest::hex(&digest))
        } else if is("digest-value") {
            Value::Array(
                args[1..]
                    .iter()
                    .map(|key| Value::String(dataset_digest::hex(&store.value_digest(key))))
                    .collect(),
            )
        } else if is("protocol") && words == 3 {
            return debug_protocol(&args[1], self.client.proto());
        } else if is("sleep") && words == 3 {
            let seconds = strtod_prefix(&args[1]);
            // As in Redis, the whole server stops, for the time in whole
            // microseconds. A time whose microseconds overflow a 64-bit
            // integer does not sleep, as Redis on x86-64, where the
            // conversion gives a negative time that `nanosleep` refuses.
            #[allow(clippy::cast_precision_loss)]
            let limit = i64::MAX as f64;
            let micros = seconds * 1e6;
            if micros > 0.0 && micros < limit {
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                std::thread::sleep(Duration::from_micros(micros as u64));
            }
            Value::String("OK".into())
        } else if is("set-active-expire") && words == 3 {
            // As Redis' `atoi`: any number but 0 turns it on.
            let on = command::atoi(&args[1]) != 0;
            self.config.active_expire.set_enabled(on);
            Value::String("OK".into())
        } else if is("leak") && words == 3 {
            // Nothing needs leaking.
            Value::String("OK".into())
        } else if is("log") && words == 3 {
            eprintln!("DEBUG LOG: {}", String::from_utf8_lossy(&args[1]));
            Value::String("OK".into())
        } else if is("quicklist-packed-threshold") && words == 3 {
            if !memtoull(&args[1]).is_some_and(data::set_packed_threshold) {
                bail!("ERR argument must be a memory value bigger than 1 and smaller than 4gb");
            }
            Value::String("OK".into())
        } else if is("error") && words == 3 {
            Value::Error(String::from_utf8_lossy(&args[1]).replace(['\r', '\n'], " "))
        } else if is("change-repl-id") && words == 2 {
            eprintln!("Changing replication IDs after receiving DEBUG change-repl-id");
            self.config.replication.reset_replid();
            Value::String("OK".into())
        } else if is("hotkeys-shift-start") && words == 3 {
            let ms = std::str::from_utf8(&args[1])
                .ok()
                .and_then(data::string2ll)
                .ok_or(RedisError::InvalidInteger)?;
            self.config.hotkeys.shift_start(ms)?;
            Value::String("OK".into())
        } else {
            bail!(
                "ERR unknown subcommand or wrong number of arguments for '{}'. Try DEBUG HELP.",
                types::quotable(sub)
            )
        };
        Ok(reply.into())
    }

    /// Refuse a load while one is in progress, as another `DEBUG RELOAD`
    /// or `DEBUG LOADAOF` would have them both load into one dataset;
    /// Redis would nest them.
    fn refuse_while_loading(&self) -> Result<()> {
        if self.config.loading.active() {
            bail!(RedisError::Loading);
        }
        Ok(())
    }

    /// `DEBUG RELOAD [MERGE | NOFLUSH | NOSAVE ...]`: save the dataset to
    /// the RDB file, empty it, and load the file back, as Redis does.
    ///
    /// The load is a load as at startup (see [`loading`]): clients are
    /// served between its steps, refused with `-LOADING` but for the
    /// commands flagged `loading`, and an `appendonly` set meanwhile takes
    /// effect once it succeeds. A `CLIENT KILL` of this client meanwhile
    /// closes it once the load ends, as Redis' `protectClient` defers it.
    /// Unlike Redis, a load inside a transaction serves no client, so none
    /// runs inside the transaction.
    ///
    /// [`loading`]: crate::network::loading
    async fn debug_reload(&self, options: &[Bytes]) -> Result<Value> {
        let (mut merge, mut flush, mut save) = (false, true, true);
        for option in options {
            if option.eq_ignore_ascii_case(b"merge") {
                merge = true;
            } else if option.eq_ignore_ascii_case(b"noflush") {
                flush = false;
            } else if option.eq_ignore_ascii_case(b"nosave") {
                save = false;
            } else {
                bail!("ERR DEBUG RELOAD only supports the MERGE, NOFLUSH and NOSAVE options.");
            }
        }
        // TODO(#12): this runs while a background save is in progress. Redis refuses it with `-ERR
        // Background save already in progress` when it is to save first (not with NOSAVE) and an
        // RDB child runs (debug.c:804); an AOF rewrite does not block it.
        self.refuse_while_loading()?;
        // As Redis: the dataset reloaded is not the one the backup's incr
        // file follows.
        self.config
            .backup
            .fail(&self.config, "debug reload executed");
        let dbs = &self.config.dbs;
        let path = self.config.dir.join(&self.config.dbfilename);
        if save {
            let saved = dbs
                .snapshot()
                .into_rdb(&AtomicBool::new(false))
                .and_then(|rdb| {
                    Ok(aof::write_durably(
                        &self.config.dir,
                        &self.config.dbfilename,
                        &rdb,
                    )?)
                });
            if let Err(e) = saved {
                eprintln!("Failed saving the DB to {}: {e:#}", path.display());
                bail!("ERR");
            }
        }
        // As in Redis, emptied even if the file cannot be loaded.
        if flush {
            dbs.flush(false);
        }
        let file = match File::open(&path) {
            Ok(file) => file,
            Err(e) => {
                eprintln!("Cannot read {}: {e}", path.display());
                bail!(RELOAD_FAILED);
            }
        };
        let total = file.metadata().map_or(0, |meta| meta.len());
        let loading = self
            .config
            .loading
            .start_for(self.client.id, total, !self.in_exec);
        let loaded = loading::read_rdb(&self.config, BufReader::new(file), 0, || {})
            .await
            .and_then(|(loaded, _)| dbs.reload(loaded, merge, self.config.role.is_leader()));
        drop(loading);
        // TODO(#12): a corrupt RDB file gets an error reply and the server keeps running. Redis
        // 8.12 exits 1, since `rdbLoad` from a file reports through `rdbReportError`, which runs
        // `redis_check_rdb_main` and exits.
        if let Err(e) = loaded {
            eprintln!("Error loading {}: {e:#}", path.display());
            bail!(RELOAD_FAILED);
        }
        // As Redis applies an `appendonly` set while it loaded.
        appendonly::apply_deferred(&self.config, self.in_exec);
        eprintln!("DB reloaded by DEBUG RELOAD");
        Ok(Value::String("OK".into()))
    }

    /// `DEBUG LOADAOF`: write the AOF's buffered commands, empty the
    /// dataset, and load the AOF files back from disk, as Redis does,
    /// serving clients meanwhile as [`debug_reload`](Self::debug_reload)
    /// does.
    async fn debug_loadaof(&self) -> Result<Value> {
        self.refuse_while_loading()?;
        let config = &self.config;
        // As Redis, before anything else, even when the load is refused,
        // but for the refusal of a load while one runs, which Redis lacks.
        config.backup.fail(config, "debug loadaof executed");
        // Unlike Redis, which renames a rewrite's files on its main thread,
        // a rewrite here names and removes files on another thread, so the
        // files read could vanish midway, after the dataset was emptied.
        if rewrite::in_progress(config) {
            eprintln!("DEBUG LOADAOF refused: an AOF rewrite is in progress");
            bail!(LOADAOF_FAILED);
        }
        // Also unlike Redis: the files lack writes that an `EXEC` running
        // this sends only once it ends, changes to lists not yet sent, such
        // as an element a cancelled `BLPOP` put back, and, on a replica,
        // the dataset of the last full resync, until the AOF restarts from
        // it.
        if self.log.exec.as_ref().is_some_and(|block| block.ops() > 0)
            || !config.dbs.list_effects_taken()
        {
            eprintln!("DEBUG LOADAOF refused: writes made are not in the AOF yet");
            bail!(LOADAOF_FAILED);
        }
        if config.role.aof_stale() {
            eprintln!("DEBUG LOADAOF refused: the AOF holds a dataset a full resync replaced");
            bail!(LOADAOF_FAILED);
        }
        if let Some(aof) = config.aof.writer() {
            // Unlike Redis, the dataset stays while the files on disk lack
            // writes it holds, buffered as the AOF is failing. A restart,
            // whose new files the manifest does not yet name, counts as a
            // rewrite above. Loading the files then would lose those writes.
            let _ = aof.flush();
            if !aof.is_written(aof.appended()) {
                eprintln!("DEBUG LOADAOF refused: the AOF files on disk lack buffered writes");
                bail!(LOADAOF_FAILED);
            }
        }
        config.dbs.flush(false);
        let loaded = match self.load_aof_files().await {
            Ok(replayed) => replayed,
            Err(e) => {
                eprintln!("Error loading the AOF: {e:#}");
                bail!(LOADAOF_FAILED);
            }
        };
        config.commandstats.loaded(&loaded);
        self.late_error.set(loaded.failed_last);
        // As Redis applies an `appendonly` set while it loaded.
        appendonly::apply_deferred(config, self.in_exec);
        eprintln!("Append Only File loaded by DEBUG LOADAOF");
        Ok(Value::String("OK".into()))
    }

    /// Load the AOF files into the dataset just emptied, its base, then
    /// its commands, under a load as at startup, and return what failed.
    async fn load_aof_files(&self) -> Result<Replayed> {
        let config = &self.config;
        let (base, commands) =
            AofWriter::read_files(&config.dir, &config.appenddirname, &config.appendfilename)?
                .ok_or_else(|| anyhow!("there is no AOF manifest"))?;
        let base_len = base.as_ref().map_or(0, |base| base.len() as u64);
        let _loading = config.loading.start_for(
            self.client.id,
            base_len + loading::aof_len(&commands),
            !self.in_exec,
        );
        if let Some(base) = base {
            let loaded = loading::read_rdb(config, &base[..], 0, || {}).await?;
            config.dbs.install_flushed(loaded)?;
        }
        let replayer = AofReplayer::new(Rc::clone(&config.dbs));
        loading::replay_aof(config, &replayer, &commands, base_len).await
    }
}

/// `DEBUG OBJECT key`, as Redis formats it. The address is made up, and
/// a quicklist is never compressed here, as by default in Redis.
fn debug_object(store: &Store, key: &[u8]) -> Result<Value> {
    let Some(object) = store.debug_object(key)? else {
        bail!("ERR no such key");
    };
    let mut reply = format!(
        "Value at:0x7f0000000000 refcount:1 encoding:{} serializedlength:{} lru:{} lru_seconds_idle:{}",
        object.encoding, object.serialized_len, object.lru, object.idle_seconds
    );
    if let Some(ql) = object.quicklist {
        // Exact for any list a client can build.
        #[allow(clippy::cast_precision_loss)]
        let average = ql.elements as f64 / ql.nodes as f64;
        // Redis' default `list-max-listpack-size`.
        let fill = -2;
        let _ = write!(
            reply,
            " ql_nodes:{} ql_avg_node:{average:.2} ql_listpack_max:{fill} ql_compressed:0 ql_uncompressed_size:{}",
            ql.nodes, ql.bytes
        );
    }
    Ok(Value::String(reply))
}

/// `DEBUG PROTOCOL type`, as Redis replies in `proto`.
fn debug_protocol(name: &[u8], proto: Proto) -> Result<Response> {
    let is = |n: &str| name.eq_ignore_ascii_case(n.as_bytes());
    let numbers = || (0..3).map(Value::Integer).collect();
    let resp3 = proto == Proto::Resp3;
    Ok(if is("string") {
        Value::Bulk("Hello World".into())
    } else if is("integer") {
        Value::Integer(12345)
    } else if is("double") {
        Value::Double("3.141".into())
    } else if is("bignum") {
        Value::BigNumber("1234567999999999999999999999999999999".into())
    } else if is("null") {
        Value::Null
    } else if is("array") {
        Value::Array(numbers())
    } else if is("set") {
        Value::Set(numbers())
    } else if is("map") {
        Value::Map(
            (0..3)
                .flat_map(|j| [Value::Integer(j), Value::Bool(j == 1)])
                .collect(),
        )
    } else if is("attrib") {
        let reply = Value::Bulk("Some real reply following the attribute".into());
        if !resp3 {
            return Ok(reply.into());
        }
        // An attribute, which only RESP3 has, then the reply.
        return Ok(Response::Unframed(vec![
            Response::Static(b"|1\r\n$14\r\nkey-popularity\r\n*2\r\n$7\r\nkey:123\r\n:90\r\n"),
            reply.into(),
        ]));
    } else if is("push") {
        if !resp3 {
            bail!("ERR RESP2 is not supported by this command")
        }
        // As Redis, which sends a push made while a command runs after
        // its reply.
        return Ok(Response::Many(vec![
            Value::Bulk("Some real reply following the push reply".into()),
            Value::Push(vec![
                Value::Bulk("server-cpu-usage".into()),
                Value::Integer(42),
            ]),
        ]));
    } else if is("true") {
        Value::Bool(true)
    } else if is("false") {
        Value::Bool(false)
    } else if is("verbatim") {
        Value::Verbatim(b"This is a verbatim\nstring".to_vec())
    } else {
        bail!("ERR Wrong protocol type name. Please use one of the following: {PROTOCOL_TYPES}")
    }
    .into())
}

/// A count of at least 0, as Redis' `getPositiveLongFromObjectOrReply`.
fn positive(arg: &[u8]) -> Result<u64> {
    std::str::from_utf8(arg)
        .ok()
        .and_then(data::string2ll)
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| anyhow!("ERR value is out of range, must be positive"))
}

/// The number at the start of `arg`, or 0 if none, as C's `strtod` reads
/// it.
fn strtod_prefix(arg: &[u8]) -> f64 {
    let start = arg
        .iter()
        // C's `isspace`, which also counts the vertical tab.
        .position(|b| !matches!(b, b' ' | b'\t' | b'\n' | b'\x0b' | b'\x0c' | b'\r'))
        .unwrap_or(arg.len());
    let text = &arg[start..];
    let sign = usize::from(matches!(text.first(), Some(b'+' | b'-')));
    let rest = &text[sign..];
    let starts_with =
        |word: &[u8]| rest.len() >= word.len() && rest[..word.len()].eq_ignore_ascii_case(word);
    // The longest number at the start, found in one pass.
    let end = if starts_with(b"infinity") {
        sign + 8
    } else if starts_with(b"inf") || starts_with(b"nan") {
        sign + 3
    } else {
        let digits = |from: usize| {
            text[from..]
                .iter()
                .take_while(|b| b.is_ascii_digit())
                .count()
        };
        let whole = digits(sign);
        let mut end = sign + whole;
        let mut mantissa = whole;
        if text.get(end) == Some(&b'.') {
            let fraction = digits(end + 1);
            mantissa += fraction;
            if mantissa > 0 {
                end += 1 + fraction;
            }
        }
        if mantissa == 0 {
            return 0.0;
        }
        if matches!(text.get(end), Some(b'e' | b'E')) {
            let exp_sign = usize::from(matches!(text.get(end + 1), Some(b'+' | b'-')));
            let exponent = digits(end + 1 + exp_sign);
            if exponent > 0 {
                end += 1 + exp_sign + exponent;
            }
        }
        end
    };
    std::str::from_utf8(&text[..end])
        .ok()
        .and_then(|number| number.parse().ok())
        .unwrap_or(0.0)
}

/// An amount of memory such as `100`, `1kb` or `2m`, as Redis'
/// `memtoull` reads it: `k`, `m` and `g` are powers of 1000, `kb`, `mb`
/// and `gb` of 1024.
fn memtoull(arg: &[u8]) -> Option<u64> {
    let text = std::str::from_utf8(arg).ok()?;
    let digits = text.bytes().take_while(u8::is_ascii_digit).count();
    let (number, unit) = text.split_at(digits);
    let unit: u64 = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" => 1000,
        "kb" => 1024,
        "m" => 1000 * 1000,
        "mb" => 1024 * 1024,
        "g" => 1000 * 1000 * 1000,
        "gb" => 1024 * 1024 * 1024,
        _ => return None,
    };
    number.parse::<u64>().ok()?.checked_mul(unit)
}

#[cfg(test)]
mod tests {

    #[test]
    fn sleep_reads_the_number_its_argument_starts_with() {
        assert!((super::strtod_prefix(b"0.5") - 0.5).abs() < f64::EPSILON);
        assert!((super::strtod_prefix(b"1.5s") - 1.5).abs() < f64::EPSILON);
        assert!((super::strtod_prefix(b" 2") - 2.0).abs() < f64::EPSILON);
        assert!(super::strtod_prefix(b"x").abs() < f64::EPSILON);
        assert!(super::strtod_prefix(b"").abs() < f64::EPSILON);
        assert!(super::strtod_prefix(b"-1") < 0.0);
        assert!((super::strtod_prefix(b"\x0b\x0c5") - 5.0).abs() < f64::EPSILON);
        assert!((super::strtod_prefix(b"1e3x") - 1000.0).abs() < f64::EPSILON);
        assert!((super::strtod_prefix(b"2e") - 2.0).abs() < f64::EPSILON);
        assert!((super::strtod_prefix(b"3e+") - 3.0).abs() < f64::EPSILON);
        assert!((super::strtod_prefix(b".5") - 0.5).abs() < f64::EPSILON);
        assert!((super::strtod_prefix(b"5.") - 5.0).abs() < f64::EPSILON);
        assert!(super::strtod_prefix(b".").abs() < f64::EPSILON);
        assert!(super::strtod_prefix(b"-.e1").abs() < f64::EPSILON);
        assert!(super::strtod_prefix(b"InFinityx").is_infinite());
        assert!(super::strtod_prefix(b"-inf").is_infinite());
        assert!(super::strtod_prefix(b"nan").is_nan());
    }

    #[test]
    fn sleep_reads_a_long_argument_in_one_pass() {
        let n = 1_000_000;
        let arg = format!("0.{}{}", "0".repeat(n), "x".repeat(n));
        let start = std::time::Instant::now();
        assert!(super::strtod_prefix(arg.as_bytes()).abs() < f64::EPSILON);
        assert!(start.elapsed() < std::time::Duration::from_secs(1));
    }

    #[test]
    fn memory_amounts_read_as_redis_memtoull() {
        assert_eq!(super::memtoull(b"0"), Some(0));
        assert_eq!(super::memtoull(b"100"), Some(100));
        assert_eq!(super::memtoull(b"1k"), Some(1000));
        assert_eq!(super::memtoull(b"1KB"), Some(1024));
        assert_eq!(super::memtoull(b"4gb"), Some(4 << 30));
        assert_eq!(super::memtoull(b"-1"), None);
        assert_eq!(super::memtoull(b"1tb"), None);
        assert_eq!(super::memtoull(b"x"), None);
    }
}
