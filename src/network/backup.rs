//! `BACKUP`, as Redis 8.12 makes a consistent copy of the dataset from
//! the multi-part AOF: one base, a fresh snapshot an AOF rewrite writes,
//! one incr file, of the writes made while the backup is open, and a
//! manifest naming only those two, in the directory `backupdirname`
//! names. The base and incr file are hard links, so later rewrites, which
//! remove the live files, leave the backup's copies.
//!
//! A backup goes from idle to pending, until a rewrite can start, then
//! snapshotting, until it ends, then incrementing, until `BACKUP SEAL`
//! pins the incr file and writes the manifest, then sealed. A failure or
//! `BACKUP ABORT` makes it failed; `BACKUP CLEANUP` makes a backup that is
//! not in progress idle again.
//!
//! A backup taken with the AOF off turns it on for its own use, as Redis
//! does, and off again once it is sealed or fails. If the AOF directory
//! held nothing before, the files it wrote there are removed then too.

use std::{
    cell::{Cell, RefCell},
    fs, io,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{anyhow, bail, Result};
use bytes::Bytes;

use crate::config::Config;
use crate::network::resp::Value;
use crate::types::RedisError;

use super::aof::strerror;
use super::settings::help_reply;
use super::{appendonly, rewrite};

/// Where a backup is, as Redis' `BACKUP_STATE_*`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum State {
    /// No backup in progress, nor one sealed or failed kept.
    #[default]
    Idle,
    /// Waiting until a rewrite can start.
    Pending,
    /// Waiting for the rewrite that writes the base.
    Snapshotting,
    /// The base is pinned, and writes go to the live incr file.
    Incrementing,
    /// The base, incr file and manifest are in the backup directory.
    Sealed,
    /// The last backup failed or was aborted.
    Failed,
}

impl State {
    fn name(self) -> &'static str {
        match self {
            State::Idle => "idle",
            State::Pending => "pending",
            State::Snapshotting => "snapshotting",
            State::Incrementing => "incrementing",
            State::Sealed => "sealed",
            State::Failed => "failed",
        }
    }
}

/// The backup in progress, or the last one, as Redis keeps it in its
/// `backup_*` fields.
#[derive(Default)]
pub struct Backup {
    state: Cell<State>,
    /// Why the last backup failed, or was aborted.
    error: RefCell<Option<String>>,
    /// The names of the files pinned so far in the backup directory.
    base: RefCell<Option<String>>,
    incr: RefCell<Option<String>>,
    manifest: RefCell<Option<String>>,
    /// The Unix time the backup's rewrite began, or 0.
    start_time: Cell<u64>,
    /// The Unix time the backup was sealed, or 0.
    end_time: Cell<u64>,
    /// Seconds a sealed backup is kept, or 0 for ever: `backup-sealed-ttl`.
    sealed_ttl: Cell<u64>,
    /// Whether the AOF this backup turned on wrote the only files in the
    /// AOF directory, which go with it, as Redis'
    /// `backup_can_remove_aof_dir`.
    owns_aof_dir: Cell<bool>,
}

/// The lines of `BACKUP HELP`, before those `help_reply` adds.
const HELP: &[&str] = &[
    "START",
    "    Start a new backup into the configured 'backupdirname'.",
    "SEAL",
    "    Freeze the current backup (BASE + INCR + manifest).",
    "ABORT",
    "    Cancel a backup that has not been sealed yet.",
    "CLEANUP",
    "    Remove a sealed backup's files and return to idle.",
    "STATUS",
    "    Report the current backup state.",
    "LIST",
    "    List the immutable files pinned so far.",
    "HELP",
    "    Return this help.",
];

/// The Unix time now, in seconds, as Redis' `server.unixtime`.
fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |now| now.as_secs())
}

/// The backup directory, `backupdirname` in `dir`.
fn backup_dir(config: &Config) -> PathBuf {
    config.dir.join(&config.backupdirname)
}

/// The AOF directory, `appenddirname` in `dir`.
fn aof_dir(config: &Config) -> PathBuf {
    config.dir.join(&config.appenddirname)
}

/// Remove every file in `dir`, leaving directories, as Redis'
/// `removeFilesInDir`.
fn remove_files_in(dir: &Path) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if fs::symlink_metadata(&path).is_ok_and(|meta| !meta.is_dir()) {
            if let Err(e) = fs::remove_file(&path) {
                eprintln!("BACKUP: can't remove {}: {e}", path.display());
            }
        }
    }
}

/// Whether `dir` holds nothing, or does not exist, as Redis' `dirIsEmpty`.
fn dir_is_empty(dir: &Path) -> bool {
    match fs::read_dir(dir) {
        Ok(mut entries) => entries.next().is_none(),
        Err(e) => e.kind() == io::ErrorKind::NotFound,
    }
}

/// Create `dir` unless it is a directory already, as Redis'
/// `dirCreateIfMissing`.
fn create_dir_if_missing(dir: &Path) -> io::Result<()> {
    match fs::create_dir(dir) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            if dir.is_dir() {
                Ok(())
            } else {
                Err(io::Error::from_raw_os_error(libc::ENOTDIR))
            }
        }
        result => result,
    }
}

/// Hard-link `name` from the AOF directory `aof_dir` into the backup
/// directory, as Redis' `backupLinkFile`.
fn link_file(config: &Config, aof_dir: &Path, name: &str) -> bool {
    let (from, to) = (aof_dir.join(name), backup_dir(config).join(name));
    if let Err(e) = fs::hard_link(&from, &to) {
        eprintln!(
            "BACKUP: can't hard-link {} into {}: {}",
            from.display(),
            to.display(),
            strerror(&e)
        );
        return false;
    }
    true
}

impl Backup {
    /// Seconds a sealed backup is kept, or 0 for ever.
    #[must_use]
    pub fn sealed_ttl(&self) -> u64 {
        self.sealed_ttl.get()
    }

    /// Keep a sealed backup for `secs` seconds, or for ever if 0.
    pub fn set_sealed_ttl(&self, secs: u64) {
        self.sealed_ttl.set(secs);
    }

    /// Whether a backup is in progress: pending, snapshotting or
    /// incrementing, as Redis' `backupIsInProgress`.
    #[must_use]
    pub fn in_progress(&self) -> bool {
        matches!(
            self.state.get(),
            State::Pending | State::Snapshotting | State::Incrementing
        )
    }

    /// Whether no other AOF rewrite may start, as one would replace the
    /// base the backup waits for or the incr file it pins.
    pub(super) fn holds_rewrites(&self) -> bool {
        matches!(self.state.get(), State::Snapshotting | State::Incrementing)
    }

    /// Forget the names of the files pinned, leaving the files.
    fn clear_files(&self) {
        self.base.take();
        self.incr.take();
        self.manifest.take();
    }

    /// Forget the backup, going back to idle, as Redis'
    /// `backupResetState`.
    fn reset(&self) {
        self.error.take();
        self.clear_files();
        self.owns_aof_dir.set(false);
        self.state.set(State::Idle);
        self.start_time.set(0);
        self.end_time.set(0);
    }

    /// Fail the backup in progress, if any, for the reason `error`:
    /// remove the files pinned so far, keeping the reason and start time
    /// for `BACKUP STATUS`, as Redis' `backupSetFailed`.
    pub(crate) fn fail(&self, config: &Config, error: &str) {
        if !self.in_progress() {
            return;
        }
        // Failed before the AOF stops, so its stop, which fails a backup
        // in progress, finds none.
        self.state.set(State::Failed);
        self.error.replace(Some(error.to_owned()));
        self.stop_own_aof(config);
        remove_files_in(&backup_dir(config));
        self.clear_files();
        self.end_time.set(0);
        eprintln!("BACKUP: failed: {error}");
    }

    /// Turn off the AOF this backup turned on, unless `appendonly` has
    /// asked for it since, which keeps it, as Redis'
    /// `backupStopTempAofIfNeeded`, then remove the files it wrote if
    /// they were the only ones in the AOF directory. A rewrite a
    /// `BGREWRITEAOF` scheduled while the backup was open stays scheduled.
    fn stop_own_aof(&self, config: &Config) {
        if !config.aof.enabled() && config.aof.is_on() {
            let rewrites = &config.aof_rewrites;
            let scheduled = rewrites.scheduled();
            appendonly::stop(config);
            if scheduled {
                rewrites.schedule();
                rewrites.retry_afresh();
            }
        }
        if self.owns_aof_dir.replace(false) && !config.aof.is_on() {
            remove_files_in(&aof_dir(config));
        }
    }

    /// Note how the rewrite a snapshotting backup waits for ended, as
    /// Redis' `backgroundRewriteDoneHandler` does: once it succeeded, pin
    /// the base it wrote; once it failed, for the reason `failed`, fail.
    pub(super) fn snapshot_done(&self, config: &Config, failed: Option<&str>) {
        if self.state.get() != State::Snapshotting {
            return;
        }
        if let Some(reason) = failed {
            self.fail(config, &format!("snapshot rewrite failed: {reason}"));
            return;
        }
        let pinned = config.aof.writer().and_then(|aof| {
            let (dir, base, _) = aof.live_files()?;
            let base = base?;
            link_file(config, dir, &base).then_some(base)
        });
        let Some(base) = pinned else {
            self.fail(config, "failed to pin snapshot file");
            return;
        };
        println!("BACKUP: snapshot pinned ({base}), now accumulating writes");
        self.base.replace(Some(base));
        self.state.set(State::Incrementing);
    }

    /// Start the rewrite a pending backup waits for, unless another
    /// rewrite or a save holds it back, as Redis'
    /// `backupStartPendingSnapshot`. A rewrite already running with the
    /// AOF on writes the base. Returns whether the backup could go on.
    fn start_pending(&self, config: &Config) -> bool {
        if self.state.get() != State::Pending {
            return true;
        }
        if rewrite::running(config) {
            // With the AOF off, the rewrite running has no incr file that
            // follows its base, so it cannot be the backup's. Nor can one
            // cancelled, as a replica's after a full resync, which it waits
            // for before its AOF restarts, or that of an AOF turned off or
            // on since: Redis kills such a rewrite at once, so it never
            // sees one.
            let own = config
                .aof
                .writer()
                .is_some_and(|aof| aof.rewriting() || aof.restarting());
            if own && !config.role.aof_stale() {
                self.start_time.set(unix_now());
                self.state.set(State::Snapshotting);
            }
            return true;
        }
        // Another child, as Redis has it, holds the fork: the cron tries
        // again once it ends.
        if rewrite::in_progress(config) || rewrite::must_wait(config) {
            return true;
        }
        if config.aof.is_on() {
            if let Err(e) = rewrite::start(config) {
                eprintln!("BACKUP: cannot start the AOF rewrite: {e:#}");
                self.fail(config, "failed to start AOF rewrite for backup");
                return false;
            }
        } else {
            // The files it writes may go with it only if nothing else is
            // in the directory, nor a rewrite of it waits.
            self.owns_aof_dir
                .set(dir_is_empty(&aof_dir(config)) && !config.aof_rewrites.scheduled());
            if let Err(e) = appendonly::start(config, false) {
                eprintln!("BACKUP: cannot turn on the AOF: {e:#}");
                self.fail(config, "failed to temporarily enable AOF for backup");
                return false;
            }
        }
        // As Redis' check that a rewrite child was forked.
        if !rewrite::running(config) {
            self.fail(config, "failed to start AOF rewrite child for backup");
            return false;
        }
        self.start_time.set(unix_now());
        self.state.set(State::Snapshotting);
        true
    }

    /// As Redis' `backupCron`: start the rewrite a pending backup waits
    /// for, and clean up a sealed backup kept for `backup-sealed-ttl`.
    pub(super) fn cron(&self, config: &Config) {
        self.start_pending(config);
        let (ttl, end) = (self.sealed_ttl.get(), self.end_time.get());
        let now = unix_now();
        if self.state.get() == State::Sealed && ttl > 0 && end > 0 && now >= end && now - end >= ttl
        {
            println!(
                "BACKUP: auto cleaning sealed backup after {} seconds",
                now - end
            );
            remove_files_in(&backup_dir(config));
            self.reset();
        }
    }

    // BACKUP START
    fn start(&self, config: &Config, in_exec: bool) -> Result<Value> {
        if self.in_progress() {
            bail!("ERR A backup is already in progress, ABORT it first");
        }
        if self.state.get() == State::Sealed {
            bail!("ERR A sealed backup exists, CLEANUP it first");
        }
        let dir = backup_dir(config);
        if let Err(e) = create_dir_if_missing(&dir) {
            bail!(
                "ERR Can't create backup directory {}: {}",
                config.backupdirname,
                strerror(&e)
            );
        }
        if !dir_is_empty(&dir) {
            bail!(
                "ERR Backup directory {} is not empty, CLEANUP it first",
                config.backupdirname
            );
        }
        self.reset();
        self.state.set(State::Pending);
        // Not inside `EXEC`, as Redis, so the base never holds part of a
        // transaction: the cron starts the rewrite once it ends.
        if !in_exec && !self.start_pending(config) {
            bail!("ERR Can't start the AOF rewrite for the backup");
        }
        Ok(Value::String("OK".into()))
    }

    // BACKUP SEAL
    fn seal(&self, config: &Config) -> Result<Value> {
        if self.state.get() != State::Incrementing {
            bail!("ERR No backup ready to seal (must be in the incrementing state)");
        }
        let Some(aof) = config.aof.writer() else {
            self.fail(config, "failed to pin INCR AOF");
            bail!("ERR Can't pin the INCR AOF for the backup");
        };
        // Every write so far is in the incr file before it is pinned.
        if let Err(e) = aof.flush_and_sync() {
            let message = match e {
                RedisError::AofWrite(message) => message,
                e => e.to_string(),
            };
            // As Redis' `strerror`, without Rust's ` (os error N)`.
            let message = match message.rfind(" (os error ") {
                Some(end) => message[..end].to_owned(),
                None => message,
            };
            self.fail(config, &format!("failed to fsync incr file: {message}"));
            bail!("ERR Can't fsync the INCR file for the backup");
        }
        // The rewrite that wrote the base left one incr file, and none
        // starts while the backup is open, so it is the one to pin.
        let incr = aof
            .live_files()
            .and_then(|(dir, base, incrs)| match &incrs[..] {
                [incr] if base == *self.base.borrow() => {
                    link_file(config, dir, incr).then(|| incr.clone())
                }
                _ => None,
            });
        let Some(incr) = incr else {
            self.fail(config, "failed to pin INCR AOF");
            bail!("ERR Can't pin the INCR AOF for the backup");
        };
        self.incr.replace(Some(incr));
        match aof.write_backup_manifest(&backup_dir(config)) {
            Ok(name) => {
                self.manifest.replace(Some(name));
            }
            Err(e) => {
                eprintln!("BACKUP: can't write the manifest: {e:#}");
                self.fail(config, "failed to write backup manifest");
                bail!("ERR Can't write the backup manifest");
            }
        }
        if config.aof.enabled() {
            // Writes move on to a new incr file, so the pinned one no
            // longer grows.
            if let Err(e) = aof.rotate_incr() {
                eprintln!("BACKUP: can't rotate the AOF: {e:#}");
                self.fail(config, "failed to rotate live AOF after seal");
                bail!("ERR Can't rotate the live AOF after sealing the backup");
            }
            self.state.set(State::Sealed);
        } else {
            // Sealed first, so turning off the AOF it turned on does not
            // fail it. The pinned files are hard links, so they stay.
            self.state.set(State::Sealed);
            drop(aof);
            self.stop_own_aof(config);
        }
        self.end_time.set(unix_now());
        println!("BACKUP: sealed backup in {}", backup_dir(config).display());
        Ok(Value::String("OK".into()))
    }

    // BACKUP ABORT
    fn abort(&self, config: &Config) -> Result<Value> {
        if !self.in_progress() {
            bail!("ERR No backup in progress");
        }
        self.fail(config, "aborted by user");
        Ok(Value::String("OK".into()))
    }

    // BACKUP CLEANUP
    fn cleanup(&self, config: &Config) -> Result<Value> {
        if self.in_progress() {
            bail!("ERR Backup is in progress");
        }
        remove_files_in(&backup_dir(config));
        self.reset();
        Ok(Value::String("OK".into()))
    }

    // BACKUP STATUS
    fn status(&self) -> Value {
        let time = |secs: u64| Value::Integer(i64::try_from(secs).unwrap_or(i64::MAX));
        Value::Map(vec![
            Value::Bulk("state".into()),
            Value::Bulk(self.state.get().name().into()),
            Value::Bulk("error".into()),
            Value::Bulk(self.error.borrow().clone().unwrap_or_default()),
            Value::Bulk("start_time".into()),
            time(self.start_time.get()),
            Value::Bulk("end_time".into()),
            time(self.end_time.get()),
        ])
    }

    // BACKUP LIST
    fn list(&self, config: &Config) -> Value {
        let dir = backup_dir(config);
        let files = [&self.base, &self.incr, &self.manifest];
        Value::Array(
            files
                .iter()
                .filter_map(|name| {
                    let name = name.borrow();
                    let path = std::path::absolute(dir.join(name.as_ref()?)).ok()?;
                    Some(Value::Bulk(path.to_string_lossy().into_owned()))
                })
                .collect(),
        )
    }
}

/// `BACKUP`, as Redis' `backupCommand`. Its arity, checked before, makes
/// `args` one subcommand Redis knows.
///
/// # Errors
/// Returns the error to reply with.
pub(super) fn backup_command(config: &Config, args: &[Bytes], in_exec: bool) -> Result<Value> {
    let backup = &config.backup;
    let subcommand = args
        .first()
        .ok_or_else(|| anyhow!("ERR wrong number of arguments for 'backup' command"))?
        .to_ascii_lowercase();
    match &subcommand[..] {
        b"help" => Ok(help_reply("BACKUP", HELP)),
        b"start" => backup.start(config, in_exec),
        b"seal" => backup.seal(config),
        b"abort" => backup.abort(config),
        b"cleanup" => backup.cleanup(config),
        b"status" => Ok(backup.status()),
        b"list" => Ok(backup.list(config)),
        _ => bail!(
            "ERR unknown subcommand or wrong number of arguments for '{}'. Try BACKUP HELP.",
            String::from_utf8_lossy(&args[0])
        ),
    }
}
