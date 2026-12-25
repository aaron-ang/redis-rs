//! Saving the dataset to the RDB file, with `SAVE` and `BGSAVE`, and the
//! state `INFO` reports of it; the RDB file a replica receives from its
//! leader; and `SHUTDOWN`, which may save on its way.

use std::{
    cell::{Cell, RefCell},
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, Context, Result};
use tokio::{sync::Notify, time::Instant};

use crate::alloc;
use crate::config::Config;
use crate::data::Databases;

use super::connection::Connection;
use super::info::Info;
use super::server;

/// How long a `BGSAVE SCHEDULE` waits after a failed `BGSAVE` before it
/// tries again, as Redis' `CONFIG_BGSAVE_RETRY_DELAY`.
const BGSAVE_RETRY_DELAY: i64 = 5;

/// How often a `SHUTDOWN` waiting for replicas looks at them again, even
/// if none acknowledges, as Redis' `serverCron` does on each run.
const SHUTDOWN_CHECK: Duration = Duration::from_millis(100);

/// Held while a finished save replaces the RDB file, so a `BGSAVE`
/// killed before it renames cannot replace a later save's file.
static RENAME: Mutex<()> = Mutex::new(());

/// Numbers the temporary files saves write, so no two share one.
static TEMP_FILES: AtomicU64 = AtomicU64::new(0);

fn unix_secs() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// The directory `path` is in: `.` for a bare file name.
fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

/// A temporary file for a save to write, as Redis' `temp-<pid>.rdb`: in
/// the directory of `rdb`, the file it replaces, so the rename stays on
/// one filesystem.
fn temp_path(rdb: &Path) -> PathBuf {
    loop {
        let n = TEMP_FILES.fetch_add(1, Ordering::Relaxed);
        let name = format!("temp-{}-{n}.rdb", std::process::id());
        // Never the file it replaces, which a `dbfilename` may name.
        if rdb.file_name() != Some(name.as_ref()) {
            return parent(rdb).join(name);
        }
    }
}

/// What Redis' forked child does for `BGSAVE`, and `SAVE` itself: write
/// `rdb` to `temp`, fsync it, and rename it over `path`, so the file is
/// always either the old save or the new. Unless `cancelled` is set
/// before the rename.
fn write_rdb(path: &Path, temp: &Path, rdb: &[u8], cancelled: &AtomicBool) -> Result<()> {
    let written = (|| -> Result<()> {
        // Created under the lock, so a kill either finds the file to
        // remove or stops it being created.
        let creating = RENAME
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cancelled.load(Ordering::Relaxed) {
            bail!("Save cancelled");
        }
        // Created afresh, so a file or link left at the name is replaced,
        // not written through.
        let _ = fs::remove_file(temp);
        let mut file = File::options()
            .write(true)
            .create_new(true)
            .open(temp)
            .with_context(|| format!("Opening {} to save the RDB", temp.display()))?;
        drop(creating);
        file.write_all(rdb).context("Writing the RDB")?;
        file.sync_all().context("Fsyncing the RDB")?;
        let renaming = RENAME
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cancelled.load(Ordering::Relaxed) {
            bail!("Save cancelled");
        }
        fs::rename(temp, path).context("Renaming the saved RDB")?;
        drop(renaming);
        // So the rename itself survives a crash, as Redis' `fsyncFileDir`.
        File::open(parent(path))
            .and_then(|dir| dir.sync_all())
            .context("Fsyncing the RDB directory")
    })();
    if written.is_err() {
        let _ = fs::remove_file(temp);
    }
    written
}

/// How many times a replica tries to create the file for its leader's
/// snapshot, a second apart, as Redis' `syncWithMaster` does.
const RECEIVE_TRIES: usize = 5;

/// The snapshot of a full sync, as a replica writes it to a temporary file
/// in its directory, which is removed unless it is installed.
pub(super) struct ReceivedRdb {
    temp: PathBuf,
    installed: bool,
}

/// Write the `len` bytes of the snapshot `leader` sends next to a new
/// temporary file in `dir`, `temp-<unix time>.<pid>.rdb` as Redis names it,
/// fsyncing it every 8 MB and at the end, as Redis' `readSyncBulkPayload`
/// does with `repl-diskless-load` disabled, telling `progress` as
/// [`Connection::read_rdb`] does. The file is removed if this fails.
pub(super) async fn receive_rdb(
    dir: &Path,
    leader: &mut Connection,
    len: usize,
    progress: impl FnMut(u64, u64),
) -> Result<ReceivedRdb> {
    let mut tries = 0;
    let (temp, mut file) = loop {
        let temp = dir.join(format!("temp-{}.{}.rdb", unix_secs(), std::process::id()));
        match File::options().write(true).create_new(true).open(&temp) {
            Ok(file) => break (temp, file),
            Err(e) => {
                tries += 1;
                if tries == RECEIVE_TRIES {
                    return Err(e).context(
                        "Opening the temp file needed for MASTER <-> REPLICA synchronization",
                    );
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    };
    let received = ReceivedRdb {
        temp,
        installed: false,
    };
    // Redis ignores a failure here, but the kernel reports a writeback
    // error once, so the final fsync would not see it again.
    let mut writer = FsyncEvery::new(&mut file, |file: &&mut File, offset, len| {
        fsync_range(file, offset, len)
    });
    leader.copy_rdb(len, &mut writer, progress).await?;
    file.sync_all()
        .context("Failed trying to sync the temp DB to disk")?;
    Ok(received)
}

/// How many bytes of its leader's snapshot a replica writes between
/// fsyncs of the temporary file, as Redis' `REPL_MAX_WRITTEN_BEFORE_FSYNC`.
const WRITTEN_BEFORE_FSYNC: u64 = 8 * 1024 * 1024;

/// A writer that, once [`WRITTEN_BEFORE_FSYNC`] bytes or more have been
/// written since the last call of `sync`, calls it with the offset and
/// length of those bytes, as Redis' `readSyncBulkPayload` does after each
/// read of the snapshot it receives. The final fsync then has little left
/// to write, rather than the whole snapshot at once.
struct FsyncEvery<W, S> {
    inner: W,
    sync: S,
    written: u64,
    synced: u64,
}

impl<W, S: FnMut(&W, u64, u64) -> std::io::Result<()>> FsyncEvery<W, S> {
    fn new(inner: W, sync: S) -> Self {
        Self {
            inner,
            sync,
            written: 0,
            synced: 0,
        }
    }
}

impl<W: Write, S: FnMut(&W, u64, u64) -> std::io::Result<()>> Write for FsyncEvery<W, S> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.written += n as u64;
        if self.written >= self.synced + WRITTEN_BEFORE_FSYNC {
            (self.sync)(&self.inner, self.synced, self.written - self.synced)?;
            self.synced = self.written;
        }
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// Wait for the writeback already under way of the `len` bytes of `file`
/// at `offset`, then start writing their dirty pages, as Redis'
/// `rdb_fsync_range`: `sync_file_range` on Linux, an fsync of the data
/// elsewhere.
fn fsync_range(file: &File, offset: u64, len: u64) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let offset = i64::try_from(offset).unwrap_or(i64::MAX);
        let len = i64::try_from(len).unwrap_or(i64::MAX);
        // SAFETY: the descriptor is open for as long as `file` is
        // borrowed, and `sync_file_range` touches no memory of ours.
        let status = unsafe {
            libc::sync_file_range(
                file.as_raw_fd(),
                offset,
                len,
                libc::SYNC_FILE_RANGE_WAIT_BEFORE | libc::SYNC_FILE_RANGE_WRITE,
            )
        };
        if status == -1 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (offset, len);
        file.sync_data()
    }
}

impl ReceivedRdb {
    /// Rename the snapshot over `path`, the RDB file, and fsync its
    /// directory, so it replaces the file whole.
    pub(super) fn install(mut self, path: &Path) -> Result<()> {
        let renaming = RENAME
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        fs::rename(&self.temp, path).with_context(|| {
            format!(
                "Failed trying to rename the temp DB into {}",
                path.display()
            )
        })?;
        drop(renaming);
        self.installed = true;
        File::open(parent(path))
            .and_then(|dir| dir.sync_all())
            .with_context(|| format!("Failed trying to sync DB directory {}", path.display()))
    }
}

impl Drop for ReceivedRdb {
    fn drop(&mut self) {
        if !self.installed {
            bg_unlink(&self.temp);
        }
    }
}

/// Remove the file at `path`, leaving the freeing of its blocks to a
/// thread of its own, as Redis' `bg_unlink`: the name goes at once, but a
/// file of gigabytes can take long to free.
pub(super) fn bg_unlink(path: &Path) {
    let file = File::open(path);
    let _ = fs::remove_file(path);
    if let Ok(file) = file {
        std::thread::spawn(move || drop(file));
    }
}

/// A `BGSAVE` under way.
struct BgSave {
    /// Which `BGSAVE` this is, so a killed one's result is ignored.
    id: u64,
    /// When it started, in Unix seconds, which Redis counts its time in.
    started: i64,
    /// The file it writes before renaming it.
    temp: PathBuf,
    /// Set to stop it, as Redis kills its child.
    cancelled: Arc<AtomicBool>,
    /// The changes since the last save when it took its snapshot: those it
    /// saves.
    dirty_at_start: u64,
}

/// What Redis keeps of its RDB saves: when the last one succeeded, how
/// the last `BGSAVE` went, and the one under way.
pub struct Persistence {
    /// When the dataset was last saved, or the server started: `LASTSAVE`.
    lastsave: Cell<i64>,
    /// Whether the last `BGSAVE`, or successful `SAVE`, worked:
    /// `rdb_last_bgsave_status`.
    last_bgsave_ok: Cell<bool>,
    /// How many seconds the last `BGSAVE` took, or -1 before any.
    last_bgsave_secs: Cell<i64>,
    running: RefCell<Option<BgSave>>,
    next_id: Cell<u64>,
    /// A `BGSAVE` waits to start once nothing else is written in the
    /// background, as Redis' `rdb_bgsave_scheduled`.
    scheduled: Cell<bool>,
    /// When the last `BGSAVE` started, for the retry delay.
    last_try: Cell<i64>,
    /// Held to make each `BGSAVE` wait, off the command thread, before it
    /// encodes: for tests.
    hold: RefCell<Option<Arc<Mutex<()>>>>,
}

impl Default for Persistence {
    fn default() -> Self {
        Self {
            lastsave: Cell::new(unix_secs()),
            last_bgsave_ok: Cell::new(true),
            last_bgsave_secs: Cell::new(-1),
            running: RefCell::default(),
            next_id: Cell::default(),
            scheduled: Cell::default(),
            last_try: Cell::default(),
            hold: RefCell::default(),
        }
    }
}

impl Persistence {
    /// Make each `BGSAVE` wait until `hold` is free before it encodes its
    /// snapshot, so tests can hold one up.
    pub fn hold_saves(&self, hold: Arc<Mutex<()>>) {
        *self.hold.borrow_mut() = Some(hold);
    }

    #[must_use]
    pub fn lastsave(&self) -> i64 {
        self.lastsave.get()
    }

    #[must_use]
    pub fn bgsave_in_progress(&self) -> bool {
        self.running.borrow().is_some()
    }

    /// Save the dataset on the command thread, as Redis' `rdbSave`: on
    /// success, the changes since the last save start again from 0.
    ///
    /// # Errors
    /// Returns an error if the file cannot be written.
    pub fn save(&self, config: &Config) -> Result<()> {
        let rdb = config.dbs.snapshot().into_rdb(&AtomicBool::new(false))?;
        let path = config.dir.join(&config.dbfilename);
        let temp = temp_path(&path);
        write_rdb(&path, &temp, &rdb, &AtomicBool::new(false))?;
        config.dbs.saved(config.dbs.dirty());
        self.lastsave.set(unix_secs());
        self.last_bgsave_ok.set(true);
        Ok(())
    }

    /// Start a `BGSAVE` of the dataset as it is now. It is encoded and
    /// written off the command thread, as Redis' forked child does. Count
    /// it in `rdb_saves`.
    pub fn start_bgsave(self: &Rc<Self>, config: &Config) {
        let snapshot = config.dbs.snapshot();
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let cancelled = Arc::new(AtomicBool::new(false));
        let path = config.dir.join(&config.dbfilename);
        let temp = temp_path(&path);
        *self.running.borrow_mut() = Some(BgSave {
            id,
            started: unix_secs(),
            temp: temp.clone(),
            cancelled: Arc::clone(&cancelled),
            dirty_at_start: config.dbs.dirty(),
        });
        self.scheduled.set(false);
        self.last_try.set(unix_secs());
        config.replication.count_rdb_save();
        let hold = self.hold.borrow().clone();
        let this = Rc::clone(self);
        let dbs = Rc::clone(&config.dbs);
        tokio::task::spawn_local(async move {
            // Left out of `maxmemory`, as Redis' child is.
            let written = tokio::task::spawn_blocking(move || {
                alloc::uncounted(|| {
                    if let Some(hold) = hold {
                        drop(hold.lock());
                    }
                    let rdb = snapshot.into_rdb(&cancelled)?;
                    write_rdb(&path, &temp, &rdb, &cancelled)
                })
            })
            .await
            .map_err(anyhow::Error::from)
            .and_then(|written| written);
            this.finish_bgsave(id, &dbs, &written);
        });
    }

    /// Record how `BGSAVE` `id` went, as Redis' `backgroundSaveDoneHandler`,
    /// unless it was killed.
    fn finish_bgsave(&self, id: u64, dbs: &Databases, written: &Result<()>) {
        let mut running = self.running.borrow_mut();
        let Some(bgsave) = running.take_if(|bgsave| bgsave.id == id) else {
            return;
        };
        self.last_bgsave_secs.set(unix_secs() - bgsave.started);
        match written {
            Ok(()) => {
                dbs.saved(bgsave.dirty_at_start);
                self.lastsave.set(unix_secs());
                self.last_bgsave_ok.set(true);
            }
            Err(e) => {
                eprintln!("Background saving error: {e:?}");
                self.last_bgsave_ok.set(false);
            }
        }
    }

    /// Stop the `BGSAVE` under way, if any, as Redis' `killRDBChild`: it
    /// leaves no file, and changes no status but its time.
    pub fn kill_bgsave(&self) {
        if let Some(bgsave) = self.running.borrow_mut().take() {
            // Under the lock, so a save is either renamed already, as a
            // Redis child killed after its rename, or never is, and its
            // temporary file either exists to be removed or never will.
            let renaming = RENAME
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            bgsave.cancelled.store(true, Ordering::Relaxed);
            // As Redis' `rdbRemoveTempFile`, so none is left if the server
            // exits before the save stops.
            let _ = fs::remove_file(&bgsave.temp);
            drop(renaming);
            self.last_bgsave_secs.set(unix_secs() - bgsave.started);
        }
    }

    /// After a `FLUSHALL`, as Redis' `flushAllDataAndResetRDB`: stop the
    /// `BGSAVE` under way, which no longer holds the dataset, and save the
    /// empty dataset if any `save` rule is set. A save that fails is only
    /// logged, as Redis ignores it.
    pub fn flushed_all(&self, config: &Config) {
        self.kill_bgsave();
        if config.live.saves() {
            if let Err(e) = self.save(config) {
                eprintln!("Error saving the DB after FLUSHALL: {e:?}");
            }
        }
    }

    /// Whether writes are refused because the last `BGSAVE` failed, as
    /// Redis refuses them with `stop-writes-on-bgsave-error` while a
    /// `save` rule is set.
    #[must_use]
    pub fn refuses_writes(&self, config: &Config) -> bool {
        !self.last_bgsave_ok.get()
            && config.live.stop_writes_on_bgsave_error()
            && config.live.saves()
    }

    /// Start a `BGSAVE` if a `save` rule asks for one, as Redis'
    /// `serverCron` does while nothing is written in the background: once
    /// the rule's changes are unsaved, its seconds have passed since the
    /// last save, and the last `BGSAVE` worked or was tried long enough
    /// ago.
    pub fn start_automatic(self: &Rc<Self>, config: &Config) {
        // Nor once a `SHUTDOWN` has finished, as Redis has exited then.
        // Nor while a snapshot for replicas or an AOF rewrite is under
        // way, as Redis waits for any child.
        if config.shutdown.exiting()
            || self.bgsave_in_progress()
            || config.replication.saving()
            || super::rewrite::in_progress(config)
        {
            return;
        }
        let now = unix_secs();
        let dirty = i128::from(config.dbs.dirty());
        let retry = self.last_bgsave_ok.get() || now - self.last_try.get() > BGSAVE_RETRY_DELAY;
        let due = config.live.save_rules().into_iter().find(|rule| {
            dirty >= i128::from(rule.changes) && now - self.lastsave.get() > rule.seconds && retry
        });
        let Some(rule) = due else {
            return;
        };
        println!(
            "{} changes in {} seconds. Saving...",
            rule.changes, rule.seconds
        );
        self.start_bgsave(config);
    }

    /// Have a `BGSAVE` start once it can (see
    /// [`start_scheduled`](Self::start_scheduled)).
    pub fn schedule(&self) {
        self.scheduled.set(true);
    }

    /// Start a scheduled `BGSAVE` if nothing else is written in the
    /// background, and the last one worked or was tried long enough ago,
    /// as Redis' `serverCron` does.
    pub fn start_scheduled(self: &Rc<Self>, config: &Config) {
        // Nor once a `SHUTDOWN` has finished, as Redis has exited then.
        if config.shutdown.exiting() {
            return;
        }
        // Nor while an AOF rewrite runs, as Redis waits for its AOF child.
        let rewriting = super::rewrite::in_progress(config);
        let retry =
            self.last_bgsave_ok.get() || unix_secs() - self.last_try.get() > BGSAVE_RETRY_DELAY;
        if self.scheduled.get() && !self.bgsave_in_progress() && !rewriting && retry {
            self.start_bgsave(config);
        }
    }

    /// The persistence fields of `INFO`, from `rdb_changes_since_last_save`
    /// to `rdb_current_bgsave_time_sec`, in Redis' order.
    pub(super) fn info(&self, dbs: &Databases, info: &mut Info) {
        let current = self
            .running
            .borrow()
            .as_ref()
            .map_or(-1, |bgsave| unix_secs() - bgsave.started);
        let status = if self.last_bgsave_ok.get() {
            "ok"
        } else {
            "err"
        };
        info.field("rdb_changes_since_last_save", dbs.dirty());
        info.field(
            "rdb_bgsave_in_progress",
            u8::from(self.bgsave_in_progress()),
        );
        info.field("rdb_last_save_time", self.lastsave.get());
        info.field("rdb_last_bgsave_status", status);
        info.field("rdb_last_bgsave_time_sec", self.last_bgsave_secs.get());
        info.field("rdb_current_bgsave_time_sec", current);
    }
}

/// The options of a `SHUTDOWN`.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
#[allow(clippy::struct_excessive_bools)]
pub struct ShutdownFlags {
    pub nosave: bool,
    pub save: bool,
    pub now: bool,
    pub force: bool,
}

/// The names `shutdown-on-sigterm` and `shutdown-on-sigint` take, each
/// with its bit, in the order of Redis' `shutdown_on_sig_enum`.
const SHUTDOWN_FLAG_NAMES: [(&str, u8); 5] = [
    ("default", 0),
    ("save", 1),
    ("nosave", 2),
    ("now", 4),
    ("force", 8),
];

/// Why Redis refuses a word that names no shutdown flag.
const NOT_A_SHUTDOWN_FLAG: &str =
    "argument(s) must be one of the following: default, save, nosave, now, force";

impl ShutdownFlags {
    /// As Redis' `SHUTDOWN_SAVE` and the others make a value.
    #[must_use]
    pub fn bits(self) -> u8 {
        u8::from(self.save)
            | u8::from(self.nosave) << 1
            | u8::from(self.now) << 2
            | u8::from(self.force) << 3
    }

    /// The flags of a value [`bits`](Self::bits) made.
    #[must_use]
    pub fn from_bits(bits: u8) -> Self {
        Self {
            save: bits & 1 != 0,
            nosave: bits & 2 != 0,
            now: bits & 4 != 0,
            force: bits & 8 != 0,
        }
    }

    /// The flags `words` name, in any case and order, as Redis'
    /// `configEnumGetValue` reads a multi-argument enum, where `default`
    /// names none; or Redis' reason they are refused: no words, one that
    /// names no flag, or both `save` and `nosave`, which Redis'
    /// `isValidShutdownOnSigFlags` refuses.
    ///
    /// # Errors
    ///
    /// The reason, as Redis words it.
    pub fn parse(words: &[&[u8]]) -> Result<Self, &'static str> {
        if words.is_empty() {
            return Err(NOT_A_SHUTDOWN_FLAG);
        }
        let mut bits = 0;
        for word in words {
            let (_, bit) = SHUTDOWN_FLAG_NAMES
                .iter()
                .find(|(name, _)| word.eq_ignore_ascii_case(name.as_bytes()))
                .ok_or(NOT_A_SHUTDOWN_FLAG)?;
            bits |= bit;
        }
        let flags = Self::from_bits(bits);
        if flags.save && flags.nosave {
            return Err("shutdown options SAVE and NOSAVE can't be used simultaneously");
        }
        Ok(flags)
    }

    /// The flags as Redis' `configEnumGetName` names them: `default` for
    /// none, else each set one, in the order of its table.
    #[must_use]
    pub fn names(self) -> String {
        let bits = self.bits();
        if bits == 0 {
            return "default".to_owned();
        }
        SHUTDOWN_FLAG_NAMES
            .iter()
            .filter(|&&(_, bit)| bit != 0 && bits & bit == bit)
            .map(|&(name, _)| name)
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// As Redis' `shutdown-timeout` default.
const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// A `SHUTDOWN` in progress, as Redis' `shutdown_mstime` marks one that
/// waits for replicas, and the server's exit.
pub struct Shutdown {
    /// How long a `SHUTDOWN` waits for lagging replicas: Redis'
    /// `shutdown-timeout`. Zero does not wait.
    timeout: Cell<Duration>,
    /// Whether a `SHUTDOWN` waits for its replicas.
    waiting: Cell<bool>,
    /// Counts the waits ended, so the task of one ended stops.
    ended: Cell<u64>,
    /// Woken when a `SHUTDOWN` fails, or is aborted, so the clients that
    /// sent it get the error.
    failed: Notify,
    /// Woken by `SHUTDOWN ABORT`, for the task that waits for replicas.
    aborted: Notify,
    /// Whether the server is to exit.
    exiting: Cell<bool>,
    exit: Notify,
    /// Why the server is to exit at once, as Redis' `serverPanic` ends
    /// it, if it is.
    panicked: Cell<Option<&'static str>>,
}

impl Default for Shutdown {
    fn default() -> Self {
        Shutdown {
            timeout: Cell::new(DEFAULT_SHUTDOWN_TIMEOUT),
            waiting: Cell::default(),
            ended: Cell::default(),
            failed: Notify::default(),
            aborted: Notify::default(),
            exiting: Cell::default(),
            exit: Notify::default(),
            panicked: Cell::new(None),
        }
    }
}

impl Shutdown {
    /// How long a `SHUTDOWN` waits for lagging replicas.
    #[must_use]
    pub fn timeout(&self) -> Duration {
        self.timeout.get()
    }

    /// Set how long a `SHUTDOWN` waits for lagging replicas, as
    /// `shutdown-timeout`. One already waiting keeps its deadline, as in
    /// Redis.
    pub fn set_timeout(&self, timeout: Duration) {
        self.timeout.set(timeout);
    }

    /// Shut down with `flags`, as Redis' `prepareForShutdown`. Complete
    /// once the shutdown fails; once it succeeds, never, as the server
    /// exits (see [`exited`](Self::exited)). A `SHUTDOWN` sent while one
    /// waits for replicas joins it, whatever its flags.
    pub async fn shut_down(self: &Rc<Self>, config: &Config, mut flags: ShutdownFlags) {
        // As Redis' `prepareForShutdown`: never a save of a dataset half
        // loaded.
        if config.loading.active() {
            flags.save = false;
            flags.nosave = true;
        }
        let failed = self.failed.notified();
        tokio::pin!(failed);
        failed.as_mut().enable();
        if !self.waiting.get() {
            let hub = &config.replication;
            if !flags.now && !self.timeout().is_zero() && !hub.replicas_caught_up() {
                self.wait_for_replicas(config, flags);
            } else if let Err(e) = finish(config, flags) {
                eprintln!("Errors trying to shut down the server: {e:?}");
                return;
            } else {
                self.exit(config);
            }
        }
        failed.await;
    }

    /// Pause writes and wait, in a task of its own, for every replica to
    /// acknowledge what was written, or for the shutdown timeout to pass.
    /// Then finish.
    fn wait_for_replicas(self: &Rc<Self>, config: &Config, flags: ShutdownFlags) {
        self.waiting.set(true);
        let hub = Rc::clone(&config.replication);
        // As in Redis, not while a `CLIENT PAUSE` holds writes, which the
        // `GETACK` would be, and not on a replica, whose stream must stay its
        // leader's byte for byte. Its replicas acknowledge on their own.
        if config.role.is_leader() && !config.clients.holds(true) {
            hub.request_acks();
        }
        config.clients.pause_for_shutdown(&config.dbs);
        // A timeout past what an `Instant` holds never passes.
        let deadline = Instant::now().checked_add(self.timeout());
        let (this, config) = (Rc::clone(self), config.clone());
        let wait = self.ended.get();
        tokio::task::spawn_local(async move {
            loop {
                if this.ended.get() != wait {
                    return;
                }
                // Elements put back meanwhile by clients that hung up go to
                // the replicas before their acknowledgements count.
                server::propagate_pending(&config);
                if hub.replicas_caught_up() || deadline.is_some_and(|d| Instant::now() >= d) {
                    break;
                }
                tokio::select! {
                    () = hub.ack_received() => {}
                    () = tokio::time::sleep(SHUTDOWN_CHECK) => {}
                    () = this.aborted.notified() => {}
                }
            }
            match finish(&config, flags) {
                Ok(()) => this.exit(&config),
                Err(e) => {
                    eprintln!("Errors trying to shut down the server: {e:?}");
                    this.cancel(&config);
                }
            }
        });
    }

    /// End a shutdown that waits for replicas, as `SHUTDOWN ABORT` does.
    /// Return whether there was one.
    pub fn abort(&self, config: &Config) -> bool {
        if !self.waiting.get() {
            return false;
        }
        self.aborted.notify_waiters();
        self.cancel(config);
        true
    }

    /// As Redis' `cancelShutdown`: the clients that sent it get an error,
    /// and writes go on.
    fn cancel(&self, config: &Config) {
        self.waiting.set(false);
        self.ended.set(self.ended.get() + 1);
        config.clients.end_shutdown_pause();
        self.failed.notify_waiters();
    }

    /// Whether a `SHUTDOWN` has succeeded, so nothing else may run.
    #[must_use]
    pub fn exiting(&self) -> bool {
        self.exiting.get()
    }

    /// Exit, with the follower and a `FAILOVER`'s wait stopped, so nothing
    /// is received from a leader, or handed over to a replica, after the
    /// shutdown saved.
    fn exit(&self, config: &Config) {
        config.role.failover.stop_watching();
        config.role.stop_following();
        self.exiting.set(true);
        self.exit.notify_waiters();
    }

    /// Exit at once, as Redis' `serverPanic` ends the server, for
    /// `reason`: nothing is saved, and `serve` returns it as its error, so
    /// the process exits with a failure.
    pub fn panic(&self, config: &Config, reason: &'static str) {
        eprintln!("Guru Meditation: {reason}");
        self.fail_fast(config, reason);
    }

    /// Exit at once, as [`panic`](Self::panic) does, but without its
    /// report, as Redis exits where it has logged why already.
    pub fn fail_fast(&self, config: &Config, reason: &'static str) {
        self.panicked.set(Some(reason));
        self.exit(config);
    }

    /// Why the server exits at once, if it does: see [`panic`](Self::panic).
    #[must_use]
    pub fn panicked(&self) -> Option<&'static str> {
        self.panicked.get()
    }

    /// Complete once a `SHUTDOWN` has succeeded and the server is to exit.
    pub async fn exited(&self) {
        let exit = self.exit.notified();
        tokio::pin!(exit);
        exit.as_mut().enable();
        if !self.exiting.get() {
            exit.await;
        }
    }
}

/// Shut down on `SIGTERM` or `SIGINT` as a `SHUTDOWN` with the flags
/// `shutdown-on-sigterm` or `shutdown-on-sigint` give does, as Redis'
/// `sigShutdownHandler` has its cron do. With none, the default, it saves
/// if a `save` rule is set and waits for lagging replicas. A shutdown that
/// fails leaves the server running. A second `SIGINT` while one from a
/// signal is under way exits at once, with status 1, as Redis does.
///
/// # Errors
/// Returns an error if the handlers cannot be installed.
pub fn shut_down_on_signals(config: &Config) -> std::io::Result<()> {
    use tokio::signal::unix::{self, SignalKind};
    let mut terminate = unix::signal(SignalKind::terminate())?;
    let mut interrupt = unix::signal(SignalKind::interrupt())?;
    let config = config.clone();
    // Whether a shutdown a signal asked for is under way: Redis'
    // `shutdown_asap`.
    let asked = Rc::new(Cell::new(false));
    tokio::task::spawn_local(async move {
        loop {
            let name = tokio::select! {
                _ = terminate.recv() => "SIGTERM",
                _ = interrupt.recv() => "SIGINT",
            };
            // Once a shutdown has succeeded, Redis has exited.
            if config.shutdown.exiting() {
                continue;
            }
            if asked.get() && name == "SIGINT" {
                eprintln!("You insist... exiting now.");
                // As Redis' `rdbRemoveTempFile`.
                config.persistence.kill_bgsave();
                std::process::exit(1);
            }
            eprintln!("Received {name} scheduling shutdown...");
            asked.set(true);
            // As Redis' `serverCron` reads them when it starts the shutdown.
            let flags = if name == "SIGINT" {
                config.live.shutdown_on_sigint()
            } else {
                config.live.shutdown_on_sigterm()
            };
            let (asked, config) = (Rc::clone(&asked), config.clone());
            tokio::task::spawn_local(async move {
                let shutdown = Rc::clone(&config.shutdown);
                // Complete only once the shutdown fails, or is aborted.
                shutdown.shut_down(&config, flags).await;
                asked.set(false);
            });
        }
    });
    Ok(())
}

/// What Redis' `finishShutdown` does before it exits: stop a `BGSAVE`,
/// write and fsync the AOF, and save if told to.
fn finish(config: &Config, flags: ShutdownFlags) -> Result<()> {
    // Elements put back by clients that hung up, which other clients
    // already saw, go to the AOF before its final flush.
    server::propagate_pending(config);
    config.persistence.kill_bgsave();
    if let Some(aof) = config.aof.writer() {
        // The AOF does not hold the dataset until its restart after a full
        // resync succeeds, as Redis' initial AOF rewrite.
        if aof.restarting() || config.role.aof_stale() {
            if !flags.force {
                bail!("Writing initial AOF, can't exit");
            }
            eprintln!("Writing initial AOF. Exit anyway.");
        }
        // The AOF holds the dataset without it, as Redis kills its AOF
        // child here. A restart, past the refusal only when forced, is
        // stopped too, so it names no files once the server is done.
        if aof.cancel_rewrite() || aof.cancel_restart() {
            eprintln!("There is a child rewriting the AOF. Killing it!");
        }
        if let Err(e) = aof.flush_and_sync() {
            eprintln!("Failed to fsync the AOF file: {e}");
        }
    } else if config.aof_rewrites.cancel() {
        eprintln!("There is a child rewriting the AOF. Killing it!");
    }
    // As Redis: with any `save` rule set, unless told not to save.
    if flags.save || (config.live.saves() && !flags.nosave) {
        if let Err(e) = config.persistence.save(config) {
            if !flags.force {
                return Err(e.context("Error trying to save the DB, can't exit"));
            }
            eprintln!("Error trying to save the DB. Exit anyway: {e:?}");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::{FsyncEvery, WRITTEN_BEFORE_FSYNC};

    /// The snapshot a replica receives is fsynced every 8 MB written, from
    /// where the last fsync ended to what has been written, as Redis'
    /// `readSyncBulkPayload` does, whatever the reads it comes in.
    #[test]
    fn a_received_snapshot_is_fsynced_every_8_mb() {
        let mut synced = Vec::new();
        let mut file = Vec::new();
        let mut writer = FsyncEvery::new(&mut file, |_: &&mut Vec<u8>, offset, len| {
            synced.push((offset, len));
            Ok(())
        });
        let read = 3 * 1024 * 1024;
        for _ in 0..7 {
            writer.write_all(&vec![0; read]).unwrap();
        }
        assert_eq!(file.len(), 7 * read);
        let read = read as u64;
        // After the third read, at 9 MB, and the sixth, at 18 MB.
        assert_eq!(synced, [(0, 3 * read), (3 * read, 3 * read)]);
        assert!(3 * read >= WRITTEN_BEFORE_FSYNC && 2 * read < WRITTEN_BEFORE_FSYNC);
    }

    /// `sync_file_range` accepts a range of a real file and its flags.
    #[test]
    fn fsync_range_accepts_a_real_file() {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&[1; 4096]).unwrap();
        super::fsync_range(&file, 0, 4096).unwrap();
    }
}
