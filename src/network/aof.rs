use std::{
    cell::{Cell, RefCell},
    collections::HashSet,
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Component, Path, PathBuf},
    rc::Rc,
    str::FromStr,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, Weak,
    },
    thread,
    time::Duration,
};

use anyhow::{bail, Result};
use bytes::{Bytes, BytesMut};
use tokio::sync::{futures::Notified, Notify};

use crate::alloc;
use crate::data::{Databases, ExpiryMode, Snapshot};
use crate::types::{Command, RedisError};

use super::block::{self, Block};
use super::request::{self, Request};
use super::server::{self, StoreCommands};

/// When the AOF is fsynced, as Redis' `appendfsync`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppendFsync {
    /// After every write.
    Always,
    /// Once a second, on a background thread.
    EverySec,
    /// Never; the kernel flushes when it chooses.
    No,
}

impl AppendFsync {
    /// The policies, in the order Redis lists them in its error.
    pub const ALL: [AppendFsync; 3] = [Self::EverySec, Self::Always, Self::No];

    /// The policy's name, as `CONFIG GET` shows it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::EverySec => "everysec",
            Self::No => "no",
        }
    }

    /// The policy as a number, to keep in an atomic.
    pub(crate) fn code(self) -> u8 {
        self as u8
    }

    /// The policy [`code`](Self::code) gave `code`.
    pub(crate) fn from_code(code: u8) -> Self {
        Self::ALL
            .into_iter()
            .find(|policy| policy.code() == code)
            .unwrap_or(Self::EverySec)
    }
}

impl FromStr for AppendFsync {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "always" => Ok(Self::Always),
            "everysec" => Ok(Self::EverySec),
            "no" => Ok(Self::No),
            _ => bail!("appendfsync must be always, everysec or no, not {s:?}"),
        }
    }
}

/// Where an [`AofWriter`] puts its bytes: the incr file, or a stand-in
/// that fails on demand in tests.
pub trait AofSink: Write {
    /// Flush written bytes to the disk, as [`File::sync_data`].
    ///
    /// # Errors
    /// Returns an error if the bytes could not be made durable.
    fn sync_data(&mut self) -> io::Result<()>;
}

impl AofSink for File {
    fn sync_data(&mut self) -> io::Result<()> {
        File::sync_data(self)
    }
}

/// The sink of a writer that has no incr file yet (see
/// [`AofWriter::awaiting_base`]): it takes every byte and keeps none,
/// as Redis feeds nothing to an AOF that waits for its first rewrite to
/// start.
struct NoFile;

impl Write for NoFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl AofSink for NoFile {
    fn sync_data(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The largest buffer kept for the next batch once written, as Redis
/// reuses `aof_buf` only while it is this small.
const REUSE_MAX: usize = 4000;

pub struct AofWriter {
    file: RefCell<Box<dyn AofSink>>,
    /// Bytes not yet written, oldest first: those appended since the last
    /// flush, behind any a failed write left. As Redis keeps `aof_buf`,
    /// failed bytes are retried, and later commands queue behind them, so
    /// the file never loses one or gets them out of order.
    pending: RefCell<Vec<u8>>,
    /// How many frames were appended so far.
    appended: Cell<u64>,
    /// The database the file is in after the bytes appended so far, or
    /// `None` before the next write must select one, as Redis'
    /// `aof_selected_db`.
    selected: Cell<Option<usize>>,
    /// How many of them are written, and fsynced with `always`.
    done: Cell<u64>,
    /// Why the last write failed, while it keeps failing. Writes are
    /// refused with `MISCONF` meanwhile, as Redis does.
    error: RefCell<Option<String>>,
    /// Wakes [`until_written`](Self::until_written) callers whenever every
    /// frame appended so far is written.
    written: Notify,
    /// When the file is fsynced, which `CONFIG SET appendfsync` changes.
    fsync: Cell<AppendFsync>,
    /// What the file's `everysec` thread shares with the writer. The
    /// thread exits once the writer drops this, so replacing it stops the
    /// thread of the file written before.
    sync: RefCell<Arc<FileSync>>,
    /// Where the replication stream is, for the offsets the AOF reaches
    /// (see [`fsynced_offset`](Self::fsynced_offset)).
    offset: RefCell<Option<OffsetSource>>,
    /// Wakes [`next_fsync`](Self::next_fsync) callers after each fsync,
    /// from whichever thread made it.
    fsynced: Arc<Notify>,
    /// Whether a restart has begun and not yet succeeded: until it does,
    /// the manifest names the old files, so what the new incr file holds
    /// is not safe, however it is fsynced.
    unsafe_base: Cell<bool>,
    /// Whether the dataset is no longer the one the AOF holds, as once a
    /// replica loads a full resync's snapshot (see
    /// [`dataset_replaced`](Self::dataset_replaced)), until a restart from
    /// the new dataset succeeds. Unlike `unsafe_base`, a rewrite that ends
    /// meanwhile does not clear it, as it wrote the old dataset. It mirrors
    /// the role's `aof_stale`: the follower sets both at the load, and the
    /// same successful restart clears both, so a change to one needs the
    /// other.
    replaced: Cell<bool>,
    /// Whether the dataset was replaced while the restart in progress
    /// ran, so the dataset it writes is not the one now, and its success
    /// leaves `replaced` set.
    restart_outdated: Cell<bool>,
    /// Whether the files hold no base of the dataset yet, as an AOF turned
    /// on while the server runs, until its first restart succeeds: as
    /// Redis' `AOF_WAIT_REWRITE`, the files the manifest names are of an
    /// earlier dataset, if any.
    awaits_base: Cell<bool>,
    /// Whether the last restart or rewrite renamed its manifest into place
    /// but could not fsync the directory: once
    /// [`finish_rename`](Self::finish_rename) does, its files are safe. A
    /// later restart clears it, as its own files are then the ones that
    /// count.
    rename_unsynced: Cell<bool>,
    /// The directory and manifest this writer keeps, if it writes files.
    files: Option<AofFiles>,
    /// Files of the previous manifest, kept until the directory is fsynced
    /// after the rename that replaced it. See [`finish_rename`](Self::finish_rename).
    stale: RefCell<Vec<PathBuf>>,
    /// Whether a restart has begun and not finished.
    restarting: Cell<bool>,
    /// Whether a rewrite has begun and not finished.
    rewriting: Cell<bool>,
    /// Woken when a rewrite finishes.
    rewritten: Notify,
    /// Set to cancel the rewrite in progress (see
    /// [`cancel_rewrite`](Self::cancel_rewrite)).
    rewrite_cancelled: Arc<AtomicBool>,
    /// Set to cancel the restart in progress (see
    /// [`cancel_restart`](Self::cancel_restart)).
    restart_cancelled: Arc<AtomicBool>,
    /// Held by a test to hold up every restart until it lets go.
    restart_hold: Option<Arc<Mutex<()>>>,
    /// Makes the sink each restart writes its new incr file through, so
    /// tests can make it fail.
    restart_sink: Option<RestartSink>,
    /// The bytes of the files the manifest names, as Redis'
    /// `aof_current_size`.
    size: Cell<u64>,
    /// What `size` was after the last rewrite, or at startup, as Redis'
    /// `aof_rewrite_base_size`, which automatic rewrites grow from.
    base_size: Cell<u64>,
    /// The bytes written to the incr file written now.
    incr_size: Cell<u64>,
}

/// See [`AofWriter::with_restart_sink`].
type RestartSink = Box<dyn Fn(File) -> Box<dyn AofSink>>;

/// See [`AofWriter::track_offset`].
type OffsetSource = Box<dyn Fn() -> usize>;

/// What the writer of one incr file shares with its `everysec` thread.
/// Offsets are of the replication stream, as Redis' `fsynced_reploff`.
#[derive(Default)]
struct FileSync {
    /// Set by each write and cleared by the thread before it fsyncs.
    dirty: AtomicBool,
    /// The offset the bytes written to the file so far reach. Stored
    /// before `dirty` is set, so the fsync that clears it covers them.
    written: AtomicUsize,
    /// The offset the last fsync that succeeded reached.
    fsynced: AtomicUsize,
}

impl FileSync {
    /// The state of a new file, which holds everything up to `offset`.
    fn at(offset: usize) -> Arc<Self> {
        Arc::new(FileSync {
            dirty: AtomicBool::new(false),
            written: AtomicUsize::new(offset),
            fsynced: AtomicUsize::new(offset),
        })
    }
}

/// What AOF files hold: the bytes of the RDB base, if there is one, and
/// the commands of the incr files (see [`AofWriter::read_files`]).
pub type AofContents = (Option<Vec<u8>>, Vec<Request>);

/// The files of a multi-part AOF, as Redis keeps them: an optional RDB
/// base, the incr files of commands that follow it, and the manifest that
/// names them.
struct AofFiles {
    dir: PathBuf,
    /// `appendfilename`, the prefix of every file name.
    name: String,
    manifest: RefCell<Manifest>,
}

/// A file a manifest names, with its sequence number.
#[derive(Clone, Debug, PartialEq, Eq)]
struct AofFile {
    name: String,
    seq: u64,
}

/// The files a manifest names.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Manifest {
    base: Option<AofFile>,
    /// Files Redis marked as replaced by a rewrite (`type h`), which it
    /// removes in time. Never loaded; kept named until the next rewrite or
    /// restart removes them.
    history: Vec<AofFile>,
    /// The incr files, in the order their commands are replayed. Writes
    /// go to the last. While a rewrite runs there are several, as in
    /// Redis: the ones the rewrite replaces, then the one written
    /// meanwhile. Only a manifest written with the AOF off has none.
    incrs: Vec<AofFile>,
    /// The highest sequence number of any file, so a new file never takes
    /// the name of one still in use.
    seq: u64,
}

impl Manifest {
    fn encode(&self) -> String {
        let line = |kind: char| {
            move |file: &AofFile| format!("file {} seq {} type {kind}\n", file.name, file.seq)
        };
        let base = self.base.iter().map(line('b'));
        let history = self.history.iter().map(line('h'));
        let incrs = self.incrs.iter().map(line('i'));
        base.chain(history).chain(incrs).collect()
    }

    /// The paths in `dir` of every file it names.
    fn paths(&self, dir: &Path) -> Vec<PathBuf> {
        self.base
            .iter()
            .chain(&self.history)
            .chain(&self.incrs)
            .map(|file| dir.join(&file.name))
            .collect()
    }

    /// The manifest naming only a new base of sequence number `seq`, for
    /// `appendfilename` `name`, followed by the incr file of the same
    /// number if `incr`.
    fn rewritten(name: &str, seq: u64, incr: bool) -> Self {
        Manifest {
            base: Some(AofFile {
                name: format!("{name}.{seq}.base.rdb"),
                seq,
            }),
            history: Vec::new(),
            incrs: incr.then(|| incr_file(name, seq)).into_iter().collect(),
            seq,
        }
    }
}

/// The incr file of sequence number `seq`, for `appendfilename` `name`.
fn incr_file(name: &str, seq: u64) -> AofFile {
    AofFile {
        name: format!("{name}.{seq}.incr.aof"),
        seq,
    }
}

impl AofWriter {
    /// Set up the AOF directory, active incr file, and manifest, and read
    /// the commands of every incr file the manifest names, in order. If no
    /// manifest exists, create the default one; if it names no incr file,
    /// as one written with the AOF off, add one.
    ///
    /// # Errors
    /// Returns an error if filesystem operations fail, the manifest is
    /// malformed, or a file it names is missing or truncated, other than
    /// the last incr file, whose torn tail is cut.
    pub fn setup(
        dir: &Path,
        appenddirname: &str,
        appendfilename: &str,
        fsync: AppendFsync,
    ) -> Result<(Self, Vec<Request>)> {
        let aof_dir = dir.join(appenddirname);
        let new_dir = !aof_dir.exists();
        fs::create_dir_all(&aof_dir)?;

        let manifest_name = format!("{appendfilename}.manifest");
        let manifest_path = aof_dir.join(&manifest_name);
        let mut new_manifest = !manifest_path.exists();
        let mut manifest = if new_manifest {
            Manifest {
                base: None,
                history: Vec::new(),
                incrs: vec![incr_file(appendfilename, 1)],
                seq: 1,
            }
        } else {
            read_manifest(&manifest_path)?
        };

        let mut size = manifest.base.as_ref().map_or(0, |base| {
            fs::metadata(aof_dir.join(&base.name)).map_or(0, |meta| meta.len())
        });
        let mut existing = Vec::new();
        let mut valid_len = 0;
        let named = manifest.incrs.len();
        let lens: Vec<u64> = manifest
            .incrs
            .iter()
            .map(|incr| fs::metadata(aof_dir.join(&incr.name)).map_or(0, |meta| meta.len()))
            .collect();
        for (i, incr) in manifest.incrs.iter().enumerate() {
            let path = aof_dir.join(&incr.name);
            // Each incr file is created before the manifest names it, so
            // one missing after another file means files were lost:
            // loading the rest would bring back what the lost commands
            // changed.
            if (manifest.base.is_some() || named > 1) && !path.exists() {
                bail!("the AOF file {} is missing", path.display());
            }
            let (commands, valid) = read_resp_commands(&path)?;
            // Writes moved on to the next file, so only the last written
            // can end in a command a crash tore: the files after it are
            // empty, as when a rewrite named its new incr file but could
            // not make the name durable, so writes stayed in this one.
            if i + 1 < named {
                settle_earlier_incr(&path, valid, lens[i], &lens[i + 1..])?;
            }
            existing.extend(commands);
            size += valid;
            valid_len = valid;
        }
        let incr_name = if let Some(incr) = manifest.incrs.last() {
            incr.name.clone()
        } else {
            manifest.seq += 1;
            let incr = incr_file(appendfilename, manifest.seq);
            let name = incr.name.clone();
            manifest.incrs.push(incr);
            new_manifest = true;
            name
        };

        let incr_path = aof_dir.join(incr_name);
        let new_incr = !incr_path.exists();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&incr_path)?;
        let len = file.metadata()?.len();
        if len > valid_len {
            // Cut the torn command, so new commands do not follow its bytes.
            eprintln!(
                "Truncating {} from {len} to {valid_len} bytes",
                incr_path.display()
            );
            file.set_len(valid_len)?;
        }
        // Written once the incr file it names exists, and its name is
        // durable, so a crash never leaves a base followed by a missing
        // incr file.
        if new_manifest {
            if new_incr {
                sync_dir(&aof_dir)?;
            }
            write_durably(&aof_dir, &manifest_name, manifest.encode().as_bytes())?;
        }

        // As Redis' `persistAofManifest` fsyncs the directory: a write
        // fsynced to the incr file is durable only once the files' names
        // are, which `WAITAOF` counts on.
        if new_dir {
            sync_dir(dir)?;
        }
        // Always, as a rewrite may have renamed the manifest just before a
        // crash kept it from making the rename durable: what is written
        // from now on must not follow a manifest a power loss could undo.
        sync_dir(&aof_dir)?;
        let fsynced = Arc::default();
        let sync = start_fsync_thread(&file, FileSync::at(0), &fsynced)?;
        let mut writer = Self::new(Box::new(file), fsync, sync);
        writer.fsynced = fsynced;
        // As Redis sets `aof_rewrite_base_size` once the AOF is loaded.
        writer.size.set(size);
        writer.base_size.set(size);
        writer.files = Some(AofFiles {
            dir: aof_dir,
            name: appendfilename.to_string(),
            manifest: RefCell::new(manifest),
        });
        Ok((writer, existing))
    }

    /// A writer for the AOF in `dir/appenddirname` of a server that turns
    /// it on while it runs, as Redis' `startAppendOnly`: it has no incr
    /// file, and drops what is appended, until a restart
    /// ([`begin_restart`](Self::begin_restart)) writes the dataset as its
    /// base and creates the incr file that follows it. Only once that
    /// succeeds does the manifest name them, and the files it named
    /// before, of an earlier dataset, are removed. Nothing is read or
    /// changed now but the directory, created if missing.
    ///
    /// # Errors
    /// Returns an error if the directory cannot be created, or a manifest
    /// it holds is malformed.
    pub fn awaiting_base(
        dir: &Path,
        appenddirname: &str,
        appendfilename: &str,
        fsync: AppendFsync,
    ) -> Result<Self> {
        let aof_dir = dir.join(appenddirname);
        if !aof_dir.exists() {
            fs::create_dir_all(&aof_dir)?;
            sync_dir(dir)?;
        }
        let manifest = manifest_on_disk(&aof_dir, appendfilename)?;
        let mut writer = Self::new(Box::new(NoFile), fsync, Arc::default());
        // Nothing it takes is on disk until the restart's files are named.
        writer.unsafe_base.set(true);
        writer.awaits_base.set(true);
        writer.files = Some(AofFiles {
            dir: aof_dir,
            name: appendfilename.to_string(),
            manifest: RefCell::new(manifest),
        });
        Ok(writer)
    }

    /// Whether the files hold no base of the dataset yet (see
    /// [`awaiting_base`](Self::awaiting_base)), so the next rewrite must be
    /// a restart.
    #[must_use]
    pub fn awaits_base(&self) -> bool {
        self.awaits_base.get()
    }

    /// What the AOF files under `dir/appenddirname` hold now, as `DEBUG
    /// LOADAOF` reads them back: the bytes of the RDB base, if the manifest
    /// names one, and the commands of its incr files, in order. `None` if
    /// there is no manifest. A torn last command is left out, as on
    /// startup.
    ///
    /// # Errors
    /// Returns an error if a file cannot be read, the manifest is
    /// malformed, the base is not an RDB file, or an incr file is missing
    /// where `setup` refuses one missing.
    pub fn read_files(
        dir: &Path,
        appenddirname: &str,
        appendfilename: &str,
    ) -> Result<Option<AofContents>> {
        let aof_dir = dir.join(appenddirname);
        let manifest_path = aof_dir.join(format!("{appendfilename}.manifest"));
        if !manifest_path.exists() {
            return Ok(None);
        }
        let manifest = read_manifest(&manifest_path)?;
        let base = match &manifest.base {
            Some(base) => {
                if Path::new(&base.name).extension() != Some("rdb".as_ref()) {
                    bail!(
                        "the AOF base {} is not an RDB file, which is the only kind supported",
                        base.name
                    );
                }
                Some(fs::read(aof_dir.join(&base.name))?)
            }
            None => None,
        };
        // As `setup` reads them: every incr file in order, none of which
        // may be missing after a base or another file, nor end in a torn
        // command before a later file that holds any. Nothing is cut here.
        let named = manifest.incrs.len();
        let lens: Vec<u64> = manifest
            .incrs
            .iter()
            .map(|incr| fs::metadata(aof_dir.join(&incr.name)).map_or(0, |meta| meta.len()))
            .collect();
        let mut commands = Vec::new();
        for (i, incr) in manifest.incrs.iter().enumerate() {
            let path = aof_dir.join(&incr.name);
            if (base.is_some() || named > 1) && !path.exists() {
                bail!("the AOF file {} is missing", path.display());
            }
            let (read, valid) = read_resp_commands(&path)?;
            check_earlier_incr(&path, valid, lens[i], &lens[i + 1..])?;
            commands.extend(read);
        }
        Ok(Some((base, commands)))
    }

    /// The RDB file the incr file follows, if the manifest names one: the
    /// dataset to load before replaying the commands.
    ///
    /// # Errors
    /// Returns an error for a base that is not an RDB file, such as the
    /// RESP base Redis writes with `aof-use-rdb-preamble no`.
    pub fn base_path(&self) -> Result<Option<PathBuf>> {
        let Some(files) = &self.files else {
            return Ok(None);
        };
        let Some(base) = files
            .manifest
            .borrow()
            .base
            .as_ref()
            .map(|b| b.name.clone())
        else {
            return Ok(None);
        };
        if Path::new(&base).extension() != Some("rdb".as_ref()) {
            bail!("the AOF base {base} is not an RDB file, which is the only kind supported");
        }
        Ok(Some(files.dir.join(base)))
    }

    /// Start the AOF again from `snapshot`, the dataset a replica just
    /// loaded, as a Redis replica rewrites its AOF after a full resync:
    /// the snapshot becomes the base, a new incr file follows it, and the
    /// old files are removed.
    ///
    /// The new incr file is created now, and every command appended from
    /// here on goes to it, as Redis sends them to a temporary incr file
    /// while its rewrite runs. Commands appended before and not yet
    /// written are dropped, since they changed the dataset the snapshot
    /// replaces. The returned part encodes the snapshot, writes the base
    /// and names both files in the manifest. It blocks on the disk, so it
    /// runs off the command thread; then
    /// [`finish_restart`](Self::finish_restart) drops the old files. So the
    /// new AOF is the snapshot followed by exactly the commands appended
    /// after it, and until the manifest names it, a crash leaves the old
    /// AOF. That loses nothing a replica needs: it keeps its replication
    /// ID only in memory, so after a restart it resyncs in full anyway.
    /// A replica promoted meanwhile takes writes that such a crash loses,
    /// as Redis does with the temporary incr file it appends to while its
    /// AOF waits for the rewrite after a sync (`AOF_WAIT_REWRITE`).
    ///
    /// # Errors
    /// Returns an error if the new incr file cannot be created; the
    /// writer then keeps the old one. Also fails for a writer made by
    /// [`with_sink`](Self::with_sink), which has no files.
    pub(crate) fn begin_restart(&self, snapshot: Snapshot) -> Result<AofRestart> {
        let Some(files) = &self.files else {
            bail!("this AOF writes no files, so it cannot start from an RDB");
        };
        // Its worker might still name files of the next sequence number,
        // which another restart would then overwrite. A rewrite's worker
        // would replace this restart's manifest with its own.
        if self.restarting.get() || self.rewriting.get() {
            bail!("an AOF restart or rewrite is already in progress");
        }
        // The files of an AOF turned off may have changed since this one
        // was turned on, while its last rewrite ended.
        if self.awaits_base.get() {
            files
                .manifest
                .replace(manifest_on_disk(&files.dir, &files.name)?);
        }
        let old = files.manifest.borrow().clone();
        let manifest = Manifest::rewritten(&files.name, old.seq + 1, true);
        let incr = self.create_incr(files, &manifest.incrs[0].name)?;
        self.pending.borrow_mut().clear();
        self.done.set(self.appended.get());
        self.written.notify_waiters();
        self.switch_to(incr);
        // A failed write of the old file no longer matters once it is
        // replaced. But while an earlier restart's rename is not durable,
        // the old files a crash may bring back are still needed, so writes
        // stay refused, whatever error they last reported, until the
        // directory fsync works.
        if self.stale.borrow().is_empty() {
            *self.error.borrow_mut() = None;
        }
        self.restarting.set(true);
        self.restart_outdated.set(false);
        self.restart_cancelled.store(false, Ordering::Relaxed);
        self.unsafe_base.set(true);
        self.rename_unsynced.set(false);
        Ok(AofRestart {
            snapshot,
            dir: files.dir.clone(),
            name: files.name.clone(),
            manifest,
            old: old.paths(&files.dir),
            hold: self.restart_hold.clone(),
            cancelled: Arc::clone(&self.restart_cancelled),
        })
    }

    /// Note that the dataset no longer matches what the AOF holds, as when
    /// a replica loads a full resync's snapshot: from now until a restart
    /// from the dataset succeeds, [`fsynced_offset`](Self::fsynced_offset)
    /// is 0 and no rewrite begins, since a crash would load the old dataset
    /// under any write made meanwhile, as on a replica promoted before its
    /// AOF restarted.
    pub(crate) fn dataset_replaced(&self) {
        self.replaced.set(true);
        // A restart in progress, as one an AOF turned on meanwhile began,
        // writes the dataset replaced: it is stopped, and if it already
        // named its files, they still count as replaced.
        if self.cancel_restart() {
            self.restart_outdated.set(true);
        }
    }

    /// Stop the rewrite in progress, if any, before it names its files,
    /// as Redis' `restartAOFAfterSYNC` kills its rewrite child: it then
    /// ends with an error that counts as neither success nor failure,
    /// leaving the manifest naming every incr file. Return whether one was
    /// running.
    pub(crate) fn cancel_rewrite(&self) -> bool {
        if self.rewriting.get() {
            self.rewrite_cancelled.store(true, Ordering::Relaxed);
        }
        self.rewriting.get()
    }

    /// Stop the restart in progress, if any, before it names its files, as
    /// a forced `SHUTDOWN` kills Redis' initial AOF rewrite: the manifest
    /// keeps naming the old files. Return whether one was running.
    pub(crate) fn cancel_restart(&self) -> bool {
        if self.restarting.get() {
            self.restart_cancelled.store(true, Ordering::Relaxed);
        }
        self.restarting.get()
    }

    /// Rewrite the AOF from `snapshot`, the dataset as of now, as Redis'
    /// `BGREWRITEAOF`: the snapshot becomes a new base, followed by a new
    /// incr file, and the old files are removed.
    ///
    /// Unlike [`begin_restart`](Self::begin_restart), no write is lost
    /// meanwhile, as in Redis' `openNewIncrAofForAppend`: every byte
    /// appended so far is first written and fsynced to the old incr file,
    /// then the manifest durably names the new incr file after the old
    /// files, and only then do writes go to it. So a crash at any point
    /// loads every write acknowledged, from the old files and the new
    /// incr file, or from the new base and the new incr file once the
    /// returned part has named them. That part blocks on the disk, so it
    /// runs off the command thread; then
    /// [`finish_restart`](Self::finish_restart) follows its manifest. If
    /// it fails, the manifest keeps naming every incr file, so the next
    /// rewrite replaces them all.
    ///
    /// # Errors
    /// Returns an error, with writes still going to the old incr file, if a
    /// restart or rewrite is in progress, if the AOF cannot be written
    /// now (as while `MISCONF` refuses writes), or if the new incr file
    /// cannot be created and named durably. Also fails for a writer made
    /// by [`with_sink`](Self::with_sink), which has no files.
    pub(crate) fn begin_rewrite(&self, snapshot: Snapshot) -> Result<AofRestart> {
        let Some(files) = &self.files else {
            bail!("this AOF writes no files, so it cannot be rewritten");
        };
        if self.restarting.get() || self.rewriting.get() {
            bail!("an AOF rewrite is already in progress");
        }
        self.sync_for_rotation()?;
        let old = files.manifest.borrow().clone();
        let seq = old.seq + 1;
        let rewritten = Manifest::rewritten(&files.name, seq, true);
        let old_paths = old.paths(&files.dir);
        check_unnamed(&rewritten, &files.dir, &old_paths)?;
        self.name_new_incr(files, old, seq)?;
        self.rewriting.set(true);
        self.rewrite_cancelled.store(false, Ordering::Relaxed);
        // With `appendfsync no`, the fsync above may have moved the offset.
        self.fsynced.notify_waiters();
        Ok(AofRestart {
            snapshot,
            dir: files.dir.clone(),
            name: files.name.clone(),
            manifest: rewritten,
            old: old_paths,
            hold: self.restart_hold.clone(),
            cancelled: Arc::clone(&self.rewrite_cancelled),
        })
    }

    /// Write and fsync every byte appended so far to the incr file written
    /// now, before writes move on to a new one, so the files the manifest
    /// names already hold them all.
    ///
    /// # Errors
    /// Returns an error if the bytes cannot be written or fsynced, or the
    /// AOF holds a dataset a full resync replaced.
    fn sync_for_rotation(&self) -> Result<()> {
        // Everything appended so far must be in the old files, which stay
        // named, before the new incr file claims the offset as fsynced. It
        // fails while an earlier restart's rename is not durable, too, so
        // the files a crash may bring back are kept until it is.
        self.write_pending()?;
        // After a restart failed, the manifest names files of a dataset a
        // full resync replaced, which the new one must not follow: only
        // another restart replaces them.
        if self.unsafe_base.get() || self.replaced.get() {
            bail!("the AOF holds a dataset a full resync replaced");
        }
        if self.fsync.get() != AppendFsync::Always {
            self.file.borrow_mut().sync_data()?;
            // Counted at once, so a `WAITAOF` already waiting sees it even
            // if the rotation that follows fails.
            self.sync
                .borrow()
                .fsynced
                .fetch_max(self.offset(), Ordering::AcqRel);
            self.fsynced.notify_waiters();
        }
        Ok(())
    }

    /// Create the incr file of sequence number `seq`, name it durably in
    /// the manifest after every file `old`, the manifest of now, names,
    /// and write to it from now on, as Redis' `openNewIncrAofForAppend`.
    ///
    /// # Errors
    /// Returns an error, with writes still going to the old incr file, if
    /// the new file cannot be created and named durably.
    fn name_new_incr(&self, files: &AofFiles, old: Manifest, seq: u64) -> Result<()> {
        let incr_name = incr_file(&files.name, seq).name;
        let mut kept = old;
        kept.incrs.push(incr_file(&files.name, seq));
        kept.seq = seq;
        let incr = self.create_incr(files, &incr_name)?;
        // The new file's name is durable before the manifest names it, so
        // a crash never leaves a manifest naming a missing file.
        sync_dir(&files.dir)?;
        // The manifest goes through a temporary file, so a crash leaves
        // the old one or this one, and both name every write so far.
        let manifest_name = format!("{}.manifest", files.name);
        write_durably(&files.dir, &manifest_name, kept.encode().as_bytes())?;
        // Until the rename is durable, a crash may bring back the old
        // manifest, which does not name the new file: writes stay in the
        // old one, which both name. The new file stays named, empty, so
        // its name is never taken again, and the next rewrite or restart
        // removes it.
        files.manifest.replace(kept);
        sync_dir(&files.dir)?;
        self.switch_to(incr);
        Ok(())
    }

    /// Move writes on to a new incr file, which the manifest names after
    /// the files it names now, as `BACKUP SEAL` does in Redis so that the
    /// incr file it pinned stops growing. Every byte appended so far is
    /// written and fsynced to the old file first.
    ///
    /// # Errors
    /// Returns an error, with writes still going to the old incr file, if
    /// a restart or rewrite is in progress, if the AOF cannot be written
    /// now, or if the new incr file cannot be created and named durably.
    /// Also fails for a writer made by [`with_sink`](Self::with_sink).
    pub(crate) fn rotate_incr(&self) -> Result<()> {
        let Some(files) = &self.files else {
            bail!("this AOF writes no files, so it has no incr file to rotate");
        };
        if self.restarting.get() || self.rewriting.get() {
            bail!("an AOF rewrite is in progress");
        }
        self.sync_for_rotation()?;
        let old = files.manifest.borrow().clone();
        let seq = old.seq + 1;
        let path = files.dir.join(incr_file(&files.name, seq).name);
        if old.paths(&files.dir).contains(&path) {
            bail!(
                "the AOF manifest already names {}, which the new incr file would take",
                path.display()
            );
        }
        self.name_new_incr(files, old, seq)?;
        self.fsynced.notify_waiters();
        Ok(())
    }

    /// The directory of the AOF files, the base the manifest names, if
    /// any, and its incr files in order, for `BACKUP` to pin them. `None`
    /// for a writer made by [`with_sink`](Self::with_sink).
    pub(crate) fn live_files(&self) -> Option<(&Path, Option<String>, Vec<String>)> {
        let files = self.files.as_ref()?;
        let manifest = files.manifest.borrow();
        let base = manifest.base.as_ref().map(|base| base.name.clone());
        let incrs = manifest
            .incrs
            .iter()
            .map(|incr| incr.name.clone())
            .collect();
        Some((&files.dir, base, incrs))
    }

    /// Write to `dir` a manifest naming only the base and the last incr
    /// file the live manifest names, as Redis' `backupWriteManifest`
    /// describes a backup: no history file, and no earlier incr file.
    /// The manifest is renamed into place and the directory fsynced.
    /// Return the manifest's name.
    ///
    /// # Errors
    /// Returns an error if the writer has no files, or the manifest cannot
    /// be written.
    pub(crate) fn write_backup_manifest(&self, dir: &Path) -> Result<String> {
        let Some(files) = &self.files else {
            bail!("this AOF writes no files, so it has no manifest");
        };
        let live = files.manifest.borrow();
        let manifest = Manifest {
            base: live.base.clone(),
            history: Vec::new(),
            incrs: live.incrs.last().cloned().into_iter().collect(),
            seq: live.seq,
        };
        let name = format!("{}.manifest", files.name);
        write_durably(dir, &name, manifest.encode().as_bytes())?;
        sync_dir(dir)?;
        Ok(name)
    }

    /// Create the incr file `name` and its fsync thread, which counts it
    /// fsynced up to the offset of now, for [`switch_to`](Self::switch_to).
    fn create_incr(
        &self,
        files: &AofFiles,
        name: &str,
    ) -> Result<(Box<dyn AofSink>, Arc<FileSync>)> {
        let file = File::create(files.dir.join(name))?;
        let sync = FileSync::at(self.offset());
        let sync = start_fsync_thread(&file, sync, &self.fsynced)?;
        let sink = match &self.restart_sink {
            Some(make) => make(file),
            None => Box::new(file),
        };
        Ok((sink, sync))
    }

    /// Write to the incr file [`create_incr`](Self::create_incr) made
    /// from now on.
    fn switch_to(&self, (sink, sync): (Box<dyn AofSink>, Arc<FileSync>)) {
        // The new incr file starts with a `SELECT`, as Redis forces one
        // after a rewrite starts.
        self.selected.set(None);
        *self.file.borrow_mut() = sink;
        *self.sync.borrow_mut() = sync;
        self.incr_size.set(0);
    }

    /// The size of the files the manifest names, and what it was after
    /// the last rewrite or at startup, as Redis' `aof_current_size` and
    /// `aof_rewrite_base_size`.
    #[must_use]
    pub fn sizes(&self) -> (u64, u64) {
        (self.size.get(), self.base_size.get())
    }

    /// How many bytes are appended and not yet written, as Redis'
    /// `aof_buffer_length`.
    #[must_use]
    pub fn buffer_len(&self) -> usize {
        self.pending.borrow().len()
    }

    /// Whether the last write failed and writes still fail, as Redis'
    /// `aof_last_write_status`.
    #[must_use]
    pub fn write_failing(&self) -> bool {
        self.error.borrow().is_some()
    }

    /// End the restart [`begin_restart`](Self::begin_restart) or rewrite
    /// [`begin_rewrite`](Self::begin_rewrite) began: on success, follow
    /// the manifest [`AofRestart::run`] wrote. When a restart fails, the
    /// manifest still names the old files, and the commands appended
    /// since went only to the new incr file, which the next restart
    /// replaces. When a rewrite fails, the manifest names the new incr
    /// file after the old ones, which the next rewrite replaces.
    ///
    /// If the worker could not fsync the directory after the manifest's
    /// rename, the old files stay, and the fsync is retried, with writes
    /// failing as they do while the AOF cannot be written, until it works.
    pub(crate) fn finish_restart(&self, restarted: &Result<RestartedAof>) {
        let outdated = self.restart_outdated.replace(false);
        self.restarting.set(false);
        let rewrite = self.rewriting.replace(false);
        self.rewritten.notify_waiters();
        let (Some(files), Ok(restarted)) = (&self.files, restarted) else {
            return;
        };
        // A restart wrote the dataset as of now; a rewrite, the one the
        // AOF held, which may have been replaced since it began.
        if !rewrite {
            if !outdated {
                self.replaced.set(false);
            }
            self.awaits_base.set(false);
        }
        files.manifest.replace(restarted.manifest.clone());
        self.size.set(restarted.base_len + self.incr_size.get());
        self.base_size.set(self.size.get());
        // Until the rename is durable, a crash may bring the old manifest
        // back, so the new files stay unsafe until `finish_rename`.
        if restarted.unsynced.is_none() {
            self.unsafe_base.set(false);
            self.fsynced.notify_waiters();
        } else {
            self.rename_unsynced.set(true);
        }
        if let Some((message, old)) = &restarted.unsynced {
            eprintln!("Cannot fsync the AOF directory after its rewrite: {message}");
            // Added to any files a rename before this one still keeps, so
            // none is left behind.
            self.stale.borrow_mut().extend(old.iter().cloned());
            // Retried as a failed write is, until it succeeds.
            *self.error.borrow_mut() = Some(message.clone());
        }
    }

    /// Whether a restart has begun and not finished.
    #[must_use]
    pub fn restarting(&self) -> bool {
        self.restarting.get()
    }

    /// Whether a rewrite has begun and not finished.
    #[must_use]
    pub fn rewriting(&self) -> bool {
        self.rewriting.get()
    }

    /// Complete once no rewrite or restart runs, so a restart may begin.
    pub async fn until_rewritten(&self) {
        loop {
            // Registered before the check, so a rewrite that ends right
            // after it still wakes this.
            let notified = self.rewritten.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.rewriting.get() && !self.restarting.get() {
                return;
            }
            notified.await;
        }
    }

    /// This writer, with each restart waiting off the command thread until
    /// `hold` is free, so tests can hold one up.
    #[must_use]
    pub fn with_restart_held(mut self, hold: Arc<Mutex<()>>) -> Self {
        self.restart_hold = Some(hold);
        self
    }

    /// This writer, with the incr file of each restart written through
    /// the sink `make` returns for it, so tests can make it fail.
    #[must_use]
    pub fn with_restart_sink(mut self, make: impl Fn(File) -> Box<dyn AofSink> + 'static) -> Self {
        self.restart_sink = Some(Box::new(make));
        self
    }

    /// Make the last manifest rename durable by fsyncing the directory,
    /// then remove the files the old manifest named. Until the fsync
    /// succeeds, a crash may bring the old manifest back, so its files
    /// are kept and no write counts as done.
    fn finish_rename(&self) -> io::Result<()> {
        let Some(files) = &self.files else {
            return Ok(());
        };
        if self.stale.borrow().is_empty() {
            return Ok(());
        }
        sync_dir(&files.dir)?;
        for path in std::mem::take(&mut *self.stale.borrow_mut()) {
            if let Err(e) = fs::remove_file(&path) {
                eprintln!("Cannot remove the old AOF file {}: {e}", path.display());
            }
        }
        // The manifest naming the last restart's files is durable now.
        // Unless a later restart began since, which clears this, the file
        // written is one of them.
        if self.rename_unsynced.replace(false) {
            self.unsafe_base.set(false);
            self.fsynced.notify_waiters();
        }
        Ok(())
    }

    /// A writer that appends to `sink`. With `everysec`, nothing fsyncs
    /// it: only [`setup`](Self::setup) starts that thread.
    #[must_use]
    pub fn with_sink(sink: impl AofSink + 'static, fsync: AppendFsync) -> Self {
        Self::new(Box::new(sink), fsync, Arc::default())
    }

    fn new(file: Box<dyn AofSink>, fsync: AppendFsync, sync: Arc<FileSync>) -> Self {
        AofWriter {
            file: RefCell::new(file),
            pending: RefCell::default(),
            appended: Cell::new(0),
            selected: Cell::new(None),
            done: Cell::new(0),
            error: RefCell::default(),
            written: Notify::default(),
            fsync: Cell::new(fsync),
            sync: RefCell::new(sync),
            offset: RefCell::default(),
            fsynced: Arc::default(),
            unsafe_base: Cell::new(false),
            replaced: Cell::new(false),
            restart_outdated: Cell::new(false),
            awaits_base: Cell::new(false),
            rename_unsynced: Cell::new(false),
            files: None,
            stale: RefCell::default(),
            restarting: Cell::new(false),
            rewriting: Cell::new(false),
            rewritten: Notify::default(),
            rewrite_cancelled: Arc::default(),
            restart_cancelled: Arc::default(),
            restart_hold: None,
            restart_sink: None,
            size: Cell::new(0),
            base_size: Cell::new(0),
            incr_size: Cell::new(0),
        }
    }

    /// Buffer an already RESP-encoded command, after any bytes not yet
    /// written. Nothing reaches the file until [`flush`](Self::flush), so
    /// a batch of commands costs one write (and one fsync with `always`),
    /// as Redis writes its `aof_buf` once per event loop turn.
    /// Bytes buffered this way may hold a `SELECT`, so the next
    /// [`append_in`](Self::append_in) selects its database again.
    pub fn append(&self, buf: &[u8]) {
        self.selected.set(None);
        self.push_frame(buf);
    }

    /// Buffer `buf` as one frame, keeping the database the file is in.
    fn push_frame(&self, buf: &[u8]) {
        self.pending.borrow_mut().extend_from_slice(buf);
        self.appended.set(self.appended.get() + 1);
    }

    /// When the AOF is fsynced.
    #[must_use]
    pub fn fsync(&self) -> AppendFsync {
        self.fsync.get()
    }

    /// Fsync as `policy` says from now on, as `CONFIG SET appendfsync`
    /// does. As Redis' next flush does, bytes already written but not
    /// fsynced are fsynced at once with `always`, and within a second with
    /// `everysec`.
    pub fn set_fsync(&self, policy: AppendFsync) {
        self.fsync.set(policy);
        // It writes nothing new, as nothing is buffered between flushes,
        // but counts what is written as `policy` does. A failure is kept
        // for the next write and `check`, as any other is.
        let _ = self.write_pending();
        // `until_written` callers check the policy again, as one that no
        // longer waits on the disk lets them go.
        self.written.notify_waiters();
    }

    /// Read the replication offset from `offset` from now on: the offset
    /// the stream is at, which every frame appended so far reaches, as
    /// each is published before it is appended, or, on a replica, applied
    /// and logged before it is passed on. Writes take it as the offset the
    /// file then reaches, as Redis takes `master_repl_offset`.
    pub fn track_offset(&self, offset: impl Fn() -> usize + 'static) {
        *self.offset.borrow_mut() = Some(Box::new(offset));
    }

    /// The replication offset, from [`track_offset`](Self::track_offset).
    fn offset(&self) -> usize {
        self.offset.borrow().as_ref().map_or(0, |offset| offset())
    }

    /// The replication offset the AOF is fsynced up to, as Redis'
    /// `fsynced_reploff`, for `WAITAOF` and a replica's `FACK`. With
    /// `appendfsync no` only a restart or rewrite moves it: a restart to
    /// the offset of its base, which it fsyncs, and a rewrite to the
    /// offset it began at, fsyncing the old incr file, as Redis' rewrite
    /// does. It is 0 while a restart has not succeeded, as Redis' is
    /// during its rewrite, and from a full resync's load until a restart
    /// from the new dataset succeeds (see
    /// [`dataset_replaced`](Self::dataset_replaced)).
    #[must_use]
    pub fn fsynced_offset(&self) -> usize {
        if self.unsafe_base.get() || self.replaced.get() {
            return 0;
        }
        self.sync.borrow().fsynced.load(Ordering::Acquire)
    }

    /// Completes after the next fsync, or the end of a restart, which
    /// may move [`fsynced_offset`](Self::fsynced_offset). Enable it before
    /// reading the offset, so an fsync in between still wakes it.
    pub fn next_fsync(&self) -> Notified<'_> {
        self.fsynced.notified()
    }

    /// Buffer `frame`, a write made in database `db`, after a `SELECT` if
    /// the file is in another, as one frame.
    pub fn append_in(&self, db: usize, frame: &[u8]) {
        let mut selected = self.selected.get();
        block::encode_in(db, frame, &mut selected, &mut self.pending.borrow_mut());
        self.selected.set(selected);
        self.appended.set(self.appended.get() + 1);
    }

    /// Buffer the writes of a transaction as one frame (see
    /// [`Block::encode`]).
    pub(super) fn append_block(&self, block: &Block) {
        let mut selected = self.selected.get();
        let bytes = block.encode(&mut selected);
        self.selected.set(selected);
        if !bytes.is_empty() {
            self.push_frame(&bytes);
        }
    }

    /// How many frames were appended so far: the mark to pass to
    /// [`flush_to`](Self::flush_to) for the frames appended up to now.
    #[must_use]
    pub fn appended(&self) -> u64 {
        self.appended.get()
    }

    /// Whether the first `mark` frames are written, and fsynced with
    /// `always`.
    #[must_use]
    pub fn is_written(&self, mark: u64) -> bool {
        self.done.get() >= mark
    }

    /// Write every buffered byte, as [`flush_to`](Self::flush_to) does
    /// for all frames appended so far.
    ///
    /// # Errors
    /// As [`flush_to`](Self::flush_to).
    pub fn flush(&self) -> Result<(), RedisError> {
        self.flush_to(self.appended())
    }

    /// Write every buffered byte and fsync the file, whatever the fsync
    /// policy, as Redis does before it exits.
    ///
    /// # Errors
    /// Returns an error if the bytes cannot be written or fsynced. The
    /// fsync is tried even when the write fails, so the bytes written
    /// before it reach the disk, and the write's error is returned.
    pub fn flush_and_sync(&self) -> Result<(), RedisError> {
        let written = self.write_pending();
        let synced = self
            .file
            .borrow_mut()
            .sync_data()
            .map_err(|e| RedisError::AofWrite(e.to_string()));
        written.and(synced)?;
        // Every byte appended is on disk, so a `WAITAOF` waiting sees it,
        // as when a failed `SHUTDOWN` goes on serving.
        self.sync
            .borrow()
            .fsynced
            .fetch_max(self.offset(), Ordering::AcqRel);
        self.fsynced.notify_waiters();
        Ok(())
    }

    /// Make the first `mark` frames written, and fsynced when configured,
    /// writing every buffered byte if they are not yet. Call it before
    /// sending the replies of the commands that appended them. With
    /// nothing owed, it does no I/O, even while the AOF is failing: then
    /// only writes, the retry timer, and with `always` a replica's
    /// acknowledgements and the streams to replicas (see
    /// [`until_written`](Self::until_written)), pay for retries. Bytes
    /// that cannot be written stay buffered, and are retried by the next
    /// flush and by [`check`](Self::check). After a failed fsync, which
    /// leaves nothing buffered, a frame written but not fsynced is still
    /// owed, so the fsync is retried.
    ///
    /// # Errors
    /// Returns a `MISCONF` error only with `appendfsync always`, when the
    /// bytes could not be written and fsynced: the replies of the writes
    /// that appended them must not claim they are on disk. Redis exits
    /// instead; here they stay buffered.
    pub fn flush_to(&self, mark: u64) -> Result<(), RedisError> {
        if self.done.get() >= mark {
            return Ok(());
        }
        match self.write_pending() {
            Err(e) if self.fsync.get() == AppendFsync::Always => Err(e),
            _ => Ok(()),
        }
    }

    /// Retry the buffered bytes if the last write failed, as Redis does on
    /// each event loop turn. Bytes appended since the last flush queue
    /// behind them, so they are written too.
    ///
    /// # Errors
    /// Returns a `MISCONF` error while the AOF still cannot be written:
    /// write commands must be refused until it can.
    pub fn check(&self) -> Result<(), RedisError> {
        if self.error.borrow().is_none() {
            return Ok(());
        }
        self.write_pending()
    }

    /// Write the buffered bytes, dropping each one that is written. After a
    /// short write the rest follows later, so the file still holds every
    /// byte in order; if the server dies first, loading cuts the torn tail.
    fn write_pending(&self) -> Result<(), RedisError> {
        let mut pending = self.pending.borrow_mut();
        let mut file = self.file.borrow_mut();
        let (written, result) = write_from(&mut **file, &pending);
        pending.drain(..written);
        let bytes = written as u64;
        self.size.set(self.size.get() + bytes);
        self.incr_size.set(self.incr_size.get() + bytes);
        if pending.is_empty() && pending.capacity() > REUSE_MAX {
            // As Redis frees a large `aof_buf`: one large batch must not
            // keep its memory for good.
            *pending = Vec::new();
        }
        let result = self.finish_write(&mut **file, written, result);
        if result.is_ok() {
            self.done.set(self.appended.get());
            self.written.notify_waiters();
        }
        result
    }

    /// With `appendfsync always`, the `MISCONF` error while the AOF cannot
    /// be written and holds back frames already appended: a read must not
    /// show what they changed, as Redis exits rather than reply. It does
    /// no I/O: writes, flushes and the retry timer pay for retries.
    #[must_use]
    pub fn unwritten_error(&self) -> Option<RedisError> {
        if self.fsync.get() != AppendFsync::Always || self.is_written(self.appended()) {
            return None;
        }
        let message = self.error.borrow().clone()?;
        Some(RedisError::AofWrite(message))
    }

    /// With `appendfsync always`, complete once every frame appended so
    /// far is written and fsynced, writing them if they are not yet. While
    /// that fails, wait for a retry, by a later flush or the retry timer,
    /// to succeed. With the other policies, complete at once, as nothing
    /// waits on the disk there.
    pub async fn until_written(&self) {
        if self.fsync.get() != AppendFsync::Always {
            return;
        }
        loop {
            // Registered before the flush, so a retry that succeeds right
            // after it still wakes this.
            let notified = self.written.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.flush().is_ok() {
                return;
            }
            notified.await;
        }
    }

    /// Fsync after a write as configured, and record whether the AOF is
    /// writable.
    fn finish_write(
        &self,
        file: &mut dyn AofSink,
        written: usize,
        result: io::Result<()>,
    ) -> Result<(), RedisError> {
        let fsync = self.fsync.get();
        // With `always`, an earlier failed fsync is retried even if
        // nothing new was written.
        let result = result
            .and_then(|()| match fsync {
                AppendFsync::Always => file.sync_data(),
                AppendFsync::EverySec | AppendFsync::No => Ok(()),
            })
            // Bytes in a file the manifest may not name after a crash are
            // not safe yet.
            .and_then(|()| self.finish_rename());
        let sync = self.sync.borrow();
        let mut dirty = written > 0;
        // Every byte appended is written now, so the file reaches the
        // stream's offset.
        if result.is_ok() {
            let offset = self.offset();
            match fsync {
                AppendFsync::Always => {
                    sync.fsynced.store(offset, Ordering::Release);
                    self.fsynced.notify_waiters();
                }
                // A new offset needs an fsync to count, even if this call
                // wrote nothing, as when bytes an earlier call wrote only
                // become safe now (see `finish_rename`).
                AppendFsync::EverySec => {
                    dirty |= sync.written.swap(offset, Ordering::Relaxed) != offset;
                }
                AppendFsync::No => {}
            }
        }
        // After the offset, so the fsync that clears it covers it.
        if dirty && fsync == AppendFsync::EverySec {
            sync.dirty.store(true, Ordering::Release);
        }
        drop(sync);
        let mut error = self.error.borrow_mut();
        match result {
            Ok(()) => {
                if error.take().is_some() {
                    eprintln!("AOF write error looks solved, Redis can write again.");
                }
                Ok(())
            }
            Err(e) => {
                let message = strerror(&e);
                if error.is_none() {
                    eprintln!("Error writing to the AOF file: {message}");
                }
                *error = Some(message.clone());
                Err(RedisError::AofWrite(message))
            }
        }
    }
}

impl Drop for AofWriter {
    /// Write what is still buffered, so a writer dropped between flushes
    /// loses nothing it could write.
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

/// The blocking part of an AOF restart, from
/// [`AofWriter::begin_restart`]. It needs nothing from the command thread.
pub(crate) struct AofRestart {
    snapshot: Snapshot,
    dir: PathBuf,
    name: String,
    /// The manifest that names the new base and incr file.
    manifest: Manifest,
    /// The files the old manifest names, to remove once the new one is
    /// durable.
    old: Vec<PathBuf>,
    hold: Option<Arc<Mutex<()>>>,
    /// Set to stop a rewrite before it names its files, as Redis kills its
    /// rewrite child.
    cancelled: Arc<AtomicBool>,
}

impl AofRestart {
    /// Encode the snapshot and write it as the new base, then name it and
    /// the new incr file in the manifest. The base is fsynced, and so is
    /// the directory that holds both new files, before the manifest names
    /// them, and the manifest is replaced by a rename, so a crash leaves
    /// either the old AOF or the new one. Once the directory is fsynced
    /// again, making the rename durable, the old files are removed. It
    /// blocks on the disk, so run it off the command thread.
    ///
    /// # Errors
    /// Returns an error if the new files cannot be written; the manifest
    /// then still names the old ones.
    pub(crate) fn run(self) -> Result<RestartedAof> {
        // Left out of `maxmemory`, as Redis' child is.
        alloc::uncounted(|| self.write_files())
    }

    fn write_files(self) -> Result<RestartedAof> {
        if let Some(hold) = &self.hold {
            drop(hold.lock());
        }
        let Self {
            snapshot,
            dir,
            name,
            manifest,
            old,
            hold: _,
            cancelled,
        } = self;
        let rdb = snapshot.into_rdb(&cancelled).map_err(|e| {
            if cancelled.load(Ordering::Relaxed) {
                RewriteCancelled.into()
            } else {
                e
            }
        })?;
        let base = manifest.base.as_ref().map_or("", |base| &base.name);
        write_durably(&dir, base, &rdb)?;
        let named = sync_dir(&dir).map_err(anyhow::Error::from).and_then(|()| {
            if cancelled.load(Ordering::Relaxed) {
                return Err(RewriteCancelled.into());
            }
            Ok(write_durably(
                &dir,
                &format!("{name}.manifest"),
                manifest.encode().as_bytes(),
            )?)
        });
        if let Err(e) = named {
            // Named by no manifest, and never taken again.
            let _ = fs::remove_file(dir.join(base));
            return Err(e);
        }
        // The manifest names the new files from here, so the restart has
        // succeeded even if the rename is not durable yet.
        let unsynced = match sync_dir(&dir) {
            Ok(()) => {
                remove_old(&old);
                None
            }
            Err(e) => Some((strerror(&e), old)),
        };
        Ok(RestartedAof {
            manifest,
            unsynced,
            base_len: rdb.len() as u64,
        })
    }
}

/// Rewrite the AOF in `dir`/`appenddirname` from `snapshot` while no
/// writer appends to it, as Redis' `BGREWRITEAOF` with `appendonly no`:
/// the snapshot becomes a new base, which the manifest names alone, and
/// the files it named before are removed. A server started later with
/// the AOF on loads it and appends to a new incr file. It blocks on the
/// disk, so run it off the command thread.
///
/// # Errors
/// Returns an error if the files cannot be written, or an existing
/// manifest is malformed; the manifest then names what it did before.
pub(crate) fn rewrite_without_aof(
    dir: &Path,
    appenddirname: &str,
    appendfilename: &str,
    snapshot: Snapshot,
    cancelled: Arc<AtomicBool>,
) -> Result<RestartedAof> {
    let aof_dir = dir.join(appenddirname);
    if !aof_dir.exists() {
        fs::create_dir_all(&aof_dir)?;
        sync_dir(dir)?;
    }
    let manifest_path = aof_dir.join(format!("{appendfilename}.manifest"));
    let (seq, old) = if manifest_path.exists() {
        let old = read_manifest(&manifest_path)?;
        (old.seq, old.paths(&aof_dir))
    } else {
        (0, Vec::new())
    };
    let manifest = Manifest::rewritten(appendfilename, seq + 1, false);
    check_unnamed(&manifest, &aof_dir, &old)?;
    let mut written = AofRestart {
        snapshot,
        dir: aof_dir.clone(),
        name: appendfilename.to_owned(),
        manifest,
        old,
        hold: None,
        cancelled,
    }
    .run()?;
    // No writer retries the directory's fsync later, so the rewrite has
    // succeeded only once the manifest's rename is durable. Until then,
    // the old files stay, which a crash may bring back the manifest of.
    if let Some((_, old)) = written.unsynced.take() {
        sync_dir(&aof_dir)?;
        remove_old(&old);
    }
    Ok(written)
}

/// Fail if `old`, the files the current manifest names, include one of
/// those `new` names, as when a manifest edited by hand took a name of a
/// later sequence number: rewriting it would truncate a file still named,
/// then remove it with the old files.
fn check_unnamed(new: &Manifest, dir: &Path, old: &[PathBuf]) -> Result<()> {
    if let Some(path) = new.paths(dir).iter().find(|path| old.contains(path)) {
        bail!(
            "the AOF manifest already names {}, which the rewrite would take",
            path.display()
        );
    }
    Ok(())
}

/// Remove the files a rewrite replaced, logging any that cannot be.
fn remove_old(old: &[PathBuf]) {
    for path in old {
        if let Err(e) = fs::remove_file(path) {
            eprintln!("Cannot remove the old AOF file {}: {e}", path.display());
        }
    }
}

/// The error of a rewrite stopped by
/// [`AofWriter::cancel_rewrite`], which counts as neither success nor
/// failure. An error the rewrite met before it saw the cancel is not one.
#[derive(Debug)]
pub(crate) struct RewriteCancelled;

impl fmt::Display for RewriteCancelled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the AOF rewrite was cancelled")
    }
}

impl std::error::Error for RewriteCancelled {}

/// What an [`AofRestart`] wrote, for [`AofWriter::finish_restart`].
pub(crate) struct RestartedAof {
    /// The bytes of the new base.
    base_len: u64,
    manifest: Manifest,
    /// Why the directory could not be fsynced after the manifest's
    /// rename, if it could not, and the old files kept until it is.
    unsynced: Option<(String, Vec<PathBuf>)>,
}

/// Write as much of `buf` as `file` takes, returning how many bytes were
/// written and why it stopped short, if it did.
fn write_from(file: &mut dyn AofSink, buf: &[u8]) -> (usize, io::Result<()>) {
    let mut written = 0;
    while written < buf.len() {
        match file.write(&buf[written..]) {
            Ok(0) => return (written, Err(io::ErrorKind::WriteZero.into())),
            Ok(n) => written += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return (written, Err(e)),
        }
    }
    (written, Ok(()))
}

/// The error's description without Rust's ` (os error N)` suffix, as
/// Redis' `strerror` reports it.
pub(crate) fn strerror(e: &io::Error) -> String {
    let message = e.to_string();
    match message.rfind(" (os error ") {
        Some(end) if e.raw_os_error().is_some() => message[..end].to_string(),
        _ => message,
    }
}

/// Fsync `file` once a second if it was written to, until the writer that
/// owns `sync` is dropped, then record the offset it reached and wake
/// `fsynced`. Failures are logged and retried, as Redis does.
fn fsync_every_second(file: &File, sync: &Weak<FileSync>, fsynced: &Notify) {
    loop {
        thread::sleep(Duration::from_secs(1));
        let Some(sync) = sync.upgrade() else {
            return;
        };
        if sync.dirty.swap(false, Ordering::Acquire) {
            // Stored before `dirty` was set, so these bytes are written.
            let written = sync.written.load(Ordering::Relaxed);
            match file.sync_data() {
                Ok(()) => {
                    // Never backward, as a rewrite may have counted a later
                    // offset meanwhile (see `AofWriter::begin_rewrite`).
                    sync.fsynced.fetch_max(written, Ordering::AcqRel);
                    fsynced.notify_waiters();
                }
                Err(e) => {
                    sync.dirty.store(true, Ordering::Relaxed);
                    eprintln!("AOF fsync failed: {e}");
                }
            }
        }
    }
}

/// Start the thread that fsyncs `file` with `everysec`, sharing `sync`,
/// which keeps it running, and waking `fsynced` after each fsync. It runs
/// whatever the policy, as `CONFIG SET` may change it, but only writes
/// with `everysec` give it work.
fn start_fsync_thread(
    file: &File,
    sync: Arc<FileSync>,
    fsynced: &Arc<Notify>,
) -> Result<Arc<FileSync>> {
    let file = file.try_clone()?;
    let weak = Arc::downgrade(&sync);
    let fsynced = Arc::clone(fsynced);
    thread::Builder::new()
        .name("aof-fsync".into())
        .spawn(move || fsync_every_second(&file, &weak, &fsynced))?;
    Ok(sync)
}

/// Make `name` in `dir` hold `contents`, or after a crash what it held
/// before: through a temporary file that is fsynced, then renamed over
/// it. The rename itself is durable once [`sync_dir`] runs.
pub(super) fn write_durably(dir: &Path, name: &str, contents: &[u8]) -> io::Result<()> {
    let temp = dir.join(format!("temp-{name}"));
    let result = File::create(&temp).and_then(|mut file| {
        file.write_all(contents)?;
        file.sync_all()?;
        fs::rename(&temp, dir.join(name))
    });
    // As Redis removes its temporary file after a failed rewrite.
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

/// Settle the incr file at `path`, of `len` bytes, the first `valid` of
/// which hold whole commands, before writes go to a later file: cut a
/// torn command, which is allowed only if every later file, of `later`
/// bytes each, is empty, then fsync it, even if this setup cut nothing,
/// since an earlier one may have cut torn bytes, then stopped before its
/// fsync, and a power loss could bring them back in front of the later
/// writes.
fn settle_earlier_incr(path: &Path, valid: u64, len: u64, later: &[u64]) -> Result<()> {
    let file = OpenOptions::new().write(true).open(path)?;
    check_earlier_incr(path, valid, len, later)?;
    if valid < len {
        eprintln!("Truncating {} from {len} to {valid} bytes", path.display());
        file.set_len(valid)?;
    }
    file.sync_all()?;
    Ok(())
}

/// Refuse the incr file at `path`, of `len` bytes, the first `valid` of
/// which hold whole commands, if it ends in a torn command while a later
/// file, of `later` bytes each, holds any: the writes after the torn one
/// went on, so some were lost.
fn check_earlier_incr(path: &Path, valid: u64, len: u64, later: &[u64]) -> Result<()> {
    if valid < len && later.iter().any(|&len| len > 0) {
        bail!(
            "the AOF file {} is truncated, though it is not the last",
            path.display()
        );
    }
    Ok(())
}

/// Fsync `dir`, so the files created and renamed in it last.
pub(super) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// The manifest of the AOF `name` in `dir`, or an empty one, before the
/// first sequence number, if there is none.
fn manifest_on_disk(dir: &Path, name: &str) -> Result<Manifest> {
    let path = dir.join(format!("{name}.manifest"));
    if !path.exists() {
        return Ok(Manifest {
            base: None,
            history: Vec::new(),
            incrs: Vec::new(),
            seq: 0,
        });
    }
    read_manifest(&path)
}

/// Read the base and incr entries of a manifest, from Redis'
/// `file <name> seq <n> type <b|i|h>` lines, keeping the incr files in
/// order. As Redis' `aofLoadManifestFromFile`, each line is key/value
/// pairs in any order, unknown keys are ignored, and a line missing a key,
/// with a sequence number that is zero or does not parse, with an unknown
/// type, or naming a second base is an error. So is a name that is a path
/// rather than a file name, as Redis' `pathIsBaseName` checks, since files
/// a rewrite replaces are removed, a file named twice, which would be
/// loaded twice, and a name the manifest itself or a temporary file of
/// [`write_durably`] takes, which writing would truncate.
/// Comment lines (`#`) and blank lines are skipped. A history file (`h`),
/// one a rewrite replaced, is never loaded, but stays named until the next
/// rewrite or restart removes it.
fn read_manifest(manifest_path: &Path) -> Result<Manifest> {
    let contents = fs::read_to_string(manifest_path)?;
    let mut manifest = Manifest {
        base: None,
        history: Vec::new(),
        incrs: Vec::new(),
        seq: 0,
    };
    let mut names = HashSet::new();
    for line in contents.lines() {
        let tokens: Vec<&str> = line.split_whitespace().collect();
        if tokens.is_empty() || tokens[0].starts_with('#') {
            continue;
        }
        if tokens.len() < 6 || !tokens.len().is_multiple_of(2) {
            bail!("invalid AOF manifest line: {line}")
        }
        let (mut name, mut seq, mut kind) = (None, None, None);
        for pair in tokens.chunks(2) {
            match pair[0] {
                "file" => name = Some(pair[1]),
                "seq" => seq = Some(pair[1]),
                "type" => kind = Some(pair[1]),
                _ => {}
            }
        }
        let (Some(name), Some(Ok(seq)), Some(kind)) = (name, seq.map(str::parse), kind) else {
            bail!("invalid AOF manifest line: {line}")
        };
        if seq == 0 {
            bail!("invalid AOF manifest line: {line}")
        }
        // A single plain component, so joining it onto the directory stays
        // inside it on every platform, as a Windows drive prefix would not.
        let mut parts = Path::new(name).components();
        let plain = matches!(
            (parts.next(), parts.next()),
            (Some(Component::Normal(part)), None) if part == name
        );
        if !plain || name.contains(['/', '\\']) {
            bail!("an AOF manifest file name can't be a path, just a file name: {line}")
        }
        if !names.insert(name) {
            bail!("the AOF manifest names a file twice: {line}")
        }
        if name.starts_with("temp-") || manifest_path.file_name() == Some(name.as_ref()) {
            bail!("the AOF manifest names a file of its own or a temporary file: {line}")
        }
        let file = AofFile {
            name: name.to_string(),
            seq,
        };
        match kind {
            "b" if manifest.base.is_some() => {
                bail!("found duplicate base file information in manifest line: {line}")
            }
            "b" => manifest.base = Some(file),
            "h" => manifest.history.push(file),
            "i" => manifest.incrs.push(file),
            _ => bail!("unknown AOF file type in manifest line: {line}"),
        }
        manifest.seq = manifest.seq.max(seq);
    }
    if manifest.base.is_none() && manifest.incrs.is_empty() {
        bail!("no active incremental entry in manifest")
    }
    Ok(manifest)
}

/// Read every command in the incr file, and the length of the bytes that
/// hold them. A truncated final command (e.g. from a crash mid-write) is
/// left out, as Redis does with `aof-load-truncated yes`.
fn read_resp_commands(incr_path: &Path) -> Result<(Vec<Request>, u64)> {
    if !incr_path.exists() {
        return Ok((Vec::new(), 0));
    }
    let mut buf = BytesMut::from(Bytes::from(fs::read(incr_path)?));
    let mut commands = Vec::new();
    let mut valid = request::split_requests(&mut buf, &mut commands)?;
    let first = commands.len();
    // Any leftover bytes are a malformed frame (reported here) or a truncated one.
    let rest = request::split_requests(&mut buf, &mut commands)?;
    for command in &mut commands[first..] {
        command.shift_offset(valid);
    }
    valid += rest;
    // A transaction cut short by a crash is dropped and cut from the file,
    // as Redis reverts it, so commands appended later do not join it.
    if let Some(multi) = open_multi(&commands) {
        eprintln!(
            "Reverting an incomplete MULTI/EXEC block at the end of {}",
            incr_path.display()
        );
        valid = commands[multi].offset();
        commands.truncate(multi);
    }
    Ok((commands, u64::try_from(valid)?))
}

/// The index of the `MULTI` that no `EXEC` follows, if any.
fn open_multi(commands: &[Request]) -> Option<usize> {
    let mut open = None;
    for (i, command) in commands.iter().enumerate() {
        match server::extract_command(command) {
            // TODO(#12): this keeps the first `MULTI` of an unclosed tail, where Redis reassigns
            // `valid_before_multi` at every `MULTI`, nested ones included, and truncates at the
            // last one. The loaded data is the same; the truncation offset differs. Fix: `open =
            // Some(i)`.
            Ok(Command::Multi) => open = open.or(Some(i)),
            Ok(Command::Exec) => open = None,
            _ => {}
        }
    }
    open
}

/// What applying commands from an AOF gave, which Redis counts as the
/// replies to its AOF loading client.
#[derive(Debug, Default)]
pub struct Replayed {
    /// The error each command that failed replied, in order.
    pub errors: Vec<String>,
    /// The full name of each command of a `MULTI` block that failed, which
    /// Redis runs through `call()`, so counts as failed.
    pub failed_in_blocks: Vec<&'static str>,
    /// Whether a command failed after the last one a block ran, so after
    /// what Redis' `call()` of each counted: the `call()` of a
    /// `DEBUG LOADAOF` that loads it counts that error against itself.
    pub failed_last: bool,
}

/// Applies the commands of an AOF to the databases, each in the one the
/// file last selected, from database 0 on.
pub struct AofReplayer {
    dbs: Rc<Databases>,
    db: Cell<usize>,
    /// Whether the commands applied are inside a `MULTI` block, which may
    /// span calls to [`replay`](Self::replay).
    in_block: Cell<bool>,
}

impl AofReplayer {
    #[must_use]
    pub fn new(dbs: Rc<Databases>) -> Self {
        Self {
            dbs,
            db: Cell::new(0),
            in_block: Cell::new(false),
        }
    }

    /// Apply `commands`, returning what failed and was skipped.
    ///
    /// # Errors
    /// Returns an error if any command cannot be dispatched.
    pub fn replay(&self, commands: &[Request]) -> Result<Replayed> {
        let mut replayed = Replayed::default();
        self.replay_into(commands, &mut replayed)?;
        Ok(replayed)
    }

    /// Apply `commands`, adding what failed and was skipped to `replayed`,
    /// as if they followed the commands it was filled from in one call to
    /// [`replay`](Self::replay).
    ///
    /// # Errors
    /// Returns an error if any command cannot be dispatched.
    pub(crate) fn replay_into(&self, commands: &[Request], replayed: &mut Replayed) -> Result<()> {
        // Keys do not expire while loading, as in Redis: the file holds a
        // `DEL` for each key that expired live.
        let mode = self.dbs.set_expiry_mode(ExpiryMode::Ignore);
        // Loading drops a transaction cut short, so the ones left are
        // complete and their commands simply run in order.
        let result = commands.iter().try_for_each(|cmd| {
            match server::extract_command(cmd)? {
                // As Redis queues one inside a block, which its `call()`
                // at `EXEC` fails as nested.
                Command::Multi if self.in_block.get() => {
                    replayed.failed_last = false;
                    replayed.failed_in_blocks.push("multi");
                    replayed
                        .errors
                        .push("ERR MULTI calls can not be nested".to_owned());
                }
                Command::Multi => self.in_block.set(true),
                // As Redis' `execCommand` refuses one outside a block,
                // which a file it wrote never holds.
                Command::Exec if !self.in_block.get() => {
                    replayed.failed_last = true;
                    replayed.errors.push("ERR EXEC without MULTI".to_owned());
                }
                Command::Exec => self.in_block.set(false),
                command => {
                    let error = self.dispatch_write(command, cmd.args());
                    let in_block = self.in_block.get();
                    if in_block {
                        // Counted by its `call()`, as any error before it.
                        replayed.failed_last = false;
                    }
                    if let Some(error) = error {
                        if in_block {
                            let spec = server::running_spec(command, cmd.args());
                            if spec.is_implemented() {
                                replayed.failed_in_blocks.push(spec.name);
                            }
                        } else {
                            replayed.failed_last = true;
                        }
                        replayed.errors.push(error);
                    }
                }
            }
            Ok(())
        });
        self.dbs.set_expiry_mode(mode);
        result
    }
}

impl StoreCommands for AofReplayer {
    fn dbs(&self) -> &Databases {
        &self.dbs
    }

    fn db_index(&self) -> usize {
        self.db.get()
    }

    fn select(&self, db: usize) {
        self.db.set(db);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Poll `done` until it holds, failing after a generous deadline.
    fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "{what}");
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn fsync_thread_clears_dirty_and_exits_with_the_writer() {
        let file = tempfile::tempfile().unwrap();
        let sync = FileSync::at(0);
        sync.written.store(7, Ordering::Relaxed);
        sync.dirty.store(true, Ordering::Release);
        let weak = Arc::downgrade(&sync);
        let thread = thread::spawn(move || fsync_every_second(&file, &weak, &Notify::new()));

        wait_until("never fsynced", || !sync.dirty.load(Ordering::Acquire));
        // The offset written before the fsync is fsynced.
        wait_until("offset not recorded", || {
            sync.fsynced.load(Ordering::Acquire) == 7
        });
        drop(sync);
        wait_until("thread outlived the writer", || thread.is_finished());
        thread.join().unwrap();
    }

    /// After a restart whose manifest rename could not be made durable,
    /// nothing counts as fsynced until a retry of the directory fsync
    /// succeeds, as a crash meanwhile may bring the old manifest back.
    #[test]
    fn an_unsynced_restart_claims_nothing_until_the_rename_is_durable() {
        let dir = tempfile::tempdir().unwrap();
        let (writer, _) =
            AofWriter::setup(dir.path(), "appendonlydir", "a.aof", AppendFsync::Always).unwrap();
        let offset = Rc::new(Cell::new(10));
        let source = Rc::clone(&offset);
        writer.track_offset(move || source.get());
        let restart = writer
            .begin_restart(Databases::default().snapshot())
            .unwrap();
        let manifest = restart.manifest.clone();
        assert_eq!(writer.fsynced_offset(), 0);
        let unsynced = Some((
            "Input/output error".to_owned(),
            vec![dir.path().join("gone")],
        ));
        writer.finish_restart(&Ok(RestartedAof {
            manifest,
            unsynced,
            base_len: 0,
        }));
        assert_eq!(writer.fsynced_offset(), 0);

        offset.set(20);
        writer.append_in(0, b"*1\r\n$4\r\nPING\r\n");
        assert!(writer.flush().is_ok());
        assert_eq!(writer.fsynced_offset(), 20);
    }

    /// A restart that fails leaves the manifest naming the files before
    /// it, so what goes to its incr file is never fsynced for good, even
    /// once an earlier restart's rename becomes durable.
    #[test]
    fn a_failed_restart_claims_nothing_after_an_earlier_unsynced_rename() {
        let dir = tempfile::tempdir().unwrap();
        let (writer, _) =
            AofWriter::setup(dir.path(), "appendonlydir", "a.aof", AppendFsync::Always).unwrap();
        writer.track_offset(|| 10);
        let first = writer
            .begin_restart(Databases::default().snapshot())
            .unwrap();
        let unsynced = Some((
            "Input/output error".to_owned(),
            vec![dir.path().join("gone")],
        ));
        writer.finish_restart(&Ok(RestartedAof {
            manifest: first.manifest.clone(),
            unsynced,
            base_len: 0,
        }));
        drop(first);
        let second = writer
            .begin_restart(Databases::default().snapshot())
            .unwrap();
        drop(second);
        writer.finish_restart(&Err(anyhow::anyhow!("the base could not be written")));

        writer.append_in(0, b"*1\r\n$4\r\nPING\r\n");
        assert!(writer.flush().is_ok());
        assert_eq!(writer.fsynced_offset(), 0);
    }

    /// With `everysec`, a write that only now counts, though it wrote no
    /// bytes, as when an earlier one's rename becomes durable, still has
    /// the fsync thread record its offset.
    #[test]
    fn everysec_records_an_offset_a_write_of_no_bytes_reaches() {
        let dir = tempfile::tempdir().unwrap();
        let (writer, _) =
            AofWriter::setup(dir.path(), "appendonlydir", "a.aof", AppendFsync::EverySec).unwrap();
        let offset = Rc::new(Cell::new(0));
        let source = Rc::clone(&offset);
        writer.track_offset(move || source.get());
        offset.set(30);
        assert!(writer.write_pending().is_ok());
        wait_until("the offset was never fsynced", || {
            writer.fsynced_offset() == 30
        });
    }

    /// A restart that begins while an earlier one's rename is not yet
    /// durable keeps refusing writes until the directory fsync works, as
    /// the old files a crash may bring back are still needed.
    #[test]
    fn a_second_restart_keeps_refusing_writes_until_the_rename_is_durable() {
        let parent = tempfile::tempdir().unwrap();
        let (writer, _) = AofWriter::setup(
            parent.path(),
            "appendonlydir",
            "a.aof",
            AppendFsync::EverySec,
        )
        .unwrap();
        let first = writer
            .begin_restart(Databases::default().snapshot())
            .unwrap();
        let unsynced = Some((
            "Input/output error".to_owned(),
            vec![parent.path().join("gone")],
        ));
        writer.finish_restart(&Ok(RestartedAof {
            manifest: first.manifest.clone(),
            unsynced,
            base_len: 0,
        }));
        drop(first);
        let _second = writer
            .begin_restart(Databases::default().snapshot())
            .unwrap();
        // The directory fsync keeps failing: the directory is gone.
        let dir = parent.path().join("appendonlydir");
        fs::rename(&dir, parent.path().join("moved")).unwrap();
        assert!(writer.check().is_err());

        fs::rename(parent.path().join("moved"), &dir).unwrap();
        assert!(writer.check().is_ok());
    }

    /// While an earlier restart's rename is not durable, a rewrite does
    /// not begin, so the old files a crash may bring back are kept, and
    /// writes stay refused, until the directory fsync works.
    #[test]
    fn a_rewrite_waits_until_an_earlier_rename_is_durable() {
        let parent = tempfile::tempdir().unwrap();
        let (writer, _) =
            AofWriter::setup(parent.path(), "appendonlydir", "a.aof", AppendFsync::Always).unwrap();
        writer.track_offset(|| 10);
        let restart = writer
            .begin_restart(Databases::default().snapshot())
            .unwrap();
        let unsynced = Some((
            "Input/output error".to_owned(),
            vec![parent.path().join("gone")],
        ));
        writer.finish_restart(&Ok(RestartedAof {
            manifest: restart.manifest.clone(),
            unsynced,
            base_len: 0,
        }));
        drop(restart);
        let manifest = writer.files.as_ref().unwrap().manifest.borrow().clone();
        // The directory fsync keeps failing: the directory is gone.
        let dir = parent.path().join("appendonlydir");
        fs::rename(&dir, parent.path().join("moved")).unwrap();
        assert!(writer
            .begin_rewrite(Databases::default().snapshot())
            .is_err());
        assert!(!writer.restarting());
        assert!(writer.check().is_err());
        assert_eq!(writer.fsynced_offset(), 0);
        assert_eq!(*writer.files.as_ref().unwrap().manifest.borrow(), manifest);

        fs::rename(parent.path().join("moved"), &dir).unwrap();
        let rewrite = writer
            .begin_rewrite(Databases::default().snapshot())
            .unwrap();
        assert!(writer.check().is_ok());
        assert_eq!(writer.fsynced_offset(), 10);
        assert_eq!(rewrite.manifest, Manifest::rewritten("a.aof", 3, true));
    }

    /// After a restart failed, the manifest names the files of a dataset
    /// a full resync replaced, so a rewrite must not keep them.
    #[test]
    fn a_rewrite_does_not_follow_a_failed_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (writer, _) =
            AofWriter::setup(dir.path(), "appendonlydir", "a.aof", AppendFsync::Always).unwrap();
        let restart = writer
            .begin_restart(Databases::default().snapshot())
            .unwrap();
        drop(restart);
        writer.finish_restart(&Err(anyhow::anyhow!("the base could not be written")));
        assert!(writer
            .begin_rewrite(Databases::default().snapshot())
            .is_err());
        assert!(!writer.restarting());
    }

    /// A rewrite's new incr file counts as fsynced up to the offset it
    /// began at, as everything before is fsynced to the old one, and its
    /// own writes count as the old file's did.
    #[test]
    fn a_rewrite_keeps_counting_fsynced_offsets() {
        let dir = tempfile::tempdir().unwrap();
        let (writer, _) =
            AofWriter::setup(dir.path(), "appendonlydir", "a.aof", AppendFsync::No).unwrap();
        let offset = Rc::new(Cell::new(0));
        let source = Rc::clone(&offset);
        writer.track_offset(move || source.get());
        offset.set(25);
        writer.append_in(0, b"*1\r\n$4\r\nPING\r\n");
        // With `no`, nothing is fsynced until the rewrite fsyncs it.
        assert_eq!(writer.fsynced_offset(), 0);
        let rewrite = writer
            .begin_rewrite(Databases::default().snapshot())
            .unwrap();
        assert!(writer.is_written(writer.appended()));
        assert_eq!(writer.fsynced_offset(), 25);
        assert_eq!(
            fs::read(dir.path().join("appendonlydir/a.aof.1.incr.aof")).unwrap(),
            b"*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n*1\r\n$4\r\nPING\r\n"
        );
        let written = rewrite.run();
        writer.finish_restart(&written);
        assert_eq!(writer.fsynced_offset(), 25);
    }

    /// `read_files` refuses what `setup` refuses: an incr file that ends in
    /// a torn command before a later one that holds commands. It reads a
    /// torn last file without it.
    #[test]
    fn read_files_refuses_a_torn_incr_before_a_later_one() {
        let dir = tempfile::tempdir().unwrap();
        let aof_dir = dir.path().join("appendonlydir");
        fs::create_dir(&aof_dir).unwrap();
        fs::write(
            aof_dir.join("a.aof.manifest"),
            "file a.aof.1.incr.aof seq 1 type i\nfile a.aof.2.incr.aof seq 2 type i\n",
        )
        .unwrap();
        let ping = b"*1\r\n$4\r\nPING\r\n";
        fs::write(aof_dir.join("a.aof.1.incr.aof"), b"*1\r\n$4\r\nPI").unwrap();
        fs::write(aof_dir.join("a.aof.2.incr.aof"), ping).unwrap();
        let read = AofWriter::read_files(dir.path(), "appendonlydir", "a.aof");
        assert!(read.unwrap_err().to_string().contains("is truncated"));
        fs::write(aof_dir.join("a.aof.1.incr.aof"), ping).unwrap();
        fs::write(aof_dir.join("a.aof.2.incr.aof"), b"*1\r\n$4\r\nPI").unwrap();
        let (base, commands) = AofWriter::read_files(dir.path(), "appendonlydir", "a.aof")
            .unwrap()
            .unwrap();
        assert!(base.is_none());
        assert_eq!(commands.len(), 1);
    }

    /// History files Redis' manifest names stay named, never loaded,
    /// until a rewrite removes them with the files it replaces.
    #[test]
    fn a_rewrite_removes_history_files() {
        let dir = tempfile::tempdir().unwrap();
        let aof_dir = dir.path().join("appendonlydir");
        fs::create_dir_all(&aof_dir).unwrap();
        fs::write(aof_dir.join("a.aof.1.incr.aof"), b"*1\r\n$4\r\nPING\r\n").unwrap();
        fs::write(aof_dir.join("a.aof.2.incr.aof"), b"").unwrap();
        fs::write(
            aof_dir.join("a.aof.manifest"),
            "file a.aof.1.incr.aof seq 1 type h\nfile a.aof.2.incr.aof seq 2 type i\n",
        )
        .unwrap();
        let (writer, commands) =
            AofWriter::setup(dir.path(), "appendonlydir", "a.aof", AppendFsync::Always).unwrap();
        assert_eq!(commands.len(), 0);
        let rewrite = writer
            .begin_rewrite(Databases::default().snapshot())
            .unwrap();
        assert_eq!(
            fs::read_to_string(aof_dir.join("a.aof.manifest")).unwrap(),
            "file a.aof.1.incr.aof seq 1 type h\nfile a.aof.2.incr.aof seq 2 type i\n\
             file a.aof.3.incr.aof seq 3 type i\n"
        );
        let written = rewrite.run();
        writer.finish_restart(&written);
        assert!(written.is_ok());
        assert!(!aof_dir.join("a.aof.1.incr.aof").exists());
        assert!(!aof_dir.join("a.aof.2.incr.aof").exists());
    }

    /// As Redis, a manifest line missing a key, with a sequence number
    /// that is zero or does not parse, with an unknown type, naming a
    /// second base, naming a path, naming a file twice, or naming the
    /// manifest or a temporary file is rejected, while one with its keys in
    /// another order loads.
    #[test]
    fn setup_errors_on_a_malformed_manifest_line() {
        for (contents, valid) in [
            ("file a.aof.1.incr.aof seq x type i\n", false),
            ("file a.aof.1.incr.aof type i seq\n", false),
            ("file a.aof.1.incr.aof seq 1 kind i\n", false),
            ("file a.aof.1.incr.aof seq 1 type z\n", false),
            ("file a.aof.1.incr.aof seq 0 type i\n", false),
            ("file ../a.aof.1.incr.aof seq 1 type i\n", false),
            ("file /tmp/a.aof.1.incr.aof seq 1 type i\n", false),
            ("file .. seq 1 type i\n", false),
            ("file temp-a.aof.manifest seq 1 type i\n", false),
            ("file temp-a.aof.2.base.rdb seq 1 type i\n", false),
            ("file a.aof.manifest seq 1 type i\n", false),
            (
                "file a.aof.1.incr.aof seq 1 type i\nfile a.aof.1.incr.aof seq 2 type i\n",
                false,
            ),
            (
                "file a.aof.1.base.rdb seq 1 type b\nfile a.aof.2.base.rdb seq 2 type b\n",
                false,
            ),
            (
                "file a.aof.1.incr.aof seq 1 type i\nfile a.aof.1.base.rdb\n",
                false,
            ),
            (
                "# comment\n\ntype i seq 1 file a.aof.1.incr.aof extra 0\n",
                true,
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let aof_dir = dir.path().join("appendonlydir");
            fs::create_dir_all(&aof_dir).unwrap();
            fs::write(aof_dir.join("a.aof.manifest"), contents).unwrap();
            let loaded = AofWriter::setup(dir.path(), "appendonlydir", "a.aof", AppendFsync::No);
            assert_eq!(loaded.is_ok(), valid, "{contents:?}");
        }
    }

    /// A rewrite refuses to take the name of a file the manifest names,
    /// which it would truncate, then remove with the old files.
    #[test]
    fn a_rewrite_takes_no_name_the_manifest_holds() {
        let dir = tempfile::tempdir().unwrap();
        let aof_dir = dir.path().join("appendonlydir");
        fs::create_dir_all(&aof_dir).unwrap();
        fs::write(aof_dir.join("a.aof.2.incr.aof"), b"*1\r\n$4\r\nPING\r\n").unwrap();
        fs::write(
            aof_dir.join("a.aof.manifest"),
            "file a.aof.2.incr.aof seq 1 type i\n",
        )
        .unwrap();
        let (writer, _) =
            AofWriter::setup(dir.path(), "appendonlydir", "a.aof", AppendFsync::Always).unwrap();
        assert!(writer
            .begin_rewrite(Databases::default().snapshot())
            .is_err());
        assert!(!writer.rewriting());
        assert_eq!(
            fs::read(aof_dir.join("a.aof.2.incr.aof")).unwrap(),
            b"*1\r\n$4\r\nPING\r\n"
        );
        drop(writer);
        // With the AOF off, a rewrite takes a base name alone.
        fs::write(
            aof_dir.join("a.aof.manifest"),
            "file a.aof.2.base.rdb seq 1 type i\n",
        )
        .unwrap();
        let snapshot = Databases::default().snapshot();
        assert!(rewrite_without_aof(
            dir.path(),
            "appendonlydir",
            "a.aof",
            snapshot,
            Arc::default()
        )
        .is_err());
    }

    /// A name with a drive prefix would join onto another directory.
    #[cfg(windows)]
    #[test]
    fn setup_errors_on_a_manifest_name_with_a_drive_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let aof_dir = dir.path().join("appendonlydir");
        fs::create_dir_all(&aof_dir).unwrap();
        fs::write(
            aof_dir.join("a.aof.manifest"),
            "file C:a.aof.1.incr.aof seq 1 type i\n",
        )
        .unwrap();
        let Err(e) = read_manifest(&aof_dir.join("a.aof.manifest")) else {
            panic!("a name with a drive prefix loaded");
        };
        assert!(e.to_string().contains("can't be a path"), "{e}");
    }

    /// A cancelled rewrite names nothing and leaves no base behind: the
    /// manifest keeps naming the new incr file after the old one.
    #[test]
    fn a_cancelled_rewrite_names_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (writer, _) =
            AofWriter::setup(dir.path(), "appendonlydir", "a.aof", AppendFsync::Always).unwrap();
        assert!(!writer.cancel_rewrite());
        let rewrite = writer
            .begin_rewrite(Databases::default().snapshot())
            .unwrap();
        assert!(writer.cancel_rewrite());
        let written = rewrite.run();
        assert!(written
            .as_ref()
            .is_err_and(anyhow::Error::is::<RewriteCancelled>));
        writer.finish_restart(&written);
        assert!(!writer.rewriting());
        let aof_dir = dir.path().join("appendonlydir");
        assert_eq!(
            fs::read_to_string(aof_dir.join("a.aof.manifest")).unwrap(),
            "file a.aof.1.incr.aof seq 1 type i\nfile a.aof.2.incr.aof seq 2 type i\n"
        );
        assert!(!aof_dir.join("a.aof.2.base.rdb").exists());
        // The next rewrite runs to the end.
        let rewrite = writer
            .begin_rewrite(Databases::default().snapshot())
            .unwrap();
        let written = rewrite.run();
        writer.finish_restart(&written);
        assert!(written.is_ok());
    }

    #[test]
    fn a_raw_append_makes_the_next_write_select_again() {
        let writer = AofWriter::with_sink(tempfile::tempfile().unwrap(), AppendFsync::No);
        writer.append_in(1, b"a");
        writer.append(&block::select_frame(0));
        writer.append_in(1, b"b");
        writer.append_in(1, b"c");
        let expected = [
            block::select_frame(1),
            b"a".to_vec(),
            block::select_frame(0),
            block::select_frame(1),
            b"bc".to_vec(),
        ]
        .concat();
        assert_eq!(*writer.pending.borrow(), expected);
        assert_eq!(writer.appended(), 4);
    }
}
