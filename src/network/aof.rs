use std::{
    cell::{Cell, RefCell},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    rc::Rc,
    str::FromStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Weak,
    },
    thread,
    time::Duration,
};

use anyhow::{bail, Result};
use bytes::{Bytes, BytesMut};

use crate::data::{ExpiryMode, Store};
use crate::types::RedisError;

use super::request::{split_requests, Request};
use super::server::{extract_command, StoreCommands};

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
    /// How many of them are written, and fsynced with `always`.
    done: Cell<u64>,
    /// Why the last write failed, while it keeps failing. Writes are
    /// refused with `MISCONF` meanwhile, as Redis does.
    error: RefCell<Option<String>>,
    fsync: AppendFsync,
    /// Set by each write and cleared by the `everysec` thread before it
    /// fsyncs. The thread exits once the writer drops this.
    dirty: Arc<AtomicBool>,
}

impl AofWriter {
    /// Set up the AOF directory, active incr file, and manifest. If a manifest already
    /// exists, reuse its `type i` entry; otherwise create the default one.
    ///
    /// # Errors
    /// Returns an error if filesystem operations fail or the manifest is malformed.
    pub fn setup(
        dir: &Path,
        appenddirname: &str,
        appendfilename: &str,
        fsync: AppendFsync,
    ) -> Result<(Self, Vec<Request>)> {
        let aof_dir = dir.join(appenddirname);
        fs::create_dir_all(&aof_dir)?;

        let manifest_path = aof_dir.join(format!("{appendfilename}.manifest"));
        let incr_name = if manifest_path.exists() {
            read_active_incr(&manifest_path)?
        } else {
            let name = format!("{appendfilename}.1.incr.aof");
            fs::write(&manifest_path, format!("file {name} seq 1 type i\n"))?;
            name
        };

        let incr_path = aof_dir.join(&incr_name);
        let (existing, valid_len) = read_resp_commands(&incr_path)?;

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&incr_path)?;
        let len = file.metadata()?.len();
        if len > valid_len {
            // Cut the torn command, so new commands do not follow its bytes.
            eprintln!(
                "Truncating {} from {len} to {valid_len} bytes: its last command is incomplete",
                incr_path.display()
            );
            file.set_len(valid_len)?;
        }

        let dirty = Arc::new(AtomicBool::new(false));
        if fsync == AppendFsync::EverySec {
            let file = file.try_clone()?;
            let dirty = Arc::downgrade(&dirty);
            thread::Builder::new()
                .name("aof-fsync".into())
                .spawn(move || fsync_every_second(&file, &dirty))?;
        }

        Ok((Self::new(Box::new(file), fsync, dirty), existing))
    }

    /// A writer that appends to `sink`. With `everysec`, nothing fsyncs
    /// it: only [`setup`](Self::setup) starts that thread.
    #[must_use]
    pub fn with_sink(sink: impl AofSink + 'static, fsync: AppendFsync) -> Self {
        Self::new(Box::new(sink), fsync, Arc::default())
    }

    fn new(file: Box<dyn AofSink>, fsync: AppendFsync, dirty: Arc<AtomicBool>) -> Self {
        AofWriter {
            file: RefCell::new(file),
            pending: RefCell::default(),
            appended: Cell::new(0),
            done: Cell::new(0),
            error: RefCell::default(),
            fsync,
            dirty,
        }
    }

    /// Buffer an already RESP-encoded command, after any bytes not yet
    /// written. Nothing reaches the file until [`flush`](Self::flush), so
    /// a batch of commands costs one write (and one fsync with `always`),
    /// as Redis writes its `aof_buf` once per event loop turn.
    pub fn append(&self, buf: &[u8]) {
        self.pending.borrow_mut().extend_from_slice(buf);
        self.appended.set(self.appended.get() + 1);
    }

    /// How many frames were appended so far: the mark to pass to
    /// [`flush_to`](Self::flush_to) for the frames appended up to now.
    #[must_use]
    pub fn appended(&self) -> u64 {
        self.appended.get()
    }

    /// Write every buffered byte, as [`flush_to`](Self::flush_to) does
    /// for all frames appended so far.
    ///
    /// # Errors
    /// As [`flush_to`](Self::flush_to).
    pub fn flush(&self) -> Result<(), RedisError> {
        self.flush_to(self.appended())
    }

    /// Make the first `mark` frames written, and fsynced when configured,
    /// writing every buffered byte if they are not yet. Call it before
    /// sending the replies of the commands that appended them. With
    /// nothing owed, it does no I/O, even while the AOF is failing: then
    /// only writes and the retry timer pay for retries. Bytes that cannot
    /// be written stay buffered, and are retried by the next flush and by
    /// [`check`](Self::check). After a failed fsync, which leaves nothing
    /// buffered, a frame written but not fsynced is still owed, so the
    /// fsync is retried.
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
            Err(e) if self.fsync == AppendFsync::Always => Err(e),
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
        if pending.is_empty() && pending.capacity() > REUSE_MAX {
            // As Redis frees a large `aof_buf`: one large batch must not
            // keep its memory for good.
            *pending = Vec::new();
        }
        let result = self.finish_write(&mut **file, written, result);
        if result.is_ok() {
            self.done.set(self.appended.get());
        }
        result
    }

    /// Fsync after a write as configured, and record whether the AOF is
    /// writable.
    fn finish_write(
        &self,
        file: &mut dyn AofSink,
        written: usize,
        result: io::Result<()>,
    ) -> Result<(), RedisError> {
        if written > 0 && self.fsync == AppendFsync::EverySec {
            self.dirty.store(true, Ordering::Release);
        }
        // With `always`, an earlier failed fsync is retried even if
        // nothing new was written.
        let result = result.and_then(|()| match self.fsync {
            AppendFsync::Always => file.sync_data(),
            AppendFsync::EverySec | AppendFsync::No => Ok(()),
        });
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
fn strerror(e: &io::Error) -> String {
    let message = e.to_string();
    match message.rfind(" (os error ") {
        Some(end) if e.raw_os_error().is_some() => message[..end].to_string(),
        _ => message,
    }
}

/// Fsync `file` once a second if it was written to, until the writer that
/// owns `dirty` is dropped. Failures are logged and retried, as Redis does.
fn fsync_every_second(file: &File, dirty: &Weak<AtomicBool>) {
    loop {
        thread::sleep(Duration::from_secs(1));
        let Some(dirty) = dirty.upgrade() else {
            return;
        };
        if dirty.swap(false, Ordering::Acquire) {
            if let Err(e) = file.sync_data() {
                dirty.store(true, Ordering::Relaxed);
                eprintln!("AOF fsync failed: {e}");
            }
        }
    }
}

fn read_active_incr(manifest_path: &PathBuf) -> Result<String> {
    let contents = fs::read_to_string(manifest_path)?;
    for line in contents.lines() {
        let tokens: Vec<&str> = line.split_whitespace().collect();
        // file <name> seq <n> type <t>
        if tokens.len() >= 6 && tokens[0] == "file" && tokens[4] == "type" && tokens[5] == "i" {
            return Ok(tokens[1].to_string());
        }
    }
    bail!("no active incremental entry in manifest")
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
    let mut valid = split_requests(&mut buf, &mut commands)?;
    // Any leftover bytes are a malformed frame (reported here) or a truncated one.
    valid += split_requests(&mut buf, &mut commands)?;
    Ok((commands, u64::try_from(valid)?))
}

pub struct AofReplayer {
    store: Rc<Store>,
}

impl AofReplayer {
    #[must_use]
    pub fn new(store: Rc<Store>) -> Self {
        Self { store }
    }

    /// # Errors
    /// Returns an error if any command cannot be dispatched.
    pub fn replay(&self, commands: &[Request]) -> Result<()> {
        // Keys do not expire while loading, as in Redis: the file holds a
        // `DEL` for each key that expired live.
        let mode = self.store.set_expiry_mode(ExpiryMode::Ignore);
        let result = commands
            .iter()
            .try_for_each(|cmd| self.dispatch_write(extract_command(cmd)?, cmd.args()));
        self.store.set_expiry_mode(mode);
        result
    }
}

impl StoreCommands for AofReplayer {
    fn store(&self) -> &Store {
        &self.store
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
        let dirty = Arc::new(AtomicBool::new(true));
        let weak = Arc::downgrade(&dirty);
        let thread = thread::spawn(move || fsync_every_second(&file, &weak));

        wait_until("never fsynced", || !dirty.load(Ordering::Acquire));
        drop(dirty);
        wait_until("thread outlived the writer", || thread.is_finished());
        thread.join().unwrap();
    }
}
