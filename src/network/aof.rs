use std::{
    cell::RefCell,
    fs::{self, File, OpenOptions},
    io::Write,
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

pub struct AofWriter {
    file: RefCell<File>,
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

        Ok((
            AofWriter {
                file: RefCell::new(file),
                fsync,
                dirty,
            },
            existing,
        ))
    }

    /// Append an already RESP-encoded command, fsyncing when configured.
    ///
    /// # Errors
    /// Returns an error if the write or fsync fails.
    pub fn append(&self, buf: &[u8]) -> Result<()> {
        let mut file = self.file.borrow_mut();
        file.write_all(buf)?;
        match self.fsync {
            AppendFsync::Always => file.sync_data()?,
            AppendFsync::EverySec => self.dirty.store(true, Ordering::Release),
            AppendFsync::No => {}
        }
        Ok(())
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
