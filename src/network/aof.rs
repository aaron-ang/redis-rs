use std::{
    cell::RefCell,
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    rc::Rc,
};

use anyhow::{bail, Result};
use bytes::{Bytes, BytesMut};

use crate::data::Store;

use super::request::{split_requests, Request};
use super::server::{extract_command, StoreCommands};

pub struct AofWriter {
    file: RefCell<File>,
    fsync_always: bool,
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
        fsync_always: bool,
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

        Ok((
            AofWriter {
                file: RefCell::new(file),
                fsync_always,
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
        if self.fsync_always {
            file.sync_data()?;
        }
        Ok(())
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

/// Executes AOF commands against a `Store` at startup, reconstructing
/// its state from previously persisted write commands.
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
    pub async fn replay(&self, commands: &[Request]) -> Result<()> {
        for cmd in commands {
            self.dispatch_write(extract_command(cmd)?, cmd.args())
                .await?;
        }
        Ok(())
    }
}

impl StoreCommands for AofReplayer {
    fn store(&self) -> &Store {
        &self.store
    }
}
