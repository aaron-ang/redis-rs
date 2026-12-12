//! Whether the AOF is on, and turning it on and off while the server
//! runs, as Redis' `startAppendOnly` and `stopAppendOnly` do for `CONFIG
//! SET appendonly` and for a `BACKUP` taken with `appendonly no`.
//!
//! Turned on, the AOF starts with no file: a restart writes the dataset
//! as its base, then names it and the incr file the writes made meanwhile
//! went to, as Redis' first rewrite does in `AOF_WAIT_REWRITE`. Turned
//! off, what it holds is flushed and fsynced, and its files are left for
//! a later start.

use std::{
    cell::{Cell, RefCell},
    rc::{Rc, Weak},
    sync::{Arc, Mutex},
};

use anyhow::Result;

use crate::config::Config;

use super::aof::AofWriter;
use super::rewrite;

/// Whether the AOF is on, and its writer while it is. Every clone of the
/// config shares it, so a change reaches every client at once.
#[derive(Default)]
pub struct AppendOnly {
    /// `appendonly`, as Redis' `aof_enabled`: whether the user asked for
    /// the AOF. A `BACKUP` taken without it writes one for its own use.
    enabled: Cell<bool>,
    /// The writer of the AOF while it is on, as Redis' `aof_state` is not
    /// `AOF_OFF`.
    writer: RefCell<Option<Rc<AofWriter>>>,
    /// Writers turned off while a rewrite or restart of theirs still ran,
    /// until it ends, which a new one waits for: both would name files in
    /// the same manifest.
    retired: RefCell<Vec<Weak<AofWriter>>>,
    /// Held by a test to hold up the restarts of each writer turned on
    /// while the server runs (see [`AofWriter::with_restart_held`]).
    restart_hold: RefCell<Option<Arc<Mutex<()>>>>,
}

impl AppendOnly {
    /// The writer of the AOF, while it is on.
    #[must_use]
    pub fn writer(&self) -> Option<Rc<AofWriter>> {
        self.writer.borrow().clone()
    }

    /// Whether the AOF is on: asked for, or written for a `BACKUP`.
    #[must_use]
    pub fn is_on(&self) -> bool {
        self.writer.borrow().is_some()
    }

    /// Whether `appendonly` is `yes`.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled.get()
    }

    /// Set `appendonly` without starting or stopping anything, as the
    /// command line does before the server starts.
    pub fn set_enabled(&self, on: bool) {
        self.enabled.set(on);
    }

    /// Turn the AOF on with `writer`, or off with `None`, as `appendonly`
    /// says at startup, without the restart a runtime start makes.
    pub fn set(&self, writer: Option<Rc<AofWriter>>) {
        self.enabled.set(writer.is_some());
        self.writer.replace(writer);
    }

    /// Have each writer turned on from now on hold up its restarts and
    /// rewrites until `hold` is free, so tests can write while one runs.
    pub fn hold_restarts(&self, hold: Arc<Mutex<()>>) {
        self.restart_hold.replace(Some(hold));
    }

    /// Whether a restart or rewrite of the writer, or of one turned off
    /// before it ended, is still in progress.
    pub(super) fn restarting(&self) -> bool {
        let busy = |aof: &AofWriter| aof.restarting() || aof.rewriting();
        self.retired
            .borrow_mut()
            .retain(|aof| aof.upgrade().is_some_and(|aof| busy(&aof)));
        !self.retired.borrow().is_empty() || self.writer.borrow().as_deref().is_some_and(busy)
    }

    /// Complete once no restart or rewrite of the writer, or of one turned
    /// off before it ended, is in progress, as Redis has killed its AOF
    /// child by the time it restarts the AOF after a full resync. One that
    /// began meanwhile, as that of an AOF turned off and on again, is
    /// waited for too.
    pub(super) async fn until_idle(&self) {
        while self.restarting() {
            let writers: Vec<Rc<AofWriter>> = self
                .retired
                .borrow()
                .iter()
                .filter_map(Weak::upgrade)
                .chain(self.writer())
                .collect();
            for aof in writers {
                aof.until_rewritten().await;
            }
        }
    }
}

/// As Redis' `updateAppendonly`: turn the AOF on or off as `CONFIG SET
/// appendonly` asks, `in_exec` inside a transaction. A value that does
/// not change does nothing, as Redis applies none. Turning on the AOF a
/// `BACKUP` writes keeps it once the backup ends.
///
/// # Errors
/// Returns Redis' reason if the AOF cannot be turned on; `appendonly`
/// then stays `no`.
pub(crate) fn set(config: &Config, on: bool, in_exec: bool) -> Result<(), &'static str> {
    let aof = &config.aof;
    if on == aof.enabled() {
        return Ok(());
    }
    aof.enabled.set(on);
    if on && !aof.is_on() {
        if let Err(e) = start(config, in_exec) {
            eprintln!(
                "Redis needs to enable the AOF but can't trigger a background AOF rewrite \
                 operation: {e:#}"
            );
            aof.enabled.set(false);
            return Err("Unable to turn on AOF. Check server logs.");
        }
    } else if !on {
        stop(config);
    }
    Ok(())
}

/// Turn the AOF on, as Redis' `startAppendOnly`: its first restart begins
/// now, unless a save, another rewrite or the transaction `in_exec` holds
/// it back, when it is scheduled. A rewrite of the AOF while it was off
/// is cancelled first; the new one starts once it ends, where Redis kills
/// its child and starts at once.
///
/// # Errors
/// Returns an error, with the AOF still off, if its directory cannot be
/// made ready or its first restart cannot begin.
pub(super) fn start(config: &Config, in_exec: bool) -> Result<()> {
    let writer = AofWriter::awaiting_base(
        &config.dir,
        &config.appenddirname,
        &config.appendfilename,
        config.live.appendfsync(),
    )?;
    let writer = match config.aof.restart_hold.borrow().clone() {
        Some(hold) => writer.with_restart_held(hold),
        None => writer,
    };
    // As serve does for the AOF of startup, for `WAITAOF` and `FACK`.
    let hub = Rc::clone(&config.replication);
    writer.track_offset(move || hub.offset());
    config.aof.writer.replace(Some(Rc::new(writer)));
    let rewrites = &config.aof_rewrites;
    let cancelled = rewrites.cancel();
    if cancelled {
        println!(
            "AOF was enabled but there is already an AOF rewriting in background. \
             Stopping background AOF and starting a rewrite now."
        );
    }
    if cancelled || rewrite::in_progress(config) || rewrite::must_wait(config) {
        if !cancelled {
            println!(
                "AOF was enabled but there is already another background operation. \
                 An AOF background was scheduled to start when possible."
            );
        }
        rewrites.schedule();
    } else if in_exec {
        println!(
            "AOF was enabled during a transaction. \
             An AOF background was scheduled to start when possible."
        );
        rewrites.schedule();
    } else if let Err(e) = rewrite::start(config) {
        config.aof.writer.replace(None);
        return Err(e);
    }
    Ok(())
}

/// Turn the AOF off, as Redis' `stopAppendOnly`: what it holds is
/// flushed and fsynced, a rewrite or restart of it is cancelled, as is
/// a scheduled one, and a `BACKUP` in progress, whose incr file stops
/// growing, fails. `appendonly` is left as it is.
pub(super) fn stop(config: &Config) {
    let Some(writer) = config.aof.writer.replace(None) else {
        return;
    };
    if let Err(e) = writer.flush_and_sync() {
        eprintln!("Fail to fsync the AOF file: {e}");
    }
    writer.cancel_rewrite();
    writer.cancel_restart();
    config.aof.retired.borrow_mut().push(Rc::downgrade(&writer));
    config.aof_rewrites.unschedule();
    // The dataset it held no longer matters with no AOF.
    config.role.set_aof_stale(false);
    config.backup.fail(config, "appendonly is stopped");
}
