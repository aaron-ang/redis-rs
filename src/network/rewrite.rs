//! AOF rewrites, as Redis' `BGREWRITEAOF` and the automatic rewrites of
//! its `serverCron`.

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use anyhow::{bail, Result};
use tokio::task::AbortHandle;

use crate::config::Config;

use super::aof::{rewrite_without_aof, RestartedAof, RewriteCancelled};
use super::info::Info;
use super::server::propagate_pending;

/// After this many rewrites in a row fail, as Redis'
/// `AOF_REWRITE_LIMITE_THRESHOLD`, automatic and scheduled ones wait
/// longer between tries.
const LIMIT_THRESHOLD: u32 = 3;

/// The longest wait, in minutes, between such tries, as Redis'
/// `AOF_REWRITE_LIMITE_MAX_MINUTES`.
const LIMIT_MAX_MINUTES: u64 = 60;

/// The state and statistics of AOF rewrites, for `INFO`.
pub struct Rewrites {
    /// When the rewrite in progress began, if one is.
    started: Cell<Option<Instant>>,
    /// Whether a rewrite waits to start, as Redis'
    /// `aof_rewrite_scheduled`: for a snapshot or transaction to end, for
    /// a stale AOF to restart, or for the wait after repeated failures.
    scheduled: Cell<bool>,
    /// Rewrites started, as Redis' `stat_aof_rewrites`.
    count: Cell<u64>,
    /// Rewrites failed in a row, as Redis'
    /// `stat_aofrw_consecutive_failures`.
    failures: Cell<u32>,
    /// Whether the last rewrite failed: `aof_last_bgrewrite_status`.
    last_failed: Cell<bool>,
    /// How long the last rewrite took, in seconds, or -1 before any.
    last_secs: Cell<i64>,
    /// The minutes the last limited try waited, doubled for each next.
    delay_minutes: Cell<u64>,
    /// When the next limited try may run, once one has been put off.
    next_try: Cell<Option<Instant>>,
    /// Set to cancel the rewrite in progress with the AOF off, which no
    /// writer cancels (see [`cancel`](Self::cancel)); a new one for each.
    cancelled: RefCell<Arc<AtomicBool>>,
}

impl Default for Rewrites {
    fn default() -> Self {
        Rewrites {
            started: Cell::new(None),
            scheduled: Cell::new(false),
            count: Cell::new(0),
            failures: Cell::new(0),
            last_failed: Cell::new(false),
            last_secs: Cell::new(-1),
            delay_minutes: Cell::new(0),
            next_try: Cell::new(None),
            cancelled: RefCell::default(),
        }
    }
}

impl Rewrites {
    /// Count rewrites, and failures in a row, from zero again, as `CONFIG
    /// RESETSTAT` does with Redis' `stat_aof_rewrites` and
    /// `stat_aofrw_consecutive_failures`.
    pub fn reset_stats(&self) {
        self.count.set(0);
        self.failures.set(0);
    }

    /// Whether a rewrite started by this module runs.
    fn running(&self) -> bool {
        self.started.get().is_some()
    }

    /// Record a rewrite that began, returning the flag that cancels it.
    fn begin(&self) -> Arc<AtomicBool> {
        self.started.set(Some(Instant::now()));
        self.scheduled.set(false);
        self.count.set(self.count.get() + 1);
        let cancelled = Arc::new(AtomicBool::new(false));
        self.cancelled.replace(Arc::clone(&cancelled));
        cancelled
    }

    /// Stop a rewrite with the AOF off before it names its files, as
    /// Redis' `SHUTDOWN` kills its AOF child whether or not the AOF is on.
    /// One with the AOF on is cancelled through its writer instead.
    /// Return whether one was running.
    pub(crate) fn cancel(&self) -> bool {
        if self.running() {
            self.cancelled.borrow().store(true, Ordering::Relaxed);
        }
        self.running()
    }

    /// Have a rewrite start once nothing holds it back, as Redis sets
    /// `aof_rewrite_scheduled`.
    pub(super) fn schedule(&self) {
        self.scheduled.set(true);
    }

    /// Forget a scheduled rewrite, as Redis' `stopAppendOnly` does.
    pub(super) fn unschedule(&self) {
        self.scheduled.set(false);
    }

    /// Whether a rewrite is scheduled.
    pub(super) fn scheduled(&self) -> bool {
        self.scheduled.get()
    }

    /// Start the tries of a rewrite asked for afresh, as Redis clears
    /// `stat_aofrw_consecutive_failures` for one.
    pub(super) fn retry_afresh(&self) {
        self.failures.set(0);
    }

    /// Record a rewrite that could not start.
    fn not_started(&self) {
        self.last_failed.set(true);
        self.failures.set(self.failures.get() + 1);
    }

    /// Record how a rewrite ended. One cancelled on purpose, as Redis'
    /// child killed with `SIGUSR1`, counts as neither success nor failure.
    fn finish<T>(&self, result: &Result<T>) {
        if let Some(started) = self.started.take() {
            let secs = started.elapsed().as_secs();
            self.last_secs.set(i64::try_from(secs).unwrap_or(i64::MAX));
        }
        match result {
            Err(e) if e.is::<RewriteCancelled>() => println!("Background AOF rewrite cancelled"),
            Ok(_) => {
                println!("Background AOF rewrite finished successfully");
                self.last_failed.set(false);
                self.failures.set(0);
            }
            Err(e) => {
                eprintln!("Background AOF rewrite failed: {e:#}");
                self.not_started();
            }
        }
    }

    /// Whether automatic and scheduled rewrites must wait after failing
    /// too often, as Redis' `aofRewriteLimited`: once a try is put off,
    /// the next waits 1 minute, then twice as long each time, up to an
    /// hour. Each call that finds no wait set starts one.
    fn limited(&self) -> bool {
        if self.failures.get() < LIMIT_THRESHOLD {
            self.delay_minutes.set(0);
            self.next_try.set(None);
            return false;
        }
        if let Some(next) = self.next_try.get() {
            if Instant::now() < next {
                return true;
            }
            self.next_try.set(None);
            return false;
        }
        let minutes = match self.delay_minutes.get() {
            0 => 1,
            minutes => (minutes * 2).min(LIMIT_MAX_MINUTES),
        };
        self.delay_minutes.set(minutes);
        self.next_try
            .set(Some(Instant::now() + Duration::from_secs(minutes * 60)));
        eprintln!(
            "Background AOF rewrite has repeatedly failed and triggered the limit, \
             will retry in {minutes} minutes"
        );
        true
    }
}

/// Whether a rewrite started here runs, which a pending `BACKUP` may take
/// as its own with the AOF on, as Redis' takes an AOF child.
pub(super) fn running(config: &Config) -> bool {
    config.aof_rewrites.running()
}

/// Whether a rewrite runs: one started here, or a replica's restart of
/// its AOF after a full resync, which is one in Redis, or one of an AOF
/// turned off since, which has yet to end. Each stands for Redis' AOF
/// child, which a `BGSAVE` waits for.
pub(super) fn in_progress(config: &Config) -> bool {
    config.aof_rewrites.running() || config.aof.restarting()
}

/// Whether a rewrite must wait: while a snapshot for replicas is encoded,
/// or a `BGSAVE` runs, as Redis waits for its RDB child, or while the AOF
/// holds a dataset a full resync replaced, which only a restart from the
/// new one replaces.
pub(super) fn must_wait(config: &Config) -> bool {
    config.replication.saving()
        || config.persistence.bgsave_in_progress()
        || config.role.aof_stale()
}

/// `BGREWRITEAOF`, as Redis' `bgrewriteaofCommand`, returning its reply.
/// Inside a transaction, the rewrite waits for it to end.
///
/// # Errors
/// Returns the error to reply with if a rewrite is in progress, or one
/// cannot start.
pub(super) fn bgrewriteaof(config: &Config, in_exec: bool) -> Result<&'static str> {
    // As Redis: a `BACKUP` in progress puts it off until it ends, even
    // while a rewrite runs.
    if config.backup.in_progress() {
        config.aof_rewrites.scheduled.set(true);
        config.aof_rewrites.failures.set(0);
        return Ok("Background append only file rewriting scheduled");
    }
    if in_progress(config) {
        bail!("ERR Background append only file rewriting already in progress");
    }
    if in_exec || must_wait(config) {
        config.aof_rewrites.scheduled.set(true);
        // As Redis: a rewrite asked for starts its tries afresh.
        config.aof_rewrites.failures.set(0);
        return Ok("Background append only file rewriting scheduled");
    }
    if let Err(e) = start(config) {
        eprintln!("Cannot start the background AOF rewrite: {e:#}");
        bail!(
            "ERR Can't execute an AOF background rewriting. \
             Please check the server logs for more information."
        );
    }
    Ok("Background append only file rewriting started")
}

/// Start a rewrite from the dataset as of now. It ends on a task of its
/// own once the base is written off the command thread.
///
/// # Errors
/// Returns an error if the rewrite cannot begin; it counts as failed,
/// unless a `BACKUP` holds rewrites back.
pub(super) fn start(config: &Config) -> Result<()> {
    // It would replace the base a backup waits for, or the incr file it
    // pins, as Redis' `rewriteAppendOnlyFileBackground` refuses.
    if config.backup.holds_rewrites() {
        bail!("a BACKUP in progress holds AOF rewrites back");
    }
    let rewrites = Rc::clone(&config.aof_rewrites);
    // Changes not yet propagated, as an element a cancelled `BLPOP` put
    // back, are in the snapshot, so they must not follow it in the new
    // incr file too.
    propagate_pending(config);
    let snapshot = config.dbs.snapshot();
    if let Some(aof) = config.aof.writer() {
        // An AOF turned on while the server runs holds no base yet: its
        // first rewrite is a restart, which writes the dataset as one, as
        // Redis' rewrite in `AOF_WAIT_REWRITE`.
        let first = aof.awaits_base();
        let rewrite = if first {
            aof.begin_restart(snapshot)
        } else {
            aof.begin_rewrite(snapshot)
        };
        let rewrite = rewrite.inspect_err(|_| {
            // As Redis, whose temporary incr file failing to open marks
            // the rewrite failed without counting it among failures in a
            // row.
            if first {
                rewrites.last_failed.set(true);
            } else {
                rewrites.not_started();
            }
        })?;
        rewrites.begin();
        let config = config.clone();
        tokio::task::spawn_local(async move {
            let written = run_blocking(move || rewrite.run()).await;
            aof.finish_restart(&written);
            rewrites.finish(&written);
            // As Redis: a first rewrite that failed is tried again while
            // `appendonly` asks for this AOF, but not for one a `BACKUP`
            // turned on, which fails instead.
            let current = config
                .aof
                .writer()
                .is_some_and(|now| Rc::ptr_eq(&now, &aof));
            let cancelled = written
                .as_ref()
                .is_err_and(anyhow::Error::is::<RewriteCancelled>);
            if first && written.is_err() && !cancelled && current && config.aof.enabled() {
                rewrites.schedule();
            }
            // That of an AOF turned off or on since is not the one a
            // backup snapshots, as Redis has killed it.
            if !current {
                return;
            }
            // As Redis' rewrite child: one cancelled was killed by
            // `SIGUSR1`, and any other failure exits with an error.
            let failed = written.as_ref().err().map(|_| {
                if cancelled {
                    "child terminated by signal 10"
                } else {
                    "child exited with code 1"
                }
            });
            config.backup.snapshot_done(&config, failed);
        });
    } else {
        let dir = config.dir.clone();
        let dirname = config.appenddirname.clone();
        let filename = config.appendfilename.clone();
        let cancelled = rewrites.begin();
        tokio::task::spawn_local(async move {
            let written = run_blocking(move || {
                rewrite_without_aof(&dir, &dirname, &filename, snapshot, cancelled)
            })
            .await;
            rewrites.finish(&written);
        });
    }
    println!("Background append only file rewriting started");
    Ok(())
}

/// Run `write` on a blocking thread.
async fn run_blocking(
    write: impl FnOnce() -> Result<RestartedAof> + Send + 'static,
) -> Result<RestartedAof> {
    match tokio::task::spawn_blocking(write).await {
        Ok(written) => written,
        Err(e) => Err(e.into()),
    }
}

/// Run [`cron`] at Redis' default `hz`, until the returned task is
/// aborted.
pub(super) fn spawn_cron(config: Config) -> AbortHandle {
    tokio::task::spawn_local(async move {
        let mut ticks = tokio::time::interval(Duration::from_millis(100));
        loop {
            ticks.tick().await;
            cron(&config);
        }
    })
    .abort_handle()
}

/// As Redis' `serverCron`: start a scheduled rewrite once nothing holds
/// it back, or, with the AOF on, an automatic one once the AOF grew by
/// `auto-aof-rewrite-percentage` since the last rewrite, past
/// `auto-aof-rewrite-min-size`.
pub(super) fn cron(config: &Config) {
    // Nor once a `SHUTDOWN` succeeded: the AOF has had its final flush.
    // Nor while a dataset loads, as Redis' `serverCron` does not run then.
    if config.shutdown.exiting() || config.loading.active() {
        return;
    }
    config.backup.cron(config);
    // Nor while a `BACKUP` is open, which puts every other rewrite off.
    if in_progress(config) || must_wait(config) || config.backup.in_progress() {
        return;
    }
    let rewrites = &config.aof_rewrites;
    if rewrites.scheduled.get() {
        if !rewrites.limited() {
            if let Err(e) = start(config) {
                eprintln!("Cannot start the scheduled AOF rewrite: {e:#}");
            }
        }
        return;
    }
    let Some(aof) = config.aof.writer() else {
        return;
    };
    let percentage = u64::from(config.live.auto_aof_rewrite_percentage());
    let (size, base) = aof.sizes();
    if percentage == 0 || size <= config.live.auto_aof_rewrite_min_size() {
        return;
    }
    let growth = (size * 100 / base.max(1)).saturating_sub(100);
    if growth >= percentage && !rewrites.limited() {
        println!("Starting automatic rewriting of AOF on {growth}% growth");
        if let Err(e) = start(config) {
            eprintln!("Cannot start the automatic AOF rewrite: {e:#}");
        }
    }
}

/// The `aof_*` fields of Redis' `INFO` persistence section, and
/// `backup_in_progress`. Those of the AOF's size follow only with the AOF
/// on.
pub(super) fn info(config: &Config, info: &mut Info) {
    let rewrites = &config.aof_rewrites;
    let aof = config.aof.writer();
    let aof = aof.as_deref();
    let current = rewrites.started.get().map_or(-1, |started| {
        i64::try_from(started.elapsed().as_secs()).unwrap_or(i64::MAX)
    });
    let status = |failed: bool| if failed { "err" } else { "ok" };
    // TODO(#12): during the startup AOF load this shows 0, because `loading::load_aof` sets the
    // writer only once the load ends. Redis shows 1, since its `aof_state` is ON before it loads.
    info.field("aof_enabled", u8::from(aof.is_some()));
    info.field("aof_rewrite_in_progress", u8::from(in_progress(config)));
    info.field("aof_rewrite_scheduled", u8::from(rewrites.scheduled.get()));
    info.field("aof_last_rewrite_time_sec", rewrites.last_secs.get());
    info.field("aof_current_rewrite_time_sec", current);
    info.field(
        "aof_last_bgrewrite_status",
        status(rewrites.last_failed.get()),
    );
    info.field("aof_rewrites", rewrites.count.get());
    info.field("aof_rewrites_consecutive_failures", rewrites.failures.get());
    info.field(
        "aof_last_write_status",
        status(aof.is_some_and(super::aof::AofWriter::write_failing)),
    );
    info.field("aof_last_cow_size", 0);
    info.field("backup_in_progress", u8::from(config.backup.in_progress()));
    // As Redis: only while `appendonly` asks for the AOF, not for one a
    // `BACKUP` writes.
    if let Some(aof) = aof.filter(|_| config.aof.enabled()) {
        let (size, base) = aof.sizes();
        info.field("aof_current_size", size);
        info.field("aof_base_size", base);
        info.field("aof_pending_rewrite", u8::from(rewrites.scheduled.get()));
        info.field("aof_buffer_length", aof.buffer_len());
        info.field("aof_pending_bio_fsync", 0);
        info.field("aof_delayed_fsync", 0);
    }
}

#[cfg(test)]
mod tests {
    use anyhow::anyhow;

    use super::*;

    /// A cancelled rewrite leaves the failure record as it was, while a
    /// failed one adds to it and a finished one clears it.
    #[test]
    fn a_cancelled_rewrite_counts_as_neither_success_nor_failure() {
        let rewrites = Rewrites::default();
        rewrites.finish(&Err::<(), _>(anyhow!("disk full")));
        assert!(rewrites.last_failed.get());
        assert_eq!(rewrites.failures.get(), 1);
        rewrites.finish(&Err::<(), _>(RewriteCancelled.into()));
        assert!(rewrites.last_failed.get());
        assert_eq!(rewrites.failures.get(), 1);
        rewrites.finish(&Ok(()));
        assert!(!rewrites.last_failed.get());
        assert_eq!(rewrites.failures.get(), 0);
    }
}
