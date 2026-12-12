//! Loading a dataset while clients are served, as Redis' `server.loading`:
//! the RDB file or the AOF at startup, or the snapshot of a replica's full
//! sync. The load yields every `loading-process-events-interval-bytes`
//! it reads, as Redis' `rdbLoadProgressCallback` processes events, and
//! commands without the `loading` flag are refused with `-LOADING`
//! meanwhile. An asynchronous load, as Redis' `server.async_loading`,
//! keeps serving the dataset it will replace. `DEBUG RELOAD` and `DEBUG
//! LOADAOF` load the same way, as Redis' `rdbLoad` and
//! `loadAppendOnlyFiles` do for them.

use std::cell::{Cell, RefCell};
use std::fs::{self, File};
use std::io::{self, BufReader, Read};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use tokio::sync::Notify;

use super::aof::Replayed;
use super::info::Info;
use super::{appendonly, AofReplayer, AofWriter, Request};
use crate::config::Config;
use crate::data::{Loaded, Step};

/// Whether a dataset is loading, and how far it has got, as Redis'
/// `loading_*` fields.
#[derive(Default)]
pub struct Loading {
    state: Cell<State>,
    /// When the load started, in seconds since 1970.
    start_time: Cell<u64>,
    /// The bytes it loads, if known, or 0.
    total_bytes: Cell<u64>,
    /// The bytes loaded so far.
    loaded_bytes: Cell<u64>,
    /// The `used-mem` the snapshot records, once read, or 0.
    rdb_used_mem: Cell<u64>,
    /// Whether the load serves clients between its steps. One that a
    /// transaction runs does not, so no other client runs inside it.
    yields: Cell<bool>,
    /// The client whose command runs the load, if one does, which is not
    /// closed until it ends, as Redis' `protectClient`.
    owner: Cell<Option<u64>>,
    /// Notified once a load ends.
    ended: Notify,
    /// Held by a test to hold each load up at each step that serves
    /// clients, until it is free (see [`hold`](Loading::hold)).
    hold: RefCell<Option<Arc<Mutex<()>>>>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum State {
    #[default]
    Idle,
    /// Refusing commands without the `loading` flag.
    Loading,
    /// Serving the old dataset, refusing only `no_async_loading`
    /// commands.
    Async,
}

/// Ends the load it was given for once dropped, as Redis' `stopLoading`,
/// whether it succeeded or not.
#[must_use = "the load ends once this is dropped"]
pub(crate) struct LoadingGuard(Rc<Loading>);

impl Drop for LoadingGuard {
    fn drop(&mut self) {
        self.0.state.set(State::Idle);
        self.0.owner.set(None);
        self.0.ended.notify_waiters();
    }
}

/// How often a load held by a test checks whether it is free.
const HOLD_CHECK: Duration = Duration::from_millis(1);

impl Loading {
    /// Start a load of `total_bytes`, or 0 if not known, asynchronous if
    /// `asynchronous`, as Redis' `startLoading`, until the guard returned
    /// is dropped.
    pub(crate) fn start(self: &Rc<Self>, total_bytes: u64, asynchronous: bool) -> LoadingGuard {
        debug_assert!(!self.active(), "loads do not nest");
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        self.state.set(if asynchronous {
            State::Async
        } else {
            State::Loading
        });
        self.start_time.set(now.as_secs());
        self.total_bytes.set(total_bytes);
        self.loaded_bytes.set(0);
        self.rdb_used_mem.set(0);
        self.yields.set(true);
        self.owner.set(None);
        LoadingGuard(Rc::clone(self))
    }

    /// Start a load as [`start`](Self::start) does, run by the command of
    /// the client `owner`, serving no client between its steps if not
    /// `yields`, as a load a transaction runs.
    pub(crate) fn start_for(
        self: &Rc<Self>,
        owner: u64,
        total_bytes: u64,
        yields: bool,
    ) -> LoadingGuard {
        let guard = self.start(total_bytes, false);
        self.yields.set(yields);
        self.owner.set(Some(owner));
        guard
    }

    /// Have each load from now on wait at each step that serves clients
    /// until `hold` is free, so tests can see a load in progress.
    pub fn hold(&self, hold: Arc<Mutex<()>>) {
        self.hold.replace(Some(hold));
    }

    /// Serve other clients, as Redis' `processEventsWhileBlocked`, unless
    /// the load serves none; then wait while a test holds the load.
    async fn serve_clients(&self) {
        if !self.yields.get() {
            return;
        }
        tokio::task::yield_now().await;
        let hold = self.hold.borrow().clone();
        if let Some(hold) = hold {
            while hold.try_lock().is_err() {
                tokio::time::sleep(HOLD_CHECK).await;
            }
        }
    }

    /// Complete once no load is in progress, at once if none is.
    pub(crate) async fn until_idle(&self) {
        self.until(|| !self.active()).await;
    }

    /// Complete once no load that the command of the client `id` runs is
    /// in progress, at once if none is.
    pub(crate) async fn until_released(&self, id: u64) {
        self.until(|| !self.active() || self.owner.get() != Some(id))
            .await;
    }

    async fn until(&self, done: impl Fn() -> bool) {
        loop {
            let ended = self.ended.notified();
            if done() {
                return;
            }
            ended.await;
        }
    }

    /// Whether a dataset is loading, asynchronously or not: Redis'
    /// `server.loading`, during which no cron job runs.
    #[must_use]
    pub fn active(&self) -> bool {
        self.state.get() != State::Idle
    }

    /// Whether commands without the `loading` flag are refused: Redis'
    /// `server.loading && !server.async_loading`.
    #[must_use]
    pub fn refuses(&self) -> bool {
        self.state.get() == State::Loading
    }

    /// Whether the load is asynchronous: Redis' `server.async_loading`.
    #[must_use]
    pub fn is_async(&self) -> bool {
        self.state.get() == State::Async
    }

    /// Note `bytes` loaded so far, as Redis' `loadingAbsProgress`.
    pub(crate) fn progress(&self, bytes: u64) {
        self.loaded_bytes.set(bytes);
    }

    /// The `INFO` persistence fields Redis shows first.
    pub(super) fn info_state(&self, info: &mut Info) {
        info.field("loading", u8::from(self.refuses()));
        info.field("async_loading", u8::from(self.is_async()));
    }

    /// The `INFO` persistence fields Redis shows last, while loading, as
    /// its `genRedisInfoString` computes them.
    #[allow(clippy::cast_precision_loss)]
    pub(super) fn info_progress(&self, info: &mut Info) {
        if !self.active() {
            return;
        }
        let (total, loaded, used_mem) = (
            self.total_bytes.get(),
            self.loaded_bytes.get(),
            self.rdb_used_mem.get(),
        );
        // Signed, as Redis' `off_t`.
        let as_signed = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
        let (mut perc, mut remaining) = (0.0, 1);
        if total != 0 {
            perc = loaded as f64 / total as f64 * 100.0;
            remaining = as_signed(total) - as_signed(loaded);
        } else if used_mem != 0 {
            // `used-mem` is only a rough guess at the snapshot's size.
            perc = (loaded as f64 / used_mem as f64 * 100.0).min(99.99);
            remaining = (as_signed(used_mem) - as_signed(loaded)).max(1);
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let elapsed = as_signed(now) - as_signed(self.start_time.get());
        let eta = if elapsed == 0 {
            1
        } else {
            elapsed.saturating_mul(remaining) / as_signed(loaded).saturating_add(1)
        };
        info.field("loading_start_time", self.start_time.get());
        info.field("loading_total_bytes", total);
        info.field("loading_rdb_used_mem", used_mem);
        info.field("loading_loaded_bytes", loaded);
        info.field("loading_loaded_perc", format!("{perc:.2}"));
        info.field("loading_eta_seconds", eta);
    }
}

/// Read the RDB snapshot `r` holds, its first byte `offset` bytes into
/// the load, under the load `config.loading` has started. Between keys,
/// once each `loading-process-events-interval-bytes` read, note the
/// progress, call `between` and yield, so clients are served, unless the
/// load serves none, as Redis' `rdbLoadProgressCallback` does; after each
/// key, wait as `key-load-delay` says. The snapshot is returned, for the
/// caller to install. Unlike Redis, which yields within a key too, a key
/// is read whole.
///
/// # Errors
/// Returns an error if the snapshot cannot be read or parsed.
pub(crate) async fn read_rdb<R: Read>(
    config: &Config,
    r: R,
    offset: u64,
    mut between: impl FnMut(),
) -> Result<Loaded> {
    let loading = &config.loading;
    let mut load = config.dbs.rdb_load(r)?;
    loop {
        let before = offset + load.read_bytes();
        // TODO(#10): progress is noted, and a replica's keepalive newline sent (`between`), only
        // between keys, so none goes out while one large key is parsed. Redis'
        // `rdbLoadProgressCallback` also runs inside a key's load.
        let step = load.step()?;
        if step == Step::Done {
            break;
        }
        if let Some(used_mem) = load.used_mem() {
            loading.rdb_used_mem.set(used_mem);
        }
        if step == Step::Key {
            key_load_delay(config.live.key_load_delay());
        }
        let after = offset + load.read_bytes();
        if crossed(before, after, config) {
            loading.progress(before);
            between();
            loading.serve_clients().await;
        }
    }
    loading.progress(offset + load.read_bytes());
    Ok(load.finish())
}

/// Whether going from `before` bytes loaded to `after` passes a multiple
/// of `loading-process-events-interval-bytes`, as Redis'
/// `rdbLoadProgressCallback` checks.
pub(crate) fn crossed(before: u64, after: u64, config: &Config) -> bool {
    let interval = config.live.loading_process_events_interval_bytes().max(1);
    after / interval > before / interval
}

/// Wait as Redis' `debugDelay(key_load_delay)` does: `usec`
/// microseconds, or, if negative, one microsecond once in `-usec` times
/// on average. It blocks the thread, as Redis' `usleep` does.
fn key_load_delay(usec: i32) {
    use std::hash::BuildHasher;
    let usec = u64::try_from(usec).unwrap_or_else(|_| {
        // Each `std` hasher state has keys of its own, which make the
        // hashes of the same value differ unpredictably.
        let random = std::hash::RandomState::new().hash_one(0u8);
        u64::from(random.is_multiple_of(u64::from(usec.unsigned_abs())))
    });
    if usec > 0 {
        std::thread::sleep(Duration::from_micros(usec));
    }
}

/// The AOF commands replayed between yields, as Redis' `loadSingleAppendOnlyFile`
/// processes events before each 1024 commands, from the first on.
const AOF_COMMANDS_PER_YIELD: usize = 1024;

/// Load the dataset at startup, as Redis' `loadDataFromDisk`: the AOF if it
/// is on, which alone holds the dataset then, or else the RDB file, if
/// there is one. Clients are served meanwhile, refused with `-LOADING`
/// but for the commands flagged `loading`. Called once [`serve`] has
/// been spawned, which binds the Unix socket before it first yields, as
/// the TCP listener was bound before.
///
/// [`serve`]: super::serve
///
/// # Errors
/// Returns an error if the dataset cannot be read or parsed, or the AOF
/// cannot be set up.
pub async fn load_at_startup(config: &Config) -> Result<()> {
    // For `serve` to bind the Unix socket first.
    tokio::task::yield_now().await;
    if config.aof.enabled() {
        load_aof(config).await
    } else {
        load_rdb_file(config).await
    }
}

/// Load the RDB file at startup, if there is one. A leader drops the
/// keys that had expired, as Redis' `rdbLoad` does on a master.
async fn load_rdb_file(config: &Config) -> Result<()> {
    let path = config.dir.join(&config.dbfilename);
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(
                anyhow::Error::new(e).context(format!("Opening the RDB file {}", path.display()))
            );
        }
    };
    let total = file.metadata().map_or(0, |meta| meta.len());
    let loading = config.loading.start(total, false);
    let (dbs, _) = read_rdb(config, BufReader::new(file), 0, || {}).await?;
    config.dbs.install_file(dbs, config.replicaof.is_none())?;
    drop(loading);
    // As Redis applies an `appendonly` set while it loaded.
    appendonly::apply_deferred(config, false);
    Ok(())
}

/// Set the AOF up and load it at startup: its base, then its commands,
/// once each [`AOF_COMMANDS_PER_YIELD`] of which clients are served.
async fn load_aof(config: &Config) -> Result<()> {
    let (writer, existing) = AofWriter::setup(
        &config.dir,
        &config.appenddirname,
        &config.appendfilename,
        config.live.appendfsync(),
    )?;
    let base = writer.base_path()?;
    let base_len = base
        .as_ref()
        .and_then(|base| fs::metadata(base).ok())
        .map_or(0, |meta| meta.len());
    let loading = config.loading.start(base_len + aof_len(&existing), false);
    if let Some(base) = base {
        let file = File::open(&base)
            .with_context(|| format!("Opening the AOF base {}", base.display()))?;
        let loaded = read_rdb(config, BufReader::new(file), 0, || {}).await?;
        config.dbs.install_base(loaded)?;
    }
    let replayer = AofReplayer::new(Rc::clone(&config.dbs));
    let outcome = replay_aof(config, &replayer, &existing, base_len).await?;
    config.commandstats.loaded(&outcome);
    drop(loading);
    // The AOF reaches the offsets of the stream, for `WAITAOF` and `FACK`,
    // as `serve` has an AOF set before it starts do.
    let hub = Rc::clone(&config.replication);
    writer.track_offset(move || hub.offset());
    config.aof.set_writer(Some(Rc::new(writer)));
    // As Redis applies an `appendonly` set while it loaded.
    appendonly::apply_deferred(config, false);
    Ok(())
}

/// Replay the AOF's `commands`, the first `offset` bytes into the load
/// `config.loading` has started, with `replayer`, and return what failed.
/// Before each [`AOF_COMMANDS_PER_YIELD`] of them, from the first on,
/// note the progress and serve clients, unless the load serves none, as
/// Redis' `loadSingleAppendOnlyFile` does; after each, wait as
/// `key-load-delay` says.
///
/// # Errors
/// Returns an error if a command cannot be dispatched.
pub(crate) async fn replay_aof(
    config: &Config,
    replayer: &AofReplayer,
    commands: &[Request],
    offset: u64,
) -> Result<Replayed> {
    let mut outcome = Replayed::default();
    let mut loaded = offset;
    let _held = config.dbs.hold_readers();
    for chunk in commands.chunks(AOF_COMMANDS_PER_YIELD) {
        config.loading.progress(loaded);
        config.loading.serve_clients().await;
        for command in chunk {
            replayer.replay_into(std::slice::from_ref(command), &mut outcome)?;
            key_load_delay(config.live.key_load_delay());
        }
        loaded += aof_len(chunk);
    }
    config.loading.progress(loaded);
    Ok(outcome)
}

/// The bytes `commands` of an AOF take.
pub(crate) fn aof_len(commands: &[Request]) -> u64 {
    commands
        .iter()
        .map(|command| command.raw().len() as u64)
        .sum()
}
