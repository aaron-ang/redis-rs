//! The numbered databases of one server. What spans them (`FLUSHALL`, `SWAPDB`,
//! snapshots, and the blocked clients and list changes each command leaves) is
//! handled here.

use std::{fs, io, path::Path, rc::Rc};

use anyhow::{ensure, Result};

use crate::config::{self, DEFAULT_DBFILE};

use super::db::{ExpiryMode, ListEffects, Live, Shared, Snapshot, Store};
use super::notify::{Invalidation, Sink, TrackingSink};
use super::rdb::{self, Step};

/// The keys of every database an RDB snapshot holds, and the database its
/// leader's stream is in, if it says.
pub(crate) type Loaded = (rdb::Databases, Option<usize>);

/// An RDB snapshot read a step at a time (see [`Databases::rdb_load`]).
pub(crate) struct RdbLoad<'a, R> {
    loader: rdb::Loader<R>,
    store: &'a Store,
}

impl<R: io::Read> RdbLoad<'_, R> {
    /// Read the next opcode, and the key it starts, if any.
    pub(crate) fn step(&mut self) -> Result<Step> {
        let store = self.store;
        self.loader
            .step(|entry, idle, freq| store.stamp_loaded(entry, idle, freq))
    }

    pub(crate) fn read_bytes(&self) -> u64 {
        self.loader.read_bytes()
    }

    pub(crate) fn used_mem(&self) -> Option<u64> {
        self.loader.used_mem()
    }

    /// Call only once [`step`](Self::step) is done.
    pub(crate) fn finish(self) -> Loaded {
        self.loader.finish()
    }
}

/// Redis' default for its `databases` config.
pub const DEFAULT_DATABASES: usize = 16;

pub struct Databases {
    dbs: Box<[Store]>,
    pub(super) shared: Rc<Shared>,
}

/// See [`Databases::hold_readers`].
pub(crate) struct ReadersHeld<'a>(&'a Shared);

impl Drop for ReadersHeld<'_> {
    fn drop(&mut self) {
        self.0.readers_held.set(false);
    }
}

impl Default for Databases {
    fn default() -> Self {
        Self::new(DEFAULT_DATABASES)
    }
}

impl Databases {
    /// # Panics
    /// If `count` is zero.
    #[must_use]
    pub fn new(count: usize) -> Self {
        assert!(count > 0, "a server has at least one database");
        let shared = Rc::new(Shared::default());
        let dbs = (0..count)
            .map(|index| Store::in_server(index, &shared))
            .collect();
        Self { dbs, shared }
    }

    /// A missing file loads as empty. A `leader` drops the keys that had
    /// expired; a replica keeps them until its leader's `DEL`.
    ///
    /// # Errors
    /// If the file cannot be read or parsed, or holds a database past the last
    /// one.
    pub fn from_path(
        dir: Option<&Path>,
        dbfilename: Option<&str>,
        count: usize,
        leader: bool,
    ) -> Result<Rc<Self>> {
        let dbs = Self::new(count);
        let dir = dir.map_or_else(config::default_dir, Path::to_path_buf);
        let path = dir.join(dbfilename.unwrap_or(DEFAULT_DBFILE));
        dbs.load_file(&path, leader)?;
        Ok(Rc::new(dbs))
    }

    /// As [`from_path`](Self::from_path).
    pub(crate) fn load_file(&self, path: &Path, leader: bool) -> Result<()> {
        let file = match fs::File::open(path) {
            Ok(file) => Some(file),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => {
                return Err(anyhow::Error::new(e)
                    .context(format!("Opening the RDB file {}", path.display())));
            }
        };
        if let Some(file) = file {
            let loaded = self.load(io::BufReader::new(file))?.0;
            self.install_file(loaded, leader)?;
        }
        Ok(())
    }

    /// Start reading an RDB snapshot a step at a time, so the caller can serve
    /// clients between steps, then install it.
    pub(crate) fn rdb_load<R: io::Read>(&self, r: R) -> Result<RdbLoad<'_, R>> {
        Ok(RdbLoad {
            loader: rdb::Loader::new(r)?,
            store: self.db(0),
        })
    }

    /// Install an RDB file read at startup; a `leader` drops the keys that had
    /// expired. Not signalled as a flush, as Redis' startup load empties
    /// nothing, though clients may track keys meanwhile.
    pub(crate) fn install_file(&self, mut loaded: rdb::Databases, leader: bool) -> Result<()> {
        if leader {
            let now = Store::clock_ms().get();
            for entries in loaded.values_mut() {
                entries.retain(|_, entry| !entry.is_expired(now));
            }
        }
        self.replace(loaded)
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.dbs.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.dbs.is_empty()
    }

    /// # Panics
    /// If there is no such database; check indexes from clients with
    /// [`Databases::get`].
    #[must_use]
    pub fn db(&self, index: usize) -> &Store {
        &self.dbs[index]
    }

    #[must_use]
    pub fn get(&self, index: usize) -> Option<&Store> {
        self.dbs.get(index)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Store> {
        self.dbs.iter()
    }

    /// Replace every database with those of an RDB file; one the file lacks is
    /// emptied. Returns the database the leader's stream is in after it. A file
    /// can name one past the last while holding no keys there; that is ignored,
    /// as Redis' replica fails to select it and stays where it was.
    ///
    /// # Errors
    /// If the RDB cannot be parsed, or holds a database past the last one; the
    /// databases are then unchanged.
    pub fn load_rdb(&self, rdb: &[u8]) -> Result<Option<usize>> {
        let loaded = self.load(rdb)?;
        self.install_rdb(loaded)
    }

    /// Install the base of an AOF read at startup, not signalled as a flush, as
    /// in [`install_file`](Self::install_file).
    pub(crate) fn install_base(&self, loaded: Loaded) -> Result<()> {
        self.replace_loaded(loaded)?;
        self.serve_blocked_lists();
        Ok(())
    }

    /// Install a snapshot as [`load_rdb`](Self::load_rdb) does.
    pub(crate) fn install_rdb(&self, loaded: Loaded) -> Result<Option<usize>> {
        let stream_db = self.replace_loaded(loaded)?;
        // TODO(#12): a `BLPOP` that blocked on a writable replica is served here by a later full
        // sync even if `replica-read-only` was set back to yes, where Redis re-runs the woken
        // command through `processCommand` and replies READONLY. This load path also skips
        // `propagate_pending`, so the replica's pop is not written to its AOF. Not yet reproduced.
        self.signal_replaced();
        self.serve_blocked_lists();
        Ok(stream_db)
    }

    /// As [`install_rdb`](Self::install_rdb), but the readers blocked on keys
    /// it loads are only signalled, for the caller to serve once its command,
    /// or the whole transaction, has run. Nor is it signalled as a flush:
    /// `DEBUG LOADAOF`, which uses it, flushed first.
    pub(crate) fn install_flushed(&self, loaded: Loaded) -> Result<Option<usize>> {
        self.replace_loaded(loaded)
    }

    fn replace_loaded(&self, (dbs, stream_db): Loaded) -> Result<Option<usize>> {
        self.replace(dbs)?;
        if let Some(db) = stream_db.filter(|&db| db >= self.len()) {
            eprintln!("Snapshot stream is in database {db}, past the last one: ignored");
        }
        Ok(stream_db.filter(|&db| db < self.len()))
    }

    /// Add the keys of an RDB file to the databases, for `DEBUG RELOAD`. With
    /// `merge`, a key in both takes the loaded value. A `leader` drops the keys
    /// that had expired. Blocked readers are only signalled, for the caller to
    /// serve once its command, or the whole transaction, has run.
    ///
    /// # Errors
    /// If the RDB holds a database past the last one, or, without `merge`, a
    /// key a database holds already. A duplicate key leaves the databases
    /// before its own loaded, where Redis stops the server.
    pub(crate) fn reload(
        &self,
        mut loaded: rdb::Databases,
        merge: bool,
        leader: bool,
    ) -> Result<()> {
        if let Some((&last, _)) = loaded.last_key_value() {
            ensure!(
                last < self.len(),
                "RDB holds database {last}, but there are only {}",
                self.len()
            );
        }
        if leader {
            let now = Store::clock_ms().get();
            for entries in loaded.values_mut() {
                entries.retain(|_, entry| !entry.is_expired(now));
            }
        }
        for (index, entries) in loaded {
            if !entries.is_empty() {
                self.db(index).merge_entries(entries, merge)?;
            }
        }
        Ok(())
    }

    fn load(&self, r: impl io::Read) -> Result<Loaded> {
        let store = self.db(0);
        rdb::load_dbs(r, |entry, idle, freq| store.stamp_loaded(entry, idle, freq))
    }

    fn replace(&self, mut loaded: rdb::Databases) -> Result<()> {
        if let Some((&last, _)) = loaded.last_key_value() {
            ensure!(
                last < self.len(),
                "RDB holds database {last}, but there are only {}",
                self.len()
            );
        }
        self.forget_replica_keys();
        for db in self.iter() {
            db.replace_entries(loaded.remove(&db.index()).unwrap_or_default());
        }
        Ok(())
    }

    /// Redis empties the data before it loads, and signals that as a flush.
    fn signal_replaced(&self) {
        self.shared.notifier.invalidate(Invalidation::Flushed);
    }

    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            dbs: self
                .iter()
                .map(|db| (db.index(), db.snapshot_entries()))
                .collect(),
            stream_db: None,
            usage: self.db(0).usage(),
            compress: self.shared.rdb_compression.get(),
            _live: Live::new(),
        }
    }

    /// Returns the old mode.
    #[allow(clippy::must_use_candidate)]
    pub fn set_expiry_mode(&self, mode: ExpiryMode) -> ExpiryMode {
        self.shared.expiry_mode.replace(mode)
    }

    #[must_use]
    pub fn expiry_mode(&self) -> ExpiryMode {
        self.shared.expiry_mode.get()
    }

    pub fn expire_idmp(&self, now_ms: u64) {
        for db in self.iter() {
            db.expire_idmp(now_ms);
        }
    }

    #[must_use]
    pub fn has_pending(&self) -> bool {
        !self.shared.pending.borrow().is_empty()
    }

    /// In the order they were first listed.
    fn pending(&self) -> Vec<usize> {
        self.shared.pending.borrow().clone()
    }

    /// Keep each woken `XREAD` from running its read again until the guard
    /// drops, while an AOF replays between the times clients are served, so
    /// none reads half the dataset. The command that loads serves them once it
    /// ends.
    pub(crate) fn hold_readers(&self) -> ReadersHeld<'_> {
        self.shared.readers_held.set(true);
        ReadersHeld(&self.shared)
    }

    pub fn serve_blocked_lists(&self) {
        for index in self.pending() {
            self.db(index).serve_blocked_lists();
        }
    }

    pub fn refuse_blocked_lists(&self) {
        for index in self.pending() {
            self.db(index).refuse_blocked_lists();
        }
    }

    /// By database, in the order each first had any (see
    /// [`Store::take_list_effects`]).
    #[must_use]
    pub fn take_list_effects(&self) -> Vec<(usize, ListEffects)> {
        if self.shared.pending.borrow().is_empty() {
            return Vec::new();
        }
        let pending = std::mem::take(&mut *self.shared.pending.borrow_mut());
        let mut taken = Vec::new();
        let mut kept = Vec::new();
        for index in pending {
            let (effects, still) = self.db(index).take_pending();
            if !effects.is_empty() {
                taken.push((index, effects));
            }
            if still {
                kept.push(index);
            }
        }
        // Databases listed while taking stay behind those kept.
        let mut shared = self.shared.pending.borrow_mut();
        kept.append(&mut shared);
        *shared = kept;
        taken
    }

    #[must_use]
    pub fn list_effects_taken(&self) -> bool {
        self.iter().all(Store::list_effects_taken)
    }

    /// Across databases (see [`Store::only_returns_pending`]).
    #[must_use]
    pub fn only_returns_pending(&self) -> bool {
        let mut returned = false;
        for index in self.pending() {
            let (served, db_returned) = self.db(index).pending_serves_and_returns();
            if served {
                return false;
            }
            returned |= db_returned;
        }
        returned
    }

    /// Returns whether any database woke a reader (see
    /// [`Store::end_leader_command`]).
    #[must_use]
    pub fn end_leader_command(&self) -> bool {
        let mut woke = false;
        for index in self.pending() {
            woke |= self.db(index).end_leader_command();
        }
        woke
    }

    pub fn flush(&self, lazy: bool) {
        self.forget_replica_keys();
        for db in self.iter() {
            db.empty_and_free(lazy);
        }
        // Once, as Redis signals one flush for all of them.
        self.shared.notifier.invalidate(Invalidation::Flushed);
    }

    pub fn swap(&self, a: usize, b: usize) {
        self.db(a).swap_with(self.db(b));
        // One change, even swapping a database with itself, as in Redis.
        self.db(a).dirtied(1);
    }

    pub fn set_notify_sink(&self, sink: Sink) {
        self.shared.notifier.set_sink(sink);
    }

    pub fn set_tracking_sink(&self, sink: TrackingSink) {
        self.shared.notifier.set_tracking_sink(sink);
    }

    #[must_use]
    pub fn rdb_compression(&self) -> bool {
        self.shared.rdb_compression.get()
    }

    pub fn set_rdb_compression(&self, on: bool) {
        self.shared.rdb_compression.set(on);
    }

    #[must_use]
    pub fn expired_keys(&self) -> u64 {
        self.shared.expired_keys.get()
    }

    pub fn reset_expired_keys(&self) {
        self.shared.expired_keys.set(0);
    }

    #[must_use]
    pub fn dirty(&self) -> u64 {
        self.shared.dirty.get()
    }

    /// For changes made outside a command, as by a replica's diskless load,
    /// which nothing saved.
    pub fn dirtied(&self, n: usize) {
        self.db(0).dirtied(n);
    }

    /// A save that began after `saved` changes has ended: only later ones still
    /// count.
    pub fn saved(&self, saved: u64) {
        let dirty = &self.shared.dirty;
        dirty.set(dirty.get().saturating_sub(saved));
    }

    /// For each database holding keys: its index, its number of keys, and the
    /// number of those with an expiry.
    #[must_use]
    pub fn keyspace(&self) -> Vec<(usize, usize, usize)> {
        self.iter()
            .filter_map(|db| {
                let (keys, expires) = db.keyspace_counts();
                (keys > 0).then_some((db.index(), keys, expires))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;

    #[test]
    fn rdb_round_trip_keeps_every_database() {
        let dbs = Databases::new(4);
        dbs.db(0).set(b"a", b"0".as_slice().into(), None);
        dbs.db(3).set(b"b", b"3".as_slice().into(), None);
        let rdb = dbs
            .snapshot()
            .in_stream_db(3)
            .into_rdb(&AtomicBool::new(false))
            .unwrap();

        let loaded = Databases::new(4);
        loaded.db(1).set(b"gone", b"x".as_slice().into(), None);
        assert_eq!(loaded.load_rdb(&rdb).unwrap(), Some(3));
        assert_eq!(loaded.db(0).keys(b"*"), ["a"]);
        assert_eq!(loaded.db(1).db_size(), 0);
        assert_eq!(loaded.db(3).keys(b"*"), ["b"]);
        assert_eq!(loaded.keyspace(), [(0, 1, 0), (3, 1, 0)]);
    }

    /// A replica keeps them, as do a `FULLRESYNC` snapshot and an AOF preamble,
    /// which `load_rdb` loads.
    #[test]
    fn a_leader_drops_keys_that_expired_before_it_loaded_them() {
        let past = Some(std::time::SystemTime::now() - std::time::Duration::from_secs(1));
        let later = Some(std::time::SystemTime::now() + std::time::Duration::from_secs(60));
        let dbs = Databases::new(4);
        for db in [0, 3] {
            let db = dbs.db(db);
            db.set(b"gone", b"x".as_slice().into(), past);
            db.set(b"later", b"x".as_slice().into(), later);
            db.set(b"kept", b"x".as_slice().into(), None);
        }
        let rdb = dbs.snapshot().into_rdb(&AtomicBool::new(false)).unwrap();
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("dump.rdb"), &rdb).unwrap();
        let sizes = |dbs: &Databases| [0, 3].map(|db| dbs.db(db).db_size());

        let from_path =
            |leader| Databases::from_path(Some(dir.path()), Some("dump.rdb"), 4, leader).unwrap();
        assert_eq!(sizes(&from_path(true)), [2, 2]);
        assert_eq!(sizes(&from_path(false)), [3, 3]);

        let loaded = Databases::new(4);
        loaded.load_rdb(&rdb).unwrap();
        assert_eq!(sizes(&loaded), [3, 3]);
    }

    /// A file that cannot be looked up, here as its directory is a file, is an
    /// error.
    #[test]
    fn only_a_missing_rdb_file_starts_empty() {
        let dir = tempfile::tempdir().unwrap();
        let empty = Databases::from_path(Some(dir.path()), Some("dump.rdb"), 1, true).unwrap();
        assert_eq!(empty.db(0).db_size(), 0);

        let file = dir.path().join("file");
        fs::write(&file, b"").unwrap();
        let err = Databases::from_path(Some(&file), Some("dump.rdb"), 1, true)
            .err()
            .expect("an RDB under a file is an error");
        assert!(format!("{err:#}").contains("dump.rdb"), "{err:#}");
    }

    #[test]
    fn rdb_with_a_database_past_the_last_is_refused() {
        let dbs = Databases::new(4);
        dbs.db(3).set(b"b", b"3".as_slice().into(), None);
        let rdb = dbs.snapshot().into_rdb(&AtomicBool::new(false)).unwrap();

        let fewer = Databases::new(2);
        fewer.db(0).set(b"kept", b"x".as_slice().into(), None);
        assert!(fewer.load_rdb(&rdb).is_err());
        assert_eq!(fewer.db(0).keys(b"*"), ["kept"]);
    }

    #[test]
    fn a_stream_database_past_the_last_is_ignored() {
        let dbs = Databases::new(4);
        dbs.db(0).set(b"a", b"0".as_slice().into(), None);
        let rdb = dbs
            .snapshot()
            .in_stream_db(3)
            .into_rdb(&AtomicBool::new(false))
            .unwrap();

        let fewer = Databases::new(2);
        assert_eq!(fewer.load_rdb(&rdb).unwrap(), None);
        assert_eq!(fewer.db(0).keys(b"*"), ["a"]);
    }

    #[test]
    fn swap_and_flush() {
        let dbs = Databases::new(3);
        dbs.db(0).set(b"a", b"0".as_slice().into(), None);
        dbs.swap(0, 2);
        assert_eq!(dbs.db(0).db_size(), 0);
        assert_eq!(dbs.db(2).keys(b"*"), ["a"]);
        dbs.db(1).set(b"b", b"1".as_slice().into(), None);
        dbs.flush(false);
        assert_eq!(dbs.keyspace(), []);
    }

    #[test]
    fn list_effects_come_by_database() {
        let dbs = Databases::new(3);
        dbs.set_expiry_mode(ExpiryMode::Drop);
        let past = std::time::SystemTime::now() - std::time::Duration::from_secs(1);
        dbs.db(2).set(b"x", b"1".as_slice().into(), Some(past));
        dbs.db(1).set(b"y", b"1".as_slice().into(), Some(past));
        assert_eq!(dbs.db(2).exists(&[b"x"]), 0);
        assert_eq!(dbs.db(1).exists(&[b"y"]), 0);
        let taken = dbs.take_list_effects();
        let order: Vec<usize> = taken.iter().map(|(db, _)| *db).collect();
        assert_eq!(order, [2, 1]);
        assert!(dbs.take_list_effects().is_empty());
    }
}
