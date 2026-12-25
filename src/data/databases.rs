//! The numbered databases of one server, as Redis' `server.db` array. Each
//! is a [`Store`]; a client works in the one it selected. What spans them
//! (`FLUSHALL`, `SWAPDB`, snapshots, and the blocked clients and list
//! changes each command leaves) is handled here.

use std::{fs, io, path::Path, rc::Rc};

use anyhow::{ensure, Result};

use crate::config::{self, DEFAULT_DBFILE};

use super::db::{ExpiryMode, ListEffects, Live, Shared, Snapshot, Store};
use super::notify::{Invalidation, Sink, TrackingSink};
use super::rdb::{self, Step};

/// The keys of every database an RDB snapshot holds, and the database its
/// leader's stream is in, if it says (see [`rdb::load_dbs`]).
pub(crate) type Loaded = (rdb::Databases, Option<usize>);

/// An RDB snapshot read a step at a time (see [`Databases::rdb_load`]),
/// each key's eviction clock stamped as [`Databases::load_rdb`] stamps it.
pub(crate) struct RdbLoad<'a, R> {
    loader: rdb::Loader<R>,
    store: &'a Store,
}

impl<R: io::Read> RdbLoad<'_, R> {
    /// Read the next opcode, and the key it starts, if any.
    ///
    /// # Errors
    /// As [`Databases::load_rdb`].
    pub(crate) fn step(&mut self) -> Result<Step> {
        let store = self.store;
        self.loader
            .step(|entry, idle, freq| store.stamp_loaded(entry, idle, freq))
    }

    /// The bytes read so far.
    pub(crate) fn read_bytes(&self) -> u64 {
        self.loader.read_bytes()
    }

    /// The `used-mem` the snapshot records, once read.
    pub(crate) fn used_mem(&self) -> Option<u64> {
        self.loader.used_mem()
    }

    /// What was read, once [`step`](Self::step) is done.
    pub(crate) fn finish(self) -> Loaded {
        self.loader.finish()
    }
}

/// The number of databases Redis has by default (its `databases` config).
pub const DEFAULT_DATABASES: usize = 16;

/// The databases of one server.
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
    /// `count` empty databases.
    ///
    /// # Panics
    /// Panics if `count` is zero.
    #[must_use]
    pub fn new(count: usize) -> Self {
        assert!(count > 0, "a server has at least one database");
        let shared = Rc::new(Shared::default());
        let dbs = (0..count)
            .map(|index| Store::in_server(index, &shared))
            .collect();
        Self { dbs, shared }
    }

    /// `count` databases holding the RDB file at `dir/dbfilename`, if
    /// there is one, with the defaults `SAVE` writes to for either left
    /// out. A `leader` drops the keys that had expired, as Redis'
    /// `rdbLoad` does on a master; a replica keeps them until its leader's
    /// `DEL`.
    ///
    /// # Errors
    /// Returns an error if the file cannot be read or parsed, or holds a
    /// database past the last one.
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

    /// Load the RDB file at `path`, if there is one, as
    /// [`from_path`](Self::from_path) does.
    ///
    /// # Errors
    /// Returns an error if the file cannot be read or parsed, or holds a
    /// database past the last one.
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

    /// Start reading the RDB snapshot `r` holds a step at a time, for the
    /// caller to serve clients between steps, then to install it with
    /// [`install_file`](Self::install_file) or
    /// [`install_rdb`](Self::install_rdb).
    ///
    /// # Errors
    /// Returns an error if its header cannot be read or is not RDB's.
    pub(crate) fn rdb_load<R: io::Read>(&self, r: R) -> Result<RdbLoad<'_, R>> {
        Ok(RdbLoad {
            loader: rdb::Loader::new(r)?,
            store: self.db(0),
        })
    }

    /// Replace every database with those of an RDB file read at startup,
    /// as [`from_path`](Self::from_path) loads it: a `leader` drops the
    /// keys that had expired. Not signalled as a flush, as Redis' startup
    /// load empties nothing, though clients may track keys meanwhile.
    ///
    /// # Errors
    /// Returns an error if it holds a database past the last one.
    pub(crate) fn install_file(&self, mut loaded: rdb::Databases, leader: bool) -> Result<()> {
        if leader {
            let now = Store::clock_ms().get();
            for entries in loaded.values_mut() {
                entries.retain(|_, entry| !entry.is_expired(now));
            }
        }
        self.replace(loaded)
    }

    /// The number of databases.
    #[must_use]
    pub fn len(&self) -> usize {
        self.dbs.len()
    }

    /// Always false: a server has at least one database.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.dbs.is_empty()
    }

    /// Database `index`.
    ///
    /// # Panics
    /// Panics if there is no such database; callers check indexes from
    /// clients with [`Databases::get`].
    #[must_use]
    pub fn db(&self, index: usize) -> &Store {
        &self.dbs[index]
    }

    /// Database `index`, if there is one.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<&Store> {
        self.dbs.get(index)
    }

    /// Every database, by index.
    pub fn iter(&self) -> impl Iterator<Item = &Store> {
        self.dbs.iter()
    }

    /// Replace every database with those of an RDB file, as a replica does
    /// on a full resync; a database the file lacks is emptied. Returns the
    /// database the leader's stream is in after it, if the file says and
    /// this server has it. A file can name a database past the last one
    /// while holding no keys there; as Redis' replica fails to select it
    /// and stays where it was, that stream database is ignored.
    ///
    /// # Errors
    /// Returns an error if the RDB cannot be parsed, or holds a database
    /// past the last one, as Redis refuses to load it; the databases are
    /// then unchanged.
    pub fn load_rdb(&self, rdb: &[u8]) -> Result<Option<usize>> {
        let loaded = self.load(rdb)?;
        self.install_rdb(loaded)
    }

    /// Install the base of an AOF read at startup with
    /// [`rdb_load`](Self::rdb_load), not signalled as a flush, as
    /// [`install_file`](Self::install_file).
    ///
    /// # Errors
    /// As [`Databases::load_rdb`].
    pub(crate) fn install_base(&self, loaded: Loaded) -> Result<()> {
        self.replace_loaded(loaded)?;
        self.serve_blocked_lists();
        Ok(())
    }

    /// Install a snapshot read with [`rdb_load`](Self::rdb_load) as
    /// [`load_rdb`](Self::load_rdb) does.
    ///
    /// # Errors
    /// As [`Databases::load_rdb`].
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

    /// Install a snapshot read with [`rdb_load`](Self::rdb_load) as
    /// [`load_rdb`](Self::load_rdb) does, but the readers blocked on keys
    /// it loads are only signalled, for the caller to serve once its
    /// command, or the whole transaction, has run, as `DEBUG LOADAOF`
    /// does. Nor is the replacement signalled as a flush: `DEBUG LOADAOF`
    /// flushed first.
    ///
    /// # Errors
    /// As [`Databases::load_rdb`].
    pub(crate) fn install_flushed(&self, loaded: Loaded) -> Result<Option<usize>> {
        self.replace_loaded(loaded)
    }

    /// Replace every database with `loaded`.
    fn replace_loaded(&self, (dbs, stream_db): Loaded) -> Result<Option<usize>> {
        self.replace(dbs)?;
        if let Some(db) = stream_db.filter(|&db| db >= self.len()) {
            eprintln!("Snapshot stream is in database {db}, past the last one: ignored");
        }
        Ok(stream_db.filter(|&db| db < self.len()))
    }

    /// Add the keys of an RDB file read with [`rdb_load`](Self::rdb_load)
    /// to the databases, as `DEBUG RELOAD` does with Redis' `rdbLoad`, the
    /// databases emptied first unless `NOFLUSH`: with a key in both taking
    /// the loaded value if `merge`. A `leader` drops the keys that had
    /// expired, as on startup. Readers blocked on keys it loads are only
    /// signalled, for the caller to serve once its command, or the whole
    /// transaction, has run.
    ///
    /// # Errors
    /// Returns an error if the RDB holds a database past the last one, or,
    /// without `merge`, a key a database holds already. A duplicate key
    /// leaves the databases before its own loaded, where Redis stops the
    /// server.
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

    /// Read an RDB snapshot (see [`rdb::load_dbs`]), each key's eviction
    /// clock stamped from what it saved, under the policy now set, as
    /// Redis' `rdbLoad` does.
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

    /// Signal a replacement as a flush, as Redis empties the data before
    /// it loads, and signals that.
    fn signal_replaced(&self) {
        self.shared.notifier.invalidate(Invalidation::Flushed);
    }

    /// Every database as it is now, as a leader sends on a full resync
    /// (see [`Store::snapshot`]).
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

    /// Set how every database treats expired keys, returning the old mode.
    #[allow(clippy::must_use_candidate)]
    pub fn set_expiry_mode(&self, mode: ExpiryMode) -> ExpiryMode {
        self.shared.expiry_mode.replace(mode)
    }

    /// How every database treats expired keys.
    #[must_use]
    pub fn expiry_mode(&self) -> ExpiryMode {
        self.shared.expiry_mode.get()
    }

    /// Drop expired IDMP IIDs in every database (see
    /// [`Store::expire_idmp`]).
    pub fn expire_idmp(&self, now_ms: u64) {
        for db in self.iter() {
            db.expire_idmp(now_ms);
        }
    }

    #[must_use]
    pub fn has_pending(&self) -> bool {
        !self.shared.pending.borrow().is_empty()
    }

    /// The databases that may have something pending, in the order they
    /// were first listed.
    fn pending(&self) -> Vec<usize> {
        self.shared.pending.borrow().clone()
    }

    /// Keep each woken `XREAD` from running its read again until the
    /// guard drops, while an AOF replays into the databases between the
    /// times it serves clients, so none reads half the dataset: the
    /// command that loads serves them once it ends.
    pub(crate) fn hold_readers(&self) -> ReadersHeld<'_> {
        self.shared.readers_held.set(true);
        ReadersHeld(&self.shared)
    }

    /// Serve the `BLPOP`s blocked on lists made ready in any database (see
    /// [`Store::serve_blocked_lists`]).
    pub fn serve_blocked_lists(&self) {
        for index in self.pending() {
            self.db(index).serve_blocked_lists();
        }
    }

    /// Refuse the `BLPOP`s blocked on lists made ready in any database (see
    /// [`Store::refuse_blocked_lists`]).
    pub fn refuse_blocked_lists(&self) {
        for index in self.pending() {
            self.db(index).refuse_blocked_lists();
        }
    }

    /// The list changes and expiry `DEL`s of every database since the last
    /// call, by database, in the order each first had any (see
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

    /// Whether the list changes and expired keys' `DEL`s of every database
    /// have been taken (see
    /// [`Store::list_effects_taken`]).
    #[must_use]
    pub fn list_effects_taken(&self) -> bool {
        self.iter().all(Store::list_effects_taken)
    }

    /// Whether the list changes not yet taken, in every database, put
    /// elements back and served no waiter (see
    /// [`Store::only_returns_pending`]).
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

    /// End a command of the leader in every database it signalled (see
    /// [`Store::end_leader_command`]).
    #[must_use]
    pub fn end_leader_command(&self) -> bool {
        let mut woke = false;
        for index in self.pending() {
            woke |= self.db(index).end_leader_command();
        }
        woke
    }

    /// `FLUSHALL`: empty every database, freeing the keys in the
    /// background if `lazy`.
    pub fn flush(&self, lazy: bool) {
        self.forget_replica_keys();
        for db in self.iter() {
            db.empty_and_free(lazy);
        }
        // Once, as Redis signals one flush for all of them.
        self.shared.notifier.invalidate(Invalidation::Flushed);
    }

    /// `SWAPDB`: swap the keys of databases `a` and `b` (see
    /// [`Store::swap_with`]).
    pub fn swap(&self, a: usize, b: usize) {
        self.db(a).swap_with(self.db(b));
        // One change, even swapping a database with itself, as in Redis.
        self.db(a).dirtied(1);
    }

    /// Send keyspace notifications to `sink`, which publishes those of the
    /// classes turned on.
    pub fn set_notify_sink(&self, sink: Sink) {
        self.shared.notifier.set_sink(sink);
    }

    /// Tell `sink` of each change to the keys clients may cache.
    pub fn set_tracking_sink(&self, sink: TrackingSink) {
        self.shared.notifier.set_tracking_sink(sink);
    }

    /// Whether snapshots and `DUMP` payloads LZF-compress their strings,
    /// as Redis' `rdbcompression`.
    #[must_use]
    pub fn rdb_compression(&self) -> bool {
        self.shared.rdb_compression.get()
    }

    pub fn set_rdb_compression(&self, on: bool) {
        self.shared.rdb_compression.set(on);
    }

    /// How many keys expired and were dropped, lazily or by the active
    /// expire cycle, as Redis' `stat_expiredkeys`.
    #[must_use]
    pub fn expired_keys(&self) -> u64 {
        self.shared.expired_keys.get()
    }

    /// Count expired keys from zero again, as `CONFIG RESETSTAT` does.
    pub fn reset_expired_keys(&self) {
        self.shared.expired_keys.set(0);
    }

    /// Changes to the keyspace since the last save, Redis'
    /// `rdb_changes_since_last_save` (see [`Store::dirtied`]).
    #[must_use]
    pub fn dirty(&self) -> u64 {
        self.shared.dirty.get()
    }

    /// Count `n` changes made outside a command, as a replica's diskless
    /// load does, which nothing saved.
    pub fn dirtied(&self, n: usize) {
        self.db(0).dirtied(n);
    }

    /// A save of the dataset as it was after `saved` changes ended: only
    /// changes made since count, as Redis subtracts `dirty_before_bgsave`.
    pub fn saved(&self, saved: u64) {
        let dirty = &self.shared.dirty;
        dirty.set(dirty.get().saturating_sub(saved));
    }

    /// For each database holding keys, its index, its number of keys, and
    /// the number of those with an expiry, as `INFO keyspace` reports.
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

    /// As Redis' `rdbLoad` on a master, a leader starting from an RDB file
    /// drops the keys that had expired, in every database. A replica keeps
    /// them, as do a `FULLRESYNC` snapshot and an AOF preamble, which
    /// `load_rdb` loads.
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

    /// Only a missing RDB file starts the server empty. One that cannot be
    /// looked up, here as its directory is a file, is an error.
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
