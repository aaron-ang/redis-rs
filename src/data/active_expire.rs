//! What the active expire cycle does in one database, as the body of the
//! loop in Redis' `activeExpireCycle`: sample keys with an expiry, drop
//! those that have expired, and keep the average TTL of the rest. The cycle
//! itself, which picks the databases and keeps to its time limit, and the
//! `DEL`s it sends, are the server's (see `network::active_expire`).

use super::db::{Key, Store};

/// Most index entries one sample walks past per key it wants, as Redis
/// scans at most twenty buckets per key in `activeExpireCycle`.
const SHARDS_PER_KEY: usize = 20;

/// What one sample of a database's keys with an expiry found.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExpireSample {
    /// Keys with an expiry looked at.
    pub sampled: usize,
    /// Of those, the ones dropped because they had expired.
    pub expired: usize,
    /// The sum of the TTLs, in milliseconds, of those that had not.
    pub ttl_sum: u64,
    /// How many had not.
    pub ttl_samples: usize,
    /// Whether the scan of the database's keys with an expiry reached its
    /// end, so the cycle moves on to the next database.
    pub done: bool,
}

impl Store {
    /// How many keys may have an expiry here, as Redis' `kvstoreSize` of
    /// `db->expires`, though it may count some that no longer have one
    /// until a sample passes them.
    #[must_use]
    pub fn volatile_count(&self) -> usize {
        self.entries.borrow().volatile_len()
    }

    /// Visit the keys with an expiry from `cursor` on, with their expiry in
    /// Unix milliseconds, until `count` were seen or the scan reached the
    /// end of a run of its order. Returns the cursor to resume from, 0 once
    /// done, as `SCAN` does. A cursor of its own lets each user, such as
    /// the active expire cycle or eviction, walk the keys at its own pace.
    pub fn scan_volatile(
        &self,
        cursor: u64,
        count: usize,
        mut visit: impl FnMut(&[u8], u64),
    ) -> u64 {
        self.entries
            .borrow_mut()
            .scan_volatile(cursor, count, 1, |key, entry| {
                if let Some(expiry) = entry.expiry {
                    visit(key, expiry.get());
                }
            })
    }

    /// Look at up to `num` keys with an expiry, from where the last sample
    /// of this database stopped, as one pass of the loop in Redis'
    /// `activeExpireCycle`. Each that has expired at `now`, in Unix
    /// milliseconds, is dropped, and `on_expired` is called with it right
    /// after, for the server to send its `DEL`. As in Redis'
    /// `activeExpireCycleTryExpire`, a key expires once `now` reaches its
    /// expiry, where a lookup waits for `now` to pass it.
    ///
    /// Only a leader whose expiry is not held drops keys
    /// (`ExpiryMode::Drop`); the caller checks that first.
    pub fn sample_expired(
        &self,
        num: usize,
        now: u64,
        mut on_expired: impl FnMut(&[u8]),
    ) -> ExpireSample {
        let mut sample = ExpireSample::default();
        let mut shards = 0;
        let mut seen: Vec<(Key, u64)> = Vec::new();
        while sample.sampled < num && shards < num * SHARDS_PER_KEY {
            seen.clear();
            let cursor = {
                let mut entries = self.entries.borrow_mut();
                let from = entries.expires_cursor;
                let next = entries.scan_volatile(from, num - sample.sampled, 1, |key, entry| {
                    if let Some(expiry) = entry.expiry {
                        seen.push((key.clone(), expiry.get()));
                    }
                });
                entries.expires_cursor = next;
                next
            };
            for (key, expiry) in &seen {
                if now >= *expiry {
                    self.drop_expired(key);
                    on_expired(key);
                    sample.expired += 1;
                } else {
                    // Expiries reach `i64::MAX` ms, so a few such TTLs
                    // overflow.
                    sample.ttl_sum = sample.ttl_sum.saturating_add(*expiry - now);
                    sample.ttl_samples += 1;
                }
                sample.sampled += 1;
            }
            if cursor == 0 {
                sample.done = true;
                break;
            }
            shards += 1;
        }
        sample
    }

    /// Drop `key`, which the active expire cycle, or a replica's own (see
    /// [`Databases::expire_replica_keys`]), found expired.
    ///
    /// [`Databases::expire_replica_keys`]: super::Databases::expire_replica_keys
    pub(super) fn drop_expired(&self, key: &[u8]) {
        let entry = self.entries.borrow_mut().remove(key);
        if let Some(entry) = entry {
            self.free_value(entry.value);
            self.forget_expired(key);
        }
    }

    /// The running average TTL of the keys with an expiry, in milliseconds,
    /// as `INFO keyspace` reports it: 0 until the active expire cycle has
    /// sampled any here.
    #[must_use]
    pub fn avg_ttl(&self) -> u64 {
        self.entries.borrow().avg_ttl
    }

    /// Fold `avg`, the average TTL of keys just sampled, into the running
    /// average, keeping `factor` of the old one, as Redis'
    /// `activeExpireCycle` does with `0.98` to the power of the samples
    /// since the last update. A first value is taken whole.
    pub fn update_avg_ttl(&self, avg: u64, factor: f64) {
        let mut entries = self.entries.borrow_mut();
        if entries.avg_ttl == 0 {
            entries.avg_ttl = avg;
            return;
        }
        #[allow(clippy::cast_precision_loss)]
        let (old, new) = (entries.avg_ttl as f64, avg as f64);
        // Between the two TTLs, so it fits in `u64`; truncated, as Redis
        // stores the `double` in a `long long`.
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let folded = (new + (old - new) * factor) as u64;
        entries.avg_ttl = folded;
    }

    /// Forget the average TTL, as Redis does once a database has no key
    /// with an expiry.
    pub fn reset_avg_ttl(&self) {
        self.entries.borrow_mut().avg_ttl = 0;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    use super::*;
    use crate::data::db::tests::expired_keys;
    use crate::data::Databases;

    fn store_with(keys: usize, expiring_at: impl Fn(usize) -> Option<i64>) -> Store {
        let store = Store::default();
        fill(&store, keys, expiring_at);
        store
    }

    fn fill(store: &Store, keys: usize, expiring_at: impl Fn(usize) -> Option<i64>) {
        for i in 0..keys {
            let key = format!("k{i}");
            store.set(key.as_bytes(), Arc::from(&b"v"[..]), None);
            if let Some(at) = expiring_at(i) {
                store.expire_at(key.as_bytes(), at);
            }
        }
    }

    fn now_ms() -> u64 {
        u64::try_from(
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or(Duration::ZERO)
                .as_millis(),
        )
        .unwrap()
    }

    #[test]
    fn a_sample_drops_expired_keys_and_averages_the_ttl_of_the_rest() {
        let now = now_ms();
        let soon = i64::try_from(now + 10_000).unwrap();
        // Half expired, half with ten seconds left, and one with none.
        let dbs = Databases::new(1);
        let store = dbs.db(0);
        fill(store, 21, |i| match i {
            20 => None,
            i if i % 2 == 0 => Some(1),
            _ => Some(soon),
        });
        let mut dels = Vec::new();
        let sample = store.sample_expired(100, now, |key| dels.push(key.to_owned()));
        assert!(sample.done);
        assert_eq!(
            (sample.sampled, sample.expired, sample.ttl_samples),
            (20, 10, 10)
        );
        assert_eq!(sample.ttl_sum, 10 * 10_000);
        assert_eq!(dels.len(), 10);
        assert_eq!(store.db_size(), 11);
        // Not left for a client's command to propagate: the cycle sends
        // its own `DEL`s.
        assert_eq!(expired_keys(store), Vec::<String>::new());
        assert_eq!(dbs.expired_keys(), 10);
    }

    #[test]
    fn samples_resume_where_the_last_stopped_until_every_key_is_seen() {
        let store = store_with(1000, |_| Some(1));
        let mut total = 0;
        let mut samples = 0;
        loop {
            let sample = store.sample_expired(20, now_ms(), |_| {});
            assert!(sample.sampled <= 20 || sample.done);
            total += sample.expired;
            samples += 1;
            if sample.done {
                break;
            }
        }
        assert!(samples > 1);
        // A walk back to the start of the index visits every key once.
        assert_eq!(total, 1000);
        assert_eq!(store.db_size(), 0);
        assert_eq!(store.volatile_count(), 0);
    }

    #[test]
    fn a_key_expires_actively_once_its_time_is_reached() {
        let store = store_with(1, |_| Some(5_000));
        assert_eq!(store.sample_expired(20, 4_999, |_| {}).expired, 0);
        assert_eq!(store.sample_expired(20, 5_000, |_| {}).expired, 1);
    }

    #[test]
    fn the_average_ttl_keeps_the_given_share_of_the_old_one() {
        let store = Store::default();
        store.update_avg_ttl(1000, 0.98);
        assert_eq!(store.avg_ttl(), 1000);
        store.update_avg_ttl(2000, 0.98);
        assert_eq!(store.avg_ttl(), 1020);
        store.reset_avg_ttl();
        assert_eq!(store.avg_ttl(), 0);
    }
}
