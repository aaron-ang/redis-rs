//! Background freeing of large values, like Redis' `lazyfree.c`.
//!
//! Dropping a list, sorted set, or stream frees one allocation per element,
//! and the command thread serves every client, so a big drop stalls them
//! all. `LazyFree` hands such values to a helper thread instead.

use std::{
    cell::OnceCell,
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, Sender},
        Arc,
    },
    thread::{self, JoinHandle},
};

use super::{db::Value, idmp::Idmp};

/// Values that cost more than this many frees to drop go to the helper
/// thread. Below it, the hand-off costs about as much as the drop. This is
/// Redis' `LAZYFREE_THRESHOLD`.
pub(super) const LAZYFREE_THRESHOLD: usize = 64;

/// Something the helper thread will drop.
type Garbage = Box<dyn Send>;

/// The helper thread and the channel that feeds it. It starts on the first
/// hand-off, so stores that never free a large value never spawn it.
#[derive(Default)]
pub(super) struct LazyFree {
    worker: OnceCell<Worker>,
}

struct Worker {
    // An `Option` so that `Drop` can close the channel before joining.
    tx: Option<Sender<Garbage>>,
    handle: Option<JoinHandle<()>>,
    /// What was handed to the thread and is not dropped yet.
    pending: Arc<AtomicUsize>,
}

impl LazyFree {
    /// Drop `value` on the helper thread if it is expensive to drop, or here
    /// if it is not.
    pub(super) fn free_value(&self, value: Value) {
        if free_effort(&value) > LAZYFREE_THRESHOLD {
            self.free(value);
        }
    }

    /// Drop `garbage` on the helper thread.
    pub(super) fn free<T: Send + 'static>(&self, garbage: T) {
        // If the thread could not be started, or has died, `garbage` drops
        // here instead, which is slower but still correct.
        let worker = self.worker.get_or_init(Worker::spawn);
        let Some(tx) = &worker.tx else {
            return;
        };
        worker.pending.fetch_add(1, Ordering::Relaxed);
        if tx.send(Box::new(garbage)).is_err() {
            worker.pending.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// How many values handed to the helper thread it has yet to drop, as
    /// Redis' `bioPendingJobsOfType(BIO_LAZY_FREE)`.
    pub(super) fn pending(&self) -> usize {
        self.worker
            .get()
            .map_or(0, |worker| worker.pending.load(Ordering::Relaxed))
    }

    #[cfg(test)]
    pub(super) fn is_started(&self) -> bool {
        self.worker.get().is_some()
    }
}

impl Worker {
    fn spawn() -> Self {
        let (tx, rx) = mpsc::channel::<Garbage>();
        let pending = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::clone(&pending);
        let handle = thread::Builder::new()
            .name("lazy-free".into())
            .spawn(move || {
                // Each received value drops at the end of its iteration. The
                // loop ends once the store drops the sender and the queue is
                // empty.
                for garbage in rx {
                    drop(garbage);
                    dropped.fetch_sub(1, Ordering::Relaxed);
                }
            });
        match handle {
            Ok(handle) => Worker {
                tx: Some(tx),
                handle: Some(handle),
                pending,
            },
            // Without a thread, every value drops inline, as before.
            Err(e) => {
                eprintln!("Could not start the lazy-free thread: {e}");
                Worker {
                    tx: None,
                    handle: None,
                    pending,
                }
            }
        }
    }
}

impl Drop for Worker {
    /// Close the channel and wait for the thread to drain it, so that no
    /// thread outlives its store.
    fn drop(&mut self) {
        drop(self.tx.take());
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Roughly how many allocations dropping `value` frees, as Redis'
/// `lazyfreeGetFreeEffort` estimates it. A string is one allocation however
/// long it is.
pub(super) fn free_effort(value: &Value) -> usize {
    match value {
        Value::String(_) => 1,
        Value::List(list) => list.len(),
        Value::SortedSet(set) => usize::try_from(set.len()).unwrap_or(usize::MAX),
        Value::Stream(stream) => stream.len() + stream.idmp().map_or(0, Idmp::iid_count),
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, thread::ThreadId};

    use super::*;
    use crate::data::list::ListRecord;
    use crate::data::sorted_set::SortedSetRecord;
    use crate::data::stream::StreamRecord;

    /// Reports the thread it is dropped on.
    struct DropProbe(mpsc::Sender<ThreadId>);

    impl Drop for DropProbe {
        fn drop(&mut self) {
            let _ = self.0.send(thread::current().id());
        }
    }

    #[test]
    fn every_value_can_move_to_the_helper_thread() {
        fn assert_send<T: Send + 'static>() {}
        assert_send::<Value>();
    }

    #[test]
    fn free_drops_on_another_thread() {
        let lazy_free = LazyFree::default();
        let (tx, rx) = mpsc::channel();
        lazy_free.free(DropProbe(tx));
        let dropped_on = rx.recv().unwrap();
        assert_ne!(dropped_on, thread::current().id());
    }

    #[test]
    fn drop_waits_for_queued_values() {
        let lazy_free = LazyFree::default();
        let (tx, rx) = mpsc::channel();
        for _ in 0..100 {
            lazy_free.free(DropProbe(tx.clone()));
        }
        drop(tx);
        drop(lazy_free);
        // Every probe has dropped, so the channel is closed and drained.
        assert_eq!(rx.try_iter().count(), 100);
        assert!(rx.recv().is_err());
    }

    #[test]
    fn small_values_drop_inline() {
        let lazy_free = LazyFree::default();
        let list: ListRecord = (0..LAZYFREE_THRESHOLD).map(|i| i.to_string()).collect();
        lazy_free.free_value(Value::List(Arc::new(list)));
        lazy_free.free_value(Value::String(Arc::from(vec![0u8; 1 << 20])));
        assert!(!lazy_free.is_started());
    }

    #[test]
    fn large_values_drop_on_the_helper_thread() {
        let list: ListRecord = (0..=LAZYFREE_THRESHOLD).map(|i| i.to_string()).collect();
        let mut set = SortedSetRecord::new();
        let mut stream = StreamRecord::new();
        for i in 0..=LAZYFREE_THRESHOLD {
            set.add(i.to_string().as_bytes(), 0.0);
            stream
                .xadd("*", vec![(b"f"[..].into(), b"v"[..].into())])
                .unwrap();
        }
        for value in [
            Value::List(Arc::new(list)),
            Value::SortedSet(Arc::new(set)),
            Value::Stream(Arc::new(stream)),
        ] {
            let lazy_free = LazyFree::default();
            lazy_free.free_value(value);
            assert!(lazy_free.is_started());
        }
    }
}
