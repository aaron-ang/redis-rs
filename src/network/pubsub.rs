//! Channels, and the messages published to them waiting for each
//! subscriber, held to Redis' `client-output-buffer-limit pubsub 32mb 8mb 60`.

use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, VecDeque},
    rc::Rc,
};

use bytes::Bytes;
use resp::Value;
use tokio::{
    sync::Notify,
    time::{sleep_until, Duration, Instant},
};

use super::resp::encode_into;

/// Output a subscriber may have waiting before it is closed at once.
const HARD_LIMIT: usize = 32 * 1024 * 1024;

/// Output a subscriber may have waiting for at most `SOFT_LIMIT_TIME`.
const SOFT_LIMIT: usize = 8 * 1024 * 1024;

/// How long a subscriber may stay at or past `SOFT_LIMIT`: it is closed
/// once it has been there for longer.
const SOFT_LIMIT_TIME: Duration = Duration::from_secs(60);

/// How often a subscriber past `SOFT_LIMIT` is checked again while nothing
/// is published to it, as Redis' `clientsCron` checks each client.
const SOFT_LIMIT_CHECK: Duration = Duration::from_secs(1);

#[derive(Default)]
pub struct PubSub {
    channels: RefCell<HashMap<String, Vec<Rc<Outbox>>>>,
}

impl std::fmt::Debug for PubSub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PubSub")
            .field("channels", &self.channels.borrow().len())
            .finish()
    }
}

impl PubSub {
    /// Queue `message` for every subscriber of `channel`, and return how
    /// many there are. As in Redis, one closed for its output limit gets
    /// nothing, but is counted until its connection has gone.
    #[must_use]
    pub fn publish(&self, channel: &str, message: &str) -> usize {
        let channels = self.channels.borrow();
        let Some(outboxes) = channels.get(channel) else {
            return 0;
        };
        let mut encoded = Vec::new();
        let reply = Value::Array(vec![
            Value::Bulk("message".into()),
            Value::Bulk(channel.into()),
            Value::Bulk(message.into()),
        ]);
        encode_into(&reply, &mut encoded);
        let encoded = Bytes::from(encoded);
        let now = Instant::now();
        for outbox in outboxes {
            outbox.push(encoded.clone(), now);
        }
        outboxes.len()
    }

    fn subscribe(&self, channel: &str, outbox: &Rc<Outbox>) {
        self.channels
            .borrow_mut()
            .entry(channel.to_owned())
            .or_default()
            .push(Rc::clone(outbox));
    }

    fn unsubscribe(&self, channel: &str, outbox: &Rc<Outbox>) {
        let mut channels = self.channels.borrow_mut();
        if let Some(outboxes) = channels.get_mut(channel) {
            outboxes.retain(|other| !Rc::ptr_eq(other, outbox));
            if outboxes.is_empty() {
                channels.remove(channel);
            }
        }
    }
}

/// What a subscriber's connection should do next.
pub enum Event {
    /// Messages wait: see [`Subscriber::take`].
    Ready,
    /// The subscriber passed its output limit, so it is closed at once,
    /// without the messages still waiting, as Redis frees such a client.
    Closed,
}

/// The messages waiting for one subscriber, which every channel it is
/// subscribed to shares, so they arrive in the order they were published.
struct Outbox {
    queue: RefCell<VecDeque<Bytes>>,
    /// Bytes in `queue`.
    queued: Cell<usize>,
    /// Bytes taken from `queue` into the replies of the batch being run.
    held: Cell<usize>,
    /// The bytes the connection has taken that its socket has not.
    unwritten: Option<Box<dyn Fn() -> usize>>,
    /// When the output was first seen at or past `SOFT_LIMIT`, since
    /// which it has stayed there, as Redis' `obuf_soft_limit_reached_time`.
    soft_since: Cell<Option<Instant>>,
    /// When the limit was last checked, from which the next check while
    /// past `SOFT_LIMIT` is due, however many waits end before it.
    checked: Cell<Instant>,
    closed: Cell<bool>,
    changed: Notify,
}

impl Outbox {
    /// Output waiting for the subscriber: what its socket has not taken,
    /// replies included.
    fn pending(&self) -> usize {
        let unwritten = self.unwritten.as_ref().map_or(0, |unwritten| unwritten());
        self.queued.get() + self.held.get() + unwritten
    }

    /// Take every message waiting, encoded.
    fn drain(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.queued.get());
        for message in self.queue.borrow_mut().drain(..) {
            bytes.extend_from_slice(&message);
        }
        self.queued.set(0);
        bytes
    }

    fn push(&self, message: Bytes, now: Instant) {
        if self.closed.get() {
            return;
        }
        let was_empty = self.queued.get() == 0;
        let was_soft = self.soft_since.get().is_some();
        self.queued.set(self.queued.get() + message.len());
        self.queue.borrow_mut().push_back(message);
        if self.check(now) {
            return;
        }
        // Also once past the soft limit, so a wait under way starts the
        // checks that close a subscriber that stays there.
        if was_empty || self.soft_since.get().is_some() != was_soft {
            self.changed.notify_one();
        }
    }

    /// Close the subscriber if its output is past the limit, as Redis'
    /// `closeClientOnOutputBufferLimitReached`, and return whether it is.
    fn check(&self, now: Instant) -> bool {
        self.checked.set(now);
        if over_limit(self.pending(), &self.soft_since, now) {
            self.closed.set(true);
            self.queue.borrow_mut().clear();
            self.queued.set(0);
            self.changed.notify_one();
        }
        self.closed.get()
    }

    /// Wait for a message, a close, or, while the output is past the soft
    /// limit, the next check of it, which closes the subscriber if it has
    /// been there too long, or forgets when it got there if it no longer
    /// is, even if nothing more is published.
    async fn changed(&self) {
        if self.soft_since.get().is_some() {
            tokio::select! {
                () = self.changed.notified() => {}
                () = sleep_until(self.checked.get() + SOFT_LIMIT_CHECK) => {
                    self.check(Instant::now());
                }
            }
        } else {
            self.changed.notified().await;
        }
    }
}

/// Whether output of `pending` bytes is past the limits, as Redis'
/// `checkClientOutputBufferLimits`, updating `soft_since` as it does.
fn over_limit(pending: usize, soft_since: &Cell<Option<Instant>>, now: Instant) -> bool {
    if pending >= HARD_LIMIT {
        return true;
    }
    if pending < SOFT_LIMIT {
        soft_since.set(None);
        return false;
    }
    match soft_since.get() {
        None => {
            soft_since.set(Some(now));
            false
        }
        Some(since) => now.duration_since(since) > SOFT_LIMIT_TIME,
    }
}

/// One client's subscriptions. Dropping it unsubscribes it from all.
pub struct Subscriber {
    pubsub: Rc<PubSub>,
    outbox: Rc<Outbox>,
    /// In the order a bare `UNSUBSCRIBE` lists them.
    channels: Vec<String>,
}

impl Subscriber {
    /// A subscriber to no channel yet. `unwritten` reports the bytes its
    /// connection has taken that the socket has not, which count toward
    /// its limit.
    #[must_use]
    pub fn new(pubsub: Rc<PubSub>, unwritten: Option<Box<dyn Fn() -> usize>>) -> Self {
        let outbox = Rc::new(Outbox {
            queue: RefCell::default(),
            queued: Cell::new(0),
            held: Cell::new(0),
            unwritten,
            soft_since: Cell::new(None),
            checked: Cell::new(Instant::now()),
            closed: Cell::new(false),
            changed: Notify::new(),
        });
        Self {
            pubsub,
            outbox,
            channels: Vec::new(),
        }
    }

    /// Subscribe to `channel`, unless already subscribed.
    pub fn subscribe(&mut self, channel: &str) {
        if !self.channels.iter().any(|c| c == channel) {
            self.pubsub.subscribe(channel, &self.outbox);
            self.channels.push(channel.to_owned());
        }
    }

    pub fn unsubscribe(&mut self, channel: &str) {
        if let Some(i) = self.channels.iter().position(|c| c == channel) {
            self.channels.swap_remove(i);
            self.pubsub.unsubscribe(channel, &self.outbox);
        }
    }

    #[must_use]
    pub fn channels(&self) -> &[String] {
        &self.channels
    }

    /// Wait until messages wait, or the subscriber is closed. Cancel-safe.
    pub async fn next(&self) -> Event {
        loop {
            if self.outbox.closed.get() {
                return Event::Closed;
            }
            if self.outbox.queued.get() > 0 {
                return Event::Ready;
            }
            self.outbox.changed().await;
        }
    }

    /// Whether the subscriber was closed for its output limit.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.outbox.closed.get()
    }

    /// Complete once the subscriber is closed. Cancel-safe.
    #[cfg(test)]
    async fn closed(&self) {
        while !self.outbox.closed.get() {
            self.outbox.changed().await;
        }
    }

    /// Take every message waiting, encoded, to be handed to the
    /// connection at once, which counts them until its socket takes them.
    #[must_use]
    pub fn take(&self) -> Vec<u8> {
        self.outbox.drain()
    }

    /// Take every message waiting, encoded, to go out with the replies of
    /// the batch being run. They count toward the limit until
    /// [`Subscriber::replies_written`].
    #[must_use]
    pub fn take_all(&self) -> Vec<u8> {
        let bytes = self.outbox.drain();
        let held = &self.outbox.held;
        held.set(held.get() + bytes.len());
        bytes
    }

    /// The replies of the batch, and the messages taken into them, have
    /// been handed to the connection.
    pub fn replies_written(&self) {
        self.outbox.held.set(0);
    }

    /// Close the subscriber if its output is past the limit, as Redis
    /// checks once it adds replies, and return whether it is closed.
    pub fn check(&self) -> bool {
        self.outbox.check(Instant::now())
    }
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        for channel in &self.channels {
            self.pubsub.unsubscribe(channel, &self.outbox);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc};

    use tokio::time::{timeout, Duration, Instant};

    use super::{over_limit, PubSub, Subscriber, HARD_LIMIT, SOFT_LIMIT};

    #[test]
    fn the_hard_limit_closes_at_once() {
        let since = Cell::new(None);
        let now = Instant::now();
        assert!(!over_limit(HARD_LIMIT - 1, &since, now));
        assert!(over_limit(HARD_LIMIT, &since, now));
    }

    #[test]
    fn the_soft_limit_closes_after_more_than_sixty_seconds_past_it() {
        let since = Cell::new(None);
        let start = Instant::now();
        assert!(!over_limit(SOFT_LIMIT, &since, start));
        assert_eq!(since.get(), Some(start));
        let later = start + Duration::from_secs(60);
        assert!(!over_limit(SOFT_LIMIT, &since, later));
        assert!(over_limit(
            SOFT_LIMIT,
            &since,
            later + Duration::from_millis(1)
        ));
    }

    #[test]
    fn dropping_below_the_soft_limit_restarts_its_clock() {
        let since = Cell::new(None);
        let start = Instant::now();
        let later = |secs: u64| start + Duration::from_secs(secs);
        assert!(!over_limit(SOFT_LIMIT, &since, start));
        assert!(!over_limit(SOFT_LIMIT - 1, &since, later(30)));
        assert_eq!(since.get(), None);
        assert!(!over_limit(SOFT_LIMIT, &since, later(40)));
        assert!(!over_limit(SOFT_LIMIT, &since, later(100)));
        assert!(over_limit(SOFT_LIMIT, &since, later(101)));
    }

    /// A subscriber to `ch` whose connection reports `unwritten` bytes
    /// handed over and not yet written.
    fn subscriber(pubsub: &Rc<PubSub>, unwritten: &Rc<Cell<usize>>) -> Subscriber {
        let unwritten = Rc::clone(unwritten);
        let mut subscriber =
            Subscriber::new(Rc::clone(pubsub), Some(Box::new(move || unwritten.get())));
        subscriber.subscribe("ch");
        subscriber
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_that_stays_past_the_soft_limit_is_closed_while_waiting() {
        let pubsub = Rc::new(PubSub::default());
        let unwritten = Rc::new(Cell::new(0));
        let subscriber = subscriber(&pubsub, &unwritten);
        let mut closed = Box::pin(subscriber.closed());
        // Already waiting, as a connection whose write is stuck is, when a
        // message arrives below the soft limit, and then one past it,
        // while the first still waits: nothing more is published.
        assert!(timeout(Duration::from_millis(1), &mut closed)
            .await
            .is_err());
        assert_eq!(pubsub.publish("ch", "a"), 1);
        assert!(timeout(Duration::from_millis(1), &mut closed)
            .await
            .is_err());
        unwritten.set(SOFT_LIMIT);
        assert_eq!(pubsub.publish("ch", "b"), 1);
        let start = Instant::now();
        timeout(Duration::from_secs(62), &mut closed)
            .await
            .expect("closed past the soft limit");
        assert!(start.elapsed() > Duration::from_secs(60));
        drop(closed);
        assert!(subscriber.is_closed());
        // Counted until its connection drops it, but sent nothing.
        assert_eq!(pubsub.publish("ch", "c"), 1);
        assert_eq!(subscriber.take(), Vec::<u8>::new());
        drop(subscriber);
        assert_eq!(pubsub.publish("ch", "d"), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn waits_cut_short_by_writes_still_close_past_the_soft_limit() {
        let pubsub = Rc::new(PubSub::default());
        let unwritten = Rc::new(Cell::new(SOFT_LIMIT));
        let subscriber = subscriber(&pubsub, &unwritten);
        assert_eq!(pubsub.publish("ch", "a"), 1);
        let start = Instant::now();
        // Each wait ends before a check is due, as one does when a write
        // completes, and nothing more is published.
        while !subscriber.is_closed() {
            assert!(start.elapsed() < Duration::from_secs(62), "never closed");
            let _ = timeout(Duration::from_millis(900), subscriber.closed()).await;
        }
        assert!(start.elapsed() > Duration::from_secs(60));
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_that_drains_below_the_soft_limit_is_not_closed() {
        let pubsub = Rc::new(PubSub::default());
        let unwritten = Rc::new(Cell::new(SOFT_LIMIT));
        let subscriber = subscriber(&pubsub, &unwritten);
        assert_eq!(pubsub.publish("ch", "a"), 1);
        let closed = subscriber.closed();
        tokio::pin!(closed);
        assert!(timeout(Duration::from_secs(30), &mut closed).await.is_err());
        // Drained, with nothing published since: a check forgets when it
        // passed the limit, so passing it again later starts afresh.
        unwritten.set(0);
        assert!(timeout(Duration::from_secs(5), &mut closed).await.is_err());
        unwritten.set(SOFT_LIMIT);
        assert_eq!(pubsub.publish("ch", "b"), 1);
        assert!(timeout(Duration::from_secs(50), &mut closed).await.is_err());
        assert!(!subscriber.is_closed());
    }
}
