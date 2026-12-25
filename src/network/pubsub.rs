//! Channels, and the messages published to them waiting for each
//! subscriber, held to Redis' `client-output-buffer-limit pubsub`.
//! Also the clients in `MONITOR` mode, and the commands waiting for each:
//! a client that is both shares one queue, so all arrive in order.

use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, VecDeque},
    ops::Deref,
    rc::Rc,
    sync::Arc,
};

use bytes::Bytes;
use tokio::{
    sync::Notify,
    time::{self, Duration, Instant},
};

use super::output_limit::{ClientClass, OutputLimit};
use super::resp::{self, Proto, Value};
use crate::config::Live;

/// How often a client past its soft limit is checked again while nothing
/// is published to it, as Redis' `clientsCron` checks each client: every
/// run, at the default `hz` of 10, while there are few clients. Only a
/// client past its soft limit has this timer, so idle ones cost none.
const SOFT_LIMIT_CHECK: Duration = Duration::from_millis(100);

#[derive(Default)]
pub struct PubSub {
    /// Keyed by name, which may be any bytes, as in Redis.
    channels: RefCell<HashMap<Vec<u8>, Vec<Rc<Outbox>>>>,
    /// Those of the clients in `MONITOR` mode, in the order they entered it.
    monitors: RefCell<Vec<Rc<Outbox>>>,
    /// Where each client's output limits are read.
    live: Arc<Live>,
}

impl std::fmt::Debug for PubSub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PubSub")
            .field("channels", &self.channels.borrow().len())
            .field("monitors", &self.monitors.borrow().len())
            .finish_non_exhaustive()
    }
}

impl PubSub {
    /// Channels and monitors whose clients' output limits are read in
    /// `live`.
    #[must_use]
    pub fn new(live: Arc<Live>) -> Self {
        Self {
            live,
            ..Self::default()
        }
    }

    /// Check every subscriber and monitor against its limits now, as
    /// Redis' `clientsCron` does, so limits just lowered close one that
    /// is past them though nothing more is sent to it, or start the checks
    /// of one past its soft limit.
    pub fn check_limits(&self) {
        let now = Instant::now();
        let channels = self.channels.borrow();
        let monitors = self.monitors.borrow();
        for outbox in channels.values().flatten().chain(monitors.iter()) {
            if !outbox.closed.get() && !outbox.check(now) && outbox.soft_since.get().is_some() {
                // So a wait under way starts the checks.
                outbox.changed.notify_one();
            }
        }
    }

    /// The channels with a subscriber, as Redis' `pubsub_channels`.
    #[must_use]
    pub fn channels(&self) -> usize {
        self.channels.borrow().len()
    }

    /// Queue `message` for every subscriber of `channel`, and return how
    /// many there are. As in Redis, one closed for its output limit gets
    /// nothing, but is counted until its connection has gone.
    #[must_use]
    pub fn publish(&self, channel: &[u8], message: &[u8]) -> usize {
        let channels = self.channels.borrow();
        let Some(outboxes) = channels.get(channel) else {
            return 0;
        };
        let reply = Value::Push(vec![
            Value::Bulk("message".into()),
            Value::BufBulk(channel.to_vec()),
            Value::BufBulk(message.to_vec()),
        ]);
        // Encoded once for each protocol its subscribers speak.
        let mut encoded: [Option<Bytes>; 2] = [None, None];
        let now = Instant::now();
        for outbox in outboxes {
            let proto = outbox.proto.get();
            let bytes = encoded[usize::from(proto == Proto::Resp3)]
                .get_or_insert_with(|| {
                    let mut buf = Vec::new();
                    resp::encode_into(&reply, proto, &mut buf);
                    Bytes::from(buf)
                })
                .clone();
            outbox.push(bytes, now);
        }
        outboxes.len()
    }

    /// Whether any client is in `MONITOR` mode, so commands are worth
    /// showing.
    #[must_use]
    pub fn monitored(&self) -> bool {
        !self.monitors.borrow().is_empty()
    }

    /// Queue `line`, a command as Redis' `replicationFeedMonitors` shows
    /// it, for every client in `MONITOR` mode.
    pub fn feed_monitors(&self, line: &Bytes) {
        let now = Instant::now();
        for outbox in self.monitors.borrow().iter() {
            if !outbox.muted.get() {
                outbox.push(line.clone(), now);
            }
        }
    }

    fn subscribe(&self, channel: &[u8], outbox: &Rc<Outbox>) {
        self.channels
            .borrow_mut()
            .entry(channel.to_vec())
            .or_default()
            .push(Rc::clone(outbox));
    }

    fn unsubscribe(&self, channel: &[u8], outbox: &Rc<Outbox>) {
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

/// The messages waiting for one client, which every channel it is
/// subscribed to shares, and its monitor, so they arrive in the order they
/// were published.
struct Outbox {
    queue: RefCell<VecDeque<Bytes>>,
    /// Bytes in `queue`.
    queued: Cell<usize>,
    /// Bytes taken from `queue` into the replies of the batch being run.
    held: Cell<usize>,
    /// The bytes the connection has taken that its socket has not.
    unwritten: Option<Box<dyn Fn() -> usize>>,
    /// When the output was first seen at or past the soft limit, since
    /// which it has stayed there, as Redis' `obuf_soft_limit_reached_time`.
    soft_since: Cell<Option<Instant>>,
    /// The client is subscribed, so its output is held to the pubsub
    /// limits. A monitor alone is a normal client, held to the normal
    /// limits, which Redis sets none of by default.
    limited: Cell<bool>,
    /// Where the limits are read, as `CONFIG SET` changes them.
    live: Arc<Live>,
    /// The client's output is dropped, by `CLIENT REPLY`, so its monitor
    /// is fed nothing.
    muted: Cell<bool>,
    /// When the limit was last checked, from which the next check while
    /// past the soft limit is due, however many waits end before it.
    checked: Cell<Instant>,
    closed: Cell<bool>,
    changed: Notify,
    /// The protocol the client's messages are encoded in.
    proto: Cell<Proto>,
}

impl Outbox {
    /// Output waiting for the subscriber: what its socket has not taken,
    /// replies included.
    fn pending(&self) -> usize {
        let unwritten = self.unwritten.as_ref().map_or(0, |unwritten| unwritten());
        self.queued.get() + self.held.get() + unwritten
    }

    /// The limits of the client's class now: see `limited`.
    fn limit(&self) -> OutputLimit {
        let class = if self.limited.get() {
            ClientClass::Pubsub
        } else {
            ClientClass::Normal
        };
        self.live.output_limit(class)
    }

    /// Take every message waiting, encoded.
    fn drain(&self) -> Vec<Bytes> {
        self.queued.set(0);
        self.queue.borrow_mut().drain(..).collect()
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
        if self
            .limit()
            .exceeded(self.pending(), &self.soft_since, || now)
        {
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
                () = time::sleep_until(self.checked.get() + SOFT_LIMIT_CHECK) => {
                    self.check(Instant::now());
                }
            }
        } else {
            self.changed.notified().await;
        }
    }
}

/// The output waiting for one client, from the channels it is subscribed
/// to and as a monitor.
pub struct Output(Rc<Outbox>);

impl Output {
    /// Output for a client with nothing waiting yet. `unwritten` reports
    /// the bytes its connection has taken that the socket has not, which
    /// count toward its limit.
    fn new(live: Arc<Live>, unwritten: Option<Box<dyn Fn() -> usize>>) -> Self {
        Self(Rc::new(Outbox {
            queue: RefCell::default(),
            queued: Cell::new(0),
            held: Cell::new(0),
            unwritten,
            soft_since: Cell::new(None),
            limited: Cell::new(false),
            live,
            muted: Cell::new(false),
            checked: Cell::new(Instant::now()),
            closed: Cell::new(false),
            changed: Notify::new(),
            proto: Cell::default(),
        }))
    }

    /// The same client's output: `shared`, if it has one already.
    fn shared_or_new(
        pubsub: &PubSub,
        shared: Option<&Output>,
        unwritten: Option<Box<dyn Fn() -> usize>>,
    ) -> Self {
        shared.map_or_else(
            || Self::new(Arc::clone(&pubsub.live), unwritten),
            |output| Self(Rc::clone(&output.0)),
        )
    }

    /// Output for a client that speaks RESP3, to which invalidation
    /// messages are pushed, joining `shared`, its output as a subscriber or
    /// monitor, if it has one. See [`Output::new`] for `unwritten`.
    #[must_use]
    pub fn for_pushes(
        pubsub: &PubSub,
        unwritten: Option<Box<dyn Fn() -> usize>>,
        shared: Option<&Output>,
    ) -> Self {
        Self::shared_or_new(pubsub, shared, unwritten)
    }

    /// The same output, for the registry to reach the client by.
    #[must_use]
    pub fn share(&self) -> Self {
        Self(Rc::clone(&self.0))
    }

    /// Whether `other` is this same output.
    #[must_use]
    pub fn same_as(&self, other: &Output) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }

    /// Queue `message`, encoded, as `PUBLISH` queues one.
    pub fn push(&self, message: Bytes) {
        self.0.push(message, Instant::now());
    }

    /// Wait until messages wait, or the client is closed. Cancel-safe.
    pub async fn next(&self) -> Event {
        loop {
            if self.0.closed.get() {
                return Event::Closed;
            }
            if self.0.queued.get() > 0 {
                return Event::Ready;
            }
            self.0.changed().await;
        }
    }

    /// Encode the client's messages in `proto` from now on, as `HELLO`
    /// switched it.
    pub fn set_proto(&self, proto: Proto) {
        self.0.proto.set(proto);
    }

    /// Whether the client was closed for its output limit.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.0.closed.get()
    }

    /// Complete once the client is closed. Cancel-safe.
    pub async fn closed(&self) {
        while !self.0.closed.get() {
            self.0.changed().await;
        }
    }

    /// Take every message waiting, encoded, to be handed to the
    /// connection at once, which counts them until its socket takes them.
    #[must_use]
    pub fn take(&self) -> Vec<Bytes> {
        self.0.drain()
    }

    /// Take every message waiting, encoded, to go out with the replies of
    /// the batch being run. They count toward the limit until
    /// [`Output::replies_written`].
    #[must_use]
    pub fn take_all(&self) -> Vec<u8> {
        let bytes = self.0.drain().concat();
        let held = &self.0.held;
        held.set(held.get() + bytes.len());
        bytes
    }

    /// Count `bytes` that an earlier output of the same client took into
    /// the replies of the batch being run toward the limit, as if this one
    /// had taken them, until [`Output::replies_written`].
    pub fn hold(&self, bytes: usize) {
        let held = &self.0.held;
        held.set(held.get() + bytes);
    }

    /// The replies of the batch, and the messages taken into them, have
    /// been handed to the connection.
    pub fn replies_written(&self) {
        self.0.held.set(0);
    }

    /// Close the client if its output is past the limit, as Redis checks
    /// once it adds replies, and return whether it is closed.
    pub fn check(&self) -> bool {
        self.0.check(Instant::now())
    }

    /// Leave the limit to the next periodic check, as Redis' `clientsCron`
    /// is the first to hold output added before the client subscribed to
    /// the pubsub limits: by then the client may have read it. Return
    /// whether the client is closed.
    pub fn check_later(&self) -> bool {
        let outbox = &self.0;
        let limit = outbox.limit();
        let pending = outbox.pending();
        let reached = |at: usize| at != 0 && pending >= at;
        if outbox.soft_since.get().is_none() && (reached(limit.soft) || reached(limit.hard)) {
            // Past a limit, it is checked again after `SOFT_LIMIT_CHECK`,
            // and closed if still past the hard limit.
            let now = Instant::now();
            outbox.soft_since.set(Some(now));
            outbox.checked.set(now);
        }
        outbox.closed.get()
    }

    /// Set whether the client, as a monitor, is fed nothing.
    pub fn set_muted(&self, muted: bool) {
        self.0.muted.set(muted);
    }
}

/// One client's subscriptions. Dropping it unsubscribes it from all.
pub struct Subscriber {
    pubsub: Rc<PubSub>,
    output: Output,
    /// In the order a bare `UNSUBSCRIBE` lists them.
    channels: Vec<Vec<u8>>,
}

impl Subscriber {
    /// A subscriber to no channel yet, whose messages join `shared`, the
    /// output of the same client as a monitor, if it is one. See
    /// [`Output::new`] for `unwritten`.
    #[must_use]
    pub fn new(
        pubsub: Rc<PubSub>,
        unwritten: Option<Box<dyn Fn() -> usize>>,
        shared: Option<&Output>,
    ) -> Self {
        let output = Output::shared_or_new(&pubsub, shared, unwritten);
        output.0.limited.set(true);
        Self {
            pubsub,
            output,
            channels: Vec::new(),
        }
    }

    /// Subscribe to `channel`, unless already subscribed.
    pub fn subscribe(&mut self, channel: &[u8]) {
        if !self.channels.iter().any(|c| c == channel) {
            self.pubsub.subscribe(channel, &self.output.0);
            self.channels.push(channel.to_vec());
        }
    }

    pub fn unsubscribe(&mut self, channel: &[u8]) {
        if let Some(i) = self.channels.iter().position(|c| c == channel) {
            self.channels.swap_remove(i);
            self.pubsub.unsubscribe(channel, &self.output.0);
        }
    }

    #[must_use]
    pub fn channels(&self) -> &[Vec<u8>] {
        &self.channels
    }
}

impl Deref for Subscriber {
    type Target = Output;

    fn deref(&self) -> &Output {
        &self.output
    }
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        for channel in &self.channels {
            self.pubsub.unsubscribe(channel, &self.output.0);
        }
        // A monitor that stays on is a normal client again.
        self.output.0.limited.set(false);
        self.output.0.soft_since.set(None);
    }
}

/// A client in `MONITOR` mode. Dropping it ends the mode.
pub struct Monitor {
    pubsub: Rc<PubSub>,
    output: Output,
}

impl Monitor {
    /// Start showing commands to a client, after any messages waiting in
    /// `shared`, its output as a subscriber, if it is one. See
    /// [`Output::new`] for `unwritten`.
    #[must_use]
    pub fn new(
        pubsub: Rc<PubSub>,
        unwritten: Option<Box<dyn Fn() -> usize>>,
        shared: Option<&Output>,
    ) -> Self {
        let output = Output::shared_or_new(&pubsub, shared, unwritten);
        pubsub.monitors.borrow_mut().push(Rc::clone(&output.0));
        Self { pubsub, output }
    }
}

impl Deref for Monitor {
    type Target = Output;

    fn deref(&self) -> &Output {
        &self.output
    }
}

impl Drop for Monitor {
    fn drop(&mut self) {
        self.pubsub
            .monitors
            .borrow_mut()
            .retain(|other| !Rc::ptr_eq(other, &self.output.0));
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc};

    use tokio::time::{self, Duration, Instant};

    use bytes::Bytes;

    use super::{ClientClass, Monitor, OutputLimit, PubSub, Subscriber};

    const LIMIT: OutputLimit = ClientClass::Pubsub.default_limit();
    const HARD_LIMIT: usize = LIMIT.hard;
    const SOFT_LIMIT: usize = LIMIT.soft;

    /// Whether output of `pending` bytes is past the default pubsub limits.
    fn over_limit(pending: usize, soft_since: &Cell<Option<Instant>>, now: Instant) -> bool {
        LIMIT.exceeded(pending, soft_since, || now)
    }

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
        let mut subscriber = Subscriber::new(
            Rc::clone(pubsub),
            Some(Box::new(move || unwritten.get())),
            None,
        );
        subscriber.subscribe(b"ch");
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
        assert!(time::timeout(Duration::from_millis(1), &mut closed)
            .await
            .is_err());
        assert_eq!(pubsub.publish(b"ch", b"a"), 1);
        assert!(time::timeout(Duration::from_millis(1), &mut closed)
            .await
            .is_err());
        unwritten.set(SOFT_LIMIT);
        assert_eq!(pubsub.publish(b"ch", b"b"), 1);
        let start = Instant::now();
        time::timeout(Duration::from_secs(62), &mut closed)
            .await
            .expect("closed past the soft limit");
        assert!(start.elapsed() > Duration::from_secs(60));
        drop(closed);
        assert!(subscriber.is_closed());
        // Counted until its connection drops it, but sent nothing.
        assert_eq!(pubsub.publish(b"ch", b"c"), 1);
        assert_eq!(subscriber.take(), Vec::<bytes::Bytes>::new());
        drop(subscriber);
        assert_eq!(pubsub.publish(b"ch", b"d"), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn waits_cut_short_by_writes_still_close_past_the_soft_limit() {
        let pubsub = Rc::new(PubSub::default());
        let unwritten = Rc::new(Cell::new(SOFT_LIMIT));
        let subscriber = subscriber(&pubsub, &unwritten);
        assert_eq!(pubsub.publish(b"ch", b"a"), 1);
        let start = Instant::now();
        // Each wait ends before a check is due, as one does when a write
        // completes, and nothing more is published.
        while !subscriber.is_closed() {
            assert!(start.elapsed() < Duration::from_secs(62), "never closed");
            let _ = time::timeout(Duration::from_millis(900), subscriber.closed()).await;
        }
        assert!(start.elapsed() > Duration::from_secs(60));
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_that_drains_below_the_soft_limit_is_not_closed() {
        let pubsub = Rc::new(PubSub::default());
        let unwritten = Rc::new(Cell::new(SOFT_LIMIT));
        let subscriber = subscriber(&pubsub, &unwritten);
        assert_eq!(pubsub.publish(b"ch", b"a"), 1);
        let closed = subscriber.closed();
        tokio::pin!(closed);
        assert!(time::timeout(Duration::from_secs(30), &mut closed)
            .await
            .is_err());
        // Drained, with nothing published since: a check forgets when it
        // passed the limit, so passing it again later starts afresh.
        unwritten.set(0);
        assert!(time::timeout(Duration::from_secs(5), &mut closed)
            .await
            .is_err());
        unwritten.set(SOFT_LIMIT);
        assert_eq!(pubsub.publish(b"ch", b"b"), 1);
        assert!(time::timeout(Duration::from_secs(50), &mut closed)
            .await
            .is_err());
        assert!(!subscriber.is_closed());
    }

    #[test]
    fn a_monitor_alone_has_no_output_limit() {
        let pubsub = Rc::new(PubSub::default());
        let unwritten = Rc::new(Cell::new(HARD_LIMIT));
        let reported = Rc::clone(&unwritten);
        let monitor = Monitor::new(
            Rc::clone(&pubsub),
            Some(Box::new(move || reported.get())),
            None,
        );
        assert!(pubsub.monitored());
        pubsub.feed_monitors(&Bytes::from_static(b"+a\r\n"));
        assert!(!monitor.check());
        assert_eq!(monitor.take(), [Bytes::from_static(b"+a\r\n")]);
        drop(monitor);
        assert!(!pubsub.monitored());
    }

    #[test]
    fn a_subscribed_monitor_shares_one_queue_with_its_channels() {
        let pubsub = Rc::new(PubSub::default());
        let unwritten = Rc::new(Cell::new(0));
        let monitor = Monitor::new(Rc::clone(&pubsub), None, None);
        let reported = Rc::clone(&unwritten);
        let mut subscriber = Subscriber::new(
            Rc::clone(&pubsub),
            Some(Box::new(move || reported.get())),
            Some(&monitor),
        );
        subscriber.subscribe(b"ch");
        pubsub.feed_monitors(&Bytes::from_static(b"+a\r\n"));
        assert_eq!(pubsub.publish(b"ch", b"b"), 1);
        pubsub.feed_monitors(&Bytes::from_static(b"+c\r\n"));
        assert_eq!(
            monitor.take_all(),
            b"+a\r\n*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$1\r\nb\r\n+c\r\n"
        );
        assert_eq!(subscriber.take(), Vec::<Bytes>::new());
        monitor.replies_written();
        // Unsubscribed, it is a normal client again, with no limit.
        drop(subscriber);
        pubsub.feed_monitors(&Bytes::from_static(b"+d\r\n"));
        assert!(!monitor.check());
        assert_eq!(monitor.take(), [Bytes::from_static(b"+d\r\n")]);
    }

    #[test]
    fn a_monitor_that_subscribes_is_closed_past_the_hard_limit() {
        let pubsub = Rc::new(PubSub::default());
        let monitor = Monitor::new(Rc::clone(&pubsub), None, None);
        let mut subscriber = Subscriber::new(Rc::clone(&pubsub), None, Some(&monitor));
        subscriber.subscribe(b"ch");
        let line = Bytes::from(vec![b'x'; HARD_LIMIT]);
        pubsub.feed_monitors(&line);
        assert!(monitor.is_closed());
        assert!(subscriber.is_closed());
    }

    #[test]
    fn bytes_held_from_an_earlier_subscription_count_toward_the_limit() {
        let pubsub = Rc::new(PubSub::default());
        let unwritten = Rc::new(Cell::new(0));
        let first = subscriber(&pubsub, &unwritten);
        let half = "x".repeat(HARD_LIMIT / 2 + 1);
        assert_eq!(pubsub.publish(b"ch", half.as_bytes()), 1);
        let held = first.take_all().len();
        drop(first);
        let second = subscriber(&pubsub, &unwritten);
        second.hold(held);
        assert_eq!(pubsub.publish(b"ch", half.as_bytes()), 1);
        assert!(second.is_closed());
        drop(second);
        // Once the batch is written, they no longer count.
        let third = subscriber(&pubsub, &unwritten);
        third.hold(held);
        third.replies_written();
        assert_eq!(pubsub.publish(b"ch", half.as_bytes()), 1);
        assert!(!third.is_closed());
    }
}
