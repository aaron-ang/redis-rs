//! Redis-style I/O threads.
//!
//! One thread runs every command. With `--io-threads N`, `N - 1` more
//! threads own the client sockets: each reads and parses requests, hands
//! them to the main thread, and writes the replies it gets back. The
//! keyspace never leaves the main thread, so it needs no locks.
//!
//! Like Redis, the two sides trade work in batches. Messages for all the
//! connections of one I/O thread queue up on the sending thread and cross
//! in a single channel send, so a thread is woken once per batch rather
//! than once per request.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::future::poll_fn;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::task::{Poll, Waker};
use std::time::Instant;

use ahash::RandomState;
use anyhow::{bail, Result};
use resp::Value;
use tokio::{
    net::TcpStream,
    runtime,
    sync::{mpsc, Notify},
    task::{AbortHandle, LocalSet},
};

use super::connection::Connection;
use super::reply::Reply;
use super::request::Request;
use super::resp::encode_into;

/// A batch of parsed requests and the bytes they took, or the read error
/// that ended the connection.
type Batch = Result<(Vec<Request>, usize)>;

type ConnId = u64;

type Map<V> = HashMap<ConnId, V, RandomState>;

/// Bytes pushed to a connection, rather than sent in reply to a request,
/// that may wait unwritten on its I/O thread before the sender waits too, as
/// it would on a full socket. Replies need no limit: each answers requests
/// read, and a socket reads no more requests while a write to it waits.
/// Matches the soft limit in Redis' default `client-output-buffer-limit
/// pubsub 32mb 8mb 60`. Redis disconnects a subscriber that stays past it
/// for 60 seconds; here the sender waits instead, with no time limit.
const MAX_UNWRITTEN: usize = 8 * 1024 * 1024;

/// Pushed bytes not yet written, shared by both ends of a connection.
#[derive(Default)]
struct Unwritten {
    bytes: AtomicUsize,
    /// The socket task has ended, or will never start.
    closed: AtomicBool,
    drained: Notify,
}

/// Marks `Unwritten` closed and wakes its sender once dropped: when the
/// socket task ends, even by panic, or with an `Open` that never arrives.
struct SocketEnd(Arc<Unwritten>);

impl Drop for SocketEnd {
    fn drop(&mut self) {
        self.0.closed.store(true, Ordering::Release);
        self.0.drained.notify_one();
    }
}

/// From the command thread to an I/O thread.
enum ToIo {
    Open(ConnId, std::net::TcpStream, SocketEnd),
    Socket(ConnId, ToSocket),
    /// The command thread dropped the connection.
    Close(ConnId),
    /// The command thread dropped its I/O threads: end the thread and its
    /// sockets.
    Stop,
}

/// From the command thread to one socket.
enum ToSocket {
    /// The command thread took the last batch, so the next may be read.
    Credit,
    /// Replies, and the requests they answer: the requests are dropped on
    /// the I/O thread, whose cache holds their buffer's reference count.
    Reply(Reply, Vec<Request>),
    Bytes(Vec<u8>),
}

/// From an I/O thread to the command thread.
enum ToCmd {
    Batch(ConnId, Batch),
    /// The socket closed or failed.
    Closed(ConnId),
}

/// The waker of one task on this thread.
#[derive(Default)]
struct Signal(Cell<Option<Waker>>);

impl Signal {
    fn register(&self, waker: &Waker) {
        let waker = match self.0.take() {
            Some(old) if old.will_wake(waker) => old,
            _ => waker.clone(),
        };
        self.0.set(Some(waker));
    }

    fn wake(&self) {
        if let Some(waker) = self.0.take() {
            waker.wake();
        }
    }
}

/// Messages for one task on this thread.
struct Queue<T> {
    items: RefCell<VecDeque<T>>,
    closed: Cell<bool>,
    signal: Signal,
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Self {
            items: RefCell::default(),
            closed: Cell::new(false),
            signal: Signal::default(),
        }
    }
}

impl<T> Queue<T> {
    fn push(&self, item: T) {
        self.items.borrow_mut().push_back(item);
        self.signal.wake();
    }

    fn close(&self) {
        self.closed.set(true);
        self.signal.wake();
    }

    /// The next item, or `None` once the queue is closed and drained.
    /// Cancel-safe.
    async fn recv(&self) -> Option<T> {
        poll_fn(|cx| {
            if let Some(item) = self.items.borrow_mut().pop_front() {
                return Poll::Ready(Some(item));
            }
            if self.closed.get() {
                return Poll::Ready(None);
            }
            self.signal.register(cx.waker());
            Poll::Pending
        })
        .await
    }
}

/// Messages sent to the other thread at once, unless the batch ends
/// first. Matches Redis' `IO_THREAD_MAX_PENDING_CLIENTS` of 16 clients, as a
/// client's batch takes up to two messages. Without it, an I/O thread would
/// idle while the command thread works through every other connection.
const MAX_BATCH: usize = 32;

/// The longest a thread with nothing to do waits for a batch before it
/// parks, in nanoseconds, while the command thread is busy. The wait does
/// not watch sockets, so requests that arrive during it pile up and cross
/// together in the next batch rather than one or two at a time. Fewer, larger
/// batches cost the command thread less per request, which matters only
/// when it is busy, as NIC interrupt coalescing trades a few microseconds
/// of latency for fewer interrupts under load.
///
/// The wait ends early when a batch arrives, and parks when it runs out, so
/// it is also a spin before blocking. Spinning for as long as blocking costs
/// costs at most twice the best possible choice (Karlin, Manasse, McGeoch
/// and Owicki, "Competitive Randomized Algorithms for Non-Uniform Problems",
/// SODA 1990). Blocking costs differ by machine, and a spin of `s` where
/// blocking costs `b` costs at most `1 + max(b/s, s/b)` times the best
/// choice, so the limit is the geometric midpoint of the likely costs: about
/// 2 µs to wake an awake core on bare metal, and up to 200 µs on a virtual
/// machine, where KVM by default polls an idle virtual CPU for up to 200 µs
/// on x86 before it deschedules it. No machine in that range does worse than
/// 11 times the best choice.
const MAX_SPIN_NANOS: u64 = 20_000;

/// Whether threads wait before parking, set by the command thread from its
/// load at each park, and read by its I/O threads.
type Coalesce = Arc<AtomicBool>;

/// What the command thread's park hooks use, while it has I/O threads.
struct CmdPark {
    doorbell: Doorbell,
    coalesce: Coalesce,
}

/// Set when a batch is sent to one thread, and cleared when that thread runs
/// out of work.
type Doorbell = Arc<AtomicU64>;

/// Nanoseconds since the first call.
fn clock() -> u64 {
    static EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);
    u64::try_from(EPOCH.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn ring(doorbell: &AtomicU64) {
    // Skip the write while it is set, so a busy receiver's cache line is not
    // pulled away on every batch.
    if doorbell.load(Ordering::Relaxed) == 0 {
        doorbell.store(1, Ordering::Release);
    }
}

/// The command thread's load: the share of its time spent working, not
/// waiting or parked. Kept as moving averages of the time worked and of the
/// time between wake-ups, each moved 1/8 of the way toward every new
/// sample, the weight TCP gives round-trip times (RFC 6298).
struct Load {
    /// When the thread last woke.
    woke: Cell<Option<u64>>,
    /// How long it worked after it last woke, until it ran out of work.
    worked: Cell<u64>,
    /// Average time worked per wake-up, in nanoseconds.
    busy: Cell<u64>,
    /// Average time between wake-ups, in nanoseconds.
    cycle: Cell<u64>,
}

thread_local! {
    static CMD_PARK: RefCell<Option<CmdPark>> = const { RefCell::new(None) };

    static LOAD: Load = const {
        Load {
            woke: Cell::new(None),
            worked: Cell::new(0),
            busy: Cell::new(0),
            cycle: Cell::new(0),
        }
    };
}

/// Before the command thread parks, decide from its load whether threads
/// coalesce, and if so, wait for the next batch up to [`MAX_SPIN_NANOS`].
/// Threads coalesce while it works more than half the time. In the simplest
/// queueing model (M/M/1), that is where a request waits in the queue as
/// long as it takes to serve, so queueing delay starts to dominate and fewer
/// handoffs pay for the wait. Once the average falls below it, waiting only
/// adds latency and burns CPU, so threads park at once. Time spent waiting
/// does not count as work, so waiting cannot keep itself on.
fn before_park(park: &CmdPark) {
    let _ = LOAD.try_with(|load| {
        let doorbell = &park.doorbell;
        doorbell.store(0, Ordering::Relaxed);
        let now = clock();
        if let Some(woke) = load.woke.get() {
            load.worked.set(now - woke);
        }
        let coalesce = is_busy(load.busy.get(), load.cycle.get());
        park.coalesce.store(coalesce, Ordering::Relaxed);
        if coalesce {
            spin(doorbell, now);
        }
    });
}

/// Whether working `busy` out of every `cycle` nanoseconds is more than half
/// the time.
fn is_busy(busy: u64, cycle: u64) -> bool {
    busy > cycle / 2
}

/// Move a moving average 1/8 of the way toward `sample`.
fn average(avg: u64, sample: u64) -> u64 {
    avg - avg / 8 + sample / 8
}

/// Before an I/O thread parks, wait for the next batch up to
/// [`MAX_SPIN_NANOS`] if the command thread was busy when it last parked,
/// and park at once otherwise.
fn before_io_park(doorbell: &AtomicU64, coalesce: &AtomicBool) {
    doorbell.store(0, Ordering::Relaxed);
    if coalesce.load(Ordering::Relaxed) {
        spin(doorbell, clock());
    }
}

/// Wait from `start` until a batch is sent to this thread or
/// [`MAX_SPIN_NANOS`] pass. A batch sent before the wait starts does not
/// end it, so the wait gathers more work. Yields while waiting, so a thread
/// sharing the core can run.
fn spin(doorbell: &AtomicU64, start: u64) {
    while doorbell.load(Ordering::Acquire) == 0 && clock() - start < MAX_SPIN_NANOS {
        std::thread::yield_now();
    }
}

/// Add the time worked and the time since the last wake-up to the command
/// thread's load.
fn after_unpark() {
    let _ = LOAD.try_with(|load| {
        let now = clock();
        if let Some(woke) = load.woke.replace(Some(now)) {
            let (busy, cycle) = (load.busy.get(), load.cycle.get());
            load.busy.set(average(busy, load.worked.get()));
            load.cycle.set(average(cycle, now - woke));
        }
    });
}

/// Run `f` on the command thread's park state, if it has I/O threads.
/// Never fails, even once the thread-local is gone at thread exit.
fn with_cmd_park(f: impl FnOnce(&CmdPark)) {
    let _ = CMD_PARK.try_with(|park| {
        if let Some(park) = &*park.borrow() {
            f(park);
        }
    });
}

/// Build the runtime for the command thread, which runs
/// [`serve`](super::serve). With I/O threads, it tracks its load, and waits
/// briefly for their batches before parking while busy. Without them, it
/// parks at once.
///
/// # Errors
/// Returns an error if the runtime cannot be built.
pub fn command_runtime() -> std::io::Result<runtime::Runtime> {
    runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_park(|| with_cmd_park(before_park))
        .on_thread_unpark(|| with_cmd_park(|_| after_unpark()))
        .build()
}

/// Messages for the other thread, sent together.
struct Outbox<T> {
    items: RefCell<Vec<T>>,
    signal: Signal,
    tx: mpsc::UnboundedSender<Vec<T>>,
    doorbell: Doorbell,
}

impl<T> Outbox<T> {
    fn new(tx: mpsc::UnboundedSender<Vec<T>>, doorbell: Doorbell) -> Self {
        Self {
            items: RefCell::default(),
            signal: Signal::default(),
            tx,
            doorbell,
        }
    }

    fn push(&self, msg: T) {
        let full = {
            let mut items = self.items.borrow_mut();
            items.push(msg);
            items.len() >= MAX_BATCH
        };
        if full {
            self.send();
        } else {
            self.signal.wake();
        }
    }

    fn send(&self) {
        let msgs = std::mem::take(&mut *self.items.borrow_mut());
        if !msgs.is_empty() {
            // If the other thread has stopped, its dispatcher reports it.
            let _ = self.tx.send(msgs);
            ring(&self.doorbell);
        }
    }
}

/// Send what was pushed to `outbox` and not sent yet. The first push wakes
/// this task, which then runs after the tasks that were already ready, so
/// their messages join the same send.
async fn flush<T>(outbox: Rc<Outbox<T>>) {
    while !outbox.tx.is_closed() {
        poll_fn(|cx| {
            if outbox.items.borrow().is_empty() {
                outbox.signal.register(cx.waker());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        outbox.send();
    }
}

/// A client connection as the command thread sees it.
pub enum ClientConn {
    /// The command thread owns the socket.
    Direct(Connection),
    /// An I/O thread owns the socket.
    Threaded(ThreadedConn),
}

/// The command thread's end of a socket owned by an I/O thread.
pub struct ThreadedConn {
    id: ConnId,
    batches: Rc<Queue<Batch>>,
    link: Rc<Link>,
    unwritten: Arc<Unwritten>,
}

impl ClientConn {
    /// See [`Connection::read_requests`]. Cancel-safe.
    ///
    /// # Errors
    /// Returns an error if the connection closes or fails, or for malformed RESP.
    pub async fn read_requests(&mut self, out: &mut Vec<Request>) -> Result<usize> {
        match self {
            ClientConn::Direct(conn) => conn.read_requests(out).await,
            ClientConn::Threaded(conn) => conn.read_requests(out).await,
        }
    }

    /// Send `reply` and leave it empty, ready for the next batch.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_reply(&mut self, reply: &mut Reply) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => {
                conn.write_reply(reply).await?;
                // Clearing also releases shared values, so an idle connection holds none.
                reply.clear();
            }
            ClientConn::Threaded(conn) => {
                conn.send(ToSocket::Reply(std::mem::take(reply), Vec::new()))?;
            }
        }
        Ok(())
    }

    /// Send the replies for a finished batch of `requests`, leaving both
    /// empty for the next batch.
    ///
    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn finish_batch(
        &mut self,
        reply: &mut Reply,
        requests: &mut Vec<Request>,
    ) -> Result<()> {
        match self {
            ClientConn::Direct(_) if reply.is_empty() => Ok(()),
            ClientConn::Direct(_) => self.write_reply(reply).await,
            ClientConn::Threaded(conn) => conn.send(ToSocket::Reply(
                std::mem::take(reply),
                std::mem::take(requests),
            )),
        }
    }

    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_value(&mut self, value: &Value) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => conn.write_value(value).await,
            ClientConn::Threaded(conn) => {
                let mut buf = Vec::new();
                encode_into(value, &mut buf);
                conn.push(buf).await
            }
        }
    }

    /// # Errors
    /// Returns an error if the connection fails.
    pub async fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        match self {
            ClientConn::Direct(conn) => conn.write_all(bytes).await,
            ClientConn::Threaded(conn) => conn.push(bytes.to_vec()).await,
        }
    }
}

impl ThreadedConn {
    async fn read_requests(&mut self, out: &mut Vec<Request>) -> Result<usize> {
        let Some(batch) = self.batches.recv().await else {
            bail!("Connection closed");
        };
        self.link
            .outbox
            .push(ToIo::Socket(self.id, ToSocket::Credit));
        let (requests, consumed) = batch?;
        *out = requests;
        Ok(consumed)
    }

    fn send(&self, msg: ToSocket) -> Result<()> {
        // `closed` is set on the I/O thread before the queue hears of it.
        if self.batches.closed.get() || self.unwritten.closed.load(Ordering::Acquire) {
            bail!("Connection closed");
        }
        self.link.outbox.push(ToIo::Socket(self.id, msg));
        Ok(())
    }

    /// Send bytes that answer no request, waiting while too many are unwritten.
    async fn push(&self, bytes: Vec<u8>) -> Result<()> {
        self.unwritten
            .bytes
            .fetch_add(bytes.len(), Ordering::AcqRel);
        self.send(ToSocket::Bytes(bytes))?;
        while self.unwritten.bytes.load(Ordering::Acquire) > MAX_UNWRITTEN {
            if self.unwritten.closed.load(Ordering::Acquire) {
                bail!("Connection closed");
            }
            self.unwritten.drained.notified().await;
        }
        Ok(())
    }
}

impl Drop for ThreadedConn {
    fn drop(&mut self) {
        self.link.conns.borrow_mut().remove(&self.id);
        if !self.batches.closed.get() {
            self.link.outbox.push(ToIo::Close(self.id));
        }
    }
}

/// The command thread's end of one I/O thread.
struct Link {
    outbox: Rc<Outbox<ToIo>>,
    conns: RefCell<Map<Rc<Queue<Batch>>>>,
    stopped: Cell<bool>,
}

/// Deliver each I/O-thread message to its connection.
async fn dispatch_to_conns(link: Rc<Link>, mut rx: mpsc::UnboundedReceiver<Vec<ToCmd>>) {
    while let Some(msgs) = rx.recv().await {
        let conns = link.conns.borrow();
        for msg in msgs {
            match msg {
                ToCmd::Batch(id, batch) => {
                    if let Some(batches) = conns.get(&id) {
                        batches.push(batch);
                    }
                }
                ToCmd::Closed(id) => {
                    if let Some(batches) = conns.get(&id) {
                        batches.close();
                    }
                }
            }
        }
    }
    link.stopped.set(true);
    for batches in link.conns.borrow().values() {
        batches.close();
    }
}

/// The I/O threads, which take new connections in turn. Must be started
/// on a [`LocalSet`].
pub struct IoThreads {
    links: Vec<Rc<Link>>,
    flushes: Vec<AbortHandle>,
    next: Cell<usize>,
    next_id: Cell<ConnId>,
}

impl IoThreads {
    /// # Errors
    /// Returns an error if a thread or its runtime cannot be started.
    pub fn start(count: usize) -> Result<Self> {
        let cmd_doorbell = Doorbell::default();
        let coalesce = Coalesce::default();
        // Built first, so a failed start drops it and stops the threads
        // already started.
        let mut pool = Self {
            links: Vec::with_capacity(count),
            flushes: Vec::with_capacity(count),
            next: Cell::new(0),
            next_id: Cell::new(0),
        };
        for i in 0..count {
            let doorbell = Doorbell::default();
            let (parked, coalescing) = (Arc::clone(&doorbell), Arc::clone(&coalesce));
            let runtime = runtime::Builder::new_current_thread()
                .enable_io()
                .on_thread_park(move || before_io_park(&parked, &coalescing))
                .build()?;
            let cmd_doorbell = Arc::clone(&cmd_doorbell);
            let (to_io, from_cmd) = mpsc::unbounded_channel();
            let (to_cmd, from_io) = mpsc::unbounded_channel();
            std::thread::Builder::new()
                .name(format!("io-thread-{}", i + 1))
                .spawn(move || {
                    LocalSet::new()
                        .block_on(&runtime, run_io_thread(from_cmd, to_cmd, cmd_doorbell));
                })?;
            let link = Rc::new(Link {
                outbox: Rc::new(Outbox::new(to_io, doorbell)),
                conns: RefCell::default(),
                stopped: Cell::new(false),
            });
            let flush = tokio::task::spawn_local(flush(Rc::clone(&link.outbox)));
            pool.flushes.push(flush.abort_handle());
            tokio::task::spawn_local(dispatch_to_conns(Rc::clone(&link), from_io));
            pool.links.push(link);
        }
        // `start` runs on the command thread, whose park hook reads this.
        // Set only once every thread has started, so a failed start leaves
        // the hook idle, and cleared on drop.
        CMD_PARK.with(|park| {
            *park.borrow_mut() = Some(CmdPark {
                doorbell: cmd_doorbell,
                coalesce,
            });
        });
        Ok(pool)
    }

    /// Move `stream` to the next I/O thread, and return the command
    /// thread's end of it.
    ///
    /// # Errors
    /// Returns an error if the socket cannot be moved or the thread is gone.
    pub fn assign(&self, stream: TcpStream) -> Result<ClientConn> {
        let i = self.next.get();
        self.next.set((i + 1) % self.links.len());
        let link = &self.links[i];
        if link.stopped.get() {
            bail!("I/O thread {} has stopped", i + 1);
        }
        let stream = stream.into_std()?;
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let batches = Rc::new(Queue::default());
        link.conns.borrow_mut().insert(id, Rc::clone(&batches));
        let unwritten = Arc::new(Unwritten::default());
        link.outbox
            .push(ToIo::Open(id, stream, SocketEnd(Arc::clone(&unwritten))));
        Ok(ClientConn::Threaded(ThreadedConn {
            id,
            batches,
            link: Rc::clone(link),
            unwritten,
        }))
    }
}

impl Drop for IoThreads {
    /// Stops the I/O threads, even while connections still hold their
    /// links: each thread's dispatcher then marks it stopped. Replies not
    /// yet written are dropped with their sockets. A later
    /// runtime on this thread without I/O threads parks at once, and one
    /// with new I/O threads starts its load afresh.
    fn drop(&mut self) {
        for link in &self.links {
            link.outbox.push(ToIo::Stop);
            link.outbox.send();
        }
        for flush in &self.flushes {
            flush.abort();
        }
        let _ = CMD_PARK.try_with(|park| park.borrow_mut().take());
        let _ = LOAD.try_with(|load| {
            load.woke.set(None);
            load.worked.set(0);
            load.busy.set(0);
            load.cycle.set(0);
        });
    }
}

type Sockets = Rc<RefCell<Map<Rc<Queue<ToSocket>>>>>;

/// Forgets a socket and tells the command thread it closed once dropped:
/// when its task ends, even by panic.
struct SocketTask {
    id: ConnId,
    sockets: Sockets,
    outbox: Rc<Outbox<ToCmd>>,
}

impl Drop for SocketTask {
    fn drop(&mut self) {
        self.sockets.borrow_mut().remove(&self.id);
        self.outbox.push(ToCmd::Closed(self.id));
    }
}

/// Serve the sockets the command thread sends until it stops.
async fn run_io_thread(
    mut rx: mpsc::UnboundedReceiver<Vec<ToIo>>,
    tx: mpsc::UnboundedSender<Vec<ToCmd>>,
    doorbell: Doorbell,
) {
    let outbox = Rc::new(Outbox::new(tx, doorbell));
    tokio::task::spawn_local(flush(Rc::clone(&outbox)));
    let sockets: Sockets = Rc::default();
    while let Some(msgs) = rx.recv().await {
        for msg in msgs {
            match msg {
                ToIo::Open(id, stream, end) => {
                    let inbox = Rc::new(Queue::default());
                    sockets.borrow_mut().insert(id, Rc::clone(&inbox));
                    let task = SocketTask {
                        id,
                        sockets: Rc::clone(&sockets),
                        outbox: Rc::clone(&outbox),
                    };
                    tokio::task::spawn_local(async move {
                        run_socket(id, stream, &inbox, &task.outbox, &end.0).await;
                        drop(task);
                    });
                }
                ToIo::Socket(id, msg) => {
                    if let Some(inbox) = sockets.borrow().get(&id) {
                        inbox.push(msg);
                    }
                }
                ToIo::Close(id) => {
                    if let Some(inbox) = sockets.borrow().get(&id) {
                        inbox.close();
                    }
                }
                ToIo::Stop => return,
            }
        }
    }
}

/// Serve one socket on an I/O thread until it fails or the command thread
/// drops its end.
async fn run_socket(
    id: ConnId,
    stream: std::net::TcpStream,
    inbox: &Queue<ToSocket>,
    outbox: &Outbox<ToCmd>,
    unwritten: &Unwritten,
) {
    let Ok(stream) = TcpStream::from_std(stream) else {
        return;
    };
    let mut conn = Connection::new(stream);
    let mut batch = Vec::new();
    // Only the latest batch is read ahead; the rest waits in the socket.
    let mut credit = true;
    let mut reading = true;
    loop {
        tokio::select! {
            read = conn.read_requests(&mut batch), if reading && credit => {
                let msg = read.map(|consumed| (std::mem::take(&mut batch), consumed));
                // After a read error, only replies (such as the error) remain.
                reading = msg.is_ok();
                credit = false;
                outbox.push(ToCmd::Batch(id, msg));
            }
            msg = inbox.recv() => {
                let written = match msg {
                    Some(ToSocket::Credit) => {
                        credit = true;
                        Ok(())
                    }
                    Some(ToSocket::Reply(reply, _requests)) if reply.is_empty() => Ok(()),
                    Some(ToSocket::Reply(reply, _requests)) => conn.write_reply(&reply).await,
                    Some(ToSocket::Bytes(bytes)) => {
                        let written = conn.write_all(&bytes).await;
                        let before = unwritten.bytes.fetch_sub(bytes.len(), Ordering::AcqRel);
                        if before > MAX_UNWRITTEN {
                            unwritten.drained.notify_one();
                        }
                        written
                    }
                    None => return,
                };
                if written.is_err() {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::time::Duration;

    use tokio::task::LocalSet;

    use super::{average, command_runtime, is_busy, IoThreads};

    #[test]
    fn dropping_the_pool_stops_its_threads() {
        let runtime = command_runtime().unwrap();
        LocalSet::new().block_on(&runtime, async {
            let pool = IoThreads::start(2).unwrap();
            let links: Vec<_> = pool.links.iter().map(Rc::clone).collect();
            drop(pool);
            tokio::time::timeout(Duration::from_secs(5), async {
                while !links.iter().all(|link| link.stopped.get()) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("I/O threads still running after the pool dropped");
        });
    }

    #[test]
    fn busy_above_half_the_cycle() {
        assert!(!is_busy(0, 1_000));
        assert!(!is_busy(500, 1_000));
        assert!(is_busy(501, 1_000));
        assert!(is_busy(1_000, 1_000));
    }

    #[test]
    fn average_moves_an_eighth_toward_the_sample() {
        assert_eq!(average(0, 8_000), 1_000);
        assert_eq!(average(8_000, 0), 7_000);
        assert_eq!(average(4_000, 4_000), 4_000);
    }

    #[test]
    fn average_converges_to_a_steady_sample() {
        let avg = (0..100).fold(0, |avg, _| average(avg, 10_000));
        assert!((9_900..=10_000).contains(&avg), "{avg}");
    }
}
