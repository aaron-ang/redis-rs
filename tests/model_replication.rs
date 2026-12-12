//! A Stateright model of the replication protocol: one leader and two
//! replicas, a client that writes, waits and moves leadership around, and a
//! network whose links break, checked by breadth-first search to a bounded
//! depth.
//!
//! The decisions that depend only on plain values (whether a replica may
//! continue, the join cap, `WAIT`'s count, the `FAILOVER` target, when a
//! `PSYNC` is refused, and how a replication ID changes) are the server's
//! own, from `redis_rs::replication_decide`, so a change to one is checked
//! here. The rest is copied by hand from code that does I/O: each such rule
//! says `mirrors:` and the function in `src` it copies, so the two can be
//! kept in sync. What the model leaves out, and why:
//!
//! - Offsets count stream entries, not bytes. Every entry is one write or a
//!   `REPLCONF GETACK *`, each one unit long, so offsets compare as the real
//!   ones do.
//! - The dataset is the stream applied so far, so "the data equals the
//!   leader's prefix" is a comparison of logs.
//! - A replication link is a TCP connection: reliable and ordered until it
//!   breaks, and independent of every other connection, even one between
//!   the same two nodes. Each has an ID its replica picks, and each message
//!   on it carries the ID and a sequence number. The network itself is
//!   unordered. A node leaves a message that is not yet its turn on a live
//!   connection in the network, untouched, so Stateright does not count the
//!   delivery, and takes and ignores one for a connection already gone. So
//!   messages race across connections as they do on real sockets. A link
//!   breaks by a timeout (`Timer::Break`), a reset (`Timer::Reset`), or a
//!   close from the other end. A lossy network may also drop any message,
//!   which stalls its connection until it breaks.
//! - The handshake is the `PSYNC` alone: `PING` and `REPLCONF` change no
//!   replication state.
//! - No `PING`s, `MULTI` blocks, `SELECT`s, snapshot sharing, backlog TTL,
//!   output buffer limits, or AOF restarts after a full resync (the restart
//!   is taken to succeed at once): none changes which history a node holds.
//!   Every node starts with a backlog, as a leader has one from its first
//!   replica on. `FAILOVER ... FORCE` is left out, as it hands over to a
//!   replica that may lack writes by design.
//! - Timeouts are timers that may fire at any point, so every interleaving
//!   of a timeout with the other events is explored. Only replicas time a
//!   link out: a leader drops a replica when the replica closes it, not on
//!   its own replication timeout, so a replica whose close was lost stays
//!   counted.
//!
//! The tests that `cargo test` runs search to small depths, so they finish
//! in seconds. The ignored `deep_*` tests search further; run them with
//! `cargo test --release --test model_replication -- --ignored`, under a
//! memory cap, as each holds every state it has seen. `MODEL_DEPTH` sets
//! the depth of any of them, and `MODEL_DEPTH_<TEST>` (such as
//! `MODEL_DEPTH_DEEP_MIXED`) that of one test, over `MODEL_DEPTH`.

use std::borrow::Cow;
use std::time::Instant;

use redis_rs::replication_decide as decide;
use stateright::actor::{model_timeout, Actor, ActorModel, Id, LossyNetwork, Network, Out};
use stateright::{Checker, Expectation, Model};

/// A replication ID: the node that made it, and how many it made before.
/// Real IDs are random, so no two nodes ever make the same one.
type Replid = (u8, u8);

/// One unit of the replication stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Entry {
    /// A write, by its ID.
    Write(u8),
    /// `REPLCONF GETACK *`, which `WAIT` and `WAITAOF` publish.
    GetAck,
}

/// Ghost state: the writes a `FAILOVER` target must keep once it takes
/// over.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Hold {
    /// Those its old leader acknowledged to a `WAIT` that counted it.
    acked: Vec<u8>,
    /// Every write its old leader had.
    all: Vec<u8>,
}

/// What a replica sends its leader.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Up {
    /// `PSYNC replid offset [FAILOVER]`, with `has` the offset reached (the
    /// real one asks for `has + 1`). `hold` is ghost state.
    Psync {
        replid: Option<Replid>,
        has: usize,
        failover: bool,
        hold: Hold,
    },
    /// `REPLCONF ACK offset FACK fsynced`.
    Ack { offset: usize, fsynced: usize },
    /// The replica closed the connection.
    Close,
}

/// What a leader sends its replica.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Down {
    /// `+FULLRESYNC replid offset` and the snapshot.
    FullResync {
        replid: Replid,
        snapshot: Vec<Entry>,
    },
    /// `+CONTINUE replid`. `prefix` is ghost state: the leader's stream up
    /// to the offset the replica continues from.
    Continue { replid: Replid, prefix: Vec<Entry> },
    /// An error reply to `PSYNC`.
    PsyncErr,
    /// The stream entry at offset `at`.
    Stream { at: usize, entry: Entry },
    /// The leader closed the connection.
    Close,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Msg {
    // From the client.
    Write(u8),
    /// `WAIT n` (or `WAITAOF 0 n` if `aof`) for the write that reached
    /// `offset`.
    Wait {
        write: u8,
        offset: usize,
        n: u8,
        aof: bool,
    },
    Failover {
        to: Option<Id>,
        timeout: bool,
    },
    FailoverAbort,
    ReplicaOf(Id),
    ReplicaOfNoOne,

    /// To the client: the write took, reaching `offset`.
    WriteOk {
        write: u8,
        offset: usize,
    },

    /// The `seq`th message up replication connection `conn`.
    Up {
        conn: u8,
        seq: u8,
        msg: Up,
    },
    /// The `seq`th message down replication connection `conn`.
    Down {
        conn: u8,
        seq: u8,
        msg: Down,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Timer {
    /// `Follower::run` retries after `RECONNECT_DELAY`.
    Reconnect,
    /// `Follower::stream` acknowledges every `ACK_INTERVAL`.
    Ack,
    /// The leader went silent for the replication timeout.
    Break,
    /// The connection was reset.
    Reset,
    /// `appendfsync everysec` fsyncs the AOF.
    Fsync,
    /// The `WAIT` for this write times out. The client sends at most one
    /// `WAIT` per write, so the write names it.
    Wait(u8),
    /// `failover::watch` checks every `CHECK_PERIOD`.
    FailoverCheck,
    /// The `FAILOVER TIMEOUT` passes.
    FailoverTimeout,
}

/// What the client may do next.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Op {
    Write(Id),
    Wait {
        n: u8,
        aof: bool,
    },
    Failover {
        node: Id,
        to: Option<Id>,
        timeout: bool,
    },
    FailoverAbort(Id),
    ReplicaOf(Id, Id),
    ReplicaOfNoOne(Id),
}

/// A replica as its leader's hub sees it (`replication::Replica`), with
/// the connection's sequence numbers each way.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Replica {
    node: Id,
    conn: u8,
    acked: usize,
    aof_acked: usize,
    sent: u8,
    received: u8,
}

/// `role::LeaderLink`, reduced to what decides what a replica does next.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Link {
    /// Waiting to reconnect (`LinkState::Connect`).
    Down,
    /// `PSYNC` sent on `conn`, no reply yet.
    Handshake(u8),
    /// Synced on `conn` (`LinkState::Connected`).
    Up(u8),
}

/// `failover::FailoverState`, with what it hands over to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Failover {
    None,
    WaitForSync { to: Option<Id> },
    InProgress,
}

/// Why a replica's link failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cause {
    /// The silence deadline in `Follower::replicate`, which drops a `PSYNC`
    /// unanswered.
    Timeout,
    /// A reset, which fails the read of a `PSYNC` reply.
    Reset,
    /// The leader closed the connection, or refused the `PSYNC`: the read
    /// fails, and the leader keeps no replica to close.
    Closed,
}

/// What a node does with a message from the network.
enum Delivery {
    /// Act on it.
    Take,
    /// Take it and ignore it: its connection is gone.
    Discard,
    /// Leave it in the network: it is not its turn yet.
    Hold,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Pending {
    write: u8,
    offset: usize,
    n: u8,
    aof: bool,
}

// The flags are independent ghost observations, not a state machine.
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Node {
    // `ReplicationHub`.
    replid: Replid,
    /// `previous_id`: the ID before the last change, and the offset its
    /// stream ended at.
    prev: Option<(Replid, usize)>,
    /// The stream applied, which is also the dataset: its length is the
    /// offset.
    log: Vec<Entry>,
    /// The offset just before the backlog's first entry.
    backlog: usize,
    /// Replicas, oldest first.
    replicas: Vec<Replica>,
    /// The connections each node opened to this one whose `PSYNC` arrived,
    /// as bits by connection ID, so a later message on one that is gone is
    /// told from one sent before its `PSYNC` arrived.
    opened: [u8; NODES],
    replids_made: u8,

    // `Role` and the follower.
    leader: Option<Id>,
    psync_replid: Option<Replid>,
    link: Link,
    /// Sequence numbers on the link to the leader.
    sent: u8,
    received: u8,
    conns_made: u8,
    breaks_left: u8,
    failover: Failover,
    /// Whether writes are paused, as `Clients::pause_for_failover`.
    paused: bool,
    /// Writes held by the pause, from the client.
    held: Vec<(u8, Id)>,

    // A replica's view of its own AOF and acknowledgements.
    fsynced: usize,
    last_ack: Option<(usize, usize)>,

    /// `WAIT`s blocked on this node.
    waits: Vec<Pending>,

    // Ghost state, read only by the properties.
    /// Writes whose `WAIT` (or `WAITAOF`, if marked) this node answered
    /// with enough replicas, and the replicas it counted.
    acked: Vec<(u8, bool, Vec<Id>)>,
    /// The writes this node must hold while it leads, having taken over in
    /// a `FAILOVER`.
    must_hold: Hold,
    /// The leader this node last synced from.
    synced_from: Option<Id>,
    /// Whether this node continued a stream it did not have the start of.
    bad_continue: bool,
    /// Whether a connection delivered a message out of its turn, or a
    /// stream entry for an offset other than this node's, which would mean
    /// a sync left it at another offset than its leader thought.
    out_of_order: bool,
    /// Whether this node continued a stream, and under a new ID.
    continued: bool,
    continued_new_id: bool,
    /// Whether a `FAILOVER` on this node was aborted.
    aborted: bool,
    /// Whether a `WAIT` reply counted more replicas than acknowledged.
    overcounted: bool,
    /// Whether this node took over in a `FAILOVER` after syncing from
    /// another leader.
    moved_target: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Client {
    writes_left: u8,
    waits_left: u8,
    failovers_left: u8,
    aborts_left: u8,
    replicaofs_left: u8,
    next_write: u8,
    /// The last write a leader accepted, where, and its offset there.
    last: Option<(u8, Id, usize)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum State {
    Node(Box<Node>),
    Client(Client),
}

#[derive(Clone, Copy, Debug)]
struct Config {
    /// Stream entries a backlog keeps (`Backlog::size`).
    backlog: usize,
    /// A replica's hard output limit in entries (`REPLICA_LIMIT.hard`). At
    /// or below `backlog` it has no effect, as a hub raises it to the
    /// backlog's size: a replica may then continue at most half the
    /// backlog behind, as when a large backlog exceeds the limit.
    hard_limit: usize,
    /// Breaks each replica's link may take.
    breaks: u8,
    /// Whether replicas run an AOF, so `WAITAOF` applies.
    aof: bool,
    writes: u8,
    waits: u8,
    failovers: u8,
    aborts: u8,
    replicaofs: u8,
    lossy: bool,
    /// Whether a `FAILOVER` may carry a `TIMEOUT`.
    failover_timeout: bool,
    /// The most connections a node may open, to bound refused retries. A
    /// node that reaches it stops reconnecting, so a failover waiting on
    /// its `PSYNC` stays in progress.
    max_conns: u8,
}

const NODES: usize = 3;

#[derive(Clone)]
enum Role {
    Node(Config),
    Client(Config),
}

fn ids() -> impl Iterator<Item = Id> {
    (0..NODES).map(Id::from)
}

impl Hold {
    fn kept(writes: &[u8], node: &Node) -> bool {
        writes.iter().all(|w| node.writes().any(|x| x == *w))
    }

    fn acked_kept_by(&self, node: &Node) -> bool {
        Self::kept(&self.acked, node)
    }

    fn all_kept_by(&self, node: &Node) -> bool {
        Self::kept(&self.all, node)
    }
}

impl Replica {
    fn send(&mut self, msg: Down, o: &mut Out<Role>) {
        o.send(
            self.node,
            Msg::Down {
                conn: self.conn,
                seq: self.sent,
                msg,
            },
        );
        self.sent += 1;
    }

    fn acked_offset(&self, aof: bool) -> usize {
        if aof {
            self.aof_acked
        } else {
            self.acked
        }
    }
}

impl Node {
    fn offset(&self) -> usize {
        self.log.len()
    }

    fn is_leader(&self) -> bool {
        self.leader.is_none()
    }

    fn writes(&self) -> impl Iterator<Item = u8> + '_ {
        self.log.iter().filter_map(|e| match e {
            Entry::Write(w) => Some(*w),
            Entry::GetAck => None,
        })
    }

    /// The stream this node holds under `replid`, if it knows the ID.
    fn history(&self, replid: Replid) -> Option<&[Entry]> {
        if self.replid == replid {
            return Some(&self.log);
        }
        match self.prev {
            Some((prev, end)) if prev == replid => Some(&self.log[..end]),
            _ => None,
        }
    }

    fn new_replid(&mut self, me: Id) -> Replid {
        self.replids_made += 1;
        (u8::try_from(usize::from(me)).unwrap(), self.replids_made)
    }

    /// Send `msg` up the link to the leader.
    fn send_up(&mut self, conn: u8, msg: Up, o: &mut Out<Role>) {
        if let Some(leader) = self.leader {
            o.send(
                leader,
                Msg::Up {
                    conn,
                    seq: self.sent,
                    msg,
                },
            );
            self.sent += 1;
        }
    }

    /// `ReplicationHub::publish`: append to the stream, trim the backlog
    /// (`Backlog::push`), and forward to every replica.
    ///
    /// mirrors: `src/network/replication.rs::Backlog::push`. The real
    /// backlog trims whole chunks of bytes, keeping at least its size, so
    /// it is not shared; here it keeps exactly `cfg.backlog` entries.
    fn publish(&mut self, cfg: &Config, entry: Entry, o: &mut Out<Role>) {
        self.log.push(entry);
        let at = self.log.len() - 1;
        self.backlog = self.backlog.max(self.log.len().saturating_sub(cfg.backlog));
        for r in &mut self.replicas {
            r.send(Down::Stream { at, entry }, o);
        }
    }

    /// `ReplicationHub::disconnect_replicas`.
    fn disconnect_replicas(&mut self, o: &mut Out<Role>) {
        for mut r in self.replicas.drain(..) {
            r.send(Down::Close, o);
        }
    }

    /// The nodes whose connections `ReplicationHub::num_acked` (or
    /// `num_aof_acked`) counts: every model replica is online once
    /// registered.
    fn acked_by(&self, offset: usize, aof: bool) -> Vec<Id> {
        let mut by: Vec<Id> = self
            .replicas
            .iter()
            .filter(|r| r.acked_offset(aof) >= offset)
            .map(|r| r.node)
            .collect();
        by.sort_unstable();
        by.dedup();
        by
    }

    /// `ReplicationHub::num_acked` (or `num_aof_acked`), which counts
    /// connections, not nodes. Every model replica is online once
    /// registered.
    fn num_acked(&self, offset: usize, aof: bool) -> usize {
        let acks = self.replicas.iter().map(|r| (true, r.acked_offset(aof)));
        decide::num_acked(acks, offset)
    }

    /// The reference count a `WAIT` reply checks against, worked out per
    /// node rather than as `num_acked` does: the distinct nodes that
    /// acknowledged `offset`, each counted once per connection that did.
    /// Redis counts connections too, so a replica that reconnected before
    /// its old connection was unregistered counts twice, and that is
    /// allowed here. A stale connection keeps its acknowledgement even if
    /// its node has since lost the write, as Redis' does.
    fn may_count(&self, offset: usize, aof: bool) -> usize {
        let by = self.acked_by(offset, aof);
        let conns = |node: Id| {
            self.replicas
                .iter()
                .filter(|r| r.node == node && r.acked_offset(aof) >= offset)
                .count()
        };
        by.iter().map(|&node| conns(node)).sum()
    }

    /// Note a `WAIT` reply, which counts `num_acked` replicas.
    fn wait_replied(&mut self, w: &Pending) {
        if self.num_acked(w.offset, w.aof) > self.may_count(w.offset, w.aof) {
            self.overcounted = true;
        }
    }

    /// Note a `WAIT` answered with enough replicas.
    fn wait_acked(&mut self, w: &Pending) {
        self.wait_replied(w);
        let by = self.acked_by(w.offset, w.aof);
        self.acked.push((w.write, w.aof, by));
    }

    /// Answer the `WAIT`s now satisfied, as `handle_wait`'s loop does on
    /// each acknowledgement. With `all`, end every `WAIT` (an unblock):
    /// those satisfied count as served, as `ready_check` decides, and the
    /// rest fail.
    ///
    /// mirrors: `src/network/server/replication_commands.rs::handle_wait`,
    /// whose blocking and timeout are I/O; only the count is shared.
    fn serve_waits(&mut self, all: bool, o: &mut Out<Role>) {
        let waits = std::mem::take(&mut self.waits);
        for w in waits {
            if self.num_acked(w.offset, w.aof) >= usize::from(w.n) {
                self.wait_acked(&w);
                o.cancel_timer(Timer::Wait(w.write));
            } else if all {
                o.cancel_timer(Timer::Wait(w.write));
            } else {
                self.waits.push(w);
            }
        }
    }

    /// `role::Role::stop_following`: cancel the follower, closing its
    /// connection.
    ///
    /// mirrors: `src/network/role.rs::Role::stop_following`, which cancels
    /// a task.
    fn stop_following(&mut self, o: &mut Out<Role>) -> bool {
        if self.leader.is_none() {
            return false;
        }
        if let Link::Handshake(conn) | Link::Up(conn) = self.link {
            self.send_up(conn, Up::Close, o);
        }
        self.leader = None;
        self.link = Link::Down;
        for timer in [
            Timer::Reconnect,
            Timer::Ack,
            Timer::Break,
            Timer::Reset,
            Timer::Fsync,
        ] {
            o.cancel_timer(timer);
        }
        true
    }

    /// mirrors: `src/network/role.rs::replicaof`, which starts a follower
    /// task.
    fn replicaof(&mut self, cfg: &Config, target: Id, o: &mut Out<Role>) {
        if self.leader == Some(target) {
            return;
        }
        if !self.stop_following(o) {
            // `replicationCacheMasterUsingMyself`; no AOF goes stale here.
            self.psync_replid = Some(self.replid);
        }
        // `client.unblock(Unblock::RoleChange)`.
        self.serve_waits(true, o);
        // `follow` and `ReplicationHub::become_replica`: the replicas stay.
        self.leader = Some(target);
        self.link = Link::Down;
        self.last_ack = None;
        self.must_hold = Hold::default();
        o.set_timer(Timer::Reconnect, model_timeout());
        if self.breaks_left > 0 {
            o.set_timer(Timer::Break, model_timeout());
            o.set_timer(Timer::Reset, model_timeout());
        }
        if cfg.aof {
            o.set_timer(Timer::Fsync, model_timeout());
        }
    }

    /// `role::replicaof_no_one` and `ReplicationHub::become_leader`, with
    /// its `decide::shift_replid`.
    ///
    /// mirrors: `src/network/role.rs::replicaof_no_one`, which stops a
    /// follower task.
    fn replicaof_no_one(&mut self, me: Id, o: &mut Out<Role>) {
        if !self.stop_following(o) {
            return;
        }
        self.psync_replid = None;
        let (new, offset) = (self.new_replid(me), self.offset());
        self.prev = Some(decide::shift_replid(&mut self.replid, new, offset));
        self.disconnect_replicas(o);
    }

    /// `failover::clear`, which ends the pause: the writes it held run, or
    /// fail with `READONLY` on what is now a replica.
    ///
    /// mirrors: `src/network/failover.rs::clear`, as do `abort_failover`
    /// and `psync_replied` its `abort` and `psync_replied`: they drive tasks
    /// and the client pause.
    fn clear_failover(&mut self, cfg: &Config, o: &mut Out<Role>) {
        self.failover = Failover::None;
        self.paused = false;
        o.cancel_timer(Timer::FailoverCheck);
        o.cancel_timer(Timer::FailoverTimeout);
        for (write, client) in std::mem::take(&mut self.held) {
            self.write(cfg, write, client, o);
        }
    }

    /// `failover::abort`.
    fn abort_failover(&mut self, cfg: &Config, me: Id, o: &mut Out<Role>) {
        if self.failover == Failover::None {
            return;
        }
        self.aborted = true;
        if self.failover == Failover::InProgress {
            self.replicaof_no_one(me, o);
        }
        self.clear_failover(cfg, o);
    }

    /// `failover::psync_replied`.
    fn psync_replied(&mut self, cfg: &Config, me: Id, accepted: bool, o: &mut Out<Role>) {
        if self.failover != Failover::InProgress {
            return;
        }
        if accepted {
            self.clear_failover(cfg, o);
        } else {
            self.abort_failover(cfg, me, o);
        }
    }

    /// `ReplicationHub::caught_up`: the target, if it acknowledged the
    /// whole stream, or else the oldest replica that did.
    fn caught_up(&self, to: Option<Id>) -> Option<Id> {
        let oldest_first = self.replicas.iter().map(|r| (r.node, r.acked));
        let is_target = to.map(|to| move |node: &Id| *node == to);
        decide::caught_up(oldest_first, is_target, self.offset())
    }

    /// `failover::update`, short of the timeout, which its own timer
    /// handles. No list effects are pending here, so it is always settled.
    ///
    /// mirrors: `src/network/failover.rs::update`, which reads the clock
    /// and the list effects; the target is `decide::caught_up`.
    fn update_failover(&mut self, cfg: &Config, o: &mut Out<Role>) {
        let Failover::WaitForSync { to } = self.failover else {
            return;
        };
        let Some(target) = self.caught_up(to) else {
            return;
        };
        // `hand_over`.
        o.cancel_timer(Timer::FailoverCheck);
        o.cancel_timer(Timer::FailoverTimeout);
        self.failover = Failover::InProgress;
        self.replicaof(cfg, target, o);
    }

    /// The link to the leader failed: `Follower::replicate` returns an
    /// error and `Follower::run` retries. Unless it timed out, a failure
    /// while `PSYNC` waits for its reply fails the read, so a failover ends
    /// there too (`Follower::psync`).
    ///
    /// mirrors: `src/network/follower.rs::Follower::run`, which retries on
    /// a socket error.
    fn link_failed(&mut self, cfg: &Config, me: Id, cause: Cause, o: &mut Out<Role>) {
        let conn = match self.link {
            Link::Down => return,
            Link::Handshake(conn) | Link::Up(conn) => conn,
        };
        let handshake = matches!(self.link, Link::Handshake(_));
        if cause != Cause::Closed {
            self.send_up(conn, Up::Close, o);
        }
        self.link = Link::Down;
        o.cancel_timer(Timer::Ack);
        o.set_timer(Timer::Reconnect, model_timeout());
        if handshake && cause != Cause::Timeout {
            self.psync_replied(cfg, me, false, o);
        }
    }

    /// mirrors: `src/network/follower.rs::Follower::ack`, which writes to
    /// the socket.
    fn ack(&mut self, conn: u8, o: &mut Out<Role>) {
        let (offset, fsynced) = (self.offset(), self.fsynced);
        self.last_ack = Some((offset, fsynced));
        self.send_up(conn, Up::Ack { offset, fsynced }, o);
    }

    /// A write from `client`: refused on a replica (`READONLY`), and held
    /// while a failover pauses writes.
    ///
    /// mirrors: `src/network/clients.rs::Clients::pause_for_failover`,
    /// which holds the client.
    fn write(&mut self, cfg: &Config, write: u8, client: Id, o: &mut Out<Role>) {
        if self.paused {
            self.held.push((write, client));
        } else if self.is_leader() {
            self.publish(cfg, Entry::Write(write), o);
            let offset = self.offset();
            o.send(client, Msg::WriteOk { write, offset });
        }
    }

    /// `ServerConnection::handle_psync` and `start_replication`, with
    /// `ReplicationHub::partial_sync` and `full_sync`.
    #[allow(clippy::too_many_arguments)]
    fn on_psync(
        &mut self,
        cfg: &Config,
        me: Id,
        src: Id,
        conn: u8,
        replid: Option<Replid>,
        has: usize,
        failover: bool,
        hold: Hold,
        o: &mut Out<Role>,
    ) {
        self.opened[usize::from(src)] |= 1 << conn;
        let mut replica = Replica {
            node: src,
            conn,
            acked: 0,
            aof_acked: 0,
            sent: 0,
            received: 1,
        };
        if failover {
            let refusal = decide::failover_psync_refusal(
                self.is_leader(),
                replid == Some(self.replid),
                self.failover != Failover::None,
            );
            if refusal.is_some() {
                replica.send(Down::PsyncErr, o);
                return;
            }
            self.replicaof_no_one(me, o);
            // A `REPLICAOF` may move the target to another leader midway,
            // and neither Redis nor `handle_psync` checks what it then
            // holds, so the guarantee is only for a stream from the leader
            // handing over.
            if self.synced_from == Some(src) {
                self.must_hold = hold;
            } else {
                self.moved_target = true;
            }
        }
        // `check_syncable`.
        let link_down = self.leader.is_some() && !matches!(self.link, Link::Up(_));
        if decide::sync_refusal(self.failover != Failover::None, link_down).is_some() {
            replica.send(Down::PsyncErr, o);
            return;
        }
        // `partial_sync`.
        let known = replid.is_some_and(|replid| {
            let prev = self.prev.as_ref().map(|(prev, end)| (prev, *end));
            decide::knows_stream(&replid, has, &self.replid, prev)
        });
        // `max_join_backlog`: a replica further behind than half its hard
        // output limit, which a hub raises to the backlog's size, resyncs
        // in full.
        let max_join = decide::max_join_backlog(decide::raised_limit(cfg.hard_limit, cfg.backlog));
        let continues = decide::partial_resync(self.backlog, self.offset(), has, max_join);
        if known && continues.is_some() {
            replica.send(
                Down::Continue {
                    replid: self.replid,
                    prefix: self.log[..has].to_vec(),
                },
                o,
            );
            // `Backlog::after`: only what the backlog keeps. As
            // `partial_resync` checked it keeps all of the stream after
            // `has`, this starts at `has`; were that check wrong, the
            // stream would skip what the backlog lost, as the server's
            // could not send it either.
            for (at, &entry) in self.log.iter().enumerate().skip(has.max(self.backlog)) {
                replica.send(Down::Stream { at, entry }, o);
            }
            self.replicas.push(replica);
            return;
        }
        // `full_sync`.
        replica.send(
            Down::FullResync {
                replid: self.replid,
                snapshot: self.log.clone(),
            },
            o,
        );
        self.replicas.push(replica);
    }

    /// A message up connection `conn` from replica `src`, in its turn.
    fn on_up(&mut self, cfg: &Config, me: Id, src: Id, conn: u8, msg: Up, o: &mut Out<Role>) {
        match msg {
            Up::Psync {
                replid,
                has,
                failover,
                hold,
            } => self.on_psync(cfg, me, src, conn, replid, has, failover, hold, o),
            // `ReplicationHub::record_acks`, then what waits on it: `WAIT`
            // and `failover::watch`.
            Up::Ack { offset, fsynced } => {
                if let Some(r) = self.replica_mut(src, conn) {
                    r.acked = r.acked.max(offset);
                    r.aof_acked = r.aof_acked.max(fsynced);
                }
                self.serve_waits(false, o);
                self.update_failover(cfg, o);
            }
            // `ReplicationHub::unregister`, as the connection ends.
            Up::Close => self.replicas.retain(|r| !(r.node == src && r.conn == conn)),
        }
    }

    fn replica_mut(&mut self, node: Id, conn: u8) -> Option<&mut Replica> {
        self.replicas
            .iter_mut()
            .find(|r| r.node == node && r.conn == conn)
    }

    /// A message down this replica's live connection `conn`, in its turn.
    fn on_down(&mut self, cfg: &Config, me: Id, conn: u8, msg: Down, o: &mut Out<Role>) {
        let handshake = self.link == Link::Handshake(conn);
        match msg {
            Down::FullResync { replid, snapshot } if handshake => {
                // `Follower::psync`: `attach_to_new_leader`, the load, and
                // `adopt`, then the AOF restart, which fsyncs the snapshot,
                // and `finish_aof_restart`, which sets the ID to continue
                // under.
                // mirrors: `src/network/follower.rs::Follower::psync`, which
                // loads the snapshot from the socket.
                self.disconnect_replicas(o);
                self.log = snapshot;
                self.replid = replid;
                self.prev = None;
                self.backlog = self.offset();
                self.psync_replid = Some(replid);
                self.fsynced = self.offset();
                self.synced_from = self.leader;
                self.synced(cfg, me, conn, o);
            }
            Down::Continue { replid, prefix } if handshake => {
                self.continued = true;
                if self.log.len() < prefix.len() || self.log[..prefix.len()] != prefix[..] {
                    self.bad_continue = true;
                }
                // `Follower::psync`'s `+CONTINUE replid`.
                if decide::continue_changes_replid(self.psync_replid.as_ref(), &replid) {
                    self.continued_new_id = true;
                    // `ReplicationHub::change_replid`.
                    let offset = self.offset();
                    self.prev = Some(decide::shift_replid(&mut self.replid, replid, offset));
                    self.disconnect_replicas(o);
                }
                self.psync_replid = Some(replid);
                self.synced_from = self.leader;
                self.synced(cfg, me, conn, o);
            }
            Down::PsyncErr | Down::Close => self.link_failed(cfg, me, Cause::Closed, o),
            // `Follower::stream` and `process_request`: acknowledge a
            // `GETACK` with the offset before it, then apply and pass on.
            Down::Stream { at, entry } if self.link == Link::Up(conn) => {
                if at != self.offset() {
                    self.out_of_order = true;
                }
                if entry == Entry::GetAck {
                    self.ack(conn, o);
                }
                self.publish(cfg, entry, o);
            }
            // A leader replies to `PSYNC` once, before its stream.
            Down::FullResync { .. } | Down::Continue { .. } | Down::Stream { .. } => {
                self.out_of_order = true;
            }
        }
    }

    /// The `PSYNC` reply took: the link is up (`Follower::replicate`).
    fn synced(&mut self, cfg: &Config, me: Id, conn: u8, o: &mut Out<Role>) {
        self.link = Link::Up(conn);
        self.last_ack = None;
        o.set_timer(Timer::Ack, model_timeout());
        self.psync_replied(cfg, me, true, o);
    }

    /// What to do with a replication message from `src`, decided before
    /// the state is touched.
    fn delivery(&self, src: Id, msg: &Msg) -> Delivery {
        let turn = |expected: u8, seq: u8| {
            if seq == expected {
                Delivery::Take
            } else {
                Delivery::Hold
            }
        };
        match msg {
            Msg::Up { conn, seq, msg } => {
                if let Some(r) = self
                    .replicas
                    .iter()
                    .find(|r| r.node == src && r.conn == *conn)
                {
                    turn(r.received, *seq)
                } else if self.opened[usize::from(src)] & (1 << conn) != 0 {
                    Delivery::Discard
                } else if matches!(msg, Up::Psync { .. }) {
                    Delivery::Take
                } else {
                    Delivery::Hold
                }
            }
            Msg::Down { conn, seq, .. } => match self.link {
                Link::Handshake(c) | Link::Up(c) if self.leader == Some(src) && c == *conn => {
                    turn(self.received, *seq)
                }
                // Connection IDs only grow, and a leader writes only to a
                // connection whose `PSYNC` it read, so this one is gone.
                _ => Delivery::Discard,
            },
            _ => Delivery::Take,
        }
    }

    fn on_msg(&mut self, cfg: &Config, me: Id, src: Id, msg: Msg, o: &mut Out<Role>) {
        match msg {
            Msg::Write(write) => self.write(cfg, write, src, o),
            // `handle_wait` and `handle_waitaof`.
            Msg::Wait {
                write,
                offset,
                n,
                aof,
            } => {
                if !self.is_leader() {
                    return;
                }
                let wait = Pending {
                    write,
                    offset,
                    n,
                    aof,
                };
                if self.num_acked(offset, aof) >= usize::from(n) {
                    self.wait_acked(&wait);
                    return;
                }
                self.publish(cfg, Entry::GetAck, o);
                self.waits.push(wait);
                o.set_timer(Timer::Wait(write), model_timeout());
            }
            // `failover_command`, without `FORCE`.
            Msg::Failover { to, timeout } => {
                if self.failover != Failover::None
                    || !self.is_leader()
                    || self.replicas.is_empty()
                    || to.is_some_and(|to| !self.replicas.iter().any(|r| r.node == to))
                {
                    return;
                }
                self.failover = Failover::WaitForSync { to };
                self.paused = true;
                o.set_timer(Timer::FailoverCheck, model_timeout());
                if timeout {
                    o.set_timer(Timer::FailoverTimeout, model_timeout());
                }
            }
            Msg::FailoverAbort => self.abort_failover(cfg, me, o),
            // `handle_replicaof`.
            Msg::ReplicaOf(target) => {
                if self.failover == Failover::None {
                    self.replicaof(cfg, target, o);
                }
            }
            Msg::ReplicaOfNoOne => {
                if self.failover == Failover::None {
                    self.replicaof_no_one(me, o);
                }
            }
            Msg::Up { conn, msg, .. } => {
                if let Some(r) = self.replica_mut(src, conn) {
                    r.received += 1;
                }
                self.on_up(cfg, me, src, conn, msg, o);
            }
            Msg::Down { conn, msg, .. } => {
                self.received += 1;
                self.on_down(cfg, me, conn, msg, o);
            }
            Msg::WriteOk { .. } => {}
        }
    }

    fn on_timeout(&mut self, cfg: &Config, me: Id, timer: &Timer, o: &mut Out<Role>) {
        match timer {
            // `Follower::replicate` and `Follower::psync`.
            Timer::Reconnect => {
                let Some(leader) = self.leader else {
                    return;
                };
                if self.link != Link::Down || self.conns_made >= cfg.max_conns {
                    return;
                }
                self.conns_made += 1;
                let conn = self.conns_made;
                self.link = Link::Handshake(conn);
                self.sent = 0;
                self.received = 0;
                let failover = self.failover == Failover::InProgress;
                let hold = if failover {
                    let all: Vec<u8> = self.writes().collect();
                    let acked = self
                        .acked
                        .iter()
                        .filter(|(w, _, by)| by.contains(&leader) && all.contains(w))
                        .map(|(w, _, _)| *w)
                        .collect();
                    Hold { acked, all }
                } else {
                    Hold::default()
                };
                let psync = Up::Psync {
                    replid: self.psync_replid,
                    has: self.offset(),
                    failover,
                    hold,
                };
                self.send_up(conn, psync, o);
            }
            Timer::Ack => {
                if let Link::Up(conn) = self.link {
                    // Only a new offset: a repeated one changes nothing.
                    if self.last_ack != Some((self.offset(), self.fsynced)) {
                        self.ack(conn, o);
                    }
                    o.set_timer(Timer::Ack, model_timeout());
                }
            }
            Timer::Break | Timer::Reset => {
                if self.link != Link::Down && self.breaks_left > 0 {
                    self.breaks_left -= 1;
                    let cause = if *timer == Timer::Break {
                        Cause::Timeout
                    } else {
                        Cause::Reset
                    };
                    self.link_failed(cfg, me, cause, o);
                    if self.breaks_left == 0 {
                        o.cancel_timer(Timer::Break);
                        o.cancel_timer(Timer::Reset);
                    } else {
                        o.set_timer(timer.clone(), model_timeout());
                    }
                }
            }
            Timer::Fsync => {
                self.fsynced = self.offset();
                o.set_timer(Timer::Fsync, model_timeout());
            }
            // `WAIT`'s timeout: the reply counts fewer than `n`.
            Timer::Wait(write) => {
                if let Some(i) = self.waits.iter().position(|w| w.write == *write) {
                    let w = self.waits.remove(i);
                    self.wait_replied(&w);
                }
            }
            Timer::FailoverCheck => {
                self.update_failover(cfg, o);
                if matches!(self.failover, Failover::WaitForSync { .. }) {
                    o.set_timer(Timer::FailoverCheck, model_timeout());
                }
            }
            // `failover::update` at the timeout, without `FORCE`.
            Timer::FailoverTimeout => {
                if matches!(self.failover, Failover::WaitForSync { .. }) {
                    self.abort_failover(cfg, me, o);
                }
            }
        }
    }
}

impl Client {
    fn ops(&self, cfg: &Config) -> Vec<Op> {
        let mut ops = Vec::new();
        if self.writes_left > 0 {
            ops.extend(ids().map(Op::Write));
        }
        if self.waits_left > 0 && self.last.is_some() {
            for n in 1..=2 {
                ops.push(Op::Wait { n, aof: false });
                if cfg.aof {
                    ops.push(Op::Wait { n, aof: true });
                }
            }
        }
        // Only a leader takes a `FAILOVER`, and unless `REPLICAOF` moves
        // the lead first, node 0 leads until the one `FAILOVER`, so the
        // others would refuse it.
        let leaders: Vec<Id> = if cfg.replicaofs > 0 || cfg.failovers > 1 {
            ids().collect()
        } else {
            vec![Id::from(0)]
        };
        if self.failovers_left > 0 {
            let timeouts: &[bool] = if cfg.failover_timeout {
                &[false, true]
            } else {
                &[false]
            };
            for &node in &leaders {
                for &timeout in timeouts {
                    let targets = ids().filter(|&to| to != node).map(Some);
                    for to in std::iter::once(None).chain(targets) {
                        ops.push(Op::Failover { node, to, timeout });
                    }
                }
            }
        }
        if self.aborts_left > 0 {
            ops.extend(leaders.iter().copied().map(Op::FailoverAbort));
        }
        if self.replicaofs_left > 0 {
            for node in ids() {
                ops.push(Op::ReplicaOfNoOne(node));
                ops.extend(
                    ids()
                        .filter(|&to| to != node)
                        .map(|to| Op::ReplicaOf(node, to)),
                );
            }
        }
        ops
    }

    fn choose(&self, cfg: &Config, o: &mut Out<Role>) {
        let ops = self.ops(cfg);
        if ops.is_empty() {
            o.remove_random("op");
        } else {
            o.choose_random("op", ops);
        }
    }

    fn run(&mut self, op: &Op, o: &mut Out<Role>) {
        match *op {
            Op::Write(node) => {
                self.writes_left -= 1;
                self.next_write += 1;
                o.send(node, Msg::Write(self.next_write));
            }
            Op::Wait { n, aof } => {
                self.waits_left -= 1;
                let (write, node, offset) = self.last.expect("offered after a write");
                let wait = Msg::Wait {
                    write,
                    offset,
                    n,
                    aof,
                };
                o.send(node, wait);
            }
            Op::Failover { node, to, timeout } => {
                self.failovers_left -= 1;
                o.send(node, Msg::Failover { to, timeout });
            }
            Op::FailoverAbort(node) => {
                self.aborts_left -= 1;
                o.send(node, Msg::FailoverAbort);
            }
            Op::ReplicaOf(node, to) => {
                self.replicaofs_left -= 1;
                o.send(node, Msg::ReplicaOf(to));
            }
            Op::ReplicaOfNoOne(node) => {
                self.replicaofs_left -= 1;
                o.send(node, Msg::ReplicaOfNoOne);
            }
        }
    }
}

fn node(state: &State) -> &Node {
    match state {
        State::Node(n) => n,
        State::Client(_) => unreachable!("not a node"),
    }
}

fn node_mut<'a>(state: &'a mut Cow<State>) -> &'a mut Node {
    match state.to_mut() {
        State::Node(n) => n,
        State::Client(_) => unreachable!("not a node"),
    }
}

fn client_mut<'a>(state: &'a mut Cow<State>) -> &'a mut Client {
    match state.to_mut() {
        State::Client(c) => c,
        State::Node(_) => unreachable!("not the client"),
    }
}

/// Node `id` at the start. Node 0 leads, and the others start synced to its
/// empty stream on connection 1, as a full resync of an empty dataset
/// leaves them: later full resyncs are explored, and this one would add
/// only depth.
fn start_node(cfg: &Config, id: Id, o: &mut Out<Role>) -> Node {
    let me = u8::try_from(usize::from(id)).unwrap();
    let mut n = Node {
        replid: (me, 0),
        prev: None,
        log: Vec::new(),
        backlog: 0,
        replicas: Vec::new(),
        opened: [0; NODES],
        replids_made: 0,
        leader: None,
        psync_replid: None,
        link: Link::Down,
        sent: 0,
        received: 1,
        conns_made: 0,
        breaks_left: cfg.breaks,
        failover: Failover::None,
        paused: false,
        held: Vec::new(),
        fsynced: 0,
        last_ack: None,
        waits: Vec::new(),
        acked: Vec::new(),
        must_hold: Hold::default(),
        synced_from: (me != 0).then(|| Id::from(0)),
        bad_continue: false,
        out_of_order: false,
        continued: false,
        continued_new_id: false,
        aborted: false,
        overcounted: false,
        moved_target: false,
    };
    if me == 0 {
        n.replicas = (1..NODES)
            .map(|r| Replica {
                node: Id::from(r),
                conn: 1,
                acked: 0,
                aof_acked: 0,
                sent: 1,
                received: 1,
            })
            .collect();
        n.opened[1..].fill(1 << 1);
    } else {
        n.replid = (0, 0);
        n.psync_replid = Some((0, 0));
        n.leader = Some(Id::from(0));
        n.conns_made = 1;
        n.sent = 1;
        n.link = Link::Up(1);
        o.set_timer(Timer::Ack, model_timeout());
        if cfg.breaks > 0 {
            o.set_timer(Timer::Break, model_timeout());
            o.set_timer(Timer::Reset, model_timeout());
        }
        if cfg.aof {
            o.set_timer(Timer::Fsync, model_timeout());
        }
    }
    n
}

impl Actor for Role {
    type Msg = Msg;
    type Timer = Timer;
    type State = State;
    type Storage = ();
    type Random = Op;

    fn on_start(&self, id: Id, _storage: &Option<()>, o: &mut Out<Self>) -> State {
        match self {
            Role::Node(cfg) => State::Node(Box::new(start_node(cfg, id, o))),
            Role::Client(cfg) => {
                let c = Client {
                    writes_left: cfg.writes,
                    waits_left: cfg.waits,
                    failovers_left: cfg.failovers,
                    aborts_left: cfg.aborts,
                    replicaofs_left: cfg.replicaofs,
                    next_write: 0,
                    last: None,
                };
                c.choose(cfg, o);
                State::Client(c)
            }
        }
    }

    /// Stateright counts a delivery only if the state is taken mutably or
    /// something is sent, so a message held back is decided on the shared
    /// state, and a discarded one is taken mutably and left as it was.
    fn on_msg(&self, id: Id, state: &mut Cow<State>, src: Id, msg: Msg, o: &mut Out<Self>) {
        match self {
            Role::Node(cfg) => match node(state).delivery(src, &msg) {
                Delivery::Hold => {}
                Delivery::Discard => {
                    node_mut(state);
                }
                Delivery::Take => node_mut(state).on_msg(cfg, id, src, msg, o),
            },
            Role::Client(cfg) => {
                if let Msg::WriteOk { write, offset } = msg {
                    let c = client_mut(state);
                    c.last = Some((write, src, offset));
                    c.choose(cfg, o);
                }
            }
        }
    }

    /// Stateright counts a timeout unless the state is left as it was and
    /// the timer alone is set again, so the handler runs on a copy, and a
    /// timer that would change nothing is set again: it stays armed, and
    /// adds no state that differs only by its timers.
    fn on_timeout(&self, id: Id, state: &mut Cow<State>, timer: &Timer, o: &mut Out<Self>) {
        if let Role::Node(cfg) = self {
            let mut next = node(state).clone();
            next.on_timeout(cfg, id, timer, o);
            if next != *node(state) {
                *node_mut(state) = next;
            } else if o.is_empty() {
                o.set_timer(timer.clone(), model_timeout());
            }
        }
    }

    fn on_random(&self, _id: Id, state: &mut Cow<State>, op: &Op, o: &mut Out<Self>) {
        if let Role::Client(cfg) = self {
            let c = client_mut(state);
            c.run(op, o);
            c.choose(cfg, o);
        }
    }
}

type Sys = ActorModel<Role, Config>;
type SysState = stateright::actor::ActorModelState<Role>;

fn nodes(state: &SysState) -> impl Iterator<Item = &Node> {
    state.actor_states[..NODES].iter().map(|s| node(s))
}

fn is_prefix(a: &[Entry], b: &[Entry]) -> bool {
    a.len() <= b.len() && a == &b[..a.len()]
}

#[allow(clippy::too_many_lines)]
fn model(cfg: Config) -> Sys {
    ActorModel::new(cfg, ())
        .actors((0..NODES).map(|_| Role::Node(cfg)))
        .actor(Role::Client(cfg))
        .init_network(Network::new_unordered_nonduplicating([]))
        .lossy_network(if cfg.lossy {
            LossyNetwork::Yes
        } else {
            LossyNetwork::No
        })
        // 1. A write acknowledged by `WAIT n` survives a failover to one of
        // those n replicas: the replica that takes over holds it for as
        // long as it leads. 1b implies it, as a leader holds every write it
        // acknowledged, but 1 is the guarantee clients rely on.
        .property(
            Expectation::Always,
            "wait-acked write survives failover",
            |_, s| nodes(s).all(|n| !n.is_leader() || n.must_hold.acked_kept_by(n)),
        )
        // 1b. A `FAILOVER` loses no write at all, as it hands over only to
        // a replica that acknowledged the whole stream.
        .property(Expectation::Always, "failover loses no write", |_, s| {
            nodes(s).all(|n| !n.is_leader() || n.must_hold.all_kept_by(n))
        })
        // 1c. A `WAIT` reply counts no more replicas than acknowledged its
        // write, at the time of the reply, though, as in Redis, a
        // replica's stale connection still counts with its new one.
        .property(
            Expectation::Always,
            "WAIT counts only replicas that acked",
            |_, s| nodes(s).all(|n| !n.overcounted),
        )
        // 2. A replica's offset never passes that of a leader with the same
        // ID.
        .property(
            Expectation::Always,
            "replica offset within leader's",
            |_, s| {
                nodes(s).filter(|l| l.is_leader()).all(|l| {
                    nodes(s)
                        .filter(|r| !r.is_leader() && r.replid == l.replid)
                        .all(|r| r.offset() <= l.offset())
                })
            },
        )
        // 3. A partial resync continues only a stream the replica has the
        // start of: its data is the leader's up to that offset.
        .property(
            Expectation::Always,
            "partial resync continues a prefix",
            |_, s| nodes(s).all(|n| !n.bad_continue),
        )
        // 4. Two nodes never hold diverging histories under one ID, what
        // `partial_sync` relies on, whether the ID is either one's current
        // or previous one. Two leaders sharing an ID after a `FAILOVER` are
        // one case of it.
        .property(
            Expectation::Always,
            "one history per replication ID",
            |_, s| {
                nodes(s).all(|a| {
                    nodes(s).all(|b| {
                        [Some(a.replid), a.prev.map(|(id, _)| id)]
                            .into_iter()
                            .flatten()
                            .all(|id| match (a.history(id), b.history(id)) {
                                (Some(x), Some(y)) => is_prefix(x, y) || is_prefix(y, x),
                                _ => true,
                            })
                    })
                })
            },
        )
        .property(
            Expectation::Always,
            "streams arrive in turn at the replica's offset",
            |_, s| nodes(s).all(|n| !n.out_of_order),
        )
        // Coverage: the search reaches the states the properties are about.
        .property(
            Expectation::Sometimes,
            "a failover hands over an acked write",
            |m, s| {
                m.cfg.failovers == 0
                    || m.cfg.waits == 0
                    || nodes(s).any(|n| n.is_leader() && !n.must_hold.acked.is_empty())
            },
        )
        .property(Expectation::Sometimes, "a replica continues", |_, s| {
            nodes(s).any(|n| n.continued)
        })
        .property(
            Expectation::Sometimes,
            "a replica continues under a new ID",
            |m, s| {
                (m.cfg.failovers == 0 && m.cfg.replicaofs == 0)
                    || nodes(s).any(|n| n.continued_new_id)
            },
        )
        .property(Expectation::Sometimes, "a failover is aborted", |m, s| {
            (m.cfg.aborts == 0 && !m.cfg.failover_timeout) || nodes(s).any(|n| n.aborted)
        })
        .property(
            Expectation::Sometimes,
            "a failover target moved midway takes over",
            |m, s| {
                m.cfg.failovers == 0 || m.cfg.replicaofs == 0 || nodes(s).any(|n| n.moved_target)
            },
        )
        .property(
            Expectation::Sometimes,
            "a WAITAOF is acknowledged",
            |m, s| !m.cfg.aof || nodes(s).any(|n| n.acked.iter().any(|(_, aof, _)| *aof)),
        )
}

fn check(name: &str, cfg: Config, default_depth: usize) {
    let depth = [
        format!("MODEL_DEPTH_{}", name.to_uppercase()),
        "MODEL_DEPTH".to_owned(),
    ]
    .iter()
    .find_map(|var| std::env::var(var).ok().filter(|d| !d.is_empty()))
    .map_or(default_depth, |d| {
        d.parse()
            .unwrap_or_else(|_| panic!("the depth of {name} must be a number, not {d:?}"))
    });
    let start = Instant::now();
    let threads = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
    let checker = model(cfg)
        .checker()
        .threads(threads)
        .target_max_depth(depth)
        .spawn_bfs()
        .join();
    eprintln!(
        "{name}: {} states ({} unique) to depth {} in {:?}",
        checker.state_count(),
        checker.unique_state_count(),
        checker.max_depth(),
        start.elapsed(),
    );
    let mut found: Vec<_> = checker.discoveries().into_keys().collect();
    found.sort_unstable();
    eprintln!("{name}: discovered {found:?}");
    checker.assert_properties();
}

const BASE: Config = Config {
    backlog: 2,
    hard_limit: 1,
    breaks: 0,
    aof: false,
    writes: 1,
    waits: 1,
    failovers: 1,
    aborts: 0,
    replicaofs: 0,
    lossy: false,
    failover_timeout: false,
    max_conns: 3,
};

/// Writes, `WAIT` and a `FAILOVER` on a reliable network.
const FAILOVER: Config = BASE;

/// A `FAILOVER` that times out, is aborted, or whose link breaks midway.
/// `WAIT` is left to `FAILOVER`, as an abort keeps no write from a
/// `WAIT`'s replicas.
const FAILOVER_ABORT: Config = Config {
    aborts: 1,
    breaks: 1,
    waits: 0,
    failover_timeout: true,
    ..BASE
};

/// `REPLICAOF` moving nodes between leaders, and `REPLICAOF NO ONE`. The
/// backlog is smaller than the join cap here, as it is in Redis by
/// default, so the backlog alone decides whether a replica may continue.
const REPLICAOF: Config = Config {
    backlog: 1,
    hard_limit: 4,
    failovers: 0,
    replicaofs: 2,
    writes: 2,
    waits: 0,
    ..BASE
};

/// A network that drops messages and breaks links, with `WAITAOF`, and no
/// change of leader.
const LOSSY: Config = Config {
    lossy: true,
    breaks: 1,
    aof: true,
    failovers: 0,
    ..BASE
};

/// `FAILOVER` and `REPLICAOF` together, so a node may take over while it
/// or its replicas follow another.
const MIXED: Config = Config {
    replicaofs: 1,
    waits: 0,
    ..BASE
};

// Each of these searches to a depth that finishes in a few seconds in a
// debug build and holds well under a gigabyte.

#[test]
fn failover() {
    check("failover", FAILOVER, 18);
}

#[test]
fn failover_abort() {
    check("failover_abort", FAILOVER_ABORT, 11);
}

#[test]
fn replicaof() {
    check("replicaof", REPLICAOF, 11);
}

#[test]
fn lossy() {
    check("lossy", LOSSY, 12);
}

#[test]
fn mixed() {
    check("mixed", MIXED, 15);
}

// Deeper searches, for a release build. Each holds up to a few gigabytes,
// so run them one at a time under a memory cap, such as
// `systemd-run --user --scope -p MemoryMax=4G`.

#[test]
#[ignore = "slow: run with --release --ignored"]
fn deep_failover() {
    check("deep_failover", FAILOVER, 30);
}

#[test]
#[ignore = "slow: run with --release --ignored"]
fn deep_failover_abort() {
    check("deep_failover_abort", FAILOVER_ABORT, 14);
}

#[test]
#[ignore = "slow: run with --release --ignored"]
fn deep_replicaof() {
    check("deep_replicaof", REPLICAOF, 14);
}

#[test]
#[ignore = "slow: run with --release --ignored"]
fn deep_lossy() {
    check("deep_lossy", LOSSY, 14);
}

#[test]
#[ignore = "slow: run with --release --ignored"]
fn deep_mixed() {
    check("deep_mixed", MIXED, 20);
}
