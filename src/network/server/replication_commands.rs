//! The replication commands: `PSYNC`, `SYNC`, `REPLCONF`, `REPLICAOF`,
//! which Redis groups as `server` commands, and `WAIT` and `WAITAOF`, which
//! it groups as `generic` ones, as its `replication.c` runs them.

use std::rc::Rc;

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use tokio::time::{self, Duration};

use crate::config::Config;
use crate::data;
use crate::network::aof::AofWriter;
use crate::network::args::{self, Args};
use crate::network::net_stats::NetClass;
use crate::network::replication::decide::{self, FailoverPsyncRefusal, SyncRefusal};
use crate::network::replication::{ReplicaFeed, ReplicationHub, SharedSnapshot};
use crate::network::resp::Value;
use crate::network::role;
use crate::network::server;
use crate::types::{Command, RedisError, XReadBlockType};

use super::connection_commands;
use super::{Response, Server};

impl Server {
    pub(super) fn handle_psync(&self, args: &[Bytes]) -> Result<Response> {
        // As Redis ignores it from a monitor, which it marks a replica.
        if self.monitor.is_some() {
            return Ok(connection_commands::no_reply());
        }
        // Read as Redis' `getLongLongFromObjectOrReply` reads it.
        let offset = || -> Result<i64> {
            args::integer_arg(args.get(1).ok_or(RedisError::InvalidArgument)?)
        };
        // As Redis: a leader failing over asks its replica, which it now
        // follows, to take over, naming the ID they share.
        let failover = args.len() > 2 && args[2].eq_ignore_ascii_case(b"failover");
        if failover {
            println!(
                "Failover request received for replid {}.",
                String::from_utf8_lossy(&args[0])
            );
            // A leader handing over, now a replica sharing the ID, refuses
            // this as `check_syncable` would, but before promoting itself,
            // which would cancel its own handover. Redis promotes first,
            // and is left paused until `FAILOVER ABORT`.
            let is_leader = self.config.role.is_leader();
            let same_replid = !is_leader
                && args[0].eq_ignore_ascii_case(self.config.replication.replid().as_bytes());
            match decide::failover_psync_refusal(
                is_leader,
                same_replid,
                self.config.role.failover.active(),
            ) {
                Some(FailoverPsyncRefusal::NotReplica) => {
                    bail!("ERR PSYNC FAILOVER can't be sent to a master.")
                }
                Some(FailoverPsyncRefusal::OtherReplid) => {
                    bail!("ERR PSYNC FAILOVER replid must match my replid.")
                }
                Some(FailoverPsyncRefusal::FailingOver) => bail!(FAILING_OVER),
                None => {}
            }
            // Checked before the promotion, as `check_syncable` would
            // refuse it after, and the old leader, refused, would lead
            // again too. Redis exits on such an AOF error instead.
            if let Some(e) = self.aof_always().and_then(|aof| aof.unwritten_error()) {
                bail!(e);
            }
            // So is the offset, read below.
            offset()?;
            role::replicaof_no_one(&self.config);
            println!(
                "MASTER MODE enabled (failover request from client {})",
                self.client.id
            );
        }
        self.check_syncable()?;
        // The offset first, as Redis reads the ID as bytes.
        let offset = offset()?;
        Ok(Response::Replicate(Psync {
            replid: args.bulk(0)?.to_owned(),
            offset,
            legacy: false,
            failover,
        }))
    }

    // SYNC
    pub(super) fn handle_sync(&self) -> Result<Response> {
        // As Redis ignores it from a monitor, which it marks a replica.
        if self.monitor.is_some() {
            return Ok(connection_commands::no_reply());
        }
        self.check_syncable()?;
        Ok(Response::Replicate(Psync {
            replid: "?".to_owned(),
            offset: -1,
            legacy: true,
            failover: false,
        }))
    }

    /// Why `psync`, which `check_syncable` passed, may not start now that
    /// the replies before it are written, if it may not.
    pub(super) fn sync_refusal(&self, psync: &Psync) -> Option<String> {
        // A failover may have started while those were written, which no
        // replica may sync during, or the link may have gone down, and it
        // must be up as the feed starts.
        if let Some(refusal) = self.replication_refusal() {
            return Some(refusal.to_owned());
        }
        // So may the AOF have failed, perhaps flushing the writes pipelined
        // before (see `handle_psync`). Not once a failover promoted this
        // server: the refused leader would lead again too. The feed still
        // waits for the AOF to hold each write.
        if psync.failover {
            return None;
        }
        self.aof_always()
            .and_then(|aof| aof.unwritten_error())
            .map(|e| e.to_string())
    }

    /// Refuse `command`, a sync already counted as run, with `error`: the
    /// error counts as replied and the sync as failed, as Redis refuses it
    /// in `syncCommand`, within `call()`.
    pub(super) fn refuse_sync(&mut self, command: Option<Command>, error: String) {
        self.config.commandstats.error_replied(&error);
        if let Some(spec) = command
            .map(|command| super::running_spec(command, &[]))
            .filter(|spec| spec.is_implemented())
        {
            self.config.commandstats.failed_uncalled(spec.name);
        }
        self.hold(command, Value::Error(error).into());
    }

    /// Whether a replica may sync from this server now, with `PSYNC` or
    /// `SYNC`.
    fn check_syncable(&self) -> Result<()> {
        // TODO(#12): a `PSYNC` or `SYNC` pipelined behind other commands starts a sync here. Redis
        // 8.12's `syncCommand` refuses while the client has unsent replies, with "-ERR SYNC and
        // PSYNC are invalid with pending output", and keeps it a normal client. The `fake_replica`
        // helper in `tests/it/replication.rs` relies on the pipelined form.
        if let Some(refusal) = self.replication_refusal() {
            bail!(refusal);
        }
        // With `appendfsync always`, nothing goes to a replica before the
        // AOF holds it (see `ReplicationHub::run_replica`), so while the
        // AOF is failing with writes it holds back, a new replica could
        // get nothing yet. It is refused, as a replica's handshake `PING`
        // is, rather than have its snapshot encoded and held until the
        // AOF recovers, once per `PSYNC`. Redis exits instead.
        if let Some(e) = self.aof_always().and_then(|aof| aof.unwritten_error()) {
            bail!(e);
        }
        Ok(())
    }

    /// The error for a replica that may not sync now as far as
    /// replication goes, as in Redis: not while this server fails over,
    /// nor while it follows a leader it has no synced link to, as what it
    /// would send could not follow from its leader's stream.
    fn replication_refusal(&self) -> Option<&'static str> {
        let refusal =
            decide::sync_refusal(self.config.role.failover.active(), self.leader_link_down())?;
        Some(match refusal {
            SyncRefusal::FailingOver => FAILING_OVER,
            SyncRefusal::NoLeaderLink => NOMASTERLINK,
        })
    }

    // REPLCONF option value [option value ...]
    /// Note the address a replica gives, as Redis' `replconfCommand` does.
    /// The other options are taken without a check.
    pub(super) fn handle_replconf(&mut self, args: &[Bytes]) -> Result<()> {
        let (pairs, odd) = args.as_chunks::<2>();
        if !odd.is_empty() {
            bail!(RedisError::SyntaxError);
        }
        for pair in pairs {
            if pair[0].eq_ignore_ascii_case(b"listening-port") {
                let port = args::integer_arg(&pair[1])?;
                // No replica listens beyond a TCP port.
                self.replica_addr.1 = u16::try_from(port).unwrap_or_default();
            } else if pair[0].eq_ignore_ascii_case(b"ip-address") {
                // Room for its terminator, as Redis keeps it in C.
                if pair[1].len() >= REPLICA_IP_MAX {
                    bail!(
                        "ERR REPLCONF ip-address provided by replica instance is too long: {} bytes",
                        pair[1].len()
                    );
                }
                self.replica_addr.0 = Some(String::from_utf8_lossy(&pair[1]).into_owned());
            }
        }
        Ok(())
    }

    // REPLICAOF host port | REPLICAOF NO ONE
    pub(super) fn handle_replicaof(&mut self, args: &[Bytes]) -> Result<Response> {
        // As in Redis: only `FAILOVER ABORT` stops a failover.
        if self.config.role.failover.active() {
            bail!("ERR REPLICAOF not allowed while failing over.");
        }
        let (host, port) = (&args[0], &args[1]);
        if host.eq_ignore_ascii_case(b"no") && port.eq_ignore_ascii_case(b"one") {
            if !self.config.role.is_leader() {
                role::replicaof_no_one(&self.config);
                println!(
                    "MASTER MODE enabled (user request from client {})",
                    self.client.id
                );
            }
            return Ok(Response::Static(b"+OK\r\n"));
        }
        let port = std::str::from_utf8(port)
            .ok()
            .and_then(data::string2ll)
            .and_then(|port| u16::try_from(port).ok())
            .context("ERR Invalid master port")?;
        let host = String::from_utf8_lossy(host);
        // Elements put back by a cancelled `BLPOP` whose client has not
        // sent them yet (see `propagate_returns`) go out now, while their
        // replicas still take this server's stream. The reply stays `+OK`
        // if their AOF flush fails, as the role changes regardless.
        let logged = self.log.logged;
        self.log.propagate(&self.config, None);
        self.log.logged = logged;
        if !role::replicaof(&self.config, &host, port) {
            println!(
                "REPLICAOF would result into synchronization with the master we are already \
                 connected with. No operation performed."
            );
            return Ok(Response::Static(
                b"+OK Already connected to specified master\r\n",
            ));
        }
        println!(
            "REPLICAOF {host}:{port} enabled (user request from client {})",
            self.client.id
        );
        Ok(Response::Static(b"+OK\r\n"))
    }

    /// Note that this connection is replica `id` of the hub. As Redis
    /// frees a killed replica at once, `CLIENT KILL` unregisters it from
    /// the hub before its task runs, so `WAIT` and `INFO` stop counting it.
    /// The stream queued for it counts in its `omem`.
    fn became_replica(&mut self, id: usize, feed: &ReplicaFeed) {
        self.replica_id = Some(id);
        self.client.set_replica_queued(feed.queued_check());
        let hub = Rc::clone(&self.config.replication);
        // As Redis names a replica that gave no address by its
        // connection's.
        let (ip, port) = self.replica_addr.clone();
        let ip = ip.unwrap_or_else(|| {
            self.client
                .peer()
                .addr
                .parse::<std::net::SocketAddr>()
                .map_or_default(|addr| addr.ip().to_string())
        });
        hub.set_replica_addr(id, ip, port);
        self.client
            .set_unregister_replica(Box::new(move || hub.unregister(id)));
    }

    /// PSYNC: continue the stream from the backlog if the replica may, or
    /// send a full resync, then stream the writes to this connection, which
    /// is now a replica, until it closes. `SYNC` always resyncs in full.
    pub(super) async fn start_replication(&mut self, psync: &Psync) -> Result<()> {
        let hub = Rc::clone(&self.config.replication);
        let partial = if psync.legacy {
            None
        } else {
            hub.partial_sync(&psync.replid, psync.offset)
        };
        if let Some((id, feed)) = partial {
            self.became_replica(id, &feed);
            // As Redis replies to a replica that knows PSYNC v2, as ours do.
            let reply = format!("+CONTINUE {}\r\n", hub.replid());
            let (_, mut writer) = self.conn.split();
            // Counted by none of `INFO stats`' bytes written, as Redis
            // writes it past the client's output, but what follows it is.
            let sent = async {
                writer.count_writes_as(NetClass::Uncounted)?;
                hub.write_to_replica(&mut writer, reply.as_bytes()).await?;
                writer.count_writes_as(NetClass::Replication)
            };
            let sent = tokio::select! {
                sent = sent => sent,
                e = feed.dropped() => Err(e),
            };
            if let Err(e) = sent {
                hub.unregister(id);
                self.conn.abort();
                return Err(e);
            }
            let client = Rc::clone(&self.client);
            let result = hub
                .run_replica(&mut self.conn, id, feed, &self.config.aof, true, |len| {
                    client.replied(len);
                })
                .await;
            self.conn.abort();
            return result;
        }
        let (id, feed, snapshot) = hub.full_sync(|| self.config.dbs.snapshot());
        self.became_replica(id, &feed);
        // The ID the snapshot's offset counts in. Should it change, the hub
        // drops this replica.
        let replid = hub.replid();
        // Stop if the hub drops the replica meanwhile, so the writes queued
        // behind the snapshot are freed, and encoding stops unless another
        // replica waits for it.
        let fullresync = (!psync.legacy).then_some(replid.as_str());
        let sent = tokio::select! {
            sent = self.send_snapshot(fullresync, &snapshot) => sent,
            e = feed.dropped() => Err(e),
        };
        // Sent, so the encoded snapshot is freed once no replica needs it.
        drop(snapshot);
        if let Err(e) = sent {
            hub.unregister(id);
            // A replica too slow to take its snapshot would hold it on the
            // I/O thread until it did.
            self.conn.abort();
            return Err(e);
        }
        let client = Rc::clone(&self.client);
        let result = hub
            .run_replica(
                &mut self.conn,
                id,
                feed,
                &self.config.aof,
                !psync.legacy,
                |len| client.replied(len),
            )
            .await;
        // It returns once the replica closes, fails, or is dropped by the
        // hub, which ends its feed without an error: none needs the rest.
        self.conn.abort();
        result
    }

    /// Reply FULLRESYNC with replication ID `fullresync` at once, as Redis
    /// does, unless the replica asked with `SYNC`, then wait for `snapshot`
    /// to be encoded, off the command thread, and send it.
    async fn send_snapshot(
        &mut self,
        fullresync: Option<&str>,
        snapshot: &SharedSnapshot,
    ) -> Result<()> {
        let hub = Rc::clone(&self.config.replication);
        // A replica that stops reading is dropped, so its snapshot does not
        // stay buffered here.
        let (_, mut writer) = self.conn.split();
        // The reply and the newlines are counted by none of `INFO stats`'
        // bytes written, as Redis writes them past the client's output,
        // but the snapshot and what follows it are.
        writer.count_writes_as(NetClass::Uncounted)?;
        if let Some(replid) = fullresync {
            let msg = Value::String(format!("FULLRESYNC {replid} {}", snapshot.offset())).encode();
            hub.write_to_replica(&mut writer, &msg).await?;
        }
        let rdb = {
            // Newlines while the snapshot encodes, as Redis sends, tell the
            // replica the link is alive, so it does not time out and retry.
            // A failed write drops only this replica's wait: an encoding
            // shared with other replicas carries on for them.
            let rdb = snapshot.rdb();
            tokio::pin!(rdb);
            let period = SNAPSHOT_KEEPALIVE.min(hub.timeout() / 4);
            let mut keepalive =
                tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            let rdb = loop {
                tokio::select! {
                    rdb = &mut rdb => break rdb?,
                    _ = keepalive.tick() => hub.write_to_replica(&mut writer, b"\n").await?,
                }
            };
            // With `appendfsync always`, the snapshot must not carry a
            // write the AOF lacks, as the stream after it must not (see
            // `ReplicationHub::run_replica`). Every write it holds was
            // appended before it was taken.
            if let Some(aof) = self.config.aof.writer() {
                let written = aof.until_written();
                tokio::pin!(written);
                loop {
                    tokio::select! {
                        () = &mut written => break,
                        _ = keepalive.tick() => hub.write_to_replica(&mut writer, b"\n").await?,
                    }
                }
            }
            rdb
        };
        let header = format!("${}\r\n", rdb.len());
        writer.count_writes_as(NetClass::Replication)?;
        hub.write_to_replica(&mut writer, header.as_bytes()).await?;
        hub.write_to_replica(&mut writer, &rdb).await
    }

    // PSYNC replid offset
    /// Whether this is a replica without a synced link to its leader.
    fn leader_link_down(&self) -> bool {
        self.config.role.link_down()
    }

    // WAIT numreplicas timeout
    pub(super) async fn handle_wait(&mut self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(2)?;
        // As in Redis. A replica writes nothing of its own to wait for, and
        // the `GETACK` below would break its stream, which must stay its
        // leader's byte for byte.
        if !self.config.role.is_leader() {
            bail!(
                "ERR WAIT cannot be used with replica instances. Please also note that since \
                 Redis 4.0 if a replica is configured to be writable (which is not the default) \
                 writes to replicas are just local and are not propagated."
            );
        }
        // Read as Redis reads them. Asking for fewer than none is asking
        // for none.
        let num_replicas = usize::try_from(args::integer_arg(&args[0])?).unwrap_or(0);
        let wait = timeout_arg(&args[1])?;
        let hub = &self.config.replication;
        // This client's writes must be acknowledged, not later ones.
        let target = self.log.write_offset;
        let count = |hub: &ReplicationHub| i64::try_from(hub.num_acked(target)).unwrap_or(i64::MAX);
        // Inside EXEC, as in Redis, report the count without waiting.
        if self.in_exec || hub.num_acked(target) >= num_replicas {
            return Ok(Value::Integer(count(hub)));
        }

        request_acks(&self.config);
        let enough = async {
            while hub.num_acked(target) < num_replicas {
                hub.ack_received().await;
            }
        };
        let waited = async {
            // A timeout of 0 waits forever, as in Redis.
            match wait {
                XReadBlockType::Wait(duration) => {
                    let _ = time::timeout(duration, enough).await;
                }
                XReadBlockType::WaitIndefinitely | XReadBlockType::NoWait => enough.await,
            }
        };
        let client = Rc::clone(&self.client);
        // Acknowledged before a `CLIENT UNBLOCK` runs, the wait counts as
        // served, as Redis unblocks a client once its replicas acknowledge.
        let acked = Rc::clone(hub);
        client.set_ready_check(Box::new(move || acked.num_acked(target) >= num_replicas));
        // Unblocked, it replies as when its timeout passes.
        // A monitor's line for it goes out before its reply once it blocks.
        let output = self.output.as_ref();
        server::unless_closed(
            &mut self.conn,
            &mut self.hung_up,
            Some(&client),
            output,
            waited,
        )
        .await?
        .done()?;
        Ok(Value::Integer(count(hub)))
    }

    // WAITAOF numlocal numreplicas timeout
    pub(super) async fn handle_waitaof(&mut self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(3)?;
        // Checked in Redis' order: the arguments, then the role, then the
        // AOF.
        let num_local = parse_whole(&args[0]).ok_or(RedisError::InvalidInteger)?;
        if !(0..=1).contains(&num_local) {
            bail!("ERR value is out of range, value must between 0 and 1");
        }
        let num_local = usize::from(num_local == 1);
        let num_replicas = parse_whole(&args[1])
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(RedisError::NotPositive)?;
        let wait = timeout_arg(&args[2])?;
        if !self.config.role.is_leader() {
            bail!(
                "ERR WAITAOF cannot be used with replica instances. Please also note that writes \
                 to replicas are just local and are not propagated."
            );
        }
        // As Redis checks `appendonly`, not the AOF a `BACKUP` writes.
        let aof = self.config.aof.writer();
        if num_local == 1 && !self.config.aof.enabled() {
            bail!("ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.");
        }
        let hub = Rc::clone(&self.config.replication);
        // TODO(#12): with `appendfsync no` and no replicas, `WAITAOF 1 0 300` after a write replies
        // [0,0] here, where Redis 8.12 replies [1,0]: without a backlog Redis does not advance
        // `master_repl_offset`, so the write is already covered by the fsynced offset.
        // `tests/it/waitaof.rs` asserts the current reply.
        // This client's writes must be fsynced, not later ones.
        let fsynced = FsyncedCounts {
            aof,
            hub,
            target: self.log.write_offset,
        };
        let enough = move |fsynced: &FsyncedCounts| {
            fsynced.local() >= num_local && fsynced.replicas() >= num_replicas
        };
        // Inside EXEC, as in Redis, report the counts without waiting.
        if self.in_exec || enough(&fsynced) {
            return Ok(fsynced.reply());
        }

        request_acks(&self.config);
        let satisfied = async {
            loop {
                // Enabled before the check, as the fsync thread may fsync
                // in between.
                let next_fsync = fsynced.aof.as_ref().map(|aof| aof.next_fsync());
                tokio::pin!(next_fsync);
                if let Some(next_fsync) = next_fsync.as_mut().as_pin_mut() {
                    next_fsync.enable();
                }
                if enough(&fsynced) {
                    return;
                }
                let fsync = async {
                    match next_fsync.as_mut().as_pin_mut() {
                        Some(next_fsync) => next_fsync.await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    () = fsynced.hub.ack_received() => {}
                    () = fsync => {}
                }
            }
        };
        let waited = async {
            match wait {
                XReadBlockType::Wait(limit) => {
                    let _ = time::timeout(limit, satisfied).await;
                }
                // A timeout of 0 waits forever, as in Redis.
                XReadBlockType::WaitIndefinitely | XReadBlockType::NoWait => satisfied.await,
            }
        };
        let client = Rc::clone(&self.client);
        // Satisfied before a `CLIENT UNBLOCK` runs, the wait counts as
        // served, as for `WAIT`.
        let ready = fsynced.clone();
        client.set_ready_check(Box::new(move || enough(&ready)));
        // Unblocked, it replies as when its timeout passes.
        // A monitor's line for it goes out before its reply once it blocks.
        let output = self.output.as_ref();
        server::unless_closed(
            &mut self.conn,
            &mut self.hung_up,
            Some(&client),
            output,
            waited,
        )
        .await?
        .done()?;
        Ok(fsynced.reply())
    }
}

/// What a replica asked for with `PSYNC <replid> <offset>`.
pub(super) struct Psync {
    replid: String,
    /// The first byte of the stream it does not have, or -1.
    offset: i64,
    /// Asked with `SYNC`, the protocol before `PSYNC`: a full resync,
    /// without the `FULLRESYNC` line, to a replica that never acknowledges.
    legacy: bool,
    /// Asked by a leader failing over, which this server took over from.
    /// Once promoted, it must not refuse.
    failover: bool,
}

/// What `WAITAOF` counts: whether this server, and how many of its
/// replicas, fsynced their AOF up to `target`.
#[derive(Clone)]
struct FsyncedCounts {
    aof: Option<Rc<AofWriter>>,
    hub: Rc<ReplicationHub>,
    target: usize,
}

impl FsyncedCounts {
    /// 1 if this server's AOF is fsynced up to the target. Without an AOF
    /// it is 0, as Redis' fsynced offset is then -1.
    fn local(&self) -> usize {
        usize::from(
            self.aof
                .as_ref()
                .is_some_and(|aof| aof.fsynced_offset() >= self.target),
        )
    }

    fn replicas(&self) -> usize {
        self.hub.num_aof_acked(self.target)
    }

    /// `WAITAOF`'s reply: the local count, then the replicas'.
    fn reply(&self) -> Value {
        let count = |n: usize| Value::Integer(i64::try_from(n).unwrap_or(i64::MAX));
        Value::Array(vec![count(self.local()), count(self.replicas())])
    }
}

/// A whole number as Redis' `string2ll` reads one.
fn parse_whole(arg: &[u8]) -> Option<i64> {
    std::str::from_utf8(arg).ok().and_then(data::string2ll)
}

/// A timeout in milliseconds, as Redis' `getMonotonicTimeoutFromObjectOrReply`
/// reads one: bytes that are not UTF-8 are not an integer either.
fn timeout_arg(arg: &[u8]) -> Result<XReadBlockType> {
    std::str::from_utf8(arg)
        .map_err(|_| RedisError::TimeoutNotInteger)?
        .parse()
}

/// How often a replica waiting for its snapshot is sent a newline, as
/// Redis' replication cron does while it prepares one. More often under a
/// replication timeout short enough to need it.
const SNAPSHOT_KEEPALIVE: Duration = Duration::from_secs(1);

/// The longest `REPLCONF ip-address` taken: Redis' `NET_HOST_STR_LEN`.
const REPLICA_IP_MAX: usize = 256;

/// Redis' reply to PSYNC on a replica whose link to its leader is down.
const NOMASTERLINK: &str = "NOMASTERLINK Can't SYNC while not connected with my master";

/// Redis' reply to PSYNC while a `FAILOVER` runs.
const FAILING_OVER: &str = "NOMASTERLINK Can't SYNC while failing over";

/// Ask every replica to acknowledge its offset, as `WAIT` and `WAITAOF`
/// do, but not while a pause holds writes: the `GETACK` would move the
/// offset the replicas must reach. As in Redis' `beforeSleep`, it goes
/// once the pause ends, if this server is still a leader, and those asked
/// for meanwhile go as one.
fn request_acks(config: &Config) {
    let hub = &config.replication;
    // Not alongside one deferred, which goes for both.
    if !config.clients.holds(true) && !hub.acks_deferred() {
        hub.request_acks();
        return;
    }
    if !hub.defer_acks() {
        return;
    }
    let config = config.clone();
    tokio::task::spawn_local(async move {
        config.clients.until_released(true).await;
        config.replication.end_deferred_acks();
        if config.role.is_leader() {
            config.replication.request_acks();
        }
    });
}
