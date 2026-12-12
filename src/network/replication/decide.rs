//! The replication decisions that depend only on plain values: whether a
//! replica may continue the stream, how far behind it may join, which
//! replicas a `WAIT` counts, which replica a `FAILOVER` hands over to,
//! when a server refuses a `PSYNC`, and how a replication ID changes.
//!
//! Nothing here does I/O or allocates. The server calls these functions,
//! and so does the Stateright model in `tests/model_replication.rs`, so a
//! change to one of them is checked by the model.

/// Whether a server holds the stream a replica has up to offset `has`
/// under replication ID `asked`, as Redis' `masterTryPartialResynchronization`
/// checks `replid` and `replid2`. The server's ID is `current`; `previous`
/// is the ID it had before, if any, with the offset its stream ended at,
/// past which the two streams may differ.
#[must_use]
pub fn knows_stream<T: PartialEq + ?Sized>(
    asked: &T,
    has: usize,
    current: &T,
    previous: Option<(&T, usize)>,
) -> bool {
    asked == current || previous.is_some_and(|(id, end)| id == asked && has <= end)
}

/// How much of the stream follows offset `has`, if a backlog that holds
/// the stream from just after offset `start` to offset `end` holds all of
/// it.
#[must_use]
pub const fn backlog_after(start: usize, end: usize, has: usize) -> Option<usize> {
    if has < start || has > end {
        None
    } else {
        Some(end - has)
    }
}

/// How much of the stream a replica that has it up to offset `has` would
/// continue with, from a backlog that holds it from just after `start` to
/// `end`, or `None` if it must resync in full: the backlog lacks part of
/// it, or there is more of it than `max_join` (see [`max_join_backlog`]).
///
/// The caller checks first that the replica's ID is known (see
/// [`knows_stream`]).
#[must_use]
pub const fn partial_resync(
    start: usize,
    end: usize,
    has: usize,
    max_join: usize,
) -> Option<usize> {
    match backlog_after(start, end, has) {
        Some(len) if len <= max_join => Some(len),
        _ => None,
    }
}

/// An output limit raised to `floor` if it is below it, as Redis'
/// `checkClientOutputBufferLimits` raises a replica's limits to
/// `repl-backlog-size`, so a replica that continues from the backlog is
/// not dropped for it. A zero limit, which Redis takes as unset, stays
/// zero.
#[must_use]
pub const fn raised_limit(limit: usize, floor: usize) -> usize {
    if limit != 0 && limit < floor {
        floor
    } else {
        limit
    }
}

/// The most a replica may start with queued, joining a snapshot or
/// continuing from the backlog, given its hard output limit (raised as
/// [`raised_limit`] does), so it has room under the limit for the writes
/// made while it catches up.
#[must_use]
pub const fn max_join_backlog(hard_limit: usize) -> usize {
    hard_limit / 2
}

/// How many replicas a `WAIT` counts for `offset`, given each replica's
/// state as whether it is online (its snapshot was sent) and the offset
/// it acknowledged. `WAITAOF` passes the offset each fsynced instead.
/// Each connection counts, so a replica that reconnected before its old
/// connection was dropped counts twice, as in Redis.
#[must_use]
pub fn num_acked(replicas: impl IntoIterator<Item = (bool, usize)>, offset: usize) -> usize {
    replicas
        .into_iter()
        .filter(|&(online, acked)| online && acked >= offset)
        .count()
}

/// The replica a `FAILOVER` hands over to once one has acknowledged the
/// whole stream, up to `offset`, as Redis' `updateFailoverStatus` looks
/// for one: with `is_target`, the first replica it picks, if that one
/// has caught up, even if a later one it picks has; without, the first
/// of any that caught up. `replicas` come oldest first, each with the
/// offset it acknowledged.
#[must_use]
pub fn caught_up<R>(
    replicas: impl IntoIterator<Item = (R, usize)>,
    is_target: Option<impl Fn(&R) -> bool>,
    offset: usize,
) -> Option<R> {
    let mut replicas = replicas.into_iter();
    let (replica, acked) = match is_target {
        Some(is_target) => replicas.find(|(replica, _)| is_target(replica)),
        None => replicas.find(|&(_, acked)| acked == offset),
    }?;
    (acked == offset).then_some(replica)
}

/// Why a server refuses to serve a replica now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncRefusal {
    /// A failover is under way.
    FailingOver,
    /// It follows a leader it has no synced link to, so what it sent could
    /// not follow from its leader's stream.
    NoLeaderLink,
}

/// Whether a server may serve a replica's `PSYNC` or `SYNC`, as far as
/// replication goes, as Redis checks in `syncCommand`.
#[must_use]
pub const fn sync_refusal(failing_over: bool, leader_link_down: bool) -> Option<SyncRefusal> {
    if failing_over {
        Some(SyncRefusal::FailingOver)
    } else if leader_link_down {
        Some(SyncRefusal::NoLeaderLink)
    } else {
        None
    }
}

/// Why a server refuses a `PSYNC ... FAILOVER`, asking it to take over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailoverPsyncRefusal {
    /// It leads already.
    NotReplica,
    /// The `PSYNC` names another replication ID than its own, so it does
    /// not share the stream of the leader handing over.
    OtherReplid,
    /// It is failing over itself.
    FailingOver,
}

/// Whether a server takes over on a `PSYNC ... FAILOVER`, checked in
/// Redis' order: whether it is a replica, then whether the `PSYNC` names
/// its replication ID (`same_replid`), then whether it is failing over
/// itself, which Redis checks only after promoting it.
#[must_use]
pub const fn failover_psync_refusal(
    is_leader: bool,
    same_replid: bool,
    failing_over: bool,
) -> Option<FailoverPsyncRefusal> {
    if is_leader {
        Some(FailoverPsyncRefusal::NotReplica)
    } else if !same_replid {
        Some(FailoverPsyncRefusal::OtherReplid)
    } else if failing_over {
        Some(FailoverPsyncRefusal::FailingOver)
    } else {
        None
    }
}

/// Whether a replica that asked to continue under `asked` must take on
/// `replied`, the ID in its leader's `+CONTINUE`, as after a failover.
#[must_use]
pub fn continue_changes_replid<T: PartialEq + ?Sized>(asked: Option<&T>, replied: &T) -> bool {
    asked != Some(replied)
}

/// Make `new` the replication ID, and return the old one with `offset`,
/// where its stream ends, to keep as the previous ID, as Redis'
/// `shiftReplicationId` keeps `replid2` and `second_replid_offset`.
/// Replicas may continue under the old one up to that offset.
#[must_use]
pub fn shift_replid<T>(current: &mut T, new: T, offset: usize) -> (T, usize) {
    (std::mem::replace(current, new), offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn knows_the_previous_id_only_up_to_where_it_ended() {
        assert!(knows_stream("a", 9, "a", None));
        assert!(knows_stream("b", 5, "a", Some(("b", 5))));
        assert!(!knows_stream("b", 6, "a", Some(("b", 5))));
        assert!(!knows_stream("c", 0, "a", Some(("b", 5))));
    }

    #[test]
    fn continues_only_within_the_backlog_and_the_join_cap() {
        assert_eq!(partial_resync(10, 20, 10, 10), Some(10));
        assert_eq!(partial_resync(10, 20, 20, 0), Some(0));
        assert_eq!(partial_resync(10, 20, 9, 100), None);
        assert_eq!(partial_resync(10, 20, 21, 100), None);
        assert_eq!(partial_resync(10, 20, 12, 7), None);
    }

    #[test]
    fn hands_over_to_the_target_only_once_it_caught_up() {
        let replicas = [('a', 5), ('b', 7), ('c', 7)];
        let any = None::<fn(&char) -> bool>;
        assert_eq!(caught_up(replicas, any, 7), Some('b'));
        assert_eq!(
            caught_up(replicas, Some(|r: &char| *r == 'c'), 7),
            Some('c')
        );
        assert_eq!(caught_up(replicas, Some(|r: &char| *r == 'a'), 7), None);
        assert_eq!(caught_up(replicas, any, 8), None);
    }

    #[test]
    fn counts_online_replicas_that_acked() {
        assert_eq!(num_acked([(true, 5), (false, 9), (true, 4)], 5), 1);
    }
}
