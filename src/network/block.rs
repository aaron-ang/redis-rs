//! What is sent to replicas and the AOF in the database each write was
//! made in. Each sink tracks the database it last selected, and a write in
//! another goes after a `SELECT`, as Redis' `replicationFeedSlaves` and
//! `feedAppendOnlyFile` emit one when `slaveseldb` or `aof_selected_db`
//! differs.

use super::resp::{encode_bulk_bytes, encode_header};
use super::server::{EXEC_FRAME, MULTI_FRAME};

/// `SELECT db`, RESP-encoded.
pub(super) fn select_frame(db: usize) -> Vec<u8> {
    let mut frame = Vec::with_capacity(32);
    encode_header(b'*', 2, &mut frame);
    encode_bulk_bytes(b"SELECT", &mut frame);
    encode_bulk_bytes(itoa::Buffer::new().format(db).as_bytes(), &mut frame);
    frame
}

/// Append `frame` to `out` for a sink that last selected `selected`,
/// after a `SELECT` if it is in another database than `db`.
pub(super) fn encode_in(db: usize, frame: &[u8], selected: &mut Option<usize>, out: &mut Vec<u8>) {
    if *selected != Some(db) {
        out.extend_from_slice(&select_frame(db));
        *selected = Some(db);
    }
    out.extend_from_slice(frame);
}

/// The writes of a transaction, sent as one piece once it ends: inside
/// `MULTI` and `EXEC` if more than one, so a crash cannot leave part of it
/// in the AOF or on a replica, each after the `SELECT` its sink needs.
#[derive(Default)]
pub(super) struct Block {
    bytes: Vec<u8>,
    /// Each run of frames in one database: the database, and where the
    /// run ends in `bytes`.
    runs: Vec<(usize, usize)>,
    /// How many commands the frames are.
    ops: usize,
}

impl Block {
    /// Add `frame`, of `ops` commands, made in database `db`.
    pub(super) fn push(&mut self, db: usize, frame: &[u8], ops: usize) {
        self.bytes.extend_from_slice(frame);
        match self.runs.last_mut() {
            Some((last, end)) if *last == db => *end = self.bytes.len(),
            _ => self.runs.push((db, self.bytes.len())),
        }
        self.ops += ops;
    }

    /// How many commands the block holds.
    pub(super) fn ops(&self) -> usize {
        self.ops
    }

    /// The block for a sink that last selected `selected`, which it
    /// updates. As in Redis, `MULTI` selects no database, so a `SELECT`
    /// goes inside it, before the first command in another database.
    pub(super) fn encode(&self, selected: &mut Option<usize>) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.bytes.len() + MULTI_FRAME.len() + EXEC_FRAME.len());
        if self.ops == 0 {
            return out;
        }
        let wrap = self.ops > 1;
        if wrap {
            out.extend_from_slice(MULTI_FRAME);
        }
        let mut start = 0;
        for &(db, end) in &self.runs {
            encode_in(db, &self.bytes[start..end], selected, &mut out);
            start = end;
        }
        if wrap {
            out.extend_from_slice(EXEC_FRAME);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_goes_where_the_database_changes() {
        let mut block = Block::default();
        block.push(0, b"a", 1);
        block.push(0, b"b", 1);
        block.push(2, b"c", 1);
        let mut selected = Some(0);
        let out = block.encode(&mut selected);
        let expected = [MULTI_FRAME, b"ab", &select_frame(2), b"c", EXEC_FRAME].concat();
        assert_eq!(out, expected);
        assert_eq!(selected, Some(2));
        assert_eq!(select_frame(2), b"*2\r\n$6\r\nSELECT\r\n$1\r\n2\r\n");
    }

    #[test]
    fn one_command_goes_alone_after_its_select() {
        let mut block = Block::default();
        block.push(1, b"a", 1);
        let mut selected = None;
        assert_eq!(
            block.encode(&mut selected),
            [&select_frame(1)[..], b"a"].concat()
        );
        assert_eq!(Block::default().encode(&mut selected), b"");
    }
}
