//! Zero-copy client requests.
//!
//! A request is a RESP array of bulk strings. Its arguments are `Bytes`
//! slices of the connection's read buffer: parsing allocates nothing per
//! argument and copies no argument data. Handlers copy only what they store.
//!
//! A client may also send an inline command, a line of arguments split as
//! Redis' `sdssplitargs` splits them. Such a request is encoded as a RESP
//! array of its own, so the frame passed on to the AOF and replicas is RESP.

use std::cell::Cell;
use std::fmt;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use smallvec::SmallVec;

use crate::commands::{self, Command};

use super::resp::{self, ParseError, MAX_HEADER_LEN, MAX_NEGATIVE_HEADER_LEN};

/// Requests with up to this many arguments (including the command name)
/// keep their argument list inline, without a heap allocation.
const INLINE_ARGS: usize = 4;
/// Smallest encoded argument, `$0\r\n\r\n`. Bounds how many arguments the
/// buffered bytes can hold, whatever count the client declares.
const MIN_BULK_LEN: usize = b"$0\r\n\r\n".len();
/// Most arguments a request may declare: Redis' `INT_MAX`.
const MAX_ARGS: usize = 2_147_483_647;
/// Most arguments a client that has not authenticated may declare, as in
/// Redis' `processMultibulkBuffer`.
const UNAUTHENTICATED_MAX_ARGS: usize = 10;
/// Longest argument a client that has not authenticated may declare, as
/// in Redis' `processMultibulkBuffer`.
const UNAUTHENTICATED_MAX_BULK_LEN: usize = 16 * 1024;
/// Longest inline command Redis waits for the end of, without a newline
/// in the buffer: its `PROTO_INLINE_MAX_SIZE`.
const PROTO_INLINE_MAX_SIZE: usize = 64 * 1024;
/// Most bytes Redis reads from a client at a time: its `PROTO_IOBUF_LEN`.
const PROTO_IOBUF_LEN: usize = 16 * 1024;
/// Where Redis' newline search ends for an inline command that arrives at
/// once, from the start of a read: Redis checks [`PROTO_INLINE_MAX_SIZE`]
/// after each read, so it refuses the line once the reads that hold no
/// newline buffer more than that.
const INLINE_SEARCH_LEN: usize = (PROTO_INLINE_MAX_SIZE / PROTO_IOBUF_LEN + 1) * PROTO_IOBUF_LEN;
/// Requests Redis parses in one go before it runs them, as its
/// `lookahead` default. It checks each bulk length against the limit in
/// force as it parses, so the requests parsed with a `CONFIG SET` keep the
/// limit from before it. Each call to [`RequestParser::split`] starts such
/// a window, where Redis starts one once it has run all it parsed, so the
/// windows can differ where Redis' reads of 16 KiB would have ended
/// within a frame that is buffered here in full.
const LOOKAHEAD: usize = 16;

/// Shorter values are cheaper to copy when stored.
const VALUE_COPY_MIN: usize = 64;

/// Bytes of values after which the rest of a batch is copied when stored.
/// Copies, and the values they replace, use memory until the batch ends, which
/// counts toward `maxmemory`.
const BATCH_COPY_MAX: usize = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    /// The complete RESP frame, as received. Forwarded as-is to the AOF and
    /// replicas. A client's inline command, or a frame of a client's whose
    /// bulk strings do not all end with `\r\n`, is encoded anew.
    raw: Bytes,
    /// Bytes the request took in the read buffer, which differ from
    /// `raw`'s length where it was encoded anew.
    wire_len: usize,
    command: Option<Command>,
    /// Command name followed by its arguments.
    parts: SmallVec<[Bytes; INLINE_ARGS]>,
    /// Where the frame starts among the bytes consumed by its batch,
    /// counting skipped empty arrays. A replica uses it for its offset.
    offset: usize,
    value: ValueCopy,
}

/// A copy of the value a request stores, then, once its command takes it,
/// the value it replaced. Repeats the arguments, so clones and comparisons
/// leave it out.
#[derive(Default)]
struct ValueCopy(Cell<Option<Arc<[u8]>>>);

impl Clone for ValueCopy {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl fmt::Debug for ValueCopy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ValueCopy")
    }
}

impl PartialEq for ValueCopy {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for ValueCopy {}

impl Request {
    /// The value of a `SET`, if it was copied as the request was parsed and not
    /// yet taken.
    ///
    /// Like Redis, this copies on the I/O thread rather than the command
    /// thread. It also groups a batch's copies before its key lookups, so the
    /// CPU finishes the writes while it waits for the keys.
    pub(super) fn take_value(&self) -> Option<Arc<[u8]>> {
        self.value.0.take()
    }

    /// Drop `replaced` along with this request, which is on the client's own
    /// I/O thread: allocators are slow to take back memory on one thread that
    /// they gave to another.
    pub(super) fn drop_with(&self, replaced: Arc<[u8]>) {
        self.value.0.set(Some(replaced));
    }

    /// Returns how many bytes it copied.
    fn copy_value(&self) -> usize {
        if self.command != Some(Command::Set) {
            return 0;
        }
        let Some(value) = self.parts.get(2).filter(|v| v.len() >= VALUE_COPY_MIN) else {
            return 0;
        };
        self.value.0.set(Some(value[..].into()));
        value.len()
    }

    #[must_use]
    pub fn name(&self) -> &[u8] {
        &self.parts[0]
    }

    /// Looked up during parsing, which as in Redis may be on an I/O thread.
    #[must_use]
    pub fn command(&self) -> Option<Command> {
        self.command
    }

    #[must_use]
    pub fn args(&self) -> &[Bytes] {
        &self.parts[1..]
    }

    /// The command's name, then its arguments.
    #[must_use]
    pub fn argv(&self) -> &[Bytes] {
        &self.parts
    }

    #[must_use]
    pub fn raw(&self) -> &Bytes {
        &self.raw
    }

    #[must_use]
    pub fn end(&self) -> usize {
        self.offset + self.wire_len
    }

    /// Where the frame starts among the bytes its batch consumed.
    #[must_use]
    pub fn offset(&self) -> usize {
        self.offset
    }

    /// Bytes the request took in the read buffer.
    #[must_use]
    pub fn wire_len(&self) -> usize {
        self.wire_len
    }

    pub(super) fn shift_offset(&mut self, by: usize) {
        self.offset += by;
    }

    /// Copy this request into its own allocation, so holding it (e.g. queued
    /// in MULTI) does not keep the whole read buffer it came from alive.
    ///
    /// # Panics
    /// Never: `raw` is a frame that already parsed.
    #[must_use]
    pub fn detach(&self) -> Self {
        let mut requests = Vec::with_capacity(1);
        let mut detached = split_requests(&mut BytesMut::from(&self.raw[..]), &mut requests)
            .ok()
            .and_then(|_| requests.pop())
            .expect("a parsed frame parses again");
        detached.offset = self.offset;
        detached.wire_len = self.wire_len;
        detached
    }
}

/// Byte layout of one frame, relative to its start.
struct Frame {
    /// Bytes the frame takes in the buffer.
    len: usize,
    /// `(start, end)` of each bulk string's data. Empty for `*0`, negative
    /// counts and empty lines.
    parts: SmallVec<[(usize, usize); INLINE_ARGS]>,
    /// The frame encoded anew, as RESP, which `parts` then index into.
    encoded: Option<Bytes>,
}

impl Frame {
    /// A frame of `len` bytes with nothing to run.
    fn skipped(len: usize) -> Self {
        Frame {
            len,
            parts: SmallVec::new(),
            encoded: None,
        }
    }

    /// The bytes `parts` index into, given those of the frame in the buffer.
    fn bytes<'a>(&'a self, buffered: &'a [u8]) -> &'a [u8] {
        self.encoded.as_deref().unwrap_or(buffered)
    }
}

/// Progress through a frame that has not fully arrived, so the next read
/// resumes where parsing stopped instead of starting the frame again (as
/// Redis does with `multibulklen` and `bulklen`). Offsets are relative to
/// the frame start, which is always the front of the buffer.
#[derive(Default)]
struct Partial {
    /// Declared argument count, once the array header has been parsed.
    count: Option<usize>,
    /// Offset just past the last complete argument.
    pos: usize,
    /// The length and data offset of the argument after it, once its
    /// header has been parsed and checked, as Redis keeps `bulklen`: a
    /// limit set meanwhile does not apply to it.
    bulk: Option<(usize, usize)>,
    parts: SmallVec<[(usize, usize); INLINE_ARGS]>,
    /// Buffer length needed before parsing can progress.
    need: usize,
    /// A bulk string was not followed by `\r\n`, which Redis does not
    /// check: it skips the two bytes after it, whatever they are.
    bad_terminator: bool,
    /// Bytes of an inline command searched for its newline so far.
    inline_scanned: usize,
}

/// Splits requests off a connection's read buffer, remembering how far it
/// got through an incomplete frame.
pub struct RequestParser {
    partial: Partial,
    rules: Rules,
    /// A malformed frame found after complete requests, reported on the
    /// next call as found, as Redis reports a read error it found while
    /// parsing ahead once the requests before it have run.
    error: Option<ParseError>,
    /// A `CONFIG SET` was split off since the last `EXEC`, `DISCARD` or
    /// `RESET`, so it may be queued in `MULTI` for the next `EXEC` to run.
    config_set_queued: bool,
    /// The requests the last call split off may change the limits.
    limits_may_change: bool,
}

/// What a parser accepts.
#[derive(Clone, Copy)]
struct Rules {
    /// Longest argument accepted, as Redis' `proto-max-bulk-len`.
    max_bulk_len: usize,
    /// A client's, rather than input the server trusts, its own AOF or its
    /// leader. A client's parser:
    /// - rejects lengths with leading zeros, as Redis does, and encodes
    ///   anew a frame whose bulk strings do not all end with `\r\n`, so
    ///   every frame forwarded is in canonical form;
    /// - once a request that may change the limits is split off, stops at
    ///   the end of Redis' [`LOOKAHEAD`], so those after it are parsed
    ///   with the limits it leaves;
    /// - accepts inline commands, where the other takes only an empty
    ///   line, as Redis takes from its master to keep the link alive.
    client: bool,
    /// The client has authenticated, or need not. Otherwise, as in Redis,
    /// a request may declare at most `UNAUTHENTICATED_MAX_ARGS` arguments
    /// of at most `UNAUTHENTICATED_MAX_BULK_LEN` bytes, and only one
    /// request is split off at a time, so a pipelined `AUTH` takes effect
    /// before the requests after it are parsed.
    authenticated: bool,
}

impl Default for RequestParser {
    /// A parser that accepts arguments of any length, and lengths with
    /// leading zeros, for input the server trusts: its own AOF, which an
    /// earlier version may have written, or its leader.
    fn default() -> Self {
        Self {
            partial: Partial::default(),
            rules: Rules {
                max_bulk_len: usize::MAX,
                client: false,
                authenticated: true,
            },
            error: None,
            config_set_queued: false,
            limits_may_change: false,
        }
    }
}

/// The commonest names are constants, which saves two updates of the
/// buffer's reference count per request.
fn name_of(raw: &Bytes, from: usize, to: usize) -> Bytes {
    match &raw[from..to] {
        b"GET" => Bytes::from_static(b"GET"),
        b"SET" => Bytes::from_static(b"SET"),
        b"get" => Bytes::from_static(b"get"),
        b"set" => Bytes::from_static(b"set"),
        _ => raw.slice(from..to),
    }
}

/// Most frames expected in one read; larger pipelines spill to the heap.
const INLINE_FRAMES: usize = 16;

impl RequestParser {
    /// A parser for a client, which rejects an argument longer than
    /// `max_bulk_len` as soon as its header arrives, before buffering it,
    /// and lengths with leading zeros. The client counts as authenticated
    /// until [`set_authenticated`](Self::set_authenticated) says otherwise.
    #[must_use]
    pub fn new(max_bulk_len: usize) -> Self {
        Self {
            partial: Partial::default(),
            rules: Rules {
                max_bulk_len,
                client: true,
                authenticated: true,
            },
            error: None,
            config_set_queued: false,
            limits_may_change: false,
        }
    }

    /// Refuse arguments longer than `max_bulk_len` in the requests split
    /// from now on.
    pub fn set_max_bulk_len(&mut self, max_bulk_len: usize) {
        self.rules.max_bulk_len = max_bulk_len;
    }

    /// Set whether the client has authenticated, or need not, for the
    /// requests split from now on. One that has not is held to Redis'
    /// tighter limits, and gets one request per call.
    pub fn set_authenticated(&mut self, authenticated: bool) {
        self.rules.authenticated = authenticated;
    }

    /// Move the complete requests at the front of `buf` into `out`, and
    /// return the number of bytes consumed. Empty arrays and empty lines are
    /// skipped, as Redis does, but still count as consumed; a partial frame stays in `buf`.
    ///
    /// That is every complete request, except for a client: one that has
    /// not authenticated gets only the first, and once a request that may
    /// change the limits is split off (see
    /// [`limits_may_change`](Self::limits_may_change)), splitting stops at
    /// the end of Redis' window of [`LOOKAHEAD`] frames, counted from the
    /// first frame of this call, empty ones included, as Redis counts them.
    ///
    /// # Errors
    /// Returns `ParseError` if the first frame is malformed. A malformed
    /// frame after complete ones is reported on the next call, so the
    /// commands before it still run.
    pub fn split(
        &mut self,
        buf: &mut BytesMut,
        out: &mut Vec<Request>,
    ) -> Result<usize, ParseError> {
        if let Some(e) = self.error.take() {
            return Err(e);
        }
        let mut frames = SmallVec::<[Frame; INLINE_FRAMES]>::new();
        let mut consumed = 0;
        let mut has_request = false;
        self.limits_may_change = false;
        loop {
            match parse_frame(&buf[consumed..], &mut self.partial, self.rules) {
                Ok(Some(frame)) => {
                    if self.rules.client {
                        let bytes = frame.bytes(&buf[consumed..consumed + frame.len]);
                        self.note_limit_changes(bytes, &frame);
                    }
                    consumed += frame.len;
                    has_request |= !frame.parts.is_empty();
                    frames.push(frame);
                    if has_request && !self.rules.authenticated {
                        // As Redis' lookahead of one before `AUTH`: the
                        // next request is parsed once this one has run.
                        break;
                    }
                    if self.limits_may_change && frames.len().is_multiple_of(LOOKAHEAD) {
                        break;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    self.partial = Partial::default();
                    // Report the error now unless there are requests to run
                    // first; otherwise the caller would wait for input that
                    // cannot help.
                    if !has_request {
                        return Err(e);
                    }
                    self.error = Some(e);
                    break;
                }
            }
        }

        let made = out.len();
        out.reserve(frames.len());
        let chunk = buf.split_to(consumed).freeze();
        let mut start = 0;
        for frame in frames {
            let end = start + frame.len;
            if !frame.parts.is_empty() {
                let raw = frame.encoded.unwrap_or_else(|| chunk.slice(start..end));
                let mut parts = frame.parts.iter();
                let name = parts.next().map(|&(from, to)| name_of(&raw, from, to));
                let named = name.as_deref().unwrap_or_default();
                let command = match out.last() {
                    Some(before) if before.name() == named => before.command,
                    _ => commands::parse_command(named),
                };
                out.push(Request {
                    command,
                    parts: name
                        .into_iter()
                        .chain(parts.map(|&(from, to)| raw.slice(from..to)))
                        .collect(),
                    raw,
                    wire_len: frame.len,
                    offset: start,
                    value: ValueCopy::default(),
                });
            }
            start = end;
        }
        if self.rules.client {
            // After all the slices are made: each reference count update would wait for
            // the copy before it.
            let mut copied = 0;
            for request in &out[made..] {
                if copied >= BATCH_COPY_MAX {
                    break;
                }
                copied += request.copy_value();
            }
        }
        Ok(consumed)
    }
}

impl RequestParser {
    /// Whether the requests the last [`split`](Self::split) returned may
    /// change the limits the requests after them are parsed with, once
    /// they have run: `CONFIG SET`, an `EXEC` that may run one queued in
    /// `MULTI`, or `RESET`, which may take the client back to the limits of
    /// one that has not authenticated. Always false but for a client.
    #[must_use]
    pub fn limits_may_change(&self) -> bool {
        self.limits_may_change
    }

    /// Note whether the request in `frame`, whose bytes are `raw`, may
    /// change the limits: see [`limits_may_change`](Self::limits_may_change).
    fn note_limit_changes(&mut self, raw: &[u8], frame: &Frame) {
        let part = |i: usize| frame.parts.get(i).map(|&(from, to)| &raw[from..to]);
        let Some(name) = part(0).filter(|name| (4..=7).contains(&name.len())) else {
            return;
        };
        if name.eq_ignore_ascii_case(b"config") {
            if part(1).is_some_and(|sub| sub.eq_ignore_ascii_case(b"set")) {
                self.config_set_queued = true;
                self.limits_may_change = true;
            }
        } else if name.eq_ignore_ascii_case(b"exec") {
            self.limits_may_change |= std::mem::take(&mut self.config_set_queued);
        } else if name.eq_ignore_ascii_case(b"discard") {
            self.config_set_queued = false;
        } else if name.eq_ignore_ascii_case(b"reset") {
            self.config_set_queued = false;
            self.limits_may_change = true;
        }
    }
}

/// Split every complete request off a buffer that holds no earlier partial
/// frame, such as a whole file. See [`RequestParser::split`].
///
/// # Errors
/// Returns `ParseError` if the first frame is malformed.
pub fn split_requests(buf: &mut BytesMut, out: &mut Vec<Request>) -> Result<usize, ParseError> {
    RequestParser::default().split(buf, out)
}

/// Continue parsing the request frame at the front of `buf` from `p`.
/// Returns `Ok(None)` if the frame is not complete yet, with `p` updated.
fn parse_frame(buf: &[u8], p: &mut Partial, rules: Rules) -> Result<Option<Frame>, ParseError> {
    if buf.len() < p.need {
        return Ok(None);
    }
    let count = if let Some(count) = p.count {
        count
    } else {
        if rules.client && buf.first().is_some_and(|&b| b != b'*') {
            return parse_inline(buf, p);
        }
        // An empty line, as Redis skips for its master too. A replica
        // sends a bare `\n` to keep its link alive while it loads a
        // snapshot.
        let blank = match buf {
            [b'\n', ..] => Some(1),
            [b'\r', b'\n', ..] => Some(2),
            [b'\r'] => return Ok(None),
            _ => None,
        };
        if let Some(len) = blank {
            return Ok(Some(Frame::skipped(len)));
        }
        // TODO(#12): on the leader link a non-empty inline line fails here as `expected '*'`, where
        // Redis logs `Master using the inline protocol. Desync?`. Both drop the connection; only
        // the logged text differs.
        let Some((count, pos)) = parse_header(buf, 0, b'*', MAX_ARGS, rules.client)? else {
            return Ok(None);
        };
        let Some(count) = count else {
            // A null array, or any negative count: nothing to run, as
            // Redis skips it.
            return Ok(Some(Frame::skipped(pos)));
        };
        if count > UNAUTHENTICATED_MAX_ARGS && !rules.authenticated {
            return Err(ParseError("unauthenticated multibulk length"));
        }
        p.count = Some(count);
        p.pos = pos;
        p.parts.reserve(count.min((buf.len() - pos) / MIN_BULK_LEN));
        count
    };

    while p.parts.len() < count {
        let (len, data) = if let Some(bulk) = p.bulk {
            bulk
        } else {
            let Some((len, data)) =
                parse_header(buf, p.pos, b'$', rules.max_bulk_len, rules.client)?
            else {
                return Ok(None);
            };
            let len = len.ok_or(ParseError(INVALID_BULK_LEN))?;
            if len > UNAUTHENTICATED_MAX_BULK_LEN && !rules.authenticated {
                return Err(ParseError("unauthenticated bulk length"));
            }
            p.bulk = Some((len, data));
            (len, data)
        };
        let end = data + len;
        if buf.len() < end + 2 {
            p.need = end + 2;
            return Ok(None);
        }
        p.bad_terminator |= &buf[end..end + 2] != b"\r\n";
        p.parts.push((data, end));
        p.pos = end + 2;
        p.bulk = None;
    }
    let mut frame = Frame {
        len: p.pos,
        parts: std::mem::take(&mut p.parts),
        encoded: None,
    };
    // A client's frame is passed on in canonical form. One from the
    // leader or the AOF is kept as it is, so a replica's offset counts
    // the bytes its leader sent.
    if p.bad_terminator && rules.client {
        let (encoded, parts) = encode(frame.parts.iter().map(|&(from, to)| &buf[from..to]));
        frame.encoded = Some(encoded);
        frame.parts = parts;
    }
    *p = Partial::default();
    Ok(Some(frame))
}

/// Continue parsing the inline command at the front of `buf`, as Redis'
/// `processInlineBuffer` does. Returns `Ok(None)` until its newline is
/// buffered. A line that holds no argument is skipped.
fn parse_inline(buf: &[u8], p: &mut Partial) -> Result<Option<Frame>, ParseError> {
    // Redis looks for the newline with `strchr`, which stops at a NUL, so
    // a NUL before it leaves the command waiting until it is too big.
    let scanned = p.inline_scanned;
    let Some(newline) = buf[scanned..]
        .iter()
        .position(|&b| b == b'\n' || b == 0)
        .map(|i| scanned + i)
        .filter(|&i| buf[i] == b'\n')
    else {
        if buf.len() > PROTO_INLINE_MAX_SIZE {
            return Err(ParseError("too big inline request"));
        }
        p.inline_scanned = buf[scanned..]
            .iter()
            .position(|&b| b == 0)
            .map_or(buf.len(), |i| scanned + i);
        return Ok(None);
    };
    if newline >= INLINE_SEARCH_LEN {
        return Err(ParseError("too big inline request"));
    }
    *p = Partial::default();
    let line_end = if newline > 0 && buf[newline - 1] == b'\r' {
        newline - 1
    } else {
        newline
    };
    let args = split_args(&buf[..line_end]).ok_or(ParseError("unbalanced quotes in request"))?;
    if args.is_empty() {
        return Ok(Some(Frame::skipped(newline + 1)));
    }
    let (encoded, parts) = encode(args.iter().map(Vec::as_slice));
    Ok(Some(Frame {
        len: newline + 1,
        parts,
        encoded: Some(encoded),
    }))
}

/// Encode `args` as a RESP array of bulk strings. Returns it, with the
/// `(start, end)` of each argument's data in it.
fn encode<'a>(
    args: impl ExactSizeIterator<Item = &'a [u8]> + Clone,
) -> (Bytes, SmallVec<[(usize, usize); INLINE_ARGS]>) {
    let data: usize = args.clone().map(<[u8]>::len).sum();
    let mut out =
        BytesMut::with_capacity(MAX_HEADER_LEN * (args.len() + 1) + data + 2 * args.len());
    let mut parts = SmallVec::with_capacity(args.len());
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        parts.push((out.len(), out.len() + arg.len()));
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    (out.freeze(), parts)
}

/// C's `isspace` in the C locale.
fn is_c_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

/// The value of an ASCII hex digit.
fn hex_value(b: u8) -> u8 {
    match b {
        b'0'..=b'9' => b - b'0',
        b'a'..=b'f' => b - b'a' + 10,
        _ => b - b'A' + 10,
    }
}

/// Split an inline command's line into arguments, as Redis'
/// `sdssplitargs` does: arguments are separated by blanks, may be quoted
/// with `"`, where C escapes and `\\xHH` apply, or with `'`, where only
/// `\\'` does. Returns `None` for unbalanced quotes, or a closing quote
/// that a blank does not follow. `line` holds no NUL, the end of the C
/// string `sdssplitargs` reads.
fn split_args(line: &[u8]) -> Option<Vec<Vec<u8>>> {
    // As C reads the string: a NUL past its end.
    let at = |i: usize| line.get(i).copied().unwrap_or(0);
    let mut args = Vec::new();
    let mut i = 0;
    loop {
        while at(i) != 0 && is_c_space(at(i)) {
            i += 1;
        }
        if at(i) == 0 {
            return Some(args);
        }
        let mut current = Vec::new();
        let (mut in_double, mut in_single, mut done) = (false, false, false);
        while !done {
            let c = at(i);
            if in_double {
                if c == b'\\'
                    && at(i + 1) == b'x'
                    && at(i + 2).is_ascii_hexdigit()
                    && at(i + 3).is_ascii_hexdigit()
                {
                    current.push(hex_value(at(i + 2)) * 16 + hex_value(at(i + 3)));
                    i += 3;
                } else if c == b'\\' && at(i + 1) != 0 {
                    i += 1;
                    current.push(match at(i) {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'b' => 0x08,
                        b'a' => 0x07,
                        other => other,
                    });
                } else if c == b'"' {
                    if at(i + 1) != 0 && !is_c_space(at(i + 1)) {
                        return None;
                    }
                    done = true;
                } else if c == 0 {
                    return None;
                } else {
                    current.push(c);
                }
            } else if in_single {
                if c == b'\\' && at(i + 1) == b'\'' {
                    i += 1;
                    current.push(b'\'');
                } else if c == b'\'' {
                    if at(i + 1) != 0 && !is_c_space(at(i + 1)) {
                        return None;
                    }
                    done = true;
                } else if c == 0 {
                    return None;
                } else {
                    current.push(c);
                }
            } else {
                match c {
                    b' ' | b'\n' | b'\r' | b'\t' | 0 => done = true,
                    b'"' => in_double = true,
                    b'\'' => in_single = true,
                    _ => current.push(c),
                }
            }
            if at(i) != 0 {
                i += 1;
            }
        }
        args.push(current);
    }
}

const INVALID_BULK_LEN: &str = "invalid bulk length";

/// Parse a `<prefix><len>\r\n` header at `buf[start]`. Returns the length
/// (`None` if negative) and the offset just past the header. A length above
/// `max` is rejected, with Redis' error.
fn parse_header(
    buf: &[u8],
    start: usize,
    prefix: u8,
    max: usize,
    canonical: bool,
) -> Result<Option<(Option<usize>, usize)>, ParseError> {
    let rest = &buf[start..];
    match rest.first() {
        None => return Ok(None),
        Some(&b) if b == prefix => {}
        // TODO(#12): Redis 8.12 appends the byte it found, as in `Protocol error: expected '$', got
        // 'x'`; this reply lacks the `, got '<c>'` suffix.
        Some(_) => {
            return Err(ParseError(if prefix == b'*' {
                "expected '*'"
            } else {
                "expected '$'"
            }))
        }
    }
    let Some(line_end) = resp::find_crlf(&rest[1..]) else {
        let max_len = if rest.get(1) == Some(&b'-') {
            MAX_NEGATIVE_HEADER_LEN
        } else {
            MAX_HEADER_LEN
        };
        // TODO(#12): a header with no CRLF is refused after about 23 bytes. Redis waits for up to
        // `PROTO_INLINE_MAX_SIZE` bytes and then replies `Protocol error: too big mbulk count
        // string` (or `too big bulk count string` for a `$` header).
        if rest.len() >= max_len {
            return Err(ParseError("too big header"));
        }
        return Ok(None);
    };
    let len = resp::parse_len(&rest[1..=line_end], max, canonical).map_err(|()| {
        ParseError(if prefix == b'*' {
            "invalid multibulk length"
        } else {
            INVALID_BULK_LEN
        })
    })?;
    Ok(Some((len, start + line_end + 3)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(input: &[u8]) -> (Result<usize, ParseError>, Vec<Request>, BytesMut) {
        let mut buf = BytesMut::from(input);
        let mut out = Vec::new();
        let result = split_requests(&mut buf, &mut out);
        (result, out, buf)
    }

    #[test]
    fn copies_values_up_to_a_limit_in_each_batch() {
        let value = "x".repeat(10_000);
        let set = format!("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$10000\r\n{value}\r\n");
        let mut buf = BytesMut::from(set.repeat(100).as_bytes());
        let mut requests = Vec::new();
        RequestParser::new(usize::MAX)
            .split(&mut buf, &mut requests)
            .unwrap();
        assert_eq!(requests.len(), 100);
        let copies: Vec<_> = requests.iter().map_while(Request::take_value).collect();
        assert_eq!(copies.len(), BATCH_COPY_MAX.div_ceil(value.len()));
        assert!(requests[copies.len()..]
            .iter()
            .all(|request| request.take_value().is_none()));
    }

    #[test]
    fn splits_pipelined_requests_and_keeps_partial_tail() {
        let input = b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET";
        let (result, out, rest) = split(input);
        result.unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].name(), b"GET");
        assert_eq!(out[0].args(), [Bytes::from_static(b"a")]);
        assert_eq!(out[0].raw().as_ref(), b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n");
        assert_eq!(out[1].name(), b"PING");
        assert_eq!(out[1].args(), Vec::<Bytes>::new());
        assert_eq!(rest.as_ref(), b"*2\r\n$3\r\nGET");
    }

    #[test]
    fn every_strict_prefix_is_incomplete() {
        let input = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n";
        for end in 0..input.len() {
            let (result, out, rest) = split(&input[..end]);
            result.unwrap();
            assert_eq!(out, Vec::new(), "prefix {end}");
            assert_eq!(rest.as_ref(), &input[..end]);
        }
        let (_, out, rest) = split(input);
        assert_eq!(out.len(), 1);
        assert!(rest.is_empty());
    }

    #[test]
    fn bulk_may_contain_crlf_and_binary() {
        let (result, out, _) = split(b"*2\r\n$4\r\nECHO\r\n$4\r\n\r\n\xff\x00\r\n");
        result.unwrap();
        assert_eq!(out[0].args()[0].as_ref(), b"\r\n\xff\x00");
    }

    #[test]
    fn skips_empty_and_null_arrays() {
        let input = b"*0\r\n*-1\r\n*1\r\n$4\r\nPING\r\n*0\r\n";
        let (result, out, rest) = split(input);
        // Skipped arrays still count towards the bytes consumed and offsets.
        assert_eq!(result.unwrap(), input.len());
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].name(), b"PING");
        assert_eq!(out[0].offset(), b"*0\r\n*-1\r\n".len());
        assert!(rest.is_empty());
    }

    #[test]
    fn skips_empty_lines() {
        // A replica's keepalive newlines, and an empty inline line.
        let input = b"\n\n\r\n*1\r\n$4\r\nPING\r\n\n";
        let (result, out, rest) = split(input);
        assert_eq!(result.unwrap(), input.len());
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].offset(), 4);
        assert!(rest.is_empty());
        // A lone `\r` may be the start of a `\r\n`.
        let (result, out, rest) = split(b"\r");
        assert_eq!(result.unwrap(), 0);
        assert_eq!(out, Vec::new());
        assert_eq!(rest, &b"\r"[..]);
    }

    #[test]
    fn error_after_complete_frames_is_deferred() {
        let mut buf = BytesMut::from(&b"*1\r\n$4\r\nPING\r\n+OK\r\n"[..]);
        let mut out = Vec::new();
        split_requests(&mut buf, &mut out).unwrap();
        assert_eq!(out.len(), 1);
        out.clear();
        assert!(split_requests(&mut buf, &mut out).is_err());
        assert_eq!(out, Vec::new());
    }

    #[test]
    fn detach_copies_and_keeps_layout() {
        let (_, out, _) = split(b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n*1\r\n$4\r\nPING\r\n");
        let detached = out[0].detach();
        assert_eq!(detached, out[0]);
        assert_ne!(detached.raw().as_ptr(), out[0].raw().as_ptr());
    }

    #[test]
    fn error_after_only_empty_arrays_is_reported_now() {
        let (result, out, _) = split(b"*0\r\n?garbage\r\n");
        assert!(result.is_err());
        assert_eq!(out, Vec::new());
    }

    #[test]
    fn rejects_malformed_requests() {
        for input in [
            &b"+PING\r\n"[..],
            b"*1\r\n:1\r\n",
            b"*1\r\n$-1\r\n",
            b"*x\r\n",
        ] {
            assert!(split(input).0.is_err(), "{input:?}");
        }
    }

    #[test]
    fn huge_declared_count_waits_without_preallocating() {
        let (result, out, _) = split(b"*100000000\r\n$4\r\nPING\r\n");
        result.unwrap();
        assert_eq!(out, Vec::new());
    }

    #[test]
    fn resumes_a_frame_split_across_reads() {
        let input = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n*1\r\n$4\r\nPING\r\n";
        let mut parser = RequestParser::default();
        let mut buf = BytesMut::new();
        let mut out = Vec::new();
        // Feed one byte at a time, as a slow client would.
        for &byte in input {
            buf.extend_from_slice(&[byte]);
            parser.split(&mut buf, &mut out).unwrap();
        }
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].args()[1].as_ref(), b"hello");
        assert_eq!(out[1].name(), b"PING");
        assert!(buf.is_empty());
    }

    #[test]
    fn waits_for_a_large_bulk_without_reparsing() {
        let mut parser = RequestParser::default();
        let mut buf = BytesMut::from(&b"*2\r\n$4\r\nECHO\r\n$100\r\n"[..]);
        let mut out = Vec::new();
        parser.split(&mut buf, &mut out).unwrap();
        assert_eq!(parser.partial.parts.len(), 1);
        assert_eq!(parser.partial.need, buf.len() + 100 + 2);
        buf.extend_from_slice(&[b'x'; 100]);
        buf.extend_from_slice(b"\r\n");
        parser.split(&mut buf, &mut out).unwrap();
        assert_eq!(out[0].args()[0].len(), 100);
    }

    #[test]
    fn rejects_an_argument_over_the_limit_before_it_arrives() {
        let mut parser = RequestParser::new(10);
        let mut out = Vec::new();
        let mut buf = BytesMut::from(&b"*2\r\n$4\r\nECHO\r\n$10\r\n0123456789\r\n"[..]);
        parser.split(&mut buf, &mut out).unwrap();
        assert_eq!(out[0].args()[0].len(), 10);
        let mut buf = BytesMut::from(&b"*2\r\n$4\r\nECHO\r\n$11\r\n"[..]);
        assert_eq!(
            parser.split(&mut buf, &mut out),
            Err(ParseError("invalid bulk length"))
        );
    }

    #[test]
    fn length_errors_match_redis() {
        let (result, _, _) = split(b"*1\r\n$-1\r\n");
        assert_eq!(result, Err(ParseError("invalid bulk length")));
        let (result, _, _) = split(b"*2147483648\r\n");
        assert_eq!(result, Err(ParseError("invalid multibulk length")));
        let (result, _, _) = split(b"*2147483647\r\n");
        assert_eq!(result, Ok(0));
    }

    #[test]
    fn negative_counts_are_skipped_by_both_parsers() {
        let input = b"*-5\r\n*-9223372036854775808\r\n*1\r\n$4\r\nPING\r\n";
        for mut parser in [RequestParser::default(), RequestParser::new(usize::MAX)] {
            let mut buf = BytesMut::from(&input[..]);
            let mut out = Vec::new();
            assert_eq!(parser.split(&mut buf, &mut out), Ok(input.len()));
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].name(), b"PING");
            assert_eq!(out[0].offset(), input.len() - b"*1\r\n$4\r\nPING\r\n".len());
        }
        // A negative bulk length other than `-1` is still an error.
        let (result, _, _) = split(b"*1\r\n$-5\r\n");
        assert_eq!(result, Err(ParseError("invalid bulk length")));
    }

    #[test]
    fn a_header_for_the_lowest_count_waits_for_its_crlf() {
        let input = b"*-9223372036854775808\r\n";
        for end in 0..input.len() {
            let (result, _, rest) = split(&input[..end]);
            assert_eq!(result, Ok(0), "prefix {end}");
            assert_eq!(rest.as_ref(), &input[..end]);
        }
    }

    #[test]
    fn only_a_client_parser_rejects_leading_zeros() {
        let input = b"*01\r\n$04\r\nPING\r\n";
        // An AOF written by an earlier version may hold such frames.
        let (result, out, _) = split(input);
        assert_eq!(result, Ok(input.len()));
        assert_eq!(out[0].name(), b"PING");
        let mut buf = BytesMut::from(&input[..]);
        assert_eq!(
            RequestParser::new(usize::MAX).split(&mut buf, &mut Vec::new()),
            Err(ParseError("invalid multibulk length"))
        );
    }

    /// A parser for a client that has not authenticated.
    fn unauthenticated() -> RequestParser {
        let mut parser = RequestParser::new(usize::MAX);
        parser.set_authenticated(false);
        parser
    }

    #[test]
    fn unauthenticated_limits_match_redis() {
        for (input, result) in [
            (&b"*10\r\n"[..], Ok(0)),
            (
                b"*11\r\n",
                Err(ParseError("unauthenticated multibulk length")),
            ),
            // As in Redis, a negative count is skipped whatever its size.
            (b"*-11\r\n", Ok(6)),
            (b"*2\r\n$4\r\nECHO\r\n$16384\r\n", Ok(0)),
            (
                b"*2\r\n$4\r\nECHO\r\n$16385\r\n",
                Err(ParseError("unauthenticated bulk length")),
            ),
            // The general checks come first, as in Redis.
            (
                b"*2147483648\r\n",
                Err(ParseError("invalid multibulk length")),
            ),
            (b"*1\r\n$-5\r\n", Err(ParseError("invalid bulk length"))),
        ] {
            let mut buf = BytesMut::from(input);
            assert_eq!(
                unauthenticated().split(&mut buf, &mut Vec::new()),
                result,
                "{:?}",
                String::from_utf8_lossy(input)
            );
        }
        let mut buf = BytesMut::from(&b"*2\r\n$4\r\nECHO\r\n$16385\r\n"[..]);
        assert_eq!(
            RequestParser::new(usize::MAX).split(&mut buf, &mut Vec::new()),
            Ok(0)
        );
    }

    #[test]
    fn an_unauthenticated_client_gets_one_request_at_a_time() {
        let auth = b"*2\r\n$4\r\nAUTH\r\n$2\r\npw\r\n";
        let mut input = b"*0\r\n".to_vec();
        input.extend_from_slice(auth);
        input.extend_from_slice(b"*2\r\n$4\r\nECHO\r\n$16385\r\n");
        let mut parser = unauthenticated();
        let mut buf = BytesMut::from(&input[..]);
        let mut out = Vec::new();
        // The large argument after `AUTH` is not looked at yet.
        assert_eq!(parser.split(&mut buf, &mut out), Ok(4 + auth.len()));
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].name(), b"AUTH");
        // Once `AUTH` has run, it is parsed with the general limits.
        parser.set_authenticated(true);
        out.clear();
        assert_eq!(parser.split(&mut buf, &mut out), Ok(0));
        // Without it, it is an error.
        let mut buf = BytesMut::from(&input[4 + auth.len()..]);
        assert_eq!(
            unauthenticated().split(&mut buf, &mut out),
            Err(ParseError("unauthenticated bulk length"))
        );
    }

    /// Split `input` with a client's parser.
    fn split_client(input: &[u8]) -> (Result<usize, ParseError>, Vec<Request>, BytesMut) {
        let mut buf = BytesMut::from(input);
        let mut out = Vec::new();
        let result = RequestParser::new(usize::MAX).split(&mut buf, &mut out);
        (result, out, buf)
    }

    fn argv(request: &Request) -> Vec<&[u8]> {
        request.argv().iter().map(AsRef::as_ref).collect()
    }

    #[test]
    fn a_client_may_send_inline_commands() {
        let input = b"PING\r\nSET k  v\nGET k\r\n*1\r\n$4\r\nPING\r\n";
        let (result, out, rest) = split_client(input);
        assert_eq!(result, Ok(input.len()));
        assert!(rest.is_empty());
        assert_eq!(out.len(), 4);
        assert_eq!(argv(&out[0]), [&b"PING"[..]]);
        assert_eq!(argv(&out[1]), [&b"SET"[..], b"k", b"v"]);
        assert_eq!(argv(&out[2]), [&b"GET"[..], b"k"]);
        // Passed on as RESP, while offsets count the bytes received.
        assert_eq!(
            out[1].raw().as_ref(),
            b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"
        );
        assert_eq!(
            out.iter()
                .map(|r| (r.offset(), r.wire_len()))
                .collect::<Vec<_>>(),
            [(0, 6), (6, 9), (15, 7), (22, 14)]
        );
        assert_eq!(out[1].detach(), out[1]);
    }

    #[test]
    fn inline_lines_without_arguments_are_skipped() {
        let input = b"\n\r\n  \t\r\nPING\r\n";
        let (result, out, _) = split_client(input);
        assert_eq!(result, Ok(input.len()));
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].offset(), 8);
    }

    #[test]
    fn inline_arguments_split_as_sdssplitargs_does() {
        for (line, args) in [
            (&br#"a "b c" 'd e'"#[..], vec![&b"a"[..], b"b c", b"d e"]),
            (
                br#""\x41\x4a\x4" "\n\r\t\b\a\q\"""#,
                vec![b"AJx4", b"\n\r\t\x08\x07q\""],
            ),
            (br"'it\'s' '\n'", vec![b"it's", b"\\n"]),
            (br#"a"b c" d"#, vec![b"ab c", b"d"]),
            (b"\"\" ''", vec![b"", b""]),
            (b"a\x0bb\x0c c\xff", vec![b"a\x0bb\x0c", b"c\xff"]),
            (b"\x0b a\r b", vec![b"a", b"b"]),
        ] {
            assert_eq!(
                split_args(line).as_deref(),
                Some(&args.iter().map(|a| a.to_vec()).collect::<Vec<_>>()[..]),
                "{line:?}"
            );
        }
        for line in [&br#""abc"#[..], br"'abc", br#""a"b"#, br"'a'b", br#""a\"#] {
            assert_eq!(split_args(line), None, "{line:?}");
        }
    }

    #[test]
    fn inline_errors_match_redis() {
        let (result, out, _) = split_client(b"PING\r\nECHO \"a\r\n");
        assert_eq!(result, Ok(6));
        assert_eq!(out.len(), 1);
        let (result, _, _) = split_client(b"ECHO \"a\r\n");
        assert_eq!(result, Err(ParseError("unbalanced quotes in request")));
        // Without a newline, the line may grow to Redis' limit.
        let mut input = vec![b'a'; PROTO_INLINE_MAX_SIZE];
        assert_eq!(split_client(&input).0, Ok(0));
        input.push(b'a');
        assert_eq!(
            split_client(&input).0,
            Err(ParseError("too big inline request"))
        );
        // With its newline, it may be as long as Redis' reads before the
        // one past the limit hold.
        let mut input = vec![b'a'; INLINE_SEARCH_LEN - 1];
        input.push(b'\n');
        let (result, out, _) = split_client(&input);
        assert_eq!(result, Ok(INLINE_SEARCH_LEN));
        assert_eq!(out[0].name().len(), INLINE_SEARCH_LEN - 1);
        input.insert(0, b'a');
        assert_eq!(
            split_client(&input).0,
            Err(ParseError("too big inline request"))
        );
        // A NUL hides the newline after it, as from Redis' `strchr`.
        let (result, out, _) = split_client(b"PING\0\r\n");
        assert_eq!(result, Ok(0));
        assert_eq!(out, Vec::new());
    }

    #[test]
    fn resumes_an_inline_command_split_across_reads() {
        let input = b"SET k \"a b\"\r\nPING\n";
        let mut parser = RequestParser::new(usize::MAX);
        let mut buf = BytesMut::new();
        let mut out = Vec::new();
        for &byte in input {
            buf.extend_from_slice(&[byte]);
            parser.split(&mut buf, &mut out).unwrap();
        }
        assert_eq!(out.len(), 2);
        assert_eq!(argv(&out[0]), [&b"SET"[..], b"k", b"a b"]);
        assert_eq!(argv(&out[1]), [&b"PING"[..]]);
        assert!(buf.is_empty());
    }

    #[test]
    fn only_a_client_parser_accepts_inline_commands() {
        assert_eq!(split(b"PING\r\n").0, Err(ParseError("expected '*'")));
        // But empty lines, as a leader keeps the link alive with.
        assert_eq!(split(b"\n\r\n").0, Ok(3));
    }

    #[test]
    fn the_two_bytes_after_a_bulk_are_skipped_unread() {
        let input = b"*1\r\n$4\r\nPINGXXX\r\n";
        let (result, out, _) = split_client(input);
        assert_eq!(result, Ok(input.len()));
        assert_eq!(out.len(), 2);
        assert_eq!(argv(&out[0]), [&b"PING"[..]]);
        // A client's frame is passed on in canonical form.
        assert_eq!(out[0].raw().as_ref(), b"*1\r\n$4\r\nPING\r\n");
        assert_eq!(out[0].wire_len(), b"*1\r\n$4\r\nPINGXX".len());
        assert_eq!(argv(&out[1]), [&b"X"[..]]);
        // The leader's is kept as sent, so offsets count its bytes.
        let (result, out, _) = split(b"*1\r\n$4\r\nPINGXX");
        assert_eq!(result, Ok(14));
        assert_eq!(out[0].raw().as_ref(), b"*1\r\n$4\r\nPINGXX");
    }

    #[test]
    fn an_inline_config_set_may_change_the_limits() {
        let mut parser = RequestParser::new(usize::MAX);
        let mut buf = BytesMut::from(&b"config set proto-max-bulk-len 1mb\r\n"[..]);
        parser.split(&mut buf, &mut Vec::new()).unwrap();
        assert!(parser.limits_may_change());
    }

    #[test]
    fn oversized_header_without_crlf_is_rejected() {
        let mut input = b"*".to_vec();
        input.resize(MAX_HEADER_LEN, b'1');
        assert!(split(&input).0.is_err());
        // Only a negative length may be longer.
        let mut input = b"*-".to_vec();
        input.resize(MAX_HEADER_LEN, b'1');
        assert_eq!(split(&input).0, Ok(0));
        input.resize(MAX_NEGATIVE_HEADER_LEN, b'1');
        assert!(split(&input).0.is_err());
    }
}
