//! Zero-copy client requests.
//!
//! A request is a RESP array of bulk strings. Its arguments are `Bytes`
//! slices of the connection's read buffer: parsing allocates nothing per
//! argument and copies no argument data. Handlers copy only what they store.

use bytes::{Bytes, BytesMut};
use smallvec::SmallVec;

use super::resp::{find_crlf, parse_len, ParseError, MAX_HEADER_LEN, MAX_NEGATIVE_HEADER_LEN};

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
/// Requests Redis parses in one go before it runs them, as its
/// `lookahead` default. It checks each bulk length against the limit in
/// force as it parses, so the requests parsed with a `CONFIG SET` keep the
/// limit from before it. Each call to [`RequestParser::split`] starts such
/// a window, where Redis starts one once it has run all it parsed, so the
/// windows can differ where Redis' reads of 16 KiB would have ended
/// within a frame that is buffered here in full.
const LOOKAHEAD: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    /// The complete RESP frame, as received. Forwarded as-is to the AOF and replicas.
    raw: Bytes,
    /// Command name followed by its arguments.
    parts: SmallVec<[Bytes; INLINE_ARGS]>,
    /// Where the frame starts among the bytes consumed by its batch,
    /// counting skipped empty arrays. A replica uses it for its offset.
    offset: usize,
}

impl Request {
    #[must_use]
    pub fn name(&self) -> &[u8] {
        &self.parts[0]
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

    /// Where the frame starts among the bytes its batch consumed.
    #[must_use]
    pub fn offset(&self) -> usize {
        self.offset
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
        split_requests(&mut BytesMut::from(&self.raw[..]), &mut requests)
            .ok()
            .and_then(|_| requests.pop())
            .expect("a parsed frame parses again")
    }
}

/// Byte layout of one frame, relative to its start.
struct Frame {
    len: usize,
    /// `(start, end)` of each bulk string's data. Empty for `*0` and negative counts.
    parts: SmallVec<[(usize, usize); INLINE_ARGS]>,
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
    /// Reject lengths with leading zeros, as Redis does for clients, so
    /// every frame forwarded as received is in canonical form.
    canonical: bool,
    /// The client has authenticated, or need not. Otherwise, as in Redis,
    /// a request may declare at most `UNAUTHENTICATED_MAX_ARGS` arguments
    /// of at most `UNAUTHENTICATED_MAX_BULK_LEN` bytes, and only one
    /// request is split off at a time, so a pipelined `AUTH` takes effect
    /// before the requests after it are parsed.
    authenticated: bool,
    /// A client's: once a request that may change the limits is split
    /// off, stop at the end of Redis' [`LOOKAHEAD`], so those after it are
    /// parsed with the limits it leaves.
    lookahead: bool,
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
                canonical: false,
                authenticated: true,
                lookahead: false,
            },
            error: None,
            config_set_queued: false,
            limits_may_change: false,
        }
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
                canonical: true,
                authenticated: true,
                lookahead: true,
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
                    if self.rules.lookahead {
                        self.note_limit_changes(&buf[consumed..consumed + frame.len], &frame);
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

        let chunk = buf.split_to(consumed).freeze();
        let mut start = 0;
        for frame in frames {
            let end = start + frame.len;
            if !frame.parts.is_empty() {
                out.push(Request {
                    raw: chunk.slice(start..end),
                    parts: frame
                        .parts
                        .iter()
                        .map(|&(from, to)| chunk.slice(start + from..start + to))
                        .collect(),
                    offset: start,
                });
            }
            start = end;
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
        let Some(name) = part(0) else {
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
        // An empty line, as Redis skips for any client. A replica sends a
        // bare `\n` to keep its link alive while it loads a snapshot.
        let blank = match buf {
            [b'\n', ..] => Some(1),
            [b'\r', b'\n', ..] => Some(2),
            [b'\r'] => return Ok(None),
            _ => None,
        };
        if let Some(len) = blank {
            return Ok(Some(Frame {
                len,
                parts: SmallVec::new(),
            }));
        }
        let Some((count, pos)) = parse_header(buf, 0, b'*', MAX_ARGS, rules.canonical)? else {
            return Ok(None);
        };
        let Some(count) = count else {
            // A null array, or any negative count: nothing to run, as
            // Redis skips it.
            return Ok(Some(Frame {
                len: pos,
                parts: SmallVec::new(),
            }));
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
                parse_header(buf, p.pos, b'$', rules.max_bulk_len, rules.canonical)?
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
        if &buf[end..end + 2] != b"\r\n" {
            return Err(ParseError("invalid bulk string terminator"));
        }
        p.parts.push((data, end));
        p.pos = end + 2;
        p.bulk = None;
    }
    let frame = Frame {
        len: p.pos,
        parts: std::mem::take(&mut p.parts),
    };
    *p = Partial::default();
    Ok(Some(frame))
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
        Some(_) => {
            return Err(ParseError(if prefix == b'*' {
                "expected '*'"
            } else {
                "expected '$'"
            }))
        }
    }
    let Some(line_end) = find_crlf(&rest[1..]) else {
        let max_len = if rest.get(1) == Some(&b'-') {
            MAX_NEGATIVE_HEADER_LEN
        } else {
            MAX_HEADER_LEN
        };
        if rest.len() >= max_len {
            return Err(ParseError("too big header"));
        }
        return Ok(None);
    };
    let len = parse_len(&rest[1..=line_end], max, canonical).map_err(|()| {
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
            b"*1\r\n$4\r\nPINGxx",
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
