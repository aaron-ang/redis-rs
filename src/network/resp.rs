//! Parts are ported from Redis' `util.c`:
//! Copyright (c) 2009-current Redis Ltd., 2012 Twitter, Inc.
//! BSD licence: see `THIRD_PARTY_NOTICES.md`.

/// The protocol a client speaks, as `HELLO` sets it: RESP2, the default,
/// or RESP3. Each reply is encoded in it, as Redis' `addReply*` functions
/// read `c->resp`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Proto {
    #[default]
    Resp2,
    Resp3,
}

impl Proto {
    /// The version `HELLO` and `CLIENT LIST` show.
    #[must_use]
    pub fn version(self) -> i64 {
        match self {
            Proto::Resp2 => 2,
            Proto::Resp3 => 3,
        }
    }
}

/// A reply, as Redis builds one with its `addReply*` functions. The RESP3
/// types are sent as RESP2 ones to a client that speaks RESP2, as Redis
/// does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    /// `addReplyNull`: `$-1` in RESP2.
    Null,
    /// `addReplyNullArray`: `*-1` in RESP2.
    NullArray,
    /// A simple string.
    String(String),
    Error(String),
    Integer(i64),
    Bulk(String),
    BufBulk(Vec<u8>),
    Array(Vec<Value>),
    /// `addReplyMapLen`, its keys and values in turn: in RESP2, an array
    /// of both.
    Map(Vec<Value>),
    /// `addReplySetLen`: an array in RESP2.
    Set(Vec<Value>),
    /// `addReplyDouble` or `addReplyHumanLongDouble`, as formatted: a bulk
    /// string in RESP2.
    Double(String),
    /// `addReplyBool`: 1 or 0 in RESP2.
    Bool(bool),
    /// `addReplyBigNum`: a bulk string in RESP2.
    BigNumber(String),
    /// `addReplyVerbatim` with the `txt` format: a bulk string in RESP2.
    Verbatim(Vec<u8>),
    /// `addReplyPushLen`, as for a pub/sub message: an array in RESP2.
    Push(Vec<Value>),
}

impl Value {
    /// The value in RESP2, as a command sent to a replica or the AOF is.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(encoded_len(self, Proto::Resp2));
        encode_into(self, Proto::Resp2, &mut out);
        out
    }
}

/// Encode a `<prefix><len>\r\n` header, e.g. `$5\r\n` or `*2\r\n`.
pub fn encode_header(prefix: u8, len: usize, out: &mut Vec<u8>) {
    out.push(prefix);
    out.extend_from_slice(itoa::Buffer::new().format(len).as_bytes());
    out.extend_from_slice(b"\r\n");
}

pub fn encode_bulk_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    encode_header(b'$', bytes.len(), out);
    out.extend_from_slice(bytes);
    out.extend_from_slice(b"\r\n");
}

/// The length of a `*<len>\r\n` or `$<len>\r\n` line.
pub fn header_len(len: usize) -> usize {
    3 + len.checked_ilog10().map_or(1, |tens| tens as usize + 1)
}

/// The length of `value` encoded in `proto`, without encoding it.
pub fn encoded_len(value: &Value, proto: Proto) -> usize {
    let resp3 = proto == Proto::Resp3;
    let all = |items: &[Value]| items.iter().map(|v| encoded_len(v, proto)).sum::<usize>();
    match value {
        Value::Null | Value::NullArray if resp3 => 3,
        Value::Null | Value::NullArray => 5,
        Value::String(s) | Value::Error(s) => 3 + s.len(),
        Value::Integer(i) => 3 + itoa::Buffer::new().format(*i).len(),
        Value::Double(s) | Value::BigNumber(s) if resp3 => 3 + s.len(),
        Value::Bulk(s) | Value::Double(s) | Value::BigNumber(s) => {
            header_len(s.len()) + s.len() + 2
        }
        Value::BufBulk(v) => header_len(v.len()) + v.len() + 2,
        Value::Bool(_) => 4,
        Value::Verbatim(s) if resp3 => header_len(s.len() + 4) + s.len() + 6,
        Value::Verbatim(s) => header_len(s.len()) + s.len() + 2,
        Value::Map(a) if resp3 => header_len(a.len() / 2) + all(a),
        Value::Array(a) | Value::Map(a) | Value::Set(a) | Value::Push(a) => {
            header_len(a.len()) + all(a)
        }
    }
}

/// Encode `value` in `proto`.
pub fn encode_into(value: &Value, proto: Proto, out: &mut Vec<u8>) {
    let resp3 = proto == Proto::Resp3;
    let line = |prefix: u8, text: &[u8], out: &mut Vec<u8>| {
        out.push(prefix);
        out.extend_from_slice(text);
        out.extend_from_slice(b"\r\n");
    };
    let all = |prefix: u8, len: usize, items: &[Value], out: &mut Vec<u8>| {
        encode_header(prefix, len, out);
        for item in items {
            encode_into(item, proto, out);
        }
    };
    match value {
        Value::Null | Value::NullArray if resp3 => out.extend_from_slice(b"_\r\n"),
        Value::Null => out.extend_from_slice(b"$-1\r\n"),
        Value::NullArray => out.extend_from_slice(b"*-1\r\n"),
        Value::String(s) => line(b'+', s.as_bytes(), out),
        Value::Error(s) => line(b'-', s.as_bytes(), out),
        Value::Integer(i) => line(b':', itoa::Buffer::new().format(*i).as_bytes(), out),
        Value::Double(s) if resp3 => line(b',', s.as_bytes(), out),
        Value::BigNumber(s) if resp3 => line(b'(', s.as_bytes(), out),
        Value::Bulk(s) | Value::Double(s) | Value::BigNumber(s) => {
            encode_bulk_bytes(s.as_bytes(), out);
        }
        Value::BufBulk(v) => encode_bulk_bytes(v, out),
        Value::Bool(b) if resp3 => out.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" }),
        Value::Bool(b) => out.extend_from_slice(if *b { b":1\r\n" } else { b":0\r\n" }),
        Value::Verbatim(s) if resp3 => {
            encode_header(b'=', s.len() + 4, out);
            out.extend_from_slice(b"txt:");
            out.extend_from_slice(s);
            out.extend_from_slice(b"\r\n");
        }
        Value::Verbatim(s) => encode_bulk_bytes(s, out),
        Value::Map(a) if resp3 => all(b'%', a.len() / 2, a, out),
        Value::Set(a) if resp3 => all(b'~', a.len(), a, out),
        Value::Push(a) if resp3 => all(b'>', a.len(), a, out),
        Value::Array(a) | Value::Map(a) | Value::Set(a) | Value::Push(a) => {
            all(b'*', a.len(), a, out);
        }
    }
}

/// Most digits a length may have: enough for any limit a server could set.
const MAX_LEN_DIGITS: usize = 18;
/// Lowest length Redis' `string2ll` accepts: a `long long`'s minimum.
const MIN_LEN: &[u8] = b"-9223372036854775808";
/// Longest valid `*<len>\r\n` / `$<len>\r\n` line with a length of zero
/// or more. Longer input without a CRLF can never parse.
pub(super) const MAX_HEADER_LEN: usize = 1 + MAX_LEN_DIGITS + 2;
/// Longest valid header line with a negative length, set by the lowest.
pub(super) const MAX_NEGATIVE_HEADER_LEN: usize = 1 + MIN_LEN.len() + 2;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("Protocol error: {0}")]
pub struct ParseError(pub &'static str);

/// Index of the `\r` in the first `\r\n` of `buf`.
pub(super) fn find_crlf(buf: &[u8]) -> Option<usize> {
    let mut from = 0;
    while let Some(i) = buf[from..].iter().position(|&b| b == b'\r') {
        let at = from + i;
        match buf.get(at + 1) {
            Some(b'\n') => return Some(at),
            Some(_) => from = at + 1,
            None => return None,
        }
    }
    None
}

/// Parse a bulk/array length. A negative length returns `Ok(None)`: Redis
/// reads `-1` as null and, for an array, any count below one as empty.
/// Fails for anything else that is not a decimal number up to `max`, or,
/// if negative, down to a `long long`'s minimum, and, if `canonical`, for
/// leading zeros and `-0`, as Redis' `string2ll` does. A bulk caller must
/// reject `None` itself, since Redis takes no negative bulk length but `-1`.
pub(super) fn parse_len(bytes: &[u8], max: usize, canonical: bool) -> Result<Option<usize>, ()> {
    if let Some(digits) = bytes.strip_prefix(b"-") {
        let magnitude = parse_digits(digits, MIN_LEN.len() - 1, canonical)?;
        if (canonical && magnitude == 0) || magnitude > 1 << 63 {
            return Err(());
        }
        return Ok(None);
    }
    let n = parse_digits(bytes, MAX_LEN_DIGITS, canonical)?;
    match usize::try_from(n) {
        Ok(n) if n <= max => Ok(Some(n)),
        _ => Err(()),
    }
}

/// Parse up to `max_digits` decimal digits, which may not have a leading
/// zero if `canonical`.
fn parse_digits(digits: &[u8], max_digits: usize, canonical: bool) -> Result<u64, ()> {
    if digits.is_empty()
        || digits.len() > max_digits
        || (canonical && digits[0] == b'0' && digits.len() > 1)
    {
        return Err(());
    }
    let mut n = 0u64;
    for &b in digits {
        if !b.is_ascii_digit() {
            return Err(());
        }
        n = n
            .checked_mul(10)
            .and_then(|n| n.checked_add(u64::from(b - b'0')))
            .ok_or(())?;
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Vec<Value> {
        vec![
            Value::Null,
            Value::NullArray,
            Value::String("OK".into()),
            Value::Error("ERR x".into()),
            Value::Integer(-1234),
            Value::Bulk("x".repeat(10)),
            Value::BufBulk(vec![b'y'; 100]),
            Value::Array(vec![
                Value::Integer(7),
                Value::Array(vec![Value::Null]),
                Value::Bulk(String::new()),
            ]),
            Value::Map(vec![Value::Bulk("k".into()), Value::Double("1.5".into())]),
            Value::Set(vec![Value::String("a".into())]),
            Value::Double("inf".into()),
            Value::BigNumber("1234".into()),
            Value::Bool(true),
            Value::Bool(false),
            Value::Verbatim(b"hello".to_vec()),
            Value::Push(vec![Value::Bulk("message".into())]),
        ]
    }

    #[test]
    fn encoded_len_is_the_length_encode_into_writes() {
        for proto in [Proto::Resp2, Proto::Resp3] {
            for value in sample() {
                let mut out = Vec::new();
                encode_into(&value, proto, &mut out);
                assert_eq!(encoded_len(&value, proto), out.len(), "{value:?}");
            }
        }
    }

    /// As Redis' `addReply*` functions encode each type in each protocol.
    #[test]
    fn each_type_encodes_as_redis_does_in_each_protocol() {
        let encode = |proto| {
            let mut out = Vec::new();
            for value in sample() {
                encode_into(&value, proto, &mut out);
            }
            String::from_utf8(out).unwrap()
        };
        let common = format!(
            "+OK\r\n-ERR x\r\n:-1234\r\n$10\r\n{}\r\n$100\r\n{}\r\n",
            "x".repeat(10),
            "y".repeat(100)
        );
        assert_eq!(
            encode(Proto::Resp2),
            format!(
                "$-1\r\n*-1\r\n{common}*3\r\n:7\r\n*1\r\n$-1\r\n$0\r\n\r\n\
                 *2\r\n$1\r\nk\r\n$3\r\n1.5\r\n*1\r\n+a\r\n$3\r\ninf\r\n$4\r\n1234\r\n:1\r\n:0\r\n\
                 $5\r\nhello\r\n*1\r\n$7\r\nmessage\r\n"
            )
        );
        assert_eq!(
            encode(Proto::Resp3),
            format!(
                "_\r\n_\r\n{common}*3\r\n:7\r\n*1\r\n_\r\n$0\r\n\r\n\
                 %1\r\n$1\r\nk\r\n,1.5\r\n~1\r\n+a\r\n,inf\r\n(1234\r\n#t\r\n#f\r\n\
                 =9\r\ntxt:hello\r\n>1\r\n$7\r\nmessage\r\n"
            )
        );
    }

    #[test]
    fn find_crlf_skips_lone_cr() {
        assert_eq!(find_crlf(b"ab\rc\r\n"), Some(4));
        assert_eq!(find_crlf(b"abc\r"), None);
        assert_eq!(find_crlf(b"abc"), None);
    }

    #[test]
    fn parse_len_accepts_null_and_rejects_bad_lengths() {
        assert_eq!(parse_len(b"5", 10, true), Ok(Some(5)));
        assert_eq!(parse_len(b"10", 10, true), Ok(Some(10)));
        assert_eq!(parse_len(b"-1", 10, true), Ok(None));
        assert!(parse_len(b"11", 10, true).is_err());
        // Redis skips an array with any negative count that fits a `long long`.
        assert_eq!(parse_len(b"-2", 10, true), Ok(None));
        assert_eq!(parse_len(MIN_LEN, 10, true), Ok(None));
        assert!(parse_len(b"-9223372036854775809", 10, true).is_err());
        assert!(parse_len(b"-99999999999999999999", 10, true).is_err());
        assert!(parse_len(b"-", 10, true).is_err());
        assert!(parse_len(b"--1", 10, true).is_err());
        assert!(parse_len(b"-0", 10, true).is_err());
        assert!(parse_len(b"-05", 10, true).is_err());
        assert_eq!(parse_len(b"-0", 10, false), Ok(None));
        assert_eq!(parse_len(b"-05", 10, false), Ok(None));
        assert!(parse_len(b"", 10, true).is_err());
        assert!(parse_len(b"1x", 10, true).is_err());
        assert!(parse_len(b"+5", 10, true).is_err());
        assert_eq!(parse_len(b"0", 10, true), Ok(Some(0)));
        assert!(parse_len(b"05", 10, true).is_err());
        assert!(parse_len(b"0000000000005", usize::MAX, true).is_err());
        // Input the server wrote itself, such as an older AOF, may have them.
        assert_eq!(parse_len(b"05", 10, false), Ok(Some(5)));
        assert!(parse_len(b"9999999999999999999", usize::MAX, true).is_err());
        assert_eq!(
            parse_len(b"999999999999999999", usize::MAX, true),
            Ok(Some(999_999_999_999_999_999))
        );
    }
}
