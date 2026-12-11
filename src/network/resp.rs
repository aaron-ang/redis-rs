use resp::Value;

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
    3 + itoa::Buffer::new().format(len).len()
}

/// The length of `value` encoded, without encoding it.
pub fn encoded_len(value: &Value) -> usize {
    match value {
        Value::Null | Value::NullArray => 5,
        Value::String(s) | Value::Error(s) => 3 + s.len(),
        Value::Integer(i) => 3 + itoa::Buffer::new().format(*i).len(),
        Value::Bulk(s) => header_len(s.len()) + s.len() + 2,
        Value::BufBulk(v) => header_len(v.len()) + v.len() + 2,
        Value::Array(a) => header_len(a.len()) + a.iter().map(encoded_len).sum::<usize>(),
    }
}

pub fn encode_into(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.extend_from_slice(b"$-1\r\n"),
        Value::NullArray => out.extend_from_slice(b"*-1\r\n"),
        Value::String(s) => {
            out.push(b'+');
            out.extend_from_slice(s.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        Value::Error(s) => {
            out.push(b'-');
            out.extend_from_slice(s.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        Value::Integer(i) => {
            out.push(b':');
            out.extend_from_slice(itoa::Buffer::new().format(*i).as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        Value::Bulk(s) => encode_bulk_bytes(s.as_bytes(), out),
        Value::BufBulk(v) => encode_bulk_bytes(v, out),
        Value::Array(a) => {
            encode_header(b'*', a.len(), out);
            for item in a {
                encode_into(item, out);
            }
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

    #[test]
    fn encoded_len_is_the_length_encode_into_writes() {
        let values = [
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
        ];
        for value in values {
            let mut out = Vec::new();
            encode_into(&value, &mut out);
            assert_eq!(encoded_len(&value), out.len(), "{value:?}");
        }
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
