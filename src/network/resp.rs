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
/// Longest valid `*<len>\r\n` / `$<len>\r\n` line. Longer input without a
/// CRLF can never parse.
pub(super) const MAX_HEADER_LEN: usize = 1 + MAX_LEN_DIGITS + 2;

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

/// Parse a bulk/array length. `-1` means null and returns `Ok(None)`.
/// Fails for anything else that is not a decimal number up to `max`, and,
/// if `canonical`, for leading zeros, as Redis' `string2ll` does.
pub(super) fn parse_len(bytes: &[u8], max: usize, canonical: bool) -> Result<Option<usize>, ()> {
    if bytes == b"-1" {
        return Ok(None);
    }
    if bytes.is_empty()
        || bytes.len() > MAX_LEN_DIGITS
        || (canonical && bytes[0] == b'0' && bytes.len() > 1)
    {
        return Err(());
    }
    let mut n = 0usize;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return Err(());
        }
        n = n
            .checked_mul(10)
            .and_then(|n| n.checked_add(usize::from(b - b'0')))
            .ok_or(())?;
    }
    if n <= max {
        Ok(Some(n))
    } else {
        Err(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(parse_len(b"-2", 10, true).is_err());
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
