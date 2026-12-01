use resp::Value;

/// Encode a `<prefix><len>\r\n` header, e.g. `$5\r\n` or `*2\r\n`.
pub fn encode_header(prefix: u8, len: usize, out: &mut Vec<u8>) {
    out.push(prefix);
    out.extend_from_slice(itoa::Buffer::new().format(len).as_bytes());
    out.extend_from_slice(b"\r\n");
}

/// Encode `bytes` as a RESP bulk string into `out`.
pub fn encode_bulk_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    encode_header(b'$', bytes.len(), out);
    out.extend_from_slice(bytes);
    out.extend_from_slice(b"\r\n");
}

/// Encode a RESP Value directly into an existing buffer, avoiding intermediate allocation.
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

/// Largest bulk string or array length accepted: Redis' default `proto-max-bulk-len`.
const MAX_LEN: usize = 512 * 1024 * 1024;
/// Digits in the largest accepted length.
const MAX_LEN_DIGITS: usize = MAX_LEN.ilog10() as usize + 1;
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

/// Parse a bulk/array length. `-1` means null and returns `None`.
pub(super) fn parse_len(bytes: &[u8]) -> Result<Option<usize>, ParseError> {
    const ERR: ParseError = ParseError("invalid length");
    if bytes == b"-1" {
        return Ok(None);
    }
    // Bounding the digit count first means the sum below cannot overflow.
    if bytes.is_empty() || bytes.len() > MAX_LEN_DIGITS {
        return Err(ERR);
    }
    let mut n = 0usize;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return Err(ERR);
        }
        n = n * 10 + usize::from(b - b'0');
    }
    if n <= MAX_LEN {
        Ok(Some(n))
    } else {
        Err(ERR)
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
        assert_eq!(parse_len(b"5"), Ok(Some(5)));
        assert_eq!(parse_len(b"-1"), Ok(None));
        assert!(parse_len(b"-2").is_err());
        assert!(parse_len(b"").is_err());
        assert!(parse_len(b"1x").is_err());
        assert!(parse_len(b"99999999999999999999").is_err());
        assert!(parse_len(b"536870913").is_err());
        assert!(parse_len(b"+5").is_err());
        assert_eq!(parse_len(b"536870912"), Ok(Some(MAX_LEN)));
    }
}
