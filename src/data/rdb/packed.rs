//! Decoders for the packed blobs Redis embeds in RDB values: listpacks
//! (Redis 7+) and ziplists (older files).
//!
//! ```text
//! listpack   | bytes u32 | count u16 | entry ... | ff |
//!            entry: | encoding and data | backlen |
//!
//! ziplist    | bytes u32 | tail u32 | count u16 | entry ... | ff |
//!            entry: | prevlen | encoding | data |
//! ```
//!
//! Both can be walked backwards: a listpack entry ends with its own length, and a
//! ziplist entry starts with the length of the one before. The first byte of a
//! listpack entry gives its encoding:
//!
//! ```text
//! 0xxxxxxx                  integer of 7 bits, unsigned
//! 10LLLLLL                  string of L bytes
//! 110xxxxx xxxxxxxx         integer of 13 bits
//! 1110LLLL LLLLLLLL         string of L bytes
//! f0  length u32            longer string
//! f1, f2, f3, f4            integer of 2, 3, 4 or 8 bytes
//! ff                        end of the listpack
//! ```

use anyhow::{bail, ensure, Result};

/// One element of a packed blob. Redis stores integer-looking strings as
/// integers, so callers must accept either form.
#[derive(Debug, PartialEq)]
pub(super) enum Element {
    Bytes(Vec<u8>),
    Int(i64),
}

impl Element {
    pub(super) fn into_bytes(self) -> Vec<u8> {
        match self {
            Element::Bytes(bytes) => bytes,
            Element::Int(i) => i.to_string().into_bytes(),
        }
    }

    pub(super) fn to_int(&self) -> Result<i64> {
        match self {
            Element::Int(i) => Ok(*i),
            Element::Bytes(bytes) => Ok(std::str::from_utf8(bytes)?.parse()?),
        }
    }

    pub(super) fn to_f64(&self) -> Result<f64> {
        match self {
            #[allow(clippy::cast_precision_loss)] // Redis converts the same way.
            Element::Int(i) => Ok(*i as f64),
            Element::Bytes(bytes) => Ok(std::str::from_utf8(bytes)?.parse()?),
        }
    }
}

const END: u8 = 0xff;

/// A cursor over a packed blob that fails, rather than panics, on
/// truncated input.
struct Cursor<'a> {
    buf: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure!(n <= self.buf.len(), "Truncated packed RDB value");
        let (head, tail) = self.buf.split_at(n);
        self.buf = tail;
        Ok(head)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn peek(&self) -> Option<u8> {
        self.buf.first().copied()
    }

    /// A little-endian signed integer of `n` bytes.
    fn int_le(&mut self, n: usize) -> Result<i64> {
        let bytes = self.take(n)?;
        let mut buf = [0; 8];
        buf[..n].copy_from_slice(bytes);
        // Shift up then down to sign-extend from n bytes.
        let shift = 64 - 8 * u32::try_from(n)?;
        Ok(i64::from_le_bytes(buf) << shift >> shift)
    }

    fn u32_le(&mut self) -> Result<usize> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes(bytes.try_into()?) as usize)
    }

    fn finish(&self) -> Result<()> {
        ensure!(self.buf.is_empty(), "Trailing bytes after packed RDB value");
        Ok(())
    }
}

pub(super) fn listpack(blob: &[u8]) -> Result<Vec<Element>> {
    let mut c = Cursor { buf: blob };
    ensure!(c.u32_le()? == blob.len(), "Listpack size mismatch");
    c.take(2)?; // Element count; may be 65535 for "unknown", so walk instead.

    let mut out = Vec::new();
    loop {
        let before = c.buf.len();
        let first = c.byte()?;
        let element = match first {
            END => break,
            b if b & 0x80 == 0 => Element::Int(i64::from(b)),
            b if b & 0xc0 == 0x80 => Element::Bytes(c.take(usize::from(b & 0x3f))?.to_vec()),
            b if b & 0xe0 == 0xc0 => {
                // 13-bit two's complement.
                let raw = i64::from(b & 0x1f) << 8 | i64::from(c.byte()?);
                Element::Int(if raw >= 1 << 12 { raw - (1 << 13) } else { raw })
            }
            b if b & 0xf0 == 0xe0 => {
                let len = usize::from(b & 0x0f) << 8 | usize::from(c.byte()?);
                Element::Bytes(c.take(len)?.to_vec())
            }
            0xf0 => {
                let len = c.u32_le()?;
                Element::Bytes(c.take(len)?.to_vec())
            }
            0xf1 => Element::Int(c.int_le(2)?),
            0xf2 => Element::Int(c.int_le(3)?),
            0xf3 => Element::Int(c.int_le(4)?),
            0xf4 => Element::Int(c.int_le(8)?),
            b => bail!("Invalid listpack encoding: {b:#04x}"),
        };
        c.take(backlen_width(before - c.buf.len(), c.peek()))?;
        out.push(element);
    }
    c.finish()?;
    Ok(out)
}

/// Bytes used by the backlen of an entry whose encoding and data take
/// `len` bytes: 7 bits per byte.
fn backlen_width(len: usize, next: Option<u8>) -> usize {
    let width = match len {
        0..=127 => 1,
        128..16_383 => 2,
        16_383..2_097_151 => 3,
        2_097_151..268_435_455 => 4,
        _ => 5,
    };
    // Redis 8.8 to 8.10 wrote boundary lengths one byte shorter, starting
    // with 0x7f where the usual form starts with 0x00.
    let boundary = matches!(len, 16_383 | 2_097_151 | 268_435_455);
    if boundary && next == Some(0x7f) {
        width - 1
    } else {
        width
    }
}

/// Decode a ziplist, the listpack's predecessor.
pub(super) fn ziplist(blob: &[u8]) -> Result<Vec<Element>> {
    let mut c = Cursor { buf: blob };
    ensure!(c.u32_le()? == blob.len(), "Ziplist size mismatch");
    c.take(4 + 2)?; // Tail offset and element count.

    let mut out = Vec::new();
    loop {
        match c.byte()? {
            END => break,
            254 => drop(c.take(4)?), // Long previous-entry length.
            _ => {}
        }
        let element = match c.byte()? {
            b if b >> 6 == 0 => Element::Bytes(c.take(usize::from(b & 0x3f))?.to_vec()),
            b if b >> 6 == 1 => {
                let len = usize::from(b & 0x3f) << 8 | usize::from(c.byte()?);
                Element::Bytes(c.take(len)?.to_vec())
            }
            0x80 => {
                let bytes = c.take(4)?;
                let len = u32::from_be_bytes(bytes.try_into()?) as usize;
                Element::Bytes(c.take(len)?.to_vec())
            }
            0xc0 => Element::Int(c.int_le(2)?),
            0xd0 => Element::Int(c.int_le(4)?),
            0xe0 => Element::Int(c.int_le(8)?),
            0xf0 => Element::Int(c.int_le(3)?),
            0xfe => Element::Int(c.int_le(1)?),
            b @ 0xf1..=0xfd => Element::Int(i64::from(b & 0x0f) - 1),
            b => bail!("Invalid ziplist encoding: {b:#04x}"),
        };
        out.push(element);
    }
    c.finish()?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_header(total_extra: usize, body: &[u8]) -> Vec<u8> {
        let len = u32::try_from(4 + total_extra + body.len()).unwrap();
        [&len.to_le_bytes()[..], &vec![0; total_extra], body].concat()
    }

    #[test]
    fn listpack_decodes_each_encoding() {
        let body = [
            &[0x05, 1][..],                        // 7-bit uint 5
            &[0x82, b'h', b'i', 3],                // 6-bit string "hi"
            &[0xdf, 0xd6, 2],                      // 13-bit int -42
            &[0xf1, 0x18, 0xfc, 3],                // int16 -1000
            &[0xf2, 0x60, 0x79, 0xfe, 4],          // int24 -100000
            &[0xf4, 1, 0, 0, 0, 0, 0, 0, 0x80, 9], // int64 min + 1
            &[END],
        ]
        .concat();
        let lp = with_header(2, &body);
        assert_eq!(
            listpack(&lp).unwrap(),
            [
                Element::Int(5),
                Element::Bytes(b"hi".to_vec()),
                Element::Int(-42),
                Element::Int(-1000),
                Element::Int(-100_000),
                Element::Int(i64::MIN + 1),
            ]
        );
    }

    #[test]
    fn listpack_reads_both_boundary_backlen_widths() {
        // A 32-bit string entry of 16383 bytes total: 5 header + 16378 data.
        let data = vec![b'x'; 16_378];
        let len = u32::try_from(data.len()).unwrap().to_le_bytes();
        let entry = [&[0xf0][..], &len, &data].concat();
        for backlen in [&[0x00, 0xff, 0xff][..], &[0x7f, 0xff]] {
            let lp = with_header(2, &[&entry[..], backlen, &[END]].concat());
            assert_eq!(listpack(&lp).unwrap(), [Element::Bytes(data.clone())]);
        }
    }

    #[test]
    fn ziplist_decodes_each_encoding() {
        let body = [
            &[0x00, 0x02, b'h', b'i'][..],   // prevlen 0, 6-bit string "hi"
            &[0x04, 0xfe, 0xd6],             // int8 -42
            &[0x03, 0xc0, 0x18, 0xfc],       // int16 -1000
            &[0x04, 0xf4],                   // immediate 3
            &[0x02, 0xf0, 0x60, 0x79, 0xfe], // int24 -100000
            &[END],
        ]
        .concat();
        let zl = with_header(6, &body);
        assert_eq!(
            ziplist(&zl).unwrap(),
            [
                Element::Bytes(b"hi".to_vec()),
                Element::Int(-42),
                Element::Int(-1000),
                Element::Int(3),
                Element::Int(-100_000),
            ]
        );
    }

    #[test]
    fn packed_rejects_truncated_input() {
        assert!(listpack(&with_header(2, &[0x82, b'h'])).is_err());
        assert!(ziplist(&with_header(6, &[0x00, 0x05, b'h'])).is_err());
    }
}
