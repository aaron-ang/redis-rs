//! Primitive RDB encodings: lengths, strings and doubles.

use std::io::Read;
use std::sync::Arc;

use anyhow::{bail, ensure, Result};
use byteorder::{BigEndian, LittleEndian, ReadBytesExt};

use crate::types::StringRecord;

/// A length prefix: either a plain length or one of the special string
/// encodings that share its first byte.
enum Length {
    Plain(u64),
    Int8,
    Int16,
    Int32,
    Lzf,
}

fn read_length_prefix<R: Read>(r: &mut R) -> Result<Length> {
    let first = r.read_u8()?;
    let low = first & 0x3f;
    Ok(match first >> 6 {
        0b00 => Length::Plain(low.into()),
        0b01 => Length::Plain(u64::from(low) << 8 | u64::from(r.read_u8()?)),
        0b10 => match first {
            0x80 => Length::Plain(r.read_u32::<BigEndian>()?.into()),
            0x81 => Length::Plain(r.read_u64::<BigEndian>()?),
            _ => bail!("Invalid RDB length prefix: {first:#04x}"),
        },
        _ => match low {
            0 => Length::Int8,
            1 => Length::Int16,
            2 => Length::Int32,
            3 => Length::Lzf,
            _ => bail!("Invalid RDB string encoding: {low}"),
        },
    })
}

/// A 64-bit value, such as a stream ID part or a counter.
pub(super) fn read_u64<R: Read>(r: &mut R) -> Result<u64> {
    match read_length_prefix(r)? {
        Length::Plain(n) => Ok(n),
        _ => bail!("Expected an RDB length, found a string encoding"),
    }
}

/// A length or count.
pub(super) fn read_len<R: Read>(r: &mut R) -> Result<usize> {
    Ok(usize::try_from(read_u64(r)?)?)
}

/// A string in either of its stored forms.
enum Raw {
    Bytes(Vec<u8>),
    Int(i64),
}

fn read_raw<R: Read>(r: &mut R) -> Result<Raw> {
    Ok(match read_length_prefix(r)? {
        Length::Plain(len) => Raw::Bytes(read_exact(r, usize::try_from(len)?)?),
        Length::Int8 => Raw::Int(r.read_i8()?.into()),
        Length::Int16 => Raw::Int(r.read_i16::<LittleEndian>()?.into()),
        Length::Int32 => Raw::Int(r.read_i32::<LittleEndian>()?.into()),
        Length::Lzf => {
            let compressed_len = read_len(r)?;
            let len = read_len(r)?;
            let compressed = read_exact(r, compressed_len)?;
            Raw::Bytes(lzf_decompress(&compressed, len)?)
        }
    })
}

/// A string value, keeping Redis' integer encodings as integers.
pub(super) fn read_string<R: Read>(r: &mut R) -> Result<StringRecord> {
    Ok(match read_raw(r)? {
        Raw::Bytes(bytes) => StringRecord::String(Arc::from(bytes)),
        Raw::Int(i) => StringRecord::Integer(i),
    })
}

/// A string as raw bytes, with integer encodings written out in decimal.
pub(super) fn read_bytes<R: Read>(r: &mut R) -> Result<Vec<u8>> {
    Ok(match read_raw(r)? {
        Raw::Bytes(bytes) => bytes,
        Raw::Int(i) => i.to_string().into_bytes(),
    })
}

/// A string that the store keeps as UTF-8, such as a key or a list element.
pub(super) fn read_utf8<R: Read>(r: &mut R) -> Result<String> {
    Ok(String::from_utf8(read_bytes(r)?)?)
}

/// A sorted set score in the old text format: a length byte, with three
/// values reserved for NaN and the infinities.
pub(super) fn read_text_double<R: Read>(r: &mut R) -> Result<f64> {
    Ok(match r.read_u8()? {
        253 => f64::NAN,
        254 => f64::INFINITY,
        255 => f64::NEG_INFINITY,
        len => std::str::from_utf8(&read_exact(r, usize::from(len))?)?.parse()?,
    })
}

pub(super) fn read_exact<R: Read>(r: &mut R, len: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    r.take(len as u64).read_to_end(&mut bytes)?;
    ensure!(bytes.len() == len, "Unexpected end of RDB file");
    Ok(bytes)
}

/// Decompress an LZF block, as written by Redis' `rdbcompression`, into
/// exactly `len` bytes.
///
/// Each control byte starts either a literal run (`000LLLLL`: copy `L + 1`
/// bytes) or a back-reference (`LLLOOOOO`, plus one length byte when
/// `LLL == 7` and one offset byte: copy `L + 2` bytes from `O + 1` back).
fn lzf_decompress(input: &[u8], len: usize) -> Result<Vec<u8>> {
    const CORRUPT: &str = "Corrupt LZF-compressed RDB string";
    // `len` comes from the file, so let the buffer grow rather than trust it.
    let mut out = Vec::new();
    let mut input = input.iter().copied();
    let mut next = || input.next().ok_or_else(|| anyhow::anyhow!(CORRUPT));
    while out.len() < len {
        let ctrl = usize::from(next()?);
        if ctrl < 1 << 5 {
            for _ in 0..=ctrl {
                out.push(next()?);
            }
            continue;
        }
        let mut run = ctrl >> 5;
        if run == 7 {
            run += usize::from(next()?);
        }
        let back = ((ctrl & 0x1f) << 8) + usize::from(next()?) + 1;
        let start = out
            .len()
            .checked_sub(back)
            .ok_or_else(|| anyhow::anyhow!(CORRUPT))?;
        // Byte by byte: the source may overlap the bytes being written.
        for i in start..start + run + 2 {
            out.push(out[i]);
        }
    }
    if out.len() != len || next().is_ok() {
        bail!(CORRUPT);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lengths_use_every_prefix_width() {
        for (rdb, expected) in [
            (&[0x05][..], 5),
            (&[0x41, 0x2c][..], 300),
            (&[0x80, 0, 1, 0, 0][..], 65_536),
            (
                &[0x81, 0, 0, 0x01, 0x93, 0x7e, 0xd9, 0x72, 0x00][..],
                1_733_000_000_000,
            ),
        ] {
            assert_eq!(read_len(&mut &rdb[..]).unwrap(), expected, "{rdb:?}");
        }
        assert!(read_len(&mut &[0x82][..]).is_err());
    }

    #[test]
    fn integer_encodings_are_signed() {
        for (rdb, expected) in [
            (&[0xC0, 0xD6][..], -42),
            (&[0xC1, 0x18, 0xFC][..], -1000),
            (&[0xC2, 0x60, 0x79, 0xFE, 0xFF][..], -100_000),
        ] {
            let StringRecord::Integer(i) = read_string(&mut &rdb[..]).unwrap() else {
                panic!("expected an integer");
            };
            assert_eq!(i, expected);
        }
    }

    #[test]
    fn lzf_decompresses_literals_and_back_references() {
        // "abcabcabcabc": literal "abc", then a 9-byte copy from 3 back.
        let compressed = [2, b'a', b'b', b'c', (7 << 5), 0, 2];
        assert_eq!(lzf_decompress(&compressed, 12).unwrap(), b"abcabcabcabc");
    }

    #[test]
    fn lzf_reads_compressed_rdb_string() {
        // Encoding 0b11_000011 (compressed), clen 7, len 12, then the block.
        let rdb = [0xC3, 7, 12, 2, b'a', b'b', b'c', (7 << 5), 0, 2];
        assert_eq!(read_bytes(&mut &rdb[..]).unwrap(), b"abcabcabcabc");
    }

    #[test]
    fn lzf_rejects_corrupt_input() {
        for (input, len) in [
            (&[2, b'a'][..], 3),             // truncated literal
            (&[0, b'a', 0x20, 5][..], 3),    // reference before start
            (&[0, b'a', 0, b'b'][..], 1),    // trailing bytes
            (&[2, b'a', b'b', b'c'][..], 2), // overshoots len
        ] {
            assert!(lzf_decompress(input, len).is_err(), "{input:?}");
        }
    }

    #[test]
    fn text_doubles_cover_special_values() {
        assert_eq!(read_text_double(&mut &b"\x031.5"[..]).unwrap(), 1.5);
        assert_eq!(read_text_double(&mut &[254][..]).unwrap(), f64::INFINITY);
        assert_eq!(
            read_text_double(&mut &[255][..]).unwrap(),
            f64::NEG_INFINITY
        );
        assert!(read_text_double(&mut &[253][..]).unwrap().is_nan());
    }
}
