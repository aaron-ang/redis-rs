//! LZF compression, as Redis' `lzf_compress` writes it for `rdbcompression`.
//!
//! The output must match Redis' byte for byte, since `DUMP` payloads and
//! snapshots are compared and checksummed as bytes. So this follows
//! `lzf_c.c` as Redis builds it: a 16-bit hash table, `VERY_FAST` on and
//! `ULTRA_FAST` off. Redis leaves the table uninitialized (`INIT_HTAB` is
//! 0), and this starts from an empty one, which finds the same matches
//! unless a stale entry of Redis' happens to point inside the input.
//!
//! The output is a series of literal runs and references to earlier input. The top
//! 3 bits of the first byte tell which:
//!
//! ```text
//! literals          000LLLLL  bytes ...                 L + 1 bytes follow
//! short reference   LLLOOOOO  OOOOOOOO                  copies L + 2 bytes
//! long reference    111OOOOO  LLLLLLLL  OOOOOOOO        copies L + 9 bytes
//! ```
//!
//! A reference copies from `O + 1` bytes back:
//!
//! ```text
//! input     ... [ match ] ......... [ match ] ...
//!               ^                   ^
//!               |<----- O + 1 ----->|
//! ```
//!
//! To find it, the hash table holds the last position seen of each three bytes,
//! by their hash.
//!
//! Parts are ported from Redis' `lzf_c.c` and `lzf_d.c`:
//! Copyright (c) 2000-2010 Marc Alexander Lehmann.
//! BSD licence: see `THIRD_PARTY_NOTICES.md`.

use std::cell::RefCell;

/// The longest literal run, the farthest back-reference, and the longest
/// one, in bytes.
const MAX_LIT: usize = 1 << 5;
const MAX_OFF: usize = 1 << 13;
const MAX_REF: usize = (1 << 8) + (1 << 3);

/// The hash table's size, as Redis' `HLOG` of 16.
const HSIZE: usize = 1 << 16;

/// Redis' hash table: for each slot, the last position whose next three
/// bytes hashed to it. Kept between calls, as clearing all of it for each
/// short string would cost more than compressing it. Each call stores its
/// positions above a base past every earlier call's, so what an earlier
/// call left reads as empty.
#[derive(Default)]
struct Table {
    slots: Vec<usize>,
    /// The base of the next call.
    next: usize,
}

impl Table {
    /// The base for a call on `len` bytes, the table cleared if the bases
    /// have run out.
    fn start(&mut self, len: usize) -> usize {
        if self.slots.is_empty() {
            self.slots = vec![0; HSIZE];
        }
        let base = self.next;
        if let Some(next) = base.checked_add(len).and_then(|n| n.checked_add(1)) {
            self.next = next;
            return base;
        }
        self.slots.fill(0);
        self.next = len + 1;
        0
    }
}

thread_local! {
    static TABLE: RefCell<Table> = RefCell::default();
}

/// The first two bytes at `p`, to which [`next`] adds the third.
fn first(input: &[u8], p: usize) -> u32 {
    (u32::from(input[p]) << 8) | u32::from(input[p + 1])
}

/// `hval` moved on by one byte, to the three bytes at `p`.
fn next(hval: u32, input: &[u8], p: usize) -> u32 {
    (hval << 8) | u32::from(input[p + 2])
}

/// The hash table slot of `hval`, as Redis' `VERY_FAST` `IDX`.
fn idx(hval: u32) -> usize {
    ((hval >> 8).wrapping_sub(hval.wrapping_mul(5)) as usize) & (HSIZE - 1)
}

/// How many bytes match at `r` and `ip`, of which the first 3 are known
/// to, as Redis counts them: at most `maxlen`, but never under 3. Redis
/// first compares 16 bytes unrolled, without the bound, and stops there on
/// a difference.
fn match_len(input: &[u8], r: usize, ip: usize, maxlen: usize) -> usize {
    let mut len = 2;
    if maxlen > 16 {
        for _ in 0..16 {
            len += 1;
            if input[r + len] != input[ip + len] {
                return len;
            }
        }
    }
    loop {
        len += 1;
        if !(len < maxlen && input[r + len] == input[ip + len]) {
            return len;
        }
    }
}

/// `input` compressed into at most `out_len` bytes, as Redis'
/// `lzf_compress`, or `None` if it does not fit.
#[must_use]
pub fn compress(input: &[u8], out_len: usize) -> Option<Vec<u8>> {
    if input.is_empty() || out_len == 0 {
        return None;
    }
    TABLE.with_borrow_mut(|table| {
        let base = table.start(input.len());
        compress_with(input, out_len, &mut table.slots, base)
    })
}

/// [`compress`], with `htab` holding positions plus `base` plus one: those
/// at `base` or under were left by earlier calls, and read as empty.
fn compress_with(input: &[u8], out_len: usize, htab: &mut [usize], base: usize) -> Option<Vec<u8>> {
    let mut out = vec![0u8; out_len];
    let in_len = input.len();
    let mut ip = 0;
    // Where the open literal run's control byte goes, and its length.
    let mut op = 1;
    let mut lit = 0;
    let mut hval = if in_len >= 2 { first(input, ip) } else { 0 };
    while ip + 2 < in_len {
        hval = next(hval, input, ip);
        let slot = idx(hval);
        let reference = htab[slot].checked_sub(base + 1);
        htab[slot] = base + ip + 1;
        // Position 0 is never a match, as Redis tests `ref > in_data`.
        let found = reference
            .filter(|&r| r > 0 && ip - r - 1 < MAX_OFF && input[r..r + 3] == input[ip..ip + 3]);
        if let Some(r) = found {
            let off = ip - r - 1;
            let maxlen = (in_len - ip - 2).min(MAX_REF);
            if op + 3 + 1 >= out_len && op - usize::from(lit == 0) + 3 + 1 >= out_len {
                return None;
            }
            out[op - lit - 1] = u8::try_from(lit).unwrap_or(0).wrapping_sub(1);
            op -= usize::from(lit == 0);
            // Now the matched length less one.
            let len = match_len(input, r, ip, maxlen) - 2;
            ip += 1;
            let high = u8::try_from(off >> 8).ok()?;
            if len < 7 {
                out[op] = high + (u8::try_from(len).ok()? << 5);
                op += 1;
            } else {
                out[op] = high + (7 << 5);
                out[op + 1] = u8::try_from(len - 7).ok()?;
                op += 2;
            }
            out[op] = off.to_le_bytes()[0];
            op += 2;
            lit = 0;
            ip += len + 1;
            if ip + 2 >= in_len {
                break;
            }
            // `VERY_FAST`: hash the last two positions of the match.
            ip -= 2;
            hval = first(input, ip);
            for _ in 0..2 {
                hval = next(hval, input, ip);
                htab[idx(hval)] = base + ip + 1;
                ip += 1;
            }
        } else {
            if op >= out_len {
                return None;
            }
            out[op] = input[ip];
            op += 1;
            ip += 1;
            lit += 1;
            if lit == MAX_LIT {
                out[op - lit - 1] = u8::try_from(lit - 1).ok()?;
                lit = 0;
                op += 1;
            }
        }
    }
    if op + 3 > out_len {
        return None;
    }
    while ip < in_len {
        out[op] = input[ip];
        op += 1;
        ip += 1;
        lit += 1;
        if lit == MAX_LIT {
            out[op - lit - 1] = u8::try_from(lit - 1).ok()?;
            lit = 0;
            op += 1;
        }
    }
    out[op - lit - 1] = u8::try_from(lit).unwrap_or(0).wrapping_sub(1);
    op -= usize::from(lit == 0);
    out.truncate(op);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::super::encoding;
    use super::*;

    /// Redis' `lzf_compress` output for these inputs, from the `DUMP`
    /// payloads of Redis 8.12 with `rdbcompression yes`.
    #[test]
    fn compresses_as_redis_does() {
        let a300 = b"a".repeat(300);
        let alphabet_and_a = b"abcdefghijklmnopqrstu".repeat(2);
        let alphanumeric = b"abcdefghijklmnopqrstuvwxyz0123456789".repeat(3);
        let cases: &[(&[u8], &[u8])] = &[
            (&a300, b"\x01aa\xe0\xff\x00\xe0\x17\x00\x01aa"),
            (
                &alphabet_and_a,
                b"\x15abcdefghijklmnopqrstua\xe0\x0a\x14\x00u",
            ),
            // A literal run stops at 32 bytes.
            (
                &alphanumeric,
                b"\x1fabcdefghijklmnopqrstuvwxyz012345\x046789a\xe0\x3c\x23\x0189",
            ),
        ];
        for (input, expected) in cases {
            assert_eq!(compress(input, input.len() - 4).as_deref(), Some(*expected));
        }
    }

    #[test]
    fn output_decompresses_to_the_input() {
        let mut inputs: Vec<Vec<u8>> = vec![
            b"a".repeat(1000),
            b"abcabcabcabcabcabcabcabcabc".to_vec(),
            (0..=255u8).cycle().take(20_000).collect(),
        ];
        // A pseudo-random mix of runs and noise.
        let mut x = 0x1234_5678u32;
        inputs.push(
            (0..50_000)
                .map(|i| {
                    x ^= x << 13;
                    x ^= x >> 17;
                    x ^= x << 5;
                    if i % 7 < 3 {
                        b'z'
                    } else {
                        (x % 6) as u8
                    }
                })
                .collect(),
        );
        for input in inputs {
            let compressed = compress(&input, input.len() - 4).unwrap();
            assert_eq!(
                encoding::lzf_decompress(&compressed, input.len()).unwrap(),
                input
            );
        }
    }

    /// A call finds nothing an earlier one left in the table, however the
    /// bases run.
    #[test]
    fn earlier_calls_leave_no_matches() {
        let input = b"abcdefghijklmnopqrstuvwxyz";
        let alone = compress_with(input, 64, &mut vec![0; HSIZE], 0);
        let mut table = Table::default();
        let base = table.start(input.len());
        compress_with(input, 64, &mut table.slots, base);
        for next in [table.next, usize::MAX - 3] {
            table.next = next;
            let base = table.start(input.len());
            assert_eq!(compress_with(input, 64, &mut table.slots, base), alone);
        }
    }

    #[test]
    fn incompressible_input_does_not_fit() {
        let input: Vec<u8> = (0..64u8).collect();
        assert_eq!(compress(&input, input.len() - 4), None);
    }
}
