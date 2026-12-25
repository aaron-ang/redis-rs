//! The CRC-64 that Redis puts at the end of `DUMP` payloads: the Jones
//! polynomial, reflected, starting from zero, without a final XOR. See
//! `crc64.c` in the Redis source.
//!
//! Parts are ported from Redis' `crc64.c`:
//! Copyright (c) 2014 Matt Stancliff, Amazon Web Services, Valkey contributors.
//! BSD licence: see `THIRD_PARTY_NOTICES.md`.

/// The Jones polynomial `0xad93d23594c935a9`, bit-reversed for the
/// reflected, least significant bit first form.
const POLY: u64 = 0x95ac_9329_ac4b_c9b5;

/// The CRC of each byte value, for the byte-at-a-time loop.
static TABLE: [u64; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u64;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ POLY
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// The checksum of `bytes`, as Redis' `crc64(0, bytes, len)`.
#[must_use]
pub(super) fn crc64(bytes: &[u8]) -> u64 {
    update(0, bytes)
}

/// The checksum of the bytes `crc` is the checksum of, then `bytes`, as
/// Redis' `crc64(crc, bytes, len)`.
#[must_use]
pub(super) fn update(crc: u64, bytes: &[u8]) -> u64 {
    bytes.iter().fold(crc, |crc, &b| {
        TABLE[usize::from(u8::try_from(crc & 0xff).unwrap_or_default() ^ b)] ^ (crc >> 8)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The check values from Redis' own `crc64Test`.
    #[test]
    fn matches_redis() {
        assert_eq!(crc64(b"123456789"), 0xe9c6_d914_c4b8_d9ca);
        // With the C string's terminating NUL, as `sizeof` counts it.
        let li = b"Lorem ipsum dolor sit amet, consectetur adipiscing elit, sed \
            do eiusmod tempor incididunt ut labore et dolore magna \
            aliqua. Ut enim ad minim veniam, quis nostrud exercitation \
            ullamco laboris nisi ut aliquip ex ea commodo consequat. Duis \
            aute irure dolor in reprehenderit in voluptate velit esse \
            cillum dolore eu fugiat nulla pariatur. Excepteur sint \
            occaecat cupidatat non proident, sunt in culpa qui officia \
            deserunt mollit anim id est laborum.\0";
        assert_eq!(crc64(li), 0xc779_4709_e696_83b3);
        assert_eq!(crc64(b""), 0);
        assert_eq!(update(crc64(b"1234"), b"56789"), crc64(b"123456789"));
    }
}
