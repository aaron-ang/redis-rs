//! The CRC-64 at the end of `DUMP` payloads and RDB files.

use crc::{Crc, Table, CRC_64_REDIS};

/// The larger table takes 32 KiB and checks 16 bytes at a time.
pub(super) static CRC64: Crc<u64, Table<16>> = Crc::<u64, Table<16>>::new(&CRC_64_REDIS);

#[cfg(test)]
mod tests {
    use super::*;

    /// The check values from Redis' own `crc64Test`.
    #[test]
    fn matches_redis() {
        assert_eq!(CRC64.checksum(b"123456789"), 0xe9c6_d914_c4b8_d9ca);
        // With the C string's terminating NUL, as `sizeof` counts it.
        let li = b"Lorem ipsum dolor sit amet, consectetur adipiscing elit, sed \
            do eiusmod tempor incididunt ut labore et dolore magna \
            aliqua. Ut enim ad minim veniam, quis nostrud exercitation \
            ullamco laboris nisi ut aliquip ex ea commodo consequat. Duis \
            aute irure dolor in reprehenderit in voluptate velit esse \
            cillum dolore eu fugiat nulla pariatur. Excepteur sint \
            occaecat cupidatat non proident, sunt in culpa qui officia \
            deserunt mollit anim id est laborum.\0";
        assert_eq!(CRC64.checksum(li), 0xc779_4709_e696_83b3);
        assert_eq!(CRC64.checksum(b""), 0);
    }
}
