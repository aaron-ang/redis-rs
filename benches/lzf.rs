//! LZF, which compresses each string longer than 20 bytes a snapshot or
//! `DUMP` payload holds while `rdbcompression` is on, and decompresses it
//! on load.

use redis_rs::bench::{lzf_compress, lzf_decompress};

fn main() {
    divan::main();
}

/// Input sizes, in bytes.
const SIZES: &[usize] = &[1024, 16 * 1024];

/// Text with repeats, as a cached JSON or HTML value has.
fn text(len: usize) -> Vec<u8> {
    let words = b"{\"id\":17,\"name\":\"redis-rs\",\"tags\":[\"cache\",\"db\"],\"score\":0.5},";
    words.iter().copied().cycle().take(len).collect()
}

/// Bytes with almost no repeats LZF can find, from a xorshift generator as
/// the LZF unit tests use, which do not fit in the output.
fn noise(len: usize) -> Vec<u8> {
    let mut x = 0x1234_5678u32;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x.to_le_bytes()[0]
        })
        .collect()
}

/// As a snapshot compresses a value: into at most its length less 4.
fn compress(input: &[u8]) -> Option<Vec<u8>> {
    lzf_compress(input, input.len() - 4)
}

#[divan::bench(args = SIZES)]
fn compress_text(bencher: divan::Bencher, len: usize) {
    let input = text(len);
    // Also makes the thread's hash table, which the first call allocates,
    // before CPU simulation measures the one call it runs, as below.
    assert!(compress(&input).is_some());
    bencher.bench_local(|| compress(divan::black_box(&input)));
}

/// The worst case: nearly all of the input is searched, then given up on.
#[divan::bench(args = SIZES)]
fn compress_noise(bencher: divan::Bencher, len: usize) {
    let input = noise(len);
    assert!(compress(&input).is_none());
    bencher.bench_local(|| compress(divan::black_box(&input)));
}

#[divan::bench(args = SIZES)]
fn decompress_text(bencher: divan::Bencher, len: usize) {
    let compressed = compress(&text(len)).unwrap();
    bencher.bench_local(|| lzf_decompress(divan::black_box(&compressed), len).unwrap());
}
