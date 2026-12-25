//! `d2string`, which formats every double a reply carries: sorted set
//! scores, `INCRBYFLOAT` results and geo distances.

use redis_rs::bench;

fn main() {
    divan::main();
}

/// Doubles of each kind `d2string` treats apart, taken from the strings
/// Redis 8.12 replied in `fpconv`'s unit tests: integral ones, short and
/// long decimals, and exponents at both ends.
const VALUES: &[f64] = &[
    3.0,
    1.1,
    0.1 + 0.2,
    1e15,
    1e23,
    123_456_789_012_345_678.0,
    2_251_799_813_685_248.5,
    1_234_567.125,
    12_345_678.9,
    0.000_015,
    -1.5e-7,
    123e-20,
    1.797_693_134_862_315_7e308,
    -0.0,
];

/// Every value in [`VALUES`].
#[divan::bench]
fn mixed() -> usize {
    VALUES
        .iter()
        .map(|&v| bench::d2string(divan::black_box(v)).len())
        .sum()
}

/// Scores as a sorted set of fractional ranks holds them, most of which
/// take `fpconv_dtoa`'s shortest-digits path rather than the integer one.
#[divan::bench]
fn scores() -> usize {
    (1..=1000u32)
        .map(|i| bench::d2string(divan::black_box(f64::from(i) / 7.0)).len())
        .sum()
}
