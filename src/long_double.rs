//! Redis' long double arithmetic, for `INCRBYFLOAT` and `INCREX`'s
//! `BYFLOAT`, and its reading of a timeout in seconds, as `BLPOP`'s.
//!
//! Redis adds and formats these values as C `long double`, which stable
//! Rust lacks, and its width differs by platform: 80-bit extended on
//! `x86_64`, 128-bit quad on `aarch64` Linux. So the arithmetic runs in
//! C (`src/long_double.c`), on the strings as received, and returns its
//! results formatted as Redis formats them. No `long double` crosses into
//! Rust.

use std::ffi::{c_char, c_int};

use anyhow::{anyhow, Result};

/// The size of each output buffer, as Redis' `MAX_LONG_DOUBLE_CHARS`.
const MAX_LONG_DOUBLE_CHARS: usize = 5 * 1024;

/// What a helper did, as `src/long_double.c`'s `ld_status`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Ok = 0,
    InvalidValue = 1,
    InvalidIncrement = 2,
    NanOrInfinity = 3,
    InfiniteIncrement = 4,
    InvalidLowerBound = 5,
    InvalidUpperBound = 6,
    BoundsCrossed = 7,
    InfiniteValue = 8,
    Rejected = 9,
    InfiniteDelta = 10,
    FormatFailed = 11,
}

impl Status {
    /// The status C returned. Read from a plain integer, so a value C
    /// should never return cannot make an invalid enum.
    fn from_raw(raw: c_int) -> Self {
        match raw {
            0 => Status::Ok,
            1 => Status::InvalidValue,
            2 => Status::InvalidIncrement,
            3 => Status::NanOrInfinity,
            4 => Status::InfiniteIncrement,
            5 => Status::InvalidLowerBound,
            6 => Status::InvalidUpperBound,
            7 => Status::BoundsCrossed,
            8 => Status::InfiniteValue,
            9 => Status::Rejected,
            10 => Status::InfiniteDelta,
            _ => Status::FormatFailed,
        }
    }

    /// Redis' error reply for a status that is one. For `INVALID_VALUE`
    /// and `INVALID_INCREMENT`, `INCRBYFLOAT`'s; `INCREX` words the second
    /// itself.
    pub fn error(self) -> anyhow::Error {
        match self {
            Status::NanOrInfinity => anyhow!("ERR increment would produce NaN or Infinity"),
            Status::InfiniteIncrement => anyhow!("ERR BYFLOAT increment cannot be Infinity"),
            Status::InvalidLowerBound => anyhow!("ERR LBOUND is not a valid float"),
            Status::InvalidUpperBound => anyhow!("ERR UBOUND is not a valid float"),
            Status::BoundsCrossed => anyhow!("ERR LBOUND can't be greater than UBOUND"),
            Status::InfiniteValue => anyhow!("ERR value cannot be Infinity"),
            Status::InfiniteDelta => anyhow!("ERR applied increment would be Infinity"),
            Status::InvalidValue
            | Status::InvalidIncrement
            | Status::Ok
            | Status::Rejected
            | Status::FormatFailed => anyhow!("ERR value is not a valid float"),
        }
    }
}

extern "C" {
    fn redis_rs_incrbyfloat(
        value: *const c_char,
        value_len: usize,
        incr: *const c_char,
        incr_len: usize,
        out: *mut c_char,
        out_len: *mut usize,
    ) -> c_int;

    fn redis_rs_increx_float_args(
        incr: *const c_char,
        incr_len: usize,
        lb: *const c_char,
        lb_len: usize,
        ub: *const c_char,
        ub_len: usize,
    ) -> c_int;

    fn redis_rs_timeout_seconds_ms(s: *const c_char, len: usize, ms: *mut i64) -> c_int;

    #[allow(clippy::too_many_arguments)]
    fn redis_rs_increx_float(
        value: *const c_char,
        value_len: usize,
        incr: *const c_char,
        incr_len: usize,
        lb: *const c_char,
        lb_len: usize,
        ub: *const c_char,
        ub_len: usize,
        saturate: i32,
        out_value: *mut c_char,
        out_value_len: *mut usize,
        out_delta: *mut c_char,
        out_delta_len: *mut usize,
    ) -> c_int;
}

/// A pointer and length for C, null for `None`.
fn raw(bytes: Option<&[u8]>) -> (*const c_char, usize) {
    bytes.map_or((std::ptr::null(), 0), |bytes| {
        (bytes.as_ptr().cast(), bytes.len())
    })
}

/// An output buffer for C, and the length it writes.
struct Out {
    buf: Box<[u8; MAX_LONG_DOUBLE_CHARS]>,
    len: usize,
}

impl Out {
    fn new() -> Self {
        Out {
            buf: Box::new([0; MAX_LONG_DOUBLE_CHARS]),
            len: 0,
        }
    }

    fn take(&self) -> Vec<u8> {
        self.buf[..self.len.min(MAX_LONG_DOUBLE_CHARS)].to_vec()
    }
}

/// `INCRBYFLOAT`: `value`, or 0 if `None`, plus `incr`, formatted as Redis
/// stores it.
///
/// # Errors
/// Redis' error if either is not a valid float or the sum is NaN or
/// infinite.
pub fn incr_by_float(value: Option<&[u8]>, incr: &[u8]) -> Result<Vec<u8>> {
    let (value_ptr, value_len) = raw(value);
    let (incr_ptr, incr_len) = raw(Some(incr));
    let mut out = Out::new();
    // SAFETY: the inputs are valid for their lengths, and `out` holds the
    // `MAX_LONG_DOUBLE_CHARS` bytes the C side writes at most.
    let status = unsafe {
        redis_rs_incrbyfloat(
            value_ptr,
            value_len,
            incr_ptr,
            incr_len,
            out.buf.as_mut_ptr().cast(),
            &raw mut out.len,
        )
    };
    match Status::from_raw(status) {
        Status::Ok => Ok(out.take()),
        status => Err(status.error()),
    }
}

/// Check `INCREX`'s `BYFLOAT` increment and bounds, those given, as Redis
/// reads them.
///
/// # Errors
/// The first of Redis' errors for them, as [`Status::error`] words it.
pub fn check_increx_args(
    incr: Option<&[u8]>,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> std::result::Result<(), Status> {
    let (incr_ptr, incr_len) = raw(incr);
    let (lb_ptr, lb_len) = raw(lower);
    let (ub_ptr, ub_len) = raw(upper);
    // SAFETY: the inputs are null or valid for their lengths.
    let status =
        unsafe { redis_rs_increx_float_args(incr_ptr, incr_len, lb_ptr, lb_len, ub_ptr, ub_len) };
    match Status::from_raw(status) {
        Status::Ok => Ok(()),
        status => Err(status),
    }
}

/// What `INCREX ... BYFLOAT` did.
#[derive(Debug, PartialEq, Eq)]
pub struct IncrEx {
    /// The new value, or the current one if rejected.
    pub value: Vec<u8>,
    /// The increment applied, `0` if rejected.
    pub delta: Vec<u8>,
    /// Whether the result fell out of bounds without `SATURATE`, so the
    /// key is left as it was.
    pub rejected: bool,
}

/// `INCREX ... BYFLOAT incr`: `value`, or 0 if `None`, plus `incr`, within
/// the bounds given, saturating at them with `saturate`. The arguments
/// must have passed [`check_increx_args`].
///
/// # Errors
/// The status, if Redis replies an error for it.
pub fn increx(
    value: Option<&[u8]>,
    incr: &[u8],
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
    saturate: bool,
) -> std::result::Result<IncrEx, Status> {
    let (value_ptr, value_len) = raw(value);
    let (incr_ptr, incr_len) = raw(Some(incr));
    let (lb_ptr, lb_len) = raw(lower);
    let (ub_ptr, ub_len) = raw(upper);
    let mut new = Out::new();
    let mut delta = Out::new();
    // SAFETY: the inputs are null or valid for their lengths, and each
    // output holds the `MAX_LONG_DOUBLE_CHARS` bytes the C side writes at
    // most.
    let status = unsafe {
        redis_rs_increx_float(
            value_ptr,
            value_len,
            incr_ptr,
            incr_len,
            lb_ptr,
            lb_len,
            ub_ptr,
            ub_len,
            i32::from(saturate),
            new.buf.as_mut_ptr().cast(),
            &raw mut new.len,
            delta.buf.as_mut_ptr().cast(),
            &raw mut delta.len,
        )
    };
    let status = Status::from_raw(status);
    match status {
        Status::Ok | Status::Rejected => Ok(IncrEx {
            value: new.take(),
            delta: delta.take(),
            rejected: status == Status::Rejected,
        }),
        status => Err(status),
    }
}

/// Why a timeout in seconds was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeoutError {
    /// Not a float, as `string2ld` reads one.
    NotFloat,
    /// More milliseconds than an `i64` holds.
    OutOfRange,
}

/// A timeout in seconds, as Redis' `getTimeoutFromObjectOrReply` reads one
/// with `UNIT_SECONDS`, in `long double`: the milliseconds, rounded up.
/// The caller checks the sign and adds the current time.
///
/// # Errors
/// If `s` is not a float, or its milliseconds are past `i64::MAX`.
pub fn timeout_seconds_ms(s: &[u8]) -> std::result::Result<i64, TimeoutError> {
    let mut ms = 0_i64;
    // SAFETY: `s` is valid for its length, and `ms` for one write.
    let status = unsafe { redis_rs_timeout_seconds_ms(s.as_ptr().cast(), s.len(), &raw mut ms) };
    match status {
        0 => Ok(ms),
        1 => Err(TimeoutError::NotFloat),
        _ => Err(TimeoutError::OutOfRange),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn add(value: Option<&str>, incr: &str) -> Result<String> {
        incr_by_float(value.map(str::as_bytes), incr.as_bytes())
            .map(|out| String::from_utf8(out).unwrap())
    }

    #[test]
    fn incr_by_float_formats_as_redis() {
        // Each holds for 80-bit and 128-bit long double alike.
        assert_eq!(add(None, "0.1").unwrap(), "0.1");
        assert_eq!(add(Some("0.1"), "0.2").unwrap(), "0.3");
        assert_eq!(add(Some("10.5"), "0.1").unwrap(), "10.6");
        assert_eq!(add(Some("5.0e3"), "2.0e2").unwrap(), "5200");
        assert_eq!(add(Some("3.0e3"), "0").unwrap(), "3000");
        assert_eq!(add(Some("1"), "-1").unwrap(), "0");
        assert_eq!(add(Some("-0"), "0").unwrap(), "0");
        assert_eq!(add(Some("10"), "-0.5").unwrap(), "9.5");
        assert_eq!(add(Some("0x10"), "1").unwrap(), "17");
    }

    #[test]
    fn incr_by_float_refuses_as_redis() {
        let invalid = "ERR value is not a valid float";
        for (value, incr) in [
            (Some("abc"), "1"),
            (Some("1"), "abc"),
            (Some(" 1"), "1"),
            (Some("1 "), "1"),
            (Some(""), "1"),
            (Some("1"), "nan"),
            (Some("1"), "1e999999"),
        ] {
            assert_eq!(add(value, incr).unwrap_err().to_string(), invalid);
        }
        let infinite = "ERR increment would produce NaN or Infinity";
        assert_eq!(add(Some("inf"), "1").unwrap_err().to_string(), infinite);
        assert_eq!(add(Some("1"), "-inf").unwrap_err().to_string(), infinite);
        assert_eq!(add(Some("inf"), "-inf").unwrap_err().to_string(), infinite);
        // A value as long as the buffer is refused, as in Redis.
        let long = "1".repeat(MAX_LONG_DOUBLE_CHARS);
        assert_eq!(add(Some(&long), "1").unwrap_err().to_string(), invalid);
    }

    #[test]
    fn increx_args_are_checked_in_redis_order() {
        let check = |incr: Option<&str>, lb: Option<&str>, ub: Option<&str>| {
            check_increx_args(
                incr.map(str::as_bytes),
                lb.map(str::as_bytes),
                ub.map(str::as_bytes),
            )
        };
        assert_eq!(check(Some("1.5"), None, None), Ok(()));
        assert_eq!(
            check(Some("x"), Some("y"), None),
            Err(Status::InvalidIncrement)
        );
        assert_eq!(
            check(Some("inf"), None, None),
            Err(Status::InfiniteIncrement)
        );
        assert_eq!(
            check(None, Some("x"), Some("y")),
            Err(Status::InvalidLowerBound)
        );
        assert_eq!(
            check(None, Some("1"), Some("y")),
            Err(Status::InvalidUpperBound)
        );
        assert_eq!(
            check(None, Some("2"), Some("1")),
            Err(Status::BoundsCrossed)
        );
        assert_eq!(check(None, Some("-inf"), Some("inf")), Ok(()));
    }

    #[test]
    fn increx_saturates_or_rejects_as_redis() {
        let run = |value: Option<&str>, incr: &str, lb: Option<&str>, ub: Option<&str>, sat| {
            increx(
                value.map(str::as_bytes),
                incr.as_bytes(),
                lb.map(str::as_bytes),
                ub.map(str::as_bytes),
                sat,
            )
            .map(|out| {
                (
                    String::from_utf8(out.value).unwrap(),
                    String::from_utf8(out.delta).unwrap(),
                    out.rejected,
                )
            })
        };
        let ok = |value: &str, delta: &str, rejected| Ok((value.into(), delta.into(), rejected));
        assert_eq!(
            run(Some("5"), "1.5", None, None, false),
            ok("6.5", "1.5", false)
        );
        assert_eq!(run(None, "0.1", None, None, false), ok("0.1", "0.1", false));
        assert_eq!(
            run(Some("5"), "10", None, Some("8"), false),
            ok("5", "0", true)
        );
        assert_eq!(
            run(Some("5"), "10", None, Some("8"), true),
            ok("8", "3", false)
        );
        assert_eq!(
            run(Some("5"), "-10", Some("1.5"), None, true),
            ok("1.5", "-3.5", false)
        );
        assert_eq!(
            run(Some("x"), "1", None, None, false),
            Err(Status::InvalidValue)
        );
        assert_eq!(
            run(Some("inf"), "1", None, None, false),
            Err(Status::InfiniteValue)
        );
        assert_eq!(
            run(Some("-1.1e4932"), "0", Some("1e4932"), Some("1e4932"), true),
            Err(Status::InfiniteDelta)
        );
    }
}
