//! Parts are ported from Redis' `util.c`:
//! Copyright (c) 2009-current Redis Ltd., 2012 Twitter, Inc.
//! BSD licence: see `THIRD_PARTY_NOTICES.md`.

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::data;
use crate::types::{self, Command, RedisError};

/// A float argument, such as a sorted set score, as Redis'
/// `getDoubleFromObjectOrReply` reads it. NaN is rejected, as Redis does,
/// since it has no order.
pub(crate) fn float_arg(word: &[u8]) -> Result<f64> {
    string2d(word).ok_or_else(|| RedisError::InvalidFloat.into())
}

pub(crate) fn arg_str(arg: &Bytes) -> Result<&str> {
    // TODO(#12): stream IDs and `XCFGSET` values that are not UTF-8 get this error. Redis 8.12
    // replies "ERR Invalid stream ID specified as stream command argument" to `XRANGE s \xff +` and
    // `XREAD STREAMS s \xff`, and "ERR value is not an integer or out of range" to `XCFGSET s
    // IDMP-DURATION \xff`. Fix: parse those arguments as bytes, or map this error per argument.
    match std::str::from_utf8(arg) {
        Ok(s) => Ok(s),
        Err(_) => bail!("ERR invalid UTF-8 in argument"),
    }
}

/// A key argument, which may be any bytes, as Redis' keys are.
pub(crate) fn arg_key(arg: &Bytes) -> &[u8] {
    arg
}

/// The command's name as Redis quotes it in errors: lowercase, and with
/// its subcommand after a `|`, as `config|get`.
pub(crate) fn command_name(command: Command, args: &[Bytes]) -> String {
    let sub = args.first().and_then(|name| command.subcommand(name));
    match sub {
        Some(sub) => sub.name.to_owned(),
        _ => command.to_string().to_ascii_lowercase(),
    }
}

/// Check the number of arguments against the command's arity, as Redis
/// does before running any command, and that its subcommand exists.
pub(crate) fn check_arity(command: Command, args: &[Bytes]) -> Result<()> {
    let arity = match args.first() {
        Some(name) if command.has_subcommands() => match command.subcommand(name) {
            Some(sub) => sub.arity,
            None => bail!(RedisError::UnknownSubcommand(
                types::quotable(name),
                command
            )),
        },
        _ => command.arity(),
    };
    // Counting the name, as Redis does.
    let words = i64::try_from(args.len())
        .unwrap_or(i64::MAX)
        .saturating_add(1);
    let arity = i64::from(arity);
    if (arity > 0 && words != arity) || words < -arity {
        bail!(RedisError::WrongArity(command_name(command, args)))
    }
    Ok(())
}

/// Name the command in an arity error a handler raised.
pub(crate) fn name_arity_error(
    error: anyhow::Error,
    command: Command,
    args: &[Bytes],
) -> anyhow::Error {
    match error.downcast_ref::<RedisError>() {
        Some(RedisError::InvalidArgument) => {
            RedisError::WrongArity(command_name(command, args)).into()
        }
        _ => error,
    }
}

/// An integer argument, as Redis' `getLongLongFromObjectOrReply` reads it.
pub(crate) fn integer_arg(word: &[u8]) -> Result<i64> {
    std::str::from_utf8(word)
        .ok()
        .and_then(data::string2ll)
        .ok_or_else(|| RedisError::InvalidInteger.into())
}

/// A number as Redis' `string2d` reads it: all of `s`, with no leading
/// space, as `strtod` does, which also reads hexadecimal; NaN, overflow,
/// and underflow to zero are rejected.
pub(crate) fn string2d(s: &[u8]) -> Option<f64> {
    if s.first().is_none_or(u8::is_ascii_whitespace) {
        return None;
    }
    let s = std::str::from_utf8(s).ok()?;
    let unsigned = s.strip_prefix(['+', '-']).unwrap_or(s);
    let negative = s.starts_with('-');
    let (value, mantissa) = if let Some(hex) = unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        let value = hex_float(hex)?;
        (if negative { -value } else { value }, hex)
    } else {
        let mantissa = unsigned.split(['e', 'E']).next().unwrap_or_default();
        (s.parse::<f64>().ok()?, mantissa)
    };
    let infinite_literal = unsigned.starts_with(['i', 'I']);
    let nonzero = mantissa
        .split(['p', 'P'])
        .next()
        .unwrap_or_default()
        .bytes()
        .any(|b| b.is_ascii_hexdigit() && b != b'0');
    if value.is_nan() || (value.is_infinite() && !infinite_literal) || (value == 0.0 && nonzero) {
        return None;
    }
    Some(value)
}

/// A number as Redis' `zslParseRange` reads a score bound, after any `(`:
/// `strtod` over the bytes before the first NUL, which must read all of
/// them. Unlike [`string2d`], leading space and overflow to an infinity
/// pass, and no bytes at all read as 0, as `strtod` leaves the end at a
/// NUL then; only NaN is rejected.
pub(crate) fn strtod_bound(s: &[u8]) -> Option<f64> {
    let s = s.split(|&b| b == 0).next().unwrap_or_default();
    if s.is_empty() {
        return Some(0.0);
    }
    let s = std::str::from_utf8(s).ok()?;
    // C's `isspace`, which also counts the vertical tab.
    let s = s.trim_start_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r']);
    let unsigned = s.strip_prefix(['+', '-']).unwrap_or(s);
    let value = if let Some(hex) = unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        let value = hex_float(hex)?;
        if s.starts_with('-') {
            -value
        } else {
            value
        }
    } else {
        s.parse::<f64>().ok()?
    };
    (!value.is_nan()).then_some(value)
}

/// A hexadecimal float after its `0x`, as `strtod` reads one: digits, an
/// optional fraction, and an optional binary exponent after `p`.
fn hex_float(s: &str) -> Option<f64> {
    let (digits, exponent) = match s.split_once(['p', 'P']) {
        Some((digits, exponent)) => (digits, Some(exponent)),
        None => (s, None),
    };
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    if int.is_empty() && frac.is_empty() {
        return None;
    }
    // Keep the leading 57 to 60 significant bits, as an integer, and
    // count the dropped digits in the exponent; a nonzero dropped digit
    // sets a sticky bit so the conversion below still rounds correctly.
    let mut mantissa = 0_u64;
    let mut shift = 0_i64;
    let mut sticky = false;
    for (b, fraction) in int
        .bytes()
        .map(|b| (b, false))
        .chain(frac.bytes().map(|b| (b, true)))
    {
        let digit = u64::from(char::from(b).to_digit(16)?);
        if mantissa < 1 << 56 {
            mantissa = mantissa * 16 + digit;
            shift -= i64::from(fraction) * 4;
        } else {
            shift += i64::from(!fraction) * 4;
            sticky |= digit != 0;
        }
    }
    let mantissa = mantissa | u64::from(sticky);
    let mut exp = match exponent {
        Some(exponent) => {
            let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            exponent
                .parse::<i64>()
                .unwrap_or(if exponent.starts_with('-') {
                    i64::MIN / 2
                } else {
                    i64::MAX / 2
                })
        }
        None => 0,
    };
    // Checked only now, so a malformed exponent fails even after zero.
    if mantissa == 0 {
        return Some(0.0);
    }
    exp = exp.saturating_add(shift);
    let exp = i32::try_from(exp.clamp(-2200, 2200)).ok()?;
    // The smallest subnormal is 2^-1074. A result below the normal range
    // is rounded here, once, to a multiple of it (to nearest, ties to
    // even, with the sticky bit), since rounding to 53 bits first and
    // then to the subnormal step could round twice.
    let bits = 64 - i32::try_from(mantissa.leading_zeros()).ok()?;
    if exp + bits - 1 < -1022 {
        let drop = -1074 - exp;
        if drop <= 0 {
            // Every bit fits the subnormal step already.
            #[allow(clippy::cast_precision_loss, reason = "fewer than 53 bits")]
            return Some(mantissa as f64 * 2f64.powi(exp + 1074) * f64::from_bits(1));
        }
        if drop > 63 {
            return Some(0.0);
        }
        let mut steps = mantissa >> drop;
        let rest = mantissa & ((1 << drop) - 1);
        let half = 1 << (drop - 1);
        if rest > half || (rest == half && steps & 1 == 1) {
            steps += 1;
        }
        #[allow(clippy::cast_precision_loss, reason = "at most 2^52, exact")]
        return Some(steps as f64 * f64::from_bits(1));
    }
    #[allow(clippy::cast_precision_loss, reason = "rounds to nearest, as strtod")]
    let value = mantissa as f64;
    // Split the scaling so neither power of two overflows on its own.
    let half = exp / 2;
    Some(value * 2f64.powi(half) * 2f64.powi(exp - half))
}

/// Whether `word` names the option `name`, compared as Redis's `strcasecmp`
/// does, which stops at a NUL byte.
pub(crate) fn is_option(word: &[u8], name: &[u8]) -> bool {
    word.split(|&b| b == 0)
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case(name))
}

pub(crate) trait Args {
    fn min_len(&self, n: usize) -> Result<()>;
    fn exact_len(&self, n: usize) -> Result<()>;
    fn bulk(&self, index: usize) -> Result<&str>;
    fn bulks_from(&self, from: usize) -> Result<Vec<&str>>;
    /// The key argument at `index`, as [`arg_key`] reads it.
    fn key(&self, index: usize) -> Result<&[u8]>;
    /// The key arguments from `from` on, as [`arg_key`] reads them.
    fn keys_from(&self, from: usize) -> Result<Vec<&[u8]>>;
}

impl Args for [Bytes] {
    fn min_len(&self, n: usize) -> Result<()> {
        if self.len() < n {
            bail!(RedisError::InvalidArgument)
        }
        Ok(())
    }

    fn exact_len(&self, n: usize) -> Result<()> {
        if self.len() != n {
            bail!(RedisError::InvalidArgument)
        }
        Ok(())
    }

    fn bulk(&self, i: usize) -> Result<&str> {
        let v = self.get(i).ok_or(RedisError::InvalidArgument)?;
        arg_str(v)
    }

    fn bulks_from(&self, from: usize) -> Result<Vec<&str>> {
        self.get(from..)
            .ok_or(RedisError::InvalidArgument)?
            .iter()
            .map(arg_str)
            .collect()
    }

    fn key(&self, i: usize) -> Result<&[u8]> {
        Ok(arg_key(self.get(i).ok_or(RedisError::InvalidArgument)?))
    }

    fn keys_from(&self, from: usize) -> Result<Vec<&[u8]>> {
        Ok(self
            .get(from..)
            .ok_or(RedisError::InvalidArgument)?
            .iter()
            .map(arg_key)
            .collect::<Vec<_>>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(s: &'static str) -> Bytes {
        Bytes::from_static(s.as_bytes())
    }

    fn arity_error(command: Command, args: &[Bytes]) -> String {
        check_arity(command, args).unwrap_err().to_string()
    }

    #[test]
    fn arity_errors_name_the_command_in_lowercase() {
        assert_eq!(
            arity_error(Command::XAdd, &[bulk("s")]),
            "ERR wrong number of arguments for 'xadd' command"
        );
        assert_eq!(
            arity_error(Command::Get, &[bulk("a"), bulk("b")]),
            "ERR wrong number of arguments for 'get' command"
        );
        assert_eq!(
            arity_error(Command::BLPop, &[bulk("a")]),
            "ERR wrong number of arguments for 'blpop' command"
        );
        assert!(check_arity(Command::Get, &[bulk("a")]).is_ok());
        assert!(check_arity(Command::Del, &[bulk("a"), bulk("b"), bulk("c")]).is_ok());
    }

    #[test]
    fn arity_errors_name_the_subcommand() {
        assert_eq!(
            arity_error(Command::Config, &[bulk("GET")]),
            "ERR wrong number of arguments for 'config|get' command"
        );
        assert_eq!(
            arity_error(Command::Acl, &[bulk("whoami"), bulk("x")]),
            "ERR wrong number of arguments for 'acl|whoami' command"
        );
        // Without a subcommand, the command itself is short.
        assert_eq!(
            arity_error(Command::Config, &[]),
            "ERR wrong number of arguments for 'config' command"
        );
        assert!(check_arity(Command::Config, &[bulk("get"), bulk("dir")]).is_ok());
    }

    #[test]
    fn unknown_subcommand_is_reported_before_arity() {
        assert_eq!(
            arity_error(Command::Config, &[bulk("foo")]),
            "ERR unknown subcommand 'foo'. Try CONFIG HELP."
        );
    }

    #[test]
    fn handler_arity_errors_get_the_command_name() {
        let named = name_arity_error(
            RedisError::InvalidArgument.into(),
            Command::Config,
            &[bulk("get")],
        );
        assert_eq!(
            named.to_string(),
            "ERR wrong number of arguments for 'config|get' command"
        );
        let other = name_arity_error(RedisError::SyntaxError.into(), Command::Get, &[]);
        assert_eq!(other.to_string(), "ERR syntax error");
    }

    #[test]
    fn min_len_ok_when_equal_or_greater() {
        let args = [bulk("a"), bulk("b")];
        assert!(args.min_len(2).is_ok());
        assert!(args.min_len(1).is_ok());
        assert!(args.min_len(0).is_ok());
    }

    #[test]
    fn min_len_errors_when_short() {
        let args = [bulk("a")];
        let err = args.min_len(2).unwrap_err();
        assert!(err.to_string().contains("wrong number of arguments"));
    }

    #[test]
    fn exact_len_rejects_both_sides() {
        let args = [bulk("a"), bulk("b")];
        assert!(args.exact_len(2).is_ok());
        assert!(args.exact_len(1).is_err());
        assert!(args.exact_len(3).is_err());
    }

    #[test]
    fn bulk_returns_at_index() {
        let args = [bulk("a"), bulk("b")];
        assert_eq!(args.bulk(0).unwrap(), "a");
        assert_eq!(args.bulk(1).unwrap(), "b");
    }

    #[test]
    fn bulk_errors_on_out_of_bounds() {
        let args = [bulk("a")];
        assert!(args.bulk(1).is_err());
    }

    #[test]
    fn bulk_errors_on_invalid_utf8() {
        let args = [Bytes::from_static(b"\xff")];
        let err = args.bulk(0).unwrap_err();
        assert!(err.to_string().contains("invalid UTF-8"));
    }

    #[test]
    fn bulks_from_collects_remainder() {
        let args = [bulk("a"), bulk("b"), bulk("c")];
        assert_eq!(args.bulks_from(1).unwrap(), vec!["b", "c"]);
    }

    #[test]
    fn bulks_from_empty_slice_at_end() {
        let args = [bulk("a")];
        assert_eq!(args.bulks_from(1).unwrap(), Vec::<&str>::new());
    }

    #[test]
    fn bulks_from_errors_past_end() {
        let args = [bulk("a")];
        assert!(args.bulks_from(2).is_err());
    }

    #[test]
    fn bulks_from_propagates_invalid_utf8() {
        let args = [bulk("a"), Bytes::from_static(b"\xff")];
        assert!(args.bulks_from(0).is_err());
    }

    #[test]
    fn strtod_bound_reads_as_zsl_parse_range() {
        assert_eq!(strtod_bound(b"1.5"), Some(1.5));
        assert_eq!(strtod_bound(b"-inf"), Some(f64::NEG_INFINITY));
        assert_eq!(strtod_bound(b"0x1p1"), Some(2.0));
        assert_eq!(strtod_bound(b"-0x10"), Some(-16.0));
        // Nothing reads as 0, and an overflow as an infinity.
        assert_eq!(strtod_bound(b""), Some(0.0));
        assert_eq!(strtod_bound(b"\0junk"), Some(0.0));
        assert_eq!(strtod_bound(b"1e999"), Some(f64::INFINITY));
        assert_eq!(strtod_bound(b"-1e999"), Some(f64::NEG_INFINITY));
        // Leading space, as C's `isspace` counts it, is skipped; a NUL
        // ends the number.
        assert_eq!(strtod_bound(b" \t\x0b2"), Some(2.0));
        assert_eq!(strtod_bound(b"2\0x"), Some(2.0));
        for bad in [
            &b"nan"[..],
            b" ",
            b"1 ",
            b"1x",
            b"0x",
            b"0x1p",
            b"+",
            b".",
            b"\xff",
        ] {
            assert_eq!(strtod_bound(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn string2d_reads_as_redis() {
        assert_eq!(string2d(b"1.5"), Some(1.5));
        assert_eq!(string2d(b"+2"), Some(2.0));
        assert_eq!(string2d(b"-inf"), Some(f64::NEG_INFINITY));
        assert_eq!(string2d(b"0x10"), Some(16.0));
        assert_eq!(string2d(b"0x1p-2"), Some(0.25));
        assert_eq!(string2d(b"0"), Some(0.0));
        assert_eq!(string2d(b"0e10"), Some(0.0));
        let long = format!("0x{}p-1040", "f".repeat(260));
        assert_eq!(string2d(long.as_bytes()), Some(1.0));
        let long = format!("0x0.{}1p4", "0".repeat(300));
        assert_eq!(string2d(long.as_bytes()), None);
        assert_eq!(string2d(b"0x1.00000000000000000001"), Some(1.0));
        // A tie rounds to even; anything past the tie rounds up.
        assert_eq!(string2d(b"0x1.00000000000008"), Some(1.0));
        assert_eq!(string2d(b"0x1.000000000000081"), Some(1.0 + f64::EPSILON));
        // A subnormal result is rounded once, to the subnormal step.
        let sub = format!("0x1.2{}1p-1072", "0".repeat(13));
        assert_eq!(string2d(sub.as_bytes()), Some(5.0 * f64::from_bits(1)));
        assert_eq!(string2d(b"0x1.2p-1072"), Some(4.0 * f64::from_bits(1)));
        assert_eq!(string2d(b"0x0p99999999999999999999"), Some(0.0));
        assert_eq!(string2d(format!("0x{}", "f".repeat(300)).as_bytes()), None);
        for bad in [
            &b""[..],
            b" 1",
            b"1 ",
            b"nan",
            b"1e400",
            b"1e-400",
            b"abc",
            b"0x",
            b"1e",
            b"0x0pBAD",
            b"0x0p",
            b"0x0p+",
        ] {
            assert_eq!(string2d(bad), None, "{bad:?}");
        }
    }
}
