//! `SORT` and `SORT_RO`, as Redis' `sortCommandGeneric`.

use std::cmp::Ordering;
use std::sync::Arc;

use anyhow::{bail, Result};
use bytes::Bytes;
use resp::Value;

use crate::data::{SortSource, Store};
use crate::types::RedisError;

use super::args::{is_option, Args};
use super::dump::parse_ll;

/// What `SORT` parsed after the key.
#[derive(Default)]
struct SortOptions<'a> {
    desc: bool,
    alpha: bool,
    limit: Option<(i64, i64)>,
    by: Option<&'a [u8]>,
    gets: Vec<&'a [u8]>,
    store: Option<&'a str>,
}

/// Parse the options as Redis does: in any order, the last of each
/// winning, with `STORE` a syntax error for `SORT_RO`.
fn sort_options(args: &[Bytes], readonly: bool) -> Result<SortOptions<'_>> {
    let mut options = SortOptions::default();
    let mut i = 0;
    while i < args.len() {
        let word = &args[i][..];
        let left = args.len() - i - 1;
        if is_option(word, b"asc") {
            options.desc = false;
        } else if is_option(word, b"desc") {
            options.desc = true;
        } else if is_option(word, b"alpha") {
            options.alpha = true;
        } else if is_option(word, b"limit") && left >= 2 {
            options.limit = Some((parse_ll(&args[i + 1])?, parse_ll(&args[i + 2])?));
            i += 2;
        } else if !readonly && is_option(word, b"store") && left >= 1 {
            options.store = Some(args.bulk(i + 1)?);
            i += 1;
        } else if is_option(word, b"by") && left >= 1 {
            options.by = Some(&args[i + 1][..]);
            i += 1;
        } else if is_option(word, b"get") && left >= 1 {
            options.gets.push(&args[i + 1][..]);
            i += 1;
        } else {
            bail!(RedisError::SyntaxError);
        }
        i += 1;
    }
    Ok(options)
}

/// `s` up to its first NUL, as C's string functions read it.
fn c_str(s: &[u8]) -> &[u8] {
    s.split(|&b| b == 0).next().unwrap_or_default()
}

/// What a pattern found for an element.
enum Found<'a> {
    /// The element itself, for the pattern `#`.
    Element(&'a str),
    /// The string at the key the pattern named.
    Stored(Arc<[u8]>),
}

impl Found<'_> {
    fn bytes(&self) -> &[u8] {
        match self {
            Found::Element(element) => element.as_bytes(),
            Found::Stored(value) => value,
        }
    }
}

/// The value `pattern` names for `element`, as Redis' `lookupKeyByPattern`:
/// `#` is the element itself; otherwise the first `*` is replaced by it to
/// name a key that must hold a string. A pattern with no `*` names nothing.
/// A `->field` after the `*` reads a hash field; as the store holds no
/// hashes yet, the key is looked up, which drops it if it has expired, but
/// nothing is found.
fn lookup<'a>(store: &Store, pattern: &[u8], element: &'a str) -> Option<Found<'a>> {
    let spat = c_str(pattern);
    if spat == b"#" {
        return Some(Found::Element(element));
    }
    let star = spat.iter().position(|&b| b == b'*')?;
    let field = spat[star + 1..]
        .windows(2)
        .position(|pair| pair == b"->")
        .map(|at| star + 1 + at)
        .filter(|&at| at + 2 < spat.len());
    // As Redis, the field runs to the end of the pattern, past any NUL.
    let postfix_end = field.unwrap_or(pattern.len());
    let mut key = Vec::with_capacity(pattern.len() + element.len());
    key.extend_from_slice(&pattern[..star]);
    key.extend_from_slice(element.as_bytes());
    key.extend_from_slice(&pattern[star + 1..postfix_end]);
    // The store's keys are UTF-8, so no other key exists.
    let key = std::str::from_utf8(&key).ok()?;
    let value = store.sort_lookup(key);
    if field.is_some() {
        return None;
    }
    value.map(Found::Stored)
}

/// A number as Redis' `string2d` reads it: all of `s`, with no leading
/// space, as `strtod` does, which also reads hexadecimal; NaN, overflow,
/// and underflow to zero are rejected.
fn string2d(s: &[u8]) -> Option<f64> {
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

/// The sort key of an element.
enum Weight<'a> {
    /// Its score, for a numeric sort.
    Score(f64),
    /// What `BY` found, for `ALPHA` with `BY`; nothing sorts first. A
    /// stored string is shared, not copied, as Redis shares a weight held
    /// as a raw string, so a small `LIMIT` does not pay for a copy of
    /// each.
    By(Option<Found<'a>>),
    /// The element itself, for `ALPHA` alone.
    Element,
}

/// The weight of each of `elements`, as Redis' `sortCommandGeneric` loads
/// them before sorting.
///
/// # Errors
/// Returns an error if a numeric sort finds a weight that is not a number.
fn weights<'a>(
    store: &Store,
    options: &SortOptions,
    elements: &[&'a str],
) -> Result<Vec<Weight<'a>>> {
    let mut conversion_error = false;
    let weights = elements
        .iter()
        .map(|element| {
            let found = match options.by {
                Some(by) => match lookup(store, by, element) {
                    Some(found) => Some(found),
                    None if options.alpha => return Weight::By(None),
                    None => return Weight::Score(0.0),
                },
                None => None,
            };
            if options.alpha {
                return match found {
                    Some(found) => Weight::By(Some(found)),
                    None => Weight::Element,
                };
            }
            let bytes = found.as_ref().map_or(element.as_bytes(), Found::bytes);
            Weight::Score(string2d(bytes).unwrap_or_else(|| {
                conversion_error = true;
                0.0
            }))
        })
        .collect();
    if conversion_error {
        bail!("ERR One or more scores can't be converted into double");
    }
    Ok(weights)
}

/// The range of `len` elements that `LIMIT` selects, as Redis clamps it.
fn limit_range(limit: Option<(i64, i64)>, len: usize) -> std::ops::Range<usize> {
    let (limit_start, limit_count) = limit.unwrap_or((0, -1));
    let len = i64::try_from(len).unwrap_or(i64::MAX);
    let mut start = limit_start.clamp(0, len);
    let count = limit_count.clamp(-1, len);
    let mut end = if count < 0 {
        len - 1
    } else {
        start + count - 1
    };
    if start >= len {
        start = len - 1;
        end = len - 2;
    }
    end = end.min(len - 1);
    if end < start {
        return 0..0;
    }
    // Both are now within `0..len`.
    usize::try_from(start).unwrap_or_default()..usize::try_from(end + 1).unwrap_or_default()
}

/// The elements of `elements` that `LIMIT` selects once sorted by their
/// weights, still borrowed, so only those are copied for the reply, as Redis' `sortCompare`: ties of scores fall back to the
/// elements' bytes, and `DESC` reverses the whole order. `ALPHA` compares
/// bytes; Redis does too with `STORE`, but otherwise uses `strcoll`, which
/// orders the same only in the C locale.
fn sort<'a>(store: &Store, options: &SortOptions, elements: &[&'a str]) -> Result<Vec<&'a str>> {
    let range = limit_range(options.limit, elements.len());
    let weights = weights(store, options, elements)?;
    let mut order: Vec<usize> = (0..elements.len()).collect();
    order.sort_by(|&a, &b| {
        let by_element = || elements[a].as_bytes().cmp(elements[b].as_bytes());
        let cmp = match (&weights[a], &weights[b]) {
            (Weight::Score(x), Weight::Score(y)) => x
                .partial_cmp(y)
                .unwrap_or(Ordering::Equal)
                .then_with(by_element),
            // Equal `BY` values keep no order, as in Redis.
            (Weight::By(x), Weight::By(y)) => x
                .as_ref()
                .map(Found::bytes)
                .cmp(&y.as_ref().map(Found::bytes)),
            _ => by_element(),
        };
        if options.desc {
            cmp.reverse()
        } else {
            cmp
        }
    });
    Ok(order[range].iter().map(|&i| elements[i]).collect())
}

/// The reply of `SORT`, and whether it changed the store, which only
/// `STORE` does.
pub(super) struct Sorted {
    pub reply: Value,
    pub dirty: bool,
}

// SORT key [BY pattern] [LIMIT offset count] [GET pattern [GET pattern ...]]
//   [ASC | DESC] [ALPHA] [STORE destination]
// SORT_RO key [BY pattern] [LIMIT offset count] [GET pattern ...]
//   [ASC | DESC] [ALPHA]
pub(super) fn handle_sort(store: &Store, args: &[Bytes], readonly: bool) -> Result<Sorted> {
    args.min_len(1)?;
    let key = args.bulk(0)?;
    let options = sort_options(&args[1..], readonly)?;
    // A `BY` with no `*` names no key, so there is nothing to sort by.
    let dontsort = options.by.is_some_and(|by| !c_str(by).contains(&b'*'));
    let source = store.sort_source(key)?;
    let mut elements = source.as_ref().map_or_default(SortSource::elements);

    if dontsort {
        // Lists and sorted sets keep their order, reversed by `DESC`.
        if options.desc {
            elements.reverse();
        }
        let range = limit_range(options.limit, elements.len());
        elements.truncate(range.end);
        elements.drain(..range.start);
    } else {
        elements = sort(store, &options, &elements)?;
    }

    let Some(destination) = options.store else {
        let mut reply = Vec::with_capacity(elements.len() * options.gets.len().max(1));
        for element in &elements {
            if options.gets.is_empty() {
                reply.push(Value::Bulk((*element).to_owned()));
            }
            for get in &options.gets {
                reply.push(match lookup(store, get, element) {
                    Some(found) => Value::BufBulk(found.bytes().to_vec()),
                    None => Value::Null,
                });
            }
        }
        return Ok(Sorted {
            reply: Value::Array(reply),
            dirty: false,
        });
    };

    let stored = if options.gets.is_empty() {
        elements.iter().map(|&element| element.to_owned()).collect()
    } else {
        let mut stored = Vec::with_capacity(elements.len() * options.gets.len());
        for element in &elements {
            for get in &options.gets {
                let value = match lookup(store, get, element) {
                    Some(Found::Element(element)) => element.to_owned(),
                    Some(Found::Stored(value)) => match std::str::from_utf8(&value) {
                        Ok(value) => value.to_owned(),
                        // Lists hold UTF-8 strings only.
                        Err(_) => bail!("ERR SORT STORE value is not valid UTF-8"),
                    },
                    None => String::new(),
                };
                stored.push(value);
            }
        }
        stored
    };
    // Let go of the sorted key before it may be replaced, so the store,
    // not this, drops its value, freeing a large one in the background.
    drop(elements);
    drop(source);
    let len = i64::try_from(stored.len()).unwrap_or(i64::MAX);
    let dirty = if stored.is_empty() {
        store.del(&[destination]) > 0
    } else {
        store.sort_store(destination, stored);
        true
    };
    Ok(Sorted {
        reply: Value::Integer(len),
        dirty,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `ALPHA` weights `BY` finds are the store's strings, shared rather
    /// than copied, as Redis shares the weight objects: the same
    /// allocation, so loading them costs no copy of each.
    #[test]
    fn alpha_by_weights_share_the_stored_strings() {
        let dbs = crate::data::Databases::default();
        let store = dbs.db(0);
        let value: Arc<[u8]> = Arc::from(&b"a weight of many bytes"[..]);
        store.set("w_x", Arc::clone(&value), None);
        let elements = ["x", "y"];
        let options = SortOptions {
            alpha: true,
            by: Some(b"w_*"),
            ..SortOptions::default()
        };
        let weights = weights(store, &options, &elements).unwrap();
        let Weight::By(Some(Found::Stored(shared))) = &weights[0] else {
            panic!("x has no stored weight");
        };
        assert!(Arc::ptr_eq(shared, &value));
        assert!(matches!(weights[1], Weight::By(None)));
    }

    /// Sorting borrows the elements of the list or sorted set in place,
    /// as Redis sorts its elements' shared objects: what `LIMIT` selects
    /// is the stored strings themselves, so no element is copied before
    /// the reply copies those.
    #[test]
    fn sorting_borrows_the_stored_elements() {
        let dbs = crate::data::Databases::default();
        let store = dbs.db(0);
        store.rpush("l", &["3", "1", "2"]).unwrap();
        store
            .zadd("z", &[(3.0, "c"), (1.0, "a"), (2.0, "b")])
            .unwrap();
        // The greatest element: "3" is first in the list, "c" last in the
        // sorted set.
        for (key, alpha, greatest) in [("l", false, 0), ("z", true, 2)] {
            let source = store.sort_source(key).unwrap().unwrap();
            let elements = source.elements();
            let options = SortOptions {
                alpha,
                limit: Some((0, 1)),
                desc: true,
                ..SortOptions::default()
            };
            let sorted = sort(store, &options, &elements).unwrap();
            assert_eq!(sorted.len(), 1, "{key}");
            // A second, independent read of the source yields the same
            // bytes: copies would sit at a new address each time.
            let stored = source.elements()[greatest];
            assert!(std::ptr::eq(sorted[0], stored), "{key}");
            if let SortSource::List(list) = &source {
                let stored = list.iter().next().unwrap();
                assert!(std::ptr::eq(sorted[0], stored.as_str()));
            }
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

    #[test]
    fn limit_range_clamps_as_redis() {
        assert_eq!(limit_range(None, 5), 0..5);
        assert_eq!(limit_range(Some((1, 2)), 5), 1..3);
        assert_eq!(limit_range(Some((-3, 2)), 5), 0..2);
        assert_eq!(limit_range(Some((3, -1)), 5), 3..5);
        assert_eq!(limit_range(Some((5, 1)), 5), 0..0);
        assert_eq!(limit_range(Some((0, 0)), 5), 0..0);
        assert_eq!(limit_range(Some((2, 100)), 5), 2..5);
        assert_eq!(limit_range(None, 0), 0..0);
    }
}
