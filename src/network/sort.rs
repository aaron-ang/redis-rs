//! `SORT` and `SORT_RO`, as Redis' `sortCommandGeneric`.

use std::cmp::Ordering;
use std::sync::Arc;

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::data::{Element, SortSource, Store};
use crate::network::resp::Value;
use crate::types::RedisError;

use super::args::{self, Args};
use super::dump;

/// What `SORT` parsed after the key.
#[derive(Default)]
struct SortOptions<'a> {
    desc: bool,
    alpha: bool,
    limit: Option<(i64, i64)>,
    by: Option<&'a [u8]>,
    gets: Vec<&'a [u8]>,
    store: Option<&'a [u8]>,
}

/// Parse the options as Redis does: in any order, the last of each
/// winning, with `STORE` a syntax error for `SORT_RO`.
fn sort_options(args: &[Bytes], readonly: bool) -> Result<SortOptions<'_>> {
    let mut options = SortOptions::default();
    let mut i = 0;
    while i < args.len() {
        let word = &args[i][..];
        let left = args.len() - i - 1;
        if args::is_option(word, b"asc") {
            options.desc = false;
        } else if args::is_option(word, b"desc") {
            options.desc = true;
        } else if args::is_option(word, b"alpha") {
            options.alpha = true;
        } else if args::is_option(word, b"limit") && left >= 2 {
            options.limit = Some((dump::parse_ll(&args[i + 1])?, dump::parse_ll(&args[i + 2])?));
            i += 2;
        } else if !readonly && args::is_option(word, b"store") && left >= 1 {
            options.store = Some(args.key(i + 1)?);
            i += 1;
        } else if args::is_option(word, b"by") && left >= 1 {
            options.by = Some(&args[i + 1][..]);
            i += 1;
        } else if args::is_option(word, b"get") && left >= 1 {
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
    Element(&'a [u8]),
    /// The string at the key the pattern named.
    Stored(Arc<[u8]>),
}

impl Found<'_> {
    fn bytes(&self) -> &[u8] {
        match self {
            Found::Element(element) => element,
            Found::Stored(value) => value,
        }
    }

    /// The bytes found, as a list element: a string found is shared, not
    /// copied.
    fn into_element(self) -> Element {
        match self {
            Found::Element(element) => Element::from(element),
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
fn lookup<'a>(store: &Store, pattern: &[u8], element: &'a [u8]) -> Option<Found<'a>> {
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
    key.extend_from_slice(element);
    key.extend_from_slice(&pattern[star + 1..postfix_end]);
    let value = store.sort_lookup(&key);
    if field.is_some() {
        return None;
    }
    value.map(Found::Stored)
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
    elements: &[&'a [u8]],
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
            let bytes = found.as_ref().map_or(*element, Found::bytes);
            Weight::Score(args::string2d(bytes).unwrap_or_else(|| {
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
fn sort<'a>(store: &Store, options: &SortOptions, elements: &[&'a [u8]]) -> Result<Vec<&'a [u8]>> {
    let range = limit_range(options.limit, elements.len());
    let weights = weights(store, options, elements)?;
    let mut order: Vec<usize> = (0..elements.len()).collect();
    order.sort_by(|&a, &b| {
        let by_element = || elements[a].cmp(elements[b]);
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
    let key = args.key(0)?;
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
                reply.push(Value::BufBulk(element.to_vec()));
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

    let stored: Vec<Element> = if options.gets.is_empty() {
        elements
            .iter()
            .map(|&element| Element::from(element))
            .collect()
    } else {
        let mut stored = Vec::with_capacity(elements.len() * options.gets.len());
        for element in &elements {
            for get in &options.gets {
                stored.push(match lookup(store, get, element) {
                    Some(found) => found.into_element(),
                    None => Element::from(&b""[..]),
                });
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
        // TODO(#12): when the destination has expired but is still stored, `del` counts it as an
        // expiry and propagates a `DEL`, and this `STORE` is not propagated. Redis counts the
        // delete as a change and propagates the command. Replicas end the same; the stats and the
        // change count differ.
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
    use crate::data::Databases;

    use super::*;

    /// `ALPHA` weights `BY` finds are the store's strings, shared rather
    /// than copied, as Redis shares the weight objects: the same
    /// allocation, so loading them costs no copy of each.
    #[test]
    fn alpha_by_weights_share_the_stored_strings() {
        let dbs = Databases::default();
        let store = dbs.db(0);
        let value: Arc<[u8]> = Arc::from(&b"a weight of many bytes"[..]);
        store.set(b"w_x", Arc::clone(&value), None);
        let elements: [&[u8]; 2] = [b"x", b"y"];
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
        let dbs = Databases::default();
        let store = dbs.db(0);
        store.rpush(b"l", &["3", "1", "2"]).unwrap();
        store
            .zadd(b"z", &[(3.0, &b"c"[..]), (1.0, b"a"), (2.0, b"b")])
            .unwrap();
        // The greatest element: "3" is first in the list, "c" last in the
        // sorted set.
        for (key, alpha, greatest) in [("l", false, 0), ("z", true, 2)] {
            let source = store.sort_source(key.as_bytes()).unwrap().unwrap();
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
                assert!(std::ptr::eq(sorted[0], stored));
            }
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
