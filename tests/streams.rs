mod common;

use common::{array, bulk, err, ok, Client, Value};

const MAX: &str = "18446744073709551615";

async fn xadd(c: &mut Client, id: &str) -> Value {
    c.call(&["XADD", "k", id, "f", "v"]).await
}

#[tokio::test]
async fn xadd_after_the_largest_sequence_number_matches_redis() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let top_item =
        err("ERR The ID specified in XADD is equal or smaller than the target stream top item");
    let exhausted =
        err("ERR The stream has exhausted the last possible ID, unable to add more items");

    // `ms-*` stays in its millisecond, which has no sequence number left.
    let top = format!("5-{MAX}");
    assert_eq!(xadd(&mut c, &top).await, bulk(&top));
    assert_eq!(xadd(&mut c, "5-*").await, top_item);

    // `*` with the clock behind the last ID moves to the next millisecond.
    let future = format!("9999999999999-{MAX}");
    assert_eq!(xadd(&mut c, &future).await, bulk(&future));
    assert_eq!(xadd(&mut c, "*").await, bulk("10000000000000-0"));

    // After the largest ID, every XADD is refused, `0-0` with its own error.
    let max = format!("{MAX}-{MAX}");
    assert_eq!(xadd(&mut c, &max).await, bulk(&max));
    assert_eq!(xadd(&mut c, "*").await, exhausted);
    assert_eq!(xadd(&mut c, &format!("{MAX}-*")).await, exhausted);
    assert_eq!(
        xadd(&mut c, "0-0").await,
        err("ERR The ID specified in XADD must be greater than 0-0")
    );
    c.finish().await;
}

const INVALID_ID: &str = "ERR Invalid stream ID specified as stream command argument";
const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

/// The reply listing the entries with `ids`, each holding `f` = `v`.
fn entries(ids: &[&str]) -> Value {
    array(
        ids.iter()
            .map(|id| array(vec![bulk(id), array(vec![bulk("f"), bulk("v")])]))
            .collect(),
    )
}

#[tokio::test]
async fn xadd_checks_the_id_before_the_key_type() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "s", "str"]).await, ok());
    let zero = err("ERR The ID specified in XADD must be greater than 0-0");
    for (id, reply) in [
        ("0-0", zero.clone()),
        ("0", zero),
        ("abc", err(INVALID_ID)),
        ("-", err(INVALID_ID)),
        ("1-1", err(WRONGTYPE)),
    ] {
        assert_eq!(c.call(&["XADD", "s", id, "f", "v"]).await, reply, "{id}");
    }
    // The ID is checked before fields pair up, and they before `0-0`.
    let arity = err("ERR wrong number of arguments for 'xadd' command");
    assert_eq!(
        c.call(&["XADD", "s", "abc", "f", "v", "x"]).await,
        err(INVALID_ID)
    );
    assert_eq!(c.call(&["XADD", "s", "0-0", "f", "v", "x"]).await, arity);
    // A millisecond alone means sequence number 0.
    assert_eq!(xadd(&mut c, "5").await, bulk("5-0"));
    c.finish().await;
}

#[tokio::test]
async fn xrange_bounds_match_redis() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for id in ["5-0", "5-1", "5-2", "6-0"] {
        assert_eq!(xadd(&mut c, id).await, bulk(id));
    }
    let range = |start: &'static str, end: &'static str| ["XRANGE", "k", start, end];
    let cases = [
        // An end with no sequence number covers its whole millisecond.
        (range("-", "5"), entries(&["5-0", "5-1", "5-2"])),
        (range("5", "5"), entries(&["5-0", "5-1", "5-2"])),
        // Exclusive bounds.
        (range("(5-1", "+"), entries(&["5-2", "6-0"])),
        (range("-", "(6-0"), entries(&["5-0", "5-1", "5-2"])),
        (range("(5", "+"), entries(&["5-1", "5-2", "6-0"])),
        (range("-", "(5-1"), entries(&["5-0"])),
        (range("(5-2", "(6-0"), entries(&[])),
        // An empty range, or a missing key, is an empty array.
        (range("7", "+"), entries(&[])),
        (["XRANGE", "missing", "-", "+"], entries(&[])),
        // Errors, checked before the key is looked up, start bound first.
        (["XRANGE", "missing", "(-", "+"], err(INVALID_ID)),
        (range("abc", "+"), err(INVALID_ID)),
        (range("(", "+"), err(INVALID_ID)),
        (range("-", "(+"), err(INVALID_ID)),
        (
            range("(18446744073709551615-18446744073709551615", "abc"),
            err("ERR invalid start ID for the interval"),
        ),
        (range("abc", "(0-0"), err(INVALID_ID)),
        (
            range("-", "(0-0"),
            err("ERR invalid end ID for the interval"),
        ),
    ];
    for (cmd, reply) in cases {
        assert_eq!(c.call(&cmd).await, reply, "{cmd:?}");
    }
    assert_eq!(c.call(&["SET", "s", "str"]).await, ok());
    assert_eq!(c.call(&["XRANGE", "s", "abc", "+"]).await, err(INVALID_ID));
    assert_eq!(c.call(&["XRANGE", "s", "-", "+"]).await, err(WRONGTYPE));
    c.finish().await;
}

#[tokio::test]
async fn xrevrange_returns_the_range_newest_first() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for id in ["5-0", "5-1", "5-2", "6-0"] {
        assert_eq!(xadd(&mut c, id).await, bulk(id));
    }
    let range = |end: &'static str, start: &'static str| ["XREVRANGE", "k", end, start];
    let cases = [
        (range("+", "-"), entries(&["6-0", "5-2", "5-1", "5-0"])),
        (range("5", "-"), entries(&["5-2", "5-1", "5-0"])),
        // `(6` is `(6-18446744073709551615` as an end, so it keeps `6-0`.
        (range("(6", "(5-0"), entries(&["6-0", "5-2", "5-1"])),
        (range("(6-0", "(5-0"), entries(&["5-2", "5-1"])),
        (range("-", "+"), entries(&[])),
        (["XREVRANGE", "missing", "+", "-"], entries(&[])),
        // The start, the last argument, is checked first.
        (range("abc", "(0-0"), err(INVALID_ID)),
        (range("(0-0", "abc"), err(INVALID_ID)),
        (
            range("(0-0", "-"),
            err("ERR invalid end ID for the interval"),
        ),
        (
            range("+", "(18446744073709551615-18446744073709551615"),
            err("ERR invalid start ID for the interval"),
        ),
    ];
    for (cmd, reply) in cases {
        assert_eq!(c.call(&cmd).await, reply, "{cmd:?}");
    }
    c.finish().await;
}

#[tokio::test]
async fn xread_ids_parse_strictly() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for id in ["5-0", "5-1", "6-0"] {
        assert_eq!(xadd(&mut c, id).await, bulk(id));
    }
    let read = |id: &'static str| ["XREAD", "STREAMS", "k", id];
    let from = |ids: &[&str]| array(vec![array(vec![bulk("k"), entries(ids)])]);
    // A millisecond alone means sequence number 0, the ID to read after.
    assert_eq!(c.call(&read("5")).await, from(&["5-1", "6-0"]));
    assert_eq!(c.call(&read("5-1")).await, from(&["6-0"]));
    for id in ["-", "(5", "5-*", "abc"] {
        assert_eq!(c.call(&read(id)).await, err(INVALID_ID), "{id}");
    }
    // Key by key, the key's type is checked before its ID.
    assert_eq!(c.call(&["SET", "s", "str"]).await, ok());
    let two = |k1: &'static str, k2: &'static str, id1: &'static str, id2: &'static str| {
        ["XREAD", "STREAMS", k1, k2, id1, id2]
    };
    assert_eq!(c.call(&two("s", "k", "abc", "0")).await, err(WRONGTYPE));
    assert_eq!(c.call(&two("k", "s", "abc", "0")).await, err(INVALID_ID));
    assert_eq!(c.call(&two("k", "s", "0", "abc")).await, err(WRONGTYPE));
    c.finish().await;
}
