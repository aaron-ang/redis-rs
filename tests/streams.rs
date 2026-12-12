mod common;

use common::{array, bulk, err, int, ok, simple, Client, Value};

const MAX: &str = "18446744073709551615";
const I64_MAX: &str = "9223372036854775807";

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

/// As in Redis, `XREAD` names an odd list of keys and IDs as unbalanced, a
/// `STREAMS` with nothing after it as a syntax error, and a bad `BLOCK`
/// timeout as Redis does, before it reads anything.
#[tokio::test]
async fn xread_rejects_unbalanced_streams_and_bad_timeouts() {
    const UNBALANCED: &str = "ERR Unbalanced 'xread' list of streams: \
        for each stream key an ID, '+', or '$' must be specified.";
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for (cmd, reply) in [
        (
            &["XREAD", "STREAMS", "k"][..],
            "ERR wrong number of arguments for 'xread' command",
        ),
        (&["XREAD", "STREAMS", "k", "j", "0"], UNBALANCED),
        (
            &["XREAD", "BLOCK", "10", "STREAMS", "k", "j", "0"],
            UNBALANCED,
        ),
        (&["XREAD", "BLOCK", "0", "STREAMS"], "ERR syntax error"),
        (
            &["XREAD", "BLOCK", "abc", "STREAMS", "k"],
            "ERR timeout is not an integer or out of range",
        ),
        (
            &["XREAD", "BLOCK", "05", "STREAMS", "k", "0"],
            "ERR timeout is not an integer or out of range",
        ),
        (
            &["XREAD", "BLOCK", "-1", "STREAMS", "k", "0"],
            "ERR timeout is negative",
        ),
        (
            &["XREAD", "BLOCK", "9223372036854775807", "STREAMS", "k", "0"],
            "ERR timeout is out of range",
        ),
        (
            &["XREAD", "BLOCK", "9223372036854775808", "STREAMS", "k", "0"],
            "ERR timeout is not an integer or out of range",
        ),
    ] {
        assert_eq!(c.call(cmd).await, err(reply), "{cmd:?}");
    }
    let block = ["XREAD", "BLOCK", "1", "STREAMS", "k", "0"];
    assert_eq!(c.call(&block).await, Value::NullArray);
    c.finish().await;
}

#[tokio::test]
async fn xread_plus_reads_the_newest_entry() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let read = |key: &'static str| ["XREAD", "STREAMS", key, "+"];
    let from = |key: &str, ids: &[&str]| array(vec![array(vec![bulk(key), entries(ids)])]);
    // A missing stream has no newest entry, so `+` reads nothing.
    assert_eq!(c.call(&read("k")).await, Value::NullArray);
    for id in ["5-0", "5-1", "6-0"] {
        assert_eq!(xadd(&mut c, id).await, bulk(id));
    }
    assert_eq!(c.call(&read("k")).await, from("k", &["6-0"]));
    // A stream trimmed empty has no newest entry either.
    assert_eq!(
        c.call(&["XADD", "t", "MINID", "9", "1-0", "f", "v"]).await,
        bulk("1-0")
    );
    assert_eq!(c.call(&read("t")).await, Value::NullArray);

    // With BLOCK, `+` on a stream with entries answers at once, and on an
    // empty one waits for the next entry, as `0` does.
    let block = |key: &'static str| ["XREAD", "BLOCK", "0", "STREAMS", key, "+"];
    assert_eq!(c.call(&block("k")).await, from("k", &["6-0"]));
    c.send(&block("t")).await;
    let mut writer = Client::connect(port).await;
    assert_eq!(
        writer.call(&["XADD", "t", "2-0", "f", "v"]).await,
        bulk("2-0")
    );
    assert_eq!(c.reply().await, from("t", &["2-0"]));
    c.finish().await;
}

#[tokio::test]
async fn xrange_count_limits_the_reply_as_in_redis() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for id in ["1-0", "2-0", "3-0"] {
        assert_eq!(xadd(&mut c, id).await, bulk(id));
    }
    let not_integer = err("ERR value is not an integer or out of range");
    let cases: [(&[&str], Value); 10] = [
        (
            &["XRANGE", "k", "-", "+", "COUNT", "2"],
            entries(&["1-0", "2-0"]),
        ),
        (
            &["XREVRANGE", "k", "+", "-", "count", "2"],
            entries(&["3-0", "2-0"]),
        ),
        (
            &["XRANGE", "k", "-", "+", "COUNT", "5"],
            entries(&["1-0", "2-0", "3-0"]),
        ),
        // The last COUNT counts; a negative one is 0, a null array.
        (
            &["XRANGE", "k", "-", "+", "COUNT", "1", "COUNT", "3"],
            entries(&["1-0", "2-0", "3-0"]),
        ),
        (&["XRANGE", "k", "-", "+", "COUNT", "0"], Value::NullArray),
        (
            &["XREVRANGE", "k", "+", "-", "COUNT", "-5"],
            Value::NullArray,
        ),
        // A missing key is an empty array even so.
        (&["XRANGE", "m", "-", "+", "COUNT", "0"], array(vec![])),
        (&["XRANGE", "k", "-", "+", "COUNT", "x"], not_integer),
        (&["XRANGE", "k", "-", "+", "COUNT"], err("ERR syntax error")),
        // The range is checked before COUNT.
        (&["XRANGE", "k", "abc", "+", "COUNT", "x"], err(INVALID_ID)),
    ];
    for (cmd, reply) in cases {
        assert_eq!(c.call(cmd).await, reply, "{cmd:?}");
    }
    assert_eq!(c.call(&["SET", "s", "v"]).await, ok());
    assert_eq!(
        c.call(&["XRANGE", "s", "-", "+", "COUNT", "0"]).await,
        err(WRONGTYPE)
    );
    c.finish().await;
}

#[tokio::test]
async fn xadd_takes_its_options() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    // NOMKSTREAM leaves a missing stream missing, and replies null.
    assert_eq!(
        c.call(&["XADD", "k", "NOMKSTREAM", "1-0", "f", "v"]).await,
        Value::Null
    );
    assert_eq!(c.call(&["TYPE", "k"]).await, simple("none"));
    for id in ["1-0", "2-0", "3-0"] {
        assert_eq!(xadd(&mut c, id).await, bulk(id));
    }
    let cmd = ["XADD", "k", "nomkstream", "MAXLEN", "=", "2", "4", "f", "v"];
    assert_eq!(c.call(&cmd).await, bulk("4-0"));
    let all = ["XRANGE", "k", "-", "+"];
    assert_eq!(c.call(&all).await, entries(&["3-0", "4-0"]));
    let cmd = ["XADD", "k", "DELREF", "MINID", "4-0", "5-0", "f", "v"];
    assert_eq!(c.call(&cmd).await, bulk("5-0"));
    assert_eq!(c.call(&all).await, entries(&["4-0", "5-0"]));
    // `~` removes only whole chunks, here the only one, which holds
    // more entries than the stream may lose.
    let cmd = [
        "XADD", "k", "MAXLEN", "~", "1", "LIMIT", "10", "6-0", "f", "v",
    ];
    assert_eq!(c.call(&cmd).await, bulk("6-0"));
    assert_eq!(c.call(&all).await, entries(&["4-0", "5-0", "6-0"]));
    // MAXLEN 0 empties a stream it creates, which stays.
    let cmd = ["XADD", "e", "MAXLEN", "0", "1-0", "f", "v"];
    assert_eq!(c.call(&cmd).await, bulk("1-0"));
    assert_eq!(c.call(&["TYPE", "e"]).await, simple("stream"));

    let errors: [(&[&str], &str); 6] = [
        (
            &["XADD", "k", "MAXLEN", "-1", "*", "f", "v"],
            "ERR The MAXLEN argument must be >= 0.",
        ),
        (
            &["XADD", "k", "MAXLEN", "~", "*", "f", "v"],
            "ERR value is not an integer or out of range",
        ),
        (
            &["XADD", "k", "LIMIT", "5", "*", "f", "v"],
            "ERR syntax error, LIMIT cannot be used without specifying a trimming strategy",
        ),
        (
            &["XADD", "k", "MAXLEN", "1", "LIMIT", "5", "*", "f", "v"],
            "ERR syntax error, LIMIT cannot be used without the special ~ option",
        ),
        // A second reference option is read as the ID.
        (
            &["XADD", "k", "KEEPREF", "ACKED", "*", "f", "v"],
            INVALID_ID,
        ),
        (
            &["XADD", "k", "MAXLEN", "1", "MINID", "1", "*", "f", "v"],
            "ERR syntax error, MAXLEN and MINID options at the same time are not compatible",
        ),
    ];
    for (cmd, reply) in errors {
        assert_eq!(c.call(cmd).await, err(reply), "{cmd:?}");
    }
    // Options that leave no ID or fields fail on the argument count.
    let reply = c.call(&["XADD", "k", "MAXLEN", "1", "NOMKSTREAM"]).await;
    assert!(reply.is_error(), "{reply:?}");
    assert_eq!(c.call(&all).await, entries(&["4-0", "5-0", "6-0"]));
    // `0-0` is refused before the key is looked up, NOMKSTREAM or not.
    assert_eq!(c.call(&["SET", "s", "v"]).await, ok());
    assert_eq!(
        c.call(&["XADD", "s", "NOMKSTREAM", "0-0", "f", "v"]).await,
        err("ERR The ID specified in XADD must be greater than 0-0")
    );
    assert_eq!(
        c.call(&["XADD", "s", "NOMKSTREAM", "1-0", "f", "v"]).await,
        err(WRONGTYPE)
    );
    c.finish().await;
}

#[tokio::test]
async fn xtrim_trims_and_returns_how_many_it_removed() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["XTRIM", "k", "MAXLEN", "1"]).await, int(0));
    for id in ["1-0", "2-0", "3-0", "4-0"] {
        assert_eq!(xadd(&mut c, id).await, bulk(id));
    }
    for (cmd, removed) in [
        (&["XTRIM", "k", "MAXLEN", "=", "3"][..], 1),
        (&["XTRIM", "k", "minid", "3"], 1),
        (&["XTRIM", "k", "MAXLEN", "~", "1"], 0),
        // Without consumer groups, ACKED may remove any entry.
        (&["XTRIM", "k", "ACKED", "MAXLEN", "~", "1"], 1),
    ] {
        assert_eq!(c.call(cmd).await, int(removed), "{cmd:?}");
    }
    assert_eq!(c.call(&["XRANGE", "k", "-", "+"]).await, entries(&["4-0"]));
    for (cmd, reply) in [
        (
            &["XTRIM", "k", "LIMIT", "0"][..],
            "ERR syntax error, XTRIM must be called with a trimming strategy",
        ),
        (
            &["XTRIM", "k", "NOMKSTREAM", "MAXLEN", "1"],
            "ERR syntax error",
        ),
        (&["XTRIM", "k", "MAXLEN", "1", "extra"], "ERR syntax error"),
        (
            &["XTRIM", "k", "MAXLEN"],
            "ERR wrong number of arguments for 'xtrim' command",
        ),
    ] {
        assert_eq!(c.call(cmd).await, err(reply), "{cmd:?}");
    }
    assert_eq!(c.call(&["SET", "s", "v"]).await, ok());
    assert_eq!(c.call(&["XTRIM", "s", "MAXLEN", "1"]).await, err(WRONGTYPE));
    c.finish().await;
}

#[tokio::test]
async fn xread_count_limits_each_stream_as_in_redis() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for id in ["1-0", "2-0", "3-0"] {
        assert_eq!(xadd(&mut c, id).await, bulk(id));
    }
    assert_eq!(c.call(&["XADD", "j", "1-0", "f", "v"]).await, bulk("1-0"));
    let from = |key: &str, ids: &[&str]| array(vec![bulk(key), entries(ids)]);
    let not_integer = err("ERR value is not an integer or out of range");
    let all = array(vec![from("k", &["1-0", "2-0", "3-0"])]);
    let cases: [(&[&str], Value); 16] = [
        (
            &["XREAD", "COUNT", "2", "STREAMS", "k", "0"],
            array(vec![from("k", &["1-0", "2-0"])]),
        ),
        // A count below 1 is no limit.
        (&["XREAD", "COUNT", "0", "STREAMS", "k", "0"], all.clone()),
        (&["XREAD", "count", "-5", "STREAMS", "k", "0"], all),
        // The count applies to each stream, and to each start of a key
        // named twice.
        (
            &[
                "XREAD", "COUNT", "1", "STREAMS", "k", "j", "k", "0", "0", "1-0",
            ],
            array(vec![
                from("k", &["1-0"]),
                from("j", &["1-0"]),
                from("k", &["2-0"]),
            ]),
        ),
        (
            &["XREAD", "COUNT", "2", "STREAMS", "k", "+"],
            array(vec![from("k", &["3-0"])]),
        ),
        // The last of a repeated option counts, and the options come in
        // any order before STREAMS.
        (
            &["XREAD", "COUNT", "1", "COUNT", "2", "STREAMS", "k", "0"],
            array(vec![from("k", &["1-0", "2-0"])]),
        ),
        (
            &["XREAD", "BLOCK", "10", "COUNT", "1", "STREAMS", "k", "0"],
            array(vec![from("k", &["1-0"])]),
        ),
        (
            &["XREAD", "COUNT", "1", "BLOCK", "10", "STREAMS", "k", "0"],
            array(vec![from("k", &["1-0"])]),
        ),
        // After STREAMS, COUNT is a key and its count an ID.
        (
            &["XREAD", "STREAMS", "k", "0", "COUNT", "1"],
            err(INVALID_ID),
        ),
        // A missing count takes the next word as the count.
        (
            &["XREAD", "COUNT", "STREAMS", "k", "0"],
            not_integer.clone(),
        ),
        (
            &["XREAD", "COUNT", "1.5", "STREAMS", "k", "0"],
            not_integer.clone(),
        ),
        (
            &[
                "XREAD",
                "COUNT",
                "99999999999999999999",
                "STREAMS",
                "k",
                "0",
            ],
            not_integer.clone(),
        ),
        // Options are checked in argument order.
        (
            &["XREAD", "COUNT", "x", "BLOCK", "y", "STREAMS", "k", "0"],
            not_integer,
        ),
        (
            &["XREAD", "BLOCK", "y", "COUNT", "x", "STREAMS", "k", "0"],
            err("ERR timeout is not an integer or out of range"),
        ),
        // An option with nothing after it is an unknown word.
        (&["XREAD", "COUNT", "1", "BLOCK"], err("ERR syntax error")),
        (&["XREAD", "COUNT", "1", "STREAMS"], err("ERR syntax error")),
    ];
    for (cmd, reply) in cases {
        assert_eq!(c.call(cmd).await, reply, "{cmd:?}");
    }
    // Bytes that are not UTF-8 are not an integer either.
    for (option, reply) in [
        ("COUNT", "ERR value is not an integer or out of range"),
        ("BLOCK", "ERR timeout is not an integer or out of range"),
    ] {
        let mut cmd = format!("*6\r\n$5\r\nXREAD\r\n$5\r\n{option}\r\n$1\r\n").into_bytes();
        cmd.extend_from_slice(b"\xff\r\n$7\r\nSTREAMS\r\n$1\r\nk\r\n$1\r\n0\r\n");
        c.raw_write(&cmd).await;
        assert_eq!(c.reply().await, err(reply), "{option}");
    }
    assert_eq!(c.call(&["SET", "s", "v"]).await, ok());
    assert_eq!(
        c.call(&["XREAD", "COUNT", "1", "STREAMS", "s", "0"]).await,
        err(WRONGTYPE)
    );
    c.finish().await;
}

/// A reader blocked with COUNT and woken by several entries at once, as a
/// transaction adds them, gets at most COUNT of each stream, as in Redis.
#[tokio::test]
async fn xread_count_limits_a_blocked_reader_woken_by_a_burst() {
    let port = common::start_server(None);
    let mut reader = Client::connect(port).await;
    let mut writer = Client::connect(port).await;
    let id = reader.id().await;
    reader
        .send(&[
            "XREAD", "COUNT", "2", "BLOCK", "0", "STREAMS", "k", "j", "$", "$",
        ])
        .await;
    // Read from `$`, a read that ran only after the transaction would wait
    // for later entries, and never reply: a reply proves the transaction
    // woke the reader. So the transaction waits until the reader blocks.
    writer.wait_until_blocked(id).await;
    writer
        .send_many(&[
            &["MULTI"],
            &["XADD", "k", "1-0", "f", "v"],
            &["XADD", "k", "2-0", "f", "v"],
            &["XADD", "k", "3-0", "f", "v"],
            &["XADD", "j", "1-0", "f", "v"],
            &["EXEC"],
        ])
        .await;
    let queued = simple("QUEUED");
    assert_eq!(
        writer.replies(6).await,
        [
            ok(),
            queued.clone(),
            queued.clone(),
            queued.clone(),
            queued,
            array(vec![bulk("1-0"), bulk("2-0"), bulk("3-0"), bulk("1-0")]),
        ]
    );
    assert_eq!(
        reader.reply().await,
        array(vec![
            array(vec![bulk("k"), entries(&["1-0", "2-0"])]),
            array(vec![bulk("j"), entries(&["1-0"])]),
        ])
    );
    reader.finish().await;
    writer.finish().await;
}

/// `MAXCOUNT` and `MAXSIZE` limit the whole `XREAD` reply, across streams,
/// as in Redis 8.10. Each entry here takes 31 bytes of RESP and each stream
/// name 11, and an array of entries counts its 4-byte header only after it.
#[tokio::test]
async fn xread_maxcount_and_maxsize_limit_the_whole_reply_as_in_redis() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for id in ["1-0", "2-0", "3-0"] {
        assert_eq!(xadd(&mut c, id).await, bulk(id));
    }
    for id in ["1-0", "2-0"] {
        assert_eq!(c.call(&["XADD", "j", id, "f", "v"]).await, bulk(id));
    }
    let from = |key: &str, ids: &[&str]| array(vec![bulk(key), entries(ids)]);
    let k_all = from("k", &["1-0", "2-0", "3-0"]);
    let cases: [(&[&str], Value); 15] = [
        // MAXCOUNT stops within a stream, and skips the streams after it.
        (
            &["XREAD", "MAXCOUNT", "2", "STREAMS", "k", "j", "0", "0"],
            array(vec![from("k", &["1-0", "2-0"])]),
        ),
        (
            &["XREAD", "MAXCOUNT", "4", "STREAMS", "k", "j", "0", "0"],
            array(vec![k_all.clone(), from("j", &["1-0"])]),
        ),
        // With COUNT, each stream takes the lesser of COUNT and what is
        // left of MAXCOUNT.
        (
            &[
                "XREAD", "MAXCOUNT", "4", "COUNT", "2", "STREAMS", "k", "j", "0", "0",
            ],
            array(vec![from("k", &["1-0", "2-0"]), from("j", &["1-0", "2-0"])]),
        ),
        (
            &[
                "XREAD", "COUNT", "3", "MAXCOUNT", "3", "STREAMS", "k", "k", "0", "1-0",
            ],
            array(vec![k_all.clone()]),
        ),
        // Streams with nothing to read use none of the budget.
        (
            &[
                "XREAD", "MAXCOUNT", "1", "STREAMS", "none", "k", "j", "0", "3-0", "0",
            ],
            array(vec![from("j", &["1-0"])]),
        ),
        (
            &["XREAD", "MAXCOUNT", "1", "STREAMS", "k", "3-0"],
            Value::NullArray,
        ),
        // The first entry is returned however large, and the entry that
        // reaches MAXSIZE is included: the first entry ends at byte 42.
        (
            &["XREAD", "MAXSIZE", "1", "STREAMS", "k", "j", "0", "0"],
            array(vec![from("k", &["1-0"])]),
        ),
        (
            &["XREAD", "MAXSIZE", "42", "STREAMS", "k", "j", "0", "0"],
            array(vec![from("k", &["1-0"])]),
        ),
        (
            &["XREAD", "MAXSIZE", "43", "STREAMS", "k", "j", "0", "0"],
            array(vec![from("k", &["1-0", "2-0"])]),
        ),
        // Two entries of `k` and their header end at byte 77. Below 78, `j`
        // is not read; at 78 its name reaches the limit, so it answers with
        // no entries; at 89 it fits one.
        (
            &[
                "XREAD", "COUNT", "2", "MAXSIZE", "77", "STREAMS", "k", "j", "0", "0",
            ],
            array(vec![from("k", &["1-0", "2-0"])]),
        ),
        (
            &[
                "XREAD", "COUNT", "2", "MAXSIZE", "78", "STREAMS", "k", "j", "0", "0",
            ],
            array(vec![from("k", &["1-0", "2-0"]), from("j", &[])]),
        ),
        (
            &[
                "XREAD", "COUNT", "2", "MAXSIZE", "89", "STREAMS", "k", "j", "0", "0",
            ],
            array(vec![from("k", &["1-0", "2-0"]), from("j", &["1-0"])]),
        ),
        // The last of a repeated option counts, in any case and order.
        (
            &[
                "XREAD", "maxcount", "1", "MaxCount", "5", "STREAMS", "k", "j", "0", "0",
            ],
            array(vec![k_all.clone(), from("j", &["1-0", "2-0"])]),
        ),
        (
            &[
                "XREAD", "maxsize", "1000", "BLOCK", "10", "maxcount", "1", "STREAMS", "k", "0",
            ],
            array(vec![from("k", &["1-0"])]),
        ),
        (
            &[
                "XREAD", "MAXSIZE", I64_MAX, "MAXCOUNT", I64_MAX, "STREAMS", "k", "0",
            ],
            array(vec![k_all]),
        ),
    ];
    for (cmd, reply) in cases {
        assert_eq!(c.call(cmd).await, reply, "{cmd:?}");
    }
    c.finish().await;
}

/// Inside a transaction, the replies before `XREAD`'s do not count toward
/// its MAXSIZE, as in Redis.
#[tokio::test]
async fn xread_maxsize_in_a_transaction_counts_only_its_own_reply() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for id in ["1-0", "2-0", "3-0"] {
        assert_eq!(xadd(&mut c, id).await, bulk(id));
    }
    // The first entry ends at byte 42, so a MAXSIZE of 43 takes two.
    c.send_many(&[
        &["MULTI"],
        &["XRANGE", "k", "-", "+"],
        &["XREAD", "MAXSIZE", "43", "STREAMS", "k", "0"],
        &["EXEC"],
    ])
    .await;
    let queued = simple("QUEUED");
    assert_eq!(
        c.replies(4).await,
        [
            ok(),
            queued.clone(),
            queued,
            array(vec![
                entries(&["1-0", "2-0", "3-0"]),
                array(vec![array(vec![bulk("k"), entries(&["1-0", "2-0"])])]),
            ]),
        ]
    );
    c.finish().await;
}

/// `XREAD` checks `MAXCOUNT` and `MAXSIZE` as Redis does.
#[tokio::test]
async fn xread_rejects_bad_limits_as_in_redis() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(xadd(&mut c, "1-0").await, bulk("1-0"));
    assert_eq!(c.call(&["SET", "s", "v"]).await, ok());
    let not_integer = err("ERR value is not an integer or out of range");
    let max_count = err("ERR MAXCOUNT must be a positive integer");
    let max_size = err("ERR MAXSIZE must be a positive integer");
    let below_count = err("ERR MAXCOUNT must be greater than or equal to COUNT");
    let unbalanced = err(
        "ERR Unbalanced 'xread' list of streams: for each stream key an ID, '+', or '$' must be specified.",
    );
    let cases: [(&[&str], Value); 17] = [
        (
            &["XREAD", "MAXCOUNT", "0", "STREAMS", "k", "0"],
            max_count.clone(),
        ),
        (
            &["XREAD", "MAXCOUNT", "-1", "STREAMS", "k", "0"],
            max_count.clone(),
        ),
        (
            &["XREAD", "MAXSIZE", "0", "STREAMS", "k", "0"],
            max_size.clone(),
        ),
        (&["XREAD", "MAXSIZE", "-1", "STREAMS", "k", "0"], max_size),
        (
            &["XREAD", "MAXCOUNT", "x", "STREAMS", "k", "0"],
            not_integer.clone(),
        ),
        (
            &["XREAD", "MAXSIZE", "1.5", "STREAMS", "k", "0"],
            not_integer.clone(),
        ),
        (
            &[
                "XREAD",
                "MAXCOUNT",
                "9223372036854775808",
                "STREAMS",
                "k",
                "0",
            ],
            not_integer.clone(),
        ),
        // A missing value takes the next word as the value.
        (
            &["XREAD", "MAXCOUNT", "STREAMS", "k", "0"],
            not_integer.clone(),
        ),
        (&["XREAD", "COUNT", "1", "MAXSIZE"], err("ERR syntax error")),
        // Each value is checked as it is read, so the last word does not
        // save a bad one before it.
        (
            &[
                "XREAD", "MAXCOUNT", "0", "MAXCOUNT", "5", "STREAMS", "k", "0",
            ],
            max_count.clone(),
        ),
        (
            &[
                "XREAD", "MAXCOUNT", "5", "MAXCOUNT", "0", "STREAMS", "k", "0",
            ],
            max_count.clone(),
        ),
        (
            &["XREAD", "MAXCOUNT", "0", "BLOCK", "x", "STREAMS", "k", "0"],
            max_count,
        ),
        (
            &["XREAD", "BLOCK", "x", "MAXCOUNT", "0", "STREAMS", "k", "0"],
            err("ERR timeout is not an integer or out of range"),
        ),
        // MAXCOUNT below COUNT is refused after the stream list is checked
        // and before any key is looked at.
        (
            &["XREAD", "MAXCOUNT", "2", "COUNT", "3", "STREAMS", "k", "0"],
            below_count.clone(),
        ),
        (
            &["XREAD", "COUNT", "3", "MAXCOUNT", "2", "STREAMS", "s", "x"],
            below_count,
        ),
        (
            &["XREAD", "COUNT", "3", "MAXCOUNT", "2", "STREAMS", "k"],
            unbalanced,
        ),
        // A COUNT below 1 is no limit, so any MAXCOUNT is above it.
        (
            &["XREAD", "COUNT", "-5", "MAXCOUNT", "1", "STREAMS", "k", "0"],
            array(vec![array(vec![bulk("k"), entries(&["1-0"])])]),
        ),
    ];
    for (cmd, reply) in cases {
        assert_eq!(c.call(cmd).await, reply, "{cmd:?}");
    }
    c.finish().await;
}

/// `XREAD` names the options only `XREADGROUP` takes, as Redis does, in
/// argument order.
#[tokio::test]
async fn xread_names_the_options_only_xreadgroup_takes() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let group_only = |option: &str| {
        err(&format!(
            "ERR The {option} option is only supported by XREADGROUP. You called XREAD instead."
        ))
    };
    let cases: [(&[&str], Value); 10] = [
        (
            &["XREAD", "GROUP", "g", "c", "STREAMS", "k", "0"],
            group_only("GROUP"),
        ),
        (
            &["XREAD", "group", "g", "STREAMS", "k", "0"],
            group_only("GROUP"),
        ),
        (
            &["XREAD", "NOACK", "STREAMS", "k", "0"],
            group_only("NOACK"),
        ),
        (&["XREAD", "COUNT", "1", "NOACK"], group_only("NOACK")),
        (
            &["XREAD", "CLAIM", "5", "STREAMS", "k", "0"],
            group_only("CLAIM"),
        ),
        (&["XREAD", "COUNT", "1", "CLAIM", "x"], group_only("CLAIM")),
        // GROUP needs two words after it, and CLAIM one, to be the option.
        (
            &["XREAD", "COUNT", "1", "GROUP", "g"],
            err("ERR syntax error"),
        ),
        (&["XREAD", "COUNT", "1", "CLAIM"], err("ERR syntax error")),
        (
            &["XREAD", "MAXCOUNT", "0", "NOACK", "STREAMS", "k", "0"],
            err("ERR MAXCOUNT must be a positive integer"),
        ),
        (
            &["XREAD", "x", "NOACK", "STREAMS", "k", "0"],
            err("ERR syntax error"),
        ),
    ];
    for (cmd, reply) in cases {
        assert_eq!(c.call(cmd).await, reply, "{cmd:?}");
    }
    c.finish().await;
}

/// Readers blocked with MAXCOUNT or MAXSIZE and woken by several entries
/// at once, as a transaction adds them, get what the limits allow across
/// streams, as in Redis.
#[tokio::test]
async fn xread_maxcount_and_maxsize_limit_a_blocked_reader_woken_by_a_burst() {
    let port = common::start_server(None);
    let mut by_count = Client::connect(port).await;
    let mut by_size = Client::connect(port).await;
    let mut writer = Client::connect(port).await;
    let by_count_id = by_count.id().await;
    let by_size_id = by_size.id().await;
    by_count
        .send(&[
            "XREAD", "MAXCOUNT", "4", "BLOCK", "0", "STREAMS", "k", "j", "$", "$",
        ])
        .await;
    by_size
        .send(&[
            "XREAD", "MAXSIZE", "1", "BLOCK", "0", "STREAMS", "k", "j", "$", "$",
        ])
        .await;
    // Read from `$`, a read that ran only after the transaction would wait
    // for later entries, and never reply: a reply proves the transaction
    // woke the reader. So both must be blocked before it runs, which a
    // fixed sleep does not ensure on a loaded machine.
    writer.wait_until_blocked(by_count_id).await;
    writer.wait_until_blocked(by_size_id).await;
    writer
        .send_many(&[
            &["MULTI"],
            &["XADD", "k", "1-0", "f", "v"],
            &["XADD", "k", "2-0", "f", "v"],
            &["XADD", "k", "3-0", "f", "v"],
            &["XADD", "j", "1-0", "f", "v"],
            &["XADD", "j", "2-0", "f", "v"],
            &["EXEC"],
        ])
        .await;
    let replies = writer.replies(7).await;
    assert_eq!(
        replies[6],
        array(["1-0", "2-0", "3-0", "1-0", "2-0"].map(bulk).to_vec())
    );
    assert_eq!(
        by_count.reply().await,
        array(vec![
            array(vec![bulk("k"), entries(&["1-0", "2-0", "3-0"])]),
            array(vec![bulk("j"), entries(&["1-0"])]),
        ])
    );
    assert_eq!(
        by_size.reply().await,
        array(vec![array(vec![bulk("k"), entries(&["1-0"])])])
    );
    by_count.finish().await;
    by_size.finish().await;
    writer.finish().await;
}

#[tokio::test]
async fn xlen_counts_the_entries_of_a_stream() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["XLEN", "k"]).await, int(0));
    for id in ["1-0", "2-0", "3-0"] {
        assert_eq!(xadd(&mut c, id).await, bulk(id));
    }
    assert_eq!(c.call(&["XLEN", "k"]).await, int(3));
    assert_eq!(c.call(&["XTRIM", "k", "MAXLEN", "1"]).await, int(2));
    assert_eq!(c.call(&["XLEN", "k"]).await, int(1));
    assert_eq!(c.call(&["SET", "s", "v"]).await, ok());
    assert_eq!(c.call(&["XLEN", "s"]).await, err(WRONGTYPE));
    // An expired key is missing, whatever its type was.
    assert_eq!(c.call(&["SET", "e", "v", "PX", "1"]).await, ok());
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert_eq!(c.call(&["XLEN", "e"]).await, int(0));
    c.finish().await;
}

#[tokio::test]
async fn exists_counts_each_key_named_that_exists() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "a", "1"]).await, ok());
    assert_eq!(xadd(&mut c, "1-0").await, bulk("1-0"));
    assert_eq!(c.call(&["EXISTS", "a"]).await, int(1));
    assert_eq!(c.call(&["EXISTS", "a", "a"]).await, int(2));
    assert_eq!(c.call(&["exists", "a", "k", "missing", "k"]).await, int(3));
    assert_eq!(c.call(&["EXISTS", "missing"]).await, int(0));
    assert_eq!(c.call(&["SET", "e", "v", "PX", "1"]).await, ok());
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert_eq!(c.call(&["EXISTS", "e", "e", "a"]).await, int(1));
    c.finish().await;
}

/// A blocked `XREAD` woken by an entry runs again as Redis runs it, so a
/// key that holds another type by then fails the whole read with
/// `WRONGTYPE`, even if another stream has entries for it, and even if
/// that stream would fill the reply first. A key that changes type and is
/// then deleted reads as missing.
#[tokio::test]
async fn xread_woken_fails_if_a_key_changed_type_meanwhile() {
    let port = common::start_server(None);
    let mut writer = Client::connect(port).await;
    let reads: [&[&str]; 2] = [
        &["XREAD", "BLOCK", "0", "STREAMS", "a", "b", "0", "0"],
        &[
            "XREAD", "MAXCOUNT", "1", "BLOCK", "0", "STREAMS", "b", "a", "0", "0",
        ],
    ];
    for read in reads {
        let mut reader = Client::connect(port).await;
        reader.send(read).await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(writer.call(&["SET", "a", "x"]).await, ok());
        assert_eq!(
            writer.call(&["XADD", "b", "1-1", "f", "v"]).await,
            bulk("1-1")
        );
        assert_eq!(reader.reply().await, err(WRONGTYPE), "{read:?}");
        assert_eq!(writer.call(&["DEL", "a", "b"]).await, int(2));
        reader.finish().await;
    }

    let mut reader = Client::connect(port).await;
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "a", "b", "0", "0"])
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(writer.call(&["SET", "a", "x"]).await, ok());
    assert_eq!(writer.call(&["DEL", "a"]).await, int(1));
    assert_eq!(
        writer.call(&["XADD", "b", "1-1", "f", "v"]).await,
        bulk("1-1")
    );
    assert_eq!(
        reader.reply().await,
        array(vec![array(vec![bulk("b"), entries(&["1-1"])])])
    );
    reader.finish().await;
    writer.finish().await;
}

/// As in Redis, a blocked `XREAD` runs again when a key it waits on gets
/// any entry, even one at or before its start, provided that key still
/// holds a stream when the reader runs. Then a key of another type fails
/// the read. A key that gets an entry but holds another type by the time
/// the reader runs does not wake it.
#[tokio::test]
async fn xread_woken_runs_again_only_for_a_key_that_still_holds_a_stream() {
    let port = common::start_server(None);
    let mut writer = Client::connect(port).await;
    let mut reader = Client::connect(port).await;

    // An entry before the start still runs the read again.
    assert_eq!(
        writer.call(&["XADD", "a", "1-1", "f", "v"]).await,
        bulk("1-1")
    );
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "a", "b", "999-0", "0"])
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    writer
        .send_many(&[
            &["MULTI"],
            &["XADD", "a", "2-1", "f", "v"],
            &["SET", "b", "x"],
            &["EXEC"],
        ])
        .await;
    writer.replies(4).await;
    assert_eq!(reader.reply().await, err(WRONGTYPE));
    assert_eq!(writer.call(&["DEL", "b"]).await, int(1));

    // With every key a stream, such a read finds nothing and waits again,
    // for an entry after its start.
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "a", "999-0"])
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(
        writer.call(&["XADD", "a", "3-1", "f", "v"]).await,
        bulk("3-1")
    );
    assert_eq!(
        writer.call(&["XADD", "a", "1000-1", "f", "v"]).await,
        bulk("1000-1")
    );
    assert_eq!(
        reader.reply().await,
        array(vec![array(vec![bulk("a"), entries(&["1000-1"])])])
    );
    assert_eq!(writer.call(&["DEL", "a"]).await, int(1));

    // The key that got the entry holds a string when the reader runs, so
    // the reader keeps waiting: had it run, it would have failed, and that
    // reply would come before the entry below.
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "a", "0"])
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    writer
        .send_many(&[
            &["MULTI"],
            &["XADD", "a", "1-1", "f", "v"],
            &["DEL", "a"],
            &["SET", "a", "x"],
            &["EXEC"],
        ])
        .await;
    writer.replies(5).await;
    assert_eq!(writer.call(&["DEL", "a"]).await, int(1));
    assert_eq!(
        writer.call(&["XADD", "a", "2-1", "f", "v"]).await,
        bulk("2-1")
    );
    assert_eq!(
        reader.reply().await,
        array(vec![array(vec![bulk("a"), entries(&["2-1"])])])
    );
    reader.finish().await;
    writer.finish().await;
}

/// As in Redis, which serves blocked clients right after each command, a
/// blocked `XREAD` gets the entry of the `XADD` that woke it, even when a
/// later command in the same pipelined batch trims it away before the
/// reader runs.
#[tokio::test]
async fn xread_woken_is_served_right_after_the_xadd_that_woke_it() {
    let port = common::start_server(None);
    let mut writer = Client::connect(port).await;
    let mut reader = Client::connect(port).await;
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "$"])
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    writer
        .send_many(&[
            &["XADD", "s", "1-1", "f", "v"],
            &["XTRIM", "s", "MAXLEN", "0"],
        ])
        .await;
    assert_eq!(writer.replies(2).await, [bulk("1-1"), int(1)]);
    assert_eq!(
        reader.reply().await,
        array(vec![array(vec![bulk("s"), entries(&["1-1"])])])
    );

    // `CLIENT UNBLOCK` in the same batch finds it served, not blocked.
    let Value::Integer(id) = reader.call(&["CLIENT", "ID"]).await else {
        panic!("CLIENT ID is not an integer");
    };
    let id = id.to_string();
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "$"])
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    writer
        .send_many(&[
            &["XADD", "s", "2-1", "f", "v"],
            &["XTRIM", "s", "MAXLEN", "0"],
            &["CLIENT", "UNBLOCK", &id, "ERROR"],
        ])
        .await;
    assert_eq!(writer.replies(3).await, [bulk("2-1"), int(1), int(0)]);
    assert_eq!(
        reader.reply().await,
        array(vec![array(vec![bulk("s"), entries(&["2-1"])])])
    );
    reader.finish().await;
    writer.finish().await;
}

/// As in Redis, where `streamNextID` reads `commandTimeSnapshot`, every
/// `XADD *` in a transaction dates its entry at the transaction's time, so
/// the later ones take the next sequence numbers in that millisecond.
#[tokio::test]
async fn xadd_in_a_transaction_dates_its_entries_at_one_time() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    // Keys for the filler to list, so the transaction takes a few
    // milliseconds.
    let fill: Vec<String> = (0..2000).map(|i| format!("fill{i}")).collect();
    let sets: Vec<Vec<&str>> = fill.iter().map(|key| vec!["SET", key, "v"]).collect();
    let sets: Vec<&[&str]> = sets.iter().map(Vec::as_slice).collect();
    c.send_many(&sets).await;
    c.replies(sets.len()).await;

    let filler = 100;
    let mut commands: Vec<&[&str]> = vec![&["MULTI"], &["XADD", "s", "*", "f", "v"]];
    commands.extend(std::iter::repeat_n(&["KEYS", "*"][..], filler));
    commands.extend([&["XADD", "s", "*", "f", "v"][..], &["EXEC"]]);
    c.send_many(&commands).await;
    let replies = c.replies(commands.len()).await;
    let Some(Value::Array(results)) = replies.last() else {
        panic!("EXEC did not reply an array: {:?}", replies.last());
    };
    let (Value::Bulk(first), Value::Bulk(last)) = (&results[0], &results[filler + 1]) else {
        panic!("XADD did not reply IDs: {results:?}");
    };
    let ms = first.strip_suffix("-0").expect("a new millisecond");
    assert_eq!(*last, format!("{ms}-1"));
}
