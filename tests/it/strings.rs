//! String commands and `SET` options. The expected replies and frames are
//! what Redis 8.12 sent for the same commands.

use crate::common;

use std::fs;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{array, bulk, encode, err, int, ok, simple, Client, Value};
use redis_rs::{AofWriter, AppendFsync};
use tempfile::tempdir;
use tokio::time::sleep;

/// Send each command and check its reply.
async fn check(c: &mut Client, steps: &[(&[&str], Value)]) {
    for (command, expected) in steps {
        assert_eq!(&c.call(command).await, expected, "{command:?}");
    }
}

#[tokio::test]
async fn set_conditions_and_get_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["set", "k", "v"], ok()),
        (&["set", "k", "w", "NX"], Value::Null),
        (&["set", "k", "w", "NX", "GET"], bulk("v")),
        (&["set", "k", "w", "XX", "GET"], bulk("v")),
        (&["set", "nokey", "w", "XX"], Value::Null),
        (&["set", "k", "x", "IFEQ", "w", "GET"], bulk("w")),
        (&["set", "k", "y", "IFEQ", "nope"], Value::Null),
        (&["set", "k", "y", "IFNE", "x"], Value::Null),
        (&["set", "k", "y", "IFNE", "nope"], ok()),
        (&["get", "k"], bulk("y")),
        (&["set", "k", "z", "ifeq", "y"], ok()),
        (&["set", "ifk", "v", "IFEQ", "v"], Value::Null),
        (&["set", "ifk", "v", "IFNE", "v"], ok()),
        (&["set", "ifk2", "v", "IFDNE", "0000000000000000"], ok()),
        (&["digest", "k"], bulk("54a7d9dde88eadb0")),
        (&["set", "k", "a", "IFDEQ", "0000000000000000"], Value::Null),
        (&["set", "k", "a", "IFDNE", "0000000000000000"], ok()),
        (&["get", "k"], bulk("a")),
        (
            &["set", "k", "b", "IFDEQ", "abc"],
            err("ERR must be exactly 16 hexadecimal characters"),
        ),
        (
            &["set", "k", "b", "IFDNE", "0000000000000000Z"],
            err("ERR must be exactly 16 hexadecimal characters"),
        ),
        (&["lpush", "l", "a"], int(1)),
        (
            &["set", "l", "v", "GET"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (
            &["set", "l", "v", "IFEQ", "x"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (
            &["set", "l", "v", "NX", "GET"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (
            &["set", "l", "v", "IFEQ", "x", "GET"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

#[tokio::test]
async fn set_refuses_options_that_cannot_go_together() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["set", "k", "y", "XX", "NX"], err("ERR syntax error")),
        (
            &["set", "k", "y", "NX", "IFEQ", "a"],
            err("ERR syntax error"),
        ),
        (
            &["set", "k", "y", "IFEQ", "a", "IFNE", "b"],
            err("ERR syntax error"),
        ),
        (
            &["set", "k", "y", "EX", "10", "PX", "5"],
            err("ERR syntax error"),
        ),
        (
            &["set", "k", "y", "EX", "10", "KEEPTTL"],
            err("ERR syntax error"),
        ),
        (
            &["set", "k", "y", "PXAT", "10", "KEEPTTL"],
            err("ERR syntax error"),
        ),
        (&["set", "k", "y", "EX", "10", "EX", "20"], ok()),
        (&["set", "k", "y", "KEEPTTL"], ok()),
        (&["set", "k", "y", "junk"], err("ERR syntax error")),
        (&["set", "k", "y", "EX"], err("ERR syntax error")),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

#[tokio::test]
async fn set_reads_expiry_values_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (
            &["set", "k", "y", "EX", "0"],
            err("ERR invalid expire time in 'set' command"),
        ),
        (
            &["set", "k", "y", "EX", "-1"],
            err("ERR invalid expire time in 'set' command"),
        ),
        (
            &["set", "k", "y", "EX", "abc"],
            err("ERR value is not an integer or out of range"),
        ),
        (
            &["set", "k", "y", "EX", "9223372036854775"],
            err("ERR invalid expire time in 'set' command"),
        ),
        (
            &["set", "k", "y", "EX", "9223372036854776"],
            err("ERR invalid expire time in 'set' command"),
        ),
        (
            &["set", "k", "y", "EXAT", "0"],
            err("ERR invalid expire time in 'set' command"),
        ),
        (
            &["set", "k", "y", "PX", "0"],
            err("ERR invalid expire time in 'set' command"),
        ),
        (&["set", "k", "y", "EXAT", "1"], ok()),
        (&["exists", "k"], int(0)),
        (&["set", "k", "y", "GET", "PXAT", "1"], Value::Null),
        (&["exists", "k"], int(0)),
        (&["set", "k", "y", "EX", "100", "GET"], Value::Null),
        (&["set", "k", "y2", "EXAT", "9999999999", "GET"], bulk("y")),
        (&["get", "k"], bulk("y2")),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

#[tokio::test]
async fn deprecated_set_forms_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["set", "k", "v"], ok()),
        (&["lpush", "l", "a"], int(1)),
        (&["setnx", "k", "v"], int(0)),
        (&["setnx", "nx", "v"], int(1)),
        (&["setnx", "nx", "w"], int(0)),
        (&["get", "nx"], bulk("v")),
        (
            &["setex", "sx", "0", "v"],
            err("ERR invalid expire time in 'setex' command"),
        ),
        (
            &["setex", "sx", "abc", "v"],
            err("ERR value is not an integer or out of range"),
        ),
        (&["setex", "sx", "100", "v"], ok()),
        (
            &["psetex", "px", "0", "v"],
            err("ERR invalid expire time in 'psetex' command"),
        ),
        (&["psetex", "px", "100000", "v"], ok()),
        (&["mget", "sx", "px"], array(vec![bulk("v"), bulk("v")])),
        (&["getset", "sx", "w"], bulk("v")),
        (&["getset", "nogs", "w"], Value::Null),
        (
            &["getset", "l", "w"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (&["get", "sx"], bulk("w")),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

#[tokio::test]
async fn getdel_and_delex_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["lpush", "l", "a"], int(1)),
        (&["set", "sx", "w"], ok()),
        (&["set", "px", "v"], ok()),
        (&["getdel", "nokey"], Value::Null),
        (
            &["getdel", "l"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (&["getdel", "sx"], bulk("w")),
        (&["exists", "sx"], int(0)),
        (&["delex", "nokey"], int(0)),
        (&["delex", "px"], int(1)),
        (&["delex", "px"], int(0)),
        (&["set", "dk", "hello"], ok()),
        (&["delex", "dk", "IFEQ", "nope"], int(0)),
        (&["delex", "dk", "IFNE", "hello"], int(0)),
        (&["delex", "dk", "IFDNE", "0000000000000000"], int(1)),
        (&["set", "dk", "hello"], ok()),
        (&["delex", "dk", "IFDEQ", "0000000000000000"], int(0)),
        (&["delex", "dk", "ifeq", "hello"], int(1)),
        (&["delex", "dk", "IFX", "a"], int(0)),
        (
            &["delex", "dk", "a"],
            err("ERR wrong number of arguments for 'delex' command"),
        ),
        (
            &["delex", "dk", "IFEQ", "a", "b"],
            err("ERR wrong number of arguments for 'delex' command"),
        ),
        (&["delex", "nokey", "IFEQ", "a"], int(0)),
        (
            &["delex", "l", "IFEQ", "a"],
            err("ERR Key should be of string type if conditions are specified"),
        ),
        (&["delex", "l"], int(1)),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

#[tokio::test]
async fn digest_replies_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["set", "dg", "v"], ok()),
        (&["digest", "dg"], bulk("f7042be43fb80714")),
        (&["digest", "nokey"], Value::Null),
        (&["lpush", "l", "a"], int(1)),
        (
            &["digest", "l"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

#[tokio::test]
async fn mget_mset_and_msetnx_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["lpush", "l", "a"], int(1)),
        (&["mset", "a", "1", "b", "2"], ok()),
        (
            &["mget", "a", "b", "nokey", "l"],
            array(vec![bulk("1"), bulk("2"), Value::Null, Value::Null]),
        ),
        (
            &["mset", "a"],
            err("ERR wrong number of arguments for 'mset' command"),
        ),
        (
            &["mset", "a", "1", "b"],
            err("ERR wrong number of arguments for 'mset' command"),
        ),
        (&["msetnx", "a", "3", "c", "4"], int(0)),
        (&["msetnx", "c", "3", "d", "4"], int(1)),
        (&["msetnx", "l", "x"], int(0)),
        (
            &["mget", "a", "b", "c", "d"],
            array(vec![bulk("1"), bulk("2"), bulk("3"), bulk("4")]),
        ),
        (&["mset", "l", "x"], ok()),
        (&["get", "l"], bulk("x")),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

#[tokio::test]
async fn msetex_replies_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["mset", "a", "1", "b", "2"], ok()),
        (&["msetex", "2", "a", "1", "b", "2", "NX"], int(0)),
        (&["msetex", "2", "e", "1", "f", "2", "NX"], int(1)),
        (&["msetex", "2", "a", "5", "x", "6", "XX"], int(0)),
        (
            &["msetex", "2", "a", "5", "b", "6", "XX", "PX", "100000"],
            int(1),
        ),
        (&["msetex", "2", "a", "7", "g", "8", "KEEPTTL"], int(1)),
        (
            &["mget", "a", "b", "g"],
            array(vec![bulk("7"), bulk("6"), bulk("8")]),
        ),
        (&["msetex", "1", "a", "1", "EXAT", "1"], int(1)),
        (&["exists", "a"], int(0)),
        (&["msetex", "1", "a", "1", "EX", "10", "EX", "20"], int(1)),
        (
            &["msetex", "1", "a", "1", "EX", "10", "PX", "20"],
            err("ERR syntax error"),
        ),
        (
            &["msetex", "1", "a", "1", "NX", "XX"],
            err("ERR syntax error"),
        ),
        (
            &["msetex", "1", "a", "1", "KEEPTTL", "EX", "5"],
            err("ERR syntax error"),
        ),
        (
            &["msetex", "1", "a", "1", "EX", "0"],
            err("ERR invalid expire time in 'msetex' command"),
        ),
        (&["msetex", "1", "a", "1", "GET"], err("ERR syntax error")),
        (&["msetex", "0", "a", "b"], err("ERR invalid numkeys value")),
        (
            &["msetex", "-1", "a", "1"],
            err("ERR invalid numkeys value"),
        ),
        (
            &["msetex", "abc", "a"],
            err("ERR wrong number of arguments for 'msetex' command"),
        ),
        (
            &["msetex", "2147483648", "a", "1"],
            err("ERR invalid numkeys value"),
        ),
        (
            &["msetex", "1", "a"],
            err("ERR wrong number of arguments for 'msetex' command"),
        ),
        (
            &["msetex", "2", "a", "b"],
            err("ERR wrong number of key-value pairs"),
        ),
        (
            &["msetex", "3", "a", "b"],
            err("ERR wrong number of key-value pairs"),
        ),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

#[tokio::test]
async fn range_commands_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["lpush", "l", "a"], int(1)),
        (&["set", "foo", "Hello World"], ok()),
        (&["strlen", "foo"], int(11)),
        (&["strlen", "nokey"], int(0)),
        (
            &["strlen", "l"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (&["getrange", "foo", "0", "4"], bulk("Hello")),
        (&["getrange", "foo", "-5", "-1"], bulk("World")),
        (&["getrange", "foo", "-1", "-5"], bulk("")),
        (&["getrange", "foo", "0", "-100"], bulk("H")),
        (&["getrange", "foo", "5", "1"], bulk("")),
        (&["getrange", "foo", "-100", "100"], bulk("Hello World")),
        (&["substr", "foo", "6", "100"], bulk("World")),
        (
            &["getrange", "foo", "1", "a"],
            err("ERR value is not an integer or out of range"),
        ),
        (&["getrange", "nokey", "0", "1"], bulk("")),
        (
            &["getrange", "l", "0", "1"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (&["setrange", "foo", "6", "Redis"], int(11)),
        (&["get", "foo"], bulk("Hello Redis")),
        (&["setrange", "foo", "13", "X"], int(14)),
        (&["get", "foo"], bulk("Hello Redis\0\0X")),
        (&["setrange", "nk", "0", ""], int(0)),
        (&["exists", "nk"], int(0)),
        (&["setrange", "nk", "2", "ab"], int(4)),
        (&["get", "nk"], bulk("\0\0ab")),
        (
            &["setrange", "nk", "abc", "x"],
            err("ERR value is not an integer or out of range"),
        ),
        (
            &["setrange", "nk", "-1", "x"],
            err("ERR offset is out of range"),
        ),
        (
            &["setrange", "nk", "536870912", "x"],
            err("ERR string exceeds maximum allowed size (proto-max-bulk-len)"),
        ),
        (&["setrange", "nk", "536870911", ""], int(4)),
        (
            &["setrange", "l", "0", "x"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (&["append", "foo", "!!"], int(16)),
        (&["append", "newk", "x"], int(1)),
        (&["append", "newk", ""], int(1)),
        (&["get", "newk"], bulk("x")),
        (
            &["append", "l", "x"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

#[tokio::test]
async fn integer_commands_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["set", "foo", "bar"], ok()),
        (&["lpush", "l", "a"], int(1)),
        (&["incrby", "n", "10"], int(10)),
        (&["incrby", "n", "-20"], int(-10)),
        (&["decr", "n"], int(-11)),
        (&["decrby", "n", "5"], int(-16)),
        (&["get", "n"], bulk("-16")),
        (
            &["decrby", "n", "abc"],
            err("ERR value is not an integer or out of range"),
        ),
        (
            &["incrby", "n", "1.5"],
            err("ERR value is not an integer or out of range"),
        ),
        (
            &["incrby", "n", " 1"],
            err("ERR value is not an integer or out of range"),
        ),
        (
            &["incr", "foo"],
            err("ERR value is not an integer or out of range"),
        ),
        (&["set", "n", " 1"], ok()),
        (
            &["incr", "n"],
            err("ERR value is not an integer or out of range"),
        ),
        (&["set", "n", "01"], ok()),
        (
            &["incr", "n"],
            err("ERR value is not an integer or out of range"),
        ),
        (&["set", "n", "+1"], ok()),
        (
            &["incr", "n"],
            err("ERR value is not an integer or out of range"),
        ),
        (&["set", "n", "9223372036854775807"], ok()),
        (
            &["incr", "n"],
            err("ERR increment or decrement would overflow"),
        ),
        (
            &["incrby", "n", "1"],
            err("ERR increment or decrement would overflow"),
        ),
        (&["set", "n", "-9223372036854775808"], ok()),
        (
            &["decr", "n"],
            err("ERR increment or decrement would overflow"),
        ),
        (
            &["decrby", "n", "1"],
            err("ERR increment or decrement would overflow"),
        ),
        (
            &["decrby", "n", "-9223372036854775808"],
            err("ERR decrement would overflow"),
        ),
        (&["set", "n", "0"], ok()),
        (
            &["decrby", "n", "-9223372036854775808"],
            err("ERR decrement would overflow"),
        ),
        (
            &["incr", "l"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// `GETEX` and its options.
#[tokio::test]
async fn getex_replies_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["SET", "g", "v"], ok()),
        (&["GETEX", "g"], bulk("v")),
        (&["GETEX", "missing"], Value::Null),
        (&["GETEX", "missing", "EX", "abc"], Value::Null),
        (&["GETEX", "missing", "FOO"], err("ERR syntax error")),
        (&["GETEX", "g", "FOO"], err("ERR syntax error")),
        (&["GETEX", "g", "EX"], err("ERR syntax error")),
        (
            &["GETEX", "g", "EX", "abc"],
            err("ERR value is not an integer or out of range"),
        ),
        (
            &["GETEX", "g", "EX", "0"],
            err("ERR invalid expire time in 'getex' command"),
        ),
        (
            &["GETEX", "g", "EX", "-1"],
            err("ERR invalid expire time in 'getex' command"),
        ),
        (
            &["GETEX", "g", "PX", "0"],
            err("ERR invalid expire time in 'getex' command"),
        ),
        (
            &["GETEX", "g", "EXAT", "0"],
            err("ERR invalid expire time in 'getex' command"),
        ),
        (
            &["GETEX", "g", "EX", "9223372036854776"],
            err("ERR invalid expire time in 'getex' command"),
        ),
        (&["GETEX", "g", "KEEPTTL"], err("ERR syntax error")),
        (&["GETEX", "g", "NX"], err("ERR syntax error")),
        (&["GETEX", "g", "GET"], err("ERR syntax error")),
        (
            &["GETEX", "g", "EX", "10", "PX", "100"],
            err("ERR syntax error"),
        ),
        (
            &["GETEX", "g", "EX", "10", "PERSIST"],
            err("ERR syntax error"),
        ),
        (
            &["GETEX", "g", "PERSIST", "EX", "10"],
            err("ERR syntax error"),
        ),
        (&["GETEX", "g", "PERSIST", "PERSIST"], bulk("v")),
        (&["GETEX", "g", "EX", "10", "EX", "100"], bulk("v")),
        (&["TTL", "g"], int(100)),
        (&["GETEX", "g", "PXAT", "4102444800000"], bulk("v")),
        (&["PEXPIRETIME", "g"], int(4_102_444_800_000)),
        (&["GETEX", "g", "EXAT", "4102444801"], bulk("v")),
        (&["PEXPIRETIME", "g"], int(4_102_444_801_000)),
        (&["GETEX", "g", "persist"], bulk("v")),
        (&["TTL", "g"], int(-1)),
        (&["GETEX", "g", "PERSIST"], bulk("v")),
        (&["GETEX", "g", "ex", "100"], bulk("v")),
        (&["TTL", "g"], int(100)),
        (&["GETEX", "g", "px", "5000000"], bulk("v")),
        (&["GETEX", "g", "PXAT", "1"], bulk("v")),
        (&["EXISTS", "g"], int(0)),
        (&["LPUSH", "l", "a"], int(1)),
        (
            &["GETEX", "l"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (
            &["GETEX", "l", "EX", "abc"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (&["GETEX", "l", "FOO"], err("ERR syntax error")),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// `INCRBYFLOAT`, with values that format alike for 80-bit and
/// 128-bit long double.
#[tokio::test]
async fn incrbyfloat_replies_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["LPUSH", "l", "a"], int(1)),
        (&["INCRBYFLOAT", "f", "0.1"], bulk("0.1")),
        (&["INCRBYFLOAT", "f", "0.2"], bulk("0.3")),
        (&["INCRBYFLOAT", "f", "10.5"], bulk("10.8")),
        (&["INCRBYFLOAT", "f", "-10.8"], bulk("0")),
        (&["INCRBYFLOAT", "f", "3.0e3"], bulk("3000")),
        (
            &["INCRBYFLOAT", "f", "abc"],
            err("ERR value is not a valid float"),
        ),
        (
            &["INCRBYFLOAT", "f", "inf"],
            err("ERR increment would produce NaN or Infinity"),
        ),
        (
            &["INCRBYFLOAT", "f", "nan"],
            err("ERR value is not a valid float"),
        ),
        (
            &["INCRBYFLOAT", "f", " 1"],
            err("ERR value is not a valid float"),
        ),
        (
            &["INCRBYFLOAT", "f", ""],
            err("ERR value is not a valid float"),
        ),
        (
            &["INCRBYFLOAT", "l", "1"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (&["SET", "s", "abc"], ok()),
        (
            &["INCRBYFLOAT", "s", "1"],
            err("ERR value is not a valid float"),
        ),
        (&["SET", "i", "10"], ok()),
        (&["INCRBYFLOAT", "i", "1"], bulk("11")),
        (&["INCRBYFLOAT", "i", "-11"], bulk("0")),
        (&["INCRBYFLOAT", "i", "0x10"], bulk("16")),
        (&["INCRBYFLOAT", "i", "1e5"], bulk("100016")),
        (
            &["INCRBYFLOAT", "i", "1", "2"],
            err("ERR wrong number of arguments for 'incrbyfloat' command"),
        ),
        (&["SET", "e", "1", "EX", "100"], ok()),
        (&["INCRBYFLOAT", "e", "1.5"], bulk("2.5")),
        (&["TTL", "e"], int(100)),
        (&["GET", "f"], bulk("3000")),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// `INCREX`'s options, and the order of its errors.
#[tokio::test]
async fn increx_options_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["INCREX", "x"], array(vec![int(1), int(1)])),
        (&["INCREX", "x"], array(vec![int(2), int(1)])),
        (&["INCREX", "x", "1"], err("ERR syntax error")),
        (&["INCREX", "x", "BYINT", "5"], array(vec![int(7), int(5)])),
        (
            &["INCREX", "x", "BYINT", "abc"],
            err("ERR Increment is not an integer or out of range"),
        ),
        (
            &["INCREX", "x", "BYINT", "5", "BYINT", "6"],
            err("ERR syntax error"),
        ),
        (
            &["INCREX", "x", "BYINT", "5", "BYFLOAT", "6"],
            err("ERR syntax error"),
        ),
        (
            &["INCREX", "x", "BYFLOAT", "abc", "FOO"],
            err("ERR Increment is not a valid float"),
        ),
        (
            &["INCREX", "x", "FOO", "BYFLOAT", "abc"],
            err("ERR syntax error"),
        ),
        (
            &["INCREX", "x", "BYFLOAT", "inf"],
            err("ERR BYFLOAT increment cannot be Infinity"),
        ),
        (
            &["INCREX", "x", "BYFLOAT", "-inf"],
            err("ERR BYFLOAT increment cannot be Infinity"),
        ),
        (
            &["INCREX", "x", "BYFLOAT", "1.5"],
            array(vec![bulk("8.5"), bulk("1.5")]),
        ),
        (
            &["INCREX", "x", "BYINT", "1"],
            err("ERR value is not an integer or out of range"),
        ),
        (
            &["INCREX", "y", "BYFLOAT", "1.5"],
            array(vec![bulk("1.5"), bulk("1.5")]),
        ),
        (
            &["INCREX", "y", "BYFLOAT", "0.1"],
            array(vec![bulk("1.6"), bulk("0.1")]),
        ),
        (
            &["INCREX", "y", "BYINT", "1"],
            err("ERR value is not an integer or out of range"),
        ),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// `INCREX`'s errors for bounds and expiry options, in Redis' order.
#[tokio::test]
async fn increx_option_errors_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (
            &["INCREX", "y", "BYFLOAT", "1", "LBOUND", "abc"],
            err("ERR LBOUND is not a valid float"),
        ),
        (
            &["INCREX", "y", "BYFLOAT", "1", "UBOUND", "abc"],
            err("ERR UBOUND is not a valid float"),
        ),
        (
            &["INCREX", "y", "BYFLOAT", "1", "LBOUND", "5", "UBOUND", "2"],
            err("ERR LBOUND can't be greater than UBOUND"),
        ),
        (
            &["INCREX", "y", "BYINT", "1", "LBOUND", "5", "UBOUND", "2"],
            err("ERR LBOUND can't be greater than UBOUND"),
        ),
        (
            &["INCREX", "y", "LBOUND", "abc"],
            err("ERR LBOUND is not an integer or out of range"),
        ),
        (
            &["INCREX", "y", "LBOUND", "1.5"],
            err("ERR LBOUND is not an integer or out of range"),
        ),
        (
            &["INCREX", "y", "UBOUND", "1.5", "LBOUND", "2.5"],
            err("ERR LBOUND is not an integer or out of range"),
        ),
        (
            &["INCREX", "y", "LBOUND", "1", "LBOUND", "2"],
            err("ERR syntax error"),
        ),
        (
            &["INCREX", "y", "SATURATE", "SATURATE"],
            err("ERR syntax error"),
        ),
        (
            &["INCREX", "y", "BYFLOAT", "1", "LBOUND"],
            err("ERR syntax error"),
        ),
        (
            &["INCREX", "y", "ENX"],
            err("ERR ENX flag requires an expiration"),
        ),
        (&["INCREX", "y", "ENX", "PERSIST"], err("ERR syntax error")),
        (&["INCREX", "y", "PERSIST", "ENX"], err("ERR syntax error")),
        (
            &["INCREX", "y", "PERSIST", "EX", "10"],
            err("ERR syntax error"),
        ),
        (
            &["INCREX", "y", "EX", "10", "PX", "10"],
            err("ERR syntax error"),
        ),
        (
            &["INCREX", "y", "EX", "10", "EX", "10"],
            err("ERR syntax error"),
        ),
        (
            &["INCREX", "y", "ENX", "ENX", "EX", "10"],
            err("ERR syntax error"),
        ),
        (
            &["INCREX", "y", "EX", "0"],
            err("ERR invalid expire time in 'increx' command"),
        ),
        (
            &["INCREX", "y", "EX", "abc"],
            err("ERR value is not an integer or out of range"),
        ),
        (
            &["INCREX", "y", "PXAT", "0"],
            err("ERR invalid expire time in 'increx' command"),
        ),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// `INCREX`'s bounds and `SATURATE`.
#[tokio::test]
async fn increx_bounds_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["LPUSH", "l", "a"], int(1)),
        (
            &["INCREX", "z", "BYINT", "10", "UBOUND", "5"],
            array(vec![int(0), int(0)]),
        ),
        (&["EXISTS", "z"], int(0)),
        (
            &["INCREX", "z", "BYINT", "10", "UBOUND", "5", "SATURATE"],
            array(vec![int(5), int(5)]),
        ),
        (
            &["INCREX", "z", "BYINT", "-100", "LBOUND", "-3", "SATURATE"],
            array(vec![int(-3), int(-8)]),
        ),
        (
            &["INCREX", "z", "BYINT", "9223372036854775807"],
            array(vec![
                int(9_223_372_036_854_775_804),
                int(9_223_372_036_854_775_807),
            ]),
        ),
        (
            &["INCREX", "z", "BYINT", "9223372036854775807", "SATURATE"],
            array(vec![int(9_223_372_036_854_775_807), int(3)]),
        ),
        (
            &["INCREX", "z", "BYINT", "1", "SATURATE"],
            array(vec![int(9_223_372_036_854_775_807), int(0)]),
        ),
        (
            &["INCREX", "z", "BYINT", "-9223372036854775808"],
            array(vec![int(-1), int(-9_223_372_036_854_775_808)]),
        ),
        (&["SET", "big", "9223372036854775807"], ok()),
        (
            &[
                "INCREX",
                "big",
                "BYINT",
                "1",
                "SATURATE",
                "LBOUND",
                "-9223372036854775808",
                "UBOUND",
                "-9223372036854775808",
            ],
            err("ERR applied increment would overflow"),
        ),
        (&["SET", "neg", "-9223372036854775808"], ok()),
        (
            &[
                "INCREX",
                "neg",
                "BYINT",
                "0",
                "SATURATE",
                "LBOUND",
                "9223372036854775807",
            ],
            err("ERR applied increment would overflow"),
        ),
        (
            &["INCREX", "neg", "BYINT", "-1", "SATURATE"],
            array(vec![int(-9_223_372_036_854_775_808), int(0)]),
        ),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// `INCREX`'s bounds and `SATURATE` with `BYFLOAT`, and its type errors.
#[tokio::test]
async fn increx_float_bounds_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["LPUSH", "l", "a"], int(1)),
        (&["SET", "fl", "5"], ok()),
        (
            &["INCREX", "fl", "BYFLOAT", "10", "UBOUND", "8"],
            array(vec![bulk("5"), bulk("0")]),
        ),
        (
            &["INCREX", "fl", "BYFLOAT", "10", "UBOUND", "8", "SATURATE"],
            array(vec![bulk("8"), bulk("3")]),
        ),
        (
            &[
                "INCREX", "fl", "BYFLOAT", "-10", "LBOUND", "1.5", "SATURATE",
            ],
            array(vec![bulk("1.5"), bulk("-6.5")]),
        ),
        (&["GET", "fl"], bulk("1.5")),
        (&["SET", "fi", "inf"], ok()),
        (
            &["INCREX", "fi", "BYFLOAT", "1"],
            err("ERR value cannot be Infinity"),
        ),
        (
            &["INCREX", "fi", "BYINT", "1"],
            err("ERR value is not an integer or out of range"),
        ),
        (&["SET", "fs", "abc"], ok()),
        (
            &["INCREX", "fs", "BYFLOAT", "1"],
            err("ERR value is not a valid float"),
        ),
        (
            &["INCREX", "fs"],
            err("ERR value is not an integer or out of range"),
        ),
        (
            &["INCREX", "l"],
            err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        ),
        (&["INCREX", "l", "FOO"], err("ERR syntax error")),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// `INCREX`'s expiry options.
#[tokio::test]
async fn increx_expiry_options_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["INCREX", "t", "EX", "100"], array(vec![int(1), int(1)])),
        (&["TTL", "t"], int(100)),
        (&["INCREX", "t", "PERSIST"], array(vec![int(2), int(1)])),
        (&["TTL", "t"], int(-1)),
        (
            &["INCREX", "t", "PXAT", "4102444800000"],
            array(vec![int(3), int(1)]),
        ),
        (&["PEXPIRETIME", "t"], int(4_102_444_800_000)),
        (
            &["INCREX", "t", "PXAT", "4102444900000", "ENX"],
            array(vec![int(4), int(1)]),
        ),
        (&["PEXPIRETIME", "t"], int(4_102_444_800_000)),
        (&["INCREX", "t", "PERSIST"], array(vec![int(5), int(1)])),
        (
            &["INCREX", "t", "PXAT", "4102444900000", "ENX"],
            array(vec![int(6), int(1)]),
        ),
        (&["PEXPIRETIME", "t"], int(4_102_444_900_000)),
        (&["INCREX", "t", "EX", "10"], array(vec![int(7), int(1)])),
        (&["TTL", "t"], int(10)),
        (&["INCREX", "t"], array(vec![int(8), int(1)])),
        (&["TTL", "t"], int(10)),
        (&["INCREX", "t", "PXAT", "1"], array(vec![int(9), int(1)])),
        (&["EXISTS", "t"], int(0)),
        (&["INCREX", "nt", "PXAT", "1"], array(vec![int(1), int(1)])),
        (&["EXISTS", "nt"], int(0)),
        (
            &["INCREX", "nt", "BYINT", "1", "UBOUND", "0", "PXAT", "1"],
            array(vec![int(0), int(0)]),
        ),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// `LCS` and its options.
#[tokio::test]
async fn lcs_replies_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["LPUSH", "l", "a"], int(1)),
        (&["SET", "a", "ohmytext"], ok()),
        (&["SET", "b", "mynewtext"], ok()),
        (&["LCS", "a", "b"], bulk("mytext")),
        (&["LCS", "a", "b", "LEN"], int(6)),
        (
            &["LCS", "a", "b", "IDX"],
            array(vec![
                bulk("matches"),
                array(vec![
                    array(vec![
                        array(vec![int(4), int(7)]),
                        array(vec![int(5), int(8)]),
                    ]),
                    array(vec![
                        array(vec![int(2), int(3)]),
                        array(vec![int(0), int(1)]),
                    ]),
                ]),
                bulk("len"),
                int(6),
            ]),
        ),
        (
            &["LCS", "a", "b", "IDX", "WITHMATCHLEN"],
            array(vec![
                bulk("matches"),
                array(vec![
                    array(vec![
                        array(vec![int(4), int(7)]),
                        array(vec![int(5), int(8)]),
                        int(4),
                    ]),
                    array(vec![
                        array(vec![int(2), int(3)]),
                        array(vec![int(0), int(1)]),
                        int(2),
                    ]),
                ]),
                bulk("len"),
                int(6),
            ]),
        ),
        (
            &["LCS", "a", "b", "IDX", "MINMATCHLEN", "4"],
            array(vec![
                bulk("matches"),
                array(vec![array(vec![
                    array(vec![int(4), int(7)]),
                    array(vec![int(5), int(8)]),
                ])]),
                bulk("len"),
                int(6),
            ]),
        ),
        (
            &["LCS", "a", "b", "IDX", "MINMATCHLEN", "4", "WITHMATCHLEN"],
            array(vec![
                bulk("matches"),
                array(vec![array(vec![
                    array(vec![int(4), int(7)]),
                    array(vec![int(5), int(8)]),
                    int(4),
                ])]),
                bulk("len"),
                int(6),
            ]),
        ),
        (
            &["LCS", "a", "b", "IDX", "MINMATCHLEN", "-1"],
            array(vec![
                bulk("matches"),
                array(vec![
                    array(vec![
                        array(vec![int(4), int(7)]),
                        array(vec![int(5), int(8)]),
                    ]),
                    array(vec![
                        array(vec![int(2), int(3)]),
                        array(vec![int(0), int(1)]),
                    ]),
                ]),
                bulk("len"),
                int(6),
            ]),
        ),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// `LCS`'s errors, and missing keys.
#[tokio::test]
async fn lcs_errors_and_missing_keys_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["LPUSH", "l", "a"], int(1)),
        (&["SET", "a", "ohmytext"], ok()),
        (&["SET", "b", "mynewtext"], ok()),
        (
            &["LCS", "a", "b", "IDX", "MINMATCHLEN", "abc"],
            err("ERR value is not an integer or out of range"),
        ),
        (
            &["LCS", "a", "b", "IDX", "LEN"],
            err("ERR If you want both the length and indexes, please just use IDX."),
        ),
        (
            &["LCS", "a", "b", "LEN", "IDX"],
            err("ERR If you want both the length and indexes, please just use IDX."),
        ),
        (&["LCS", "a", "b", "FOO"], err("ERR syntax error")),
        (&["LCS", "a", "b", "MINMATCHLEN"], err("ERR syntax error")),
        (&["LCS", "a", "missing"], bulk("")),
        (&["LCS", "missing", "a", "LEN"], int(0)),
        (
            &["LCS", "missing", "missing2", "IDX"],
            array(vec![bulk("matches"), array(vec![]), bulk("len"), int(0)]),
        ),
        (
            &["LCS", "a", "l"],
            err("ERR The specified keys must contain string values"),
        ),
        (
            &["LCS", "l", "a"],
            err("ERR The specified keys must contain string values"),
        ),
        (
            &["LCS", "l", "a", "FOO"],
            err("ERR The specified keys must contain string values"),
        ),
        (
            &["LCS", "a", "a", "IDX", "WITHMATCHLEN"],
            array(vec![
                bulk("matches"),
                array(vec![array(vec![
                    array(vec![int(0), int(7)]),
                    array(vec![int(0), int(7)]),
                    int(8),
                ])]),
                bulk("len"),
                int(8),
            ]),
        ),
        (&["SET", "c", "abcabc"], ok()),
        (&["SET", "d", "cbacba"], ok()),
        (
            &["LCS", "c", "d", "IDX", "WITHMATCHLEN"],
            array(vec![
                bulk("matches"),
                array(vec![
                    array(vec![
                        array(vec![int(5), int(5)]),
                        array(vec![int(3), int(3)]),
                        int(1),
                    ]),
                    array(vec![
                        array(vec![int(4), int(4)]),
                        array(vec![int(1), int(1)]),
                        int(1),
                    ]),
                    array(vec![
                        array(vec![int(2), int(2)]),
                        array(vec![int(0), int(0)]),
                        int(1),
                    ]),
                ]),
                bulk("len"),
                int(3),
            ]),
        ),
        (&["LCS", "d", "c"], bulk("aba")),
        (
            &["LCS", "a", "b", "len", "idx"],
            err("ERR If you want both the length and indexes, please just use IDX."),
        ),
        (&["LCS", "a", "b", "withmatchlen"], bulk("mytext")),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// Which writes keep a key's expiry, which set one and which clear it.
#[tokio::test]
async fn string_writes_keep_or_clear_the_expiry_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (&["set", "k", "v", "EXAT", "9999999999"], ok()),
        (&["pexpiretime", "k"], int(9_999_999_999_000)),
        (&["set", "k", "w", "KEEPTTL"], ok()),
        (&["pexpiretime", "k"], int(9_999_999_999_000)),
        (&["set", "k", "x"], ok()),
        (&["ttl", "k"], int(-1)),
        (&["set", "k", "v", "EXAT", "9999999999"], ok()),
        (&["set", "k", "w", "GET", "KEEPTTL", "XX"], bulk("v")),
        (&["pexpiretime", "k"], int(9_999_999_999_000)),
        (&["setrange", "k", "0", "z"], int(1)),
        (&["pexpiretime", "k"], int(9_999_999_999_000)),
        (&["append", "k", "y"], int(2)),
        (&["pexpiretime", "k"], int(9_999_999_999_000)),
        (&["set", "n", "1", "EXAT", "9999999999"], ok()),
        (&["incrby", "n", "2"], int(3)),
        (&["pexpiretime", "n"], int(9_999_999_999_000)),
        (&["getset", "n", "5"], bulk("3")),
        (&["ttl", "n"], int(-1)),
        (&["set", "e", "v", "PXAT", "9999999999123"], ok()),
        (&["pexpiretime", "e"], int(9_999_999_999_123)),
        (
            &["msetex", "2", "a", "1", "b", "2", "EXAT", "9999999999"],
            int(1),
        ),
        (&["pexpiretime", "a"], int(9_999_999_999_000)),
        (&["pexpiretime", "b"], int(9_999_999_999_000)),
        (&["msetex", "1", "a", "3", "KEEPTTL"], int(1)),
        (&["pexpiretime", "a"], int(9_999_999_999_000)),
        (&["mset", "a", "4"], ok()),
        (&["ttl", "a"], int(-1)),
        (&["set", "k", "v", "EXAT", "9999999999"], ok()),
        (&["delex", "k", "IFEQ", "v"], int(1)),
        (&["ttl", "k"], int(-2)),
        (&["setnx", "nx", "v"], int(1)),
        (&["ttl", "nx"], int(-1)),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// `MSETEX` finds its keys from its count, and `DELEX` deletes only after
/// reading the value when it has a condition.
#[tokio::test]
async fn command_getkeys_reads_msetex_and_delex_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let steps: &[(&[&str], Value)] = &[
        (
            &[
                "command", "getkeys", "msetex", "2", "a", "1", "b", "2", "EX", "10",
            ],
            array(vec![bulk("a"), bulk("b")]),
        ),
        (
            &[
                "command",
                "getkeysandflags",
                "msetex",
                "2",
                "a",
                "1",
                "b",
                "2",
            ],
            array(vec![
                array(vec![bulk("a"), array(vec![simple("OW"), simple("update")])]),
                array(vec![bulk("b"), array(vec![simple("OW"), simple("update")])]),
            ]),
        ),
        (
            &["command", "getkeysandflags", "delex", "k"],
            array(vec![array(vec![
                bulk("k"),
                array(vec![simple("RM"), simple("delete")]),
            ])]),
        ),
        (
            &["command", "getkeysandflags", "delex", "k", "IFEQ", "v"],
            array(vec![array(vec![
                bulk("k"),
                array(vec![simple("RW"), simple("delete")]),
            ])]),
        ),
        (
            &["command", "getkeys", "mset", "a", "1", "b", "2"],
            array(vec![bulk("a"), bulk("b")]),
        ),
        (
            &["command", "getkeys", "msetex", "0", "a", "1"],
            err("ERR Invalid arguments specified for command"),
        ),
        (
            &["command", "getkeys", "msetex", "3", "a", "1"],
            err("ERR Invalid arguments specified for command"),
        ),
        (
            &["command", "getkeysandflags", "setrange", "k", "0", "x"],
            array(vec![array(vec![
                bulk("k"),
                array(vec![simple("RW"), simple("update")]),
            ])]),
        ),
    ];
    check(&mut c, steps).await;
    c.finish().await;
}

/// Connect to `leader_port` as a replica and return the connection once the
/// leader has accepted it.
async fn fake_replica(leader_port: u16) -> Client {
    let mut replica = Client::connect(leader_port).await;
    replica
        .send_many(&[
            &["PING"],
            &["REPLCONF", "listening-port", "1"],
            &["REPLCONF", "capa", "psync2"],
            &["PSYNC", "?", "-1"],
        ])
        .await;
    replica.read_until(b"FULLRESYNC").await;
    replica
}

/// Writes go to replicas as Redis rewrites them: an absolute expiry as
/// `PXAT`, `GETSET` as `SET`, a delete that read the value as `DEL`, a
/// `SET` without its `GET`, and nothing for a write that changed nothing.
#[tokio::test]
async fn string_writes_propagate_as_redis() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut c = Client::connect(leader_port).await;
    // Past the snapshot and the `SELECT`.
    assert_eq!(c.call(&["SET", "sync", "1"]).await, ok());
    replica.read_until(&encode(&["SET", "sync", "1"])).await;
    let commands: &[&[&str]] = &[
        &["set", "a", "1", "EXAT", "9999999999"],
        &["set", "a", "2", "GET"],
        &["set", "a", "3", "PXAT", "9999999999000", "GET"],
        &["set", "a", "4", "NX"],
        &["set", "a", "5", "XX"],
        &["set", "a", "6", "IFEQ", "nope"],
        &["set", "a", "7", "IFEQ", "5", "KEEPTTL"],
        &["setnx", "a", "x"],
        &["setnx", "b", "1"],
        &["getset", "b", "2"],
        &["getdel", "b"],
        &["getdel", "b"],
        &["set", "c", "v"],
        &["delex", "c", "IFEQ", "v"],
        &["set", "c", "v"],
        &["delex", "c"],
        &["delex", "c", "IFEQ", "x"],
        &["set", "x", "v", "EXAT", "1"],
        &["set", "c", "v"],
        &["set", "c", "v", "EXAT", "1"],
        &["mset", "d", "1", "e", "2"],
        &["msetnx", "d", "1"],
        &["msetnx", "f", "1"],
        &["msetex", "1", "g", "1", "EXAT", "9999999999"],
        &["msetex", "1", "g", "1", "NX"],
        &["msetex", "1", "g", "2", "XX", "KEEPTTL"],
        &["append", "i", "x"],
        &["append", "i", ""],
        &["setrange", "i", "0", ""],
        &["setrange", "i", "0", "y"],
        &["setrange", "j", "0", ""],
        &["incrby", "n", "5"],
        &["decr", "n"],
        &["decrby", "n", "2"],
        &["incr", "n"],
    ];
    for command in commands {
        c.call(command).await;
    }
    let expected: &[&[&str]] = &[
        &["set", "a", "1", "PXAT", "9999999999000"],
        &["set", "a", "2"],
        &["set", "a", "3", "PXAT", "9999999999000", "GET"],
        &["set", "a", "5", "XX"],
        &["set", "a", "7", "IFEQ", "5", "KEEPTTL"],
        &["setnx", "b", "1"],
        &["SET", "b", "2"],
        &["DEL", "b"],
        &["set", "c", "v"],
        &["DEL", "c"],
        &["set", "c", "v"],
        &["delex", "c"],
        &["set", "c", "v"],
        &["DEL", "c"],
        &["mset", "d", "1", "e", "2"],
        &["msetnx", "f", "1"],
        &["msetex", "1", "g", "1", "EXAT", "9999999999"],
        &["msetex", "1", "g", "2", "XX", "KEEPTTL"],
        &["append", "i", "x"],
        &["append", "i", ""],
        &["setrange", "i", "0", "y"],
        &["incrby", "n", "5"],
        &["decr", "n"],
        &["decrby", "n", "2"],
        &["incr", "n"],
    ];
    let mut frames = Vec::new();
    for frame in expected {
        frames.extend(encode(frame));
    }
    replica.expect_raw(&frames).await;
    c.finish().await;
}

/// `GETEX` goes out as `PEXPIREAT`, `PERSIST` or `DEL`, and `INCRBYFLOAT`
/// and `INCREX` as a `SET` of their result, as Redis rewrites them.
#[tokio::test]
async fn getex_and_float_writes_propagate_as_redis() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut c = Client::connect(leader_port).await;
    // Past the snapshot and the `SELECT`.
    assert_eq!(c.call(&["SET", "sync", "1"]).await, ok());
    replica.read_until(&encode(&["SET", "sync", "1"])).await;
    let commands: &[&[&str]] = &[
        &["set", "g", "v"],
        &["getex", "g"],
        &["getex", "g", "pxat", "4102444800000"],
        &["getex", "g", "exat", "4102444801"],
        &["getex", "g", "persist"],
        &["getex", "g", "persist"],
        &["getex", "missing", "ex", "10"],
        &["getex", "g", "pxat", "1"],
        &["incrbyfloat", "f", "0.1"],
        &["incrbyfloat", "f", "0.2"],
        &["incrbyfloat", "f", "abc"],
        &["increx", "x"],
        &["increx", "x", "byint", "5", "pxat", "4102444800000"],
        &["increx", "x", "byfloat", "1.5", "persist"],
        &["increx", "x", "byfloat", "1", "pxat", "4102444800000"],
        &[
            "increx",
            "x",
            "byfloat",
            "1",
            "pxat",
            "4102444900000",
            "enx",
        ],
        &["increx", "x", "byint", "100", "ubound", "5"],
        &["increx", "x", "byfloat", "100", "ubound", "5", "saturate"],
        &["increx", "x", "pxat", "1"],
        &["increx", "nx", "pxat", "1"],
        &["increx", "y", "exat", "4102444801"],
        // A last write as received: any extra frame above shifts it.
        &["set", "end", "v"],
    ];
    for command in commands {
        c.call(command).await;
    }
    let expected: &[&[&str]] = &[
        &["set", "g", "v"],
        &["PEXPIREAT", "g", "4102444800000"],
        &["PEXPIREAT", "g", "4102444801000"],
        &["PERSIST", "g"],
        &["DEL", "g"],
        &["SET", "f", "0.1", "KEEPTTL"],
        &["SET", "f", "0.3", "KEEPTTL"],
        &["SET", "x", "1", "KEEPTTL"],
        &["SET", "x", "6", "PXAT", "4102444800000"],
        &["SET", "x", "7.5"],
        &["SET", "x", "8.5", "PXAT", "4102444800000"],
        &["SET", "x", "9.5", "KEEPTTL"],
        &["SET", "x", "5", "KEEPTTL"],
        &["DEL", "x"],
        &["SET", "y", "1", "PXAT", "4102444801000"],
        &["set", "end", "v"],
    ];
    let mut frames = Vec::new();
    for frame in expected {
        frames.extend(encode(frame));
    }
    replica.expect_raw(&frames).await;
    c.finish().await;
}

/// A relative expiry goes out as the absolute time it ends at.
#[tokio::test]
async fn relative_expiries_propagate_as_pxat() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut c = Client::connect(leader_port).await;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let cases: &[(&[&str], &[&str], u128)] = &[
        (
            &["SETEX", "k", "100", "v"],
            &["SET", "k", "v", "PXAT"],
            100_000,
        ),
        (
            &["PSETEX", "k", "100000", "v"],
            &["SET", "k", "v", "PXAT"],
            100_000,
        ),
        // Redis rewrites a `SET` of five words in place, keeping its name.
        (
            &["Set", "k", "v", "EX", "100"],
            &["Set", "k", "v", "PXAT"],
            100_000,
        ),
        (
            &["set", "nx", "v", "NX", "EX", "100"],
            &["SET", "nx", "v", "PXAT"],
            100_000,
        ),
        (
            &["set", "k", "w", "PX", "100000", "GET"],
            &["SET", "k", "w", "PXAT"],
            100_000,
        ),
        (
            &["MSETEX", "2", "k", "1", "nx", "2", "XX", "PX", "100000"],
            &["MSETEX", "2", "k", "1", "nx", "2", "XX", "PXAT"],
            100_000,
        ),
        (
            &["MSETEX", "1", "m", "1", "NX", "EX", "100"],
            &["MSETEX", "1", "m", "1", "NX", "PXAT"],
            100_000,
        ),
    ];
    for (command, prefix, ttl) in cases {
        c.call(command).await;
        let mut head = encode(&[*prefix, &["0000000000000"][..]].concat());
        // The frame up to the time's length, then the time.
        head.truncate(head.len() - 15);
        replica.read_until(&head).await;
        let ms: u128 = String::from_utf8(replica.read_exact(15).await[..13].to_vec())
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            ms >= now + ttl && ms < now + ttl + 60_000,
            "{command:?}: {ms}"
        );
        // The leader keeps the time it sent.
        let key = if command[0] == "MSETEX" {
            command[2]
        } else {
            command[1]
        };
        let stored = c.call(&["PEXPIRETIME", key]).await;
        assert_eq!(stored, int(i64::try_from(ms).unwrap()), "{command:?}");
    }
    c.finish().await;
}

/// Every string write, so the replica and AOF tests cover them all.
const WRITES: &[&[&str]] = &[
    &["SET", "set", "v", "EX", "100"],
    &["SET", "set", "w", "XX", "GET", "KEEPTTL"],
    &["SET", "ifeq", "v"],
    &["SET", "ifeq", "w", "IFEQ", "v"],
    &["SET", "ifdne", "v", "IFDNE", "0000000000000000"],
    &["SET", "exat", "v", "EXAT", "9999999999"],
    &["SET", "gone", "v"],
    &["SET", "gone", "v", "EXAT", "1"],
    &["SETNX", "setnx", "v"],
    &["SETEX", "setex", "100", "v"],
    &["PSETEX", "psetex", "100000", "v"],
    &["GETSET", "getset", "v"],
    &["SET", "getdel", "v"],
    &["GETDEL", "getdel"],
    &["SET", "delex", "v"],
    &["DELEX", "delex", "IFEQ", "v"],
    &["SET", "delex2", "v"],
    &["DELEX", "delex2"],
    &["MSET", "mset1", "1", "mset2", "2"],
    &["MSETNX", "msetnx1", "1", "msetnx2", "2"],
    &["MSETEX", "2", "msetex1", "1", "msetex2", "2", "EX", "100"],
    &["MSETEX", "1", "msetex1", "3", "XX", "KEEPTTL"],
    &["APPEND", "append", "ab"],
    &["APPEND", "append", "cd"],
    &["SETRANGE", "setrange", "3", "xy"],
    &["INCRBY", "incr", "10"],
    &["DECR", "incr"],
    &["DECRBY", "incr", "3"],
    &["INCR", "incr"],
    // The second value for `dup` must not expire the first and send a
    // `DEL` that makes the `XX` fail on replay.
    &["MSET", "dup", "0", "dup2", "0"],
    &[
        "MSETEX", "3", "dup", "1", "dup", "2", "dup2", "3", "XX", "PXAT", "1",
    ],
    &["SET", "getex", "v"],
    &["GETEX", "getex", "EX", "100"],
    &["SET", "getex2", "v", "EX", "100"],
    &["GETEX", "getex2", "PERSIST"],
    &["SET", "getex3", "v"],
    &["GETEX", "getex3", "EXAT", "1"],
    &["INCRBYFLOAT", "float", "0.1"],
    &["INCRBYFLOAT", "float", "0.2"],
    &["INCREX", "increx", "BYINT", "5", "EX", "100"],
    &[
        "INCREX",
        "increx2",
        "BYFLOAT",
        "1.5",
        "PXAT",
        "9999999999000",
    ],
    &[
        "INCREX", "increx2", "BYFLOAT", "1", "UBOUND", "2", "SATURATE",
    ],
    &["SET", "increx3", "1"],
    &["INCREX", "increx3", "EXAT", "1"],
];

/// The keys `WRITES` leave, and the ones it deletes.
const KEYS: &[&str] = &[
    "set", "ifeq", "ifdne", "exat", "gone", "setnx", "setex", "psetex", "getset", "getdel",
    "delex", "delex2", "mset1", "mset2", "msetnx1", "msetnx2", "msetex1", "msetex2", "append",
    "setrange", "incr", "dup", "dup2", "getex", "getex2", "getex3", "float", "increx", "increx2",
    "increx3",
];

async fn values(c: &mut Client) -> Value {
    let mget = [&["MGET"][..], KEYS].concat();
    c.call(&mget).await
}

/// Check the expiries `WRITES` leave: the relative ones in seconds, which
/// replay keeps as the absolute time the leader set.
async fn check_expiries(c: &mut Client) {
    for key in [
        "set", "setex", "psetex", "msetex1", "msetex2", "getex", "increx",
    ] {
        let Value::Integer(ttl) = c.call(&["TTL", key]).await else {
            panic!("{key} has no TTL");
        };
        assert!((90..=100).contains(&ttl), "{key}: {ttl}");
    }
    for key in [
        "ifeq", "setnx", "mset1", "append", "setrange", "incr", "getex2", "float",
    ] {
        assert_eq!(c.call(&["TTL", key]).await, int(-1), "{key}");
    }
    assert_eq!(c.call(&["EXPIRETIME", "exat"]).await, int(9_999_999_999));
    assert_eq!(c.call(&["EXPIRETIME", "increx2"]).await, int(9_999_999_999));
}

/// The values `WRITES` leave.
fn expected_values() -> Value {
    let present = |s: &str| bulk(s);
    array(vec![
        present("w"),
        present("w"),
        present("v"),
        present("v"),
        Value::Null,
        present("v"),
        present("v"),
        present("v"),
        present("v"),
        Value::Null,
        Value::Null,
        Value::Null,
        present("1"),
        present("2"),
        present("1"),
        present("2"),
        present("3"),
        present("2"),
        present("abcd"),
        Value::Bulk("\0\0\0xy".into()),
        present("7"),
        Value::Null,
        Value::Null,
        present("v"),
        present("v"),
        Value::Null,
        present("0.3"),
        present("5"),
        present("2"),
        Value::Null,
    ])
}

#[tokio::test]
async fn a_replica_applies_every_string_write() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    // Synced first, so the replica applies the writes from the stream
    // rather than loading them with the snapshot.
    let mut linked = false;
    for _ in 0..250 {
        let Value::Bulk(info) = replica.call(&["INFO", "replication"]).await else {
            panic!("INFO is not a bulk string");
        };
        if info.contains("master_link_status:up") {
            linked = true;
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(linked, "the replica never synced");
    for command in WRITES {
        assert!(
            !matches!(leader.call(command).await, Value::Error(_)),
            "{command:?}"
        );
    }
    assert_eq!(leader.call(&["SET", "end", "1"]).await, ok());
    let mut ended = false;
    for _ in 0..250 {
        if replica.call(&["GET", "end"]).await != Value::Null {
            ended = true;
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(ended, "the writes never reached the replica");
    // The replica first: the leader's reads expire `dup` and `dup2`, and
    // the `DEL`s they send would hide a replica that skipped the `MSETEX`.
    assert_eq!(values(&mut replica).await, expected_values());
    assert_eq!(values(&mut leader).await, expected_values());
    check_expiries(&mut replica).await;
    check_expiries(&mut leader).await;
}

#[tokio::test]
async fn the_aof_replays_every_string_write() {
    let dir = tempdir().unwrap();
    let port = common::start_server_with_aof({
        let dir = dir.path().to_owned();
        move || {
            AofWriter::setup(&dir, "appendonlydir", "appendonly.aof", AppendFsync::Always)
                .unwrap()
                .0
        }
    });
    let mut c = Client::connect(port).await;
    for command in WRITES {
        assert!(
            !matches!(c.call(command).await, Value::Error(_)),
            "{command:?}"
        );
    }
    c.finish().await;
    // No `DEL dup` may come before the `MSETEX`: its `XX` would fail on
    // replay. Checked on the log, as a later `DEL dup2` would hide it.
    let log = fs::read(dir.path().join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap();
    let msetex = WRITES
        .iter()
        .find(|command| command[0] == "MSETEX" && command.contains(&"dup"))
        .map(|command| encode(command))
        .unwrap();
    let at = log
        .windows(msetex.len())
        .position(|w| w == msetex.as_slice())
        .expect("the MSETEX is logged");
    let del = encode(&["DEL", "dup"]);
    assert!(!log[..at].windows(del.len()).any(|w| w == del.as_slice()));
    let mut restored = Client::connect(common::start_server_from_aof(dir.path().to_owned())).await;
    assert_eq!(values(&mut restored).await, expected_values());
    check_expiries(&mut restored).await;
}

/// A replica refuses every string write, and runs every read.
#[tokio::test]
async fn a_replica_refuses_string_writes() {
    let leader_port = common::start_server(None);
    let mut replica = Client::connect(common::start_server(Some(leader_port))).await;
    let readonly = err("READONLY You can't write against a read only replica.");
    for command in WRITES {
        assert_eq!(replica.call(command).await, readonly, "{command:?}");
    }
    for command in [
        &["GET", "k"][..],
        &["MGET", "k"],
        &["STRLEN", "k"],
        &["GETRANGE", "k", "0", "1"],
        &["SUBSTR", "k", "0", "1"],
        &["DIGEST", "k"],
        &["LCS", "k", "j"],
    ] {
        assert!(
            !matches!(replica.call(command).await, Value::Error(_)),
            "{command:?}"
        );
    }
}

/// Every string write touches the keys it writes, failing a `WATCH`.
#[tokio::test]
async fn string_writes_fail_a_watch() {
    let port = common::start_server(None);
    let mut watcher = Client::connect(port).await;
    let mut writer = Client::connect(port).await;
    for command in WRITES {
        // `MSETEX` has its count first.
        let key = if command[0] == "MSETEX" {
            command[2]
        } else {
            command[1]
        };
        assert_eq!(watcher.call(&["WATCH", key]).await, ok());
        assert!(
            !matches!(writer.call(command).await, Value::Error(_)),
            "{command:?}"
        );
        assert_eq!(watcher.call(&["MULTI"]).await, ok());
        assert_eq!(watcher.call(&["PING"]).await, simple("QUEUED"));
        assert_eq!(
            watcher.call(&["EXEC"]).await,
            Value::NullArray,
            "{command:?}"
        );
    }
}

/// `APPEND` to an existing string and `SETRANGE` leave it `raw`, as Redis
/// changes it in place. An `APPEND` that creates the key and `INCR` encode
/// it as `SET` would.
#[tokio::test]
async fn string_writes_leave_the_encoding_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    let cases: &[(&[&str], Value)] = &[
        (&["SET", "a", "1"], ok()),
        (&["APPEND", "a", "2"], int(2)),
        (&["OBJECT", "ENCODING", "a"], bulk("raw")),
        (&["APPEND", "b", "12"], int(2)),
        (&["OBJECT", "ENCODING", "b"], bulk("int")),
        (&["APPEND", "g", "abc"], int(3)),
        (&["OBJECT", "ENCODING", "g"], bulk("embstr")),
        (&["SETRANGE", "c", "0", "12"], int(2)),
        (&["OBJECT", "ENCODING", "c"], bulk("raw")),
        (&["SET", "d", "12"], ok()),
        (&["SETRANGE", "d", "0", "3"], int(2)),
        (&["OBJECT", "ENCODING", "d"], bulk("raw")),
        (&["SET", "h", "12"], ok()),
        (&["SETRANGE", "h", "0", ""], int(2)),
        (&["OBJECT", "ENCODING", "h"], bulk("int")),
        (&["INCR", "a"], int(13)),
        (&["OBJECT", "ENCODING", "a"], bulk("int")),
    ];
    for (command, expected) in cases {
        assert_eq!(&c.call(command).await, expected, "{command:?}");
    }
}

/// In a transaction, every string write counts a relative expiry from the
/// time `EXEC` began, as Redis' `commandTimeSnapshot`.
#[tokio::test]
async fn string_writes_in_a_transaction_count_from_one_time() {
    let mut c = Client::connect(common::start_server(None)).await;
    let mut commands: Vec<&[&str]> = vec![
        &["MULTI"],
        &["SET", "a", "v", "PX", "100000"],
        &["SETEX", "b", "100", "v"],
        &["PSETEX", "c", "100000", "v"],
        &["MSETEX", "1", "d", "v", "PX", "100000"],
        &["SET", "e", "v", "PX", "1"],
        &["SET", "f", "v"],
        &["GETEX", "f", "PX", "100000"],
        &["INCREX", "g", "PX", "100000"],
    ];
    // Enough work that the transaction takes a few milliseconds.
    commands.extend(std::iter::repeat_n(&["MGET", "a", "b", "c", "d"][..], 2000));
    commands.extend([
        &["PTTL", "a"][..],
        &["PTTL", "b"],
        &["PTTL", "c"],
        &["PTTL", "d"],
        &["PTTL", "f"],
        &["PTTL", "g"],
        &["GET", "e"],
        &["EXEC"],
    ]);
    c.send_many(&commands).await;
    let replies = c.replies(commands.len()).await;
    let Some(Value::Array(results)) = replies.last() else {
        panic!("EXEC did not reply an array: {:?}", replies.last());
    };
    assert_eq!(
        results[results.len() - 7..],
        [
            int(100_000),
            int(100_000),
            int(100_000),
            int(100_000),
            int(100_000),
            int(100_000),
            bulk("v")
        ]
    );
    c.finish().await;
}

/// String commands queue in a transaction and run in order.
#[tokio::test]
async fn string_commands_run_in_a_transaction() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["MULTI"]).await, ok());
    for command in [
        &["SET", "k", "1", "GET"][..],
        &["INCRBY", "k", "4"],
        &["APPEND", "k", "x"],
        &["GETRANGE", "k", "0", "0"],
        &["GETDEL", "k"],
        &["MSETNX", "k", "1", "j", "2"],
        &["INCRBYFLOAT", "k", "0.5"],
        &["GETEX", "k", "PERSIST"],
        &["INCREX", "j", "BYINT", "3"],
        &["LCS", "k", "j"],
    ] {
        assert_eq!(c.call(command).await, simple("QUEUED"), "{command:?}");
    }
    assert_eq!(
        c.call(&["EXEC"]).await,
        array(vec![
            Value::Null,
            int(5),
            int(2),
            bulk("5"),
            bulk("5x"),
            int(1),
            bulk("1.5"),
            bulk("1.5"),
            array(vec![int(5), int(3)]),
            bulk("5"),
        ])
    );
    c.finish().await;
}

/// The AOF of an older version may hold a `SET` option it did not read;
/// replay still applies the options this version reads.
#[test]
fn replay_reads_every_set_option() {
    let tmp = tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    let incr = "appendonly.aof.1.incr.aof";
    let mut log = Vec::new();
    for command in [
        &["SET", "a", "v", "EXAT", "9999999999"][..],
        &["SET", "a", "w", "IFEQ", "v", "GET"],
        &["SET", "b", "v", "EXAT", "1"],
        &["SET", "c", "v", "NX"],
        &["SET", "c", "w", "NX"],
        &["SETEX", "d", "100", "v"],
        &["MSETEX", "1", "e", "v", "PXAT", "9999999999999"],
        // Older versions took `01` for an integer, and logged the `INCR`.
        &["SET", "n", "01"],
        &["INCR", "n"],
        // Redis never logs these as received, but runs them from an AOF.
        &["INCRBYFLOAT", "f", "1.5"],
        &["INCREX", "x", "BYINT", "2", "PXAT", "1"],
        // The next command still sees the value with a past deadline.
        &["PERSIST", "x"],
        &["GETEX", "a", "PERSIST"],
    ] {
        log.extend(encode(command));
    }
    fs::write(aof_dir.join(incr), log).unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        format!("file {incr} seq 1 type i\n"),
    )
    .unwrap();
    let (_writer, commands) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    let dbs = std::rc::Rc::new(redis_rs::Databases::default());
    redis_rs::AofReplayer::new(std::rc::Rc::clone(&dbs))
        .replay(&commands)
        .unwrap();
    let store = dbs.db(0);
    let get = |key| store.with_string(key, |v| v.map(|v| v.to_vec())).unwrap();
    assert_eq!(get(b"a").as_deref(), Some(&b"w"[..]));
    assert_eq!(get(b"b"), None);
    assert_eq!(get(b"c").as_deref(), Some(&b"v"[..]));
    assert_eq!(get(b"d").as_deref(), Some(&b"v"[..]));
    assert_eq!(get(b"e").as_deref(), Some(&b"v"[..]));
    assert_eq!(get(b"n").as_deref(), Some(&b"2"[..]));
    assert_eq!(get(b"f").as_deref(), Some(&b"1.5"[..]));
    assert_eq!(get(b"x").as_deref(), Some(&b"2"[..]));
    assert_eq!(store.expiry(b"x"), Some(None));
    assert_eq!(store.expiry(b"a"), Some(None));
}
