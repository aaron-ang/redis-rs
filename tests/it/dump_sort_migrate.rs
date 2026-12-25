//! `DUMP`, `RESTORE`, `SORT`, `SORT_RO` and `MIGRATE`, checked against
//! what Redis 8.12 replies and propagates. The payloads below are what
//! Redis 8.12's `DUMP` returned, so restoring them checks that payloads
//! interoperate.

use crate::common;

use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{array, bulk, encode, err, int, ok, simple, Client, Value};
use redis_rs::{AofSink, AofWriter, AppendFsync, ProtectedAction};
use tokio::time::{sleep, Instant};

/// Redis 8.12's `DUMP` of `RPUSH l a b c`, a quicklist.
const REDIS_LIST: &str = "12010210100000000300816102816202816302ff11005fa2ae9879381022";
/// Redis 8.12's `DUMP` of `ZADD z 1 a 2.5 b`, a listpack.
const REDIS_ZSET: &str = "1114140000000400816102010181620283322e3504ff110043f679301a4f9b6b";
/// Redis 8.12's `DUMP` of a string of 40 `a`s, LZF-compressed.
const REDIS_LZF_STRING: &str = "00c30928016161e01b00016161110058b3383e422ec1a1";

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

/// `parts` as a RESP command, binary-safe.
fn encode_bytes(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        out.extend(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend(b"\r\n");
    }
    out
}

async fn call_bytes(c: &mut Client, parts: &[&[u8]]) -> Value {
    c.raw_write(&encode_bytes(parts)).await;
    c.reply().await
}

/// `DUMP key`, read raw, as the payload is not UTF-8.
async fn dump(c: &mut Client, key: &str) -> Option<Vec<u8>> {
    c.send(&["DUMP", key]).await;
    let header = c.read_until(b"\r\n").await;
    let len: i64 = std::str::from_utf8(&header[1..header.len() - 2])
        .unwrap()
        .parse()
        .unwrap();
    let len = usize::try_from(len).ok()?;
    let mut payload = c.read_exact(len + 2).await;
    payload.truncate(len);
    Some(payload)
}

fn bulks(items: &[&str]) -> Value {
    array(items.iter().map(|item| bulk(item)).collect())
}

fn now_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

#[tokio::test]
async fn dump_and_restore_round_trip_every_type() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["SET", "s", "hello"]).await, ok());
    assert_eq!(c.call(&["SET", "n", "12345"]).await, ok());
    assert_eq!(c.call(&["RPUSH", "l", "a", "b", "c"]).await, int(3));
    assert_eq!(c.call(&["ZADD", "z", "1", "a", "2.5", "b"]).await, int(2));
    c.call(&["XADD", "x", "1-1", "f", "v"]).await;

    // Short strings are written exactly as Redis 8.12 writes them.
    assert_eq!(
        dump(&mut c, "s").await.unwrap(),
        unhex("000568656c6c6f1100f4c8c8e2893f62b6")
    );
    assert_eq!(dump(&mut c, "missing").await, None);

    for key in ["s", "n", "l", "z", "x"] {
        let payload = dump(&mut c, key).await.unwrap();
        let copy = format!("{key}2");
        assert_eq!(
            call_bytes(&mut c, &[b"RESTORE", copy.as_bytes(), b"0", &payload]).await,
            ok()
        );
        assert_eq!(dump(&mut c, &copy).await.unwrap(), payload, "{key}");
    }
    assert_eq!(c.call(&["GET", "n2"]).await, bulk("12345"));
    assert_eq!(
        c.call(&["LRANGE", "l2", "0", "-1"]).await,
        bulks(&["a", "b", "c"])
    );
    assert_eq!(c.call(&["ZSCORE", "z2", "b"]).await, bulk("2.5"));
    assert_eq!(c.call(&["XLEN", "x2"]).await, int(1));
}

/// A list dumps as Redis 8.12 dumps it, byte for byte: a listpack, saved
/// as a quicklist of one packed node.
#[tokio::test]
async fn a_list_dumps_as_redis_dumps_it() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["RPUSH", "l", "a", "b", "c"]).await, int(3));
    assert_eq!(dump(&mut c, "l").await, Some(unhex(REDIS_LIST)));
}

/// Redis 8.12's `DUMP`s with `rdbcompression` on, its default, then off,
/// of: 300 `a`s, 20 `a`s, 21 `a`s, the alphabet, `RPUSH l` of 12
/// elements `element-{i % 4}` then `pad` 5 times, and `ZADD z 1
/// member-one-{q * 20} 2 member-two-{q * 20}`.
const REDIS_COMPRESSED: [&str; 6] = [
    "00c30c412c016161e0ff00e017000161611100dca1d5f6be4da5af",
    "001461616161616161616161616161616161616161611100140e7ccaf71aee4d",
    "00c30615016161e00a0011006ab6a4fceb4a7dd4",
    "001a6162636465666768696a6b6c6d6e6f707172737475767778797a110009a128a047f71dc5",
    "120102c34040413f123f0100000c0098656c656d656e742d30706164e003020019e000190031e00316200be001190032200de00302e001190033e00316200be00119e0bd670119ff110021e8939b41ef0491",
    "11c328404d124d00000004009f6d656d6265722d6f6e652d71e00a0002200101c0220274776fe00d22020201ff11002fc8dbd292a750ec",
];
const REDIS_UNCOMPRESSED: [&str; 6] = [
    "00412c6161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161616161611100b023e644c69b0f07",
    "001461616161616161616161616161616161616161611100140e7ccaf71aee4d",
    "00156161616161616161616161616161616161616161611100805fb2b48e18b6c2",
    "001a6162636465666768696a6b6c6d6e6f707172737475767778797a110009a128a047f71dc5",
    "120102413f3f0100000c0098656c656d656e742d307061647061647061647061647061641998656c656d656e742d317061647061647061647061647061641998656c656d656e742d327061647061647061647061647061641998656c656d656e742d337061647061647061647061647061641998656c656d656e742d307061647061647061647061647061641998656c656d656e742d317061647061647061647061647061641998656c656d656e742d327061647061647061647061647061641998656c656d656e742d337061647061647061647061647061641998656c656d656e742d307061647061647061647061647061641998656c656d656e742d317061647061647061647061647061641998656c656d656e742d327061647061647061647061647061641998656c656d656e742d3370616470616470616470616470616419ff1100425a295909ee0b01",
    "11404d4d00000004009f6d656d6265722d6f6e652d71717171717171717171717171717171717171712001019f6d656d6265722d74776f2d7171717171717171717171717171717171717171200201ff110041e47f5da3e3d1f7",
];

/// `DUMP` compresses strings, list nodes and sorted set listpacks as Redis
/// 8.12 does, byte for byte: a string over 20 bytes, when LZF saves at
/// least 4 bytes. With `rdbcompression` off nothing is compressed, and
/// `DEBUG OBJECT` counts the serialized length either way, as Redis does.
#[tokio::test]
async fn dump_compresses_as_rdbcompression_says() {
    let port = common::start_server_with(None, |config| {
        config.enable_debug_command = ProtectedAction::Yes;
    });
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["CONFIG", "GET", "rdbcompression"]).await,
        bulks(&["rdbcompression", "yes"])
    );
    let a300 = "a".repeat(300);
    let a20 = "a".repeat(20);
    let a21 = "a".repeat(21);
    assert_eq!(c.call(&["SET", "s300", &a300]).await, ok());
    assert_eq!(c.call(&["SET", "s20", &a20]).await, ok());
    assert_eq!(c.call(&["SET", "s21", &a21]).await, ok());
    let alphabet = "abcdefghijklmnopqrstuvwxyz";
    assert_eq!(c.call(&["SET", "alpha", alphabet]).await, ok());
    let elements: Vec<String> = (0..12)
        .map(|i| format!("element-{}{}", i % 4, "pad".repeat(5)))
        .collect();
    let mut rpush = vec!["RPUSH", "l"];
    rpush.extend(elements.iter().map(String::as_str));
    assert_eq!(c.call(&rpush).await, int(12));
    let one = format!("member-one-{}", "q".repeat(20));
    let two = format!("member-two-{}", "q".repeat(20));
    assert_eq!(c.call(&["ZADD", "z", "1", &one, "2", &two]).await, int(2));
    let keys = ["s300", "s20", "s21", "alpha", "l", "z"];
    for (setting, expected, zset_len) in [
        ("yes", REDIS_COMPRESSED, "44"),
        ("no", REDIS_UNCOMPRESSED, "79"),
    ] {
        assert_eq!(
            c.call(&["CONFIG", "SET", "rdbcompression", setting]).await,
            ok()
        );
        for (key, payload) in keys.iter().zip(expected) {
            let payload = unhex(payload);
            assert_eq!(
                dump(&mut c, key).await.as_ref(),
                Some(&payload),
                "{setting} {key}"
            );
            let copy = format!("{key}-copy");
            let restore = [&b"RESTORE"[..], copy.as_bytes(), b"0", &payload];
            assert_eq!(call_bytes(&mut c, &restore).await, ok());
            assert_eq!(dump(&mut c, &copy).await, Some(payload), "{setting} {copy}");
            assert_eq!(c.call(&["DEL", &copy]).await, int(1));
        }
        let Value::String(object) = c.call(&["DEBUG", "OBJECT", "z"]).await else {
            panic!("DEBUG OBJECT replies with a status");
        };
        assert!(
            object.contains(&format!(" serializedlength:{zset_len} ")),
            "{object}"
        );
    }
}

/// Redis 8.12's `DUMP` of `ZADD s -inf a 0.1 -5 1e300 c -2.5e-10 d
/// 9007199254740993 e -0 f 123456789012345678901 g`, a listpack.
const REDIS_ZSET_SCORES: &str = "11405c5c0000000e00816102842d696e6605816402882d322e35652d3130098166020001dffb0283302e3104816502f400000000000020000981670295313233343536373839303132333435363830303030168163028631652b33303007ff110061fcb853dbc55318";

/// A sorted set Redis holds as a listpack dumps as Redis 8.12 dumps it,
/// byte for byte: that listpack, each member then its score as Redis
/// prints it, stored as an integer if it reads as one.
#[tokio::test]
async fn a_small_sorted_set_dumps_as_redis_dumps_it() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["ZADD", "z", "1", "a", "2.5", "b"]).await, int(2));
    assert_eq!(dump(&mut c, "z").await, Some(unhex(REDIS_ZSET)));
    let scores = [
        "ZADD",
        "s",
        "-inf",
        "a",
        "0.1",
        "-5",
        "1e300",
        "c",
        "-2.5e-10",
        "d",
        "9007199254740993",
        "e",
        "-0",
        "f",
        "123456789012345678901",
        "g",
    ];
    assert_eq!(c.call(&scores).await, int(7));
    assert_eq!(dump(&mut c, "s").await, Some(unhex(REDIS_ZSET_SCORES)));
}

/// Redis 8.12's `DUMP` of a sorted set of 200 members, as
/// tests/fixtures/make-zset-200-dump.sh writes it.
const REDIS_BIG_ZSET: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/redis-8.12-zset-200.dump"
));

/// A sorted set too large for a listpack dumps as Redis 8.12 dumps it,
/// byte for byte: each member and its binary score, from the highest
/// score down, and members of equal score from the greatest down.
#[tokio::test]
async fn a_large_sorted_set_dumps_as_redis_dumps_it() {
    let mut c = Client::connect(common::start_server(None)).await;
    let mut zadd = vec!["ZADD".to_owned(), "big".to_owned()];
    for i in 0..200 {
        zadd.extend([(i % 50).to_string(), format!("m{i}")]);
    }
    let parts: Vec<&str> = zadd.iter().map(String::as_str).collect();
    assert_eq!(c.call(&parts).await, int(200));
    assert_eq!(dump(&mut c, "big").await, Some(REDIS_BIG_ZSET.to_vec()));
}

#[tokio::test]
async fn restore_reads_payloads_from_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    for (key, payload) in [
        ("l", REDIS_LIST),
        ("z", REDIS_ZSET),
        ("s", REDIS_LZF_STRING),
    ] {
        assert_eq!(
            call_bytes(&mut c, &[b"RESTORE", key.as_bytes(), b"0", &unhex(payload)]).await,
            ok()
        );
    }
    assert_eq!(
        c.call(&["LRANGE", "l", "0", "-1"]).await,
        bulks(&["a", "b", "c"])
    );
    assert_eq!(
        c.call(&["ZRANGE", "z", "0", "-1"]).await,
        bulks(&["a", "b"])
    );
    assert_eq!(c.call(&["ZSCORE", "z", "b"]).await, bulk("2.5"));
    assert_eq!(c.call(&["GET", "s"]).await, bulk(&"a".repeat(40)));
}

#[tokio::test]
async fn restore_errors_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    let payload = unhex(REDIS_LIST);
    let restore = |key: &'static str, ttl: &'static str, opts: &'static [&'static str]| {
        let mut parts: Vec<Vec<u8>> = vec![b"RESTORE".to_vec(), key.into(), ttl.into()];
        parts.push(payload.clone());
        parts.extend(opts.iter().map(|o| o.as_bytes().to_vec()));
        parts
    };
    let cases: &[(Vec<Vec<u8>>, Value)] = &[
        (restore("k", "0", &[]), ok()),
        (
            restore("k", "0", &[]),
            err("BUSYKEY Target key name already exists."),
        ),
        (
            restore("k", "-1", &["REPLACE"]),
            err("ERR Invalid TTL value, must be >= 0"),
        ),
        (
            restore("k", "x", &["REPLACE"]),
            err("ERR value is not an integer or out of range"),
        ),
        (
            restore("k", "0", &["REPLACE", "IDLETIME", "-1"]),
            err("ERR Invalid IDLETIME value, must be >= 0"),
        ),
        (
            restore("k", "0", &["REPLACE", "FREQ", "256"]),
            err("ERR Invalid FREQ value, must be >= 0 and <= 255"),
        ),
        (
            restore("k", "0", &["REPLACE", "IDLETIME", "1", "FREQ", "1"]),
            err("ERR syntax error"),
        ),
        (restore("k", "0", &["BOGUS"]), err("ERR syntax error")),
        (
            restore("k", "0", &["REPLACE", "ABSTTL", "IDLETIME", "5"]),
            ok(),
        ),
        (
            restore("k2", "9223372036854775807", &[]),
            err("ERR invalid expire time in 'restore' command"),
        ),
    ];
    for (parts, expected) in cases {
        let parts: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
        assert_eq!(&call_bytes(&mut c, &parts).await, expected, "{parts:?}");
    }
    let mut bad = payload.clone();
    *bad.last_mut().unwrap() ^= 1;
    assert_eq!(
        call_bytes(&mut c, &[b"RESTORE", b"k3", b"0", &bad]).await,
        err("ERR DUMP payload version or checksum are wrong")
    );
    // A payload whose checksum is zero is not checked, as in Redis.
    let mut unchecked = payload[..payload.len() - 8].to_vec();
    unchecked.extend([0; 8]);
    assert_eq!(
        call_bytes(&mut c, &[b"RESTORE", b"k3", b"0", &unchecked]).await,
        ok()
    );
    let mut garbage = vec![0x12, 0xff, 0xff];
    garbage.extend(&payload[payload.len() - 10..payload.len() - 8]);
    garbage.extend([0; 8]);
    assert_eq!(
        call_bytes(&mut c, &[b"RESTORE", b"k4", b"0", &garbage]).await,
        err("ERR Bad data format")
    );
    // A sorted set with a repeated member or a NaN score, which Redis
    // refuses to load.
    for (second, score) in [(b'a', 1.0_f64), (b'b', f64::NAN)] {
        let mut zset = vec![5, 2, 1, b'a'];
        zset.extend(1.0_f64.to_le_bytes());
        zset.extend([1, second]);
        zset.extend(score.to_le_bytes());
        zset.extend([17, 0]);
        zset.extend([0; 8]);
        assert_eq!(
            call_bytes(&mut c, &[b"RESTORE", b"k4", b"0", &zset]).await,
            err("ERR Bad data format")
        );
    }
    // An expiry already past stores nothing, but replaces the key.
    assert_eq!(
        call_bytes(
            &mut c,
            &[b"RESTORE", b"k", b"1", &payload, b"ABSTTL", b"REPLACE"]
        )
        .await,
        ok()
    );
    assert_eq!(c.call(&["EXISTS", "k", "k4"]).await, int(0));
}

#[tokio::test]
async fn restore_refuses_bad_packed_sorted_sets() {
    let mut c = Client::connect(common::start_server(None)).await;
    // A NaN score or a repeated member in a packed sorted set (a listpack
    // of member, score), as
    // Redis refuses them with sanitize-dump-payload; the last is valid.
    for (entries, count, expected) in [
        (&[0x81, b'a', 2, 0x83, b'n', b'a', b'n', 4][..], 2, None),
        (&[0x81, b'a', 2, 0x01, 1, 0x81, b'a', 2, 0x02, 1], 4, None),
        (
            &[0x81, b'a', 2, 0x01, 1, 0x81, b'b', 2, 0x02, 1],
            4,
            Some(ok()),
        ),
    ] {
        let total = u32::try_from(4 + 2 + entries.len() + 1).unwrap();
        let mut listpack = total.to_le_bytes().to_vec();
        listpack.extend([count, 0]);
        listpack.extend(entries);
        listpack.push(0xff);
        let mut zset = vec![17, u8::try_from(listpack.len()).unwrap()];
        zset.extend(listpack);
        zset.extend([17, 0]);
        zset.extend([0; 8]);
        assert_eq!(
            call_bytes(&mut c, &[b"RESTORE", b"k5", b"0", &zset]).await,
            expected.unwrap_or_else(|| err("ERR Bad data format"))
        );
    }
    assert_eq!(
        c.call(&["ZRANGE", "k5", "0", "-1"]).await,
        bulks(&["a", "b"])
    );
    assert_eq!(c.call(&["ZSCORE", "k5", "b"]).await, bulk("2"));
}

#[tokio::test]
async fn restore_wakes_blocked_readers_and_touches_watch() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut popper = Client::connect(port).await;
    let mut reader = Client::connect(port).await;
    let mut watcher = Client::connect(port).await;
    assert_eq!(c.call(&["RPUSH", "src", "a"]).await, int(1));
    c.call(&["XADD", "xsrc", "1-1", "f", "v"]).await;
    let list = dump(&mut c, "src").await.unwrap();
    let stream = dump(&mut c, "xsrc").await.unwrap();

    popper.send(&["BLPOP", "l", "0"]).await;
    reader
        .send(&["XREAD", "BLOCK", "0", "STREAMS", "x", "0"])
        .await;
    assert_eq!(watcher.call(&["WATCH", "l"]).await, ok());
    assert_eq!(watcher.call(&["MULTI"]).await, ok());
    assert_eq!(watcher.call(&["GET", "other"]).await, simple("QUEUED"));
    sleep(Duration::from_millis(50)).await;

    assert_eq!(
        call_bytes(&mut c, &[b"RESTORE", b"l", b"0", &list]).await,
        ok()
    );
    assert_eq!(
        call_bytes(&mut c, &[b"RESTORE", b"x", b"0", &stream]).await,
        ok()
    );
    assert_eq!(popper.reply().await, bulks(&["l", "a"]));
    assert_eq!(
        reader.reply().await,
        array(vec![array(vec![
            bulk("x"),
            array(vec![array(vec![bulk("1-1"), bulks(&["f", "v"])])]),
        ])])
    );
    assert_eq!(watcher.call(&["EXEC"]).await, Value::NullArray);

    // Inside MULTI, it is queued and runs with EXEC.
    assert_eq!(c.call(&["MULTI"]).await, ok());
    assert_eq!(
        call_bytes(&mut c, &[b"RESTORE", b"m", b"0", &list]).await,
        simple("QUEUED")
    );
    assert_eq!(c.call(&["EXEC"]).await, array(vec![ok()]));
    assert_eq!(c.call(&["LRANGE", "m", "0", "-1"]).await, bulks(&["a"]));
}

/// The keys the `SORT` cases read: lists, a sorted set, and the strings
/// their `BY` and `GET` patterns name.
async fn sort_fixture(c: &mut Client) {
    c.call(&["RPUSH", "l", "3", "1", "2", "10", "-1.5", "1e1", "0x10"])
        .await;
    c.call(&["RPUSH", "la", "b", "a", "c", "B", "aa", ""]).await;
    c.call(&["ZADD", "z", "3", "c", "1", "a", "2", "b", "2", "bb"])
        .await;
    c.call(&["RPUSH", "lw", "1", "2", "3"]).await;
    for (key, value) in [
        ("w_a", "3"),
        ("w_b", "1"),
        ("w_c", "2"),
        ("o_a", "A"),
        ("o_b", "B"),
        ("n_1", "5"),
        ("n_2", "5"),
        ("n_3", "-1"),
        ("s_1", "zz"),
        ("s_3", "aa"),
        ("str", "v"),
    ] {
        assert_eq!(c.call(&["SET", key, value]).await, ok());
    }
}

#[tokio::test]
async fn sort_and_sort_ro_reply_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    sort_fixture(&mut c).await;
    let wrongtype = "WRONGTYPE Operation against a key holding the wrong kind of value";
    let not_double = "ERR One or more scores can't be converted into double";
    let cases: &[(&[&str], Value)] = &[
        (
            &["SORT", "l"],
            bulks(&["-1.5", "1", "2", "3", "10", "1e1", "0x10"]),
        ),
        (
            &["SORT", "l", "DESC"],
            bulks(&["0x10", "1e1", "10", "3", "2", "1", "-1.5"]),
        ),
        (
            &["SORT", "l", "ALPHA"],
            bulks(&["-1.5", "0x10", "1", "10", "1e1", "2", "3"]),
        ),
        (&["SORT", "l", "LIMIT", "1", "3"], bulks(&["1", "2", "3"])),
        (&["SORT", "l", "LIMIT", "-5", "2"], bulks(&["-1.5", "1"])),
        (&["SORT", "l", "LIMIT", "100", "2"], bulks(&[])),
        (
            &["SORT", "l", "LIMIT", "2", "-1"],
            bulks(&["2", "3", "10", "1e1", "0x10"]),
        ),
        (
            &["SORT", "l", "LIMIT", "x", "1"],
            err("ERR value is not an integer or out of range"),
        ),
        (&["SORT", "l", "LIMIT", "1"], err("ERR syntax error")),
        (&["SORT", "la"], err(not_double)),
        (
            &["SORT", "la", "ALPHA", "DESC"],
            bulks(&["c", "b", "aa", "a", "B", ""]),
        ),
        (
            &["SORT", "z", "BY", "nosort", "DESC", "LIMIT", "1", "2"],
            bulks(&["bb", "b"]),
        ),
        (&["SORT", "z", "BY", "w_*"], bulks(&["bb", "b", "c", "a"])),
        (
            &["SORT", "z", "ALPHA", "BY", "o_*", "DESC"],
            bulks(&["b", "a", "bb", "c"]),
        ),
        (
            &[
                "SORT", "z", "BY", "w_*", "GET", "#", "GET", "o_*", "GET", "w_*->f",
            ],
            array(vec![
                bulk("bb"),
                Value::Null,
                Value::Null,
                bulk("b"),
                bulk("B"),
                Value::Null,
                bulk("c"),
                Value::Null,
                Value::Null,
                bulk("a"),
                bulk("A"),
                Value::Null,
            ]),
        ),
        (&["SORT", "lw", "BY", "n_*"], bulks(&["3", "1", "2"])),
        (
            &["SORT", "lw", "BY", "n_*", "DESC"],
            bulks(&["2", "1", "3"]),
        ),
        (
            &["SORT", "lw", "BY", "s_*", "ALPHA"],
            bulks(&["2", "3", "1"]),
        ),
        (&["SORT", "missing"], bulks(&[])),
        (&["SORT", "str"], err(wrongtype)),
        (&["SORT", "l", "foo"], err("ERR syntax error")),
        (&["SORT_RO", "l", "STORE", "x"], err("ERR syntax error")),
        (
            &["SORT_RO", "lw", "DESC", "LIMIT", "0", "2"],
            bulks(&["3", "2"]),
        ),
        (
            &[
                "SORT", "z", "GET", "o_*", "GET", "#", "ALPHA", "STORE", "dst",
            ],
            int(8),
        ),
        (
            &["LRANGE", "dst", "0", "-1"],
            bulks(&["A", "a", "B", "b", "", "bb", "", "c"]),
        ),
        (&["SET", "dst2", "x", "PX", "100000"], ok()),
        (&["SORT", "lw", "STORE", "dst2"], int(3)),
        (&["LRANGE", "dst2", "0", "-1"], bulks(&["1", "2", "3"])),
        (&["SORT", "lw", "LIMIT", "5", "1", "STORE", "dst2"], int(0)),
        (&["EXISTS", "dst2"], int(0)),
    ];
    for (command, expected) in cases {
        assert_eq!(&c.call(command).await, expected, "{command:?}");
    }
}

/// A created key counts as just accessed, unless `RESTORE`'s `IDLETIME`
/// says otherwise; Redis 8.12 reports the same idle times.
#[tokio::test]
async fn restore_and_sort_store_set_the_idle_time() {
    let mut c = Client::connect(common::start_server(None)).await;
    let list = unhex(REDIS_LIST);
    for (opts, idle) in [
        (&[][..], 0),
        (&[&b"IDLETIME"[..], b"1000"], 1000),
        (&[&b"IDLETIME"[..], b"20000000"], 3_222_784),
    ] {
        let mut parts = vec![&b"RESTORE"[..], b"k", b"0", &list, b"REPLACE"];
        parts.extend(opts);
        assert_eq!(call_bytes(&mut c, &parts).await, ok());
        assert_idle(&mut c, "k", idle).await;
    }
    // Refused with BUSYKEY, it still counts as an access, as Redis'
    // `lookupKeyWrite`.
    let busy = call_bytes(&mut c, &[&b"RESTORE"[..], b"k", b"0", &list]).await;
    assert!(matches!(busy, Value::Error(e) if e.starts_with("BUSYKEY")));
    assert_idle(&mut c, "k", 0).await;
    assert_eq!(
        c.call(&["SORT", "k", "ALPHA", "STORE", "dst"]).await,
        int(3)
    );
    assert_idle(&mut c, "dst", 0).await;
}

/// `key`'s idle time is `idle`, or a second more if the clock ticked.
async fn assert_idle(c: &mut Client, key: &str, idle: i64) {
    let Value::Integer(got) = c.call(&["OBJECT", "IDLETIME", key]).await else {
        panic!("OBJECT IDLETIME is not an integer");
    };
    assert!((idle..=idle + 1).contains(&got), "{key}: {got}, not {idle}");
}

#[tokio::test]
async fn sort_store_wakes_a_blocked_pop() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut popper = Client::connect(port).await;
    c.call(&["RPUSH", "src", "2", "1"]).await;
    let id = popper.id().await;
    popper.send(&["BLPOP", "dst", "0"]).await;
    c.wait_until_blocked(id).await;
    assert_eq!(c.call(&["SORT", "src", "STORE", "dst"]).await, int(2));
    assert_eq!(popper.reply().await, bulks(&["dst", "1"]));
    assert_eq!(c.call(&["LRANGE", "dst", "0", "-1"]).await, bulks(&["2"]));
}

/// Connect to `leader_port` as a replica, and return the connection once
/// the leader's stream has reached a `SET sync 1` sent after it.
async fn fake_replica(leader_port: u16, c: &mut Client) -> Client {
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
    sleep(Duration::from_millis(100)).await;
    assert_eq!(c.call(&["SET", "sync", "1"]).await, ok());
    replica.read_until(&encode(&["SET", "sync", "1"])).await;
    replica
}

/// The frames the writes in `writes_to_propagate` should propagate, but
/// for `RESTORE`'s absolute expiry, which is returned to be checked.
async fn writes_to_propagate(c: &mut Client, target_port: u16) -> Vec<u8> {
    let list = unhex(REDIS_LIST);
    let mut expected = Vec::new();
    // No TTL: as sent.
    assert_eq!(call_bytes(c, &[b"RESTORE", b"r", b"0", &list]).await, ok());
    expected.extend(encode_bytes(&[b"RESTORE", b"r", b"0", &list]));
    // Already expired, replacing nothing: nothing.
    assert_eq!(
        call_bytes(c, &[b"RESTORE", b"gone", b"1", &list, b"ABSTTL"]).await,
        ok()
    );
    // Already expired, replacing a key: its deletion.
    assert_eq!(
        call_bytes(c, &[b"RESTORE", b"r", b"1", &list, b"ABSTTL", b"REPLACE"]).await,
        ok()
    );
    expected.extend(encode(&["DEL", "r"]));
    // Sorting without STORE changes nothing.
    assert_eq!(c.call(&["RPUSH", "src", "2", "1"]).await, int(2));
    expected.extend(encode(&["RPUSH", "src", "2", "1"]));
    assert_eq!(c.call(&["SORT", "src"]).await, bulks(&["1", "2"]));
    assert_eq!(c.call(&["SORT_RO", "src"]).await, bulks(&["1", "2"]));
    assert_eq!(c.call(&["SORT", "src", "STORE", "dst"]).await, int(2));
    expected.extend(encode(&["SORT", "src", "STORE", "dst"]));
    // Emptying a destination that does not exist changes nothing.
    assert_eq!(c.call(&["SORT", "none", "STORE", "nodst"]).await, int(0));
    assert_eq!(c.call(&["SORT", "none", "STORE", "dst"]).await, int(0));
    expected.extend(encode(&["SORT", "none", "STORE", "dst"]));
    // MIGRATE is propagated as the deletion of the keys it moved.
    let port = target_port.to_string();
    assert_eq!(c.call(&["SET", "m1", "a"]).await, ok());
    assert_eq!(c.call(&["SET", "m2", "b"]).await, ok());
    expected.extend(encode(&["SET", "m1", "a"]));
    expected.extend(encode(&["SET", "m2", "b"]));
    let migrate = ["MIGRATE", "127.0.0.1", &port, "", "0", "1000", "KEYS"];
    let with_keys = |keys: &[&'static str]| {
        let mut parts = migrate.to_vec();
        parts.extend(keys);
        parts
    };
    assert_eq!(c.call(&with_keys(&["m1", "nokey"])).await, ok());
    expected.extend(encode(&["DEL", "m1"]));
    let mut copy = with_keys(&["m2"]);
    copy.insert(6, "COPY");
    assert_eq!(c.call(&copy).await, ok());
    assert_eq!(c.call(&with_keys(&["nokey"])).await, simple("NOKEY"));
    expected
}

#[tokio::test]
async fn writes_reach_replicas_as_redis_propagates_them() {
    let target = common::start_server(None);
    let leader_port = common::start_server(None);
    let mut c = Client::connect(leader_port).await;
    let mut replica = fake_replica(leader_port, &mut c).await;

    let expected = writes_to_propagate(&mut c, target).await;
    replica.expect_raw(&expected).await;

    // A relative TTL is sent as the absolute expiry it gave.
    let before = now_ms();
    let list = unhex(REDIS_LIST);
    assert_eq!(
        call_bytes(&mut c, &[b"RESTORE", b"t", b"100000", &list]).await,
        ok()
    );
    let frame = replica.read_until(b"ABSTTL\r\n").await;
    let parts: Vec<&[u8]> = frame.split(|&b| b == b'\n').collect();
    let at: u64 = std::str::from_utf8(parts[6].strip_suffix(b"\r").unwrap())
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        (before + 100_000..=now_ms() + 100_000).contains(&at),
        "{at}"
    );
    assert!(frame.starts_with(b"*5\r\n$7\r\nRESTORE\r\n$1\r\nt\r\n"));
    c.finish().await;
}

#[tokio::test]
async fn a_replica_applies_the_writes_and_refuses_them_from_clients() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let target = common::start_server(None);
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    for attempt in 0.. {
        assert!(attempt < 100, "replica never synced");
        assert_eq!(leader.call(&["SET", "warmup", "1"]).await, ok());
        sleep(Duration::from_millis(20)).await;
        if replica.call(&["GET", "warmup"]).await != Value::Null {
            break;
        }
    }
    writes_to_propagate(&mut leader, target).await;
    assert_eq!(leader.call(&["SET", "done", "1"]).await, ok());
    for _ in 0..100 {
        if replica.call(&["GET", "done"]).await != Value::Null {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(replica.call(&["EXISTS", "r", "dst", "m1"]).await, int(0));
    assert_eq!(replica.call(&["GET", "m2"]).await, bulk("b"));

    let readonly = err("READONLY You can't write against a read only replica.");
    let list = unhex(REDIS_LIST);
    assert_eq!(
        call_bytes(&mut replica, &[b"RESTORE", b"x", b"0", &list]).await,
        readonly
    );
    assert_eq!(replica.call(&["SORT", "src"]).await, readonly);
    assert_eq!(
        replica
            .call(&["MIGRATE", "127.0.0.1", "1", "m2", "0", "10"])
            .await,
        readonly
    );
    // Reads are served.
    assert_eq!(replica.call(&["SORT_RO", "src"]).await, bulks(&["1", "2"]));
    assert!(dump(&mut replica, "m2").await.is_some());
}

/// Collects what the server writes to its AOF.
#[derive(Clone, Default)]
struct SharedSink(Arc<Mutex<Vec<u8>>>);

impl Write for SharedSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl AofSink for SharedSink {
    fn sync_data(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn writes_reach_the_aof_as_redis_logs_them() {
    let target = common::start_server(None);
    let sink = SharedSink::default();
    let port = common::start_server_with_aof({
        let sink = sink.clone();
        move || AofWriter::with_sink(sink, AppendFsync::Always)
    });
    let mut c = Client::connect(port).await;
    // The AOF names the database before its first write.
    let mut expected = encode(&["SELECT", "0"]);
    expected.extend(writes_to_propagate(&mut c, target).await);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let written = sink.0.lock().unwrap().clone();
        if written.len() >= expected.len() || Instant::now() > deadline {
            assert_eq!(
                String::from_utf8_lossy(&written),
                String::from_utf8_lossy(&expected)
            );
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    c.finish().await;
}

/// `MIGRATE 127.0.0.1 port key 0 1000 opts...`.
async fn migrate(c: &mut Client, port: u16, key: &str, opts: &[&str]) -> Value {
    migrate_to(c, port, key, "0", opts).await
}

async fn migrate_to(c: &mut Client, port: u16, key: &str, db: &str, opts: &[&str]) -> Value {
    let port = port.to_string();
    let mut parts = vec!["MIGRATE", "127.0.0.1", &port, key, db, "1000"];
    parts.extend(opts);
    c.call(&parts).await
}

#[tokio::test]
async fn migrate_moves_keys_as_redis() {
    let port = common::start_server(None);
    let mut target = Client::connect(port).await;
    let mut c = Client::connect(common::start_server(None)).await;

    assert_eq!(c.call(&["SET", "a", "1"]).await, ok());
    assert_eq!(c.call(&["RPUSH", "l", "x", "y"]).await, int(2));
    assert_eq!(c.call(&["SET", "t", "v", "PX", "100000"]).await, ok());
    assert_eq!(migrate(&mut c, port, "a", &[]).await, ok());
    assert_eq!(c.call(&["EXISTS", "a"]).await, int(0));
    assert_eq!(target.call(&["GET", "a"]).await, bulk("1"));
    assert_eq!(migrate(&mut c, port, "a", &[]).await, simple("NOKEY"));
    assert_eq!(
        migrate(&mut c, port, "", &["COPY", "KEYS", "l", "t", "nokey"]).await,
        ok()
    );
    assert_eq!(c.call(&["EXISTS", "l", "t"]).await, int(2));
    assert_eq!(
        target.call(&["LRANGE", "l", "0", "-1"]).await,
        bulks(&["x", "y"])
    );
    assert_eq!(target.call(&["GET", "t"]).await, bulk("v"));
    // The TTL left is sent, and only keys with one get one.
    let Value::Integer(ttl) = target.call(&["PTTL", "t"]).await else {
        panic!("PTTL is not an integer");
    };
    assert!((1..=100_000).contains(&ttl), "{ttl}");
    assert_eq!(target.call(&["PTTL", "l"]).await, int(-1));
    assert_eq!(
        migrate(&mut c, port, "l", &[]).await,
        err("ERR Target instance replied with error: BUSYKEY Target key name already exists.")
    );
    assert_eq!(c.call(&["EXISTS", "l"]).await, int(1));
    assert_eq!(
        migrate(&mut c, port, "", &["REPLACE", "KEYS", "l", "t"]).await,
        ok()
    );
    assert_eq!(c.call(&["EXISTS", "l", "t"]).await, int(0));
    assert_eq!(
        migrate(&mut c, port, "x", &["KEYS", "l"]).await,
        err("ERR When using MIGRATE KEYS option, the key argument must be set to the empty string")
    );
    for opts in [&["BOGUS"][..], &["AUTH"], &["AUTH2", "u"]] {
        assert_eq!(
            migrate(&mut c, port, "x", opts).await,
            err("ERR syntax error")
        );
    }
    assert_eq!(
        c.call(&["MIGRATE", "127.0.0.1", "1", "x", "zero", "1000"])
            .await,
        err("ERR value is not an integer or out of range")
    );
    // The target refuses the AUTH, so the key stays.
    assert_eq!(c.call(&["SET", "b", "2"]).await, ok());
    let Value::Error(e) = migrate(&mut c, port, "b", &["AUTH", "pw"]).await else {
        panic!("AUTH was accepted");
    };
    assert!(
        e.starts_with("ERR Target instance replied with error: "),
        "{e}"
    );
    assert_eq!(c.call(&["EXISTS", "b"]).await, int(1));
}

#[tokio::test]
async fn migrate_moves_keys_between_databases() {
    let port = common::start_server(None);
    let mut target = Client::connect(port).await;
    let mut c = Client::connect(common::start_server(None)).await;

    // The keys come from the selected database.
    assert_eq!(c.call(&["SELECT", "2"]).await, ok());
    for key in ["a", "b", "c"] {
        assert_eq!(c.call(&["SET", key, key]).await, ok());
    }
    assert_eq!(migrate_to(&mut c, port, "a", "3", &[]).await, ok());
    assert_eq!(c.call(&["EXISTS", "a"]).await, int(0));
    assert_eq!(target.call(&["EXISTS", "a"]).await, int(0));
    assert_eq!(target.call(&["SELECT", "3"]).await, ok());
    assert_eq!(target.call(&["GET", "a"]).await, bulk("a"));
    // The cached connection selects again for another database.
    assert_eq!(migrate_to(&mut c, port, "b", "0", &[]).await, ok());
    assert_eq!(target.call(&["EXISTS", "b"]).await, int(0));
    assert_eq!(target.call(&["SELECT", "0"]).await, ok());
    assert_eq!(target.call(&["GET", "b"]).await, bulk("b"));
    // A database the target lacks fails, and the key stays.
    assert_eq!(
        migrate_to(&mut c, port, "c", "99", &[]).await,
        err("ERR Target instance replied with error: ERR DB index is out of range")
    );
    assert_eq!(c.call(&["GET", "c"]).await, bulk("c"));
}

#[tokio::test]
async fn migrate_reports_an_unreachable_target() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["SET", "b", "2"]).await, ok());
    // A refused connection fails at its first write, as in Redis. The
    // port is bound but never listened on, so connections to it are
    // refused, and no other socket can take it meanwhile.
    let refusing = tokio::net::TcpSocket::new_v4().unwrap();
    refusing.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = refusing.local_addr().unwrap().port().to_string();
    assert_eq!(
        c.call(&["MIGRATE", "127.0.0.1", &port, "b", "0", "100"])
            .await,
        err("IOERR error or timeout writing to target instance")
    );
    assert_eq!(
        c.call(&["MIGRATE", "no.such.host.invalid", "1", "b", "0", "100"])
            .await,
        err("IOERR error or timeout connecting to the client")
    );
    assert_eq!(c.call(&["EXISTS", "b"]).await, int(1));
}

/// `rdb_changes_since_last_save` from `INFO`.
async fn changes(c: &mut Client) -> i64 {
    let Value::Bulk(info) = c.call(&["INFO"]).await else {
        panic!("INFO is not a bulk string");
    };
    info.lines()
        .find_map(|l| l.strip_prefix("rdb_changes_since_last_save:"))
        .unwrap()
        .parse()
        .unwrap()
}

/// Each `RESTORE` that stores or deletes a key counts as a change since
/// the last save, as Redis counts it.
#[tokio::test]
async fn restore_counts_its_changes_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    let payload = unhex(REDIS_LIST);
    let restores: &[(&[&[u8]], i64)] = &[
        (&[b"0"], 1),
        (&[b"0", b"REPLACE"], 2),
        // A time that has passed deletes the key there.
        (&[b"1", b"ABSTTL", b"REPLACE"], 3),
        (&[b"1", b"ABSTTL", b"REPLACE"], 3),
    ];
    for &(options, expected) in restores {
        let mut parts: Vec<&[u8]> = vec![b"RESTORE", b"k", options[0], &payload];
        parts.extend(&options[1..]);
        assert_eq!(call_bytes(&mut c, &parts).await, ok(), "{options:?}");
        assert_eq!(changes(&mut c).await, expected, "{options:?}");
    }
    c.finish().await;
}

/// As in Redis, `MIGRATE` holds every client until the target replies, so
/// a write sent meanwhile runs after the source key is deleted and keeps
/// its value, rather than being deleted with the key the target took.
#[tokio::test]
async fn a_write_during_migrate_runs_after_it_and_keeps_its_value() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["SET", "k", "old"]).await, ok());

    let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_port = target.local_addr().unwrap().port().to_string();
    let (got_tx, got) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel::<()>();
    let fake = tokio::spawn(async move {
        let (conn, _) = target.accept().await.unwrap();
        let mut conn = Client::from(conn);
        conn.read_until(b"RESTORE").await;
        got_tx.send(()).unwrap();
        release_rx.await.unwrap();
        // For the `SELECT` a new connection sends first, then `RESTORE`.
        conn.raw_write(b"+OK\r\n+OK\r\n").await;
        conn
    });

    c.send(&["MIGRATE", "127.0.0.1", &target_port, "k", "0", "5000"])
        .await;
    // Also fails, rather than hangs, if MIGRATE never reaches the target.
    tokio::time::timeout(Duration::from_secs(5), got)
        .await
        .expect("MIGRATE sends RESTORE to the target")
        .unwrap();
    // Sent while the target has not replied.
    let mut writer = Client::connect(port).await;
    writer.send(&["SET", "k", "new"]).await;
    let mut deleter = Client::connect(port).await;
    deleter.send(&["SET", "gone", "1"]).await;
    deleter.send(&["DEL", "gone"]).await;
    sleep(Duration::from_millis(200)).await;
    assert!(writer.try_read().is_err(), "SET ran during MIGRATE");

    release.send(()).unwrap();
    assert_eq!(c.reply().await, ok());
    assert_eq!(writer.reply().await, ok());
    assert_eq!(deleter.replies(2).await, vec![ok(), int(1)]);
    assert_eq!(c.call(&["GET", "k"]).await, bulk("new"));
    drop(fake.await.unwrap());
    c.finish().await;
}
