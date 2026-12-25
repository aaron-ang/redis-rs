//! RESP3, which `HELLO 3` turns on for a connection: Redis' reply types
//! for maps, sets, doubles, nulls, booleans, verbatim strings and big
//! numbers, and pushes for pub/sub. Replies are checked byte for byte, as
//! Redis 8.12 sends them.

use crate::common;

use common::Client;

/// A client that has switched to RESP3.
async fn resp3(port: u16) -> Client {
    let mut c = Client::connect(port).await;
    c.send(&["HELLO", "3"]).await;
    c.read_until(b"modules\r\n*0\r\n").await;
    c
}

/// Send `parts` and check the reply is `expected`, byte for byte.
async fn check(c: &mut Client, parts: &[&str], expected: &str) {
    c.send(parts).await;
    c.expect_raw(expected).await;
}

fn hello_map(proto: i64, id: i64) -> String {
    let fields = format!(
        "$6\r\nserver\r\n$5\r\nredis\r\n$7\r\nversion\r\n$6\r\n8.12.0\r\n$5\r\nproto\r\n\
         :{proto}\r\n$2\r\nid\r\n:{id}\r\n$4\r\nmode\r\n$10\r\nstandalone\r\n$4\r\nrole\r\n\
         $6\r\nmaster\r\n$7\r\nmodules\r\n*0\r\n"
    );
    if proto == 3 {
        format!("%7\r\n{fields}")
    } else {
        format!("*14\r\n{fields}")
    }
}

#[tokio::test]
async fn hello_switches_the_protocol_both_ways() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let id = c.id().await;
    check(&mut c, &["HELLO", "3"], &hello_map(3, id)).await;
    // Without a version, the protocol stays as it is.
    check(&mut c, &["HELLO"], &hello_map(3, id)).await;
    check(&mut c, &["GET", "missing"], "_\r\n").await;
    c.send(&["CLIENT", "INFO"]).await;
    let info = c.read_until(b"\n\r\n").await;
    let info = String::from_utf8(info).unwrap();
    assert!(
        info.starts_with('=') && info.contains("\r\ntxt:id="),
        "{info}"
    );
    assert!(info.contains(" resp=3 "), "{info}");
    check(&mut c, &["HELLO", "2"], &hello_map(2, id)).await;
    check(&mut c, &["GET", "missing"], "$-1\r\n").await;
    check(
        &mut c,
        &["HELLO", "4"],
        "-NOPROTO unsupported protocol version\r\n",
    )
    .await;
}

#[tokio::test]
async fn reset_returns_to_resp2() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    check(&mut c, &["RESET"], "+RESET\r\n").await;
    check(&mut c, &["GET", "missing"], "$-1\r\n").await;
}

/// Each reply is encoded as its command ran: a `HELLO` changes those
/// after it in the same batch, or in the same `EXEC`.
#[tokio::test]
async fn a_hello_changes_only_the_replies_after_it() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let id = c.id().await;
    c.send_many(&[&["GET", "k"], &["HELLO", "3"], &["GET", "k"]])
        .await;
    c.expect_raw(format!("$-1\r\n{}_\r\n", hello_map(3, id)))
        .await;
    c.send_many(&[
        &["MULTI"],
        &["GET", "k"],
        &["HELLO", "2"],
        &["GET", "k"],
        &["EXEC"],
    ])
    .await;
    c.expect_raw(format!(
        "+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n_\r\n{}$-1\r\n",
        hello_map(2, id)
    ))
    .await;
}

#[tokio::test]
async fn nulls_are_one_type() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    check(&mut c, &["GET", "missing"], "_\r\n").await;
    check(&mut c, &["LPOP", "missing", "2"], "_\r\n").await;
    check(&mut c, &["BLPOP", "missing", "0.01"], "_\r\n").await;
    check(&mut c, &["XRANGE", "missing", "-", "+"], "*0\r\n").await;
    check(&mut c, &["MGET", "missing", "missing"], "*2\r\n_\r\n_\r\n").await;
}

#[tokio::test]
async fn scores_and_coordinates_are_doubles() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    check(
        &mut c,
        &["ZADD", "z", "1", "a", "2.5", "b", "inf", "c"],
        ":3\r\n",
    )
    .await;
    check(&mut c, &["ZSCORE", "z", "b"], ",2.5\r\n").await;
    check(&mut c, &["ZSCORE", "z", "c"], ",inf\r\n").await;
    check(&mut c, &["ZADD", "z", "INCR", "1", "a"], ",2\r\n").await;
    check(&mut c, &["ZADD", "z", "NX", "INCR", "1", "a"], "_\r\n").await;
    // Each member with its score, in an array of its own.
    check(
        &mut c,
        &["ZRANGE", "z", "0", "1", "WITHSCORES"],
        "*2\r\n*2\r\n$1\r\na\r\n,2\r\n*2\r\n$1\r\nb\r\n,2.5\r\n",
    )
    .await;
    check(&mut c, &["ZRANGE", "z", "0", "0"], "*1\r\n$1\r\na\r\n").await;
    check(
        &mut c,
        &["GEOADD", "g", "13.361389", "38.115556", "Palermo"],
        ":1\r\n",
    )
    .await;
    check(
        &mut c,
        &["GEOPOS", "g", "Palermo", "missing"],
        "*2\r\n*2\r\n,13.361389338970184\r\n,38.1155563954963\r\n_\r\n",
    )
    .await;
    // A distance is a bulk string in either protocol, as Redis'
    // `addReplyDoubleDistance`.
    check(
        &mut c,
        &["GEODIST", "g", "Palermo", "Palermo"],
        "$6\r\n0.0000\r\n",
    )
    .await;
    check(
        &mut c,
        &["INCREX", "f", "BYFLOAT", "1.5"],
        "*2\r\n,1.5\r\n,1.5\r\n",
    )
    .await;
    // As Redis, which still replies a bulk string.
    check(&mut c, &["INCRBYFLOAT", "f", "1"], "$3\r\n2.5\r\n").await;
}

/// `ZRANK ... WITHSCORE` adds the member's score, a bulk string in RESP2
/// and a double in RESP3, and gives a null array for a member or key that
/// is missing, as Redis 8.12. Its option is checked before the key, its
/// arity before its option.
#[tokio::test]
async fn zrank_withscore_adds_the_score() {
    const ARITY: &str = "-ERR wrong number of arguments for 'zrank' command\r\n";
    const SYNTAX: &str = "-ERR syntax error\r\n";
    const WRONG_TYPE: &str =
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    let port = common::start_server(None);
    for resp3 in [false, true] {
        let mut c = if resp3 {
            self::resp3(port).await
        } else {
            Client::connect(port).await
        };
        let null = if resp3 { "_\r\n" } else { "$-1\r\n" };
        let null_array = if resp3 { "_\r\n" } else { "*-1\r\n" };
        let ranked = |rank: u8, score: &str| {
            let score = if resp3 {
                format!(",{score}\r\n")
            } else {
                format!("${}\r\n{score}\r\n", score.len())
            };
            format!("*2\r\n:{rank}\r\n{score}")
        };
        check(&mut c, &["FLUSHALL"], "+OK\r\n").await;
        check(
            &mut c,
            &[
                "ZADD", "z", "1.5", "a", "2", "b", "3e-5", "c", "0.1", "d", "inf", "e", "-inf",
                "f", "-0", "g", "1e300", "h",
            ],
            ":8\r\n",
        )
        .await;
        check(&mut c, &["SET", "s", "x"], "+OK\r\n").await;
        check(&mut c, &["ZRANK", "z", "a"], ":4\r\n").await;
        for (member, option, rank, score) in [
            ("a", "WITHSCORE", 4, "1.5"),
            ("b", "withscore", 5, "2"),
            ("c", "WithScore", 2, "0.00003"),
            ("d", "WITHSCORE", 3, "0.1"),
            ("e", "WITHSCORE", 7, "inf"),
            ("f", "WITHSCORE", 0, "-inf"),
            ("g", "WITHSCORE", 1, "0"),
            ("h", "WITHSCORE", 6, "1e+300"),
            // As Redis' `strcasecmp`, which stops at a NUL byte.
            ("a", "WITHSCORE\0x", 4, "1.5"),
            ("a", "withscore\0", 4, "1.5"),
        ] {
            check(
                &mut c,
                &["ZRANK", "z", member, option],
                &ranked(rank, score),
            )
            .await;
        }
        for (parts, reply) in [
            (&["ZRANK", "z", "nope", "WITHSCORE"][..], null_array),
            (&["ZRANK", "z", "nope"], null),
            (&["ZRANK", "nokey", "a", "WITHSCORE"], null_array),
            (&["ZRANK", "nokey", "a"], null),
            (&["ZRANK", "z", "a", "WITHSCORES"], SYNTAX),
            (&["ZRANK", "z", "a", "foo"], SYNTAX),
            (&["ZRANK", "z", "a", "WITHSCOR\0E"], SYNTAX),
            (&["ZRANK", "z", "a", "WITHSCORE", "x"], ARITY),
            (&["ZRANK", "z"], ARITY),
            (&["ZRANK"], ARITY),
            (&["ZRANK", "s", "a", "WITHSCORE"], WRONG_TYPE),
            (&["ZRANK", "s", "a", "foo"], SYNTAX),
            (&["ZRANK", "nokey", "a", "foo"], SYNTAX),
            (&["ZRANK", "s", "a", "WITHSCORE", "x"], ARITY),
        ] {
            check(&mut c, parts, reply).await;
        }
    }
}

#[tokio::test]
async fn maps_and_sets() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    check(
        &mut c,
        &["CONFIG", "GET", "maxmemory"],
        "%1\r\n$9\r\nmaxmemory\r\n$1\r\n0\r\n",
    )
    .await;
    check(&mut c, &["CONFIG", "GET", "nosuch"], "%0\r\n").await;
    check(&mut c, &["SET", "l1", "ohmytext"], "+OK\r\n").await;
    check(&mut c, &["SET", "l2", "mynewtext"], "+OK\r\n").await;
    check(
        &mut c,
        &["LCS", "l1", "l2", "IDX"],
        "%2\r\n$7\r\nmatches\r\n*2\r\n*2\r\n*2\r\n:4\r\n:7\r\n*2\r\n:5\r\n:8\r\n*2\r\n*2\r\n\
         :2\r\n:3\r\n*2\r\n:0\r\n:1\r\n$3\r\nlen\r\n:6\r\n",
    )
    .await;
    check(&mut c, &["XADD", "x", "1-1", "f", "v"], "$3\r\n1-1\r\n").await;
    check(
        &mut c,
        &["XREAD", "STREAMS", "x", "0"],
        "%1\r\n$1\r\nx\r\n*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n",
    )
    .await;
    check(
        &mut c,
        &["CLIENT", "TRACKINGINFO"],
        "%3\r\n$5\r\nflags\r\n~1\r\n$3\r\noff\r\n$8\r\nredirect\r\n:-1\r\n$8\r\nprefixes\r\n*0\r\n",
    )
    .await;
    check(
        &mut c,
        &["BACKUP", "STATUS"],
        "%4\r\n$5\r\nstate\r\n$4\r\nidle\r\n$5\r\nerror\r\n$0\r\n\r\n$10\r\nstart_time\r\n:0\r\n\
         $8\r\nend_time\r\n:0\r\n",
    )
    .await;
    check(&mut c, &["LATENCY", "HISTOGRAM", "nosuch"], "%0\r\n").await;
    // A PING after each long map marks where the map ends.
    c.send_many(&[&["MEMORY", "STATS"], &["PING"]]).await;
    let stats = c.read_until(b"+PONG\r\n").await;
    assert!(
        stats.starts_with(b"%"),
        "{}",
        String::from_utf8_lossy(&stats)
    );
    assert!(
        stats.windows(10).any(|w| w == b"db.0\r\n%3\r\n"),
        "a map for db.0"
    );
    check(
        &mut c,
        &["HOTKEYS", "START", "METRICS", "1", "CPU"],
        "+OK\r\n",
    )
    .await;
    c.send_many(&[&["HOTKEYS", "GET"], &["PING"]]).await;
    c.expect_raw("*1\r\n%").await;
    c.read_until(b"+PONG\r\n").await;
}

/// `COMMAND` and `ACL` describe commands and users in maps and sets.
#[tokio::test]
async fn commands_and_users_are_maps_and_sets() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    check(
        &mut c,
        &["COMMAND", "GETKEYSANDFLAGS", "set", "a", "b"],
        "*1\r\n*2\r\n$1\r\na\r\n~2\r\n+OW\r\n+update\r\n",
    )
    .await;
    check(
        &mut c,
        &["COMMAND", "INFO", "get"],
        "*1\r\n*10\r\n$3\r\nget\r\n:2\r\n~2\r\n+readonly\r\n+fast\r\n:1\r\n:1\r\n:1\r\n\
         ~3\r\n+@read\r\n+@string\r\n+@fast\r\n~0\r\n~1\r\n%3\r\n$5\r\nflags\r\n~2\r\n+RO\r\n\
         +access\r\n$12\r\nbegin_search\r\n%2\r\n$4\r\ntype\r\n$5\r\nindex\r\n$4\r\nspec\r\n\
         %1\r\n$5\r\nindex\r\n:1\r\n$9\r\nfind_keys\r\n%2\r\n$4\r\ntype\r\n$5\r\nrange\r\n\
         $4\r\nspec\r\n%3\r\n$7\r\nlastkey\r\n:0\r\n$7\r\nkeystep\r\n:1\r\n$5\r\nlimit\r\n:0\r\n\
         ~0\r\n",
    )
    .await;
    check(&mut c, &["COMMAND", "DOCS", "nosuch"], "%0\r\n").await;
    check(
        &mut c,
        &[
            "ACL",
            "SETUSER",
            "u",
            "on",
            "nopass",
            "+get",
            "~k*",
            "(+set ~s*)",
        ],
        "+OK\r\n",
    )
    .await;
    check(
        &mut c,
        &["ACL", "GETUSER", "u"],
        "%6\r\n$5\r\nflags\r\n~3\r\n$2\r\non\r\n$6\r\nnopass\r\n$16\r\nsanitize-payload\r\n\
         $9\r\npasswords\r\n*0\r\n$8\r\ncommands\r\n$10\r\n-@all +get\r\n$4\r\nkeys\r\n\
         $3\r\n~k*\r\n$8\r\nchannels\r\n$0\r\n\r\n$9\r\nselectors\r\n*1\r\n%3\r\n\
         $8\r\ncommands\r\n$10\r\n-@all +set\r\n$4\r\nkeys\r\n$3\r\n~s*\r\n$8\r\nchannels\r\n\
         $0\r\n\r\n",
    )
    .await;
    c.send(&["COMMAND", "DOCS", "get"]).await;
    c.expect_raw("%1\r\n$3\r\nget\r\n%5\r\n").await;
    c.read_until(b"display_text\r\n$3\r\nkey\r\n$14\r\nkey_spec_index\r\n:0\r\n")
        .await;
}

#[tokio::test]
async fn text_for_people_is_verbatim() {
    let port = common::start_server(None);
    let mut c = resp3(port).await;
    for command in [
        &["INFO", "server"][..],
        &["CLIENT", "LIST"],
        &["LATENCY", "DOCTOR"],
        &["MEMORY", "DOCTOR"],
        &["LOLWUT"],
    ] {
        c.send(command).await;
        let header = c.read_until(b"\r\n").await;
        let header = String::from_utf8(header).unwrap();
        let len: usize = header
            .strip_prefix('=')
            .and_then(|len| len.trim_end().parse().ok())
            .unwrap_or_else(|| panic!("{command:?} replied {header:?}"));
        let body = c.read_exact(len + 2).await;
        assert!(body.starts_with(b"txt:"), "{command:?}");
    }
    check(
        &mut c,
        &["CLIENT", "LIST", "ID", "999999"],
        "=4\r\ntxt:\r\n",
    )
    .await;
    check(&mut c, &["INFO", "nosuch"], "=4\r\ntxt:\r\n").await;
}

#[tokio::test]
async fn debug_protocol_replies_each_type() {
    let port = common::start_server_with_config(|config| {
        config.enable_debug_command = redis_rs::ProtectedAction::Yes;
    });
    let mut c = resp3(port).await;
    for (kind, expected) in [
        ("string", "$11\r\nHello World\r\n"),
        ("integer", ":12345\r\n"),
        ("double", ",3.141\r\n"),
        ("bignum", "(1234567999999999999999999999999999999\r\n"),
        ("null", "_\r\n"),
        ("array", "*3\r\n:0\r\n:1\r\n:2\r\n"),
        ("set", "~3\r\n:0\r\n:1\r\n:2\r\n"),
        ("map", "%3\r\n:0\r\n#f\r\n:1\r\n#t\r\n:2\r\n#f\r\n"),
        (
            "attrib",
            "|1\r\n$14\r\nkey-popularity\r\n*2\r\n$7\r\nkey:123\r\n:90\r\n\
             $39\r\nSome real reply following the attribute\r\n",
        ),
        (
            "push",
            "$40\r\nSome real reply following the push reply\r\n\
             >2\r\n$16\r\nserver-cpu-usage\r\n:42\r\n",
        ),
        ("true", "#t\r\n"),
        ("false", "#f\r\n"),
        ("verbatim", "=29\r\ntxt:This is a verbatim\nstring\r\n"),
    ] {
        check(&mut c, &["DEBUG", "PROTOCOL", kind], expected).await;
    }
    let id = c.id().await;
    check(&mut c, &["HELLO", "2"], &hello_map(2, id)).await;
    for (kind, expected) in [
        ("double", "$5\r\n3.141\r\n"),
        ("bignum", "$37\r\n1234567999999999999999999999999999999\r\n"),
        ("map", "*6\r\n:0\r\n:0\r\n:1\r\n:1\r\n:2\r\n:0\r\n"),
        (
            "attrib",
            "$39\r\nSome real reply following the attribute\r\n",
        ),
        ("push", "-ERR RESP2 is not supported by this command\r\n"),
        ("true", ":1\r\n"),
        ("verbatim", "$25\r\nThis is a verbatim\nstring\r\n"),
    ] {
        check(&mut c, &["DEBUG", "PROTOCOL", kind], expected).await;
    }
}

#[tokio::test]
async fn pubsub_messages_are_pushes() {
    let port = common::start_server(None);
    let mut sub = resp3(port).await;
    let mut old = Client::connect(port).await;
    let mut publisher = Client::connect(port).await;
    check(
        &mut sub,
        &["UNSUBSCRIBE"],
        ">3\r\n$11\r\nunsubscribe\r\n_\r\n:0\r\n",
    )
    .await;
    check(
        &mut sub,
        &["SUBSCRIBE", "ch"],
        ">3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n",
    )
    .await;
    check(
        &mut old,
        &["SUBSCRIBE", "ch"],
        "*3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n",
    )
    .await;
    check(&mut publisher, &["PUBLISH", "ch", "hi"], ":2\r\n").await;
    // Each subscriber gets the message in its own protocol.
    sub.expect_raw(">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$2\r\nhi\r\n")
        .await;
    old.expect_raw("*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$2\r\nhi\r\n")
        .await;
    // A RESP3 subscriber may run any command, and its PING is the usual
    // one, as Redis allows: its replies cannot be taken for messages.
    check(&mut sub, &["GET", "missing"], "_\r\n").await;
    check(&mut sub, &["PING"], "+PONG\r\n").await;
    check(
        &mut old,
        &["GET", "missing"],
        "-ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / \
         RESET are allowed in this context\r\n",
    )
    .await;
    check(&mut old, &["PING"], "*2\r\n$4\r\npong\r\n$0\r\n\r\n").await;
    // Back to RESP2, its messages are arrays again.
    sub.send(&["HELLO", "2"]).await;
    sub.read_until(b"modules\r\n*0\r\n").await;
    check(&mut publisher, &["PUBLISH", "ch", "again"], ":2\r\n").await;
    sub.expect_raw("*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$5\r\nagain\r\n")
        .await;
    check(&mut sub, &["PING"], "*2\r\n$4\r\npong\r\n$0\r\n\r\n").await;
    old.expect_raw("*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$5\r\nagain\r\n")
        .await;
}

/// As Redis, a RESP3 subscriber stays subscribed through a transaction,
/// and gets the messages its commands publish after the `EXEC` reply.
#[tokio::test]
async fn a_subscriber_stays_subscribed_through_a_transaction() {
    let port = common::start_server(None);
    let mut sub = resp3(port).await;
    let mut publisher = Client::connect(port).await;
    check(
        &mut sub,
        &["SUBSCRIBE", "ch"],
        ">3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n",
    )
    .await;
    check(&mut sub, &["MULTI"], "+OK\r\n").await;
    check(&mut sub, &["PUBLISH", "ch", "inside"], "+QUEUED\r\n").await;
    // Delivered while it queues.
    check(&mut publisher, &["PUBLISH", "ch", "queued"], ":1\r\n").await;
    sub.expect_raw(">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$6\r\nqueued\r\n")
        .await;
    check(
        &mut sub,
        &["EXEC"],
        "*1\r\n:1\r\n>3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$6\r\ninside\r\n",
    )
    .await;
    check(&mut sub, &["MULTI"], "+OK\r\n").await;
    check(&mut sub, &["DISCARD"], "+OK\r\n").await;
    check(&mut publisher, &["PUBLISH", "ch", "after"], ":1\r\n").await;
    sub.expect_raw(">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$5\r\nafter\r\n")
        .await;
}

/// As Redis, a message a subscriber publishes to itself follows the
/// reply of the `PUBLISH`, before the replies of later commands.
#[tokio::test]
async fn a_message_to_oneself_follows_the_publish_reply() {
    let port = common::start_server(None);
    let mut sub = resp3(port).await;
    check(
        &mut sub,
        &["SUBSCRIBE", "ch"],
        ">3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n",
    )
    .await;
    sub.send_many(&[&["PUBLISH", "ch", "x"], &["PING"], &["GET", "k"]])
        .await;
    sub.expect_raw(":1\r\n>3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$1\r\nx\r\n+PONG\r\n_\r\n")
        .await;
}

/// As Redis, a RESP3 subscriber that blocks still gets its messages.
#[tokio::test]
async fn a_blocked_subscriber_gets_its_messages() {
    let port = common::start_server(None);
    let mut sub = resp3(port).await;
    let mut publisher = Client::connect(port).await;
    check(
        &mut sub,
        &["SUBSCRIBE", "ch"],
        ">3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n",
    )
    .await;
    let id = sub.id().await;
    for block in [
        &["BLPOP", "list", "0"][..],
        &["XREAD", "BLOCK", "0", "STREAMS", "stream", "$"],
    ] {
        sub.send(block).await;
        publisher.wait_until_blocked(id).await;
        check(&mut publisher, &["PUBLISH", "ch", "m"], ":1\r\n").await;
        sub.expect_raw(">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$1\r\nm\r\n")
            .await;
        check(
            &mut publisher,
            &["CLIENT", "UNBLOCK", &id.to_string()],
            ":1\r\n",
        )
        .await;
        sub.expect_raw("_\r\n").await;
    }
}

/// As Redis, which sends a monitor's lines as status replies in either
/// protocol.
#[tokio::test]
async fn monitor_lines_stay_status_replies() {
    let port = common::start_server(None);
    let mut monitor = resp3(port).await;
    check(&mut monitor, &["MONITOR"], "+OK\r\n").await;
    let mut other = Client::connect(port).await;
    check(&mut other, &["SET", "k", "v"], "+OK\r\n").await;
    let line = monitor.read_until(b"\r\n").await;
    let line = String::from_utf8(line).unwrap();
    assert!(
        line.starts_with('+') && line.ends_with("\"SET\" \"k\" \"v\"\r\n"),
        "{line}"
    );
}
