//! Replies to `AUTH`, `ZADD`, `GEOADD`, `COMMAND` and `SET` arguments, checked
//! and worded as Redis does.

use crate::common;

use common::{array, bulk, err, int, ok, Client, Value};

fn syntax_error() -> Value {
    err("ERR syntax error")
}

#[tokio::test]
async fn auth_with_only_a_password_authenticates_the_default_user() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    // Without a password set, Redis refuses the one-argument form.
    assert_eq!(
        c.call(&["AUTH", "secret"]).await,
        err("ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?")
    );
    assert_eq!(c.call(&["AUTH", "a", "b", "c"]).await, syntax_error());
    assert_eq!(
        c.call(&["AUTH"]).await,
        err("ERR wrong number of arguments for 'auth' command")
    );
    assert_eq!(
        c.call(&["ACL", "SETUSER", "default", ">secret"]).await,
        ok()
    );

    let mut other = Client::connect(port).await;
    assert_eq!(
        other.call(&["GET", "k"]).await,
        err("NOAUTH Authentication required.")
    );
    // Too many arguments is a syntax error even before authenticating.
    assert_eq!(other.call(&["AUTH", "a", "b", "c"]).await, syntax_error());
    assert_eq!(
        other.call(&["AUTH", "wrong"]).await,
        err("WRONGPASS invalid username-password pair or user is disabled.")
    );
    assert_eq!(other.call(&["AUTH", "secret"]).await, ok());
    assert_eq!(other.call(&["GET", "k"]).await, Value::Null);
    other.finish().await;
    c.finish().await;
}

#[tokio::test]
async fn zadd_errors_come_in_redis_order() {
    let mut c = Client::connect(common::start_server(None)).await;
    for (command, expected) in [
        (
            &["ZADD", "z", "1"][..],
            err("ERR wrong number of arguments for 'zadd' command"),
        ),
        // Pairs that do not come out even, after the options.
        (&["ZADD", "z", "1", "a", "2"], syntax_error()),
        (&["ZADD", "z", "NX", "1"], syntax_error()),
        (
            &["ZADD", "z", "nx", "xx", "incr", "1", "a", "2"],
            syntax_error(),
        ),
        (
            &["ZADD", "z", "NX", "XX", "1", "a"],
            err("ERR XX and NX options at the same time are not compatible"),
        ),
        (
            &["ZADD", "z", "NX", "GT", "1", "a"],
            err("ERR GT, LT, and/or NX options at the same time are not compatible"),
        ),
        (
            &["ZADD", "z", "GT", "LT", "1", "a"],
            err("ERR GT, LT, and/or NX options at the same time are not compatible"),
        ),
        (
            &["ZADD", "z", "INCR", "x", "a", "2", "b"],
            err("ERR INCR option supports a single increment-element pair"),
        ),
        // A word that is not an option starts the pairs.
        (
            &["ZADD", "z", "1", "a", "XX", "b"],
            err("ERR value is not a valid float"),
        ),
        (
            &["ZADD", "z", "nan", "a"],
            err("ERR value is not a valid float"),
        ),
    ] {
        assert_eq!(c.call(command).await, expected, "{command:?}");
    }
    // Nothing was added by the failures.
    assert_eq!(c.call(&["ZCARD", "z"]).await, int(0));
    c.finish().await;
}

#[tokio::test]
async fn zadd_options_change_what_it_adds_and_replies() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(c.call(&["ZADD", "z", "nx", "1", "a"]).await, int(1));
    assert_eq!(
        c.call(&["ZADD", "z", "NX", "5", "a", "2", "b"]).await,
        int(1)
    );
    assert_eq!(c.call(&["ZSCORE", "z", "a"]).await, bulk("1"));
    // CH counts updated members too. XX adds nothing.
    assert_eq!(
        c.call(&["ZADD", "z", "XX", "CH", "5", "a", "3", "c"]).await,
        int(1)
    );
    assert_eq!(c.call(&["ZSCORE", "z", "c"]).await, Value::Null);
    assert_eq!(
        c.call(&["ZADD", "z", "CH", "5", "a", "4", "b"]).await,
        int(1)
    );
    // GT and LT only move a score in their direction, and still add.
    assert_eq!(
        c.call(&["ZADD", "z", "GT", "CH", "1", "a", "9", "b", "3", "d"])
            .await,
        int(2)
    );
    assert_eq!(c.call(&["ZADD", "z", "LT", "6", "a"]).await, int(0));
    assert_eq!(c.call(&["ZSCORE", "z", "a"]).await, bulk("5"));
    assert_eq!(
        c.call(&["ZADD", "z", "XX", "LT", "CH", "2", "a"]).await,
        int(1)
    );
    assert_eq!(c.call(&["ZSCORE", "z", "a"]).await, bulk("2"));
    // INCR replies with the new score, or nil if the options skip it.
    assert_eq!(
        c.call(&["ZADD", "z", "INCR", "2.5", "a"]).await,
        bulk("4.5")
    );
    assert_eq!(c.call(&["ZADD", "z", "INCR", "1", "e"]).await, bulk("1"));
    assert_eq!(
        c.call(&["ZADD", "z", "NX", "INCR", "1", "a"]).await,
        Value::Null
    );
    assert_eq!(
        c.call(&["ZADD", "z", "GT", "INCR", "-1", "a"]).await,
        Value::Null
    );
    assert_eq!(c.call(&["ZADD", "z", "INCR", "0", "a"]).await, bulk("4.5"));
    assert_eq!(
        c.call(&["ZADD", "z", "INCR", "inf", "a"]).await,
        bulk("inf")
    );
    assert_eq!(
        c.call(&["ZADD", "z", "INCR", "-inf", "a"]).await,
        err("ERR resulting score is not a number (NaN)")
    );
    assert_eq!(c.call(&["ZSCORE", "z", "a"]).await, bulk("inf"));
    // Under XX, a missing key is not created.
    assert_eq!(c.call(&["ZADD", "new", "XX", "1", "a"]).await, int(0));
    assert_eq!(
        c.call(&["ZADD", "new", "XX", "INCR", "1", "a"]).await,
        Value::Null
    );
    assert_eq!(c.call(&["TYPE", "new"]).await, Value::String("none".into()));
    c.finish().await;
}

#[tokio::test]
async fn a_zadd_that_changes_nothing_leaves_watchers_alone() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut other = Client::connect(port).await;
    assert_eq!(c.call(&["ZADD", "z", "1", "a"]).await, int(1));
    assert_eq!(c.call(&["WATCH", "z"]).await, ok());
    assert_eq!(other.call(&["ZADD", "z", "NX", "2", "a"]).await, int(0));
    assert_eq!(other.call(&["ZADD", "z", "1", "a"]).await, int(0));
    assert_eq!(c.call(&["MULTI"]).await, ok());
    c.call(&["ZCARD", "z"]).await;
    assert_eq!(c.call(&["EXEC"]).await, array(vec![int(1)]));
    assert_eq!(c.call(&["WATCH", "z"]).await, ok());
    assert_eq!(other.call(&["ZADD", "z", "XX", "3", "a"]).await, int(0));
    assert_eq!(c.call(&["MULTI"]).await, ok());
    c.call(&["ZCARD", "z"]).await;
    assert_eq!(c.call(&["EXEC"]).await, Value::NullArray);
    other.finish().await;
    c.finish().await;
}

#[tokio::test]
async fn geoadd_errors_and_options_as_redis() {
    let mut c = Client::connect(common::start_server(None)).await;
    for (command, expected) in [
        (
            &["GEOADD", "g", "1", "2"][..],
            err("ERR wrong number of arguments for 'geoadd' command"),
        ),
        (&["GEOADD", "g", "NX", "1", "2"], syntax_error()),
        (&["GEOADD", "g", "1", "2", "m", "3"], syntax_error()),
        (&["GEOADD", "g", "NX", "XX", "1", "2", "m"], syntax_error()),
        // ZADD's other options are not GEOADD's.
        (&["GEOADD", "g", "GT", "1", "2", "m"], syntax_error()),
        (&["GEOADD", "g", "CH", "CH", "CH"], syntax_error()),
        (
            &["GEOADD", "g", "x", "2", "m"],
            err("ERR value is not a valid float"),
        ),
        (
            &["GEOADD", "g", "1", "nan", "m"],
            err("ERR value is not a valid float"),
        ),
        (
            &["GEOADD", "g", "200", "100", "m"],
            err("ERR invalid longitude,latitude pair 200.000000,100.000000"),
        ),
    ] {
        assert_eq!(c.call(command).await, expected, "{command:?}");
    }
    assert_eq!(
        c.call(&["GEOADD", "g", "13.361389", "38.115556", "Palermo"])
            .await,
        int(1)
    );
    assert_eq!(
        c.call(&["GEOADD", "g", "CH", "13.4", "38.1", "Palermo", "15", "37", "Catania"])
            .await,
        int(2)
    );
    assert_eq!(
        c.call(&["GEOADD", "g", "XX", "1", "1", "Nope"]).await,
        int(0)
    );
    assert_eq!(
        c.call(&["GEOADD", "g", "NX", "1", "1", "Palermo"]).await,
        int(0)
    );
    assert_eq!(c.call(&["ZCARD", "g"]).await, int(2));
    c.finish().await;
}

#[tokio::test]
async fn command_takes_redis_subcommands() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["COMMAND", "foo"]).await,
        err("ERR unknown subcommand 'foo'. Try COMMAND HELP.")
    );
    assert_eq!(
        c.call(&["COMMAND", "count", "x"]).await,
        err("ERR wrong number of arguments for 'command|count' command")
    );
    assert_eq!(
        c.call(&["COMMAND", "GETKEYS"]).await,
        err("ERR wrong number of arguments for 'command|getkeys' command")
    );
    let Value::Integer(count) = c.call(&["COMMAND", "COUNT"]).await else {
        panic!("COMMAND COUNT is not an integer");
    };
    let Value::Array(names) = c.call(&["COMMAND", "LIST"]).await else {
        panic!("COMMAND LIST is not an array");
    };
    // Every command, then the subcommands implemented here.
    assert!(names.contains(&bulk("command")));
    assert!(names.contains(&bulk("zadd")));
    assert!(names.contains(&bulk("config|get")));
    assert!(!names.contains(&bulk("config|rewrite")));
    assert_eq!(
        names
            .iter()
            .filter(|n| !matches!(n, Value::Bulk(n) if n.contains('|')))
            .count(),
        usize::try_from(count).unwrap()
    );
    assert_eq!(
        c.call(&["COMMAND", "LIST", "FILTERBY", "PATTERN", "CONF*"])
            .await,
        array(vec![
            bulk("config"),
            bulk("config|get"),
            bulk("config|help"),
            bulk("config|resetstat"),
            bulk("config|set")
        ])
    );
    // Redis' pattern rules, not a shell's.
    let Value::Array(z) = c
        .call(&["COMMAND", "LIST", "FILTERBY", "PATTERN", "z**"])
        .await
    else {
        panic!("COMMAND LIST is not an array");
    };
    assert!(z.contains(&bulk("zadd")));
    let Value::Array(not_z) = c
        .call(&["COMMAND", "LIST", "FILTERBY", "PATTERN", "[^z]*"])
        .await
    else {
        panic!("COMMAND LIST is not an array");
    };
    assert!(not_z.contains(&bulk("get")));
    assert!(!not_z.contains(&bulk("zadd")));
    assert_eq!(
        z.len() + not_z.len(),
        names.len(),
        "z** and [^z]* split the list"
    );
    assert_eq!(
        c.call(&["command", "list", "filterby", "module", "json"])
            .await,
        array(vec![])
    );
    for options in [
        &["FILTERBY"][..],
        &["FILTERBY", "PATTERN"],
        &["foo", "bar", "baz"],
        &["FILTERBY", "xyz", "a"],
        &["FILTERBY", "PATTERN", "*", "x"],
    ] {
        let command = [&["COMMAND", "LIST"][..], options].concat();
        assert_eq!(c.call(&command).await, syntax_error(), "{command:?}");
    }
    c.finish().await;
}

/// `SET` reads every argument after the value as an option, as Redis does:
/// anything else is a syntax error, found before a bad expiry, and a
/// repeated `PX` or `PXAT` replaces the one before.
#[tokio::test]
async fn set_checks_every_option_as_redis() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    for command in [
        &["SET", "k", "v", "PX", "100", "junk"][..],
        &["SET", "k", "v", "PXAT", "0", "junk"],
        &["SET", "k", "v", "PX", "x", "junk"],
        &["SET", "k", "v", "PX", "100", "PXAT", "9999999999999"],
        &["SET", "k", "v", "PX", "100", "PX"],
    ] {
        assert_eq!(c.call(command).await, syntax_error(), "{command:?}");
    }
    assert_eq!(c.call(&["EXISTS", "k"]).await, int(0));

    // Only the last expiry is read, so neither the bad first one nor the
    // future first one counts.
    assert_eq!(
        c.call(&["SET", "b", "v", "PX", "x", "PX", "100000"]).await,
        ok()
    );
    let past = ["SET", "p", "v", "PXAT", "9999999999999", "PXAT", "1"];
    assert_eq!(c.call(&past).await, ok());
    assert_eq!(c.call(&["EXISTS", "b", "p"]).await, int(1));
    c.finish().await;
}
