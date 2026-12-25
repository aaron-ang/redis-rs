//! `COMMAND` and its subcommands, answered from per-command metadata with
//! the replies Redis 8.12 sends.

use crate::common;

use common::{array, bulk, err, int, simple, Client, Value};

fn statuses(items: &[&str]) -> Value {
    array(items.iter().map(|s| simple(s)).collect())
}

fn bulks(items: &[&str]) -> Value {
    array(items.iter().map(|s| bulk(s)).collect())
}

/// `COMMAND INFO get`, as Redis 8.12 encodes it.
const GET_INFO: &str = "*10\r\n$3\r\nget\r\n:2\r\n*2\r\n+readonly\r\n+fast\r\n:1\r\n:1\r\n:1\r\n\
    *3\r\n+@read\r\n+@string\r\n+@fast\r\n*0\r\n*1\r\n*6\r\n$5\r\nflags\r\n*2\r\n+RO\r\n+access\r\n\
    $12\r\nbegin_search\r\n*4\r\n$4\r\ntype\r\n$5\r\nindex\r\n$4\r\nspec\r\n*2\r\n$5\r\nindex\r\n:1\r\n\
    $9\r\nfind_keys\r\n*4\r\n$4\r\ntype\r\n$5\r\nrange\r\n$4\r\nspec\r\n\
    *6\r\n$7\r\nlastkey\r\n:0\r\n$7\r\nkeystep\r\n:1\r\n$5\r\nlimit\r\n:0\r\n*0\r\n";

#[tokio::test]
async fn command_info_matches_redis_byte_for_byte() {
    let mut c = Client::connect(common::start_server(None)).await;
    c.send(&["COMMAND", "INFO", "get"]).await;
    c.expect_raw(format!("*1\r\n{GET_INFO}")).await;
    // Names are looked up without regard to case. Unknown ones are nil.
    c.send(&[
        "COMMAND", "INFO", "GET", "nosuch", "get|x", "config|", "|get",
    ])
    .await;
    c.expect_raw(format!("*5\r\n{GET_INFO}$-1\r\n$-1\r\n$-1\r\n$-1\r\n"))
        .await;
    c.finish().await;
}

#[tokio::test]
async fn command_docs_matches_redis_byte_for_byte() {
    let mut c = Client::connect(common::start_server(None)).await;
    c.send(&["COMMAND", "DOCS", "get", "nosuch"]).await;
    c.expect_raw(
        "*2\r\n$3\r\nget\r\n*10\r\n$7\r\nsummary\r\n$34\r\nReturns the string value of a key.\r\n\
         $5\r\nsince\r\n$5\r\n1.0.0\r\n$5\r\ngroup\r\n$6\r\nstring\r\n$10\r\ncomplexity\r\n$4\r\nO(1)\r\n\
         $9\r\narguments\r\n*1\r\n*8\r\n$4\r\nname\r\n$3\r\nkey\r\n$4\r\ntype\r\n$3\r\nkey\r\n\
         $12\r\ndisplay_text\r\n$3\r\nkey\r\n$14\r\nkey_spec_index\r\n:0\r\n",
    )
    .await;
    c.finish().await;
}

#[tokio::test]
async fn bare_command_lists_every_command() {
    let mut c = Client::connect(common::start_server(None)).await;
    let Value::Integer(count) = c.call(&["COMMAND", "COUNT"]).await else {
        panic!("COMMAND COUNT is not an integer");
    };
    let Value::Array(all) = c.call(&["COMMAND"]).await else {
        panic!("COMMAND is not an array");
    };
    assert_eq!(all.len(), usize::try_from(count).unwrap());
    assert_eq!(c.call(&["COMMAND", "INFO"]).await, array(all.clone()));
    let names: Vec<&Value> = all
        .iter()
        .map(|entry| match entry {
            Value::Array(fields) if fields.len() == 10 => &fields[0],
            other => panic!("not a command entry: {other:?}"),
        })
        .collect();
    assert!(names.contains(&&bulk("set")));
    assert!(names.contains(&&bulk("xread")));
    let Value::Array(docs) = c.call(&["COMMAND", "DOCS"]).await else {
        panic!("COMMAND DOCS is not an array");
    };
    // A name, then its docs, for each command.
    assert_eq!(docs.len(), all.len() * 2);
    c.finish().await;
}

#[tokio::test]
async fn command_info_lists_implemented_subcommands() {
    let mut c = Client::connect(common::start_server(None)).await;
    let config_get = array(vec![
        bulk("config|get"),
        int(-3),
        statuses(&["admin", "noscript", "loading", "stale"]),
        int(0),
        int(0),
        int(0),
        statuses(&["@admin", "@slow", "@dangerous"]),
        array(vec![]),
        array(vec![]),
        array(vec![]),
    ]);
    // As Redis 8.12 lists them.
    let others = vec![
        array(vec![
            bulk("config|help"),
            int(2),
            statuses(&["loading", "stale"]),
            int(0),
            int(0),
            int(0),
            statuses(&["@slow"]),
            array(vec![]),
            array(vec![]),
            array(vec![]),
        ]),
        array(vec![
            bulk("config|resetstat"),
            int(2),
            statuses(&["admin", "noscript", "loading", "stale"]),
            int(0),
            int(0),
            int(0),
            statuses(&["@admin", "@slow", "@dangerous"]),
            bulks(&["request_policy:all_nodes", "response_policy:all_succeeded"]),
            array(vec![]),
            array(vec![]),
        ]),
        array(vec![
            bulk("config|set"),
            int(-4),
            statuses(&["admin", "noscript", "loading", "stale"]),
            int(0),
            int(0),
            int(0),
            statuses(&["@admin", "@slow", "@dangerous"]),
            bulks(&["request_policy:all_nodes", "response_policy:all_succeeded"]),
            array(vec![]),
            array(vec![]),
        ]),
    ];
    assert_eq!(
        c.call(&[
            "COMMAND",
            "INFO",
            "config|help",
            "config|resetstat",
            "config|set"
        ])
        .await,
        array(others.clone())
    );
    assert_eq!(
        c.call(&["COMMAND", "INFO", "config", "CONFIG|GET", "config|rewrite"])
            .await,
        array(vec![
            array(vec![
                bulk("config"),
                int(-2),
                array(vec![]),
                int(0),
                int(0),
                int(0),
                statuses(&["@slow"]),
                array(vec![]),
                array(vec![]),
                array(std::iter::once(config_get.clone()).chain(others).collect()),
            ]),
            config_get,
            // Redis has it, but it is not implemented here.
            Value::Null,
        ])
    );
    let Value::Array(command) = c.call(&["COMMAND", "INFO", "command"]).await else {
        panic!("COMMAND INFO is not an array");
    };
    let Value::Array(fields) = &command[0] else {
        panic!("not a command entry");
    };
    let Value::Array(subcommands) = &fields[9] else {
        panic!("no subcommands");
    };
    assert_eq!(subcommands.len(), 7, "every COMMAND subcommand is answered");
    c.finish().await;
}

#[tokio::test]
async fn command_docs_shows_history_and_nested_arguments() {
    let mut c = Client::connect(common::start_server(None)).await;
    let Value::Array(docs) = c.call(&["COMMAND", "DOCS", "BLPOP"]).await else {
        panic!("COMMAND DOCS is not an array");
    };
    assert_eq!(docs[0], bulk("blpop"));
    assert_eq!(
        docs[1],
        array(vec![
            bulk("summary"),
            bulk("Removes and returns the first element in a list. Blocks until an element is available otherwise. Deletes the list if the last element was popped."),
            bulk("since"),
            bulk("2.0.0"),
            bulk("group"),
            bulk("list"),
            bulk("complexity"),
            bulk("O(N) where N is the number of provided keys."),
            bulk("history"),
            array(vec![bulks(&[
                "6.0.0",
                "`timeout` is interpreted as a double instead of an integer."
            ])]),
            bulk("arguments"),
            array(vec![
                array(vec![
                    bulk("name"),
                    bulk("key"),
                    bulk("type"),
                    bulk("key"),
                    bulk("display_text"),
                    bulk("key"),
                    bulk("key_spec_index"),
                    int(0),
                    bulk("flags"),
                    statuses(&["multiple"]),
                ]),
                bulks(&[
                    "name",
                    "timeout",
                    "type",
                    "double",
                    "display_text",
                    "timeout"
                ]),
            ]),
        ])
    );
    // A container command's docs end with its implemented subcommands.
    let Value::Array(docs) = c.call(&["COMMAND", "DOCS", "config"]).await else {
        panic!("COMMAND DOCS is not an array");
    };
    let Value::Array(fields) = &docs[1] else {
        panic!("no docs");
    };
    assert_eq!(fields[fields.len() - 2], bulk("subcommands"));
    let Value::Array(subcommands) = &fields[fields.len() - 1] else {
        panic!("no subcommands");
    };
    assert_eq!(subcommands[0], bulk("config|get"));
    assert_eq!(subcommands[2], bulk("config|help"));
    assert_eq!(subcommands[4], bulk("config|resetstat"));
    assert_eq!(subcommands[6], bulk("config|set"));
    assert_eq!(subcommands.len(), 8);
    c.finish().await;
}

#[tokio::test]
async fn command_getkeys_finds_keys_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    for (command, expected) in [
        (&["GET", "k"][..], bulks(&["k"])),
        (&["blpop", "a", "b", "0"], bulks(&["a", "b"])),
        (&["del", "a", "b", "c"], bulks(&["a", "b", "c"])),
        (&["set", "k", "v", "PX", "10"], bulks(&["k"])),
        (
            &["xread", "COUNT", "1", "STREAMS", "a", "b", "0", "0"],
            bulks(&["a", "b"]),
        ),
        // A stream named STREAMS does not shift the keys.
        (
            &["xread", "STREAMS", "streams", "x", "0", "0"],
            bulks(&["streams", "x"]),
        ),
        (
            &["xread", "COUNT", "1", "STREAMS", "a", "b", "0"],
            err("ERR Invalid arguments specified for command"),
        ),
        (
            &["geosearch", "k", "FROMMEMBER", "m", "BYRADIUS", "1", "m"],
            bulks(&["k"]),
        ),
        // The STORE destination is not read as an option, even if named STORE.
        (
            &["sort", "src", "STORE", "store", "dst"],
            bulks(&["src", "store"]),
        ),
        (
            &["sort", "src", "STORE", "a", "STORE", "b"],
            bulks(&["src", "b"]),
        ),
        (
            &["get"],
            err("ERR Invalid number of arguments specified for command"),
        ),
        (
            &["get", "a", "b"],
            err("ERR Invalid number of arguments specified for command"),
        ),
        (&["ping"], err("ERR The command has no key arguments")),
        (
            &["config", "get", "x"],
            err("ERR The command has no key arguments"),
        ),
        (&["config", "nope"], err("ERR Invalid command specified")),
        (&["nosuch", "a"], err("ERR Invalid command specified")),
    ] {
        let full = [&["COMMAND", "GETKEYS"][..], command].concat();
        assert_eq!(c.call(&full).await, expected, "{command:?}");
    }
    c.finish().await;
}

#[tokio::test]
async fn command_getkeysandflags_reports_key_flags() {
    let mut c = Client::connect(common::start_server(None)).await;
    for (command, expected) in [
        (&["get", "k"][..], vec![("k", &["RO", "access"][..])]),
        (&["set", "k", "v"], vec![("k", &["OW", "update"])]),
        (
            &["set", "k", "v", "GET"],
            vec![("k", &["RW", "access", "update"])],
        ),
        (
            &["set", "k", "v", "ifeq", "x"],
            vec![("k", &["RW", "update"])],
        ),
        (
            &["xread", "STREAMS", "a", "0"],
            vec![("a", &["RO", "access"])],
        ),
        (&["lpop", "l"], vec![("l", &["RW", "access", "delete"])]),
    ] {
        let full = [&["COMMAND", "GETKEYSANDFLAGS"][..], command].concat();
        let keys = expected
            .into_iter()
            .map(|(key, flags)| array(vec![bulk(key), statuses(flags)]))
            .collect();
        assert_eq!(c.call(&full).await, array(keys), "{command:?}");
    }
    c.finish().await;
}

#[tokio::test]
async fn command_help_lists_the_subcommands() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["COMMAND", "HELP"]).await,
        statuses(&[
            "COMMAND <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "(no subcommand)",
            "    Return details about all Redis commands.",
            "COUNT",
            "    Return the total number of commands in this Redis server.",
            "LIST",
            "    Return a list of all commands in this Redis server.",
            "INFO [<command-name> ...]",
            "    Return details about multiple Redis commands.",
            "    If no command names are given, documentation details for all",
            "    commands are returned.",
            "DOCS [<command-name> ...]",
            "    Return documentation details about multiple Redis commands.",
            "    If no command names are given, documentation details for all",
            "    commands are returned.",
            "GETKEYS <full-command>",
            "    Return the keys from a full Redis command.",
            "GETKEYSANDFLAGS <full-command>",
            "    Return the keys and the access flags from a full Redis command.",
            "HELP",
            "    Print this help.",
        ])
    );
    c.finish().await;
}

#[tokio::test]
async fn command_list_filters_by_acl_category() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["COMMAND", "LIST", "FILTERBY", "ACLCAT", "GEO"])
            .await,
        bulks(&["geoadd", "geodist", "geopos", "geosearch", "geosearchstore"])
    );
    // Subcommands are filtered by their own categories.
    let Value::Array(admin) = c
        .call(&["COMMAND", "LIST", "FILTERBY", "ACLCAT", "admin"])
        .await
    else {
        panic!("COMMAND LIST is not an array");
    };
    assert!(admin.contains(&bulk("config|get")));
    assert!(!admin.contains(&bulk("config")));
    assert!(!admin.contains(&bulk("get")));
    assert_eq!(
        c.call(&["COMMAND", "LIST", "FILTERBY", "ACLCAT", "nosuch"])
            .await,
        array(vec![])
    );
    c.finish().await;
}
