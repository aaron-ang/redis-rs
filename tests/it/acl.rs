//! ACL users and the rules they run commands under: commands,
//! subcommands and categories, key and channel patterns, and the `ACL`
//! subcommands, with the replies Redis 8.12 gives.

use crate::common;

use common::{array, bulk, err, int, ok, Client, Value};

/// A client authenticated as `user`, whose password is `pw`.
async fn login(port: u16, user: &str) -> Client {
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["AUTH", user, "pw"]).await, ok());
    c
}

/// The fields of an `ACL LOG` entry, by name.
fn entry_field(entry: &Value, name: &str) -> Value {
    let Value::Array(fields) = entry else {
        panic!("not an entry: {entry:?}")
    };
    fields
        .chunks(2)
        .find(|pair| pair[0] == bulk(name))
        .unwrap_or_else(|| panic!("no {name} in {entry:?}"))[1]
        .clone()
}

async fn log(c: &mut Client, count: &str) -> Vec<Value> {
    match c.call(&["ACL", "LOG", count]).await {
        Value::Array(entries) => entries,
        other => panic!("not a log: {other:?}"),
    }
}

const NO_KEY: &str = "NOPERM No permissions to access a key";
const NO_CHANNEL: &str = "NOPERM No permissions to access a channel";

fn no_command(user: &str, command: &str) -> Value {
    err(&format!(
        "NOPERM User {user} has no permissions to run the '{command}' command"
    ))
}

#[tokio::test]
async fn rules_allow_commands_subcommands_categories_and_keys() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    assert_eq!(
        admin
            .call(&[
                "ACL",
                "SETUSER",
                "alice",
                "on",
                ">pw",
                "~foo*",
                "%R~r*",
                "%W~w*",
                "&ch*",
                "+get",
                "+set",
                "+config|get",
                "-@dangerous",
                "+@list",
                "+select|0",
            ])
            .await,
        ok()
    );
    let mut alice = login(port, "alice").await;
    assert_eq!(alice.call(&["SET", "foo1", "v"]).await, ok());
    assert_eq!(alice.call(&["GET", "foo1"]).await, bulk("v"));
    assert_eq!(alice.call(&["GET", "bar"]).await, err(NO_KEY));
    // `%R~` keys may only be read, `%W~` keys only written.
    assert_eq!(alice.call(&["GET", "r1"]).await, Value::Null);
    assert_eq!(alice.call(&["SET", "r1", "v"]).await, err(NO_KEY));
    assert_eq!(alice.call(&["SET", "w1", "v"]).await, ok());
    assert_eq!(alice.call(&["GET", "w1"]).await, err(NO_KEY));
    assert_eq!(
        alice.call(&["DEL", "foo1"]).await,
        no_command("alice", "del")
    );
    // `-@dangerous` came after `+config|get`, and takes it away.
    assert_eq!(
        alice.call(&["CONFIG", "GET", "port"]).await,
        no_command("alice", "config|get")
    );
    // A first argument, for a command without subcommands.
    assert_eq!(alice.call(&["SELECT", "0"]).await, ok());
    assert_eq!(
        alice.call(&["SELECT", "1"]).await,
        no_command("alice", "select")
    );
    assert_eq!(alice.call(&["PING"]).await, no_command("alice", "ping"));
    assert_eq!(
        alice.call(&["ACL", "WHOAMI"]).await,
        no_command("alice", "acl|whoami")
    );
    assert_eq!(alice.call(&["RPUSH", "foo:l", "v"]).await, int(1));
    assert_eq!(alice.call(&["LPOP", "foo:l"]).await, bulk("v"));

    assert_eq!(
        admin.call(&["ACL", "LIST"]).await,
        array(vec![
            bulk(
                "user alice on sanitize-payload \
                 #30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170c4 ~foo* %R~r* \
                 %W~w* resetchannels &ch* -@all +get +set +config|get -@dangerous +@list \
                 +select|0"
            ),
            bulk("user default on nopass sanitize-payload ~* &* +@all"),
        ])
    );
    assert_eq!(
        admin.call(&["ACL", "GETUSER", "alice"]).await,
        array(vec![
            bulk("flags"),
            array(vec![bulk("on"), bulk("sanitize-payload")]),
            bulk("passwords"),
            array(vec![bulk(
                "30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170c4"
            )]),
            bulk("commands"),
            bulk("-@all +get +set +config|get -@dangerous +@list +select|0"),
            bulk("keys"),
            bulk("~foo* %R~r* %W~w*"),
            bulk("channels"),
            bulk("&ch*"),
            bulk("selectors"),
            array(vec![]),
        ])
    );
    assert_eq!(admin.call(&["ACL", "GETUSER", "nosuch"]).await, Value::Null);
}

#[tokio::test]
async fn selectors_allow_what_the_root_does_not() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    assert_eq!(
        admin
            .call(&[
                "ACL",
                "SETUSER",
                "bob",
                "on",
                ">pw",
                "(~x* +get)",
                "(%R~y* +@read",
                "+@write)",
            ])
            .await,
        ok()
    );
    assert_eq!(
        admin.call(&["ACL", "LIST"]).await,
        array(vec![
            bulk(
                "user bob on sanitize-payload \
                 #30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170c4 \
                 resetchannels -@all (~x* resetchannels -@all +get) (%R~y* resetchannels -@all \
                 +@read +@write)"
            ),
            bulk("user default on nopass sanitize-payload ~* &* +@all"),
        ])
    );
    let Value::Array(user) = admin.call(&["ACL", "GETUSER", "bob"]).await else {
        panic!("no user")
    };
    assert_eq!(
        user[11],
        array(vec![
            array(vec![
                bulk("commands"),
                bulk("-@all +get"),
                bulk("keys"),
                bulk("~x*"),
                bulk("channels"),
                bulk(""),
            ]),
            array(vec![
                bulk("commands"),
                bulk("-@all +@read +@write"),
                bulk("keys"),
                bulk("%R~y*"),
                bulk("channels"),
                bulk(""),
            ]),
        ])
    );
    let mut bob = login(port, "bob").await;
    assert_eq!(bob.call(&["GET", "x1"]).await, Value::Null);
    assert_eq!(bob.call(&["GET", "y1"]).await, Value::Null);
    // Neither selector allows it: one lacks the command, one the key.
    assert_eq!(bob.call(&["SET", "y1", "v"]).await, err(NO_KEY));
    assert_eq!(bob.call(&["GET", "z"]).await, err(NO_KEY));
}

#[tokio::test]
async fn channel_rules_hold_for_publish_and_subscribe() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    assert_eq!(
        admin
            .call(&[
                "ACL",
                "SETUSER",
                "carol",
                "on",
                ">pw",
                "~k*",
                "&news.*",
                "+publish",
                "+subscribe",
                "+set",
                "+multi",
                "+exec",
            ])
            .await,
        ok()
    );
    let mut carol = login(port, "carol").await;
    assert_eq!(carol.call(&["PUBLISH", "news.a", "m"]).await, int(0));
    assert_eq!(
        carol.call(&["PUBLISH", "sport", "m"]).await,
        err(NO_CHANNEL)
    );
    assert_eq!(
        carol.call(&["SUBSCRIBE", "news.a", "sport"]).await,
        err(NO_CHANNEL)
    );
    // Refused in `MULTI`, it fails the transaction.
    assert_eq!(carol.call(&["MULTI"]).await, ok());
    assert_eq!(carol.call(&["SET", "other", "v"]).await, err(NO_KEY));
    assert_eq!(carol.call(&["DEL", "k1"]).await, no_command("carol", "del"));
    assert_eq!(
        carol.call(&["EXEC"]).await,
        err("EXECABORT Transaction discarded because of previous errors.")
    );
    let entries = log(&mut admin, "10").await;
    assert_eq!(entry_field(&entries[0], "reason"), bulk("command"));
    assert_eq!(entry_field(&entries[0], "context"), bulk("multi"));
    assert_eq!(entry_field(&entries[0], "object"), bulk("del"));
    assert_eq!(entry_field(&entries[1], "reason"), bulk("key"));
    assert_eq!(entry_field(&entries[1], "object"), bulk("other"));
    assert_eq!(entry_field(&entries[2], "reason"), bulk("channel"));
    assert_eq!(entry_field(&entries[2], "context"), bulk("toplevel"));
    // `PUBLISH sport` twice, grouped as one entry.
    assert_eq!(entry_field(&entries[2], "object"), bulk("sport"));
    assert_eq!(entry_field(&entries[2], "count"), int(2));
    assert_eq!(entries.len(), 3);
}

#[tokio::test]
async fn exec_refuses_what_rules_changed_since_it_was_queued() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    let rules = ["ACL", "SETUSER", "x1", "on", ">pw", "~*", "&*", "+@all"];
    assert_eq!(admin.call(&rules).await, ok());
    let mut x1 = login(port, "x1").await;
    assert_eq!(x1.call(&["MULTI"]).await, ok());
    assert_eq!(x1.call(&["SET", "k", "v"]).await, common::simple("QUEUED"));
    assert_eq!(
        x1.call(&["PUBLISH", "c", "m"]).await,
        common::simple("QUEUED")
    );
    assert_eq!(
        admin
            .call(&["ACL", "SETUSER", "x1", "-set", "resetchannels"])
            .await,
        ok()
    );
    let changed = "NOPERM ACLs rules changed between the moment the transaction was accumulated \
                   and the EXEC call. This command is no longer allowed for the following \
                   reason: ";
    assert_eq!(
        x1.call(&["EXEC"]).await,
        array(vec![
            err(&format!(
                "{changed}no permission to execute the command or subcommand"
            )),
            err(&format!(
                "{changed}no permission to access one of the channels used as arguments"
            )),
        ])
    );
    let entries = log(&mut admin, "2").await;
    assert_eq!(entry_field(&entries[0], "reason"), bulk("channel"));
    assert_eq!(entry_field(&entries[0], "context"), bulk("multi"));
    assert_eq!(entry_field(&entries[1], "reason"), bulk("command"));
    assert_eq!(entry_field(&entries[1], "object"), bulk("set"));
}

#[tokio::test]
async fn acl_log_notes_failed_auth_and_resets() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["auth", "nosuch", "pw"]).await,
        err("WRONGPASS invalid username-password pair or user is disabled.")
    );
    let entries = log(&mut admin, "1").await;
    let Value::Array(fields) = &entries[0] else {
        panic!("not an entry")
    };
    let names: Vec<&Value> = fields.iter().step_by(2).collect();
    let expected: Vec<Value> = [
        "count",
        "reason",
        "context",
        "object",
        "username",
        "age-seconds",
        "client-info",
        "entry-id",
        "timestamp-created",
        "timestamp-last-updated",
    ]
    .into_iter()
    .map(bulk)
    .collect();
    assert_eq!(names, expected.iter().collect::<Vec<_>>());
    assert_eq!(entry_field(&entries[0], "reason"), bulk("auth"));
    assert_eq!(entry_field(&entries[0], "object"), bulk("auth"));
    assert_eq!(entry_field(&entries[0], "username"), bulk("nosuch"));
    assert_eq!(entry_field(&entries[0], "entry-id"), int(0));
    let Value::Bulk(info) = entry_field(&entries[0], "client-info") else {
        panic!("no client info")
    };
    assert!(info.contains(" cmd=auth user=default "), "{info}");
    let info = match admin.call(&["INFO", "stats"]).await {
        Value::Bulk(info) => info,
        other => panic!("{other:?}"),
    };
    assert!(info.contains("acl_access_denied_auth:1\r\n"), "{info}");
    assert!(info.contains("acl_access_denied_tls_cert:0\r\n"), "{info}");

    assert_eq!(admin.call(&["ACL", "LOG", "RESET"]).await, ok());
    assert_eq!(admin.call(&["ACL", "LOG"]).await, array(vec![]));
    // The IDs go on after a reset.
    let _ = c.call(&["AUTH", "nosuch", "pw"]).await;
    let entries = log(&mut admin, "-1").await;
    assert_eq!(entries, Vec::<Value>::new());
    let entries = log(&mut admin, "5").await;
    assert_eq!(entry_field(&entries[0], "entry-id"), int(1));
    assert_eq!(
        admin.call(&["ACL", "LOG", "x"]).await,
        err("ERR value is not an integer or out of range")
    );
    assert_eq!(
        admin.call(&["ACL", "LOG", "1", "2"]).await,
        err("ERR unknown subcommand or wrong number of arguments for 'LOG'. Try ACL HELP.")
    );
    // Logging stops at `acllog-max-len`.
    assert_eq!(
        admin.call(&["CONFIG", "SET", "acllog-max-len", "0"]).await,
        ok()
    );
    assert_eq!(admin.call(&["ACL", "LOG"]).await, array(vec![]));
}

#[tokio::test]
async fn deluser_closes_the_users_clients() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    assert_eq!(
        admin.call(&["ACL", "DELUSER", "default", "x"]).await,
        err("ERR The 'default' user cannot be removed")
    );
    let rules = ["ACL", "SETUSER", "gone", "on", ">pw", "+@all"];
    assert_eq!(admin.call(&rules).await, ok());
    let mut gone = login(port, "gone").await;
    assert_eq!(gone.call(&["ACL", "WHOAMI"]).await, bulk("gone"));
    assert_eq!(
        admin.call(&["ACL", "DELUSER", "gone", "nosuch"]).await,
        int(1)
    );
    let (received, _) = gone.read_to_close().await;
    assert_eq!(received, b"");
    assert_eq!(
        admin.call(&["ACL", "USERS"]).await,
        array(vec![bulk("default")])
    );
}

#[tokio::test]
async fn narrowed_channels_close_a_subscriber() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    let rules = ["ACL", "SETUSER", "s", "on", ">pw", "&*", "+@all"];
    assert_eq!(admin.call(&rules).await, ok());
    let mut sub = login(port, "s").await;
    assert_eq!(
        sub.call(&["SUBSCRIBE", "news.a"]).await,
        array(vec![bulk("subscribe"), bulk("news.a"), int(1)])
    );
    let narrowed = ["ACL", "SETUSER", "s", "resetchannels", "&news.*"];
    assert_eq!(admin.call(&narrowed).await, ok());
    assert_eq!(
        sub.call(&["PING"]).await,
        array(vec![bulk("pong"), bulk("")])
    );
    let revoked = ["ACL", "SETUSER", "s", "resetchannels", "&sport"];
    assert_eq!(admin.call(&revoked).await, ok());
    let (received, _) = sub.read_to_close().await;
    assert_eq!(received, b"");
}

#[tokio::test]
async fn acl_subcommands_reply_as_redis_does() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["ACL", "WHOAMI"]).await, bulk("default"));
    let Value::Array(categories) = c.call(&["ACL", "CAT"]).await else {
        panic!("no categories")
    };
    assert_eq!(categories.len(), 22);
    assert_eq!(categories[0], bulk("keyspace"));
    assert_eq!(categories[21], bulk("scripting"));
    let Value::Array(geo) = c.call(&["ACL", "CAT", "GEO"]).await else {
        panic!("no commands")
    };
    assert!(geo.contains(&bulk("geoadd")), "{geo:?}");
    assert!(!geo.contains(&bulk("get")), "{geo:?}");
    assert_eq!(
        c.call(&["ACL", "CAT", "nosuch"]).await,
        err("ERR Unknown category 'nosuch'")
    );
    match c.call(&["ACL", "GENPASS"]).await {
        Value::Bulk(pass) => assert_eq!(pass.len(), 64),
        other => panic!("{other:?}"),
    }
    match c.call(&["ACL", "GENPASS", "5"]).await {
        Value::Bulk(pass) => assert_eq!(pass.len(), 2),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        c.call(&["ACL", "GENPASS", "0"]).await,
        err(
            "ERR ACL GENPASS argument must be the number of bits for the output password, a \
             positive number up to 4096"
        )
    );
    let no_file = "ERR This Redis instance is not configured to use an ACL file. You may want \
                   to specify users via the ACL SETUSER command and then issue a CONFIG \
                   REWRITE (assuming you have a Redis configuration file set) in order to store \
                   users in the Redis configuration.";
    assert_eq!(c.call(&["ACL", "LOAD"]).await, err(no_file));
    assert_eq!(c.call(&["ACL", "SAVE"]).await, err(no_file));
    assert_eq!(
        c.call(&["ACL", "SETUSER", "a b"]).await,
        err("ERR Usernames can't contain spaces or null characters")
    );
    assert_eq!(
        c.call(&["ACL", "SETUSER", "eve", "on", "+@nosuch"]).await,
        err(
            "ERR Error in ACL SETUSER modifier '+@nosuch': Unknown command or category name in ACL"
        )
    );
    // Names are kept as text: two names of bytes that are not UTF-8
    // would otherwise be one.
    c.raw_write(b"*3\r\n$3\r\nACL\r\n$7\r\nSETUSER\r\n$1\r\n\xff\r\n")
        .await;
    assert_eq!(c.reply().await, err("ERR Usernames must be valid UTF-8"));
    // All or nothing: the failed rules made no user.
    assert_eq!(
        c.call(&["ACL", "USERS"]).await,
        array(vec![bulk("default")])
    );
    assert_eq!(c.call(&["ACL", "SETUSER", "eve", "reset"]).await, ok());
    assert_eq!(
        c.call(&["ACL", "LIST"]).await,
        array(vec![
            bulk("user default on nopass sanitize-payload ~* &* +@all"),
            bulk("user eve off sanitize-payload resetchannels -@all"),
        ])
    );
    // A selector flag without `~` adds an empty pattern, as in Redis.
    assert_eq!(c.call(&["ACL", "SETUSER", "zz", "%R"]).await, ok());
    let Value::Array(zz) = c.call(&["ACL", "GETUSER", "zz"]).await else {
        panic!("no user")
    };
    assert_eq!(zz[7], bulk("%R~"));
    assert_eq!(
        c.call(&["ACL", "SETUSER", "zz", "%W~a", "%X~b"]).await,
        err("ERR Error in ACL SETUSER modifier '%X~b': Syntax error")
    );
    assert_eq!(c.call(&["ACL", "DELUSER", "zz"]).await, int(1));
    // A user that is off cannot authenticate.
    let mut other = Client::connect(port).await;
    assert_eq!(
        other.call(&["AUTH", "eve", "x"]).await,
        err("WRONGPASS invalid username-password pair or user is disabled.")
    );
}

#[tokio::test]
async fn dryrun_tells_without_running() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let rules = [
        "ACL", "SETUSER", "d", "on", "nopass", "~a*", "&c", "+get", "+publish",
    ];
    assert_eq!(c.call(&rules).await, ok());
    assert_eq!(c.call(&["ACL", "DRYRUN", "d", "get", "a1"]).await, ok());
    assert_eq!(
        c.call(&["ACL", "DRYRUN", "d", "get", "bar"]).await,
        bulk("User d has no permissions to access the 'bar' key")
    );
    assert_eq!(
        c.call(&["ACL", "DRYRUN", "d", "set", "a", "b"]).await,
        bulk("User d has no permissions to run the 'set' command")
    );
    assert_eq!(
        c.call(&["ACL", "DRYRUN", "d", "publish", "zzz", "m"]).await,
        bulk("User d has no permissions to access the 'zzz' channel")
    );
    assert_eq!(
        c.call(&["ACL", "DRYRUN", "nosuch", "get", "a"]).await,
        err("ERR User 'nosuch' not found")
    );
    assert_eq!(
        c.call(&["ACL", "DRYRUN", "d", "nosuch"]).await,
        err("ERR Command 'nosuch' not found")
    );
    assert_eq!(
        c.call(&["ACL", "DRYRUN", "d", "get"]).await,
        err("ERR wrong number of arguments for 'get' command")
    );
    // Nothing ran, and nothing was logged.
    assert_eq!(c.call(&["GET", "bar"]).await, Value::Null);
    assert_eq!(c.call(&["ACL", "LOG"]).await, array(vec![]));
}

#[tokio::test]
async fn client_list_and_kill_know_users() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    let rules = ["ACL", "SETUSER", "u", "on", ">pw", "+@all"];
    assert_eq!(admin.call(&rules).await, ok());
    let mut u = login(port, "u").await;
    let Value::Bulk(info) = u.call(&["CLIENT", "INFO"]).await else {
        panic!("no info")
    };
    assert!(info.contains(" user=u "), "{info}");
    assert_eq!(admin.call(&["CLIENT", "KILL", "USER", "u"]).await, int(1));
    // `RESET` goes back to the default user.
    let mut r = login(port, "u").await;
    assert_eq!(r.call(&["RESET"]).await, common::simple("RESET"));
    assert_eq!(r.call(&["ACL", "WHOAMI"]).await, bulk("default"));
}

#[tokio::test]
async fn a_default_user_turned_on_lets_commands_but_not_hello_through() {
    let port = common::start_server(None);
    let mut admin = Client::connect(port).await;
    assert_eq!(
        admin.call(&["ACL", "SETUSER", "default", "off"]).await,
        ok()
    );
    let mut c = Client::connect(port).await;
    assert_eq!(
        c.call(&["GET", "k"]).await,
        err("NOAUTH Authentication required.")
    );
    // Already connected, the admin stays authenticated.
    assert_eq!(admin.call(&["ACL", "SETUSER", "default", "on"]).await, ok());
    // As in Redis, `HELLO` wants the client authenticated, which other
    // commands no longer do.
    assert_eq!(
        c.call(&["HELLO", "2"]).await,
        err(
            "NOAUTH HELLO must be called with the client already authenticated, otherwise the \
             HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and \
             select the RESP protocol version at the same time"
        )
    );
    assert_eq!(c.call(&["GET", "k"]).await, Value::Null);
}
