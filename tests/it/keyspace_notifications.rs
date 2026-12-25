//! Keyspace notifications, `notify-keyspace-events`: the classes Redis
//! 8.12 takes and shows, and the `__keyspace@<db>__:<key>` and
//! `__keyevent@<db>__:<event>` messages its commands publish, in its order.

use crate::common;

use std::time::Duration;

use common::{array, bulk, err, int, ok, Client, Value};
use tokio::time::sleep;

/// Every event a command here publishes.
const EVENTS: &[&str] = &[
    "new",
    "overwritten",
    "type_changed",
    "keymiss",
    "expired",
    "del",
    "expire",
    "persist",
    "set",
    "incrby",
    "incrbyfloat",
    "append",
    "setrange",
    "rename_from",
    "rename_to",
    "move_from",
    "move_to",
    "copy_to",
    "restore",
    "sortstore",
    "bless",
    "unbless",
    "lpush",
    "rpush",
    "lpop",
    "zadd",
    "zincr",
    "zrem",
    "geosearchstore",
    "xadd",
    "xtrim",
];

/// The channel a subscriber is told a batch of events has ended on: no
/// command publishes to a database this high.
const MARK: &str = "__keyevent@99__:mark";

/// A client subscribed to every event of databases 0 and 1, and to the
/// keyspace channels of `keys` there.
struct Watcher {
    client: Client,
}

impl Watcher {
    async fn new(port: u16, keys: &[&str]) -> Self {
        let mut channels: Vec<String> = Vec::new();
        for db in 0..2 {
            channels.extend(EVENTS.iter().map(|e| format!("__keyevent@{db}__:{e}")));
            channels.extend(keys.iter().map(|k| format!("__keyspace@{db}__:{k}")));
        }
        channels.push(MARK.to_owned());
        let mut client = Client::connect(port).await;
        let mut command = vec!["SUBSCRIBE"];
        command.extend(channels.iter().map(String::as_str));
        client.send(&command).await;
        client.replies(channels.len()).await;
        Self { client }
    }

    /// The messages published since the last call, as `channel payload`,
    /// up to the mark `publisher` publishes now.
    async fn events(&mut self, publisher: &mut Client) -> Vec<String> {
        assert_eq!(publisher.call(&["PUBLISH", MARK, ""]).await, int(1));
        let mut events = Vec::new();
        loop {
            let Value::Array(message) = self.client.reply().await else {
                panic!("not a message");
            };
            let [_, Value::Bulk(channel), Value::Bulk(payload)] = &message[..] else {
                panic!("not a message: {message:?}");
            };
            if channel == MARK {
                return events;
            }
            events.push(format!("{channel} {payload}"));
        }
    }
}

/// `key`'s keyspace message, then its keyevent one, for `event` in `db`,
/// as Redis publishes them.
fn both(db: u8, key: &str, event: &str) -> [String; 2] {
    [
        format!("__keyspace@{db}__:{key} {event}"),
        format!("__keyevent@{db}__:{event} {key}"),
    ]
}

/// The messages of `events`, each `(db, key, event)`, in order.
fn expected(events: &[(u8, &str, &str)]) -> Vec<String> {
    events
        .iter()
        .flat_map(|&(db, key, event)| both(db, key, event))
        .collect()
}

/// Run each of `commands`, which must not fail.
async fn run(client: &mut Client, commands: &[&[&str]]) {
    for command in commands {
        let reply = client.call(command).await;
        assert!(!reply.is_error(), "{command:?}: {reply:?}");
    }
}

/// A server publishing every class, and a client and a watcher of `keys`
/// on it.
async fn notifying(port: u16, keys: &[&str]) -> (Client, Watcher) {
    let mut client = Client::connect(port).await;
    assert_eq!(
        client
            .call(&["CONFIG", "SET", "notify-keyspace-events", "AKEnocm"])
            .await,
        ok()
    );
    (client, Watcher::new(port, keys).await)
}

fn config_get(value: &str) -> Value {
    array(vec![bulk("notify-keyspace-events"), bulk(value)])
}

#[tokio::test]
async fn the_classes_are_read_and_shown_as_redis_does() {
    let mut c = Client::connect(common::start_server(None)).await;
    assert_eq!(
        c.call(&["CONFIG", "GET", "notify-keyspace-events"]).await,
        config_get("")
    );
    for (set, shown) in [
        ("KEA", "AKE"),
        ("Ab", "A"),
        ("$lshzxeg", "g$lshzxe"),
        ("Ag$lshzxeKEtmdnocaSTIV", "AnocKEmSTIV"),
        // As a C string, the value ends at a NUL.
        ("Kx\0junk", "xK"),
        ("", ""),
    ] {
        assert_eq!(
            c.call(&["CONFIG", "SET", "notify-keyspace-events", set])
                .await,
            ok()
        );
        assert_eq!(
            c.call(&["CONFIG", "GET", "notify-keyspace-events"]).await,
            config_get(shown),
            "{set:?}"
        );
    }
    for bad in ["KEq", "r", "k", " "] {
        assert_eq!(
            c.call(&["CONFIG", "SET", "notify-keyspace-events", bad])
                .await,
            err(
                "ERR CONFIG SET failed (possibly related to argument 'notify-keyspace-events') - \
                 Invalid event class character. Use 'Ag$lshzxeKEtmdnocaSTIV'."
            ),
            "{bad:?}"
        );
    }
}

#[tokio::test]
async fn only_the_classes_and_channels_turned_on_are_published() {
    let port = common::start_server(None);
    let mut c = Client::connect(port).await;
    let mut watcher = Watcher::new(port, &["k"]).await;
    run(&mut c, &[&["SET", "k", "1"], &["DEL", "k"]]).await;
    assert_eq!(watcher.events(&mut c).await, Vec::<String>::new());

    // Generic events only, on keyspace channels only.
    run(
        &mut c,
        &[
            &["CONFIG", "SET", "notify-keyspace-events", "Kg"],
            &["SET", "k", "1"],
            &["DEL", "k"],
        ],
    )
    .await;
    assert_eq!(watcher.events(&mut c).await, ["__keyspace@0__:k del"]);

    // String events only, on keyevent channels only; `new` is not in `A`.
    run(
        &mut c,
        &[
            &["CONFIG", "SET", "notify-keyspace-events", "E$"],
            &["SET", "k", "1"],
            &["DEL", "k"],
        ],
    )
    .await;
    assert_eq!(watcher.events(&mut c).await, ["__keyevent@0__:set k"]);
}

#[tokio::test]
async fn string_writes_publish_their_events() {
    let port = common::start_server(None);
    let (mut c, mut watcher) = notifying(port, &["k", "l", "f", "n"]).await;
    run(
        &mut c,
        &[
            &["SET", "k", "a", "EX", "100"],
            &["SET", "k", "b"],
            &["RPUSH", "l", "x"],
            &["SET", "l", "s"],
            &["SET", "n", "v", "GET"],
            &["INCRBYFLOAT", "f", "1.5"],
            &["INCRBYFLOAT", "f", "1"],
            &["APPEND", "k", "c"],
            &["SET", "k", "v", "EXAT", "1"],
        ],
    )
    .await;
    assert_eq!(
        watcher.events(&mut c).await,
        expected(&[
            (0, "k", "new"),
            (0, "k", "set"),
            (0, "k", "expire"),
            (0, "k", "overwritten"),
            (0, "k", "set"),
            (0, "l", "new"),
            (0, "l", "rpush"),
            (0, "l", "overwritten"),
            (0, "l", "type_changed"),
            (0, "l", "set"),
            (0, "n", "keymiss"),
            (0, "n", "new"),
            (0, "n", "set"),
            (0, "f", "new"),
            (0, "f", "incrbyfloat"),
            (0, "f", "incrbyfloat"),
            (0, "k", "append"),
            // An expiry that has passed deletes the key.
            (0, "k", "del"),
        ])
    );
}

#[tokio::test]
async fn reads_of_missing_keys_publish_keymiss() {
    let port = common::start_server(None);
    let (mut c, mut watcher) = notifying(port, &["n", "k"]).await;
    run(
        &mut c,
        &[
            &["SET", "k", "v"],
            &["GET", "n"],
            &["EXISTS", "n"],
            &["TYPE", "n"],
            &["TTL", "n"],
            &["LLEN", "n"],
            &["ZSCORE", "n", "m"],
            &["XLEN", "n"],
            // Neither a write's lookup nor `OBJECT`'s.
            &["LPOP", "n"],
            &["OBJECT", "ENCODING", "n"],
            &["RENAMENX", "k", "k"],
            // A hit is no miss.
            &["GET", "k"],
        ],
    )
    .await;
    let mut misses = expected(&[(0, "k", "new"), (0, "k", "set")]);
    for _ in 0..7 {
        misses.extend(both(0, "n", "keymiss"));
    }
    assert_eq!(watcher.events(&mut c).await, misses);

    // `XREAD` looks each key up twice.
    run(&mut c, &[&["XREAD", "STREAMS", "n", "0"]]).await;
    assert_eq!(
        watcher.events(&mut c).await,
        expected(&[(0, "n", "keymiss"), (0, "n", "keymiss")])
    );
}

#[tokio::test]
async fn keyspace_writes_publish_their_events() {
    let port = common::start_server(None);
    let (mut c, mut watcher) = notifying(port, &["a", "b", "c", "n"]).await;
    run(
        &mut c,
        &[
            &["SET", "a", "1"],
            &["RPUSH", "b", "x"],
            &["RENAME", "a", "b"],
            &["COPY", "b", "c", "DB", "1"],
            &["MOVE", "b", "1"],
            &["COPY", "n", "c"],
            &["EXPIRE", "c", "100", "NX"],
            &["PERSIST", "c"],
            &["PERSIST", "c"],
        ],
    )
    .await;
    assert_eq!(
        watcher.events(&mut c).await,
        expected(&[
            (0, "a", "new"),
            (0, "a", "set"),
            (0, "b", "new"),
            (0, "b", "rpush"),
            (0, "b", "new"),
            (0, "a", "rename_from"),
            (0, "b", "rename_to"),
            (0, "b", "overwritten"),
            (0, "b", "type_changed"),
            (1, "c", "new"),
            (1, "c", "copy_to"),
            (1, "b", "new"),
            (0, "b", "move_from"),
            (1, "b", "move_to"),
            (0, "n", "keymiss"),
        ])
    );
    run(
        &mut c,
        &[
            &["SELECT", "1"],
            &["EXPIRE", "c", "100"],
            &["PERSIST", "c"],
            &["PERSIST", "c"],
            &["DEL", "b", "c", "n"],
        ],
    )
    .await;
    assert_eq!(
        watcher.events(&mut c).await,
        expected(&[
            (1, "c", "expire"),
            (1, "c", "persist"),
            (1, "b", "del"),
            (1, "c", "del"),
        ])
    );
}

/// Redis 8.12's `DUMP` of `RPUSH l a b c`.
const REDIS_LIST: &str = "12010210100000000300816102816202816302ff11005fa2ae9879381022";

/// `BLESS SET` and `BLESS CLEAR` publish `bless` and `unbless` when they
/// change the flag, and nothing when they do not, as Redis 8.12's
/// `blessGenericCommand`.
#[tokio::test]
async fn bless_publishes_only_a_change() {
    let (mut c, mut watcher) = notifying(common::start_server(None), &["k"]).await;
    run(&mut c, &[&["SET", "k", "v"]]).await;
    watcher.events(&mut c).await;
    run(
        &mut c,
        &[
            &["BLESS", "SET", "k", "NO-EVICT"],
            &["BLESS", "SET", "k", "NO-EVICT"],
            &["BLESS", "GET", "k"],
            &["BLESS", "CLEAR", "k", "NO-EVICT"],
            &["BLESS", "CLEAR", "k", "NO-EVICT"],
        ],
    )
    .await;
    assert_eq!(
        watcher.events(&mut c).await,
        expected(&[(0, "k", "bless"), (0, "k", "unbless")])
    );
}

/// `RESTORE key 0 <REDIS_LIST> REPLACE`, sent binary-safe.
async fn restore_list(c: &mut Client, key: &str) {
    let payload: Vec<u8> = (0..REDIS_LIST.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&REDIS_LIST[i..i + 2], 16).unwrap())
        .collect();
    let parts: [&[u8]; 5] = [b"RESTORE", key.as_bytes(), b"0", &payload, b"REPLACE"];
    let mut frame = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        frame.extend(format!("${}\r\n", part.len()).as_bytes());
        frame.extend_from_slice(part);
        frame.extend(b"\r\n");
    }
    c.raw_write(&frame).await;
    assert_eq!(c.reply().await, ok());
}

#[tokio::test]
async fn restore_and_sort_store_publish_as_redis_does() {
    let port = common::start_server(None);
    let (mut c, mut watcher) = notifying(port, &["d", "l", "w_1", "w_2"]).await;
    run(&mut c, &[&["SET", "d", "x"]]).await;
    restore_list(&mut c, "d").await;
    run(
        &mut c,
        &[
            &["RPUSH", "l", "2", "1"],
            &["SET", "w_1", "1"],
            &["SET", "d", "x"],
            &["SORT", "l", "BY", "w_*", "STORE", "d"],
            &["SORT", "l", "BY", "w_*", "LIMIT", "0", "0", "STORE", "d"],
        ],
    )
    .await;
    assert_eq!(
        watcher.events(&mut c).await,
        expected(&[
            (0, "d", "new"),
            (0, "d", "set"),
            (0, "d", "new"),
            (0, "d", "restore"),
            (0, "d", "overwritten"),
            (0, "d", "type_changed"),
            (0, "l", "new"),
            (0, "l", "rpush"),
            (0, "w_1", "new"),
            (0, "w_1", "set"),
            (0, "d", "overwritten"),
            (0, "d", "type_changed"),
            (0, "d", "set"),
            (0, "w_2", "keymiss"),
            (0, "d", "overwritten"),
            (0, "d", "type_changed"),
            (0, "d", "sortstore"),
            // An empty result deletes the destination.
            (0, "w_2", "keymiss"),
            (0, "d", "del"),
        ])
    );
}

#[tokio::test]
async fn list_sorted_set_and_stream_writes_publish_their_events() {
    let port = common::start_server(None);
    let (mut c, mut watcher) = notifying(port, &["l", "z", "x"]).await;
    run(
        &mut c,
        &[
            &["LPUSH", "l", "a", "b"],
            &["LPOP", "l", "0"],
            &["LPOP", "l", "2"],
            &["ZADD", "z", "1", "a"],
            &["ZADD", "z", "1", "a"],
            &["ZADD", "z", "INCR", "1", "a"],
            &["ZREM", "z", "a"],
            &["XADD", "x", "MAXLEN", "1", "1-1", "f", "v"],
            &["XADD", "x", "MAXLEN", "1", "1-2", "f", "v"],
            &["XTRIM", "x", "MAXLEN", "0"],
        ],
    )
    .await;
    assert_eq!(
        watcher.events(&mut c).await,
        expected(&[
            (0, "l", "new"),
            (0, "l", "lpush"),
            (0, "l", "lpop"),
            (0, "l", "del"),
            (0, "z", "new"),
            (0, "z", "zadd"),
            (0, "z", "zincr"),
            (0, "z", "zrem"),
            (0, "z", "del"),
            (0, "x", "new"),
            (0, "x", "xadd"),
            (0, "x", "xadd"),
            (0, "x", "xtrim"),
            // An emptied stream stays.
            (0, "x", "xtrim"),
        ])
    );
}

#[tokio::test]
async fn a_served_blpop_publishes_the_pop() {
    let port = common::start_server(None);
    let (mut c, mut watcher) = notifying(port, &["l"]).await;
    let mut blocked = Client::connect(port).await;
    let id = blocked.id().await;
    blocked.send(&["BLPOP", "l", "0"]).await;
    c.wait_until_blocked(id).await;
    run(&mut c, &[&["RPUSH", "l", "a"]]).await;
    assert_eq!(blocked.reply().await, array(vec![bulk("l"), bulk("a")]));
    assert_eq!(
        watcher.events(&mut c).await,
        expected(&[
            (0, "l", "new"),
            (0, "l", "rpush"),
            (0, "l", "lpop"),
            (0, "l", "del"),
        ])
    );
}

#[tokio::test]
async fn a_lazily_expired_key_publishes_expired() {
    let port = common::start_server_without_active_expiry(None);
    let (mut c, mut watcher) = notifying(port, &["a", "b"]).await;
    run(
        &mut c,
        &[
            &["SET", "a", "1", "PX", "20"],
            &["SET", "b", "1", "PX", "20"],
        ],
    )
    .await;
    watcher.events(&mut c).await;
    sleep(Duration::from_millis(50)).await;
    run(&mut c, &[&["GET", "a"], &["SET", "b", "2"]]).await;
    assert_eq!(
        watcher.events(&mut c).await,
        expected(&[
            (0, "a", "expired"),
            (0, "a", "keymiss"),
            (0, "b", "expired"),
            (0, "b", "new"),
            (0, "b", "set"),
        ])
    );
}

/// GEOSEARCHSTORE publishes as Redis 8.12 does, checked against it: its
/// own event after the store's, or `del` for a destination it deletes,
/// and a read of a missing source misses.
#[tokio::test]
async fn geosearchstore_publishes_its_events() {
    let port = common::start_server(None);
    let (mut c, mut watcher) = notifying(port, &["g", "d", "nosuch"]).await;
    let store = |source, longitude: &'static str, radius: &'static str| {
        [
            "GEOSEARCHSTORE",
            "d",
            source,
            "FROMLONLAT",
            longitude,
            "1",
            "BYRADIUS",
            radius,
            "km",
        ]
    };
    run(
        &mut c,
        &[
            &["GEOADD", "g", "1", "1", "a", "2", "2", "b"],
            &[
                "GEOSEARCH",
                "nosuch",
                "FROMLONLAT",
                "0",
                "0",
                "BYRADIUS",
                "1",
                "km",
            ],
            &store("g", "1", "500"),
            &store("g", "1", "1"),
            &["SET", "d", "x"],
            &store("g", "1", "500"),
            // Nothing found deletes the destination, once.
            &store("g", "50", "1"),
            &store("g", "50", "1"),
            &["SET", "d", "x"],
            &store("nosuch", "1", "1"),
            &[
                "GEOSEARCHSTORE",
                "g",
                "g",
                "FROMMEMBER",
                "a",
                "BYRADIUS",
                "1",
                "km",
            ],
        ],
    )
    .await;
    assert_eq!(
        watcher.events(&mut c).await,
        expected(&[
            (0, "g", "new"),
            (0, "g", "zadd"),
            (0, "nosuch", "keymiss"),
            (0, "d", "new"),
            (0, "d", "geosearchstore"),
            (0, "d", "overwritten"),
            (0, "d", "geosearchstore"),
            (0, "d", "overwritten"),
            (0, "d", "type_changed"),
            (0, "d", "set"),
            (0, "d", "overwritten"),
            (0, "d", "type_changed"),
            (0, "d", "geosearchstore"),
            (0, "d", "del"),
            (0, "d", "new"),
            (0, "d", "set"),
            (0, "nosuch", "keymiss"),
            (0, "d", "del"),
            (0, "g", "overwritten"),
            (0, "g", "geosearchstore"),
        ])
    );
}

#[tokio::test]
async fn an_actively_expired_key_publishes_expired() {
    let port = common::start_server(None);
    let (mut c, mut watcher) = notifying(port, &["a"]).await;
    run(&mut c, &[&["SET", "a", "1", "PX", "20"]]).await;
    watcher.events(&mut c).await;
    // No command looks the key up: only the expire cycle can find it.
    let events = expected(&[(0, "a", "expired")]);
    for attempt in 0.. {
        assert!(attempt < 100, "the key never expired");
        sleep(Duration::from_millis(20)).await;
        let found = watcher.events(&mut c).await;
        if !found.is_empty() {
            assert_eq!(found, events);
            break;
        }
    }
    assert_eq!(c.call(&["DBSIZE"]).await, int(0));
}

#[tokio::test]
async fn a_replica_publishes_the_writes_it_applies() {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = Client::connect(leader_port).await;
    let mut replica = Client::connect(replica_port).await;
    for attempt in 0.. {
        assert!(attempt < 100, "the replica never synced");
        assert_eq!(leader.call(&["SET", "warmup", "1"]).await, ok());
        sleep(Duration::from_millis(20)).await;
        if replica.call(&["GET", "warmup"]).await != Value::Null {
            break;
        }
    }
    // The replica has synced, but may not have applied every `SET warmup`
    // sent yet, which the watcher would see.
    assert_eq!(leader.call(&["WAIT", "1", "5000"]).await, int(1));
    let (_, mut watcher) = notifying(replica_port, &["k"]).await;
    run(
        &mut leader,
        &[&["SET", "k", "1"], &["INCR", "k"], &["DEL", "k"]],
    )
    .await;
    // Up to the DEL's event: the key is missing as well before the SET
    // reaches the replica.
    let del = "__keyspace@0__:k del".to_owned();
    let mut applied = Vec::new();
    for attempt in 0.. {
        assert!(attempt < 100, "the DEL never reached the replica");
        applied.extend(watcher.events(&mut replica).await);
        if applied.contains(&del) {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(replica.call(&["EXISTS", "k"]).await, int(0));
    assert_eq!(
        applied,
        expected(&[
            (0, "k", "new"),
            (0, "k", "set"),
            (0, "k", "incrby"),
            (0, "k", "del"),
        ])
    );
}
