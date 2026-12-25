//! Writes that change nothing reach neither replicas nor the AOF, as Redis
//! propagates a command only when it changed the dataset. `GEOADD`
//! propagates as the `ZADD` it turns into. The expected frames are what
//! Redis 8.12 wrote to its AOF.

use crate::common;

use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{array, bulk, encode, int, ok, Client, Value};
use redis_rs::{AofSink, AofWriter, AppendFsync};
use tokio::time::{sleep, Instant};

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

/// Run the commands, checking the replies, and return the frames the
/// leader should propagate for them, in order.
async fn run_writes(c: &mut Client) -> Vec<u8> {
    let commands: &[(&[&str], Value)] = &[
        (&["ZADD", "z", "NX", "2", "a"], int(0)),
        (&["ZADD", "z", "XX", "1", "b"], int(0)),
        (&["ZADD", "z", "1", "a"], int(0)),
        (&["ZADD", "z", "INCR", "0", "a"], bulk("1")),
        (&["ZADD", "z", "GT", "0", "a"], int(0)),
        (&["ZADD", "z", "INCR", "1e20", "m"], bulk("1e+20")),
        (&["ZREM", "z", "nope"], int(0)),
        (&["ZREM", "nokey", "a"], int(0)),
        (&["DEL", "nokey"], int(0)),
        (&["LPOP", "nokey"], Value::Null),
        (
            &[
                "GEOADD",
                "g",
                "13.361389",
                "38.115556",
                "Palermo",
                "15.087269",
                "37.502669",
                "Catania",
            ],
            int(2),
        ),
        (
            &["GEOADD", "g", "NX", "13.361389", "38.115556", "Palermo"],
            int(0),
        ),
        (&["GEOADD", "g", "XX", "1", "1", "nobody"], int(0)),
        (
            &["GEOADD", "g", "XX", "CH", "13.361389", "38.2", "Palermo"],
            int(1),
        ),
        (&["ZREM", "z", "a", "nope"], int(1)),
        (&["DEL", "z", "nokey"], int(1)),
        (&["RPUSH", "l", "a"], int(1)),
        (&["LPOP", "l", "0"], array(vec![])),
        (&["LPOP", "nokey", "1"], Value::NullArray),
        // An expiry already past deletes the key instead, propagated as
        // the `DEL` only if the key existed.
        (&["SET", "nokey", "v", "PXAT", "1"], ok()),
        (&["SET", "l", "v", "PXAT", "1"], ok()),
        (&["SET", "end", "1"], ok()),
    ];
    for (command, reply) in commands {
        assert_eq!(&c.call(command).await, reply, "{command:?}");
    }
    let mut expected = Vec::new();
    for frame in [
        &["ZADD", "z", "INCR", "1e20", "m"][..],
        &[
            "zadd",
            "g",
            "3479099956230698",
            "Palermo",
            "3479447370796909",
            "Catania",
        ],
        &["zadd", "g", "XX", "CH", "3479101030759983", "Palermo"],
        &["ZREM", "z", "a", "nope"],
        &["DEL", "z", "nokey"],
        &["RPUSH", "l", "a"],
        &["DEL", "l"],
        &["SET", "end", "1"],
    ] {
        expected.extend(encode(frame));
    }
    expected
}

#[tokio::test]
async fn writes_that_change_nothing_are_not_sent_to_replicas() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut c = Client::connect(leader_port).await;

    // The first write marks the end of the snapshot in the stream.
    assert_eq!(c.call(&["ZADD", "z", "1", "a"]).await, int(1));
    replica.read_until(&encode(&["ZADD", "z", "1", "a"])).await;
    let expected = run_writes(&mut c).await;
    replica.expect_raw(&expected).await;

    // A transaction of such writes sends nothing, not even MULTI and EXEC.
    assert_eq!(c.call(&["MULTI"]).await, ok());
    for command in [
        &["ZADD", "z", "XX", "1", "nobody"][..],
        &["ZREM", "z", "nope"],
        &["DEL", "nokey"],
        &["LPOP", "nokey"],
        &["SET", "nokey", "v", "PXAT", "1"],
    ] {
        assert_eq!(c.call(command).await, common::simple("QUEUED"));
    }
    assert_eq!(
        c.call(&["EXEC"]).await,
        array(vec![int(0), int(0), int(0), Value::Null, ok()])
    );

    // One that deletes a key is wrapped with the write before it.
    assert_eq!(c.call(&["MULTI"]).await, ok());
    for command in [&["SET", "m", "v"][..], &["SET", "m", "v", "PXAT", "1"]] {
        assert_eq!(c.call(command).await, common::simple("QUEUED"));
    }
    assert_eq!(c.call(&["EXEC"]).await, array(vec![ok(), ok()]));
    let mut expected = encode(&["MULTI"]);
    for frame in [&["SET", "m", "v"][..], &["DEL", "m"], &["EXEC"]] {
        expected.extend(encode(frame));
    }
    replica.expect_raw(&expected).await;
    assert_eq!(c.call(&["SET", "end", "2"]).await, ok());
    replica.expect_raw(encode(&["SET", "end", "2"])).await;
    c.finish().await;
}

/// A `DEL` that finds only an expired key sends the expiry's `DEL`, and
/// not itself.
#[tokio::test]
async fn del_of_an_expired_key_sends_only_the_expiry() {
    let leader_port = common::start_server_without_active_expiry(None);
    let mut replica = fake_replica(leader_port).await;
    let mut c = Client::connect(leader_port).await;

    assert_eq!(c.call(&["SET", "f", "v"]).await, ok());
    assert_eq!(c.call(&["SET", "e", "v", "PX", "50"]).await, ok());
    assert_eq!(c.call(&["SET", "e2", "v", "PX", "50"]).await, ok());
    assert_eq!(c.call(&["SET", "sync", "1"]).await, ok());
    replica.read_until(&encode(&["SET", "sync", "1"])).await;
    sleep(Duration::from_millis(100)).await;

    assert_eq!(c.call(&["DEL", "e"]).await, int(0));
    assert_eq!(c.call(&["DEL", "e2", "f"]).await, int(1));
    let mut expected = encode(&["DEL", "e"]);
    expected.extend(encode(&["DEL", "e2"]));
    expected.extend(encode(&["DEL", "e2", "f"]));
    replica.expect_raw(&expected).await;
    c.finish().await;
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
async fn writes_that_change_nothing_are_not_written_to_the_aof() {
    let sink = SharedSink::default();
    let port = common::start_server_with_aof({
        let sink = sink.clone();
        move || AofWriter::with_sink(sink, AppendFsync::Always)
    });
    let mut c = Client::connect(port).await;
    assert_eq!(c.call(&["ZADD", "z", "1", "a"]).await, int(1));
    // The first write selects the database, as Redis' first does.
    let mut expected = encode(&["SELECT", "0"]);
    expected.extend(encode(&["ZADD", "z", "1", "a"]));
    expected.extend(run_writes(&mut c).await);

    // Replies wait for the AOF write under `always`, but check until it
    // lands in case the sink sees it a little later.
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
