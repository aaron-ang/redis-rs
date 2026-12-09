mod common;

use std::time::Duration;

use resp::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout, timeout_at, Instant};

const RDB: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/redis-8.12-all-types.rdb"
));

fn encode(parts: &[&str]) -> Vec<u8> {
    Value::Array(
        parts
            .iter()
            .map(|s| Value::Bulk((*s).to_string()))
            .collect(),
    )
    .encode()
}

/// Send one command and return its reply.
async fn request(stream: &mut TcpStream, parts: &[&str]) -> String {
    stream.write_all(&encode(parts)).await.unwrap();
    let mut buf = vec![0; 4096];
    let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .expect("reply")
        .unwrap();
    String::from_utf8_lossy(&buf[..n]).into_owned()
}

/// Poll the replica until `key` has a value, so tests do not race the
/// replication stream.
async fn wait_for_key(replica: &mut TcpStream, key: &str) -> String {
    for _ in 0..100 {
        let reply = request(replica, &["GET", key]).await;
        if reply != "$-1\r\n" {
            return reply;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("{key} never reached the replica");
}

/// A leader that sends its whole handshake, snapshot and first commands in
/// one write, so the replica must keep every byte it has buffered.
#[tokio::test]
async fn replica_keeps_bytes_buffered_with_the_handshake() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_port = leader.local_addr().unwrap().port();
    let replica_port = common::start_server(Some(leader_port));
    let (mut conn, _) = leader.accept().await.unwrap();

    let set = encode(&["SET", "foo", "bar"]);
    // With the newlines a Redis leader sends to keep the link alive while
    // it prepares the snapshot.
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n\n+FULLRESYNC 0123 100\r\n\n\n".to_vec();
    burst.extend(format!("${}\r\n", RDB.len()).as_bytes());
    burst.extend(RDB);
    burst.extend(&set);
    burst.extend(b"*0\r\n"); // Empty arrays still count towards the offset.
    burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.write_all(&burst).await.unwrap();

    let expected_ack = encode(&["REPLCONF", "ACK", &(100 + set.len() + 4).to_string()]);
    let mut received = Vec::new();
    let mut buf = vec![0; 4096];
    // Unprompted ACKs may arrive around it, with other offsets.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !received
        .windows(expected_ack.len())
        .any(|window| window == expected_ack)
    {
        let n = timeout_at(deadline, conn.read(&mut buf))
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "no ACK for the expected offset: {}",
                    String::from_utf8_lossy(&received)
                )
            })
            .unwrap();
        assert_ne!(
            n,
            0,
            "replica closed: {}",
            String::from_utf8_lossy(&received)
        );
        received.extend(&buf[..n]);
    }

    let mut replica = TcpStream::connect(("127.0.0.1", replica_port))
        .await
        .unwrap();
    assert_eq!(
        request(&mut replica, &["GET", "foo"]).await,
        "$3\r\nbar\r\n"
    );
    // Loaded from the leader's snapshot.
    assert_eq!(
        request(&mut replica, &["GET", "str"]).await,
        "$5\r\nhello\r\n"
    );
}

/// Start a leader and a replica, and return connections to both once the
/// replica has finished its handshake.
async fn leader_and_replica() -> (TcpStream, TcpStream) {
    let leader_port = common::start_server(None);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    let mut replica = TcpStream::connect(("127.0.0.1", replica_port))
        .await
        .unwrap();
    // Wait until the replica has synced: a write reaches it either in the
    // snapshot or in the stream that follows.
    for attempt in 0.. {
        assert!(attempt < 100, "replica never finished its handshake");
        request(&mut leader, &["SET", "warmup", "1"]).await;
        sleep(Duration::from_millis(20)).await;
        if request(&mut replica, &["GET", "warmup"]).await != "$-1\r\n" {
            break;
        }
    }
    (leader, replica)
}

/// A replica that connects after the leader has data starts with it, from
/// the leader's snapshot.
#[tokio::test]
async fn a_new_replica_loads_the_leaders_data() {
    let leader_port = common::start_server(None);
    let mut leader = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    for command in [
        &["SET", "s", "v", "PX", "100000"][..],
        &["SET", "gone", "v", "PXAT", "1"],
        &["RPUSH", "l", "a", "b"],
        &["ZADD", "z", "1.5", "m"],
        &["XADD", "x", "1-1", "f", "v"],
        &["XADD", "x", "2-0", "g", "w"],
    ] {
        assert!(!request(&mut leader, command).await.starts_with('-'));
    }

    let replica_port = common::start_server(Some(leader_port));
    let mut replica = TcpStream::connect(("127.0.0.1", replica_port))
        .await
        .unwrap();
    assert_eq!(wait_for_key(&mut replica, "s").await, "$1\r\nv\r\n");
    assert_eq!(
        request(&mut replica, &["LRANGE", "l", "0", "-1"]).await,
        "*2\r\n$1\r\na\r\n$1\r\nb\r\n"
    );
    assert_eq!(
        request(&mut replica, &["ZSCORE", "z", "m"]).await,
        "$3\r\n1.5\r\n"
    );
    assert_eq!(
        request(&mut replica, &["XRANGE", "x", "-", "+"]).await,
        "*2\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n\
         *2\r\n$3\r\n2-0\r\n*2\r\n$1\r\ng\r\n$1\r\nw\r\n"
    );
    // Sent with its expiry, so the replica hides it but counts it.
    assert_eq!(request(&mut replica, &["GET", "gone"]).await, "$-1\r\n");
    assert_eq!(request(&mut replica, &["DBSIZE"]).await, ":5\r\n");

    // Writes after the snapshot follow it.
    request(&mut leader, &["SET", "after", "1"]).await;
    assert_eq!(wait_for_key(&mut replica, "after").await, "$1\r\n1\r\n");
}

#[tokio::test]
async fn wait_counts_a_replica_that_applied_the_write() {
    let (mut leader, mut replica) = leader_and_replica().await;
    assert_eq!(request(&mut leader, &["SET", "k", "v"]).await, "+OK\r\n");
    assert_eq!(request(&mut leader, &["WAIT", "1", "2000"]).await, ":1\r\n");
    assert_eq!(wait_for_key(&mut replica, "k").await, "$1\r\nv\r\n");
}

#[tokio::test]
async fn wait_times_out_with_the_replicas_that_caught_up() {
    let (mut leader, _replica) = leader_and_replica().await;
    // Let unprompted ACKs arrive: they must not count as extra replicas.
    sleep(Duration::from_millis(1200)).await;
    request(&mut leader, &["SET", "k", "v"]).await;
    assert_eq!(request(&mut leader, &["WAIT", "2", "300"]).await, ":1\r\n");
}

async fn repl_offset(leader: &mut TcpStream) -> String {
    let info = request(leader, &["INFO", "replication"]).await;
    let line = info.lines().find(|l| l.starts_with("master_repl_offset:"));
    line.expect("master_repl_offset in INFO").to_owned()
}

#[tokio::test]
async fn blpop_propagates_only_the_pop() {
    let (mut leader, mut replica) = leader_and_replica().await;

    let before = repl_offset(&mut leader).await;
    assert_eq!(
        request(&mut leader, &["BLPOP", "l", "0.05"]).await,
        "*-1\r\n"
    );
    assert_eq!(
        repl_offset(&mut leader).await,
        before,
        "timed-out BLPOP propagated"
    );

    request(&mut leader, &["RPUSH", "l", "a", "b"]).await;
    let popped = request(&mut leader, &["BLPOP", "l", "1"]).await;
    assert_eq!(popped, "*2\r\n$1\r\nl\r\n$1\r\na\r\n");
    request(&mut leader, &["SET", "done", "1"]).await;
    wait_for_key(&mut replica, "done").await;
    assert_eq!(
        request(&mut replica, &["LRANGE", "l", "0", "-1"]).await,
        "*1\r\n$1\r\nb\r\n"
    );
}

#[tokio::test]
async fn xadd_propagates_the_generated_id_and_not_failures() {
    let (mut leader, mut replica) = leader_and_replica().await;

    let reply = request(&mut leader, &["XADD", "s", "*", "f", "v"]).await;
    let id = reply.lines().nth(1).expect("generated ID").to_owned();
    let before = repl_offset(&mut leader).await;
    let failed = request(&mut leader, &["XADD", "s", "0-1", "f", "v"]).await;
    assert!(failed.starts_with('-'), "{failed}");
    assert_eq!(
        repl_offset(&mut leader).await,
        before,
        "failed XADD propagated"
    );

    request(&mut leader, &["SET", "done", "1"]).await;
    wait_for_key(&mut replica, "done").await;
    let range = request(&mut replica, &["XRANGE", "s", "-", "+"]).await;
    assert!(range.contains(&id), "replica has {range}, leader made {id}");
}

#[tokio::test]
async fn a_long_pipeline_of_writes_keeps_the_replica() {
    let (mut leader, mut replica) = leader_and_replica().await;

    // One batch of writes runs without yielding, so the replica cannot
    // drain its queue until the batch is done.
    let burst: Vec<u8> = (0..100)
        .flat_map(|i| encode(&["SET", &format!("k{i}"), "v"]))
        .collect();
    leader.write_all(&burst).await.unwrap();
    let mut replies = vec![0; b"+OK\r\n".len() * 100];
    timeout(Duration::from_secs(5), leader.read_exact(&mut replies))
        .await
        .expect("replies")
        .unwrap();

    assert_eq!(wait_for_key(&mut replica, "k99").await, "$1\r\nv\r\n");
    request(&mut leader, &["SET", "after", "1"]).await;
    assert_eq!(wait_for_key(&mut replica, "after").await, "$1\r\n1\r\n");
}

#[tokio::test]
async fn flushall_reaches_the_replica() {
    let (mut leader, mut replica) = leader_and_replica().await;
    request(&mut leader, &["SET", "k", "v"]).await;
    wait_for_key(&mut replica, "k").await;

    assert_eq!(request(&mut leader, &["FLUSHALL"]).await, "+OK\r\n");
    request(&mut leader, &["SET", "after", "1"]).await;
    wait_for_key(&mut replica, "after").await;
    assert_eq!(request(&mut replica, &["GET", "k"]).await, "$-1\r\n");
}

#[tokio::test]
async fn flushall_async_reaches_the_replica() {
    let (mut leader, mut replica) = leader_and_replica().await;
    request(&mut leader, &["SET", "k", "v"]).await;
    wait_for_key(&mut replica, "k").await;

    assert_eq!(
        request(&mut leader, &["FLUSHALL", "ASYNC"]).await,
        "+OK\r\n"
    );
    request(&mut leader, &["SET", "after", "1"]).await;
    wait_for_key(&mut replica, "after").await;
    assert_eq!(request(&mut replica, &["GET", "k"]).await, "$-1\r\n");
}

#[tokio::test]
async fn a_replica_rejects_client_writes() {
    let (_leader, mut replica) = leader_and_replica().await;
    assert_eq!(
        request(&mut replica, &["SET", "k", "v"]).await,
        "-READONLY You can't write against a read only replica.\r\n"
    );
    assert_eq!(request(&mut replica, &["GET", "k"]).await, "$-1\r\n");

    // Inside MULTI the write is rejected as it is queued, and EXEC aborts.
    assert_eq!(request(&mut replica, &["MULTI"]).await, "+OK\r\n");
    assert!(request(&mut replica, &["SET", "k", "v"])
        .await
        .starts_with("-READONLY"));
    assert_eq!(request(&mut replica, &["GET", "k"]).await, "+QUEUED\r\n");
    assert_eq!(
        request(&mut replica, &["EXEC"]).await,
        "-EXECABORT Transaction discarded because of previous errors.\r\n"
    );
}

/// A leader whose client flushed from database 1: the replica must still
/// flush database 0.
#[tokio::test]
async fn flushall_from_another_database_reaches_the_replica() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_port = leader.local_addr().unwrap().port();
    let replica_port = common::start_server(Some(leader_port));
    let (mut conn, _) = leader.accept().await.unwrap();

    let mut stream = encode(&["SET", "foo", "bar"]);
    stream.extend(encode(&["SELECT", "1"]));
    stream.extend(encode(&["FLUSHALL"]));
    // With the newlines a Redis leader sends to keep the link alive while
    // it prepares the snapshot.
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n\n+FULLRESYNC 0123 100\r\n\n\n".to_vec();
    burst.extend(format!("${}\r\n", RDB.len()).as_bytes());
    burst.extend(RDB);
    burst.extend(&stream);
    burst.extend(encode(&["REPLCONF", "GETACK", "*"]));
    conn.write_all(&burst).await.unwrap();

    let expected_ack = encode(&["REPLCONF", "ACK", &(100 + stream.len()).to_string()]);
    let mut received: Vec<u8> = Vec::new();
    let mut buf = vec![0; 4096];
    let deadline = Instant::now() + Duration::from_secs(5);
    while !received
        .windows(expected_ack.len())
        .any(|window| window == expected_ack)
    {
        let n = timeout_at(deadline, conn.read(&mut buf))
            .await
            .expect("no ACK for the expected offset")
            .unwrap();
        assert_ne!(n, 0, "replica closed");
        received.extend(&buf[..n]);
    }

    let mut replica = TcpStream::connect(("127.0.0.1", replica_port))
        .await
        .unwrap();
    assert_eq!(request(&mut replica, &["GET", "foo"]).await, "$-1\r\n");
    assert_eq!(request(&mut replica, &["DBSIZE"]).await, ":0\r\n");
}

/// Read from `conn` until `needle` appears, and return everything read.
async fn read_until(conn: &mut TcpStream, needle: &[u8]) -> Vec<u8> {
    let mut received = Vec::new();
    let mut buf = vec![0; 4096];
    let deadline = Instant::now() + Duration::from_secs(5);
    while !received.windows(needle.len()).any(|w| w == needle) {
        let n = timeout_at(deadline, conn.read(&mut buf))
            .await
            .unwrap_or_else(|_| panic!("timed out: {}", String::from_utf8_lossy(&received)))
            .unwrap();
        assert_ne!(n, 0, "closed: {}", String::from_utf8_lossy(&received));
        received.extend(&buf[..n]);
    }
    received
}

#[tokio::test]
async fn set_with_a_relative_ttl_propagates_an_absolute_one() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut client = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    for ttl in [
        &["PX", "0"][..],
        &["PX", "-1"],
        &["PXAT", "0"],
        &["PX", "9223372036854775807"],
    ] {
        let command = [&["SET", "k", "v"][..], ttl].concat();
        assert_eq!(
            request(&mut client, &command).await,
            "-ERR invalid expire time in 'set' command\r\n"
        );
    }
    assert_eq!(
        request(&mut client, &["SET", "k", "v", "PX", "100000"]).await,
        "+OK\r\n"
    );
    read_until(
        &mut replica,
        b"*5\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n$4\r\nPXAT\r\n$13\r\n",
    )
    .await;
}

/// Connect to `leader_port` as a replica and return the connection once the
/// leader has accepted it.
async fn fake_replica(leader_port: u16) -> TcpStream {
    let mut replica = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    for command in [
        &["PING"][..],
        &["REPLCONF", "listening-port", "1"],
        &["REPLCONF", "capa", "psync2"],
        &["PSYNC", "?", "-1"],
    ] {
        replica.write_all(&encode(command)).await.unwrap();
    }
    read_until(&mut replica, b"FULLRESYNC").await;
    replica
}

#[tokio::test]
async fn a_key_dropped_on_expiry_propagates_a_del_first() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut client = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();

    request(&mut client, &["SET", "k", "10", "PX", "50"]).await;
    request(&mut client, &["SET", "g", "1", "PX", "50"]).await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(request(&mut client, &["RPUSH", "k", "a"]).await, ":1\r\n");
    let mut expected = encode(&["DEL", "k"]);
    expected.extend(encode(&["RPUSH", "k", "a"]));
    read_until(&mut replica, &expected).await;

    // A read that drops an expired key propagates its DEL too.
    assert_eq!(request(&mut client, &["GET", "g"]).await, "$-1\r\n");
    read_until(&mut replica, &encode(&["DEL", "g"])).await;
}

/// The `DEL` goes out even when the command that dropped the key fails,
/// and before a blocking command waits.
#[tokio::test]
async fn an_expiry_del_is_sent_for_a_failed_or_blocked_command() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut client = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();

    request(&mut client, &["SET", "s", "v", "PXAT", "1"]).await;
    assert!(request(&mut client, &["XADD", "s", "0-0", "f", "v"])
        .await
        .starts_with('-'));
    read_until(&mut replica, &encode(&["DEL", "s"])).await;

    request(&mut client, &["SET", "l", "v", "PXAT", "1"]).await;
    let command = encode(&["BLPOP", "l", "0"]);
    client.write_all(&command).await.unwrap();
    read_until(&mut replica, &encode(&["DEL", "l"])).await;

    let mut reader = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    request(&mut reader, &["SET", "x", "v", "PXAT", "1"]).await;
    let command = encode(&["XREAD", "BLOCK", "0", "STREAMS", "x", "0"]);
    reader.write_all(&command).await.unwrap();
    read_until(&mut replica, &encode(&["DEL", "x"])).await;
}

/// A blocked `BLPOP` that wakes to find its key expired sends the `DEL`
/// before it waits again.
#[tokio::test]
async fn blpop_sends_the_del_for_a_key_that_expired_while_it_waited() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut blocked = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    let mut writer = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();

    request(&mut blocked, &["PING"]).await;
    blocked
        .write_all(&encode(&["BLPOP", "k", "0"]))
        .await
        .unwrap();
    // Let the BLPOP block before the writer runs.
    sleep(Duration::from_millis(50)).await;
    // EXEC runs both writes before the blocked client resumes.
    request(&mut writer, &["MULTI"]).await;
    request(&mut writer, &["RPUSH", "k", "v"]).await;
    request(&mut writer, &["SET", "k", "v", "PXAT", "1"]).await;
    request(&mut writer, &["EXEC"]).await;

    let mut expected = encode(&["SET", "k", "v", "PXAT", "1"]);
    expected.extend(encode(&["DEL", "k"]));
    read_until(&mut replica, &expected).await;
}

#[tokio::test]
async fn del_removes_keys_and_reaches_the_replica() {
    let (mut leader, mut replica) = leader_and_replica().await;
    request(&mut leader, &["SET", "a", "1"]).await;
    request(&mut leader, &["RPUSH", "b", "x"]).await;
    assert_eq!(
        request(&mut leader, &["DEL", "a", "b", "missing"]).await,
        ":2\r\n"
    );
    request(&mut leader, &["SET", "after", "1"]).await;
    wait_for_key(&mut replica, "after").await;
    assert_eq!(request(&mut replica, &["GET", "a"]).await, "$-1\r\n");
    assert_eq!(request(&mut replica, &["TYPE", "b"]).await, "+none\r\n");
}

/// Read from `conn` until the leader closes it, failing after 10 seconds,
/// and return how many bytes arrived.
async fn read_to_close(conn: &mut TcpStream) -> usize {
    let mut received = 0;
    let mut buf = vec![0; 64 * 1024];
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match timeout_at(deadline, conn.read(&mut buf))
            .await
            .expect("the leader kept the replica")
        {
            Ok(0) | Err(_) => return received,
            Ok(n) => received += n,
        }
    }
}

const SHORT_REPL_TIMEOUT: Duration = Duration::from_millis(300);

#[tokio::test]
async fn a_replica_that_stops_reading_its_snapshot_is_dropped() {
    let leader_port = common::start_server_with_repl_timeout(SHORT_REPL_TIMEOUT);
    let mut leader = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    // Far more than the leader's I/O queue and the kernel's buffers hold.
    let value = "x".repeat(4 * 1024 * 1024);
    let keys = 16;
    for i in 0..keys {
        assert_eq!(
            request(&mut leader, &["SET", &format!("k{i}"), &value]).await,
            "+OK\r\n"
        );
    }

    let mut replica = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    replica
        .write_all(&encode(&["PSYNC", "?", "-1"]))
        .await
        .unwrap();
    sleep(SHORT_REPL_TIMEOUT * 4).await;
    // Only what was already on its way arrives before the close.
    assert!(read_to_close(&mut replica).await < keys * value.len());
}

/// The leader encodes a full resync's snapshot off the command thread, so
/// it serves other clients while the snapshot is still being written.
#[tokio::test]
async fn clients_are_served_while_a_snapshot_encodes() {
    let leader_port = common::start_server(None);
    let mut client = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    // Enough elements that encoding them takes far longer than a PING.
    let items: Vec<String> = (0..10_000).map(|i| format!("item{i}")).collect();
    let push: Vec<&str> = ["RPUSH", "big"]
        .into_iter()
        .chain(items.iter().map(String::as_str))
        .collect();
    for _ in 0..200 {
        assert!(request(&mut client, &push).await.starts_with(':'));
    }

    let mut replica = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    replica
        .write_all(&encode(&["PSYNC", "?", "-1"]))
        .await
        .unwrap();
    // Let the leader start the resync before the PING arrives. Were it
    // slower than this, the PING would go first and the test pass anyway.
    sleep(Duration::from_millis(20)).await;
    let start = Instant::now();
    assert_eq!(request(&mut client, &["PING"]).await, "+PONG\r\n");
    let ping = start.elapsed();
    // The leader sends FULLRESYNC once the snapshot is encoded, so nothing
    // has reached the replica yet.
    let mut buf = [0; 64];
    let early = replica.try_read(&mut buf);
    assert!(
        matches!(&early, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "the snapshot was encoded before the PING was served ({ping:?}): {early:?}"
    );
    read_until(&mut replica, b"FULLRESYNC").await;
}

#[tokio::test]
async fn a_replica_that_never_acknowledges_is_dropped() {
    let leader_port = common::start_server_with_repl_timeout(SHORT_REPL_TIMEOUT);
    let mut replica = fake_replica(leader_port).await;
    let start = Instant::now();
    read_to_close(&mut replica).await;
    // Closed by the timeout, not at once.
    assert!(start.elapsed() >= SHORT_REPL_TIMEOUT / 2);
}

#[tokio::test]
async fn a_replica_that_acknowledges_is_kept() {
    // Well over the second between acknowledgements.
    let repl_timeout = Duration::from_secs(3);
    let leader_port = common::start_server_with_repl_timeout(repl_timeout);
    let replica_port = common::start_server(Some(leader_port));
    let mut leader = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    let mut replica = TcpStream::connect(("127.0.0.1", replica_port))
        .await
        .unwrap();
    assert_eq!(request(&mut leader, &["SET", "a", "1"]).await, "+OK\r\n");
    wait_for_key(&mut replica, "a").await;
    // Longer than the timeout: its acknowledgements keep it.
    sleep(repl_timeout * 2).await;
    assert_eq!(request(&mut leader, &["SET", "b", "2"]).await, "+OK\r\n");
    assert_eq!(wait_for_key(&mut replica, "b").await, "$1\r\n2\r\n");
}

/// The leader reads a replica's acknowledgements even while a write to it
/// waits on a full socket, so `WAIT` counts the replica.
#[tokio::test]
async fn wait_counts_an_ack_sent_while_a_write_to_the_replica_waits() {
    let leader_port = common::start_server(None);
    let mut replica = fake_replica(leader_port).await;
    let mut client = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    // Far more than the leader's I/O queue and the kernel's buffers hold,
    // and the replica reads none of it.
    let value = "x".repeat(4 * 1024 * 1024);
    for i in 0..16 {
        assert_eq!(
            request(&mut client, &["SET", &format!("k{i}"), &value]).await,
            "+OK\r\n"
        );
    }
    let offset = repl_offset(&mut client).await;
    let offset = offset.trim_start_matches("master_repl_offset:");
    replica
        .write_all(&encode(&["REPLCONF", "ACK", offset]))
        .await
        .unwrap();
    assert_eq!(request(&mut client, &["WAIT", "1", "2000"]).await, ":1\r\n");
}

/// A replica that sends only the newlines a Redis replica sends while it
/// loads a snapshot is alive, like one that acknowledges.
#[tokio::test]
async fn a_replica_that_sends_only_newlines_is_kept() {
    let leader_port = common::start_server_with_repl_timeout(SHORT_REPL_TIMEOUT);
    let mut replica = fake_replica(leader_port).await;
    let mut client = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    let start = Instant::now();
    while start.elapsed() < SHORT_REPL_TIMEOUT * 4 {
        replica.write_all(b"\n").await.unwrap();
        sleep(SHORT_REPL_TIMEOUT / 4).await;
    }
    assert_eq!(request(&mut client, &["SET", "k", "v"]).await, "+OK\r\n");
    read_until(&mut replica, &encode(&["SET", "k", "v"])).await;
}

/// A replica that keeps taking a long write but sends nothing is dropped
/// after the timeout, not once the write is done.
#[tokio::test]
async fn a_silent_replica_is_dropped_during_a_long_write() {
    // Long enough that the replica takes something within each piece's
    // timeout.
    let repl_timeout = Duration::from_secs(1);
    let leader_port = common::start_server_with_repl_timeout(repl_timeout);
    let mut replica = fake_replica(leader_port).await;
    let mut client = TcpStream::connect(("127.0.0.1", leader_port))
        .await
        .unwrap();
    let value = "x".repeat(32 * 1024 * 1024);
    assert_eq!(request(&mut client, &["SET", "k", &value]).await, "+OK\r\n");
    // Slow enough that the write would take far longer than the test.
    let start = Instant::now();
    let mut buf = vec![0; 16 * 1024];
    loop {
        let read = timeout(Duration::from_secs(10), replica.read(&mut buf))
            .await
            .expect("the leader kept the replica");
        if matches!(read, Ok(0) | Err(_)) {
            break;
        }
        sleep(Duration::from_millis(5)).await;
    }
    assert!(
        start.elapsed() < repl_timeout * 5,
        "dropped only after {:?}",
        start.elapsed()
    );
}
