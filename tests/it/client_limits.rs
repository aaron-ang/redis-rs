//! `maxclients` and `timeout`, as Redis 8.12 holds clients to them: a
//! connection past `maxclients` is refused, and a normal client idle
//! longer than `timeout` is closed.

use crate::common;

use std::path::Path;
use std::time::Duration;

use common::{bulk, encode, err, ok, Client, Value};
use tokio::net::{TcpListener, TcpSocket, UnixStream};
use tokio::time::{sleep, Instant};

const REFUSED: &[u8] = b"-ERR max number of clients reached\r\n";

/// A server that also accepts clients on a Unix socket in `dir`, and a
/// TCP client to it.
fn start(dir: &Path) -> u16 {
    let dir = dir.to_owned();
    common::start_server_with_config(move |config| {
        config.dir = dir;
        config.unixsocket = "s.sock".to_owned();
    })
}

/// A new directory in `/tmp`, whatever `TMPDIR` is, so a socket's path in
/// it fits in `sun_path`.
fn short_dir() -> tempfile::TempDir {
    tempfile::Builder::new().tempdir_in("/tmp").unwrap()
}

/// The hard open files limit of process `pid`, or `self`, unless it is
/// unlimited.
fn hard_open_files(pid: &str) -> Option<u64> {
    let limits = std::fs::read_to_string(format!("/proc/{pid}/limits")).unwrap();
    limits
        .lines()
        .find_map(|line| line.strip_prefix("Max open files"))
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap()
        .parse()
        .ok()
}

/// `field` of `INFO section`, as `c` reads it.
async fn info_field(c: &mut Client, section: &str, field: &str) -> String {
    let Value::Bulk(info) = c.call(&["INFO", section]).await else {
        panic!("INFO {section} replied with no text");
    };
    let prefix = format!("{field}:");
    info.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("no {field} in {info}"))
        .to_owned()
}

/// Wait until `c` sees `count` clients in `CLIENT LIST`: a closed one
/// leaves once its connection's task ends, which may be after its socket
/// closes.
async fn wait_for_clients(c: &mut Client, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let Value::Bulk(list) = c.call(&["CLIENT", "LIST"]).await else {
            panic!("CLIENT LIST replied with no text");
        };
        if list.lines().count() == count {
            return;
        }
        assert!(Instant::now() < deadline, "never {count} clients: {list}");
        sleep(Duration::from_millis(10)).await;
    }
}

/// Past `maxclients`, a connection on either socket is told so and
/// closed, and counted in `rejected_connections`, but not in
/// `total_connections_received`, as Redis 8.12 does. Once a client leaves,
/// another is accepted.
#[tokio::test]
async fn connections_past_maxclients_are_refused() {
    let dir = short_dir();
    let port = start(dir.path());
    let mut first = Client::connect(port).await;
    // The default, unless the open files limit lowered it at startup.
    if hard_open_files("self").is_none_or(|hard| hard >= 10_032) {
        assert_eq!(
            info_field(&mut first, "clients", "maxclients").await,
            "10000"
        );
    }
    assert_eq!(
        first.call(&["CONFIG", "SET", "maxclients", "2"]).await,
        ok()
    );
    assert_eq!(info_field(&mut first, "clients", "maxclients").await, "2");
    let received = info_field(&mut first, "stats", "total_connections_received").await;
    let mut second: Client = UnixStream::connect(dir.path().join("s.sock"))
        .await
        .unwrap()
        .into();
    assert_eq!(
        second.call(&["PING"]).await,
        Value::String("PONG".to_owned())
    );

    let mut refused = Client::connect(port).await;
    assert_eq!(refused.read_to_close().await.0, REFUSED);
    let mut refused: Client = UnixStream::connect(dir.path().join("s.sock"))
        .await
        .unwrap()
        .into();
    assert_eq!(refused.read_to_close().await.0, REFUSED);
    assert_eq!(
        info_field(&mut first, "stats", "rejected_connections").await,
        "2"
    );
    let more = info_field(&mut first, "stats", "total_connections_received").await;
    assert_eq!(
        more.parse::<u64>().unwrap(),
        received.parse::<u64>().unwrap() + 1
    );

    drop(second);
    wait_for_clients(&mut first, 1).await;
    let mut third = Client::connect(port).await;
    assert_eq!(
        third.call(&["PING"]).await,
        Value::String("PONG".to_owned())
    );
    // Lowered under the clients connected, none is closed.
    assert_eq!(
        first.call(&["CONFIG", "SET", "maxclients", "1"]).await,
        ok()
    );
    assert_eq!(
        third.call(&["PING"]).await,
        Value::String("PONG".to_owned())
    );
}

/// `CONFIG SET maxclients` raises the open files limit as Redis'
/// `updateMaxclients` does, and fails, naming the most clients it allows,
/// past what the hard limit allows. Run on its own process, whose limit it
/// changes.
#[tokio::test]
async fn config_set_maxclients_needs_the_open_files_for_them() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut c) = common::binary::start_without_aof(dir.path(), &[]).await;
    assert_eq!(
        c.call(&["CONFIG", "SET", "maxclients", "0"]).await,
        err(
            "ERR CONFIG SET failed (possibly related to argument 'maxclients') - argument must \
             be between 1 and 4294967295 inclusive"
        )
    );
    // As Redis, which adds the reserved descriptors as an `unsigned int`,
    // so this needs none.
    assert_eq!(
        c.call(&["CONFIG", "SET", "maxclients", "4294967295"]).await,
        ok()
    );
    assert_eq!(
        c.call(&["CONFIG", "GET", "maxclients"]).await,
        common::array(vec![bulk("maxclients"), bulk("4294967295")])
    );
    assert_eq!(c.call(&["CONFIG", "SET", "maxclients", "100"]).await, ok());

    // Past the hard limit, which only root may raise: the server's own,
    // which it may have lowered as it started.
    let Some(hard) = hard_open_files(&server.0.id().to_string()) else {
        return;
    };
    // SAFETY: `geteuid` reads only the process's user.
    if unsafe { libc::geteuid() } == 0 || hard >= u64::from(u32::MAX) {
        return;
    }
    // Its descriptors two steps of 16 past the limit, with the 32 kept for
    // other than clients, so the limit is the most it can have.
    let reply = c
        .call(&["CONFIG", "SET", "maxclients", &(hard + 32).to_string()])
        .await;
    assert_eq!(
        reply,
        err(&format!(
            "ERR CONFIG SET failed (possibly related to argument 'maxclients') - The operating \
             system is not able to handle the specified number of clients, try with {}",
            hard - 32
        ))
    );
    // Put back as it was, as Redis puts it back.
    assert_eq!(
        c.call(&["CONFIG", "GET", "maxclients"]).await,
        common::array(vec![bulk("maxclients"), bulk("100")])
    );
}

/// A normal client idle for longer than `timeout` is closed, with nothing
/// said, as Redis 8.12 closes it, between one and two seconds after it
/// last sent or was sent something, as Redis counts whole seconds. A busy
/// client, a subscriber, a monitor and a blocked client are left open, and
/// a blocked one is still held to its own timeout.
#[tokio::test]
async fn idle_clients_are_closed_after_timeout() {
    let port = common::start_server(None);
    let mut busy = Client::connect(port).await;
    assert_eq!(busy.call(&["CONFIG", "SET", "timeout", "1"]).await, ok());
    assert_eq!(
        busy.call(&["CONFIG", "GET", "timeout"]).await,
        common::array(vec![bulk("timeout"), bulk("1")])
    );
    let mut idle = Client::connect(port).await;
    assert_eq!(idle.call(&["PING"]).await, Value::String("PONG".to_owned()));
    let idle_since = Instant::now();
    let mut subscriber = Client::connect(port).await;
    subscriber.send(&["SUBSCRIBE", "ch"]).await;
    subscriber.reply().await;
    let mut monitor = Client::connect(port).await;
    assert_eq!(monitor.call(&["MONITOR"]).await, ok());
    let mut blocked = Client::connect(port).await;
    blocked.send(&["BLPOP", "list", "0"]).await;
    let mut timed = Client::connect(port).await;
    timed.send(&["BLPOP", "other", "3"]).await;
    let start = Instant::now();

    // The idle client, closed with nothing said, while the busy one is not.
    let mut closed = tokio::spawn(async move { idle.read_to_close().await.0 });
    loop {
        assert_eq!(busy.call(&["PING"]).await, Value::String("PONG".to_owned()));
        tokio::select! {
            said = &mut closed => {
                assert_eq!(said.unwrap(), b"");
                break;
            }
            () = sleep(Duration::from_millis(200)) => {}
        }
        assert!(start.elapsed() < Duration::from_secs(4), "never closed");
    }
    assert!(idle_since.elapsed() > Duration::from_millis(900));

    // The blocked client is still held to its own timeout.
    let mut timed = tokio::spawn(async move { timed.reply().await });
    loop {
        assert_eq!(busy.call(&["PING"]).await, Value::String("PONG".to_owned()));
        tokio::select! {
            reply = &mut timed => {
                assert_eq!(reply.unwrap(), Value::NullArray);
                break;
            }
            () = sleep(Duration::from_millis(200)) => {}
        }
    }
    assert!(start.elapsed() >= Duration::from_millis(2900));
    // The others outlast it.
    assert_eq!(busy.call(&["RPUSH", "list", "a"]).await, common::int(1));
    assert_eq!(
        blocked.reply().await,
        common::array(vec![bulk("list"), bulk("a")])
    );
    assert_eq!(busy.call(&["PUBLISH", "ch", "m"]).await, common::int(1));
    assert_eq!(
        subscriber.reply().await,
        common::array(vec![bulk("message"), bulk("ch"), bulk("m")])
    );
    // The monitor, still open, sees the next command.
    assert_eq!(busy.call(&["CONFIG", "SET", "timeout", "0"]).await, ok());
    assert_eq!(busy.call(&["ECHO", "after"]).await, bulk("after"));
    monitor.read_until(b"\"ECHO\" \"after\"").await;
}

/// A replica's link to its leader is not closed for `timeout`, however
/// long the leader sends nothing, as Redis exempts its master client.
#[tokio::test]
async fn the_link_to_a_leader_is_not_closed_for_timeout() {
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut replica = Client::connect(replica_port).await;
    assert_eq!(replica.call(&["CONFIG", "SET", "timeout", "1"]).await, ok());
    let mut conn = Client::from(leader.accept().await.unwrap().0);
    let rdb = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/redis-8.12-all-types.rdb"
    ));
    let mut burst = b"+PONG\r\n+OK\r\n+OK\r\n+FULLRESYNC 0123 100\r\n".to_vec();
    burst.extend(format!("${}\r\n", rdb.len()).as_bytes());
    burst.extend(rdb);
    burst.extend(encode(&["SET", "foo", "bar"]));
    conn.raw_write(&burst).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while replica.call(&["GET", "foo"]).await != bulk("bar") {
        assert!(Instant::now() < deadline, "never synced");
        sleep(Duration::from_millis(10)).await;
    }
    // Long past the timeout, with nothing from the leader. This client is
    // closed for it, so another asks after.
    sleep(Duration::from_millis(3500)).await;
    let mut replica = Client::connect(replica_port).await;
    conn.raw_write(&encode(&["SET", "foo", "baz"])).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while replica.call(&["GET", "foo"]).await != bulk("baz") {
        assert!(Instant::now() < deadline, "the link was closed");
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        info_field(&mut replica, "replication", "master_link_status").await,
        "up"
    );
}

/// A client part way through sending a request, or taking a reply, is not
/// idle, as Redis notes each read and write that moves bytes.
#[tokio::test]
async fn a_client_moving_bytes_is_not_idle() {
    let port = common::start_server(None);
    // Its receive buffer small, which stops the kernel growing it, so the
    // server writes the reply below as it is taken.
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(64 << 10).unwrap();
    let stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let mut c = Client::from(stream);
    assert_eq!(c.call(&["CONFIG", "SET", "timeout", "1"]).await, ok());

    // A request sent a byte at a time, for longer than the timeout.
    c.raw_write(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$8\r\n").await;
    for byte in b"abcdefgh\r\n" {
        sleep(Duration::from_millis(350)).await;
        c.raw_write(&[*byte]).await;
    }
    assert_eq!(c.reply().await, ok());

    // A reply taken a part at a time, for longer than the timeout: more
    // than the kernel buffers, so the server writes as it is taken.
    let len = 64 << 20;
    assert_eq!(
        c.call(&["SETRANGE", "big", &(len - 1).to_string(), "x"])
            .await,
        common::int(len)
    );
    c.send(&["GET", "big"]).await;
    let start = Instant::now();
    let header = format!("${len}\r\n");
    let mut left = header.len() + usize::try_from(len).unwrap() + 2;
    while left > 0 {
        let take = left.min(2 << 20);
        c.read_exact(take).await;
        left -= take;
        sleep(Duration::from_millis(100)).await;
    }
    assert!(start.elapsed() > Duration::from_secs(2));
    assert_eq!(c.call(&["PING"]).await, Value::String("PONG".to_owned()));
}
