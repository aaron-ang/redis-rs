//! The network fields of `INFO stats`: the bytes read and written, the
//! replication's share of them, and their rates, as Redis 8.12 counts
//! them.

use crate::common;

use std::time::{Duration, Instant};

use common::{encode, ok, simple, Client, Value};
use tokio::net::TcpListener;
use tokio::time::sleep;

/// The network fields of `INFO stats`.
#[derive(Debug, PartialEq, Eq)]
struct Net {
    input: usize,
    output: usize,
    repl_input: usize,
    repl_output: usize,
}

/// `INFO stats`, and the length of its reply, once written.
async fn info_stats(client: &mut Client) -> (String, usize) {
    match client.call(&["INFO", "stats"]).await {
        Value::Bulk(info) => {
            let len = format!("${}\r\n", info.len()).len() + info.len() + 2;
            (info, len)
        }
        reply => panic!("INFO stats replied {reply:?}"),
    }
}

fn field<'a>(info: &'a str, name: &str) -> &'a str {
    info.split("\r\n")
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
        .unwrap_or_else(|| panic!("no {name} in {info}"))
}

fn net(info: &str) -> Net {
    let count = |name| field(info, name).parse().unwrap();
    Net {
        input: count("total_net_input_bytes"),
        output: count("total_net_output_bytes"),
        repl_input: count("total_net_repl_input_bytes"),
        repl_output: count("total_net_repl_output_bytes"),
    }
}

/// The rates, in KiB per second with two decimals, as Redis gives them.
fn rates(info: &str) -> [f64; 4] {
    [
        "instantaneous_input_kbps",
        "instantaneous_output_kbps",
        "instantaneous_input_repl_kbps",
        "instantaneous_output_repl_kbps",
    ]
    .map(|name| {
        let value = field(info, name);
        assert_eq!(
            value.split_once('.').map(|(_, f)| f.len()),
            Some(2),
            "{info}"
        );
        value.parse().unwrap()
    })
}

const INFO_STATS: &[&str] = &["INFO", "stats"];

#[tokio::test]
async fn a_client_counts_the_bytes_it_sends_and_is_sent() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let info_request = encode(INFO_STATS).len();
    // Its own request is read before it runs, its reply not yet written.
    let (info, first) = info_stats(&mut client).await;
    assert_eq!(
        net(&info),
        Net {
            input: info_request,
            output: 0,
            repl_input: 0,
            repl_output: 0,
        }
    );
    // Even a request that fails, and its error reply.
    assert_eq!(client.call(&["PING"]).await, simple("PONG"));
    client.send(&["NOSUCH"]).await;
    let Value::Error(error) = client.reply().await else {
        panic!("NOSUCH did not fail");
    };
    let (info, _) = info_stats(&mut client).await;
    assert_eq!(
        net(&info),
        Net {
            input: 2 * info_request + encode(&["PING"]).len() + encode(&["NOSUCH"]).len(),
            output: first + "+PONG\r\n".len() + error.len() + 3,
            repl_input: 0,
            repl_output: 0,
        }
    );
}

#[tokio::test]
async fn the_rates_follow_the_traffic() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let (info, _) = info_stats(&mut client).await;
    // None but the bytes of this request, if a sample came after it.
    assert!(rates(&info).iter().all(|&rate| rate < 1.0), "{info}");
    // Enough traffic, over enough samples, to show in the mean.
    let value = "x".repeat(64 * 1024);
    for _ in 0..20 {
        assert_eq!(client.call(&["SET", "k", &value]).await, ok());
        assert!(matches!(client.call(&["GET", "k"]).await, Value::Bulk(_)));
        sleep(Duration::from_millis(20)).await;
    }
    let (info, _) = info_stats(&mut client).await;
    let [input, output, repl_input, repl_output] = rates(&info);
    assert!(input > 0.0 && output > 0.0, "{info}");
    assert_eq!((repl_input, repl_output), (0.0, 0.0), "{info}");
}

#[tokio::test]
async fn config_resetstat_counts_from_zero_again() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let value = "x".repeat(64 * 1024);
    for _ in 0..5 {
        assert_eq!(client.call(&["SET", "k", &value]).await, ok());
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(client.call(&["CONFIG", "RESETSTAT"]).await, ok());
    let (info, _) = info_stats(&mut client).await;
    // Only the reply to `RESETSTAT` was written since, and only `INFO`
    // read. The rates' samples of the traffic before are gone too, as
    // Redis drops them, but a sample may have come since.
    assert_eq!(
        net(&info),
        Net {
            input: encode(INFO_STATS).len(),
            output: "+OK\r\n".len(),
            repl_input: 0,
            repl_output: 0,
        }
    );
    assert!(rates(&info).iter().all(|&rate| rate < 1.0), "{info}");
}

/// A leader counts its replica's handshake as a client's, but the snapshot
/// and the stream as replication's, and neither the `FULLRESYNC` reply
/// nor the newlines that keep the link alive.
#[tokio::test]
async fn a_leader_counts_the_snapshot_and_stream_as_replication() {
    let leader_port = common::start_server(None);
    let mut replica = Client::connect(leader_port).await;
    let handshake: [&[&str]; 4] = [
        &["PING"],
        &["REPLCONF", "listening-port", "1"],
        &["REPLCONF", "capa", "psync2"],
        &["PSYNC", "?", "-1"],
    ];
    // One step at a time, as Redis refuses a `PSYNC` behind unsent replies.
    assert_eq!(replica.call(handshake[0]).await, simple("PONG"));
    assert_eq!(replica.call(handshake[1]).await, ok());
    assert_eq!(replica.call(handshake[2]).await, ok());
    replica.send(handshake[3]).await;
    replica.read_until(b"FULLRESYNC").await;
    // The rest of the reply, and any newlines, up to the snapshot's.
    replica.read_until(b"$").await;
    let len = replica.read_until(b"\r\n").await;
    let len: usize = std::str::from_utf8(&len[..len.len() - 2])
        .unwrap()
        .parse()
        .unwrap();
    replica.read_exact(len).await;
    let snapshot = format!("${len}\r\n").len() + len;

    let mut client = Client::connect(leader_port).await;
    assert_eq!(client.call(&["SET", "k", "v"]).await, ok());
    let mut stream = encode(&["SELECT", "0"]);
    stream.extend(encode(&["SET", "k", "v"]));
    replica.expect_raw(&stream).await;

    // The leader counts a write when the socket call returns, which can be
    // after the replica has read it, so ask until the stream is counted.
    // Each earlier `INFO` adds its request and reply to the client's counts.
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut infos = 0;
    let mut earlier_replies = 0;
    let info = loop {
        let (info, len) = info_stats(&mut client).await;
        infos += 1;
        if net(&info).repl_output >= snapshot + stream.len() || Instant::now() >= deadline {
            break info;
        }
        earlier_replies += len;
        sleep(Duration::from_millis(10)).await;
    };
    let handshake: usize = handshake.iter().map(|parts| encode(parts).len()).sum();
    assert_eq!(
        net(&info),
        Net {
            input: handshake + encode(&["SET", "k", "v"]).len() + infos * encode(INFO_STATS).len(),
            output: "+PONG\r\n+OK\r\n+OK\r\n".len()
                + "+OK\r\n".len()
                + earlier_replies
                + snapshot
                + stream.len(),
            repl_input: 0,
            repl_output: snapshot + stream.len(),
        }
    );
}

/// A replica counts what its leader sends after the `FULLRESYNC` reply as
/// replication's, the snapshot included, but not its handshake, and its
/// acknowledgements as a client's output.
#[tokio::test]
async fn a_replica_counts_its_leaders_stream_as_replication() {
    const RDB: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/redis-8.12-all-types.rdb"
    ));
    let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica_port = common::start_server(Some(leader.local_addr().unwrap().port()));
    let mut conn = Client::from(leader.accept().await.unwrap().0);
    // In one write, so the replica reads past the `FULLRESYNC` reply with
    // it, with the newlines a Redis leader sends to keep the link alive
    // while it prepares the snapshot.
    let handshake = b"+PONG\r\n+OK\r\n+OK\r\n\n+FULLRESYNC 0123 100\r\n".to_vec();
    let mut synced = b"\n\n".to_vec();
    synced.extend(format!("${}\r\n", RDB.len()).as_bytes());
    synced.extend(RDB);
    let mut stream = encode(&["SET", "foo", "bar"]);
    stream.extend(encode(&["REPLCONF", "GETACK", "*"]));
    synced.extend(&stream);
    let mut burst = handshake;
    burst.extend(&synced);
    conn.raw_write(&burst).await;
    let offset = (100 + stream.len()).to_string();
    let received = conn.read_until(&common::ack(&offset)).await;
    // What the replica wrote past its `PSYNC`: acknowledgements only.
    let psync = b"PSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n";
    let after_psync = |received: &[u8]| {
        received
            .windows(psync.len())
            .position(|w| w == psync)
            .map(|at| received.len() - at - psync.len())
            .expect("no PSYNC")
    };
    let acked = after_psync(&received);

    let mut client = Client::connect(replica_port).await;
    let (info, _) = info_stats(&mut client).await;
    let net = net(&info);
    assert_eq!(net.repl_input, synced.len(), "{info}");
    assert_eq!(net.input, synced.len() + encode(INFO_STATS).len(), "{info}");
    assert_eq!(net.repl_output, 0, "{info}");
    // Acknowledgements may be sent unprompted, so all of those before
    // `INFO`, and none after, if any are.
    let mut later = received;
    while let Ok(n) = conn.try_read() {
        if n == 0 {
            break;
        }
        later.extend(conn.read_exact(n).await);
    }
    assert!(
        (acked..=after_psync(&later)).contains(&net.output),
        "{info}"
    );
}

/// `instantaneous_ops_per_sec`, a whole number of commands a second,
/// sampled as the traffic is, as Redis' `STATS_METRIC_COMMAND`.
fn ops(info: &str) -> u64 {
    field(info, "instantaneous_ops_per_sec").parse().unwrap()
}

#[tokio::test]
async fn the_ops_rate_follows_the_commands_run() {
    let port = common::start_server(None);
    let mut client = Client::connect(port).await;
    let (info, _) = info_stats(&mut client).await;
    // Only `instantaneous_ops_per_sec` lies between, as in Redis.
    let names: Vec<&str> = info
        .split("\r\n")
        .filter_map(|line| Some(line.split_once(':')?.0))
        .collect();
    let at = names
        .iter()
        .position(|&name| name == "total_commands_processed")
        .unwrap();
    assert_eq!(
        names[at + 1..at + 3],
        ["instantaneous_ops_per_sec", "total_net_input_bytes"],
        "{info}"
    );
    // At most this `INFO`, if a sample came after it was counted.
    assert!(ops(&info) < 20, "{info}");
    // Enough commands, over enough samples, to show in the mean.
    let pings: [&[&str]; 100] = [&["PING"]; 100];
    for _ in 0..20 {
        client.send_many(&pings).await;
        client.replies(pings.len()).await;
        sleep(Duration::from_millis(20)).await;
    }
    let (info, _) = info_stats(&mut client).await;
    assert!(ops(&info) >= 20, "{info}");
    assert_eq!(client.call(&["CONFIG", "RESETSTAT"]).await, ok());
    let (info, _) = info_stats(&mut client).await;
    assert!(ops(&info) < 20, "{info}");
}
