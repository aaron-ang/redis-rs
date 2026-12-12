//! Commands sent to an in-process server over TCP, as clients send them:
//! each benchmark writes one batch of pipelined commands and reads every
//! reply, so it covers request parsing, command execution and reply
//! encoding on the command thread.

use std::{
    io::{Read, Write},
    net::{TcpListener as StdTcpListener, TcpStream},
    rc::Rc,
    sync::OnceLock,
};

use divan::Bencher;
use tokio::{net::TcpListener, task::LocalSet};

use redis_rs::{serve, AofOptions, Config, Databases};

fn main() {
    divan::main();
}

/// The size of the values `GET` and `SET` move, as in `benches/benchmark.sh`.
const VALUE_SIZE: usize = 1024;

/// Start the server once, on its own thread, as the binary runs it: every
/// connection on one single-threaded runtime, no I/O threads, and no
/// `save` rules. Returns its port.
fn port() -> u16 {
    static PORT: OnceLock<u16> = OnceLock::new();
    *PORT.get_or_init(|| {
        let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            let runtime = redis_rs::command_runtime().unwrap();
            LocalSet::new().block_on(&runtime, async move {
                let listener = TcpListener::from_std(listener).unwrap();
                let dir = tempfile::tempdir().unwrap();
                let config = Config::new(
                    port,
                    Some(dir.path().to_path_buf()),
                    None,
                    AofOptions::default(),
                    Rc::new(Databases::default()),
                    None,
                );
                config.live.set_save_rules(Vec::new());
                serve(listener, config, 1).await.unwrap();
            });
        });
        port
    })
}

fn encode(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn bulk(value: &[u8]) -> Vec<u8> {
    let mut out = format!("${}\r\n", value.len()).into_bytes();
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
    out
}

fn int(n: i64) -> Vec<u8> {
    format!(":{n}\r\n").into_bytes()
}

fn array(values: &[Vec<u8>]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", values.len()).into_bytes();
    for value in values {
        out.extend_from_slice(&bulk(value));
    }
    out
}

/// A connection with the commands each round sends and the replies it
/// expects, which every round gets the same.
struct Client {
    stream: TcpStream,
    request: Vec<u8>,
    reply: Vec<u8>,
}

impl Client {
    /// Connect, run `setup` once, and check that a first round of
    /// `commands` gets `expected`.
    fn new(setup: &[Vec<u8>], commands: &[Vec<u8>], expected: &[Vec<u8>]) -> Self {
        let mut stream = TcpStream::connect(("127.0.0.1", port())).unwrap();
        stream.set_nodelay(true).unwrap();
        for command in setup {
            stream.write_all(command).unwrap();
            // Every setup command here gets a one-line reply.
            let mut reply = Vec::new();
            while !reply.ends_with(b"\r\n") {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                reply.push(byte[0]);
            }
            assert_ne!(reply[0], b'-', "{}", String::from_utf8_lossy(&reply));
        }
        let mut client = Client {
            stream,
            request: commands.concat(),
            reply: vec![0; expected.iter().map(Vec::len).sum()],
        };
        client.round();
        assert_eq!(
            String::from_utf8_lossy(&client.reply),
            String::from_utf8_lossy(&expected.concat())
        );
        client
    }

    fn round(&mut self) {
        self.stream.write_all(&self.request).unwrap();
        self.stream.read_exact(&mut self.reply).unwrap();
    }
}

fn key(prefix: &str, n: usize) -> Vec<u8> {
    format!("{prefix}:{n}").into_bytes()
}

/// `depth` pipelined `GET`s of distinct keys holding 1 KiB values. A depth
/// of 1 is one request and its reply at a time.
#[divan::bench(args = [1, 10, 100])]
fn get(bencher: Bencher, depth: usize) {
    let value = vec![b'x'; VALUE_SIZE];
    let setup: Vec<_> = (0..depth)
        .map(|n| encode(&[b"SET", &key("get", n), &value]))
        .collect();
    let commands: Vec<_> = (0..depth)
        .map(|n| encode(&[b"GET", &key("get", n)]))
        .collect();
    let expected = vec![bulk(&value); depth];
    let mut client = Client::new(&setup, &commands, &expected);
    bencher.bench_local(|| client.round());
}

/// `depth` pipelined `SET`s of 1 KiB values to distinct keys, which exist
/// after the first round.
#[divan::bench(args = [1, 10, 100])]
fn set(bencher: Bencher, depth: usize) {
    let value = vec![b'x'; VALUE_SIZE];
    let commands: Vec<_> = (0..depth)
        .map(|n| encode(&[b"SET", &key("set", n), &value]))
        .collect();
    let expected = vec![b"+OK\r\n".to_vec(); depth];
    let mut client = Client::new(&[], &commands, &expected);
    bencher.bench_local(|| client.round());
}

/// One pipeline of common commands on strings, counters, lists and sorted
/// sets, each leaving the keyspace as it found it.
#[divan::bench]
fn mixed(bencher: Bencher) {
    let members: Vec<Vec<u8>> = (0..100).map(|n| key("member", n)).collect();
    let mut zadd: Vec<&[u8]> = vec![b"ZADD", b"mixed:zset"];
    let scores: Vec<Vec<u8>> = (0..100).map(|n| n.to_string().into_bytes()).collect();
    for (score, member) in scores.iter().zip(&members) {
        zadd.push(score);
        zadd.push(member);
    }
    let mut rpush: Vec<&[u8]> = vec![b"RPUSH", b"mixed:list"];
    rpush.extend(members.iter().map(Vec::as_slice));
    let setup = [encode(&zadd), encode(&rpush)];

    let commands = [
        encode(&[b"SET", b"mixed:str", b"hello"]),
        encode(&[b"GET", b"mixed:str"]),
        encode(&[b"EXPIRE", b"mixed:str", b"100"]),
        encode(&[b"PERSIST", b"mixed:str"]),
        encode(&[b"INCRBY", b"mixed:counter", b"1"]),
        encode(&[b"DECRBY", b"mixed:counter", b"1"]),
        encode(&[b"LPUSH", b"mixed:queue", b"x"]),
        encode(&[b"LPOP", b"mixed:queue"]),
        encode(&[b"LRANGE", b"mixed:list", b"0", b"-1"]),
        encode(&[b"MSET", b"mixed:a", b"1", b"mixed:b", b"2"]),
        encode(&[b"MGET", b"mixed:a", b"mixed:b"]),
        encode(&[b"ZADD", b"mixed:zset", b"50", b"member:50"]),
        encode(&[b"ZSCORE", b"mixed:zset", b"member:50"]),
        encode(&[b"ZRANK", b"mixed:zset", b"member:50"]),
        encode(&[b"ZCARD", b"mixed:zset"]),
        encode(&[b"ZRANGE", b"mixed:zset", b"0", b"9"]),
    ];
    let expected = [
        b"+OK\r\n".to_vec(),
        bulk(b"hello"),
        int(1),
        int(1),
        int(1),
        int(0),
        int(1),
        bulk(b"x"),
        array(&members),
        b"+OK\r\n".to_vec(),
        array(&[b"1".to_vec(), b"2".to_vec()]),
        int(0),
        bulk(b"50"),
        int(50),
        int(100),
        array(&members[..10]),
    ];
    let mut client = Client::new(&setup, &commands, &expected);
    bencher.bench_local(|| client.round());
}
