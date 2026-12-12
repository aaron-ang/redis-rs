//! Differential fuzzing against a reference Redis 8.12.
//!
//! Each case is a random sequence of commands over a small keyspace, so
//! that keys collide and commands meet values of the wrong type. The same
//! sequence goes to a reference `redis-server` and to redis-rs, each on a
//! fresh connection after `FLUSHALL`, and their replies are compared after
//! the normalisation in [`equivalent`]. A sequence whose replies differ is
//! shrunk to a minimal one that still differs at the same command, and
//! printed with the seed that generated it.
//!
//! The test is skipped unless `REDIS_RS_REFERENCE_SERVER` names a Redis
//! 8.12 `redis-server` binary, so `cargo test` needs no Redis; the tests
//! at the end of this file check the harness itself without one. The harness
//! starts that binary itself, on a Unix socket in a fresh temporary
//! directory, and stops it when done; redis-rs runs in this process, on
//! a loopback port, as in the other integration tests. Run it with:
//!
//! ```sh
//! REDIS_RS_REFERENCE_SERVER=/path/to/redis-server \
//!     REDIS_RS_FUZZ_CASES=2000 REDIS_RS_FUZZ_SEED=1 \
//!     cargo test --test differential_fuzz -- --nocapture
//! ```
//!
//! - `REDIS_RS_FUZZ_CASES`: how many sequences to run. The default, 200,
//!   is a smoke run; set it higher for a real search.
//! - `REDIS_RS_FUZZ_SEED`: the seed of the first case (default: from the
//!   clock, printed). Case `i` uses seed `REDIS_RS_FUZZ_SEED + i`, so a
//!   failing case reruns alone with its printed seed and
//!   `REDIS_RS_FUZZ_CASES=1`, plus `REDIS_RS_FUZZ_KNOWN_GAPS=1` if the
//!   failing run had it, since it changes what a seed generates.
//! - `REDIS_RS_FUZZ_MAX_MISMATCHES`: how many distinct mismatches to
//!   shrink and report before failing (default 1).
//! - `REDIS_RS_FUZZ_KNOWN_GAPS=1`: also generate the options redis-rs is
//!   known to lack (see [`known_gaps`]), which otherwise hide other
//!   mismatches in the same commands. There are none at present.
//!
//! Hashes and sets are not generated at all: redis-rs does not implement
//! them yet (#10).

mod common;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashSet},
    fmt,
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::OnceLock,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// How long either server may take over one reply.
const REPLY_TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn differential_fuzz_against_reference_redis() {
    let Some(binary) = std::env::var_os("REDIS_RS_REFERENCE_SERVER") else {
        eprintln!("skipped: set REDIS_RS_REFERENCE_SERVER to a Redis 8.12 redis-server binary");
        return;
    };
    let cases: u64 = env_number("REDIS_RS_FUZZ_CASES").unwrap_or(200);
    assert!(cases > 0, "REDIS_RS_FUZZ_CASES must be at least 1");
    let first_seed = env_number("REDIS_RS_FUZZ_SEED").unwrap_or_else(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    });
    let max_mismatches: usize =
        env_number("REDIS_RS_FUZZ_MAX_MISMATCHES").map_or(1, |n| usize::try_from(n).unwrap());
    assert!(
        max_mismatches > 0,
        "REDIS_RS_FUZZ_MAX_MISMATCHES must be at least 1"
    );
    let end_seed = first_seed
        .checked_add(cases)
        .expect("REDIS_RS_FUZZ_SEED + REDIS_RS_FUZZ_CASES overflows");
    eprintln!("differential fuzz: {cases} cases from seed {first_seed}");

    let reference = ReferenceServer::start(Path::new(&binary));
    let servers = Servers {
        reference: reference.socket.clone(),
        redis_rs: Cell::new(common::start_server(None)),
        coverage: RefCell::default(),
    };

    let mut seen = HashSet::new();
    let mut reports = Vec::new();
    for seed in first_seed..end_seed {
        let sequence = generate(&mut Rng::new(seed));
        let Some(mismatch) = servers.run(&sequence) else {
            continue;
        };
        // One report per command and pair of reply kinds: most cases that
        // fail again fail for a reason already reported.
        if !seen.insert(mismatch.signature.clone()) {
            continue;
        }
        let minimal = shrink(&servers, sequence.clone(), &mismatch);
        // A difference that depends on timing may not come back: report
        // the whole sequence then.
        let report = match servers.run(&minimal) {
            Some(shrunk) => shrunk.report(&minimal),
            None => format!(
                "(did not recur once shrunk)\n{}",
                mismatch.report(&sequence)
            ),
        };
        let gaps = if known_gaps() {
            " (with REDIS_RS_FUZZ_KNOWN_GAPS=1)"
        } else {
            ""
        };
        reports.push(format!("seed {seed}{gaps}:\n{report}"));
        if reports.len() >= max_mismatches {
            break;
        }
    }
    // How many replies of each kind Redis gave each command, shrinking
    // included, to show what the run exercised.
    eprintln!("coverage (command: reply kind count ...):");
    for (command, kinds) in servers.coverage.borrow().iter() {
        let kinds: Vec<_> = kinds.iter().map(|(k, n)| format!("{k} {n}")).collect();
        eprintln!("  {command}: {}", kinds.join(", "));
    }
    assert!(
        reports.is_empty(),
        "{} mismatch(es) with the reference Redis:\n\n{}",
        reports.len(),
        reports.join("\n")
    );
}

fn env_number(name: &str) -> Option<u64> {
    std::env::var(name).ok().map(|v| {
        v.parse()
            .unwrap_or_else(|_| panic!("{name} must be a number"))
    })
}

// ---------------------------------------------------------------------------
// Servers
// ---------------------------------------------------------------------------

/// A `redis-server` this test started, on a Unix socket in its own
/// temporary directory, killed on drop.
struct ReferenceServer {
    child: Child,
    socket: PathBuf,
    /// Removed on drop, after the server is gone.
    _dir: tempfile::TempDir,
}

impl ReferenceServer {
    fn start(binary: &Path) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("redis-rs-difffuzz-")
            .tempdir_in("/tmp")
            .unwrap();
        let socket = dir.path().join("redis.sock");
        let child = Command::new(binary)
            .args(["--port", "0", "--unixsocket"])
            .arg(&socket)
            .args(["--save", "", "--appendonly", "no", "--dir"])
            .arg(dir.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("cannot start {}: {e}", binary.display()));
        let server = Self {
            child,
            socket,
            _dir: dir,
        };
        let deadline = Instant::now() + REPLY_TIMEOUT;
        while UnixStream::connect(&server.socket).is_err() {
            assert!(
                Instant::now() < deadline,
                "the reference server never started"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let Reply::Bulk(Some(info)) =
            Conn::reference(&server.socket).call(&args(&["INFO", "server"]))
        else {
            panic!("the reference server did not answer INFO");
        };
        let info = String::from_utf8_lossy(&info);
        let version = info
            .lines()
            .find_map(|l| l.strip_prefix("redis_version:"))
            .unwrap_or("unknown");
        // Another version would report its own differences as redis-rs'.
        assert!(
            version.starts_with("8.12."),
            "the reference server is Redis {version}, not 8.12"
        );
        eprintln!("reference redis-server {version}");
        server
    }
}

impl Drop for ReferenceServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Where to reach the two servers under comparison.
struct Servers {
    reference: PathBuf,
    /// Replaced by a new server if a closed connection turns out to have
    /// taken the server down with it.
    redis_rs: Cell<u16>,
    /// For each command name, how many of Redis' replies were of each kind.
    coverage: RefCell<BTreeMap<String, BTreeMap<String, u64>>>,
}

impl Servers {
    /// Whether redis-rs still answers on its port. A panic in a command
    /// usually ends only its connection.
    fn redis_rs_answers(&self) -> bool {
        TcpStream::connect(("127.0.0.1", self.redis_rs.get())).is_ok_and(|stream| {
            Conn::tcp(stream).call(&args(&["PING"])) == Reply::Simple("PONG".into())
        })
    }

    /// Run `sequence` on both servers, each emptied first and on a fresh
    /// connection, and return the first command whose replies differ.
    fn run(&self, sequence: &[Vec<String>]) -> Option<Mismatch> {
        let mut reference = Conn::reference(&self.reference);
        let mut redis_rs = Conn::redis_rs(self.redis_rs.get());
        for conn in [&mut reference, &mut redis_rs] {
            assert_eq!(conn.call(&args(&["FLUSHALL"])), Reply::Simple("OK".into()));
        }
        let mut transaction = Transaction::default();
        for (index, command) in sequence.iter().enumerate() {
            let expected = reference.call(command);
            *self
                .coverage
                .borrow_mut()
                .entry(command[0].to_ascii_uppercase())
                .or_default()
                .entry(expected.kind())
                .or_default() += 1;
            let got = redis_rs.call(command);
            if got == Reply::Closed && !self.redis_rs_answers() {
                // A server that panicked keeps answering on new
                // connections. One that does not is either gone or hung;
                // the harness has no handle to stop it, so it is left
                // behind and a new one takes its place.
                self.redis_rs.set(common::start_server(None));
            }
            if let Some(signature) = transaction.difference(command, &expected, &got) {
                return Some(Mismatch {
                    index,
                    expected,
                    got,
                    signature,
                });
            }
            if let (true, true, Reply::Bulk(Some(key))) = (
                transaction.queued.is_none(),
                command[0].eq_ignore_ascii_case("RANDOMKEY"),
                &got,
            ) {
                // The rule for RANDOMKEY in `equivalent` accepts any key, so
                // check that redis-rs gave one that exists.
                let key = String::from_utf8_lossy(key).into_owned();
                if redis_rs.call(&["EXISTS".to_owned(), key]) != Reply::Integer(1) {
                    return Some(Mismatch {
                        index,
                        expected,
                        got,
                        signature: ("RANDOMKEY".into(), "bulk".into(), "no such key".into()),
                    });
                }
            }
            transaction.track(command, &expected);
        }
        None
    }
}

/// One connection, to either server, over which commands are sent one at
/// a time.
struct Conn {
    writer: Box<dyn Write>,
    reader: BufReader<Box<dyn Read>>,
}

impl Conn {
    fn reference(socket: &Path) -> Self {
        let stream = UnixStream::connect(socket).unwrap();
        stream.set_read_timeout(Some(REPLY_TIMEOUT)).unwrap();
        Self {
            writer: Box::new(stream.try_clone().unwrap()),
            reader: BufReader::new(Box::new(stream)),
        }
    }

    fn redis_rs(port: u16) -> Self {
        Self::tcp(TcpStream::connect(("127.0.0.1", port)).unwrap())
    }

    fn tcp(stream: TcpStream) -> Self {
        stream.set_read_timeout(Some(REPLY_TIMEOUT)).unwrap();
        stream.set_nodelay(true).unwrap();
        Self {
            writer: Box::new(stream.try_clone().unwrap()),
            reader: BufReader::new(Box::new(stream)),
        }
    }

    fn call(&mut self, command: &[String]) -> Reply {
        let mut frame = format!("*{}\r\n", command.len()).into_bytes();
        for part in command {
            frame.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
            frame.extend_from_slice(part.as_bytes());
            frame.extend_from_slice(b"\r\n");
        }
        if self.writer.write_all(&frame).is_err() {
            return Reply::Closed;
        }
        Reply::read(&mut self.reader)
    }
}

/// A RESP2 reply, keeping bulk strings as bytes and nulls apart from empty
/// values.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Reply>>),
    /// The connection closed, or failed, before a whole reply came.
    Closed,
    /// Bytes that are not a RESP2 reply, described.
    Malformed(String),
}

impl Reply {
    /// One reply: [`Reply::Closed`] if the connection closes or fails
    /// first, or [`Reply::Malformed`] if the bytes are not RESP2.
    fn read(reader: &mut impl BufRead) -> Self {
        let mut line = Vec::new();
        match reader.read_until(b'\n', &mut line) {
            Ok(_) if line.ends_with(b"\r\n") => {}
            Ok(_) if line.ends_with(b"\n") => {
                return Self::Malformed(format!(
                    "a header without CR: {:?}",
                    String::from_utf8_lossy(&line)
                ));
            }
            Ok(_) | Err(_) => return Self::Closed,
        }
        line.truncate(line.len() - 2);
        let Ok(line) = String::from_utf8(line) else {
            return Self::Malformed("a header that is not UTF-8".into());
        };
        let malformed = || Self::Malformed(format!("header {line:?}"));
        let Some(kind) = line.chars().next() else {
            return malformed();
        };
        let rest = &line[kind.len_utf8()..];
        // `str::parse` takes a leading `+`, which RESP does not.
        let length = rest
            .parse::<i64>()
            .ok()
            .filter(|_| !rest.starts_with('+'))
            .ok_or(());
        match (kind, length) {
            ('+', _) => Self::Simple(rest.to_owned()),
            ('-', _) => Self::Error(rest.to_owned()),
            (':', Ok(n)) => Self::Integer(n),
            ('$', Ok(-1)) => Self::Bulk(None),
            ('*', Ok(-1)) => Self::Array(None),
            ('$', Ok(n)) if n >= 0 => {
                let n = usize::try_from(n).unwrap();
                let mut bytes = vec![0; n + 2];
                if reader.read_exact(&mut bytes).is_err() {
                    return Self::Closed;
                }
                if !bytes.ends_with(b"\r\n") {
                    return Self::Malformed(format!("a {n}-byte bulk string without CRLF"));
                }
                bytes.truncate(n);
                Self::Bulk(Some(bytes))
            }
            ('*', Ok(n)) if n >= 0 => {
                let mut items = Vec::new();
                for _ in 0..n {
                    match Self::read(reader) {
                        item @ (Self::Closed | Self::Malformed(_)) => return item,
                        item => items.push(item),
                    }
                }
                Self::Array(Some(items))
            }
            _ => malformed(),
        }
    }

    /// The kind of reply, for a [`Signature`]: for an error, its code,
    /// which is its first word.
    fn kind(&self) -> String {
        match self {
            Self::Simple(_) => "simple".into(),
            Self::Error(e) => format!("error {}", e.split(' ').next().unwrap_or_default()),
            Self::Integer(_) => "integer".into(),
            Self::Bulk(None) | Self::Array(None) => "null".into(),
            Self::Bulk(Some(_)) => "bulk".into(),
            Self::Array(Some(_)) => "array".into(),
            Self::Closed => "closed".into(),
            Self::Malformed(_) => "malformed".into(),
        }
    }
}

impl fmt::Debug for Reply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Simple(s) => write!(f, "+{s}"),
            Self::Error(e) => write!(f, "-{e}"),
            Self::Integer(n) => write!(f, ":{n}"),
            Self::Bulk(None) => f.write_str("(nil)"),
            Self::Bulk(Some(b)) => write!(f, "{:?}", String::from_utf8_lossy(b)),
            Self::Array(None) => f.write_str("(nil array)"),
            Self::Array(Some(items)) => f.debug_list().entries(items).finish(),
            Self::Closed => f.write_str("(connection closed)"),
            Self::Malformed(what) => write!(f, "(malformed: {what})"),
        }
    }
}

/// What the shrinker keeps while it removes commands, and what tells
/// distinct mismatches apart: the name of the command whose replies differ
/// (for `EXEC`, of the first queued command whose replies differ), and the
/// kinds of its two replies. One mismatch is not a pair of kinds:
/// `("RANDOMKEY", "bulk", "no such key")`, for a key that does not exist.
type Signature = (String, String, String);

/// The first command in a sequence whose replies differ.
struct Mismatch {
    index: usize,
    expected: Reply,
    got: Reply,
    signature: Signature,
}

impl Mismatch {
    fn report(&self, sequence: &[Vec<String>]) -> String {
        use fmt::Write as _;
        let mut out = String::new();
        for (i, command) in sequence.iter().enumerate() {
            let marker = if i == self.index { ">>" } else { "  " };
            writeln!(out, "{marker} {}", quote(command)).unwrap();
        }
        writeln!(out, "   Redis:    {:?}", self.expected).unwrap();
        writeln!(out, "   redis-rs: {:?}", self.got).unwrap();
        out
    }
}

/// `command` on one line, with arguments that are empty or hold spaces or
/// quotes in Rust string syntax.
fn quote(command: &[String]) -> String {
    command
        .iter()
        .map(|part| {
            if part.is_empty() || part.contains([' ', '"', '\'']) {
                format!("{part:?}")
            } else {
                part.clone()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

// ---------------------------------------------------------------------------
// Shrinking
// ---------------------------------------------------------------------------

/// The smallest sequence found, by removing ever smaller runs of commands
/// from `sequence`, that still differs at the same command with the same
/// kinds of replies as `mismatch`.
fn shrink(
    servers: &Servers,
    mut sequence: Vec<Vec<String>>,
    mismatch: &Mismatch,
) -> Vec<Vec<String>> {
    // Everything after the differing command is irrelevant.
    sequence.truncate(mismatch.index + 1);
    let still_fails = |candidate: &[Vec<String>]| {
        servers
            .run(candidate)
            .is_some_and(|m| m.index == candidate.len() - 1 && m.signature == mismatch.signature)
    };
    let mut chunk = sequence.len().div_ceil(2).max(1);
    loop {
        let mut removed_any = false;
        let mut start = 0;
        // Never remove the last command, the one that differs.
        while start < sequence.len() - 1 {
            let end = (start + chunk).min(sequence.len() - 1);
            let mut candidate = sequence[..start].to_vec();
            candidate.extend_from_slice(&sequence[end..]);
            if still_fails(&candidate) {
                sequence = candidate;
                removed_any = true;
            } else {
                start = end;
            }
        }
        if chunk == 1 && !removed_any {
            return sequence;
        }
        if !removed_any {
            chunk = chunk.div_ceil(2);
        }
    }
}

// ---------------------------------------------------------------------------
// Normalisation
// ---------------------------------------------------------------------------

/// Commands inside a `MULTI`, so that `EXEC`'s replies can be compared with
/// the rules of the commands that made them.
#[derive(Default)]
struct Transaction {
    queued: Option<Vec<Vec<String>>>,
}

impl Transaction {
    /// Follow `MULTI`, `EXEC` and `DISCARD` by the reference's replies.
    fn track(&mut self, command: &[String], reply: &Reply) {
        let name = command[0].to_ascii_uppercase();
        match (&mut self.queued, name.as_str(), reply) {
            (None, "MULTI", Reply::Simple(ok)) if ok == "OK" => self.queued = Some(Vec::new()),
            (Some(_), "EXEC" | "DISCARD", _) => self.queued = None,
            (Some(queued), _, Reply::Simple(s)) if s == "QUEUED" => queued.push(command.to_vec()),
            _ => {}
        }
    }

    /// The signature of the difference between the replies to `command`,
    /// if they are not [`equivalent`].
    fn difference(&self, command: &[String], expected: &Reply, got: &Reply) -> Option<Signature> {
        let signature = |command: &[String], expected: &Reply, got: &Reply| {
            (command[0].to_ascii_uppercase(), expected.kind(), got.kind())
        };
        if let (Some(queued), "EXEC", Reply::Array(Some(e)), Reply::Array(Some(g))) = (
            &self.queued,
            command[0].to_ascii_uppercase().as_str(),
            expected,
            got,
        ) {
            if e.len() == g.len() && e.len() == queued.len() {
                return queued
                    .iter()
                    .zip(e.iter().zip(g))
                    .find(|(c, (e, g))| !equivalent(c, e, g))
                    .map(|(c, (e, g))| signature(c, e, g));
            }
        }
        (!equivalent(command, expected, got)).then(|| signature(command, expected, got))
    }
}

/// Whether redis-rs' reply `got` to `command` counts as equal to Redis'
/// `expected`. Each rule below is a known, accepted source of difference;
/// everything else must match byte for byte.
fn equivalent(command: &[String], expected: &Reply, got: &Reply) -> bool {
    if expected == got {
        return true;
    }
    let name = command[0].to_ascii_uppercase();
    let sub = command.get(1).map(|s| s.to_ascii_uppercase());
    match (name.as_str(), expected, got) {
        // The two servers run each command a moment apart, so times
        // computed from the clock may differ a little. Negative replies (no
        // key, no expiry) must match exactly.
        //
        // A relative expiry is a whole number of seconds set moments
        // earlier, which TTL rounds back to the same second on both, so TTL
        // is exact up to the generator's longest relative expiry: this
        // assumes less than half a second passes between setting an expiry
        // and reading it, and catches a TTL that truncates rather than
        // rounds as Redis does. Above
        // that are only far-future absolute expiries, whose remaining time
        // the two servers may round across a half second: one second off.
        ("TTL", Reply::Integer(e), Reply::Integer(g)) => {
            *e > MAX_RELATIVE_SECONDS && *g >= 0 && e.abs_diff(*g) <= 1
        }
        // An absolute expiry comes back exactly; one set relative to each
        // server's clock may straddle a second.
        ("EXPIRETIME", Reply::Integer(e), Reply::Integer(g)) => {
            *e >= 0
                && !UNIX_SECONDS.contains(&e.to_string().as_str())
                && *g >= 0
                && e.abs_diff(*g) <= 1
        }
        // Milliseconds differ by the time between the two servers' runs,
        // allowed generously so a slow machine does not fail.
        ("PTTL", Reply::Integer(e), Reply::Integer(g)) => {
            *e >= 0 && *g >= 0 && e.abs_diff(*g) <= 250
        }
        ("PEXPIRETIME", Reply::Integer(e), Reply::Integer(g)) => {
            *e >= 0
                && !UNIX_MILLIS.contains(&e.to_string().as_str())
                && *g >= 0
                && e.abs_diff(*g) <= 250
        }
        // A random key: only whether the database is empty is fixed.
        // `Servers::run` checks that redis-rs' key exists, but only outside
        // a transaction: a RANDOMKEY inside `EXEC` is not checked.
        ("RANDOMKEY", Reply::Bulk(e), Reply::Bulk(g)) => e.is_some() == g.is_some(),
        // KEYS lists keys in hash table order, which Redis leaves
        // unspecified.
        ("KEYS", Reply::Array(Some(e)), Reply::Array(Some(g))) => sorted(e) == sorted(g),
        // Likewise SCAN, which the generator only sends with a COUNT that
        // covers the whole keyspace, so both must finish in one call, with
        // cursor 0.
        ("SCAN", Reply::Array(Some(e)), Reply::Array(Some(g))) => match (&e[..], &g[..]) {
            ([ec, Reply::Array(Some(ek))], [gc, Reply::Array(Some(gk))]) => {
                ec == gc && sorted(ek) == sorted(gk)
            }
            _ => false,
        },
        // OBJECT ENCODING names internal encodings, which redis-rs need not
        // share; only whether the key exists, and errors, are compared.
        ("OBJECT", e, g) if sub.as_deref() == Some("ENCODING") => {
            matches!(e, Reply::Bulk(Some(_))) && matches!(g, Reply::Bulk(Some(_)))
        }
        _ => false,
    }
}

fn sorted(items: &[Reply]) -> Vec<Reply> {
    let mut items = items.to_vec();
    items.sort();
    items
}

// ---------------------------------------------------------------------------
// Generation
// ---------------------------------------------------------------------------

/// `SplitMix64`: small, seedable, and the same on every platform.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number in `0..n`.
    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next_u64() % n as u64).unwrap()
    }

    /// A number in `low..=high`.
    fn range(&mut self, low: i64, high: i64) -> i64 {
        low + i64::try_from(self.next_u64() % (high - low + 1).unsigned_abs()).unwrap()
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len())]
    }
}

/// Few keys, so that commands collide on them and meet values of the
/// wrong type.
const KEYS: &[&str] = &["k1", "k2", "k3", "k4"];
const VALUES: &[&str] = &[
    "",
    "0",
    "1",
    "-1",
    "7",
    "10",
    "3.5",
    "-0.25",
    "1e3",
    "abc",
    "hello world",
    "9223372036854775807",
    "-9223372036854775808",
];
/// The last member is longer than a listpack holds, so a sorted set with
/// it is a B+ tree in Redis.
const MEMBERS: &[&str] = &[
    "a",
    "b",
    "c",
    "d",
    "e",
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
];
const SCORES: &[&str] = &[
    "0", "-0", "1", "2", "-1", "1.5", "10", "+inf", "-inf", "abc",
];
const SCORE_BOUNDS: &[&str] = &[
    "-inf", "+inf", "0", "1", "(1", "2", "(2", "1.5", "x", "(-inf", "", "1e999", " 1", "nan",
];
const LEX_BOUNDS: &[&str] = &["-", "+", "[a", "(a", "[c", "(c", "[e", "a", "", "+x"];
/// Integers include forms that Redis' parser refuses and Rust's
/// `str::parse` may not: a sign, a leading zero, a space.
const INDICES: &[&str] = &[
    "0", "1", "2", "-1", "-2", "-100", "100", "x", "+1", "01", " 1",
];
const COUNTS: &[&str] = &["0", "1", "2", "10", "-1", "+1", "01", "x"];
const INCREMENTS: &[&str] = &["1", "-3", "100", "x", "9223372036854775807", "+1", "01"];
const FLOAT_INCREMENTS: &[&str] = &[
    "0.1", "-1.5", "3", "1e2", "x", "inf", "+1", " 1", "0x10", "1.7e308",
];
/// The longest relative expiry in [`SECONDS`] and [`MILLIS`], in seconds.
const MAX_RELATIVE_SECONDS: i64 = 2000;
/// Expiries long enough that nothing expires during a run, plus zero and
/// negative ones, which delete at once.
const SECONDS: &[&str] = &["1000", "2000", "0", "-5", "x", "+1000", "01000"];
const MILLIS: &[&str] = &["1000000", "2000000", "0", "-5"];
/// Absolute expiries, in the past or far in the future.
/// A time far in the future, in seconds.
const FUTURE_SECONDS: &str = "4000000000";
const UNIX_SECONDS: &[&str] = &["1", FUTURE_SECONDS];
const UNIX_MILLIS: &[&str] = &["1", "4000000000000"];
const DBS: &[&str] = &["0", "1", "2"];

/// Whether to generate options that redis-rs does not implement yet. There
/// are none at present: a new one is generated only when this holds, until
/// redis-rs implements it.
fn known_gaps() -> bool {
    static GAPS: OnceLock<bool> = OnceLock::new();
    *GAPS.get_or_init(|| std::env::var_os("REDIS_RS_FUZZ_KNOWN_GAPS").is_some_and(|v| v == "1"))
}

fn key(rng: &mut Rng) -> String {
    rng.pick(KEYS).to_owned()
}

/// Usually `home`, the key a data type's commands mostly use, so that a
/// value often lives long enough to be read back; otherwise any key.
fn home_key(rng: &mut Rng, home: &str) -> String {
    if rng.chance(60) {
        home.to_owned()
    } else {
        key(rng)
    }
}

fn value(rng: &mut Rng) -> String {
    rng.pick(VALUES).to_owned()
}

fn args(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|&p| p.to_owned()).collect()
}

/// A random sequence of up to 40 commands, plus the `MULTI`, `EXEC` and
/// `DISCARD` around them. Transactions are generated as
/// `MULTI`, its commands and `EXEC` or `DISCARD`, each its own entry, so
/// the shrinker can drop any of them.
fn generate(rng: &mut Rng) -> Vec<Vec<String>> {
    let len = 1 + rng.below(40);
    let mut sequence = Vec::with_capacity(len + 8);
    while sequence.len() < len {
        if rng.chance(5) {
            sequence.push(args(&["MULTI"]));
            for _ in 0..rng.below(5) {
                sequence.push(command(rng));
            }
            sequence.push(args(&[if rng.chance(85) { "EXEC" } else { "DISCARD" }]));
        } else {
            sequence.push(command(rng));
        }
    }
    sequence
}

/// One random command, weighted towards the data types.
fn command(rng: &mut Rng) -> Vec<String> {
    type Gen = fn(&mut Rng) -> Vec<String>;
    const GENERATORS: &[(usize, Gen)] = &[
        (30, string_command),
        (15, list_command),
        (15, zset_command),
        (12, stream_command),
        (12, keyspace_command),
        (10, expiry_command),
        (4, transaction_command),
        (2, geo_command),
    ];
    let total: usize = GENERATORS.iter().map(|(w, _)| w).sum();
    let mut roll = rng.below(total);
    for (weight, generate) in GENERATORS {
        if roll < *weight {
            return generate(rng);
        }
        roll -= weight;
    }
    unreachable!()
}

fn string_command(rng: &mut Rng) -> Vec<String> {
    let k = home_key(rng, "k1");
    let mut c = match rng.below(27) {
        0..=3 => set_command(rng, k),
        4..=5 => vec!["GET".into(), k],
        6 => vec!["GETSET".into(), k, value(rng)],
        7 => vec!["SETNX".into(), k, value(rng)],
        8 => vec!["SETEX".into(), k, rng.pick(SECONDS).into(), value(rng)],
        9 => vec!["PSETEX".into(), k, rng.pick(MILLIS).into(), value(rng)],
        10 => vec![
            rng.pick(&["MSET", "MSETNX"]).into(),
            k,
            value(rng),
            key(rng),
            value(rng),
        ],
        11 => vec!["MGET".into(), k, key(rng), key(rng)],
        12 => vec!["APPEND".into(), k, value(rng)],
        13 => vec!["STRLEN".into(), k],
        14 => vec![
            rng.pick(&["GETRANGE", "SUBSTR"]).into(),
            k,
            rng.pick(INDICES).into(),
            rng.pick(INDICES).into(),
        ],
        15 => vec![
            "SETRANGE".into(),
            k,
            rng.range(-1, 12).to_string(),
            value(rng),
        ],
        16 => vec![rng.pick(&["INCR", "DECR"]).into(), k],
        17 => vec![
            rng.pick(&["INCRBY", "DECRBY"]).into(),
            k,
            rng.pick(INCREMENTS).into(),
        ],
        18 => vec!["INCRBYFLOAT".into(), k, rng.pick(FLOAT_INCREMENTS).into()],
        19 => vec!["GETDEL".into(), k],
        20 => {
            let mut c = vec!["GETEX".into(), k];
            match rng.below(4) {
                0 => c.push("PERSIST".into()),
                1 => c.extend(args(&["EX", rng.pick(SECONDS)])),
                2 => c.extend(args(&["PXAT", rng.pick(UNIX_MILLIS)])),
                _ => {}
            }
            c
        }
        21 => {
            let mut c = vec!["LCS".into(), k, key(rng)];
            match rng.below(4) {
                0 => c.push("LEN".into()),
                1 => c.push("IDX".into()),
                2 => c.extend(args(&["IDX", "MINMATCHLEN", "1", "WITHMATCHLEN"])),
                _ => {}
            }
            c
        }
        22 => vec!["DIGEST".into(), k],
        23 => increx_command(rng, k),
        24 => msetex_command(rng, k),
        25 => vec![
            "SET".into(),
            k,
            value(rng),
            "PXAT".into(),
            rng.pick(UNIX_MILLIS).into(),
        ],
        _ => {
            let mut c = vec!["DELEX".into(), k];
            if rng.chance(60) {
                c.extend(args(&[rng.pick(&["IFEQ", "IFNE"]), rng.pick(VALUES)]));
            }
            c
        }
    };
    if rng.chance(1) {
        // Wrong arity.
        c.truncate(1);
    }
    c
}

/// `SET` `k`, with a random condition, `GET` and expiry.
fn set_command(rng: &mut Rng, k: String) -> Vec<String> {
    let mut c = vec!["SET".into(), k, value(rng)];
    if rng.chance(30) {
        c.push(rng.pick(&["NX", "XX"]).into());
    }
    if rng.chance(25) {
        c.push("GET".into());
    }
    match rng.below(6) {
        0 => c.extend(args(&["EX", rng.pick(SECONDS)])),
        1 => c.extend(args(&["PX", rng.pick(MILLIS)])),
        2 => c.extend(args(&["EXAT", rng.pick(UNIX_SECONDS)])),
        3 => c.push("KEEPTTL".into()),
        _ => {}
    }
    if rng.chance(5) {
        c.extend(args(&[rng.pick(&["IFEQ", "IFNE"]), rng.pick(VALUES)]));
    }
    c
}

/// `INCREX` `k`, with random increments, bounds and expiry.
fn increx_command(rng: &mut Rng, k: String) -> Vec<String> {
    let mut c = vec!["INCREX".into(), k];
    match rng.below(3) {
        0 => c.extend(args(&["BYINT", rng.pick(&["1", "-2", "5", "x"])])),
        1 => c.extend(args(&["BYFLOAT", rng.pick(&["0.5", "-1", "x"])])),
        _ => {}
    }
    if rng.chance(25) {
        c.push("SATURATE".into());
    }
    if rng.chance(25) {
        c.extend(args(&["LBOUND", rng.pick(&["-5", "0", "1.5"])]));
    }
    if rng.chance(25) {
        c.extend(args(&["UBOUND", rng.pick(&["3", "10", "2.5"])]));
    }
    match rng.below(5) {
        0 => c.extend(args(&["EX", rng.pick(SECONDS)])),
        1 => c.extend(args(&["PXAT", rng.pick(UNIX_MILLIS)])),
        2 => c.push("PERSIST".into()),
        _ => {}
    }
    if rng.chance(10) {
        c.push("ENX".into());
    }
    c
}

/// `MSETEX` of `k` and another key, with a numkeys that may not match.
fn msetex_command(rng: &mut Rng, k: String) -> Vec<String> {
    let mut c = vec![
        "MSETEX".into(),
        rng.pick(&["2", "2", "2", "1", "0", "3"]).into(),
    ];
    c.extend([k, value(rng), key(rng), value(rng)]);
    if rng.chance(30) {
        c.push(rng.pick(&["NX", "XX"]).into());
    }
    match rng.below(4) {
        0 => c.extend(args(&["PX", rng.pick(MILLIS)])),
        // Only a future time: unlike SET, MSETEX stores keys whose time
        // has passed, on both servers, and Redis' active expiry then
        // removes them at a moment of its own, which DBSIZE would show.
        1 => c.extend(args(&["EXAT", FUTURE_SECONDS])),
        2 => c.push("KEEPTTL".into()),
        _ => {}
    }
    c
}

fn list_command(rng: &mut Rng) -> Vec<String> {
    let k = home_key(rng, "k2");
    match rng.below(8) {
        0..=2 => {
            let mut c = vec![rng.pick(&["LPUSH", "RPUSH"]).into(), k];
            for _ in 0..=rng.below(3) {
                c.push(rng.pick(MEMBERS).into());
            }
            c
        }
        3 | 4 => {
            let mut c = vec!["LPOP".into(), k];
            if rng.chance(40) {
                c.push(rng.pick(COUNTS).into());
            }
            c
        }
        5 => vec!["LLEN".into(), k],
        _ => vec![
            "LRANGE".into(),
            k,
            rng.pick(INDICES).into(),
            rng.pick(INDICES).into(),
        ],
    }
}

fn zset_command(rng: &mut Rng) -> Vec<String> {
    let k = home_key(rng, "k3");
    match rng.below(10) {
        0..=2 => {
            let mut c = vec!["ZADD".into(), k];
            for flag in ["NX", "XX", "GT", "LT", "CH", "INCR"] {
                if rng.chance(8) {
                    c.push(flag.into());
                }
            }
            for _ in 0..=rng.below(2) {
                c.push(rng.pick(SCORES).into());
                c.push(rng.pick(MEMBERS).into());
            }
            c
        }
        3 => vec!["ZCARD".into(), k],
        4..=6 => {
            let mut c = vec!["ZRANGE".into(), k];
            let by = rng.below(3);
            let (bounds, keyword) = match by {
                0 => (INDICES, None),
                1 => (SCORE_BOUNDS, Some("BYSCORE")),
                _ => (LEX_BOUNDS, Some("BYLEX")),
            };
            c.push(rng.pick(bounds).into());
            c.push(rng.pick(bounds).into());
            c.extend(keyword.map(Into::into));
            if rng.chance(30) {
                c.push("REV".into());
            }
            if by > 0 && rng.chance(30) {
                c.extend(args(&[
                    "LIMIT",
                    rng.pick(&["0", "1", "-1", "5", "-9223372036854775808"]),
                    rng.pick(&["1", "2", "-1", "0", "-9223372036854775808"]),
                ]));
            }
            if rng.chance(30) {
                c.push("WITHSCORES".into());
            }
            c
        }
        7 => {
            let mut c = vec!["ZRANK".into(), k, rng.pick(MEMBERS).into()];
            if rng.chance(30) {
                c.push("WITHSCORE".into());
            }
            c
        }
        8 => vec![
            "ZREM".into(),
            k,
            rng.pick(MEMBERS).into(),
            rng.pick(MEMBERS).into(),
        ],
        _ => vec!["ZSCORE".into(), k, rng.pick(MEMBERS).into()],
    }
}

/// Stream IDs always have an explicit millisecond part: `*` would put the
/// clock in the reply.
fn stream_id(rng: &mut Rng) -> String {
    match rng.below(6) {
        0 => format!("{}-*", rng.range(0, 5)),
        1 => "0-0".into(),
        _ => format!("{}-{}", rng.range(0, 5), rng.range(0, 2)),
    }
}

fn stream_command(rng: &mut Rng) -> Vec<String> {
    let k = home_key(rng, "k4");
    match rng.below(9) {
        0..=3 => {
            let mut c = vec!["XADD".into(), k];
            if rng.chance(10) {
                c.push("NOMKSTREAM".into());
            }
            if rng.chance(10) {
                c.push(rng.pick(&["KEEPREF", "DELREF", "ACKED"]).into());
            }
            if rng.chance(15) {
                c.push(rng.pick(&["MAXLEN", "MINID"]).into());
                if rng.chance(30) {
                    c.push(rng.pick(&["=", "~"]).into());
                }
                c.push(rng.pick(&["0", "1", "2", "2-1"]).into());
                if c.contains(&"~".to_owned()) && rng.chance(50) {
                    c.extend(args(&["LIMIT", rng.pick(&["0", "1", "10"])]));
                }
            }
            c.push(stream_id(rng));
            c.extend(args(&[rng.pick(MEMBERS), rng.pick(VALUES)]));
            c
        }
        4 => vec!["XLEN".into(), k],
        5 => {
            let mut c = vec![
                "XRANGE".into(),
                k,
                rng.pick(&["-", "0", "2", "(1-0"]).into(),
                rng.pick(&["+", "3", "2-1"]).into(),
            ];
            if rng.chance(30) {
                c.extend(args(&["COUNT", rng.pick(&["0", "1", "2"])]));
            }
            c
        }
        6 => vec![
            "XREVRANGE".into(),
            k,
            rng.pick(&["+", "3"]).into(),
            rng.pick(&["-", "1"]).into(),
        ],
        7 => {
            let mut c = vec!["XTRIM".into(), k];
            if rng.chance(50) {
                c.push("MAXLEN".into());
            } else {
                c.push("MINID".into());
            }
            if rng.chance(30) {
                c.push(rng.pick(&["=", "~"]).into());
            }
            c.push(rng.pick(&["0", "1", "2", "3-1", "x"]).into());
            if rng.chance(15) {
                c.extend(args(&["LIMIT", rng.pick(&["0", "1", "10"])]));
            }
            if rng.chance(10) {
                c.push(rng.pick(&["KEEPREF", "DELREF", "ACKED"]).into());
            }
            c
        }
        _ => {
            let mut c = vec!["XREAD".into()];
            if rng.chance(30) {
                c.extend(args(&["COUNT", "1"]));
            }
            let other = key(rng);
            c.extend([
                "STREAMS".into(),
                k,
                other,
                stream_id(rng),
                rng.pick(&["0", "$", "2-0"]).into(),
            ]);
            c
        }
    }
}

fn keyspace_command(rng: &mut Rng) -> Vec<String> {
    let k = key(rng);
    match rng.below(20) {
        0 | 1 => vec![rng.pick(&["DEL", "UNLINK"]).into(), k, key(rng)],
        2 | 3 => vec!["EXISTS".into(), k, key(rng)],
        4 | 5 => vec!["TYPE".into(), k],
        6 => vec![rng.pick(&["RENAME", "RENAMENX"]).into(), k, key(rng)],
        7 => {
            let mut c = vec!["COPY".into(), k, key(rng)];
            if rng.chance(30) {
                c.extend(args(&["DB", rng.pick(DBS)]));
            }
            if rng.chance(40) {
                c.push("REPLACE".into());
            }
            c
        }
        8 => vec!["MOVE".into(), k, rng.pick(DBS).into()],
        9 => vec!["KEYS".into(), rng.pick(&["*", "k[12]", "k?", "x*"]).into()],
        10 => vec!["DBSIZE".into()],
        11 => vec!["TOUCH".into(), k, key(rng)],
        12 => vec!["RANDOMKEY".into()],
        13 => vec![
            "SELECT".into(),
            rng.pick(&["0", "1", "2", "99", "x"]).into(),
        ],
        14 if rng.chance(30) => vec!["FLUSHDB".into()],
        14 => vec!["SWAPDB".into(), rng.pick(DBS).into(), rng.pick(DBS).into()],
        15 | 16 => {
            let mut c = vec![rng.pick(&["SORT", "SORT_RO"]).into(), k];
            if rng.chance(40) {
                c.push("ALPHA".into());
            }
            if rng.chance(30) {
                c.push("DESC".into());
            }
            if rng.chance(20) {
                c.extend(args(&[
                    "LIMIT",
                    rng.pick(&["1", "0", "-1"]),
                    rng.pick(&["2", "-1", "0"]),
                ]));
            }
            if rng.chance(15) {
                // No key `k<member>` exists, so `BY k*` gives every element
                // the same weight. Redis then orders them by value, except
                // under ALPHA, where its quicksort leaves ties in any order.
                let patterns: &[&str] = if c.iter().any(|a| a == "ALPHA") {
                    &["nosort", "nokey"]
                } else {
                    &["nosort", "k*", "nokey"]
                };
                c.extend(args(&["BY", rng.pick(patterns)]));
            }
            if rng.chance(15) {
                c.extend(args(&["GET", rng.pick(&["#", "k*", "k1"])]));
            }
            if c[0] == "SORT" && rng.chance(20) {
                c.extend(["STORE".into(), key(rng)]);
            }
            c
        }
        17 => vec!["OBJECT".into(), "ENCODING".into(), k],
        18 => vec!["ECHO".into(), value(rng)],
        19 if rng.chance(50) => vec!["PING".into()],
        _ => {
            let mut c = args(&["SCAN", "0", "COUNT", "100"]);
            if rng.chance(30) {
                c.extend(args(&["MATCH", rng.pick(&["*", "k[12]", "x*"])]));
            }
            if rng.chance(30) {
                c.extend(args(&[
                    "TYPE",
                    rng.pick(&["string", "list", "zset", "stream", "hash"]),
                ]));
            }
            c
        }
    }
}

fn expiry_command(rng: &mut Rng) -> Vec<String> {
    let k = key(rng);
    let mut c = match rng.below(10) {
        0 => vec!["EXPIRE".into(), k, rng.pick(SECONDS).into()],
        1 => vec!["PEXPIRE".into(), k, rng.pick(MILLIS).into()],
        2 => vec!["EXPIREAT".into(), k, rng.pick(UNIX_SECONDS).into()],
        3 => vec!["PEXPIREAT".into(), k, rng.pick(UNIX_MILLIS).into()],
        4 | 5 => vec!["TTL".into(), k],
        6 => vec!["PTTL".into(), k],
        7 => vec![rng.pick(&["EXPIRETIME", "PEXPIRETIME"]).into(), k],
        _ => vec!["PERSIST".into(), k],
    };
    if c.len() == 3 && rng.chance(25) {
        // GT and LT only with an absolute time: a relative expiry equal to
        // the key's current one, as `SETEX k 1000` then `EXPIRE k 1000 GT`,
        // is greater only if the clock ticked between the two, which it
        // may on one server and not the other. GT and LT against a relative
        // expiry are so left to the servers' own tests.
        let conditions: &[&str] = if c[0].ends_with("AT") {
            &["NX", "XX", "GT", "LT"]
        } else {
            &["NX", "XX"]
        };
        c.push(rng.pick(conditions).into());
    }
    c
}

fn transaction_command(rng: &mut Rng) -> Vec<String> {
    match rng.below(5) {
        0 => vec!["WATCH".into(), key(rng)],
        1 => vec!["UNWATCH".into()],
        2 => vec!["MULTI".into()],
        3 => vec!["EXEC".into()],
        _ => vec!["DISCARD".into()],
    }
}

fn geo_command(rng: &mut Rng) -> Vec<String> {
    let k = home_key(rng, "k3");
    match rng.below(3) {
        0 => vec![
            "GEOADD".into(),
            k,
            rng.pick(&["13.361389", "15.087269", "200"]).into(),
            rng.pick(&["38.115556", "37.502669"]).into(),
            rng.pick(MEMBERS).into(),
        ],
        1 => vec![
            "GEOPOS".into(),
            k,
            rng.pick(MEMBERS).into(),
            rng.pick(MEMBERS).into(),
        ],
        _ => vec![
            "GEODIST".into(),
            k,
            rng.pick(MEMBERS).into(),
            rng.pick(MEMBERS).into(),
            rng.pick(&["m", "km"]).into(),
        ],
    }
}

// ---------------------------------------------------------------------------
// The harness itself, without a reference server
// ---------------------------------------------------------------------------

fn parse(bytes: &[u8]) -> Reply {
    Reply::read(&mut BufReader::new(bytes))
}

#[test]
fn the_reader_keeps_resp2_replies_apart_and_rejects_bad_framing() {
    assert_eq!(parse(b"$-1\r\n"), Reply::Bulk(None));
    assert_eq!(parse(b"*-1\r\n"), Reply::Array(None));
    assert_eq!(parse(b"$0\r\n\r\n"), Reply::Bulk(Some(Vec::new())));
    assert_eq!(
        parse(b"*2\r\n:1\r\n-ERR x\r\n"),
        Reply::Array(Some(vec![Reply::Integer(1), Reply::Error("ERR x".into())]))
    );
    for bad in [
        &b"$-2\r\n"[..],
        b"$3\r\nabcXX",
        b":+5\r\n",
        b":5\n",
        b"?\r\n",
    ] {
        assert!(matches!(parse(bad), Reply::Malformed(_)), "{bad:?}");
    }
    assert_eq!(parse(b"$3\r\nab"), Reply::Closed);
    assert_eq!(parse(b""), Reply::Closed);
}

#[test]
fn only_the_listed_differences_count_as_equal() {
    let cmd = |s: &str| args(&s.split(' ').collect::<Vec<_>>());
    let int = Reply::Integer;
    // A relative TTL is exact; a far-future one may be a second off.
    assert!(!equivalent(&cmd("TTL k"), &int(1000), &int(999)));
    assert!(equivalent(
        &cmd("TTL k"),
        &int(2_000_000_000),
        &int(1_999_999_999)
    ));
    assert!(!equivalent(&cmd("TTL k"), &int(-1), &int(0)));
    assert!(equivalent(&cmd("PTTL k"), &int(999_990), &int(999_900)));
    assert!(!equivalent(&cmd("PTTL k"), &int(1_000_000), &int(999_000)));
    // An absolute expiry time is exact.
    assert!(!equivalent(
        &cmd("EXPIRETIME k"),
        &int(4_000_000_000),
        &int(3_999_999_999)
    ));
    assert!(!equivalent(&cmd("EXPIRETIME k"), &int(-1), &int(0)));
    let keys = |ks: &[&str]| {
        Reply::Array(Some(
            ks.iter()
                .map(|k| Reply::Bulk(Some(k.as_bytes().to_vec())))
                .collect(),
        ))
    };
    assert!(equivalent(
        &cmd("KEYS *"),
        &keys(&["a", "b"]),
        &keys(&["b", "a"])
    ));
    assert!(!equivalent(
        &cmd("KEYS *"),
        &keys(&["a", "b"]),
        &keys(&["a"])
    ));
    assert!(!equivalent(
        &cmd("LRANGE k 0 -1"),
        &keys(&["a", "b"]),
        &keys(&["b", "a"])
    ));
    // SCAN: the same cursor and the same keys in any order.
    let scan = |cursor: &str, ks: &[&str]| {
        Reply::Array(Some(vec![
            Reply::Bulk(Some(cursor.as_bytes().to_vec())),
            keys(ks),
        ]))
    };
    assert!(equivalent(
        &cmd("SCAN 0 COUNT 100"),
        &scan("0", &["a", "b"]),
        &scan("0", &["b", "a"])
    ));
    assert!(!equivalent(
        &cmd("SCAN 0 COUNT 100"),
        &scan("0", &["a"]),
        &scan("3", &["a"])
    ));
    // RANDOMKEY and OBJECT ENCODING: any value, but not nil for a value.
    let bulk = |b: &str| Reply::Bulk(Some(b.as_bytes().to_vec()));
    assert!(equivalent(&cmd("RANDOMKEY"), &bulk("a"), &bulk("b")));
    assert!(!equivalent(
        &cmd("RANDOMKEY"),
        &bulk("a"),
        &Reply::Bulk(None)
    ));
    assert!(equivalent(
        &cmd("OBJECT ENCODING k"),
        &bulk("listpack"),
        &bulk("quicklist")
    ));
    assert!(!equivalent(
        &cmd("OBJECT ENCODING k"),
        &bulk("listpack"),
        &Reply::Bulk(None)
    ));
}

#[test]
fn exec_replies_are_compared_by_the_rule_of_each_queued_command() {
    let cmd = |s: &str| args(&s.split(' ').collect::<Vec<_>>());
    let mut transaction = Transaction::default();
    let ok = |s: &str| Reply::Simple(s.into());
    transaction.track(&cmd("MULTI"), &ok("OK"));
    transaction.track(&cmd("TTL k1"), &ok("QUEUED"));
    transaction.track(&cmd("GET k1"), &ok("QUEUED"));
    let exec = |ttl: i64, value: &str| {
        Reply::Array(Some(vec![
            Reply::Integer(ttl),
            Reply::Bulk(Some(value.as_bytes().to_vec())),
        ]))
    };
    let exec_command = cmd("EXEC");
    // A far-future TTL may be a second off inside EXEC as well.
    assert_eq!(
        transaction.difference(
            &exec_command,
            &exec(2_000_000_000, "v"),
            &exec(1_999_999_999, "v")
        ),
        None
    );
    // The signature names the queued command, not EXEC.
    assert_eq!(
        transaction.difference(&exec_command, &exec(5, "v"), &exec(5, "w")),
        Some(("GET".into(), "bulk".into(), "bulk".into()))
    );
    transaction.track(&exec_command, &exec(5, "v"));
    assert!(transaction.queued.is_none());
}

#[test]
fn a_seed_always_generates_the_same_sequence() {
    for seed in 0..50 {
        let sequence = generate(&mut Rng::new(seed));
        assert!(!sequence.is_empty() && sequence.len() <= 48);
        assert_eq!(sequence, generate(&mut Rng::new(seed)));
    }
}
