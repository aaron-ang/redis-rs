//! `MIGRATE`, as Redis' `migrateCommand`: the keys are sent to another
//! instance as `RESTORE` commands over a blocking connection, which, as in
//! Redis, stalls every client until the target replies or the timeout
//! passes. The connection is over TLS while `tls-cluster` is on, as
//! Redis' `connTypeOfCluster` picks.

use std::cell::RefCell;
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::pki_types::{IpAddr, ServerName};
use rustls::{ClientConfig, ClientConnection, StreamOwned};

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::data::Store;
use crate::types::RedisError;

use super::args;
use super::dump;
use super::resp::{self, Proto, Value};
use super::tls::NoContext;

/// The most connections kept for later calls, as Redis'
/// `MIGRATE_SOCKET_CACHE_ITEMS`.
const CACHE_ITEMS: usize = 64;
/// How long a cached connection may stay unused, as Redis'
/// `MIGRATE_SOCKET_CACHE_TTL`.
const CACHE_TTL: Duration = Duration::from_secs(10);
/// The longest reply line read, as Redis' buffers, less their NUL.
const MAX_LINE: usize = 1023;

/// A connection to a target, over TCP or TLS.
enum Target {
    Tcp(TcpStream),
    /// Boxed, as its state is much larger than a socket's.
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl Target {
    fn socket(&self) -> &TcpStream {
        match self {
            Target::Tcp(stream) => stream,
            Target::Tls(stream) => &stream.sock,
        }
    }

    /// Bound each read, and each write a TLS read may make, by `timeout`.
    fn set_timeout(&self, timeout: Duration) -> io::Result<()> {
        self.socket().set_read_timeout(Some(timeout))?;
        self.socket().set_write_timeout(Some(timeout))
    }

    /// Write some of `buf` by `deadline`, as Redis' `syncWrite`, and
    /// return how much. A TLS write is sent before it returns, as Redis'
    /// `connTLSSyncWrite`, and makes no read, so that nothing it does can
    /// outlast the deadline or hide a timeout.
    fn write_by(&mut self, buf: &[u8], deadline: Instant) -> io::Result<usize> {
        match self {
            Target::Tcp(stream) => {
                stream.set_write_timeout(Some(left(deadline)?))?;
                stream.write(buf)
            }
            Target::Tls(stream) => {
                let n = stream.conn.writer().write(buf)?;
                send_tls(&mut stream.conn, &mut stream.sock, deadline)?;
                Ok(n)
            }
        }
    }
}

/// The time until `deadline`, or a timeout once it has passed.
fn left(deadline: Instant) -> io::Result<Duration> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(io::ErrorKind::TimedOut.into());
    }
    Ok(left)
}

/// Send what `conn` holds for `sock`, each socket write bounded by what is
/// left until `deadline`.
fn send_tls(
    conn: &mut ClientConnection,
    sock: &mut TcpStream,
    deadline: Instant,
) -> io::Result<()> {
    while conn.wants_write() {
        sock.set_write_timeout(Some(left(deadline)?))?;
        match conn.write_tls(sock) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

impl Drop for Target {
    /// Send a TLS connection's `close_notify`, if the socket takes it now,
    /// as Redis' `connTLSClose` tries once without waiting.
    fn drop(&mut self) {
        if let Target::Tls(stream) = self {
            stream.conn.send_close_notify();
            if stream.sock.set_nonblocking(true).is_ok() {
                // Best effort: the socket closes either way.
                let _ = stream.conn.write_tls(&mut stream.sock);
            }
        }
    }
}

impl Read for Target {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Target::Tcp(stream) => stream.read(buf),
            Target::Tls(stream) => stream.read(buf),
        }
    }
}

/// A connection kept for later calls to the same target.
struct Cached {
    /// Shared, so a call uses it outside the cache's borrow.
    stream: Rc<RefCell<Target>>,
    /// The database last selected, if known to be.
    last_db: Option<i64>,
    last_use: Instant,
}

thread_local! {
    /// Connections by `host:port`. Commands run on one thread, so this is
    /// the server's cache.
    static SOCKETS: RefCell<HashMap<Vec<u8>, Cached>> = RefCell::new(HashMap::new());
}

/// How a call to the target failed.
enum Failure {
    Write(io::Error),
    Read(io::Error),
}

impl Failure {
    fn timed_out(&self) -> bool {
        let (Failure::Write(e) | Failure::Read(e)) = self;
        matches!(
            e.kind(),
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
        )
    }
}

/// A failed try: how, the keys the target acknowledged before it, and
/// whether it may be retried, which only holds if the target processed
/// nothing.
struct Failed {
    failure: Failure,
    deleted: Vec<Vec<u8>>,
    retry: bool,
}

impl Failed {
    fn before_restore(failure: Failure) -> Self {
        Failed {
            failure,
            deleted: Vec::new(),
            retry: true,
        }
    }
}

/// What `MIGRATE` does: its reply, and the keys it moved, for the caller
/// to propagate as a `DEL`.
pub(super) struct Migrated {
    pub reply: Value,
    pub deleted: Vec<Vec<u8>>,
}

impl Migrated {
    /// The reply when the target cannot be connected to, as Redis'
    /// `migrateGetSocket`.
    pub(super) fn unreachable() -> Self {
        Migrated {
            reply: Value::Error("IOERR error or timeout connecting to the client".into()),
            deleted: Vec::new(),
        }
    }
}

/// `MIGRATE`'s options after the timeout.
#[derive(Default)]
struct MigrateOptions<'a> {
    copy: bool,
    replace: bool,
    username: Option<&'a [u8]>,
    password: Option<&'a [u8]>,
    /// The keys after `KEYS`, if given.
    keys: Option<&'a [Bytes]>,
}

fn migrate_options(args: &[Bytes]) -> Result<MigrateOptions<'_>> {
    let mut options = MigrateOptions::default();
    let mut i = 5;
    while i < args.len() {
        let word = &args[i][..];
        let more = args.len() - 1 - i;
        if args::is_option(word, b"copy") {
            options.copy = true;
        } else if args::is_option(word, b"replace") {
            options.replace = true;
        } else if args::is_option(word, b"auth") {
            if more < 1 {
                bail!(RedisError::SyntaxError);
            }
            options.password = Some(&args[i + 1]);
            i += 1;
        } else if args::is_option(word, b"auth2") {
            if more < 2 {
                bail!(RedisError::SyntaxError);
            }
            options.username = Some(&args[i + 1]);
            options.password = Some(&args[i + 2]);
            i += 2;
        } else if args::is_option(word, b"keys") {
            if !args[2].is_empty() {
                bail!(
                    "ERR When using MIGRATE KEYS option, the key argument must be set to the \
                     empty string"
                );
            }
            options.keys = Some(&args[i + 1..]);
            break;
        } else {
            bail!(RedisError::SyntaxError);
        }
        i += 1;
    }
    Ok(options)
}

/// A port as C's `atoi` reads it: leading digits after an optional sign,
/// 0 if there are none.
fn atoi(s: &[u8]) -> u16 {
    let s = s.trim_ascii_start();
    let (negative, s) = match s.first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    let digits = s.iter().take_while(|b| b.is_ascii_digit());
    let n = digits.fold(0_i64, |n, &b| {
        n.saturating_mul(10).saturating_add(i64::from(b - b'0'))
    });
    // `atoi` would wrap; a port out of range cannot be connected to.
    u16::try_from(if negative { -n } else { n }).unwrap_or(0)
}

/// Why no connection to the target was made.
enum Unconnected {
    /// The address did not resolve, or the target did not answer in time:
    /// replied as such, with no retry.
    Unreachable,
    /// The target refused it. Redis only waits for the socket to become
    /// writable, which a refused one does, so it fails at its first write.
    Refused(io::Error),
}

/// Connect to `host:port`, trying each address it resolves to, then, with
/// a TLS `config`, go through the handshake within `timeout`, as Redis'
/// `connTLSBlockingConnect`, whose failure is a failure to connect.
fn connect(
    host: &[u8],
    port: &[u8],
    timeout: Duration,
    config: Option<Arc<ClientConfig>>,
) -> Result<Target, Unconnected> {
    let stream = connect_tcp(host, port, timeout)?;
    let Some(config) = config else {
        return Ok(Target::Tcp(stream));
    };
    // The name is not checked and, as SNI is off, not sent: any will do.
    let name = std::str::from_utf8(host)
        .ok()
        .and_then(|host| ServerName::try_from(host.to_owned()).ok())
        .unwrap_or(ServerName::IpAddress(IpAddr::from(
            std::net::Ipv4Addr::LOCALHOST,
        )));
    let mut conn = ClientConnection::new(config, name).map_err(|_| Unconnected::Unreachable)?;
    let mut stream = stream;
    // Within `timeout` as a whole, not only each read and write, so that
    // a target sending a byte at a time cannot hold the server.
    let deadline = Instant::now() + timeout;
    let handshake = (|| {
        while conn.is_handshaking() {
            if conn.wants_write() {
                send_tls(&mut conn, &mut stream, deadline)?;
            } else {
                stream.set_read_timeout(Some(left(deadline)?))?;
                match conn.read_tls(&mut stream) {
                    Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
                if let Err(e) = conn.process_new_packets() {
                    // The alert rustls queued for it, sent without waiting,
                    // as OpenSSL sends it.
                    if stream.set_nonblocking(true).is_ok() {
                        let _ = conn.write_tls(&mut stream);
                    }
                    return Err(io::Error::other(e));
                }
            }
        }
        // The client's last flight, queued as the handshake ends.
        send_tls(&mut conn, &mut stream, deadline)
    })();
    match handshake {
        Ok(()) => Ok(Target::Tls(Box::new(StreamOwned::new(conn, stream)))),
        Err(_) => Err(Unconnected::Unreachable),
    }
}

/// Connect to `host:port` over TCP, trying each address it resolves to.
fn connect_tcp(host: &[u8], port: &[u8], timeout: Duration) -> Result<TcpStream, Unconnected> {
    let host = std::str::from_utf8(host).map_err(|_| Unconnected::Unreachable)?;
    let addrs = (host, atoi(port))
        .to_socket_addrs()
        .map_err(|_| Unconnected::Unreachable)?;
    let mut last = Unconnected::Unreachable;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(stream) => {
                // Only a lost optimization if it fails.
                let _ = stream.set_nodelay(true);
                return Ok(stream);
            }
            Err(e) if e.kind() == io::ErrorKind::TimedOut => last = Unconnected::Unreachable,
            Err(e) => last = Unconnected::Refused(e),
        }
    }
    Err(last)
}

/// Read a reply line, without its CRLF, as Redis' `syncReadLine`: a byte
/// at a time, so that nothing after it is consumed.
fn read_line(stream: &mut Target) -> io::Result<Vec<u8>> {
    let mut line = Vec::new();
    let mut byte = [0];
    while line.len() < MAX_LINE {
        if stream.read(&mut byte)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        if byte[0] == b'\n' {
            break;
        }
        line.push(byte[0]);
    }
    // Redis counts the CR it strips, so only a bare LF fails.
    if line.is_empty() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    Ok(line)
}

fn push_command(cmd: &mut Vec<u8>, parts: &[&[u8]]) {
    let parts = parts.iter().map(|part| Value::BufBulk(part.to_vec()));
    resp::encode_into(&Value::Array(parts.collect()), Proto::Resp2, cmd);
}

/// The keys to send, with their payloads and remaining TTLs.
struct Payload {
    key: Vec<u8>,
    ttl: i64,
    dump: Vec<u8>,
}

// MIGRATE host port <key | ""> destination-db timeout [COPY] [REPLACE]
//   [AUTH password | AUTH2 username password] [KEYS key [key ...]]
/// `MIGRATE`, over TLS with `tls`, the client config `tls-cluster` gives.
pub(super) fn handle_migrate(
    store: &Store,
    args: &[Bytes],
    tls: TlsConfig<'_>,
) -> Result<Migrated> {
    let options = migrate_options(args)?;
    let timeout = dump::parse_ll(&args[4])?;
    let db = dump::parse_ll(&args[3])?;
    let timeout = Duration::from_millis(
        u64::try_from(timeout)
            .ok()
            .filter(|&t| t > 0)
            .unwrap_or(1000),
    );
    let keys = options.keys.unwrap_or(&args[2..3]);

    let mut found = Vec::new();
    for key in keys {
        let Some(expiry) = store.expiry(key) else {
            // As Redis' `lookupKeyRead`.
            store.notify_miss(key);
            continue;
        };
        if let Some(dump) = store.dump(key)? {
            found.push((key, dump, expiry));
        }
    }
    if found.is_empty() {
        return Ok(Migrated {
            reply: Value::String("NOKEY".into()),
            deleted: Vec::new(),
        });
    }
    let now = dump::now_ms(store);
    let payloads: Vec<Payload> = found
        .into_iter()
        .filter_map(|(key, dump, expiry)| {
            let ttl = match expiry {
                Some(at) => {
                    let ttl = i64::try_from(at).unwrap_or(i64::MAX).saturating_sub(now);
                    if ttl < 0 {
                        return None;
                    }
                    ttl.max(1)
                }
                None => 0,
            };
            Some(Payload {
                key: key.to_vec(),
                ttl,
                dump,
            })
        })
        .collect();

    let name = [&args[0][..], b":", &args[1][..]].concat();
    let mut may_retry = true;
    loop {
        match attempt(store, &name, args, &options, (db, timeout), tls, &payloads) {
            Ok(migrated) => return Ok(migrated),
            Err(Failed {
                failure,
                deleted,
                retry,
            }) => {
                close(&name);
                if may_retry && retry && !failure.timed_out() {
                    may_retry = false;
                    continue;
                }
                let doing = match failure {
                    Failure::Write(_) => "writing",
                    Failure::Read(_) => "reading",
                };
                if deleted.is_empty() {
                    bail!("IOERR error or timeout {doing} to target instance");
                }
                // Keys the target acknowledged are gone here, so they must
                // still be propagated, as Redis rewrites the command first.
                return Ok(Migrated {
                    reply: Value::Error(format!(
                        "IOERR error or timeout {doing} to target instance"
                    )),
                    deleted,
                });
            }
        }
    }
}

fn close(name: &[u8]) {
    SOCKETS.with_borrow_mut(|sockets| sockets.remove(name));
}

/// The client config `tls-cluster` gives `MIGRATE`: none while it is off,
/// or an error while it is on with no context built.
pub(super) type TlsConfig<'a> = Result<Option<&'a Arc<ClientConfig>>, NoContext>;

/// The cached connection to the target, or a new one, which is cached.
fn socket(
    name: &[u8],
    args: &[Bytes],
    timeout: Duration,
    tls: TlsConfig<'_>,
) -> Result<(), Unconnected> {
    SOCKETS.with_borrow_mut(|sockets| {
        // Redis closes idle connections from its cron; here they are
        // closed when `MIGRATE` next runs.
        sockets.retain(|_, cached| cached.last_use.elapsed() <= CACHE_TTL);
        if let Some(cached) = sockets.get_mut(name) {
            cached.last_use = Instant::now();
            return Ok(());
        }
        if sockets.len() >= CACHE_ITEMS {
            // As Redis, which drops one at random.
            let any = sockets.keys().next().cloned();
            if let Some(any) = any {
                sockets.remove(&any);
            }
        }
        // As Redis, whose TLS connect fails without a context, once the
        // arguments and keys have been checked.
        let tls = tls.map_err(|_| Unconnected::Unreachable)?;
        let stream = connect(&args[0], &args[1], timeout, tls.cloned())?;
        sockets.insert(
            name.to_vec(),
            Cached {
                stream: Rc::new(RefCell::new(stream)),
                last_db: None,
                last_use: Instant::now(),
            },
        );
        Ok(())
    })
}

/// What is sent to the target: its `AUTH` and `SELECT` if needed, then a
/// `RESTORE` for each key.
fn commands(options: &MigrateOptions, select: Option<i64>, payloads: &[Payload]) -> Vec<u8> {
    let mut cmd = Vec::new();
    if let Some(password) = options.password {
        match options.username {
            Some(username) => push_command(&mut cmd, &[b"AUTH", username, password]),
            None => push_command(&mut cmd, &[b"AUTH", password]),
        }
    }
    if let Some(db) = select {
        push_command(&mut cmd, &[b"SELECT", db.to_string().as_bytes()]);
    }
    for payload in payloads {
        let ttl = payload.ttl.to_string();
        let mut parts: Vec<&[u8]> = vec![b"RESTORE", &payload.key, ttl.as_bytes(), &payload.dump];
        if options.replace {
            parts.push(b"REPLACE");
        }
        push_command(&mut cmd, &parts);
    }
    cmd
}

/// Record the database the cached connection to `name` has selected.
fn set_last_db(name: &[u8], db: Option<i64>) {
    SOCKETS.with_borrow_mut(|sockets| {
        if let Some(cached) = sockets.get_mut(name) {
            cached.last_db = db;
        }
    });
}

/// Write `buf` as Redis' `migrateCommand` does: in 64 KiB chunks, each
/// of which must be written in full within `timeout`.
fn write_chunks(stream: &mut Target, buf: &[u8], timeout: Duration) -> io::Result<()> {
    for chunk in buf.chunks(64 * 1024) {
        let deadline = Instant::now() + timeout;
        let mut chunk = chunk;
        while !chunk.is_empty() {
            match stream.write_by(chunk, deadline) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => chunk = &chunk[n..],
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

/// One try at sending the keys. On a failure to talk to the target, the
/// keys it acknowledged before it are returned with it.
fn attempt(
    store: &Store,
    name: &[u8],
    args: &[Bytes],
    options: &MigrateOptions,
    (db, timeout): (i64, Duration),
    tls: TlsConfig<'_>,
    payloads: &[Payload],
) -> Result<Migrated, Failed> {
    match socket(name, args, timeout, tls) {
        Ok(()) => {}
        Err(Unconnected::Unreachable) => return Ok(Migrated::unreachable()),
        Err(Unconnected::Refused(e)) => return Err(Failed::before_restore(Failure::Write(e))),
    }
    let (stream, last_db) = SOCKETS.with_borrow(|sockets| {
        let cached = &sockets[name];
        (Rc::clone(&cached.stream), cached.last_db)
    });
    let mut stream = stream.borrow_mut();
    let stream = &mut *stream;

    let select = last_db != Some(db);
    let cmd = commands(options, select.then_some(db), payloads);

    write_chunks(stream, &cmd, timeout).map_err(|e| Failed::before_restore(Failure::Write(e)))?;
    let read_err = |e| Failed::before_restore(Failure::Read(e));
    stream.set_timeout(timeout).map_err(read_err)?;
    let auth_reply = match options.password {
        Some(_) => Some(read_line(stream).map_err(read_err)?),
        None => None,
    };
    let select_reply = if select {
        Some(read_line(stream).map_err(read_err)?)
    } else {
        None
    };

    let mut target_error = None;
    let mut deleted = Vec::new();
    for (i, payload) in payloads.iter().enumerate() {
        let line = match read_line(stream) {
            Ok(line) => line,
            Err(e) => {
                if target_error.is_some() {
                    // That error is the reply; the connection is dropped.
                    close(name);
                    break;
                }
                return Err(Failed {
                    failure: Failure::Read(e),
                    deleted,
                    retry: i == 0,
                });
            }
        };
        let error = [
            auth_reply.as_deref(),
            select_reply.as_deref(),
            Some(&line[..]),
        ]
        .into_iter()
        .flatten()
        .find(|reply| reply.first() == Some(&b'-'));
        if let Some(error) = error {
            target_error.get_or_insert_with(|| error[1..].to_vec());
        } else if !options.copy {
            store.del(&[&payload.key]);
            deleted.push(payload.key.clone());
        }
    }

    // After an error, the database selected is no longer known.
    set_last_db(name, target_error.is_none().then_some(db));
    let reply = if let Some(error) = target_error {
        Value::Error(format!(
            "ERR Target instance replied with error: {}",
            String::from_utf8_lossy(&error)
        ))
    } else {
        Value::String("OK".into())
    };
    Ok(Migrated { reply, deleted })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn atoi_reads_leading_digits() {
        assert_eq!(atoi(b"6379"), 6379);
        assert_eq!(atoi(b" 12x"), 12);
        assert_eq!(atoi(b"x"), 0);
        assert_eq!(atoi(b"-1"), 0);
        assert_eq!(atoi(b"99999999999"), 0);
    }
}
