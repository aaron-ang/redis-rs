#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::{
    fs,
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
    rc::Rc,
    time::Duration,
};

use anyhow::Result;
use clap::Parser;
use tokio::{net::TcpListener, task::LocalSet};

use redis_rs::{
    serve, start_following, AofOptions, AofReplayer, AofWriter, AppendFsync, Config, Databases,
    InputLimits, ProtectedAction, ReplicationHub, DEFAULT_DATABASES,
};

const PORT: u16 = 6379;

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(long, default_value_t = PORT)]
    port: u16,

    #[arg(long)]
    replicaof: Option<String>,

    #[arg(long)]
    dir: Option<PathBuf>,

    /// The RDB file's name in `dir`: a file name, not a path, as Redis'
    /// `dbfilename`.
    #[arg(long, value_parser = parse_dbfilename)]
    dbfilename: Option<String>,

    #[arg(long, value_parser = parse_yes_no)]
    appendonly: Option<bool>,

    #[arg(long)]
    appenddirname: Option<String>,

    #[arg(long)]
    appendfilename: Option<String>,

    #[arg(long)]
    appendfsync: Option<String>,

    /// How much the AOF must grow since the last rewrite, in percent, for
    /// another to start, or 0 never to: from 0 to `INT_MAX`, as Redis
    /// allows.
    #[arg(long, value_parser = clap::value_parser!(u32).range(0..=i64::from(i32::MAX)))]
    auto_aof_rewrite_percentage: Option<u32>,

    /// The size the AOF must pass for that, such as `64mb`.
    #[arg(long, value_parser = parse_memory_or_zero)]
    auto_aof_rewrite_min_size: Option<usize>,

    /// Number of databases, as Redis' `databases`: from 1 to 2147483647.
    #[arg(long, default_value_t = DEFAULT_DATABASES, value_parser = parse_databases)]
    databases: usize,

    /// Longest argument a request may have, such as `512mb`.
    #[arg(long, value_parser = parse_limit)]
    proto_max_bulk_len: Option<usize>,

    /// Most bytes a client may have buffered unparsed or queued in MULTI
    /// before it is disconnected, such as `1gb`.
    #[arg(long, value_parser = parse_limit)]
    client_query_buffer_limit: Option<usize>,

    /// Seconds a leader's stream to its replicas may carry nothing before
    /// it pings them, as Redis' `repl-ping-replica-period`: from 1 to
    /// `INT_MAX`, as Redis allows.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..=u64::from(u32::MAX >> 1)))]
    repl_ping_replica_period: Option<u64>,

    /// Seconds a replica may go without taking what its leader sends, or a
    /// leader without being heard from by its replica, before the link is
    /// dropped, as Redis' `repl-timeout`: from 1 to `INT_MAX`, as Redis
    /// allows.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..=u64::from(u32::MAX >> 1)))]
    repl_timeout: Option<u64>,

    /// Most of the replication stream kept for replicas to continue from,
    /// such as `1mb`. Less than 16 KiB counts as 16 KiB, as in Redis.
    #[arg(long, value_parser = parse_memory)]
    repl_backlog_size: Option<usize>,

    /// Seconds a leader with no replicas keeps its backlog, or 0 for ever.
    #[arg(long)]
    repl_backlog_ttl: Option<u64>,

    /// Seconds a `SHUTDOWN` waits for lagging replicas, as Redis'
    /// `shutdown-timeout`, or 0 not to wait.
    #[arg(long, value_parser = clap::value_parser!(u64).range(0..=u64::from(u32::MAX >> 1)))]
    shutdown_timeout: Option<u64>,

    /// Who may run `DEBUG`: `no` (the default), `yes`, or `local` for
    /// clients on the loopback address, as Redis' `enable-debug-command`.
    #[arg(long, default_value = "no")]
    enable_debug_command: ProtectedAction,

    /// Who may run `MODULE LOAD`, `LOADEX` and `UNLOAD`, as Redis'
    /// `enable-module-command`.
    #[arg(long, default_value = "no")]
    enable_module_command: ProtectedAction,

    /// Threads for socket I/O, counting the one that runs commands, as in Redis.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u16).range(1..=128))]
    io_threads: u16,
}

fn parse_yes_no(s: &str) -> Result<bool, String> {
    match s.to_ascii_lowercase().as_str() {
        "yes" => Ok(true),
        "no" => Ok(false),
        other => Err(format!("expected 'yes' or 'no', got '{other}'")),
    }
}

/// Take a `dbfilename` only as a file name, as Redis' `isValidDBfilename`:
/// a save renames over it, so a path could name any file, an AOF's
/// among them.
fn parse_dbfilename(s: &str) -> Result<String, String> {
    if s.contains(['/', '\\']) {
        return Err("dbfilename can't be a path, just a filename".into());
    }
    Ok(s.to_owned())
}

/// Parse a database count, from 1 up to `i32::MAX` as Redis accepts.
fn parse_databases(s: &str) -> Result<usize, String> {
    s.parse::<i32>()
        .ok()
        .filter(|&n| n >= 1)
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(|| format!("argument must be between 1 and 2147483647 inclusive: '{s}'"))
}

/// Parse an input limit, an amount of memory of at least 1 MiB, as Redis
/// requires.
fn parse_limit(s: &str) -> Result<usize, String> {
    const MIN: usize = 1024 * 1024;
    let bytes = parse_memory(s)?;
    if bytes < MIN {
        return Err(format!("must be at least {MIN} bytes"));
    }
    Ok(bytes)
}

/// Parse a positive amount of memory as Redis does, such as `1048576`,
/// `64kb` or `1gb` (`k`, `m` and `g` are powers of 1000).
fn parse_memory(s: &str) -> Result<usize, String> {
    parse_memory_or_zero(s)
        .ok()
        .filter(|&n| n > 0)
        .ok_or_else(|| format!("invalid memory amount '{s}'"))
}

/// Parse an amount of memory as [`parse_memory`] does, or 0.
fn parse_memory_or_zero(s: &str) -> Result<usize, String> {
    let digits = s.bytes().take_while(u8::is_ascii_digit).count();
    let (number, unit) = s.split_at(digits);
    let unit: usize = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" => 1000,
        "kb" => 1024,
        "m" => 1000 * 1000,
        "mb" => 1024 * 1024,
        "g" => 1000 * 1000 * 1000,
        "gb" => 1024 * 1024 * 1024,
        _ => return Err(format!("invalid memory amount '{s}'")),
    };
    let bytes = number
        .parse::<usize>()
        .ok()
        .and_then(|n| n.checked_mul(unit))
        .ok_or_else(|| format!("invalid memory amount '{s}'"))?;
    Ok(bytes)
}

/// Like Redis, one thread runs every command, so the keyspace needs no locks.
/// Once `SHUTDOWN` succeeds, exit at once, as Redis does, rather than
/// wait for work left on other threads, such as a killed `BGSAVE`.
fn main() -> Result<()> {
    // Bound, so it is not dropped, which waits for those threads, before
    // the exit.
    let runtime = redis_rs::command_runtime()?;
    runtime.block_on(LocalSet::new().run_until(run()))?;
    std::process::exit(0)
}

async fn run() -> Result<()> {
    let args = Args::parse();
    let io_threads = usize::from(args.io_threads);
    let mut config = setup_config(args)?;

    // Rejected even without an AOF, as Redis does.
    let fsync: AppendFsync = config.appendfsync.parse()?;
    if config.appendonly {
        let (writer, existing) = AofWriter::setup(
            &config.dir,
            &config.appenddirname,
            &config.appendfilename,
            fsync,
        )?;
        // As in Redis, the AOF, not the RDB file, holds the dataset.
        if let Some(base) = writer.base_path()? {
            config.dbs.load_rdb(&fs::read(base)?)?;
        }
        if !existing.is_empty() {
            AofReplayer::new(Rc::clone(&config.dbs)).replay(&existing)?;
        }
        config.aof = Some(Rc::new(writer));
    }

    let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, config.port);
    let listener = TcpListener::bind(addr).await?;

    println!("Server listening on {addr}");

    // It connects in the background and keeps reconnecting, so the
    // server starts even while the leader is down, as Redis does.
    start_following(&config)?;

    serve(listener, config, io_threads).await
}

fn setup_config(args: Args) -> Result<Config> {
    // As in Redis, with the AOF on, it alone holds the dataset: `run`
    // loads it, and the RDB file is not read.
    let dbs = if args.appendonly == Some(true) {
        Rc::new(Databases::new(args.databases))
    } else {
        Databases::from_path(
            args.dir.as_deref(),
            args.dbfilename.as_deref(),
            args.databases,
            args.replicaof.is_none(),
        )?
    };
    let defaults = InputLimits::default();
    let input_limits = InputLimits {
        max_bulk_len: args.proto_max_bulk_len.unwrap_or(defaults.max_bulk_len),
        query_buffer: args
            .client_query_buffer_limit
            .unwrap_or(defaults.query_buffer),
    };

    let aof = AofOptions {
        appendonly: args.appendonly,
        appenddirname: args.appenddirname,
        appendfilename: args.appendfilename,
        appendfsync: args.appendfsync,
    };

    let mut config = Config::new(
        args.port,
        args.dir,
        args.dbfilename,
        aof,
        dbs,
        args.replicaof,
    );
    config.input_limits = input_limits;
    if let Some(percentage) = args.auto_aof_rewrite_percentage {
        config.auto_aof_rewrite_percentage = percentage;
    }
    if let Some(size) = args.auto_aof_rewrite_min_size {
        config.auto_aof_rewrite_min_size = size as u64;
    }
    if let Some(timeout) = args.shutdown_timeout {
        config.shutdown.set_timeout(Duration::from_secs(timeout));
    }
    config.enable_debug_command = args.enable_debug_command;
    config.enable_module_command = args.enable_module_command;
    let hub = ReplicationHub::default();
    let backlog_size = args.repl_backlog_size.unwrap_or(hub.backlog_size());
    let backlog_ttl = args
        .repl_backlog_ttl
        .map_or(hub.backlog_ttl(), Duration::from_secs);
    let mut hub = hub.with_backlog(backlog_size, backlog_ttl);
    if let Some(period) = args.repl_ping_replica_period {
        hub = hub.with_ping_period(Duration::from_secs(period));
    }
    if let Some(timeout) = args.repl_timeout {
        hub = hub.with_timeout(Duration::from_secs(timeout));
    }
    config.replication = Rc::new(hub);
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::{parse_databases, parse_limit, parse_memory, parse_memory_or_zero};

    #[test]
    fn a_database_count_is_between_one_and_i32_max() {
        assert_eq!(parse_databases("1"), Ok(1));
        assert_eq!(parse_databases("16"), Ok(16));
        assert_eq!(parse_databases("2147483647"), Ok(2_147_483_647));
        assert!(parse_databases("0").is_err());
        assert!(parse_databases("-1").is_err());
        assert!(parse_databases("2147483648").is_err());
        assert!(parse_databases("x").is_err());
    }

    #[test]
    fn parses_memory_amounts_as_redis_does() {
        assert_eq!(parse_limit("1048576"), Ok(1024 * 1024));
        assert_eq!(parse_limit("1mb"), Ok(1024 * 1024));
        assert_eq!(parse_limit("2M"), Ok(2_000_000));
        assert_eq!(parse_limit("1GB"), Ok(1024 * 1024 * 1024));
        assert_eq!(parse_limit("1024kb"), Ok(1024 * 1024));
        assert!(parse_limit("1048575").is_err());
        assert!(parse_limit("1k").is_err());
        assert!(parse_limit("-1mb").is_err());
        assert!(parse_limit("mb").is_err());
        assert!(parse_limit("1tb").is_err());
        assert!(parse_limit("99999999999999999999gb").is_err());
    }

    #[test]
    fn a_backlog_size_may_be_small_but_not_zero() {
        assert_eq!(parse_memory("16kb"), Ok(16 * 1024));
        assert_eq!(parse_memory("1"), Ok(1));
        assert!(parse_memory("0").is_err());
        assert!(parse_memory("0mb").is_err());
        // `auto-aof-rewrite-min-size` may be 0.
        assert_eq!(parse_memory_or_zero("0"), Ok(0));
        assert_eq!(parse_memory_or_zero("64mb"), Ok(64 * 1024 * 1024));
        assert!(parse_memory_or_zero("-1").is_err());
    }
}
