#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::{
    fs,
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
    rc::Rc,
};

use anyhow::{bail, Result};
use clap::Parser;
use tokio::{
    net::{TcpListener, TcpStream},
    task::LocalSet,
};

use redis_rs::{
    serve, AofOptions, AofReplayer, AofWriter, AppendFsync, Config, Follower, ReplicaType, Store,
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

    #[arg(long)]
    dbfilename: Option<String>,

    #[arg(long, value_parser = parse_yes_no)]
    appendonly: Option<bool>,

    #[arg(long)]
    appenddirname: Option<String>,

    #[arg(long)]
    appendfilename: Option<String>,

    #[arg(long)]
    appendfsync: Option<String>,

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

/// Like Redis, one thread runs every command, so the keyspace needs no locks.
fn main() -> Result<()> {
    redis_rs::command_runtime()?.block_on(LocalSet::new().run_until(run()))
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
            config.store.load_rdb(&fs::read(base)?)?;
        }
        if !existing.is_empty() {
            AofReplayer::new(config.store.clone()).replay(&existing)?;
        }
        config.aof = Some(Rc::new(writer));
    }

    let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, config.port);
    let listener = TcpListener::bind(addr).await?;

    println!("Server listening on {addr}");

    if let ReplicaType::Follower = config.role {
        if let Some(replicaof) = &config.replicaof {
            spawn_follower_connection(replicaof, config.clone()).await?;
        }
    }

    serve(listener, config, io_threads).await
}

fn setup_config(args: Args) -> Result<Config> {
    let store = Store::from_path(&args.dir, &args.dbfilename)?;
    let role = determine_role(&args);

    let aof = AofOptions {
        appendonly: args.appendonly,
        appenddirname: args.appenddirname,
        appendfilename: args.appendfilename,
        appendfsync: args.appendfsync,
    };

    Ok(Config::new(
        args.port,
        args.dir,
        args.dbfilename,
        aof,
        store,
        role,
        args.replicaof,
    ))
}

fn determine_role(args: &Args) -> ReplicaType {
    if args.replicaof.is_some() {
        ReplicaType::Follower
    } else {
        ReplicaType::Leader
    }
}

async fn spawn_follower_connection(replicaof: &str, config: Config) -> Result<()> {
    let (host, leader_port) = parse_replica_string(replicaof)?;
    let leader_stream = TcpStream::connect(format!("{host}:{leader_port}")).await?;
    let mut follower = Follower::new(config.port, config.store, leader_stream).with_aof(config.aof);

    tokio::task::spawn_local(async move {
        if let Err(e) = follower.handle_conn().await {
            eprintln!("Error handling connection from leader: {e:?}");
        }
    });

    Ok(())
}

fn parse_replica_string(replicaof: &str) -> Result<(String, u16)> {
    let mut parts = replicaof.split_whitespace();
    match (parts.next(), parts.next()) {
        (Some(host), Some(port_str)) => port_str
            .parse::<u16>()
            .map_err(|e| anyhow::anyhow!("Invalid port. {e}"))
            .map(|port| (host.to_string(), port)),
        _ => bail!("Invalid replicaof format"),
    }
}
