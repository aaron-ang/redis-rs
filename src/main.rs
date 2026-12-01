#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::{
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
    sync::Arc,
};

use anyhow::{bail, Result};
use clap::Parser;
use tokio::net::{TcpListener, TcpStream};

use redis_rs::{AofOptions, AofReplayer, AofWriter, Config, Follower, ReplicaType, Server, Store};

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
}

fn parse_yes_no(s: &str) -> Result<bool, String> {
    match s.to_ascii_lowercase().as_str() {
        "yes" => Ok(true),
        "no" => Ok(false),
        other => Err(format!("expected 'yes' or 'no', got '{other}'")),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut config = setup_config()?;

    if config.appendonly {
        let fsync_always = config.appendfsync.eq_ignore_ascii_case("always");
        let (writer, existing) = AofWriter::setup(
            &config.dir,
            &config.appenddirname,
            &config.appendfilename,
            fsync_always,
        )?;
        if !existing.is_empty() {
            AofReplayer::new(config.store.clone())
                .replay(&existing)
                .await?;
        }
        config.aof = Some(Arc::new(writer));
    }

    let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, config.port);
    let listener = TcpListener::bind(addr).await?;

    println!("Server listening on {addr}");

    if let ReplicaType::Follower = config.role {
        if let Some(replicaof) = &config.replicaof {
            spawn_follower_connection(replicaof, config.clone()).await?;
        }
    }

    loop {
        let (stream, addr) = listener.accept().await?;
        let config = config.clone();
        println!("Accepted new connection from {addr}");

        tokio::spawn(async move {
            if let Err(e) = Server::new(config, stream).handle_conn().await {
                eprintln!("Error handling connection: {e:?}");
            }
        });
    }
}

fn setup_config() -> Result<Config> {
    let args = Args::parse();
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
    let mut follower = Follower::new(config.port, config.store, leader_stream);

    tokio::spawn(async move {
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
