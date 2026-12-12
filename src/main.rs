#[global_allocator]
static GLOBAL: redis_rs::alloc::CountingJemalloc = redis_rs::alloc::CountingJemalloc;

use std::net::{Ipv4Addr, SocketAddrV4};

use anyhow::Result;
use tokio::{net::TcpListener, task::LocalSet};

use redis_rs::{load_at_startup, serve, shut_down_on_signals, start_following, Config};

/// Like Redis, one thread runs every command, so the keyspace needs no locks.
/// Once `SHUTDOWN` succeeds, exit at once, as Redis does, rather than
/// wait for work left on other threads, such as a killed `BGSAVE`.
fn main() -> Result<()> {
    // TODO(#12): possibly, with stdout a pipe whose reader has gone, a log `println!` panics on
    // EPIPE (Rust ignores SIGPIPE, so the write fails and `println!` panics). A replica in its
    // reconnect loop in that state ignored SIGTERM and needed SIGKILL; the signal task may be
    // panicking on its log line. Redis never stops on a failed log write. Not yet root-caused; a
    // fix would log through a writer that ignores write errors.
    // Bound, so it is not dropped, which waits for those threads, before
    // the exit.
    let runtime = redis_rs::command_runtime()?;
    runtime.block_on(LocalSet::new().run_until(run()))?;
    std::process::exit(0)
}

async fn run() -> Result<()> {
    let config = Config::from_args(std::env::args_os())?;
    let io_threads = config.io_threads;

    // Bound before the dataset loads, as Redis listens before it loads,
    // so clients are answered meanwhile, with `-LOADING`.
    let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, config.port);
    let listener = TcpListener::bind(addr).await?;

    println!("Server listening on {addr}");

    let mut serving = tokio::task::spawn_local(serve(listener, config.clone(), io_threads));
    // As Redis, which shuts down without saving on a signal while it
    // loads.
    shut_down_on_signals(&config)?;
    tokio::select! {
        served = &mut serving => return served?,
        loaded = load_at_startup(&config) => loaded?,
    }
    // Once the dataset is loaded, as Redis' replication cron, which does
    // not run while it loads. It connects in the background and keeps
    // reconnecting, so the server starts even while the leader is down,
    // as Redis does.
    start_following(&config)?;

    serving.await?
}
