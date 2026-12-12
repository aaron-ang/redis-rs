#[global_allocator]
static GLOBAL: redis_rs::alloc::CountingJemalloc = redis_rs::alloc::CountingJemalloc;

use std::{
    fs,
    net::{Ipv4Addr, SocketAddrV4},
    rc::Rc,
};

use anyhow::Result;
use tokio::{net::TcpListener, task::LocalSet};

use redis_rs::{serve, shut_down_on_signals, start_following, AofReplayer, AofWriter, Config};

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
    let config = Config::from_args(std::env::args_os())?;
    let io_threads = config.io_threads;

    if config.aof.enabled() {
        let (writer, existing) = AofWriter::setup(
            &config.dir,
            &config.appenddirname,
            &config.appendfilename,
            config.live.appendfsync(),
        )?;
        // As in Redis, the AOF, not the RDB file, holds the dataset.
        if let Some(base) = writer.base_path()? {
            config.dbs.load_rdb(&fs::read(base)?)?;
        }
        if !existing.is_empty() {
            AofReplayer::new(Rc::clone(&config.dbs)).replay(&existing)?;
        }
        config.aof.set(Some(Rc::new(writer)));
    }

    let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, config.port);
    let listener = TcpListener::bind(addr).await?;

    println!("Server listening on {addr}");

    // It connects in the background and keeps reconnecting, so the
    // server starts even while the leader is down, as Redis does.
    start_following(&config)?;
    // Once the dataset is loaded. Before, a signal kills the server,
    // where Redis would shut down without saving and exit with status 0:
    // the load holds the only thread that could handle it.
    shut_down_on_signals(&config)?;

    serve(listener, config, io_threads).await
}
