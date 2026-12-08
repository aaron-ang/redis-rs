//! Shared setup for tests that talk to a running server.

// Each test crate uses only some of these helpers.
#![allow(dead_code)]

use std::{net::TcpListener as StdTcpListener, rc::Rc, time::Duration};

use tokio::{net::TcpListener, task::LocalSet};

use redis_rs::{
    serve, AofOptions, AofWriter, Config, Follower, ReplicaType, ReplicationHub, Store,
};

/// Start a server on its own thread and return its port: a replica of the
/// server on `leader_port` if given, otherwise a leader. Like the real
/// binary, it runs every connection on one single-threaded runtime.
pub fn start_server(leader_port: Option<u16>) -> u16 {
    start(leader_port, |_| {})
}

/// Start a leader whose AOF is the writer `aof` makes on the server's
/// thread, which the writer cannot leave.
pub fn start_server_with_aof(aof: impl FnOnce() -> AofWriter + Send + 'static) -> u16 {
    start(None, |config| config.aof = Some(Rc::new(aof())))
}

/// Start a leader that drops a replica after `timeout` without progress.
pub fn start_server_with_repl_timeout(timeout: Duration) -> u16 {
    start(None, move |config| {
        config.replication = Rc::new(ReplicationHub::new(timeout));
    })
}

/// Start a server, letting `setup` change its config on the server's thread.
fn start(leader_port: Option<u16>, setup: impl FnOnce(&mut Config) + Send + 'static) -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();

    std::thread::spawn(move || {
        let runtime = redis_rs::command_runtime().unwrap();
        LocalSet::new().block_on(&runtime, async move {
            let listener = TcpListener::from_std(listener).unwrap();
            let store = Store::from_path(&None, &None).unwrap();
            let role = match leader_port {
                Some(_) => ReplicaType::Follower,
                None => ReplicaType::Leader,
            };
            let mut config = Config::new(
                port,
                None,
                None,
                AofOptions::default(),
                store.clone(),
                role,
                leader_port.map(|p| format!("127.0.0.1 {p}")),
            );
            setup(&mut config);
            if let Some(leader_port) = leader_port {
                let leader = tokio::net::TcpStream::connect(("127.0.0.1", leader_port))
                    .await
                    .unwrap();
                let mut follower = Follower::new(port, store, leader);
                tokio::task::spawn_local(async move {
                    if let Err(e) = follower.handle_conn().await {
                        eprintln!("Replica stopped: {e:?}");
                    }
                });
            }
            let _ = serve(listener, config, io_threads()).await;
        });
    });
    port
}

/// I/O threads for test servers: `REDIS_RS_TEST_IO_THREADS`, or 1. Run the
/// suite again with it set to cover the threaded socket path.
fn io_threads() -> usize {
    std::env::var("REDIS_RS_TEST_IO_THREADS").map_or(1, |n| n.parse().expect("a thread count"))
}
