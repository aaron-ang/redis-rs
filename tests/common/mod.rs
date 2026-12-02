//! Shared setup for tests that talk to a running server.

use std::net::TcpListener as StdTcpListener;

use tokio::{net::TcpListener, runtime, task::LocalSet};

use redis_rs::{serve, AofOptions, Config, Follower, ReplicaType, Store};

/// Start a server on its own thread and return its port: a replica of the
/// server on `leader_port` if given, otherwise a leader. Like the real
/// binary, it runs every connection on one single-threaded runtime.
pub fn start_server(leader_port: Option<u16>) -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();

    std::thread::spawn(move || {
        let runtime = runtime::Builder::new_current_thread()
            .enable_all()
            .on_thread_park(redis_rs::park_command_thread)
            .build()
            .unwrap();
        LocalSet::new().block_on(&runtime, async move {
            let listener = TcpListener::from_std(listener).unwrap();
            let store = Store::from_path(&None, &None).unwrap();
            let role = match leader_port {
                Some(_) => ReplicaType::Follower,
                None => ReplicaType::Leader,
            };
            let config = Config::new(
                port,
                None,
                None,
                AofOptions::default(),
                store.clone(),
                role,
                leader_port.map(|p| format!("127.0.0.1 {p}")),
            );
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
