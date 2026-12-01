//! Shared setup for tests that talk to a running server.

use std::net::TcpListener as StdTcpListener;

use tokio::{net::TcpListener, runtime, task::LocalSet};

use redis_rs::{serve, AofOptions, Config, ReplicaType, Store};

/// Start a server on its own thread and return its port. Like the real
/// binary, it runs every connection on one single-threaded runtime.
pub fn start_server() -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();

    std::thread::spawn(move || {
        let runtime = runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        LocalSet::new().block_on(&runtime, async move {
            let listener = TcpListener::from_std(listener).unwrap();
            let store = Store::from_path(&None, &None).unwrap();
            let config = Config::new(
                port,
                None,
                None,
                AofOptions::default(),
                store,
                ReplicaType::Leader,
                None,
            );
            let _ = serve(listener, config).await;
        });
    });
    port
}
