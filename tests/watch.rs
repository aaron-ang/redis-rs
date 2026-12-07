mod common;

use resp::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn connect(port: u16) -> TcpStream {
    TcpStream::connect(("127.0.0.1", port)).await.unwrap()
}

fn cmd(parts: &[&str]) -> Value {
    Value::Array(parts.iter().map(|s| Value::Bulk(s.to_string())).collect())
}

async fn send(stream: &mut TcpStream, command: &Value) {
    stream.write_all(&command.encode()).await.unwrap();
}

async fn read_all(stream: &mut TcpStream) -> String {
    tokio::time::sleep(tokio::time::Duration::from_millis(80)).await;
    let mut result = Vec::new();
    let mut buf = vec![0u8; 8192];
    loop {
        match tokio::time::timeout(
            tokio::time::Duration::from_millis(80),
            stream.read(&mut buf),
        )
        .await
        {
            Ok(Ok(n)) if n > 0 => {
                result.extend_from_slice(&buf[..n]);
                if n < buf.len() {
                    break;
                }
            }
            _ => break,
        }
    }
    String::from_utf8_lossy(&result).to_string()
}

#[tokio::test]
async fn exec_aborts_when_watched_key_is_modified_by_another_client() {
    let port = common::start_server(None);
    let mut a = connect(port).await;
    let mut b = connect(port).await;

    send(&mut a, &cmd(&["SET", "k", "1"])).await;
    let _ = read_all(&mut a).await;

    send(&mut a, &cmd(&["WATCH", "k"])).await;
    send(&mut a, &cmd(&["MULTI"])).await;
    send(&mut a, &cmd(&["SET", "k", "from-a"])).await;
    let _ = read_all(&mut a).await;

    // Client B modifies k — should dirty client A's watch.
    send(&mut b, &cmd(&["SET", "k", "from-b"])).await;
    let _ = read_all(&mut b).await;

    send(&mut a, &cmd(&["EXEC"])).await;
    let resp = read_all(&mut a).await;
    assert!(
        resp.contains("*-1\r\n"),
        "expected null array, got {resp:?}"
    );

    send(&mut a, &cmd(&["GET", "k"])).await;
    let resp = read_all(&mut a).await;
    assert!(
        resp.contains("from-b"),
        "expected value from client B, got {resp:?}"
    );
}

#[tokio::test]
async fn exec_commits_when_watched_key_is_unchanged() {
    let port = common::start_server(None);
    let mut a = connect(port).await;

    send(&mut a, &cmd(&["SET", "k", "1"])).await;
    let _ = read_all(&mut a).await;

    send(&mut a, &cmd(&["WATCH", "k"])).await;
    send(&mut a, &cmd(&["MULTI"])).await;
    send(&mut a, &cmd(&["SET", "k", "committed"])).await;
    send(&mut a, &cmd(&["EXEC"])).await;
    let _ = read_all(&mut a).await;

    send(&mut a, &cmd(&["GET", "k"])).await;
    let resp = read_all(&mut a).await;
    assert!(
        resp.contains("committed"),
        "expected committed value, got {resp:?}"
    );
}

#[tokio::test]
async fn exec_aborts_when_watched_key_is_modified_by_blpop() {
    let port = common::start_server(None);
    let mut a = connect(port).await;
    let mut b = connect(port).await;

    send(&mut a, &cmd(&["RPUSH", "q", "first"])).await;
    let _ = read_all(&mut a).await;

    send(&mut a, &cmd(&["WATCH", "q"])).await;
    send(&mut a, &cmd(&["MULTI"])).await;
    send(&mut a, &cmd(&["RPUSH", "q", "from-a"])).await;
    let _ = read_all(&mut a).await;

    // Client B BLPOPs the list — this mutates q and must fire watchers.
    send(&mut b, &cmd(&["BLPOP", "q", "0"])).await;
    let _ = read_all(&mut b).await;

    send(&mut a, &cmd(&["EXEC"])).await;
    let resp = read_all(&mut a).await;
    assert!(
        resp.contains("*-1\r\n"),
        "expected null array after blpop mutation, got {resp:?}"
    );
}

#[tokio::test]
async fn flushall_aborts_exec_only_for_keys_that_existed() {
    let port = common::start_server(None);
    let mut a = connect(port).await;
    let mut b = connect(port).await;

    send(&mut a, &cmd(&["SET", "k", "1"])).await;
    send(&mut a, &cmd(&["WATCH", "k"])).await;
    send(&mut a, &cmd(&["MULTI"])).await;
    send(&mut a, &cmd(&["SET", "k", "2"])).await;
    let _ = read_all(&mut a).await;
    send(&mut b, &cmd(&["FLUSHALL", "FOO"])).await;
    assert_eq!(read_all(&mut b).await, "-ERR syntax error\r\n");
    send(&mut b, &cmd(&["FLUSHALL", "SYNC"])).await;
    assert_eq!(read_all(&mut b).await, "+OK\r\n");
    send(&mut a, &cmd(&["EXEC"])).await;
    assert_eq!(read_all(&mut a).await, "*-1\r\n");

    send(&mut a, &cmd(&["WATCH", "missing"])).await;
    send(&mut a, &cmd(&["MULTI"])).await;
    send(&mut a, &cmd(&["SET", "missing", "1"])).await;
    let _ = read_all(&mut a).await;
    send(&mut b, &cmd(&["FLUSHALL"])).await;
    let _ = read_all(&mut b).await;
    send(&mut a, &cmd(&["EXEC"])).await;
    assert_eq!(read_all(&mut a).await, "*1\r\n+OK\r\n");
}
