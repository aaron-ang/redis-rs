use std::{io::BufReader, sync::Arc};

use anyhow::{bail, Result};
use base64::prelude::*;
use resp::{Decoder, Value};
use tokio::{io::AsyncReadExt, net::TcpStream};

use crate::data::Store;
use crate::types::Command;

use super::connection::Connection;
use super::request::Request;
use super::server::{self, StoreCommands, EMPTY_RDB_B64};

/// Read size for handshake replies from the leader.
const HANDSHAKE_BUF_SIZE: usize = 1024;

const PSYNC_RESPONSE_LEN: usize = 56;

pub struct Follower {
    port: u16,
    store: Arc<Store>,
    leader: Connection,
    offset: usize,
}

impl Follower {
    pub fn new(port: u16, store: Arc<Store>, leader_stream: TcpStream) -> Self {
        Self {
            port,
            store,
            leader: Connection::new(leader_stream),
            offset: 0,
        }
    }

    /// # Errors
    /// Returns an error if the connection to the leader fails or closes.
    pub async fn handle_conn(&mut self) -> Result<()> {
        self.connect_to_leader().await?;
        let mut requests = Vec::new();
        loop {
            self.leader.read_requests(&mut requests).await?;
            for request in &requests {
                self.process_request(request).await?;
            }
        }
    }

    async fn process_request(&mut self, request: &Request) -> Result<()> {
        match server::extract_command(request)? {
            Command::ReplConf => self.handle_replconf().await?,
            command if command.is_write() => self.dispatch_write(command, request.args()).await?,
            // Reads and PINGs from the leader change nothing on a replica.
            _ => {}
        }
        self.offset += request.raw().len();
        Ok(())
    }

    async fn connect_to_leader(&mut self) -> Result<()> {
        self.send_ping().await?;
        self.send_replconf().await?;
        self.send_psync().await?;
        Ok(())
    }

    async fn send_command(&mut self, value: Value) -> Result<()> {
        self.leader.write_value(&value).await
    }

    async fn read_response(&mut self) -> Result<Value> {
        self.read_response_with_len(0).await
    }

    async fn read_response_with_len(&mut self, len: usize) -> Result<Value> {
        let buf_size = if len > 0 { len } else { HANDSHAKE_BUF_SIZE };
        let mut buf = vec![0; buf_size];
        let bytes_read = self.leader.stream.read(&mut buf).await?;
        Ok(Decoder::new(BufReader::new(&buf[..bytes_read])).decode()?)
    }

    async fn send_ping(&mut self) -> Result<()> {
        let ping = Value::Array(vec![Value::Bulk(Command::Ping.to_string())]);
        self.send_command(ping).await?;

        match self.read_response().await? {
            Value::String(res) if res == "PONG" => Ok(()),
            _ => bail!("Unexpected response to PING"),
        }
    }

    async fn send_replconf(&mut self) -> Result<()> {
        // Send port configuration
        let port_cmd = Value::Array(vec![
            Value::Bulk(Command::ReplConf.to_string()),
            Value::Bulk("listening-port".into()),
            Value::Bulk(self.port.to_string()),
        ]);
        self.send_command(port_cmd).await?;

        // Send capabilities
        let capa_cmd = Value::Array(vec![
            Value::Bulk(Command::ReplConf.to_string()),
            Value::Bulk("capa".into()),
            Value::Bulk("eof".into()),
        ]);
        self.send_command(capa_cmd).await?;

        // Verify responses
        for _ in 0..2 {
            match self.read_response().await? {
                Value::String(res) if res == "OK" => {}
                _ => bail!("Unexpected response to REPLCONF"),
            }
        }
        Ok(())
    }

    async fn send_psync(&mut self) -> Result<()> {
        self.request_sync().await?;
        self.verify_rdb_file().await?;
        Ok(())
    }

    async fn request_sync(&mut self) -> Result<()> {
        let psync = Value::Array(vec![
            Value::Bulk(Command::PSync.to_string()),
            Value::Bulk("?".into()),
            Value::Bulk("-1".to_string()),
        ]);
        self.send_command(psync).await?;

        let response = self.read_response_with_len(PSYNC_RESPONSE_LEN).await?;
        let Value::String(res_str) = response else {
            bail!("Invalid PSYNC response format")
        };

        let sync: Vec<&str> = res_str.split_ascii_whitespace().collect();
        match &sync[..] {
            ["FULLRESYNC", _, offset] => {
                self.offset = offset.parse()?;
                Ok(())
            }
            _ => bail!("Unexpected response to PSYNC: {res_str}"),
        }
    }

    async fn verify_rdb_file(&mut self) -> Result<()> {
        let rdb = BASE64_STANDARD.decode(EMPTY_RDB_B64)?;
        let mut msg_bytes = format!("${}\r\n", rdb.len()).into_bytes();
        msg_bytes.append(&mut rdb.clone());

        let mut rdb_buf = vec![0; msg_bytes.len()];
        self.leader.stream.read_exact(&mut rdb_buf).await?;

        if rdb_buf != msg_bytes {
            bail!("RDB file verification failed");
        }
        Ok(())
    }

    async fn handle_replconf(&mut self) -> Result<()> {
        let replconf_ack = Value::Array(vec![
            Value::Bulk(Command::ReplConf.to_string()),
            Value::Bulk("ACK".into()),
            Value::Bulk(self.offset.to_string()),
        ]);
        self.send_command(replconf_ack).await
    }
}

impl StoreCommands for Follower {
    fn store(&self) -> &Store {
        &self.store
    }
}
