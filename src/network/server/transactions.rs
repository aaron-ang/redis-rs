//! `MULTI`'s queue, `EXEC`, and the keys `WATCH` follows.

use std::rc::Rc;

use anyhow::{bail, Result};
use bytes::Bytes;

use crate::clock::Ticks;
use crate::commands::TransactionsCommand;
use crate::data::Key;
use crate::network::args::Args;
use crate::network::request::Request;
use crate::network::resp::{Proto, Value};
use crate::network::server;
use crate::types::{Command, RedisError};

use super::connection_commands;
use super::{Call, ClientMode, Response, Server, StoreCommands};

impl Server {
    pub(super) fn transactions_command(
        &mut self,
        command: TransactionsCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            TransactionsCommand::Discard | TransactionsCommand::Exec => {
                bail!(RedisError::CommandWithoutMulti(call.command))
            }
            TransactionsCommand::Multi => self.handle_multi().into(),
            TransactionsCommand::Unwatch => self.handle_unwatch().into(),
            TransactionsCommand::Watch => self.handle_watch(args)?.into(),
        })
    }

    fn handle_multi(&mut self) -> Value {
        self.mode = ClientMode::Transaction {
            queued_commands: Vec::new(),
            queued_bytes: 0,
            aborted: false,
        };
        Value::String("OK".into())
    }

    fn handle_unwatch(&mut self) -> Value {
        self.clear_watches();
        Value::String("OK".into())
    }

    // WATCH key [key ...]
    fn handle_watch(&mut self, args: &[Bytes]) -> Result<Value> {
        // A key already watched is not watched again, so `EXEC` checks it once.
        for key in args.keys_from(0)? {
            if self.watched_keys.insert((self.db_index(), Key::from(key))) {
                self.store().add_watcher(key, Rc::clone(&self.dirty));
            }
        }
        Ok(Value::String("OK".into()))
    }

    fn exec_ended(&mut self) -> Vec<u8> {
        let mut messages = std::mem::take(&mut self.exec_messages);
        if let Some(subscriber) = &self.subscriber {
            messages.extend(subscriber.take_all());
            // Redis adds the `EXEC` header once a `SUBSCRIBE` in it has made
            // the client a subscriber, and so checks the limit against every
            // reply.
            subscriber.check();
        }
        self.exec_reply_bytes += messages.len();
        messages
    }

    /// A `HELLO` in the transaction changes the protocol of only the replies
    /// after it.
    fn in_their_protocols(&self, replies: Vec<Response>, protos: Vec<Proto>) -> Vec<Response> {
        let proto = self.client.proto();
        if protos.iter().all(|&p| p == proto) {
            return replies;
        }
        replies
            .into_iter()
            .zip(protos)
            .map(|(reply, p)| Response::In(p, Box::new(reply)))
            .collect()
    }

    pub(super) fn process_transaction(
        &mut self,
        command: Command,
        request: &Request,
    ) -> Result<Response> {
        match command {
            Command::Exec => {
                // Redis times all of `execCommand`, its watched-key checks
                // included.
                self.accepted.set(Some(Ticks::now()));
                let ClientMode::Transaction {
                    queued_commands,
                    aborted,
                    ..
                } = &mut self.mode
                else {
                    bail!("Expected transaction mode")
                };
                let aborted = *aborted;
                // As Redis' `isWatchedKeyExpired`, a key that was live when
                // watched and has expired since counts as changed.
                let watch_violated = self.dirty.get()
                    || self.watched_keys.iter().any(|(db, key)| {
                        self.config
                            .dbs
                            .db(*db)
                            .watched_key_expired(key, &self.dirty)
                    });
                let commands = std::mem::take(queued_commands);
                self.mode = ClientMode::Normal;
                self.conn.set_queued(0);
                self.clear_watches();

                // The `EXEC` counts as run even if it aborts here. Its queued
                // writes were checked before, which would have refused it
                // uncounted.
                self.ran += 1;
                if aborted {
                    bail!(RedisError::ExecAbort);
                }
                if watch_violated {
                    return Ok(Value::NullArray.into());
                }
                // Each command counts as it ends, so a later one sees the
                // earlier ones.
                let exec_ran = std::mem::take(&mut self.ran);
                let mut replies = Vec::with_capacity(commands.len());
                self.in_exec = true;
                // What `begin_exec` sends for others marks no reply, as none of
                // the commands below made it.
                self.log.begin_exec(&self.config);
                // Redis adds the header before the replies, so it drops it if
                // `CLIENT REPLY` drops replies as the `EXEC` begins.
                let framed = !self.reply_mode.silenced();
                let mut any_logged = false;
                let mut protos = Vec::with_capacity(commands.len());
                for cmd in &commands {
                    let (reply, logged) = self.run_queued(cmd);
                    any_logged |= logged;
                    replies.push(reply);
                    protos.push(self.client.proto());
                }
                let replies = self.in_their_protocols(replies, protos);
                // The `EXEC` reply waits on the block `end_exec` appends. If
                // that is not written, only the marked replies in it get the
                // error (see `release_replies`).
                self.log.logged = any_logged;
                self.log.end_exec(&self.config);
                self.in_exec = false;
                self.ran = exec_ran;
                // A `BGSAVE` in the block was scheduled, to start now.
                self.config.persistence.start_scheduled(&self.config);
                let messages = self.exec_ended();
                let reply = if framed {
                    Response::Array(replies)
                } else {
                    Response::Unframed(replies)
                };
                if messages.is_empty() {
                    return Ok(reply);
                }
                Ok(Response::Then(Box::new(reply), messages))
            }
            Command::Discard => {
                self.accept(Ticks::now());
                self.mode = ClientMode::Normal;
                self.conn.set_queued(0);
                self.clear_watches();
                Ok(Value::String("OK".into()).into())
            }
            Command::Watch => {
                self.accept(Ticks::now());
                bail!(RedisError::WatchInsideMulti)
            }
            Command::Multi => {
                self.accept(Ticks::now());
                bail!("ERR MULTI calls can not be nested")
            }
            // A write refused for the disk or on a replica never gets here: it
            // has already marked the transaction to fail.
            _ => {
                if let ClientMode::Transaction {
                    queued_commands,
                    queued_bytes,
                    aborted,
                } = &mut self.mode
                {
                    if !*aborted && !self.dirty.get() {
                        queued_commands.push(request.detach());
                        *queued_bytes += request.name().len()
                            + request.args().iter().map(Bytes::len).sum::<usize>();
                        self.conn.set_queued(*queued_bytes);
                        // The connection checks this on each read, but not
                        // requests already read.
                        if *queued_bytes > self.config.live.input_limits().query_buffer {
                            eprintln!("Closing client that reached max query buffer length");
                            self.hung_up = true;
                            // Replies still queued are not written, as the peer
                            // may not read them.
                            self.conn.abort();
                        }
                    }
                }
                Ok(Value::String("QUEUED".into()).into())
            }
        }
    }

    /// Returns the reply and whether the command appended to the AOF. A refusal
    /// of the last command counts against the `EXEC` (see `late_error`), as no
    /// `call()` of a later command counts it.
    fn run_queued(&mut self, cmd: &Request) -> (Response, bool) {
        self.log.logged = false;
        let command = server::extract_command(cmd);
        let pubsub = matches!(command, Ok(Command::Subscribe | Command::Unsubscribe));
        let subscribed_before = self.subscriber.is_some();
        let reply = self.run(command, cmd, None);
        self.late_error.set(self.ran == 0 && reply.is_error());
        self.client.count_commands(std::mem::take(&mut self.ran));
        // The commands after it in `EXEC` see the subscriptions it changed.
        if pubsub {
            self.client.set_channels(self.subscriptions());
        }
        self.sync_output();
        let reply = match reply {
            Response::Value(Value::Error(_)) => reply,
            reply if pubsub => Response::Pushed(Box::new(reply)),
            reply => reply,
        };
        // A `CLIENT REPLY` in `EXEC` applies to the replies after it.
        let sent = !self.reply_mode.silenced() || matches!(reply, Response::Pushed(_));
        let logged = self.log.logged;
        if !sent {
            return (connection_commands::no_reply(), logged);
        }
        // Redis checks a subscriber's limit as it adds each reply, before a
        // later command in `EXEC` can end the subscription. A reply made while
        // not subscribed counts toward a subscription later in this batch, as
        // it is still in Redis' output buffer.
        if let Some(subscriber) = &self.subscriber {
            let bytes = reply.encoded_len(self.client.proto());
            self.exec_reply_bytes += bytes;
            subscriber.hold(bytes);
            // Not for the `SUBSCRIBE` that made it a subscriber, which Redis
            // marks as one only after its replies.
            if subscribed_before {
                subscriber.check();
            }
        } else {
            self.unheld_reply_bytes += reply.encoded_len(self.client.proto());
        }
        // A failed AOF flush errors only the replies of these commands.
        if logged {
            (Response::Logged(Box::new(reply)), true)
        } else {
            (reply, false)
        }
    }
}
