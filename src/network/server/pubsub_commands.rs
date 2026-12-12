//! The Pub/Sub commands, as Redis' `pubsub.c` runs them.

use std::rc::Rc;

use anyhow::Result;
use bytes::Bytes;
use resp::Value;

use crate::commands::PubSubCommand;
use crate::network::args::Args;
use crate::network::pubsub::Subscriber;

use super::{Call, ClientMode, Response, Server};

impl Server {
    /// Run a command of Redis' `pubsub` group.
    pub(super) fn pubsub_command(
        &mut self,
        command: PubSubCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            PubSubCommand::Publish => self.handle_publish(args)?.into(),
            PubSubCommand::Subscribe => self.handle_subscribe(args)?,
            PubSubCommand::Unsubscribe => self.handle_unsubscribe(args)?,
        })
    }

    // PUBLISH channel message
    fn handle_publish(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(2)?;
        let subscribed = self.config.pubsub.publish(args.bulk(0)?, args.bulk(1)?);
        Ok(Value::Integer(
            i64::try_from(subscribed).unwrap_or(i64::MAX),
        ))
    }

    // SUBSCRIBE channel [channel ...]
    fn handle_subscribe(&mut self, args: &[Bytes]) -> Result<Response> {
        args.min_len(1)?;
        let channels = args.bulks_from(0)?;

        if !matches!(self.mode, ClientMode::Subscribed { .. }) {
            let subscriber = Subscriber::new(
                Rc::clone(&self.config.pubsub),
                Some(self.conn.unwritten_check()),
                self.monitor.as_deref(),
            );
            // The replies this batch gathered so far, and the messages an
            // earlier subscription in it let in, still wait to go out, so
            // they count toward this one's limit. A monitor's output,
            // shared, counts those of an earlier subscription already, but
            // not the replies made while not subscribed.
            let earlier = if self.monitor.is_none() {
                self.exec_reply_bytes + self.exec_messages.len()
            } else {
                0
            };
            subscriber.hold(earlier + self.unheld_reply_bytes);
            // Held now, so charged as those made while subscribed are.
            self.exec_reply_bytes += std::mem::take(&mut self.unheld_reply_bytes);
            self.mode = ClientMode::Subscribed { subscriber };
        }
        let ClientMode::Subscribed { subscriber } = &mut self.mode else {
            unreachable!()
        };

        let mut replies = Vec::new();
        for channel in channels {
            // Already-subscribed channels are confirmed again, as Redis does.
            subscriber.subscribe(channel);

            let response = Value::Array(vec![
                Value::Bulk("subscribe".into()),
                Value::Bulk(channel.into()),
                Value::Integer(i64::try_from(subscriber.channels().len()).unwrap_or(i64::MAX)),
            ]);
            replies.push(response);
        }

        Ok(Response::Many(replies))
    }

    // UNSUBSCRIBE [channel [channel ...]]
    fn handle_unsubscribe(&mut self, args: &[Bytes]) -> Result<Response> {
        let channels = args.bulks_from(0)?;
        let ClientMode::Subscribed { subscriber } = &mut self.mode else {
            // As Redis: each channel named, or a nil one when none is.
            if !channels.is_empty() {
                let replies = channels.iter().map(|&channel| {
                    Value::Array(vec![
                        Value::Bulk("unsubscribe".into()),
                        Value::Bulk(channel.into()),
                        Value::Integer(0),
                    ])
                });
                return Ok(Response::Many(replies.collect()));
            }
            return Ok(Value::Array(vec![
                Value::Bulk("unsubscribe".into()),
                Value::Null,
                Value::Integer(0),
            ])
            .into());
        };

        let target_channels: Vec<String> = if channels.is_empty() {
            subscriber.channels().to_vec()
        } else {
            channels
                .iter()
                .map(std::string::ToString::to_string)
                .collect()
        };

        let mut replies = Vec::new();
        for channel in target_channels {
            subscriber.unsubscribe(&channel);
            let response = Value::Array(vec![
                Value::Bulk("unsubscribe".into()),
                Value::Bulk(channel),
                Value::Integer(i64::try_from(subscriber.channels().len()).unwrap_or(i64::MAX)),
            ]);
            replies.push(response);
        }

        if subscriber.is_closed() {
            // Closed for its output limit while this ran: it must not
            // live on, least of all as a client that is not subscribed.
            eprintln!("Client closed for overcoming of output buffer limits");
            self.conn.abort();
            self.hung_up = true;
            return Ok(Response::Many(Vec::new()));
        }
        // Messages published before this ran go out ahead of its reply, as
        // Redis already has them in the output buffer, so none arrives
        // from a channel after the reply that ends its subscription.
        let messages = subscriber.take_all();
        if subscriber.channels().is_empty() {
            self.mode = ClientMode::Normal;
        }
        // Inside `EXEC`, after its whole reply, as Redis sends them.
        if self.in_exec {
            self.exec_messages.extend(messages);
            return Ok(Response::Many(replies));
        }
        if messages.is_empty() {
            return Ok(Response::Many(replies));
        }
        let replies = Box::new(Response::Many(replies));
        Ok(Response::Messages(messages, replies))
    }
}
