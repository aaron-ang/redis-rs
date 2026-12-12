//! The Pub/Sub commands, as Redis' `pubsub.c` runs them.

use std::rc::Rc;

use anyhow::Result;
use bytes::Bytes;

use crate::commands::PubSubCommand;
use crate::network::args::Args;
use crate::network::pubsub::Subscriber;
use crate::network::resp::Value;

use super::{Call, Response, Server};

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
            PubSubCommand::Unsubscribe => self.handle_unsubscribe(args),
        })
    }

    // PUBLISH channel message
    fn handle_publish(&self, args: &[Bytes]) -> Result<Value> {
        args.exact_len(2)?;
        // TODO(#12): PUBLISH is not propagated: it is not a write, so it gets no replication frame,
        // and `Follower::apply` skips commands that do not write, so a leader's PUBLISH never
        // reaches subscribers on its replicas. Redis propagates PUBLISH to replicas (found by
        // reading Redis' code, not yet checked against a Redis replica), but not while loading, as
        // its `shouldPropagate` returns 0 then.
        // A channel and a message may be any bytes, as in Redis.
        let subscribed = self.config.pubsub.publish(&args[0], &args[1]);
        Ok(Value::Integer(
            i64::try_from(subscribed).unwrap_or(i64::MAX),
        ))
    }

    // SUBSCRIBE channel [channel ...]
    fn handle_subscribe(&mut self, channels: &[Bytes]) -> Result<Response> {
        channels.min_len(1)?;

        if self.subscriber.is_none() {
            let subscriber = Subscriber::new(
                Rc::clone(&self.config.pubsub),
                Some(self.conn.unwritten_check()),
                self.output.as_ref(),
            );
            subscriber.set_proto(self.client.proto());
            // The replies this batch gathered so far, and the messages an
            // earlier subscription in it let in, still wait to go out, so
            // they count toward this one's limit. A shared output, a
            // monitor's or a RESP3 client's, counts those of an earlier
            // subscription already, but not the replies made while not
            // subscribed.
            let earlier = if self.output.is_none() {
                self.exec_reply_bytes + self.exec_messages.len()
            } else {
                0
            };
            subscriber.hold(earlier + self.unheld_reply_bytes);
            // Held now, so charged as those made while subscribed are.
            self.exec_reply_bytes += std::mem::take(&mut self.unheld_reply_bytes);
            self.subscriber = Some(subscriber);
        }
        let Some(subscriber) = &mut self.subscriber else {
            unreachable!()
        };

        let mut replies = Vec::new();
        for channel in channels {
            // Already-subscribed channels are confirmed again, as Redis does.
            subscriber.subscribe(channel);

            let response = Value::Push(vec![
                Value::Bulk("subscribe".into()),
                Value::BufBulk(channel.to_vec()),
                Value::Integer(i64::try_from(subscriber.channels().len()).unwrap_or(i64::MAX)),
            ]);
            replies.push(response);
        }

        Ok(Response::Many(replies))
    }

    // UNSUBSCRIBE [channel [channel ...]]
    fn handle_unsubscribe(&mut self, channels: &[Bytes]) -> Response {
        let Some(subscriber) = &mut self.subscriber else {
            // As Redis: each channel named, or a nil one when none is.
            if !channels.is_empty() {
                let replies = channels.iter().map(|channel| {
                    Value::Push(vec![
                        Value::Bulk("unsubscribe".into()),
                        Value::BufBulk(channel.to_vec()),
                        Value::Integer(0),
                    ])
                });
                return Response::Many(replies.collect());
            }
            return Value::Push(vec![
                Value::Bulk("unsubscribe".into()),
                Value::Null,
                Value::Integer(0),
            ])
            .into();
        };

        let target_channels: Vec<Vec<u8>> = if channels.is_empty() {
            subscriber.channels().to_vec()
        } else {
            channels.iter().map(|channel| channel.to_vec()).collect()
        };

        let mut replies = Vec::new();
        for channel in target_channels {
            subscriber.unsubscribe(&channel);
            let response = Value::Push(vec![
                Value::Bulk("unsubscribe".into()),
                Value::BufBulk(channel),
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
            return Response::Many(Vec::new());
        }
        // TODO(#12): for a RESP2 client that is not a monitor, pipelining `SUBSCRIBE a`,
        // `UNSUBSCRIBE a`, `SUBSCRIBE b` outside `EXEC` under-counts the output limit. The messages
        // taken here, and the replies made while subscribed (not counted by `hold` in
        // connection_commands.rs), are charged only to the dropped subscriber's outbox, so the
        // second subscription is not charged for them, where Redis charges them.
        // Messages published before this ran go out ahead of its reply, as
        // Redis already has them in the output buffer, so none arrives
        // from a channel after the reply that ends its subscription.
        let messages = subscriber.take_all();
        if subscriber.channels().is_empty() {
            self.subscriber = None;
        }
        // Inside `EXEC`, after its whole reply, as Redis sends them.
        if self.in_exec {
            self.exec_messages.extend(messages);
            return Response::Many(replies);
        }
        if messages.is_empty() {
            return Response::Many(replies);
        }
        let replies = Box::new(Response::Many(replies));
        Response::Messages(messages, replies)
    }
}
