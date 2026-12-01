use std::{cell::RefCell, collections::HashMap};

use tokio::sync::broadcast;

const CHANNEL_CAPACITY: usize = 128;

#[derive(Debug, Default)]
pub struct PubSub {
    channels: RefCell<HashMap<String, broadcast::Sender<String>>>,
}

impl PubSub {
    #[must_use]
    pub fn subscribe(&self, channel: &str) -> broadcast::Receiver<String> {
        self.channels
            .borrow_mut()
            .entry(channel.to_string())
            .or_insert_with(|| broadcast::channel(CHANNEL_CAPACITY).0)
            .subscribe()
    }

    #[must_use]
    pub fn publish(&self, channel: &str, message: &str) -> usize {
        let mut channels = self.channels.borrow_mut();
        let Some(sender) = channels.get(channel) else {
            return 0;
        };
        if sender.receiver_count() == 0 {
            channels.remove(channel);
            return 0;
        }
        sender.send(message.to_string()).unwrap_or(0)
    }
}
