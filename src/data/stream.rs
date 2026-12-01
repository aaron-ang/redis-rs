use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap},
    fmt,
    str::FromStr,
    time::SystemTime,
};

use anyhow::Result;
use tokio::sync::mpsc;

use crate::types::RedisError;

#[derive(Clone)]
pub struct StreamRecord {
    stream_id: String,
    value: StreamValue,
    last_entry_id: StreamEntryId,
    listeners: HashMap<StreamEntryId, Vec<mpsc::Sender<(String, StreamValue)>>>,
}

impl StreamRecord {
    pub fn new(id: &str) -> Self {
        Self {
            stream_id: id.to_string(),
            value: StreamValue(BTreeMap::new()),
            last_entry_id: StreamEntryId::default(),
            listeners: HashMap::new(),
        }
    }

    /// A stream restored from a snapshot. `last_entry_id` may be past the
    /// newest entry if entries were deleted, so new IDs keep increasing.
    pub(super) fn from_entries(
        id: &str,
        entries: BTreeMap<StreamEntryId, StreamFields>,
        last_entry_id: StreamEntryId,
    ) -> Self {
        Self {
            stream_id: id.to_string(),
            value: StreamValue(entries),
            last_entry_id,
            listeners: HashMap::new(),
        }
    }

    pub fn last_entry_id(&self) -> StreamEntryId {
        self.last_entry_id
    }

    pub fn xadd(&mut self, entry_id_str: &str, values: StreamFields) -> Result<StreamEntryId> {
        let entry_id = self.generate_entry_id(entry_id_str)?;
        self.validate_entry_id(entry_id)?;

        // Notify listeners whose expected_id is less than or equal to the new entry_id
        let message = (
            self.stream_id.clone(),
            StreamValue(BTreeMap::from([(entry_id, values.clone())])),
        );
        self.value.0.insert(entry_id, values);
        self.listeners.retain(|expected_id, senders| {
            if *expected_id <= entry_id {
                for tx in senders {
                    let _ = tx.try_send(message.clone());
                }
                false // Remove this listener after notification
            } else {
                true // Keep this listener
            }
        });

        Ok(entry_id)
    }

    pub fn xrange(
        &self,
        start: StreamEntryId,
        end: StreamEntryId,
        start_exclusive: bool,
    ) -> StreamValue {
        let result: BTreeMap<StreamEntryId, StreamFields> = self
            .value
            .0
            .range(start..=end)
            .filter(|&(id, _)| !start_exclusive || *id > start)
            .map(|(id, value)| (*id, value.clone()))
            .collect();
        StreamValue(result)
    }

    fn generate_entry_id(&self, entry_id: &str) -> Result<StreamEntryId> {
        if entry_id == "*" {
            let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?;
            let mut ts_ms = now.as_millis();
            let seq_num = match ts_ms.cmp(&self.last_entry_id.ts_ms) {
                Ordering::Less | Ordering::Equal => {
                    ts_ms = self.last_entry_id.ts_ms;
                    self.last_entry_id.seq_no + 1
                }
                Ordering::Greater => 0,
            };
            return Ok(StreamEntryId::new(ts_ms, seq_num));
        }

        let (ts_str, seq_no_str) = entry_id
            .split_once('-')
            .ok_or_else(|| anyhow::anyhow!(RedisError::InvalidEntryId))?;

        if seq_no_str == "*" {
            let ts_ms = ts_str.parse::<u128>()?;
            match ts_ms.cmp(&self.last_entry_id.ts_ms) {
                Ordering::Less => anyhow::bail!(RedisError::XAddIdInvalidSequence),
                Ordering::Equal => Ok(StreamEntryId::new(ts_ms, self.last_entry_id.seq_no + 1)),
                Ordering::Greater => Ok(StreamEntryId::new(ts_ms, 0)),
            }
        } else {
            entry_id.parse()
        }
    }

    fn validate_entry_id(&mut self, entry_id: StreamEntryId) -> Result<()> {
        if entry_id <= self.last_entry_id {
            let err_msg = if entry_id == StreamEntryId::default() {
                RedisError::XAddIdTooSmall
            } else {
                RedisError::XAddIdInvalidSequence
            };
            anyhow::bail!(err_msg);
        }
        self.last_entry_id = entry_id;
        Ok(())
    }

    pub fn subscribe(&mut self, id: StreamEntryId, tx: mpsc::Sender<(String, StreamValue)>) {
        self.listeners.entry(id).or_default().push(tx);
    }
}

/// An entry's fields and values, in the order they were added. Redis keeps
/// them in order, duplicates included, and never looks one up by name.
pub type StreamFields = Vec<(String, String)>;

#[derive(Clone)]
pub struct StreamValue(BTreeMap<StreamEntryId, StreamFields>);

impl StreamValue {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&StreamEntryId, &StreamFields)> {
        self.0.iter()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct StreamEntryId {
    ts_ms: u128,
    seq_no: u64,
}

impl StreamEntryId {
    pub(super) fn new(ts_ms: u128, seq_no: u64) -> Self {
        Self { ts_ms, seq_no }
    }

    /// This ID moved forward by a stream listpack's delta encoding, or
    /// `None` if the sequence number overflows.
    pub(super) fn offset(self, ms: u64, seq: u64) -> Option<Self> {
        Some(Self::new(
            self.ts_ms + u128::from(ms),
            self.seq_no.checked_add(seq)?,
        ))
    }

    pub fn parse_start_range(s: &str) -> Result<Self> {
        match s {
            "-" => Ok(Self::default()),
            _ => Self::parse_range(s),
        }
    }

    pub fn parse_end_range(s: &str) -> Result<Self> {
        match s {
            "+" => Ok(Self::MAX),
            _ => Self::parse_range(s),
        }
    }

    fn parse_range(s: &str) -> Result<Self> {
        match s.split_once('-') {
            Some((ts_ms_str, seq_no_str)) => Ok(Self {
                ts_ms: ts_ms_str.parse()?,
                seq_no: seq_no_str.parse()?,
            }),
            None => Ok(Self::new(s.parse()?, 0)),
        }
    }

    pub const MAX: Self = Self {
        ts_ms: u128::MAX,
        seq_no: u64::MAX,
    };
}

impl fmt::Display for StreamEntryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.ts_ms, self.seq_no)
    }
}

impl FromStr for StreamEntryId {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (ts_str, seq_no_str) = s
            .split_once('-')
            .ok_or_else(|| anyhow::anyhow!(RedisError::InvalidEntryId))?;

        let ts = ts_str.parse()?;
        let seq_no = seq_no_str.parse()?;

        Ok(Self::new(ts, seq_no))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xadd_keeps_field_order_and_duplicates() {
        let mut stream = StreamRecord::new("s");
        let fields: StreamFields = [("z", "1"), ("a", "2"), ("z", "3")]
            .iter()
            .map(|&(k, v)| (k.into(), v.into()))
            .collect();
        stream.xadd("1-1", fields.clone()).unwrap();
        let all = stream.xrange(StreamEntryId::default(), StreamEntryId::MAX, false);
        let (_, stored) = all.iter().next().unwrap();
        assert_eq!(*stored, fields);
    }

    #[test]
    fn test_stream_entry_id_ordering() {
        let id1 = StreamEntryId {
            ts_ms: 200,
            seq_no: 1,
        };
        let id2 = StreamEntryId {
            ts_ms: 100,
            seq_no: 1,
        };
        let id3 = StreamEntryId {
            ts_ms: 50,
            seq_no: 2,
        };
        let id4 = StreamEntryId {
            ts_ms: 50,
            seq_no: 1,
        };

        let mut ids = vec![id3, id1, id2, id4];
        ids.sort();
        assert_eq!(ids, vec![id4, id3, id2, id1]);
    }
}
