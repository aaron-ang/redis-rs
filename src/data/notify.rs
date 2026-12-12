//! Keyspace notifications, as Redis 8.12's notify.c: each change to a key
//! is published to `__keyspace@<db>__:<key>` with the event as the
//! message, and to `__keyevent@<db>__:<event>` with the key as the
//! message, for the classes `notify-keyspace-events` turns on.
//!
//! Every event goes through [`Store::notify`], which hands it at once to
//! the sink the server installs: the sink checks the classes turned on and
//! publishes the [`messages`], so subscribers get the events in the order
//! the writes made them, as in Redis.

use std::{cell::RefCell, rc::Rc};

use super::db::Store;

/// A set of event classes, as Redis' `NOTIFY_*` flags, with the same bits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Classes(u32);

impl Classes {
    /// `K`: publish to `__keyspace@<db>__:<key>`.
    pub const KEYSPACE: Self = Self(1 << 0);
    /// `E`: publish to `__keyevent@<db>__:<event>`.
    pub const KEYEVENT: Self = Self(1 << 1);
    /// `g`: commands on keys of any type, such as `DEL` and `EXPIRE`.
    pub const GENERIC: Self = Self(1 << 2);
    /// `$`
    pub const STRING: Self = Self(1 << 3);
    /// `l`
    pub const LIST: Self = Self(1 << 4);
    /// `s`
    pub const SET: Self = Self(1 << 5);
    /// `h`
    pub const HASH: Self = Self(1 << 6);
    /// `z`
    pub const ZSET: Self = Self(1 << 7);
    /// `x`: a key dropped because it expired.
    pub const EXPIRED: Self = Self(1 << 8);
    /// `e`: a key dropped to free memory.
    pub const EVICTED: Self = Self(1 << 9);
    /// `t`
    pub const STREAM: Self = Self(1 << 10);
    /// `m`: a read that found no key. Not part of `A`.
    pub const KEY_MISS: Self = Self(1 << 11);
    /// `d`: module events.
    pub const MODULE: Self = Self(1 << 13);
    /// `n`: a key added. Not part of `A`.
    pub const NEW: Self = Self(1 << 14);
    /// `o`: a key's value replaced. Not part of `A`.
    pub const OVERWRITTEN: Self = Self(1 << 15);
    /// `c`: a key's value replaced by one of another type. Not part of `A`.
    pub const TYPE_CHANGED: Self = Self(1 << 16);
    /// `b`
    pub const BITMAP: Self = Self(1 << 18);
    /// `S`: subkey-level keyspace events.
    pub const SUBKEYSPACE: Self = Self(1 << 19);
    /// `T`: subkey-level keyevent events.
    pub const SUBKEYEVENT: Self = Self(1 << 20);
    /// `I`: subkey-level events per item.
    pub const SUBKEYSPACEITEM: Self = Self(1 << 21);
    /// `V`: subkey-level events by event and key.
    pub const SUBKEYSPACEEVENT: Self = Self(1 << 22);
    /// `a`
    pub const ARRAY: Self = Self(1 << 23);
    /// `A`: every class of command, but neither `m`, `n`, `o` nor `c`.
    pub const ALL: Self = Self(
        Self::GENERIC.0
            | Self::STRING.0
            | Self::LIST.0
            | Self::SET.0
            | Self::HASH.0
            | Self::ZSET.0
            | Self::EXPIRED.0
            | Self::EVICTED.0
            | Self::STREAM.0
            | Self::MODULE.0
            | Self::BITMAP.0
            | Self::ARRAY.0,
    );

    /// No class.
    pub const NONE: Self = Self(0);

    /// The classes as Redis' `NOTIFY_*` bits.
    #[must_use]
    pub const fn bits(self) -> u32 {
        self.0
    }

    /// The classes of Redis' `NOTIFY_*` bits.
    #[must_use]
    pub const fn from_bits(bits: u32) -> Self {
        Self(bits)
    }

    /// Whether any class is in both sets.
    #[must_use]
    pub fn intersects(self, other: Self) -> bool {
        self.0 & other.0 != 0
    }

    /// Whether every class in `other` is here.
    #[must_use]
    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// The classes a `notify-keyspace-events` value names, as Redis'
    /// `keyspaceEventsStringToFlags`, or `None` if a character names none.
    /// The value ends at its first NUL, as Redis reads it as a C string.
    #[must_use]
    pub fn parse(value: &[u8]) -> Option<Self> {
        let mut classes = Self::NONE;
        for &c in value.iter().take_while(|&&c| c != 0) {
            classes.0 |= match c {
                b'A' => Self::ALL,
                b'g' => Self::GENERIC,
                b'$' => Self::STRING,
                b'l' => Self::LIST,
                b's' => Self::SET,
                b'h' => Self::HASH,
                b'z' => Self::ZSET,
                b'x' => Self::EXPIRED,
                b'e' => Self::EVICTED,
                b'K' => Self::KEYSPACE,
                b'E' => Self::KEYEVENT,
                b't' => Self::STREAM,
                b'm' => Self::KEY_MISS,
                b'd' => Self::MODULE,
                b'b' => Self::BITMAP,
                b'a' => Self::ARRAY,
                b'n' => Self::NEW,
                b'o' => Self::OVERWRITTEN,
                b'c' => Self::TYPE_CHANGED,
                b'S' => Self::SUBKEYSPACE,
                b'T' => Self::SUBKEYEVENT,
                b'I' => Self::SUBKEYSPACEITEM,
                b'V' => Self::SUBKEYSPACEEVENT,
                _ => return None,
            }
            .0;
        }
        Some(classes)
    }
}

/// Redis' error for a `notify-keyspace-events` value with a character
/// that names no class, in a build without `ENABLE_GCRA`.
pub const INVALID_CLASSES: &str = "Invalid event class character. Use 'Ag$lshzxeKEtmdnocaSTIV'.";

impl std::fmt::Display for Classes {
    /// As Redis' `keyspaceEventsFlagsToString`: `A` for all of its
    /// classes, or each of them, then the classes outside it.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut out = String::new();
        let mut put = |class: Self, c: char| {
            if self.contains(class) {
                out.push(c);
            }
        };
        if self.contains(Self::ALL) {
            put(Self::ALL, 'A');
        } else {
            put(Self::GENERIC, 'g');
            put(Self::STRING, '$');
            put(Self::LIST, 'l');
            put(Self::SET, 's');
            put(Self::HASH, 'h');
            put(Self::ZSET, 'z');
            put(Self::EXPIRED, 'x');
            put(Self::EVICTED, 'e');
            put(Self::STREAM, 't');
            put(Self::MODULE, 'd');
            put(Self::BITMAP, 'b');
            put(Self::ARRAY, 'a');
        }
        put(Self::NEW, 'n');
        put(Self::OVERWRITTEN, 'o');
        put(Self::TYPE_CHANGED, 'c');
        put(Self::KEYSPACE, 'K');
        put(Self::KEYEVENT, 'E');
        put(Self::KEY_MISS, 'm');
        put(Self::SUBKEYSPACE, 'S');
        put(Self::SUBKEYEVENT, 'T');
        put(Self::SUBKEYSPACEITEM, 'I');
        put(Self::SUBKEYSPACEEVENT, 'V');
        f.write_str(&out)
    }
}

/// Takes each event, of a class, on a key in a database, and publishes
/// it if its class is turned on: what the server installs, so the store
/// needs nothing of pub/sub or of the settings.
pub type Sink = Rc<dyn Fn(Classes, &str, &[u8], usize)>;

/// What a change means to the clients that cache keys, as Redis tells
/// its tracking table: what the server installs with
/// [`Databases::set_tracking_sink`](super::Databases::set_tracking_sink).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invalidation<'a> {
    /// A write changed the key, as Redis' `signalModifiedKey` reports it.
    Written(&'a [u8]),
    /// The key expired or was evicted: dropped by the server, not by the
    /// command running, so a client that caused it hears of it before
    /// its reply.
    Dropped(&'a [u8]),
    /// A database was emptied, as Redis' `signalFlushedDb` reports it:
    /// every key any client caches goes.
    Flushed,
}

/// Takes each [`Invalidation`].
pub type TrackingSink = Rc<dyn Fn(Invalidation<'_>)>;

/// Where the events of every database of a server go.
#[derive(Default)]
pub(super) struct Notifier {
    sink: RefCell<Option<Sink>>,
    tracking: RefCell<Option<TrackingSink>>,
}

impl Notifier {
    pub(super) fn set_sink(&self, sink: Sink) {
        *self.sink.borrow_mut() = Some(sink);
    }

    pub(super) fn set_tracking_sink(&self, sink: TrackingSink) {
        *self.tracking.borrow_mut() = Some(sink);
    }

    /// Tell the tracking sink, if one is set, of `change`.
    pub(super) fn invalidate(&self, change: Invalidation<'_>) {
        if let Some(sink) = self.tracking.borrow().as_ref() {
            sink(change);
        }
    }
}

/// The channels and messages that `event` on `key` in database `db`, of
/// class `class`, is published as with `classes` turned on, as Redis'
/// `notifyKeyspaceEventImpl`: none unless `class` is on, then to the
/// keyspace channel if `K` is, and to the keyevent channel if `E` is.
pub fn messages<'a>(
    classes: Classes,
    class: Classes,
    event: &'a str,
    key: &'a [u8],
    db: usize,
) -> impl Iterator<Item = (Vec<u8>, &'a [u8])> {
    let on = classes.intersects(class);
    let keyspace = (on && classes.contains(Classes::KEYSPACE)).then(|| {
        let channel = [format!("__keyspace@{db}__:").as_bytes(), key].concat();
        (channel, event.as_bytes())
    });
    let keyevent = (on && classes.contains(Classes::KEYEVENT))
        .then(|| (format!("__keyevent@{db}__:{event}").into_bytes(), key));
    keyspace.into_iter().chain(keyevent)
}

impl Store {
    /// Report `event` on `key`, of class `class`, as Redis'
    /// `notifyKeyspaceEvent`. The one place events leave the store.
    pub fn notify(&self, class: Classes, event: &str, key: &[u8]) {
        if let Some(sink) = self.shared.notifier.sink.borrow().as_ref() {
            sink(class, event, key, self.index());
        }
    }

    /// A read that found no `key`, as Redis' `lookupKeyRead` reports one.
    pub fn notify_miss(&self, key: &[u8]) {
        self.notify(Classes::KEY_MISS, "keymiss", key);
    }

    /// A write that stored a value of type `new` at `key`, which held a
    /// value of type `old`, if any, as Redis' `setKey` and `dbAdd` report
    /// it: `new` for a key that was missing, and otherwise `overwritten`,
    /// then `type_changed` if the type differs. The command's own event
    /// follows.
    pub fn notify_stored(&self, key: &[u8], old: Option<&str>, new: &str) {
        match old {
            None => self.notify(Classes::NEW, "new", key),
            Some(old) => self.notify_overwritten(key, old, new),
        }
    }

    /// `overwritten`, then `type_changed` if `new` is another type than
    /// `old`, as `RENAME`, `COPY` and `RESTORE` report a key they replaced
    /// after their own events.
    pub fn notify_overwritten(&self, key: &[u8], old: &str, new: &str) {
        self.notify(Classes::OVERWRITTEN, "overwritten", key);
        if old != new {
            self.notify(Classes::TYPE_CHANGED, "type_changed", key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn normalised(value: &str) -> Option<String> {
        Classes::parse(value.as_bytes()).map(|classes| classes.to_string())
    }

    #[test]
    fn classes_parse_and_show_as_redis_does() {
        for (value, shown) in [
            ("", ""),
            ("A", "A"),
            ("KEA", "AKE"),
            ("AA", "A"),
            ("Ab", "A"),
            ("gx", "gx"),
            ("$lshzxeg", "g$lshzxe"),
            ("nocKEm", "nocKEm"),
            ("Ag$lshzxeKEtmdnocaSTIV", "AnocKEmSTIV"),
            ("g$lshzxetdba", "A"),
            ("Kx\0junk", "xK"),
        ] {
            assert_eq!(normalised(value).as_deref(), Some(shown), "{value:?}");
        }
        for bad in ["r", "KEq", " ", "k"] {
            assert_eq!(normalised(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn events_go_to_the_channels_their_classes_turn_on() {
        let sent = |classes: &[u8], class, event, key| {
            let classes = Classes::parse(classes).unwrap();
            messages(classes, class, event, key, 3)
                .map(|(channel, message)| {
                    format!("{} {}", channel.escape_ascii(), message.escape_ascii())
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            sent(b"", Classes::GENERIC, "del", b"k"),
            Vec::<String>::new()
        );
        assert_eq!(
            sent(b"KE$", Classes::GENERIC, "del", b"k"),
            Vec::<String>::new()
        );
        assert_eq!(
            sent(b"g", Classes::GENERIC, "del", b"k"),
            Vec::<String>::new()
        );
        assert_eq!(
            sent(b"Kg", Classes::GENERIC, "del", b"k"),
            ["__keyspace@3__:k del"]
        );
        assert_eq!(
            sent(b"KEA", Classes::STRING, "set", b"k"),
            ["__keyspace@3__:k set", "__keyevent@3__:set k"]
        );
        assert_eq!(
            sent(b"Em", Classes::KEY_MISS, "keymiss", b"k"),
            ["__keyevent@3__:keymiss k"]
        );
    }

    #[test]
    fn the_store_hands_each_event_to_the_sink() {
        let store = Store::default();
        let sent = Rc::new(RefCell::new(Vec::new()));
        let log = Rc::clone(&sent);
        store.notify(Classes::GENERIC, "del", b"before");
        store.shared.notifier.set_sink(Rc::new(
            move |class: Classes, event: &str, key: &[u8], db: usize| {
                log.borrow_mut()
                    .push((class, event.to_owned(), key.to_owned(), db));
            },
        ));
        store.notify(Classes::GENERIC, "del", b"k");
        assert_eq!(
            *sent.borrow(),
            [(Classes::GENERIC, "del".to_owned(), b"k".to_vec(), 0)]
        );
    }
}
