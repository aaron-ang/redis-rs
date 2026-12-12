mod acl;
pub mod alloc;
mod commands;
mod config;
mod data;
mod fpconv;
mod geo;
mod long_double;
mod network;
mod pattern;
mod types;

pub use config::{AofOptions, Config, Live, ProtectedAction};
pub use data::{Databases, ExpiryMode, Store, XReadLimits, DEFAULT_DATABASES};
pub use network::replication_decide;
pub use network::{
    command_runtime, load_at_startup, serve, shut_down_on_signals, start_following, AofReplayer,
    AofSink, AofWriter, AppendFsync, AuthClients, InputLimits, PubSub, ReplicaType, ReplicationHub,
    Request, Role, Server,
};

/// Internals the CodSpeed benchmarks in `benches/` measure, which are not
/// otherwise public. Not a stable API.
#[doc(hidden)]
pub mod bench {
    pub use crate::data::{lzf_compress, lzf_decompress};
    pub use crate::fpconv::d2string;
    pub use crate::network::reply::Reply;
    pub use crate::network::request::RequestParser;
    pub use crate::network::resp::{Proto, Value};
}
