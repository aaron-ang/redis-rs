use std::{cell::RefCell, collections::HashMap, path::PathBuf, rc::Rc, time::Duration};

use ahash::RandomState;

use crate::data::Databases;
use crate::network::{
    AofWriter, Clients, InputLimits, Latency, Persistence, PubSub, ReplicationHub, Rewrites, Role,
    Shutdown, SlowLog,
};

pub(crate) const DEFAULT_DBFILE: &str = "dump.rdb";
const DEFAULT_APPENDDIRNAME: &str = "appendonlydir";
const DEFAULT_APPENDFILENAME: &str = "appendonly.aof";
const DEFAULT_APPENDFSYNC: &str = "everysec";
/// Redis' default `auto-aof-rewrite-percentage`.
pub const DEFAULT_AUTO_AOF_REWRITE_PERCENTAGE: u32 = 100;
/// Redis' default `auto-aof-rewrite-min-size`: 64 MiB.
pub const DEFAULT_AUTO_AOF_REWRITE_MIN_SIZE: u64 = 64 * 1024 * 1024;
/// As Redis' `shutdown-timeout` default.
const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// Flag names by index; index i uses bit (1 << i). Index 0 reserved (empty).
const FLAG_NAMES: &[&str] = &["", "nopass"];

#[derive(Clone, Copy, Default)]
pub struct AclFlags(u8);

impl AclFlags {
    pub fn nopass() -> Self {
        let i = FLAG_NAMES.iter().position(|&n| n == "nopass").unwrap();
        AclFlags(1 << i)
    }

    #[must_use]
    pub fn contains(self, name: &str) -> bool {
        FLAG_NAMES
            .iter()
            .position(|&n| n == name)
            .is_some_and(|i| self.0 & (1 << i) != 0)
    }

    pub fn set(&mut self, name: &str, on: bool) {
        if let Some(i) = FLAG_NAMES.iter().position(|&n| n == name) {
            let bit = 1 << i;
            if on {
                self.0 |= bit;
            } else {
                self.0 &= !bit;
            }
        }
    }

    pub fn names(self) -> impl Iterator<Item = &'static str> {
        let bits = self.0;
        (1..FLAG_NAMES.len())
            .filter(move |&i| bits & (1 << i) != 0)
            .map(|i| FLAG_NAMES[i])
    }
}

#[derive(Clone, Default)]
pub struct AclUser {
    pub flags: AclFlags,
    pub passwords: Vec<String>,
}

#[derive(Default)]
pub struct AofOptions {
    pub appendonly: Option<bool>,
    pub appenddirname: Option<String>,
    pub appendfilename: Option<String>,
    pub appendfsync: Option<String>,
}

#[derive(Clone)]
pub struct Config {
    pub port: u16,
    pub dir: PathBuf,
    pub dbfilename: String,
    pub appendonly: bool,
    pub appenddirname: String,
    pub appendfilename: String,
    pub appendfsync: String,
    /// The leader to follow from startup, as `<host> <port>`.
    pub replicaof: Option<String>,
    /// Whether the server is a leader or a replica now, which `REPLICAOF`
    /// changes.
    pub role: Rc<Role>,
    /// The numbered databases; a client reaches the one it selected
    /// through `StoreCommands::store`.
    pub dbs: Rc<Databases>,
    pub replication: Rc<ReplicationHub>,
    pub pubsub: Rc<PubSub>,
    /// The connected clients, and the client pause.
    pub clients: Rc<Clients>,
    pub acl_users: Rc<RefCell<HashMap<String, AclUser, RandomState>>>,
    pub aof: Option<Rc<AofWriter>>,
    /// The state of AOF rewrites, with the AOF on or off.
    pub aof_rewrites: Rc<Rewrites>,
    /// How much the AOF must grow since the last rewrite, in percent, for
    /// another to start, or 0 never to: `auto-aof-rewrite-percentage`.
    pub auto_aof_rewrite_percentage: u32,
    /// The size the AOF must pass for that: `auto-aof-rewrite-min-size`.
    pub auto_aof_rewrite_min_size: u64,
    pub input_limits: InputLimits,
    pub slowlog: Rc<SlowLog>,
    pub latency: Rc<Latency>,
    /// The RDB saves, and their state.
    pub persistence: Rc<Persistence>,
    /// A `SHUTDOWN` in progress.
    pub shutdown: Rc<Shutdown>,
    /// How long a `SHUTDOWN` waits for lagging replicas: Redis'
    /// `shutdown-timeout`. Zero does not wait.
    pub shutdown_timeout: Duration,
}

impl Config {
    #[must_use]
    pub fn new(
        port: u16,
        dir: Option<PathBuf>,
        dbfilename: Option<String>,
        aof: AofOptions,
        dbs: Rc<Databases>,
        replicaof: Option<String>,
    ) -> Self {
        let mut acl_users = HashMap::default();
        acl_users.insert(
            "default".to_string(),
            AclUser {
                flags: AclFlags::nopass(),
                passwords: vec![],
            },
        );
        Config {
            port,
            dir: dir.unwrap_or_else(default_dir),
            dbfilename: dbfilename.unwrap_or_else(|| DEFAULT_DBFILE.to_string()),
            appendonly: aof.appendonly.unwrap_or(false),
            appenddirname: aof
                .appenddirname
                .unwrap_or_else(|| DEFAULT_APPENDDIRNAME.to_string()),
            appendfilename: aof
                .appendfilename
                .unwrap_or_else(|| DEFAULT_APPENDFILENAME.to_string()),
            appendfsync: aof
                .appendfsync
                .unwrap_or_else(|| DEFAULT_APPENDFSYNC.to_string()),
            dbs,
            replicaof,
            role: Rc::default(),
            replication: Rc::default(),
            pubsub: Rc::default(),
            clients: Rc::default(),
            acl_users: Rc::new(RefCell::new(acl_users)),
            aof: None,
            aof_rewrites: Rc::default(),
            auto_aof_rewrite_percentage: DEFAULT_AUTO_AOF_REWRITE_PERCENTAGE,
            auto_aof_rewrite_min_size: DEFAULT_AUTO_AOF_REWRITE_MIN_SIZE,
            input_limits: InputLimits::default(),
            slowlog: Rc::default(),
            latency: Rc::default(),
            persistence: Rc::default(),
            shutdown: Rc::default(),
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
        }
    }
}

/// Where the RDB file is without `--dir`, as Redis' `dir` default: the
/// working directory.
pub(crate) fn default_dir() -> PathBuf {
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}
