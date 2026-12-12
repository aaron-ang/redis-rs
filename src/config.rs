mod live;
pub(crate) mod options;

use std::{collections::BTreeMap, fs, path::PathBuf, rc::Rc, sync::Arc, time::Instant};

use anyhow::{anyhow, bail, Result};

use crate::acl::{self, Acl, ConfiguredUser, User};
use crate::data::Databases;
use crate::network::{
    ActiveExpire, AppendFsync, AppendOnly, Backup, ClientClass, Clients, CommandStats, HotKeys,
    Latency, Loading, Maxmemory, NetStats, OutputLimit, Persistence, PubSub, ReplicationHub,
    Rewrites, Role, Shutdown, SlowLog, Tls, Tracker,
};

pub use live::{parse_save_rules, save_rules_text, DisklessLoad, Live, SaveRule};

pub(crate) const DEFAULT_DBFILE: &str = "dump.rdb";
const DEFAULT_APPENDDIRNAME: &str = "appendonlydir";
const DEFAULT_APPENDFILENAME: &str = "appendonly.aof";
/// Redis' default `backupdirname`.
const DEFAULT_BACKUPDIRNAME: &str = "backupdir";

/// Who may run a protected command, as Redis' `enable-debug-command` and
/// `enable-module-command` say.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ProtectedAction {
    /// No one, as by default.
    #[default]
    No,
    /// Every client.
    Yes,
    /// Clients on a Unix socket or the loopback address.
    Local,
}

impl ProtectedAction {
    /// The value as `CONFIG GET` shows it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            ProtectedAction::No => "no",
            ProtectedAction::Yes => "yes",
            ProtectedAction::Local => "local",
        }
    }

    /// Whether a client, `local` or not, may run the command, as Redis'
    /// `allowProtectedAction`.
    #[must_use]
    pub fn allows(self, local: bool) -> bool {
        match self {
            ProtectedAction::No => false,
            ProtectedAction::Yes => true,
            ProtectedAction::Local => local,
        }
    }
}

impl std::str::FromStr for ProtectedAction {
    type Err = String;

    /// `yes`, `no` or `local`, in any case, as Redis reads the option.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "no" => Ok(ProtectedAction::No),
            "yes" => Ok(ProtectedAction::Yes),
            "local" => Ok(ProtectedAction::Local),
            _ => Err(format!("expected 'yes', 'no' or 'local', got '{s}'")),
        }
    }
}

#[derive(Default)]
pub struct AofOptions {
    pub appendonly: Option<bool>,
    pub appenddirname: Option<String>,
    pub appendfilename: Option<String>,
    pub appendfsync: Option<AppendFsync>,
}

#[derive(Clone)]
pub struct Config {
    pub port: u16,
    /// The Unix socket to accept clients on too, as Redis'
    /// `unixsocket`, relative to `dir` unless absolute; empty for none.
    pub unixsocket: String,
    /// The permissions the Unix socket is given, as Redis'
    /// `unixsocketperm`; 0 leaves them as the umask makes them.
    pub unixsocketperm: u32,
    pub dir: PathBuf,
    pub dbfilename: String,
    pub appenddirname: String,
    pub appendfilename: String,
    /// The directory in `dir` that `BACKUP` pins its files in, as Redis'
    /// `backupdirname`.
    pub backupdirname: String,
    /// The `BACKUP` in progress or last made.
    pub backup: Rc<Backup>,
    /// The leader to follow from startup, as `<host> <port>`.
    pub replicaof: Option<String>,
    /// Whether the server is a leader or a replica now, which `REPLICAOF`
    /// changes.
    pub role: Rc<Role>,
    /// The active expire cycle's settings, state and stats.
    pub active_expire: Rc<ActiveExpire>,
    /// The numbered databases; a client reaches the one it selected
    /// through `StoreCommands::store`.
    pub dbs: Rc<Databases>,
    pub replication: Rc<ReplicationHub>,
    pub pubsub: Rc<PubSub>,
    /// The connected clients, and the client pause.
    pub clients: Rc<Clients>,
    /// The keys clients cache, and their invalidations.
    pub tracker: Rc<Tracker>,
    /// The ACL users, and the ACL log.
    pub(crate) acl: Rc<Acl>,
    /// The ACL file `ACL LOAD` and `ACL SAVE` use, and startup loads the
    /// users from, as Redis' `aclfile`: relative to `dir` unless
    /// absolute, as Redis, which moves to `dir`, opens it; empty for none.
    pub aclfile: String,
    /// The users declared at startup, as Redis' `user` directives.
    pub(crate) users: Vec<ConfiguredUser>,
    /// Whether the AOF is on, and its writer, which `CONFIG SET
    /// appendonly` and `BACKUP` change while the server runs.
    pub aof: Rc<AppendOnly>,
    /// The state of AOF rewrites, with the AOF on or off.
    pub aof_rewrites: Rc<Rewrites>,
    /// The settings `CONFIG SET` changes while the server runs, which
    /// every clone shares.
    pub live: Arc<Live>,
    pub slowlog: Rc<SlowLog>,
    pub latency: Rc<Latency>,
    /// `INFO commandstats`, and errors replied to the leader.
    pub commandstats: Rc<CommandStats>,
    /// The bytes read from and written to sockets, and the rates of those
    /// and of the commands run, for `INFO stats`.
    pub net: Rc<NetStats>,
    /// The RDB saves, and their state.
    pub persistence: Rc<Persistence>,
    /// A `SHUTDOWN` in progress, and how long one waits for replicas.
    pub shutdown: Rc<Shutdown>,
    /// Who may run `DEBUG`.
    pub enable_debug_command: ProtectedAction,
    /// Who may run `MODULE LOAD`, `LOADEX` and `UNLOAD`.
    pub enable_module_command: ProtectedAction,
    /// The `HOTKEYS` session, which every client shares.
    pub hotkeys: Rc<HotKeys>,
    /// Threads for socket I/O, counting the one that runs commands, as
    /// `--io-threads` asks: what the binary passes to `serve`.
    pub io_threads: usize,
    /// When the server was set up, for `INFO`'s uptime.
    pub started: Instant,
    /// The server's random ID for its run, as Redis' `run_id`.
    pub run_id: Rc<str>,
    /// `maxmemory` and eviction, apart from the policy, which the
    /// databases keep.
    pub maxmemory: Rc<Maxmemory>,
    /// The `tls-*` settings, the context they built, and the listener on
    /// `tls-port`.
    pub tls: Rc<Tls>,
    /// The dataset load under way, if any, as Redis' `server.loading`.
    pub loading: Rc<Loading>,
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
        let appendonly = AppendOnly::default();
        appendonly.set_enabled(aof.appendonly.unwrap_or(false));
        let live = Live::default();
        if let Some(policy) = aof.appendfsync {
            live.set_appendfsync(policy);
        }
        let live = Arc::new(live);
        let clients: Rc<Clients> = Rc::default();
        Config {
            port,
            unixsocket: String::new(),
            unixsocketperm: 0,
            dir: dir.unwrap_or_else(default_dir),
            dbfilename: dbfilename.unwrap_or_else(|| DEFAULT_DBFILE.to_string()),
            appenddirname: aof
                .appenddirname
                .unwrap_or_else(|| DEFAULT_APPENDDIRNAME.to_string()),
            appendfilename: aof
                .appendfilename
                .unwrap_or_else(|| DEFAULT_APPENDFILENAME.to_string()),
            backupdirname: DEFAULT_BACKUPDIRNAME.to_string(),
            backup: Rc::default(),
            active_expire: Rc::default(),
            dbs,
            replicaof,
            role: Rc::default(),
            replication: Rc::default(),
            pubsub: Rc::new(PubSub::new(Arc::clone(&live))),
            tracker: Rc::new(Tracker::new(Rc::clone(&clients))),
            clients,
            acl: Rc::default(),
            aclfile: String::new(),
            users: Vec::new(),
            aof: Rc::new(appendonly),
            aof_rewrites: Rc::default(),
            live,
            slowlog: Rc::default(),
            latency: Rc::default(),
            commandstats: Rc::default(),
            net: Rc::default(),
            persistence: Rc::default(),
            shutdown: Rc::default(),
            enable_debug_command: ProtectedAction::default(),
            enable_module_command: ProtectedAction::default(),
            hotkeys: Rc::default(),
            io_threads: 1,
            started: Instant::now(),
            run_id: crate::network::random_hex_id().into(),
            maxmemory: Rc::default(),
            tls: Rc::default(),
            loading: Rc::default(),
        }
    }

    /// Load the ACL users declared at startup, or those of the ACL file,
    /// as Redis' `ACLLoadUsersAtStartup`.
    ///
    /// # Errors
    /// Redis' reason to exit: users declared both ways, a rule refused,
    /// or an ACL file that cannot be read or has errors.
    pub fn load_acl(&self) -> Result<()> {
        if !self.aclfile.is_empty() && !self.users.is_empty() {
            bail!(
                "Configuring Redis with users defined in redis.conf and at the same setting an \
                 ACL file path is invalid. This setup is very likely to lead to configuration \
                 errors and security holes, please define either an ACL file or declare users \
                 directly in your redis.conf, but not both."
            )
        }
        self.acl
            .load_configured(&self.users)
            .map_err(|e| anyhow!("{e}\nCritical error while loading ACLs. Exiting."))?;
        if !self.aclfile.is_empty() {
            let users = self
                .read_acl_file()
                .map_err(|e| anyhow!("Aborting Redis startup because of ACL errors: {e}"))?;
            self.acl.replace_all(users);
        }
        Ok(())
    }

    /// Where the ACL file is.
    pub(crate) fn aclfile_path(&self) -> PathBuf {
        self.dir.join(&self.aclfile)
    }

    /// The users the ACL file declares, as Redis' `ACLLoadFromFile`.
    ///
    /// # Errors
    /// Redis' errors, on one line, if the file cannot be read or has any.
    pub(crate) fn read_acl_file(&self) -> Result<BTreeMap<String, User>, String> {
        let text = fs::read(self.aclfile_path()).map_err(|e| {
            format!(
                "Error loading ACLs, opening file '{}': {}",
                self.aclfile,
                crate::network::strerror(&e)
            )
        })?;
        acl::parse_acl_file(&text, &self.aclfile)
    }

    /// Set each class's output limits in `limits`, in order, so a later
    /// one for the same class wins: `client-output-buffer-limit`.
    pub fn set_output_limits(&self, limits: &[(ClientClass, OutputLimit)]) {
        self.store_output_limits(limits);
        // As Redis' `clientsCron` checks every client against the new
        // limits, idle ones included.
        self.pubsub.check_limits();
    }

    /// Keep `limits`, as [`Config::set_output_limits`] does, but without
    /// checking any client against them, as `CONFIG SET` does once every
    /// value of it is applied, so one that fails disconnects none.
    pub fn store_output_limits(&self, limits: &[(ClientClass, OutputLimit)]) {
        for &(class, limit) in limits {
            self.live.set_output_limit(class, limit);
            if class == ClientClass::Replica {
                self.replication.set_replica_output_limit(limit);
            }
        }
    }
}

/// Where the RDB file is without `--dir`, as Redis' `dir` default: the
/// working directory.
pub(crate) fn default_dir() -> PathBuf {
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}
