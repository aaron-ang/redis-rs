//! `INFO`: the sections Redis 8.12 gives, chosen as it chooses them, each
//! a `# Title` line and its `name:value` fields, a blank line between
//! sections. Each section has a builder here, or beside the state it
//! reports on, which writes its fields in Redis' order into an [`Info`].

use std::{
    fmt::{Display, Write as _},
    sync::atomic::Ordering,
    time::{SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;

use super::io_threads;
use super::{
    active_expire,
    clients::{flag, Blocked, ClientType, REDIS_VERSION},
    maxmemory, memory, rewrite,
    role::{LeaderLink, LinkState},
};
use crate::config::Config;

/// The sections this server gives, in the order Redis gives them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Section {
    Server,
    Clients,
    Memory,
    Persistence,
    Stats,
    Replication,
    Cpu,
    Commandstats,
    Errorstats,
    Keyspace,
}

impl Section {
    const ALL: [Section; 10] = [
        Section::Server,
        Section::Clients,
        Section::Memory,
        Section::Persistence,
        Section::Stats,
        Section::Replication,
        Section::Cpu,
        Section::Commandstats,
        Section::Errorstats,
        Section::Keyspace,
    ];

    /// The name `INFO` takes, in any case.
    fn name(self) -> &'static str {
        match self {
            Section::Server => "server",
            Section::Clients => "clients",
            Section::Memory => "memory",
            Section::Persistence => "persistence",
            Section::Stats => "stats",
            Section::Replication => "replication",
            Section::Cpu => "cpu",
            Section::Commandstats => "commandstats",
            Section::Errorstats => "errorstats",
            Section::Keyspace => "keyspace",
        }
    }

    /// The title of its header.
    fn title(self) -> &'static str {
        match self {
            Section::Server => "Server",
            Section::Clients => "Clients",
            Section::Memory => "Memory",
            Section::Persistence => "Persistence",
            Section::Stats => "Stats",
            Section::Replication => "Replication",
            Section::Cpu => "CPU",
            Section::Commandstats => "Commandstats",
            Section::Errorstats => "Errorstats",
            Section::Keyspace => "Keyspace",
        }
    }

    fn bit(self) -> u16 {
        1 << self as u16
    }
}

/// The sections an `INFO` asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Sections(u16);

impl Sections {
    /// The sections named in `args`, as Redis' `genInfoSectionDict` reads
    /// them: without regard to case, each once however often named, and
    /// none for a name it does not know. `all` and `everything` give every
    /// section this server has; `default`, as no arguments, all but
    /// `commandstats`, which Redis leaves out of its default ones.
    pub(super) fn parse(args: &[Bytes]) -> Self {
        if args.is_empty() {
            return Self::default_ones();
        }
        let mut sections = Sections(0);
        for arg in args {
            let is = |name: &str| arg.eq_ignore_ascii_case(name.as_bytes());
            if is("all") || is("everything") {
                return Self::every();
            }
            if is("default") {
                sections.0 |= Self::default_ones().0;
                continue;
            }
            if let Some(section) = Section::ALL.into_iter().find(|s| is(s.name())) {
                sections.0 |= section.bit();
            }
        }
        sections
    }

    fn every() -> Self {
        Sections(Section::ALL.iter().fold(0, |bits, s| bits | s.bit()))
    }

    fn default_ones() -> Self {
        Sections(Self::every().0 & !Section::Commandstats.bit())
    }

    pub(super) fn contains(self, section: Section) -> bool {
        self.0 & section.bit() != 0
    }

    /// The sections asked for, in Redis' order.
    pub(super) fn iter(self) -> impl Iterator<Item = Section> {
        Section::ALL.into_iter().filter(move |&s| self.contains(s))
    }
}

/// An `INFO` reply being written.
#[derive(Default)]
pub(super) struct Info {
    text: String,
}

impl Info {
    /// Start the section titled `title`, after a blank line unless it is
    /// the first.
    pub(super) fn section(&mut self, title: &str) {
        if !self.text.is_empty() {
            self.text.push_str("\r\n");
        }
        let _ = write!(self.text, "# {title}\r\n");
    }

    /// Add the field `name` with `value`.
    pub(super) fn field(&mut self, name: &str, value: impl Display) {
        let _ = write!(self.text, "{name}:{value}\r\n");
    }

    pub(super) fn into_string(self) -> String {
        self.text
    }
}

/// `value` as C's `%.2f` writes it, `nan` and `inf` included, for the
/// ratios and percentages `INFO` gives.
pub(super) fn fixed2(value: f32) -> String {
    if value.is_nan() {
        "nan".to_owned()
    } else {
        format!("{value:.2}")
    }
}

/// Write `section` into `info`, but for the keyspace, whose key counts the
/// caller gathers, as they may have to wait for the AOF.
pub(super) fn write_section(config: &Config, section: Section, info: &mut Info) {
    info.section(section.title());
    match section {
        Section::Server => server(config, info),
        Section::Clients => clients(config, info),
        Section::Memory => memory::info(config, info),
        Section::Persistence => persistence(config, info),
        Section::Stats => stats(config, info),
        Section::Replication => replication(config, info),
        Section::Cpu => cpu(info),
        Section::Commandstats => config.commandstats.info(info),
        Section::Errorstats => config.commandstats.errors_info(info),
        Section::Keyspace => keyspace(config, info),
    }
}

fn server(config: &Config, info: &mut Info) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let uptime = config.started.elapsed().as_secs();
    info.field("redis_version", REDIS_VERSION);
    info.field("redis_git_sha1", "00000000");
    info.field("redis_git_dirty", 0);
    info.field("redis_mode", "standalone");
    info.field("os", os());
    info.field("arch_bits", usize::BITS);
    info.field("process_id", std::process::id());
    info.field("process_supervised", "no");
    info.field("run_id", &config.run_id);
    info.field("tcp_port", config.port);
    info.field("server_time_usec", now.as_micros());
    info.field("uptime_in_seconds", uptime);
    info.field("uptime_in_days", uptime / 86_400);
    // As Redis' default, at which the server's cron runs.
    info.field("hz", 10);
    info.field("configured_hz", 10);
    let executable = std::env::current_exe().unwrap_or_default();
    info.field("executable", executable.display());
    info.field("config_file", "");
    info.field("io_threads_active", u8::from(config.io_threads > 1));
    // As Redis' listeners, by their index in its connection types: TCP,
    // bound to the loopback address here, then TLS, then Unix.
    info.field(
        "listener0",
        format!("name=tcp,bind=127.0.0.1,port={}", config.port),
    );
    if let Some(tls) = config.tls.listener_info() {
        info.field("listener1", tls);
    }
    if !config.unixsocket.is_empty() {
        info.field("listener2", format!("name=unix,bind={}", config.unixsocket));
    }
}

/// The system, as Redis' `os` field gives it from `uname`.
fn os() -> String {
    // SAFETY: `uname` fills the zeroed struct with NUL-terminated strings.
    let name = unsafe {
        let mut name: libc::utsname = std::mem::zeroed();
        if libc::uname(&raw mut name) != 0 {
            return std::env::consts::OS.to_owned();
        }
        name
    };
    let text = |field: &[libc::c_char]| {
        // SAFETY: as above, each field ends in a NUL.
        unsafe { std::ffi::CStr::from_ptr(field.as_ptr()) }
            .to_string_lossy()
            .into_owned()
    };
    format!(
        "{} {} {}",
        text(&name.sysname),
        text(&name.release),
        text(&name.machine)
    )
}

fn clients(config: &Config, info: &mut Info) {
    let (mut connected, mut blocked, mut pubsub, mut watching) = (0, 0, 0, 0);
    for client in config.clients.all() {
        // As Redis, which counts its replicas apart.
        if client.client_type() != ClientType::Replica {
            connected += 1;
        }
        // As Redis' count, less the clients a pause holds.
        if matches!(client.blocked(), Some(Blocked::Command | Blocked::Shutdown)) {
            blocked += 1;
        }
        if client.has(flag::PUBSUB) {
            pubsub += 1;
        }
        if client.watched() > 0 {
            watching += 1;
        }
    }
    info.field("connected_clients", connected);
    // Redis' count of cluster bus connections, which is none without
    // cluster mode, as here.
    info.field("cluster_connections", 0);
    info.field("maxclients", config.live.maxclients());
    info.field("blocked_clients", blocked);
    info.field("tracking_clients", config.tracker.clients());
    info.field("pubsub_clients", pubsub);
    info.field("watching_clients", watching);
}

fn persistence(config: &Config, info: &mut Info) {
    config.loading.info_state(info);
    config.persistence.info(&config.dbs, info);
    info.field("rdb_saves", config.replication.rdb_saves());
    rewrite::info(config, info);
    // As Redis, after the AOF's fields.
    config.loading.info_progress(info);
}

fn stats(config: &Config, info: &mut Info) {
    let clients = &config.clients;
    info.field("total_connections_received", clients.connections());
    info.field("total_commands_processed", clients.commands_processed());
    info.field("instantaneous_ops_per_sec", config.net.ops_per_sec());
    let net = config.net.totals();
    info.field("total_net_input_bytes", net.input);
    info.field("total_net_output_bytes", net.output);
    info.field("total_net_repl_input_bytes", net.repl_input);
    info.field("total_net_repl_output_bytes", net.repl_output);
    // As Redis, which divides each rate as a `float`.
    #[allow(clippy::cast_precision_loss)]
    let [input, output, repl_input, repl_output] =
        config.net.rates().map(|rate| fixed2(rate as f32 / 1024.0));
    info.field("instantaneous_input_kbps", input);
    info.field("instantaneous_output_kbps", output);
    info.field("instantaneous_input_repl_kbps", repl_input);
    info.field("instantaneous_output_repl_kbps", repl_output);
    info.field("rejected_connections", clients.rejected());
    // Redis' expiry statistics come after the sync fields this server does
    // not track, and before `pubsub_channels`.
    active_expire::info(config, info);
    maxmemory::info_stats(config, info);
    info.field("pubsub_channels", config.pubsub.channels());
    // Redis' comes after pubsub, fork and `MIGRATE` socket fields this
    // server does not track.
    info.field(
        "slave_expires_tracked_keys",
        config.dbs.replica_keys_tracked(),
    );
    // Redis' come after fields this server does not track, as do the ACL
    // fields after them.
    let tracker = &config.tracker;
    info.field("tracking_total_keys", tracker.total_keys());
    info.field("tracking_total_items", tracker.total_items());
    info.field("tracking_total_prefixes", tracker.total_prefixes());
    info.field(
        "unexpected_error_replies",
        config.commandstats.unexpected_errors(),
    );
    info.field("total_error_replies", config.commandstats.total_errors());
    // Redis' come after fields this server does not track.
    config.commandstats.slowlog_info(info);
    for (name, count) in config.acl.info_fields() {
        info.field(name, count);
    }
}

/// The progress of the snapshot a replica receives, as Redis reports it
/// while its link is in `REPL_STATE_TRANSFER`: a length of -1 until the
/// leader sends it.
fn transfer(link: &LeaderLink, info: &mut Info) {
    let (size, read) = link.transfer();
    let size = size.map_or(-1, |size| i64::try_from(size).unwrap_or(i64::MAX));
    let read = i64::try_from(read).unwrap_or(i64::MAX);
    // As Redis divides by -1 too, which makes `-0.00` before any byte.
    #[allow(clippy::cast_precision_loss)]
    let perc = if size == 0 {
        0.0
    } else {
        read as f64 / size as f64 * 100.0
    };
    let heard = link.heard.load(Ordering::Relaxed);
    info.field("master_sync_total_bytes", size);
    info.field("master_sync_read_bytes", read);
    info.field("master_sync_left_bytes", size - read);
    info.field("master_sync_perc", format!("{perc:.2}"));
    info.field(
        "master_sync_last_io_seconds_ago",
        io_threads::clock().saturating_sub(heard) / 1_000_000_000,
    );
}

fn replication(config: &Config, info: &mut Info) {
    let role = &config.role;
    let hub = &config.replication;
    info.field("role", role.kind());
    // Like Redis, a replica reports right after its role whether its link
    // to the leader is up.
    if let (Some((host, port)), Some(link)) = (role.leader(), role.link()) {
        info.field("master_host", host);
        info.field("master_port", port);
        // As in Redis, how long ago bytes last came from the leader, which
        // its pings keep from growing much past its
        // `repl-ping-replica-period` on an idle link.
        if link.up.get() {
            let heard = link.heard.load(Ordering::Relaxed);
            info.field("master_link_status", "up");
            info.field(
                "master_last_io_seconds_ago",
                io_threads::clock().saturating_sub(heard) / 1_000_000_000,
            );
        } else {
            info.field("master_link_status", "down");
            info.field("master_last_io_seconds_ago", -1);
        }
        info.field(
            "master_sync_in_progress",
            u8::from(link.state.get() == LinkState::Sync),
        );
        // As Redis' master client's `read_reploff` and `reploff`: the
        // offsets read and applied while the synced link is open, both the
        // applied one while the next link may continue from it, as Redis'
        // cached master's, and 1 otherwise. The applied offset stays before
        // a block until its `EXEC`, and before a request a pause holds.
        let applied = u64::try_from(hub.offset()).unwrap_or(u64::MAX);
        let (read, applied) = match link.read_offset() {
            Some(read) => (read, applied),
            None if role.psync_replid().is_some() => (applied, applied),
            None => (1, 1),
        };
        info.field("slave_read_repl_offset", read);
        info.field("slave_repl_offset", applied);
        // Redis' buffer for the stream while a snapshot comes over its
        // own connection, which this server's syncs never use.
        info.field("replica_full_sync_buffer_size", 0);
        info.field("replica_full_sync_buffer_peak", 0);
        let (current, total) = link.attempts();
        info.field("master_current_sync_attempts", current);
        info.field("master_total_sync_attempts", total);
        if link.state.get() == LinkState::Sync {
            transfer(&link, info);
        }
        // Read once, so the total below counts the same seconds.
        let down_for = link.down_for();
        if link.up.get() {
            info.field("master_link_up_since_seconds", link.up_for().unwrap_or(-1));
            // The link runs on the command thread, as `CLIENT LIST`
            // shows with its `io-thread=0`.
            info.field("master_client_io_thread", 0);
        } else {
            info.field("master_link_down_since_seconds", down_for.unwrap_or(-1));
        }
        // As Redis' `total_disconnect_time_sec`: the disconnections ended,
        // and the current one since the synced link went down.
        let disconnected = link.disconnected_before() + down_for.unwrap_or(0);
        info.field("total_disconnect_time_sec", disconnected);
        // What Sentinel reads to choose a replica to promote.
        let live = &config.live;
        info.field("slave_priority", live.replica_priority());
        info.field("slave_read_only", u8::from(live.replica_read_only()));
        info.field("replica_announced", u8::from(live.replica_announced()));
    }
    info.field("connected_slaves", hub.num_replicas());
    info.field("master_failover_state", role.failover.state());
    // On a replica, the ID and offset of the leader's stream it has
    // applied, which its own replicas share.
    info.field("master_replid", hub.replid());
    // As Redis' `master_replid2` and `second_repl_offset` before the ID
    // ever changed.
    let (replid2, second_offset) = match hub.previous_replid() {
        Some((id, end)) => (id, end.to_string()),
        None => ("0".repeat(40), "-1".to_owned()),
    };
    info.field("master_replid2", replid2);
    info.field("master_repl_offset", hub.offset());
    info.field("second_repl_offset", second_offset);
    let backlog = hub.backlog_status();
    info.field("repl_backlog_active", u8::from(backlog.active));
    info.field("repl_backlog_size", backlog.size);
    info.field("repl_backlog_first_byte_offset", backlog.first_byte_offset);
    info.field("repl_backlog_histlen", backlog.histlen);
}

/// The CPU time used, as Redis' `%ld.%06ld` seconds.
fn cpu(info: &mut Info) {
    fn usage(who: libc::c_int) -> Option<libc::rusage> {
        // SAFETY: `getrusage` fills the zeroed struct.
        unsafe {
            let mut usage: libc::rusage = std::mem::zeroed();
            (libc::getrusage(who, &raw mut usage) == 0).then_some(usage)
        }
    }
    fn seconds(time: libc::timeval) -> String {
        format!("{}.{:06}", time.tv_sec, time.tv_usec)
    }
    let mut who = vec![
        ("", libc::RUSAGE_SELF),
        ("_children", libc::RUSAGE_CHILDREN),
    ];
    // The thread that runs commands, which answers `INFO`.
    #[cfg(target_os = "linux")]
    who.push(("_main_thread", libc::RUSAGE_THREAD));
    for (suffix, who) in who {
        let Some(usage) = usage(who) else { continue };
        info.field(&format!("used_cpu_sys{suffix}"), seconds(usage.ru_stime));
        info.field(&format!("used_cpu_user{suffix}"), seconds(usage.ru_utime));
    }
}

/// A line for each database that holds keys, with the average TTL the
/// active expire cycle keeps. Field expiries are not tracked.
fn keyspace(config: &Config, info: &mut Info) {
    for (db, keys, expires) in config.dbs.keyspace() {
        let avg_ttl = config.dbs.db(db).avg_ttl();
        info.field(
            &format!("db{db}"),
            format_args!("keys={keys},expires={expires},avg_ttl={avg_ttl},subexpiry=0"),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Vec<Section> {
        let args: Vec<Bytes> = args.iter().map(|a| Bytes::from(a.to_string())).collect();
        Sections::parse(&args).iter().collect()
    }

    #[test]
    fn parses_sections_as_redis_does() {
        let defaults: Vec<Section> = Section::ALL
            .into_iter()
            .filter(|&s| s != Section::Commandstats)
            .collect();
        assert_eq!(parse(&[]), defaults);
        assert_eq!(parse(&["Default"]), defaults);
        assert_eq!(parse(&["commandstats", "default"]), Section::ALL);
        for every in ["all", "EVERYTHING"] {
            assert_eq!(parse(&[every]), Section::ALL);
            assert_eq!(parse(&["cpu", every]), Section::ALL);
        }
        assert_eq!(
            parse(&["keyspace", "CPU", "server", "cpu"]),
            [Section::Server, Section::Cpu, Section::Keyspace]
        );
        assert_eq!(parse(&["nosuch"]), []);
        assert_eq!(parse(&["nosuch", "stats"]), [Section::Stats]);
    }

    #[test]
    fn lays_out_sections_as_redis_does() {
        let mut info = Info::default();
        info.section("Server");
        info.field("a", 1);
        info.section("Keyspace");
        info.section("CPU");
        info.field("b", "x");
        assert_eq!(
            info.into_string(),
            "# Server\r\na:1\r\n\r\n# Keyspace\r\n\r\n# CPU\r\nb:x\r\n"
        );
    }

    #[test]
    fn writes_ratios_as_c_does() {
        assert_eq!(fixed2(1.0 / 3.0), "0.33");
        assert_eq!(fixed2(f32::INFINITY), "inf");
        assert_eq!(fixed2(f32::NAN), "nan");
    }
}
