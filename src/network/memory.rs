//! `MEMORY`: what a key costs, as Redis 8.12 would count it (see
//! `Store::memory_usage`), and how this process uses memory, read from the
//! jemalloc allocator it runs with, laid out as Redis lays out its own.

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    OnceLock,
};

use anyhow::{bail, Result};
use bytes::Bytes;
use tikv_jemalloc_ctl::{epoch, raw, stats, stats_print};

use super::{
    args,
    clients::ClientType,
    info::{self, Info},
    maxmemory,
};
use crate::fpconv;
use crate::network::resp::Value;
use crate::{
    alloc,
    config::Config,
    data::Store,
    types::{self, Command, RedisError},
};

/// `MEMORY USAGE`'s default for `SAMPLES` (`OBJ_COMPUTE_SIZE_DEF_SAMPLES`).
const DEFAULT_SAMPLES: usize = 5;

/// The allocator `MEMORY DOCTOR` and `INFO` name, as Redis' `ZMALLOC_LIB`.
const ALLOCATOR: &str = "jemalloc-5.3.0";

/// jemalloc's `MALLCTL_ARENAS_ALL`: all arenas at once.
const ALL_ARENAS: &str = "4096";

/// Below this much allocated, `MEMORY DOCTOR` reports nothing but that.
const DOCTOR_EMPTY: usize = 5 << 20;

/// How far past their ratio `MEMORY DOCTOR`'s overheads must also be.
const DOCTOR_EXCESS: i64 = 10 << 20;

/// The most bytes per client `MEMORY DOCTOR` lets pass.
const DOCTOR_CLIENT: usize = 200 << 10;

/// The most bytes in all replica buffers `MEMORY DOCTOR` lets pass.
const DOCTOR_REPLICAS: usize = 10 << 20;

/// The most bytes this process had allocated when `MEMORY` last looked.
static PEAK: AtomicUsize = AtomicUsize::new(0);

/// The bytes allocated once the first server was set up.
static STARTUP: OnceLock<usize> = OnceLock::new();

/// What jemalloc reports, and the process's resident set.
struct Allocator {
    /// What the server has allocated, as `used_memory`: the count the
    /// counting allocator keeps, which `maxmemory` is checked against, or
    /// jemalloc's own where that is not installed.
    used: usize,
    allocated: usize,
    active: usize,
    resident: usize,
    muzzy: usize,
    rss: usize,
}

impl Allocator {
    /// Read now, raising [`PEAK`] to what is used.
    fn read() -> Self {
        // jemalloc's statistics are a snapshot taken at each epoch.
        let _ = epoch::advance();
        let allocated = stats::allocated::read().unwrap_or(0);
        let resident = stats::resident::read().unwrap_or(0);
        let name = format!("stats.arenas.{ALL_ARENAS}.pmuzzy\0");
        // SAFETY: the names are NUL-terminated and both values `size_t`s.
        let (page, muzzy) = unsafe {
            (
                raw::read::<usize>(b"arenas.page\0").unwrap_or(4096),
                raw::read::<usize>(name.as_bytes()).unwrap_or(0),
            )
        };
        let used = alloc::used_memory().unwrap_or(allocated);
        PEAK.fetch_max(used, Ordering::Relaxed);
        Self {
            used,
            allocated,
            active: stats::active::read().unwrap_or(0),
            resident,
            muzzy: muzzy * page,
            rss: process_rss().unwrap_or(resident),
        }
    }
}

/// The process's resident set, in bytes, where the OS tells it. Read in
/// kilobytes, since jemalloc's page need not be the OS's.
fn process_rss() -> Option<usize> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let kb: usize = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    Some(kb * 1024)
}

/// Note what is allocated once the first server is set up, for
/// `startup.allocated`.
///
/// Unlike Redis' `serverCron`, nothing samples the peak in the background:
/// refreshing jemalloc's statistics locks every arena, which can stall the
/// thread a server runs on, so the peak is raised only when read.
pub(super) fn note_startup() {
    STARTUP.get_or_init(|| Allocator::read().used);
}

/// `MEMORY <subcommand> ...`, its arity already checked.
pub(super) fn memory(config: &Config, store: &Store, args: &[Bytes]) -> Result<Value> {
    let subcommand = &args[0];
    if args::is_option(subcommand, b"usage") {
        usage(store, &args[1..])
    } else if args::is_option(subcommand, b"stats") {
        Ok(Value::Map(stats(&Overhead::read(config))))
    } else if args::is_option(subcommand, b"doctor") {
        Ok(Value::Verbatim(doctor(config).into_bytes()))
    } else if args::is_option(subcommand, b"malloc-stats") {
        let mut report = Vec::new();
        if stats_print::stats_print(&mut report, stats_print::Options::default()).is_err() {
            report = b"Stats not supported for the current allocator".to_vec();
        }
        Ok(Value::Verbatim(report))
    } else if args::is_option(subcommand, b"purge") {
        purge()?;
        Ok(Value::String("OK".to_owned()))
    } else if args::is_option(subcommand, b"help") {
        Ok(help())
    } else {
        bail!(RedisError::UnknownSubcommand(
            types::quotable(subcommand),
            Command::Memory
        ))
    }
}

/// `MEMORY USAGE key [SAMPLES count]`, as Redis reads it: every option is
/// checked before the key is looked up, and a later `SAMPLES` wins.
fn usage(store: &Store, args: &[Bytes]) -> Result<Value> {
    let mut samples = DEFAULT_SAMPLES;
    let mut options = args[1..].iter();
    while let Some(option) = options.next() {
        let count = options
            .next()
            .filter(|_| args::is_option(option, b"samples"));
        let Some(count) = count else {
            bail!(RedisError::SyntaxError)
        };
        // 0 samples all.
        samples =
            usize::try_from(args::integer_arg(count)?).map_err(|_| RedisError::SyntaxError)?;
    }
    Ok(store
        .memory_usage(args::arg_key(&args[0]), samples)
        .map_or(Value::Null, int))
}

/// What Redis' `getMemoryOverheadData` gathers, from this server.
struct Overhead {
    allocator: Allocator,
    peak: usize,
    startup: usize,
    backlog: usize,
    replicas: usize,
    normal: usize,
    unshared: usize,
    clients: usize,
    aof: usize,
    /// The index of each database that holds keys, and its key table.
    dbs: Vec<(usize, usize)>,
    lut: usize,
    keys: usize,
}

impl Overhead {
    fn read(config: &Config) -> Self {
        let allocator = Allocator::read();
        let (mut replicas, mut normal, mut unshared, mut clients) = (0, 0, 0, 0);
        // The stream queued for replicas is mostly one copy they all share,
        // as Redis' replication buffer is: counted once, as the most any
        // replica has yet to take. Approximate, as what a replica starts
        // with comes from the backlog, shared with it, or from the writes
        // kept for a snapshot, which only the replicas joining it share.
        let mut stream = 0;
        for client in config.clients.all() {
            let memory = client.memory();
            if client.client_type() == ClientType::Replica {
                replicas += memory.total - memory.replica_queued;
                stream = stream.max(memory.replica_queued);
            } else {
                normal += memory.total;
                unshared += memory.omem;
                clients += 1;
            }
        }
        replicas += stream;
        let (mut dbs, mut lut, mut keys) = (Vec::new(), 0, 0);
        // Redis lists a database while its table is allocated, which can
        // outlast its keys; here only one holding keys is listed.
        for store in config.dbs.iter() {
            let len = store.db_size();
            if len > 0 {
                let (table, shards) = store.table_overhead();
                dbs.push((store.index(), table));
                lut += shards;
                keys += len;
            }
        }
        Self {
            peak: PEAK.load(Ordering::Relaxed),
            startup: STARTUP.get().copied().unwrap_or(0),
            backlog: config.replication.backlog_status().histlen,
            replicas,
            normal,
            unshared,
            clients,
            aof: config.aof.writer().map_or(0, |aof| aof.buffer_len()),
            dbs,
            lut,
            keys,
            allocator,
        }
    }

    fn total(&self) -> usize {
        self.allocator.used
    }

    /// What is not the dataset, as Redis' `overhead_total`, whose
    /// `overhead.hashtable.main` holds each table's headers and bucket
    /// arrays. Here `main` holds only the buckets, so the shard headers
    /// and tables reported as `lut` are added too.
    fn overhead(&self) -> usize {
        self.startup
            + self.backlog
            + self.replicas
            + self.normal
            + self.aof
            + self.dbs.iter().map(|&(_, table)| table).sum::<usize>()
            + self.lut
    }

    fn dataset(&self) -> usize {
        self.total().saturating_sub(self.overhead())
    }
}

/// `a / b` as Redis computes its ratios: as a `float`, so `inf` or `nan`
/// when `b` is 0.
#[allow(clippy::cast_precision_loss)]
fn ratio(a: usize, b: usize) -> f32 {
    a as f32 / b as f32
}

fn int(n: usize) -> Value {
    Value::Integer(i64::try_from(n).unwrap_or(i64::MAX))
}

/// `a - b`, which may be negative.
fn difference(a: usize, b: usize) -> i64 {
    i64::try_from(a)
        .unwrap_or(i64::MAX)
        .saturating_sub(i64::try_from(b).unwrap_or(i64::MAX))
}

/// A double as Redis' `addReplyDouble` sends it.
fn double(value: f32) -> Value {
    Value::Double(fpconv::d2string(f64::from(value)))
}

/// `MEMORY STATS`' map, its names and values in turn, in Redis' order. What this server has no counterpart for, such as
/// scripts, cluster links or a separate table of expiries, is 0.
fn stats(o: &Overhead) -> Vec<Value> {
    let a = &o.allocator;
    let total = o.total();
    let dataset = o.dataset();
    let net = total.checked_sub(o.startup).filter(|&n| n > 0).unwrap_or(1);
    let mut fields = vec![
        ("peak.allocated", int(o.peak)),
        ("total.allocated", int(total)),
        ("startup.allocated", int(o.startup)),
        ("replication.backlog", int(o.backlog)),
        ("replica.fullsync.buffer", int(0)),
        ("clients.slaves", int(o.replicas)),
        ("clients.normal", int(o.normal)),
        ("clients.normal.shared", int(0)),
        ("clients.normal.unshared", int(o.unshared)),
        ("cluster.links", int(0)),
        ("aof.buffer", int(o.aof)),
        ("lua.caches", int(0)),
        ("functions.caches", int(0)),
        ("script.VMs", int(0)),
        ("hash.templates", int(0)),
    ];
    let names: Vec<String> = o
        .dbs
        .iter()
        .map(|&(index, _)| format!("db.{index}"))
        .collect();
    for (name, &(_, table)) in names.iter().zip(&o.dbs) {
        let db = Value::Map(vec![
            Value::Bulk("overhead.hashtable.main".to_owned()),
            int(table),
            Value::Bulk("overhead.hashtable.expires".to_owned()),
            int(0),
            Value::Bulk("overhead.hashtable.blessed".to_owned()),
            int(0),
        ]);
        fields.push((name, db));
    }
    fields.extend([
        ("overhead.db.hashtable.lut", int(o.lut)),
        ("overhead.db.hashtable.rehashing", int(0)),
        ("overhead.total", int(o.overhead())),
        ("db.dict.rehashing.count", int(0)),
        ("keys.count", int(o.keys)),
        (
            "keys.bytes-per-key",
            int(dataset.checked_div(o.keys).unwrap_or(0)),
        ),
        ("dataset.bytes", int(dataset)),
        ("dataset.percentage", double(ratio(dataset * 100, net))),
        ("peak.percentage", double(ratio(total * 100, o.peak))),
        ("allocator.allocated", int(a.allocated)),
        ("allocator.active", int(a.active)),
        ("allocator.resident", int(a.resident)),
        ("allocator.muzzy", int(a.muzzy)),
        (
            "allocator-fragmentation.ratio",
            double(ratio(a.active, a.allocated)),
        ),
        (
            "allocator-fragmentation.bytes",
            Value::Integer(difference(a.active, a.allocated)),
        ),
        ("allocator-rss.ratio", double(ratio(a.resident, a.active))),
        (
            "allocator-rss.bytes",
            Value::Integer(difference(a.resident, a.active)),
        ),
        ("rss-overhead.ratio", double(ratio(a.rss, a.resident))),
        (
            "rss-overhead.bytes",
            Value::Integer(difference(a.rss, a.resident)),
        ),
        ("fragmentation", double(ratio(a.rss, total))),
        (
            "fragmentation.bytes",
            Value::Integer(difference(a.rss, total)),
        ),
    ]);
    fields
        .into_iter()
        .flat_map(|(name, value)| [Value::Bulk(name.to_owned()), value])
        .collect()
}

/// `n` bytes as Redis' `bytesToHuman` writes them for `INFO`.
#[allow(clippy::cast_precision_loss)]
fn human(n: usize) -> String {
    const UNITS: [char; 5] = ['K', 'M', 'G', 'T', 'P'];
    let mut scale = 1024u128;
    if n < 1024 {
        return format!("{n}B");
    }
    for unit in UNITS {
        if (n as u128) < scale * 1024 {
            return format!("{:.2}{unit}", n as f64 / scale as f64);
        }
        scale *= 1024;
    }
    format!("{n}B")
}

/// `INFO memory`, from the figures `MEMORY STATS` gives, as Redis lays
/// out the section. What this server has no counterpart for is left out.
pub(super) fn info(config: &Config, info: &mut Info) {
    let o = Overhead::read(config);
    let a = &o.allocator;
    let total = o.total();
    let dataset = o.dataset();
    let net = total.checked_sub(o.startup).filter(|&n| n > 0).unwrap_or(1);
    info.field("used_memory", total);
    info.field("used_memory_human", human(total));
    info.field("used_memory_rss", a.rss);
    info.field("used_memory_rss_human", human(a.rss));
    info.field("used_memory_peak", o.peak);
    info.field("used_memory_peak_human", human(o.peak));
    info.field(
        "used_memory_peak_perc",
        format_args!("{}%", info::fixed2(ratio(total * 100, o.peak))),
    );
    info.field("used_memory_overhead", o.overhead());
    info.field("used_memory_startup", o.startup);
    info.field("used_memory_dataset", dataset);
    info.field(
        "used_memory_dataset_perc",
        format_args!("{}%", info::fixed2(ratio(dataset * 100, net))),
    );
    info.field("allocator_allocated", a.allocated);
    info.field("allocator_active", a.active);
    info.field("allocator_resident", a.resident);
    info.field("allocator_muzzy", a.muzzy);
    let limit = config.maxmemory.limit();
    info.field("maxmemory", limit);
    info.field(
        "maxmemory_human",
        human(usize::try_from(limit).unwrap_or(usize::MAX)),
    );
    info.field("maxmemory_policy", config.dbs.policy().name());
    info.field(
        "allocator_frag_ratio",
        info::fixed2(ratio(a.active, a.allocated)),
    );
    info.field("allocator_frag_bytes", difference(a.active, a.allocated));
    info.field(
        "allocator_rss_ratio",
        info::fixed2(ratio(a.resident, a.active)),
    );
    info.field("allocator_rss_bytes", difference(a.resident, a.active));
    info.field("rss_overhead_ratio", info::fixed2(ratio(a.rss, a.resident)));
    info.field("rss_overhead_bytes", difference(a.rss, a.resident));
    info.field("mem_fragmentation_ratio", info::fixed2(ratio(a.rss, total)));
    info.field("mem_fragmentation_bytes", difference(a.rss, total));
    info.field("mem_not_counted_for_evict", maxmemory::not_counted(config));
    info.field("mem_replication_backlog", o.backlog);
    info.field("mem_clients_slaves", o.replicas);
    info.field("mem_clients_normal", o.normal);
    info.field("mem_aof_buffer", o.aof);
    info.field("mem_allocator", ALLOCATOR);
}

/// `MEMORY DOCTOR`, as Redis' `getMemoryDoctorReport` judges the same
/// figures. This server caches no scripts, so it never reports many.
fn doctor(config: &Config) -> String {
    let o = Overhead::read(config);
    let a = &o.allocator;
    let total = o.total();
    if total < DOCTOR_EMPTY {
        return "Hi Sam, this instance is empty or is using very little memory, my issues \
                detector can't be used in these conditions. Please, leave for your mission on \
                Earth and fill it with some data. The new Sam and I will be back to our \
                programming as soon as I finished rebooting.\n"
            .to_owned();
    }
    let over = |ratio: f32, limit: f32, bytes: i64| ratio > limit && bytes > DOCTOR_EXCESS;
    let reports = [
        (ratio(o.peak, total) > 1.5, PEAK_REPORT.to_owned()),
        (
            over(ratio(a.rss, total), 1.4, difference(a.rss, total)),
            format!("{HIGH_RSS_REPORT}{ALLOCATOR}\".\n\n"),
        ),
        (
            over(
                ratio(a.active, a.allocated),
                1.1,
                difference(a.active, a.allocated),
            ),
            ALLOCATOR_FRAGMENTATION_REPORT.to_owned(),
        ),
        (
            over(
                ratio(a.resident, a.active),
                1.1,
                difference(a.resident, a.active),
            ),
            ALLOCATOR_RSS_REPORT.to_owned(),
        ),
        (
            over(ratio(a.rss, a.resident), 1.1, difference(a.rss, a.resident)),
            PROCESS_RSS_REPORT.to_owned(),
        ),
        (
            o.replicas > DOCTOR_REPLICAS && config.replication.num_replicas() > 0,
            REPLICA_BUFFERS_REPORT.to_owned(),
        ),
        (
            o.normal / o.clients.max(1) > DOCTOR_CLIENT,
            CLIENT_BUFFERS_REPORT.to_owned(),
        ),
    ];
    // Redis lists the replica buffers before the client buffers.
    let found: Vec<&String> = reports
        .iter()
        .filter(|(on, _)| *on)
        .map(|(_, r)| r)
        .collect();
    if found.is_empty() {
        return "Hi Sam, I can't find any memory issue in your instance. I can only account for \
                what occurs on this base.\n"
            .to_owned();
    }
    let mut report =
        "Sam, I detected a few issues in this Redis instance memory implants:\n\n".to_owned();
    for found in found {
        report.push_str(found);
    }
    report.push_str("I'm here to keep you safe, Sam. I want to help you.\n");
    report
}

const PEAK_REPORT: &str = " * Peak memory: In the past this instance used more than 150% the memory that is currently using. The allocator is normally not able to release memory after a peak, so you can expect to see a big fragmentation ratio, however this is actually harmless and is only due to the memory peak, and if the Redis instance Resident Set Size (RSS) is currently bigger than expected, the memory will be used as soon as you fill the Redis instance with more data. If the memory peak was only occasional and you want to try to reclaim memory, please try the MEMORY PURGE command, otherwise the only other option is to shutdown and restart the instance.\n\n";

/// Followed by the allocator's name, a quote, a period and a blank line.
const HIGH_RSS_REPORT: &str = " * High total RSS: This instance has a memory fragmentation and RSS overhead greater than 1.4 (this means that the Resident Set Size of the Redis process is much larger than the sum of the logical allocations Redis performed). This problem is usually due either to a large peak memory (check if there is a peak memory entry above in the report) or may result from a workload that causes the allocator to fragment memory a lot. If the problem is a large peak memory, then there is no issue. Otherwise, make sure you are using the Jemalloc allocator and not the default libc malloc. Note: The currently used allocator is \"";

const ALLOCATOR_FRAGMENTATION_REPORT: &str = " * High allocator fragmentation: This instance has an allocator external fragmentation greater than 1.1. This problem is usually due either to a large peak memory (check if there is a peak memory entry above in the report) or may result from a workload that causes the allocator to fragment memory a lot. You can try enabling 'activedefrag' config option.\n\n";

const ALLOCATOR_RSS_REPORT: &str = " * High allocator RSS overhead: This instance has an RSS memory overhead is greater than 1.1 (this means that the Resident Set Size of the allocator is much larger than the sum what the allocator actually holds). This problem is usually due to a large peak memory (check if there is a peak memory entry above in the report), you can try the MEMORY PURGE command to reclaim it.\n\n";

const PROCESS_RSS_REPORT: &str = " * High process RSS overhead: This instance has non-allocator RSS memory overhead is greater than 1.1 (this means that the Resident Set Size of the Redis process is much larger than the RSS the allocator holds). This problem may be due to Lua scripts or Modules.\n\n";

const REPLICA_BUFFERS_REPORT: &str = " * Big replica buffers: The replica output buffers in this instance are greater than 10MB for each replica (on average). This likely means that there is some replica instance that is struggling receiving data, either because it is too slow or because of networking issues. As a result, data piles on the master output buffers. Please try to identify what replica is not receiving data correctly and why. You can use the INFO output in order to check the replicas delays and the CLIENT LIST command to check the output buffers of each replica.\n\n";

const CLIENT_BUFFERS_REPORT: &str = " * Big client buffers: The clients output buffers in this instance are greater than 200K per client (on average). This may result from different causes, like Pub/Sub clients subscribed to channels bot not receiving data fast enough, so that data piles on the Redis instance output buffer, or clients sending commands with large replies or very large sequences of commands in the same pipeline. Please use the CLIENT LIST command in order to investigate the issue if it causes problems in your instance, or to understand better why certain clients are using a big amount of memory.\n\n";

/// `MEMORY PURGE`, as Redis' `jemalloc_purge`: hand every arena's dirty
/// pages back to the OS.
fn purge() -> Result<()> {
    let name = format!("arena.{ALL_ARENAS}.purge\0");
    // SAFETY: the name is NUL-terminated, and the control neither reads
    // nor writes a value.
    let failed = unsafe {
        tikv_jemalloc_sys::mallctl(
            name.as_ptr().cast(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            0,
        )
    } != 0;
    if failed {
        bail!("ERR Error purging dirty pages");
    }
    Ok(())
}

fn help() -> Value {
    Value::Array(
        [
            "MEMORY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "DOCTOR",
            "    Return memory problems reports.",
            "MALLOC-STATS",
            "    Return internal statistics report from the memory allocator.",
            "PURGE",
            "    Attempt to purge dirty pages for reclamation by the allocator.",
            "STATS",
            "    Return information about the memory usage of the server.",
            "USAGE <key> [SAMPLES <count>]",
            "    Return memory in bytes used by <key> and its value. Nested values are",
            "    sampled up to <count> times (default: 5, 0 means sample all).",
            "HELP",
            "    Print this help.",
        ]
        .into_iter()
        .map(|line| Value::String(line.to_owned()))
        .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_sizes_as_redis_bytes_to_human_does() {
        assert_eq!(human(1023), "1023B");
        assert_eq!(human(1024), "1.00K");
        assert_eq!(human(1536), "1.50K");
        assert_eq!(human(5 << 20), "5.00M");
        assert_eq!(human(3 << 30), "3.00G");
    }
}
