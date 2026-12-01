[![progress-banner](https://backend.codecrafters.io/progress/redis/5c1a4d4c-40a0-4434-9ff4-610a670222bf)](https://app.codecrafters.io/users/codecrafters-bot?r=2qF)

This project is a Rust implementation of a Redis clone, developed as part of the ["Build Your Own Redis" Challenge](https://codecrafters.io/challenges/redis).

It aims to replicate core Redis functionalities, including event loops and the Redis Serialization Protocol (RESP).

**Note**: If you're viewing this repo on GitHub, head over to
[codecrafters.io](https://codecrafters.io) to try the challenge.

# Performance Benchmarks 📊

This Redis implementation has been benchmarked against Redis server v8.12.0 (jemalloc-5.3.0) to measure both throughput and latency characteristics using the `memtier_benchmark` tool with configuration guidelines inspired by [Microsoft Azure's Redis best practices](https://learn.microsoft.com/en-us/azure/redis/best-practices-performance).

Redis executes commands on a single thread. With `--io-threads`, it also spreads socket reads and writes over extra threads, so it is benchmarked both ways. The Rust implementation is multi-threaded.

### Environment

- **Machine**: 20-core aarch64 (10× Cortex-X925, 10× Cortex-A725), Linux 6.17
- **Server**: pinned to 5 Cortex-X925 cores (`SERVER_CPUS=5-9`)
- **Client**: `memtier_benchmark` pinned to the other 15 cores (`CLIENT_CPUS=0-4,10-19`)

## Throughput Benchmark

### Configuration

- **Test Duration**: 60 seconds
- **Threads**: 6
- **Connections**: 50 per thread (300 total)
- **Pipeline**: 10 commands
- **Data Size**: 1024 bytes
- **Key Space**: ~1.7M keys
- **Operation**: GET only

### Results

| Implementation                  | Ops/sec   | KB/sec    | Avg Latency (ms) |
| ------------------------------- | --------- | --------- | ---------------- |
| **Redis (default)**             | 889,952   | 927,624   | 3.37             |
| **Redis (`--io-threads 5`)**    | 2,291,393 | 2,388,389 | 1.31             |
| **Rust Implementation**         | 3,236,383 | 3,373,380 | 0.93             |
| **Improvement vs io-threads 5** | +41%      | +41%      | +29%             |

## Latency Benchmark

### Configuration

- **Threads**: 4
- **Connections**: 50 per thread (200 total)
- **Pipeline**: 1 command
- Rest same as throughput benchmark

### Results

![Latency by Percentile Distribution](assets/latency.png)

| Implementation                  | Mean (ms) | p50 (ms) | p99 (ms) | p99.9 (ms) |
| ------------------------------- | --------- | -------- | -------- | ---------- |
| **Redis (default)**             | 0.99      | 1.00     | 1.94     | 2.35       |
| **Redis (`--io-threads 5`)**    | 0.34      | 0.31     | 0.51     | 0.70       |
| **Rust Implementation**         | 0.33      | 0.32     | 0.50     | 0.66       |
| **Improvement vs io-threads 5** | +3%       | -3%      | +3%      | +6%        |

## Running Benchmarks

Both scripts run on Linux and macOS.

### Prerequisites

| Tool                      | macOS                            | Linux (Debian/Ubuntu)                                                                                          |
| ------------------------- | -------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `redis-server`, `redis-cli` | `brew install redis`             | `sudo apt install redis-server` (from the [Redis apt repo](https://redis.io/docs/latest/operate/oss_and_stack/install/install-stack/apt/)) |
| `memtier_benchmark`       | `brew install memtier_benchmark` | `sudo apt install memtier-benchmark` (same Redis apt repo)                                                      |
| `uv` (latency chart)      | `brew install uv`                | `curl -LsSf https://astral.sh/uv/install.sh \| sh`                                                              |
| `flamegraph` (optional)   | `cargo install flamegraph`       | `cargo install flamegraph` (uses `perf`: `sudo apt install linux-tools-$(uname -r)`)                            |

### Throughput and latency

```bash
./benches/benchmark.sh
```

The script will:

1. Run **throughput benchmarks** against both Redis baseline and Rust implementation
2. Run **latency benchmarks** against both implementations
3. Generate HDR histogram files for detailed latency analysis
4. Output results to the `benches/out/` directory and print a summary
5. Generate the latency percentile chart at `assets/latency.png` from every run in `benches/out/`

Servers listen on port `6380` so a system Redis on `6379` (the apt package starts one as a systemd service) is never benchmarked by mistake. The script stops if the port is already taken.

Environment variables:

| Variable                           | Default     | Purpose                                                  |
| ---------------------------------- | ----------- | -------------------------------------------------------- |
| `PORT`                             | `6380`      | Port for the server under test                           |
| `TARGETS`                          | `rs redis`  | Which servers to benchmark                               |
| `TEST_TIME`                        | `60`        | Seconds per benchmark                                    |
| `THREADS`, `CLIENTS`, `PIPELINE`   | `6`, `50`, `10` | Throughput benchmark load                            |
| `LATENCY_THREADS`, `LATENCY_CLIENTS` | `4`, `50` | Latency benchmark load                                   |
| `REDIS_IO_THREADS`                 | unset       | Run Redis with `--io-threads N`                          |
| `RS_IO_THREADS`                    | unset       | Run the Rust server with `--io-threads N`                |
| `KEY_MAX`                          | `1699396`   | Key space size                                           |
| `SERVER_CPUS`, `CLIENT_CPUS`       | unset       | Linux only: pin server and memtier with `taskset -c`     |

Pinning reduces noise, especially on hybrid CPUs. Example: benchmark only the Rust server, with the server and the client on separate cores:

```bash
TARGETS=rs SERVER_CPUS=5-9 CLIENT_CPUS=0-4,10-19 ./benches/benchmark.sh
```

The README results above come from:

```bash
export SERVER_CPUS=5-9 CLIENT_CPUS=0-4,10-19
./benches/benchmark.sh
TARGETS=redis REDIS_IO_THREADS=5 ./benches/benchmark.sh
```

The latency chart includes every run in `benches/out/`.

### Flamegraphs

```bash
./benches/flamegraph.sh
```

On Linux this samples with `perf`. If `perf` is not allowed, lower `kernel.perf_event_paranoid` (e.g. `sudo sysctl kernel.perf_event_paranoid=1`). On macOS, `flamegraph` uses DTrace and needs `sudo`.

#### Rust Implementation

![Rust Implementation Flamegraph](assets/flamegraph-rs.svg)

#### Baseline

![Baseline Flamegraph](assets/flamegraph-redis-server.svg)

# Features

## Basic Commands

- `PING`: Checks server responsiveness.
- `ECHO`: Returns the provided string.
- `SET`: Stores a key-value pair with optional expiry.
- `GET`: Retrieves the value associated with a key.
- `INCR`: Increments the integer value of a key by one.
- `KEYS`: Returns all keys matching a pattern.
- `TYPE`: Returns the type of the value stored at a key.
- `DBSIZE`: Returns the number of keys in the database.
- `FLUSHALL`: Removes all keys from all databases.
- `CONFIG GET`: Retrieves configuration parameters.
- `COMMAND`: Returns details about all Redis commands.

## Transactions

- `MULTI`: Marks the start of a transaction block.
- `EXEC`: Executes all queued commands, or aborts if watched keys were modified.
- `DISCARD`: Discards all queued commands and exits transaction mode.
- `WATCH`: Monitors keys for changes to implement optimistic locking.
- `UNWATCH`: Clears all watched keys for the connection.

## Authentication

- `AUTH`: Authenticates the client connection.
- `ACL`: Manages access control lists.

## Lists

- `LPUSH`: Inserts elements at the head of a list.
- `RPUSH`: Inserts elements at the tail of a list.
- `LPOP`: Removes and returns elements from the head of a list.
- `LLEN`: Returns the length of a list.
- `LRANGE`: Returns a range of elements from a list.
- `BLPOP`: Blocking version of LPOP that waits for elements.

## Sorted Sets

- `ZADD`: Adds members with scores to a sorted set.
- `ZREM`: Removes members from a sorted set.
- `ZRANGE`: Returns a range of members by index.
- `ZRANK`: Returns the rank of a member.
- `ZSCORE`: Returns the score of a member.
- `ZCARD`: Returns the number of members.

## Geospatial

- `GEOADD`: Adds geospatial items (longitude, latitude, name) to a sorted set.
- `GEODIST`: Returns the distance between two members.
- `GEOPOS`: Returns longitude and latitude of members.
- `GEOSEARCH`: Searches for members within a radius or bounding box.

## Streams

- `XADD`: Appends a new entry to a stream.
- `XRANGE`: Returns a range of entries from a stream.
- `XREAD`: Reads entries from one or more streams, with optional blocking.

## Pub/Sub

- `PUBLISH`: Posts a message to a channel.
- `SUBSCRIBE`: Subscribes the client to one or more channels.
- `UNSUBSCRIBE`: Unsubscribes the client from channels.

## Replication

- `INFO`: Returns replication state and role information.
- `REPLCONF`: Configures replication parameters.
- `PSYNC`: Initiates partial or full resynchronization with a replica.
- `WAIT`: Blocks until write commands are acknowledged by replicas.

## Architecture

- **Concurrency**: Async I/O with Tokio for concurrent client connections.
- **RESP Protocol**: Full Redis Serialization Protocol support.
- **Persistence**: RDB file loading for data recovery.
- **Pipelining**: Batch command processing for improved throughput.
