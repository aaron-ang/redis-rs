[![progress-banner](https://backend.codecrafters.io/progress/redis/5c1a4d4c-40a0-4434-9ff4-610a670222bf)](https://app.codecrafters.io/users/codecrafters-bot?r=2qF)
[![CodSpeed](https://img.shields.io/endpoint?url=https://codspeed.io/badge.json)](https://app.codspeed.io/aaron-ang/redis-rs?utm_source=badge)

This project is a Rust implementation of a Redis clone, developed as part of the ["Build Your Own Redis" Challenge](https://codecrafters.io/challenges/redis).

It aims to replicate core Redis functionalities, including event loops and the Redis Serialization Protocol (RESP).

**Note**: If you're viewing this repo on GitHub, head over to
[codecrafters.io](https://codecrafters.io) to try the challenge.

# Performance Benchmarks 📊

Benchmarked against Redis v8.12.0 with `memtier_benchmark`. Both servers run commands on a single thread, so the keyspace needs no locks and MULTI/EXEC, WATCH and blocking commands behave as in Redis. With `--io-threads N`, both also move socket reads, request parsing and reply writes onto `N - 1` extra threads, so each is benchmarked both ways.

Each table figure is the median of three runs. The chart shows, for each server and setting, the one run with the median p99.99. See [benches/README.md](benches/README.md) for the setup, how to run the benchmarks, and flamegraphs.

### Throughput

Pipelined GETs.

| Implementation                  | Ops/sec   | KB/sec    | Avg Latency (ms) |
| ------------------------------- | --------- | --------- | ---------------- |
| Redis                           | 898,424   | 936,455   | 3.34             |
| **redis-rs**                    | 968,430   | 1,009,424 | 3.10             |
| Redis (`--io-threads 5`)        | 2,297,052 | 2,394,287 | 1.30             |
| **redis-rs (`--io-threads 5`)** | 3,703,663 | 3,860,440 | 0.81             |

### Latency

One GET at a time per connection.

![Latency by Percentile Distribution](assets/latency.png)

| Implementation                  | Mean (ms) | p50 (ms) | p99 (ms) | p99.9 (ms) |
| ------------------------------- | --------- | -------- | -------- | ---------- |
| Redis                           | 1.26      | 1.23     | 2.34     | 2.90       |
| **redis-rs**                    | 1.20      | 1.19     | 1.50     | 1.64       |
| Redis (`--io-threads 5`)        | 0.33      | 0.30     | 0.50     | 0.52       |
| **redis-rs (`--io-threads 5`)** | 0.32      | 0.32     | 0.39     | 0.45       |

# Features

## Basic Commands

- `PING`: Checks server responsiveness.
- `ECHO`: Returns the provided string.
- `KEYS`: Returns all keys matching a pattern.
- `TYPE`: Returns the type of the value stored at a key.
- `DBSIZE`: Returns the number of keys in the database.
- `FLUSHALL`: Removes all keys from all databases.
- `CONFIG GET`: Retrieves configuration parameters.
- `COMMAND`: Returns details about all Redis commands.
- `DEBUG`: The subcommands that clients and test suites use, such as `DIGEST`, `RELOAD`, `LOADAOF`, `OBJECT`, `POPULATE` and `SLEEP`. As in Redis, it is refused unless the server starts with `--enable-debug-command yes`, or `local` for clients on the loopback address.
- `MODULE`: `LIST` replies with no modules, as redis-rs cannot load Redis modules, and `LOAD`, `LOADEX` and `UNLOAD` fail as in Redis. They are guarded by `--enable-module-command`, as `DEBUG` is.
- `HOTKEYS`: `START`, `STOP`, `GET` and `RESET` track which keys take the most CPU time or network bytes, as in Redis 8.12. `SLOTS` is refused, as outside cluster mode in Redis.

## Serialization, Migration and Sorting

- `DUMP`: Serializes a key's value in Redis' format, which Redis can restore.
- `RESTORE`: Creates a key from a `DUMP` payload, including one from Redis. A stream keeps its entries and last ID, but not the entries-added count or the maximal deleted ID, which redis-rs does not track.
- `MIGRATE`: Moves or copies keys to another instance. It connects over TLS while `tls-cluster` is on. Otherwise it sends `AUTH` and `AUTH2` passwords in cleartext, so use it only over a trusted network or an encrypted tunnel.
- `SORT`: Sorts a list or sorted set, optionally storing the result.
- `SORT_RO`: Read-only variant of `SORT`.

## Strings

- `SET`: Stores a string, with an expiry (`EX`, `PX`, `EXAT`, `PXAT` or `KEEPTTL`), a condition (`NX`, `XX`, `IFEQ`, `IFNE`, `IFDEQ` or `IFDNE`) and `GET` to return the old value.
- `GET`, `MGET`: Return the values of one or more keys.
- `MSET`, `MSETNX`, `MSETEX`: Set several keys at once, if none exist, or with a condition and an expiry.
- `GETDEL`: Returns a value and deletes its key.
- `GETEX`: Returns a value and sets or removes its key's expiry (`EX`, `PX`, `EXAT`, `PXAT` or `PERSIST`).
- `DELEX`: Deletes a key, optionally only if its value or digest matches.
- `DIGEST`: Returns the XXH3 digest of a value, in hexadecimal.
- `APPEND`, `SETRANGE`: Append to or overwrite part of a value.
- `STRLEN`, `GETRANGE`: Return the length or a substring of a value.
- `INCR`, `INCRBY`, `DECR`, `DECRBY`: Add to or subtract from an integer value.
- `INCRBYFLOAT`: Adds to a floating-point value, computed and formatted as Redis does with C `long double`.
- `INCREX`: Adds an integer or a float, within optional bounds that reject or saturate the result, and sets or keeps the expiry.
- `LCS`: Returns the longest common subsequence of two values, its length, or the ranges that match.
- `SETNX`, `SETEX`, `PSETEX`, `GETSET`, `SUBSTR`: Deprecated forms of the commands above.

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
- `WAITAOF`: Blocks until write commands are fsynced to the local AOF and to the AOFs of replicas.

## Persistence

- `BGREWRITEAOF`: With the AOF on, rewrites it in the background into a new base and incr file, without losing writes made meanwhile. With `--appendonly no`, writes only a base of the dataset as of the command, with no incr file and none of the writes made after it, which a server started later with the AOF on loads. With `--auto-aof-rewrite-percentage` and `--auto-aof-rewrite-min-size`, the AOF is also rewritten automatically as it grows.

## Architecture

- **Concurrency**: Async I/O with Tokio for concurrent client connections.
- **RESP Protocol**: Full Redis Serialization Protocol support.
- **Persistence**: RDB snapshots and the append-only file (AOF).
- **TLS**: Client and replication connections, with Redis' `tls-*` settings.
- **Pipelining**: Batch command processing for improved throughput.

# Testing

`cargo nextest run` runs the unit and integration tests ([install cargo-nextest](https://nexte.st/docs/installation/pre-built-binaries/)). `tests/differential_fuzz.rs` also compares redis-rs with a reference Redis 8.12: it sends random command sequences to both, compares the replies, and shrinks each mismatch to a minimal sequence. It is skipped unless `REDIS_RS_REFERENCE_SERVER` names a `redis-server` binary, which it starts on a Unix socket in a temporary directory:

```bash
REDIS_RS_REFERENCE_SERVER=/path/to/redis-server REDIS_RS_FUZZ_CASES=2000 REDIS_RS_FUZZ_SEED=1 \
    cargo test --test differential_fuzz -- --nocapture
```

A failure prints the seed of each failing case, so the same command with `REDIS_RS_FUZZ_SEED=<seed> REDIS_RS_FUZZ_CASES=1` reruns it alone. Without `REDIS_RS_FUZZ_CASES`, the run is a 200-case smoke test. The module documentation lists the other settings, and `equivalent` in the same file lists the replies it treats as equal.
