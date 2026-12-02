[![progress-banner](https://backend.codecrafters.io/progress/redis/5c1a4d4c-40a0-4434-9ff4-610a670222bf)](https://app.codecrafters.io/users/codecrafters-bot?r=2qF)

This project is a Rust implementation of a Redis clone, developed as part of the ["Build Your Own Redis" Challenge](https://codecrafters.io/challenges/redis).

It aims to replicate core Redis functionalities, including event loops and the Redis Serialization Protocol (RESP).

**Note**: If you're viewing this repo on GitHub, head over to
[codecrafters.io](https://codecrafters.io) to try the challenge.

# Performance Benchmarks 📊

Benchmarked against Redis v8.12.0 with `memtier_benchmark`: GET only, 1 KiB values, ~1.7M keys. Both servers run commands on a single thread, so the keyspace needs no locks and MULTI/EXEC, WATCH and blocking commands behave as in Redis. With `--io-threads N`, both also move socket reads, request parsing and reply writes onto `N - 1` extra threads, so each is benchmarked both ways.

The server is pinned to 5 Cortex-X925 cores of a 20-core aarch64 machine, and the client to the other 15. See [benches/README.md](benches/README.md) for the full setup, how to run the benchmarks, and flamegraphs.

### Throughput

300 connections, pipeline of 10.

| Implementation                  | Ops/sec   | KB/sec    | Avg Latency (ms) |
| ------------------------------- | --------- | --------- | ---------------- |
| Redis                           | 881,892   | 919,222   | 3.40             |
| **redis-rs**                    | 988,252   | 1,030,085 | 3.03             |
| Redis (`--io-threads 5`)        | 2,259,572 | 2,355,220 | 1.33             |
| **redis-rs (`--io-threads 5`)** | 2,873,864 | 2,995,516 | 1.04             |

### Latency

200 connections, no pipelining.

![Latency by Percentile Distribution](assets/latency.png)

| Implementation                  | Mean (ms) | p50 (ms) | p99 (ms) | p99.9 (ms) |
| ------------------------------- | --------- | -------- | -------- | ---------- |
| Redis                           | 1.06      | 1.06     | 2.04     | 2.43       |
| **redis-rs**                    | 1.10      | 1.10     | 1.34     | 1.50       |
| Redis (`--io-threads 5`)        | 0.36      | 0.34     | 0.68     | 0.72       |
| **redis-rs (`--io-threads 5`)** | 0.34      | 0.34     | 0.60     | 0.83       |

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
