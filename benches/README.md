# Benchmarks

Throughput and latency benchmarks against Redis, using `memtier_benchmark` with configuration guidelines inspired by [Microsoft Azure's Redis best practices](https://learn.microsoft.com/en-us/azure/redis/best-practices-performance). Results are in the [main README](../README.md#performance-benchmarks-).

Both scripts run on Linux and macOS.

## Setup behind the published results

- **Machine**: 20-core aarch64 (10× Cortex-X925, 10× Cortex-A725), Linux 6.17
- **Server**: pinned to 5 Cortex-X925 cores (`SERVER_CPUS=5-9`)
- **Client**: `memtier_benchmark` pinned to the other 5 Cortex-X925 cores (`CLIENT_CPUS=15-19`). Given the Cortex-A725 cores too, the scheduler placed the client's threads on either kind from run to run, and latency changed with it. The throughput benchmark's 6 client threads share these 5 cores.
- **Baseline**: Redis v8.12.0 (jemalloc-5.3.0), with `--save "" --appendonly no`

Both benchmarks GET 1024-byte values, with the script's default load and run length (see [environment variables](#environment-variables)). Each published figure is the median of three runs of the commands below. Each run overwrites the files in `benches/out/` from the last run with the same setting, so copy them aside first:

```bash
export SERVER_CPUS=5-9 CLIENT_CPUS=15-19
./benches/macro/benchmark.sh
RS_IO_THREADS=5 REDIS_IO_THREADS=5 ./benches/macro/benchmark.sh
```

`benchmark.sh` charts the latest run of each server and setting in `benches/out/`. For the published chart, the run with the median p99.99 was picked by hand for each server and setting, since beyond p99.99 latency varies from run to run for both servers and the order of the lines there can flip. It was plotted with:

```bash
uv run benches/macro/plot_latency.py <the four *_FULL_RUN_1.txt files> -o assets/latency.png
```

## Prerequisites

| Tool                        | macOS                            | Linux (Debian/Ubuntu)                                                                                                                      |
| --------------------------- | -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `redis-server`, `redis-cli` | `brew install redis`             | `sudo apt install redis-server` (from the [Redis apt repo](https://redis.io/docs/latest/operate/oss_and_stack/install/install-stack/apt/)) |
| `memtier_benchmark`         | `brew install memtier_benchmark` | `sudo apt install memtier-benchmark` (same Redis apt repo)                                                                                 |
| `uv` (latency chart)        | `brew install uv`                | `curl -LsSf https://astral.sh/uv/install.sh \| sh`                                                                                         |
| `flamegraph` (optional)     | `cargo install flamegraph`       | `cargo install flamegraph` (uses `perf`: `sudo apt install linux-tools-$(uname -r)`)                                                       |

## Throughput and latency

```bash
./benches/macro/benchmark.sh
```

The script will:

1. Run **throughput benchmarks** against both Redis and redis-rs
2. Run **latency benchmarks** against both implementations
3. Generate HDR histogram files for detailed latency analysis
4. Output results to the `benches/out/` directory and print a summary
5. Generate the latency percentile chart at `assets/latency.png` from every run in `benches/out/`

Servers listen on port `6380` so a system Redis on `6379` (the apt package starts one as a systemd service) is never benchmarked by mistake. The script stops if the port is already taken.

### Environment variables

| Variable                             | Default         | Purpose                                              |
| ------------------------------------ | --------------- | ---------------------------------------------------- |
| `PORT`                               | `6380`          | Port for the server under test                       |
| `TARGETS`                            | `rs redis`      | Which servers to benchmark                           |
| `TEST_TIME`                          | `60`            | Seconds per benchmark                                |
| `THREADS`, `CLIENTS`, `PIPELINE`     | `6`, `50`, `10` | Throughput benchmark load                            |
| `LATENCY_THREADS`, `LATENCY_CLIENTS` | `4`, `50`       | Latency benchmark load, without pipelining           |
| `REDIS_IO_THREADS`                   | unset           | Run Redis with `--io-threads N`                      |
| `RS_IO_THREADS`                      | unset           | Run redis-rs with `--io-threads N`                   |
| `KEY_MAX`                            | `1699396`       | Key space size                                       |
| `SERVER_CPUS`, `CLIENT_CPUS`         | unset           | Linux only: pin server and memtier with `taskset -c` |

Example: benchmark only redis-rs with `TARGETS=rs ./benches/macro/benchmark.sh`.

## Flamegraphs

```bash
./benches/macro/flamegraph.sh
```

Both servers run with their defaults: commands and I/O on one thread. Clients send `GET`s in pipelines of 10, as in the throughput benchmark. Without pipelining (`PIPELINE=1`), system calls take most of the time and hide the servers' own work.

On Linux this samples with `perf`. If `perf` is not allowed, lower `kernel.perf_event_paranoid` (e.g. `sudo sysctl kernel.perf_event_paranoid=1`). The graphs include kernel time, so the script also needs `sudo sysctl kernel.kptr_restrict=0` to name kernel functions; set it back to `1` afterwards. On macOS, `flamegraph` uses DTrace and needs `sudo`.

The Redis graph uses the `redis-server` on `PATH`. Packaged builds are usually stripped, which leaves most frames unnamed; put a source build (`make` in the Redis tree keeps symbols) first on `PATH` to get function names.

### redis-rs

![redis-rs Flamegraph](../assets/flamegraph-rs.svg)

### Redis

![Redis Flamegraph](../assets/flamegraph-redis-server.svg)

## CodSpeed microbenchmarks

The `*.rs` files here are [divan](https://github.com/nvzqz/divan) benchmarks of the server's in-process work: request parsing, reply encoding, `d2string`, keyspace commands, LZF, RDB save and load, and pipelines of 1, 10 and 100 `SET`s then `GET`s over a Unix socket to a server started as the integration tests start it. They build against [`codspeed-divan-compat`](https://codspeed.io/docs/benchmarks/rust/divan), which acts as plain divan under `cargo bench`. On every push to `master` and every pull request, `.github/workflows/codspeed.yml` runs them in CodSpeed's CPU simulation mode, which counts instructions rather than time and leaves out system calls.

```bash
cargo bench --bench '*'                       # Run them with divan's timer
cargo install cargo-codspeed --locked         # Once
cargo codspeed build -m simulation && cargo codspeed run    # Check them as CI builds them
```
