#!/bin/bash
# Shared helpers for benchmark.sh and flamegraph.sh. Works on Linux and macOS.

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

KEY_MAX="${KEY_MAX:-1699396}"
CLIENTS="${CLIENTS:-50}"
THREADS="${THREADS:-6}"
# With PIPELINE=1, system calls hide the servers' own work in a flamegraph.
PIPELINE="${PIPELINE:-10}"
# Dedicated port so a system Redis on 6379 (e.g. the apt/systemd service) is never benchmarked by mistake.
PORT="${PORT:-6380}"
# Optional CPU pinning (Linux only, via taskset), e.g. SERVER_CPUS=5-9 CLIENT_CPUS=15-19.
SERVER_CPUS="${SERVER_CPUS:-}"
CLIENT_CPUS="${CLIENT_CPUS:-}"

OS="$(uname -s)"
REDIS_PID=""

require() {
    local missing=0
    for cmd in "$@"; do
        if ! command -v "${cmd}" &>/dev/null; then
            echo "Missing required command: ${cmd}"
            missing=1
        fi
    done
    if [[ "${missing}" -ne 0 ]]; then
        exit 1
    fi
}

# Print a command prefix that pins to the given CPU list, if requested and supported.
pin_prefix() {
    local cpus=$1
    if [[ -z "${cpus}" ]]; then
        return
    fi
    if [[ "${OS}" != "Linux" ]] || ! command -v taskset &>/dev/null; then
        echo "Warning: CPU pinning needs Linux taskset; ignoring '${cpus}'" >&2
        return
    fi
    echo "taskset -c ${cpus}"
}

rcli() {
    redis-cli -p "${PORT}" "$@"
}

memtier() {
    # shellcheck disable=SC2046
    $(pin_prefix "${CLIENT_CPUS}") memtier_benchmark --ipv4 --port="${PORT}" "$@"
}

ensure_port_free() {
    # A plain TCP connect, run in the background so a host that drops packets
    # cannot hang the check. A refused connection exits at once.
    (exec 3<>"/dev/tcp/127.0.0.1/${PORT}") 2>/dev/null &
    local pid=$! tries=0
    while kill -0 "${pid}" 2>/dev/null && ((tries++ < 20)); do
        sleep 0.1
    done
    if kill -0 "${pid}" 2>/dev/null; then
        kill "${pid}" 2>/dev/null
        wait "${pid}" 2>/dev/null
        echo "Port ${PORT} did not answer a connect within 2s. Check it or set PORT=<free port>."
        exit 1
    fi
    if wait "${pid}"; then
        echo "Port ${PORT} already has a server listening. Stop it or set PORT=<free port>."
        exit 1
    fi
}

# Start a server in the background and record its PID. Usage: start_server <cmd> [args...]
start_server() {
    ensure_port_free
    # shellcheck disable=SC2046
    $(pin_prefix "${SERVER_CPUS}") "$@" &>/dev/null &
    REDIS_PID=$!
    wait_for_server
}

stop_server() {
    if [[ -n "${REDIS_PID}" ]] && kill -0 "${REDIS_PID}" 2>/dev/null; then
        echo "Stopping server (PID: ${REDIS_PID})..."
        kill "${REDIS_PID}" 2>/dev/null || true
        wait "${REDIS_PID}" 2>/dev/null || true
    fi
    REDIS_PID=""
}

wait_for_server() {
    echo "Waiting for server on port ${PORT}..."
    for _ in {1..30}; do
        if rcli ping &>/dev/null; then
            echo "Server is ready!"
            return 0
        fi
        if ! kill -0 "${REDIS_PID}" 2>/dev/null; then
            echo "Server process exited before becoming ready"
            exit 1
        fi
        sleep 1
    done
    echo "Server failed to start within 30 seconds"
    exit 1
}

flush_db() {
    echo "Flushing database..."
    rcli flushall
}

# Load KEY_MAX keys. Extra args are passed to memtier_benchmark.
load_data() {
    local prefix=$1
    shift
    flush_db
    echo "Loading data for ${prefix}..."
    memtier \
        --hide-histogram \
        --key-maximum="${KEY_MAX}" \
        --ratio=1:0 \
        --data-size=1024 \
        --key-pattern=P:P \
        -n allkeys \
        "$@"

    local dbsize
    dbsize=$(rcli dbsize)
    echo "Database size: ${dbsize}"
    if [[ "${dbsize}" -lt "${KEY_MAX}" ]]; then
        echo "Expected ${KEY_MAX} keys but only got ${dbsize}"
        exit 1
    fi
}

build_rs() {
    cargo build --release --quiet --manifest-path "${BENCH_DIR}/../Cargo.toml"
}

RS_BIN="${CARGO_TARGET_DIR:-${BENCH_DIR}/../target}/release/redis-rs"

redis_version() {
    # Portable (no grep -P): BSD and GNU sed both support -E.
    redis-server --version | sed -E 's/.*v=([0-9.]+).*/\1/'
}
