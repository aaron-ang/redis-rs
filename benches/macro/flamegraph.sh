#!/bin/bash
set -euo pipefail

TEST_TIME="${TEST_TIME:-30}"

FLAME_PID=""

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# out/ and ../assets/ are relative to benches/.
cd "$SCRIPT_DIR/.."
# shellcheck source=common.sh
source "${SCRIPT_DIR}/common.sh"

cleanup() {
    # Stop perf first, or the graph shows the server freeing its data as it exits.
    if [[ "${OS}" == "Linux" && -n "${FLAME_PID}" ]]; then
        kill -INT -- "-${FLAME_PID}" 2>/dev/null || true
        while pgrep -g "${FLAME_PID}" -x perf >/dev/null; do sleep 0.1; done
    fi
    stop_server
    if [[ -n "${FLAME_PID}" ]] && kill -0 "${FLAME_PID}" 2>/dev/null; then
        echo "Waiting for flamegraph to complete (PID: $FLAME_PID)..."
        wait "$FLAME_PID" 2>/dev/null || true
        FLAME_PID=""
    fi
}

trap cleanup INT TERM EXIT

require cargo redis-cli redis-server memtier_benchmark flamegraph

if [[ "${OS}" == "Linux" && "$(cat /proc/sys/kernel/kptr_restrict)" != 0 ]]; then
    echo "The kernel hides its symbols, so its frames would be [unknown]. Run: sudo sysctl kernel.kptr_restrict=0"
    exit 1
fi

run_benchmark() {
    local prefix=$1
    echo "Running benchmark for $prefix..."
    memtier \
        --key-maximum="${KEY_MAX}" \
        --ratio=0:1 \
        --data-size=1024 \
        --pipeline="${PIPELINE}" \
        --clients="${CLIENTS}" \
        --threads="${THREADS}" \
        --distinct-client-seed \
        --test-time "${TEST_TIME}"
}

# Attach flamegraph to the running server. Linux samples with perf; macOS uses dtrace (needs sudo).
start_flamegraph() {
    local output=$1
    local title=$2
    local args=(-p "${REDIS_PID}" -o "${output}" --title "${title}" --deterministic)
    if [[ "${OS}" == "Linux" ]]; then
        # setsid keeps perf out of the terminal's process group so Ctrl-C reaches only this script.
        setsid flamegraph "${args[@]}" -c "record -g" &
    else
        flamegraph "${args[@]}" &
    fi
    FLAME_PID=$!
}

echo "=== Generating Flamegraph for redis-rs ==="
export CARGO_PROFILE_RELEASE_DEBUG=true
export RUSTFLAGS="-Cforce-frame-pointers=yes"
build_rs
start_server "${RS_BIN}" --port "${PORT}" --save ""

load_data "redis-rs"
start_flamegraph ../assets/flamegraph-rs.svg "redis-rs"
run_benchmark "redis-rs"
cleanup

echo "=== Generating Flamegraph for Redis Server ==="
start_server redis-server --port "${PORT}" --save "" --appendonly no

load_data "baseline"
start_flamegraph ../assets/flamegraph-redis-server.svg "Redis v$(redis_version)"
run_benchmark "baseline"
cleanup

echo "Flamegraph generation completed!"
