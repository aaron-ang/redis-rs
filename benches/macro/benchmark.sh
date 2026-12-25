#!/bin/bash
set -euo pipefail

TEST_TIME="${TEST_TIME:-60}"
CLIENTS="${CLIENTS:-50}"
THREADS="${THREADS:-6}"
PIPELINE="${PIPELINE:-10}"
LATENCY_CLIENTS="${LATENCY_CLIENTS:-50}"
LATENCY_THREADS="${LATENCY_THREADS:-4}"
# Which servers to benchmark: any of "rs", "redis".
TARGETS="${TARGETS:-rs redis}"
# Redis I/O threads (Redis >= 6). Unset: Redis default, all work on one thread.
REDIS_IO_THREADS="${REDIS_IO_THREADS:-}"
# Our I/O threads, counted the same way. Unset: all work on one thread.
RS_IO_THREADS="${RS_IO_THREADS:-}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# out/ and ../assets/ are relative to benches/.
cd "$SCRIPT_DIR/.."
# shellcheck source=common.sh
source "${SCRIPT_DIR}/common.sh"

trap stop_server INT TERM EXIT

require redis-cli memtier_benchmark
wants() { [[ " ${TARGETS} " == *" $1 "* ]]; }

if wants rs; then
    require cargo
fi
if wants redis; then
    require redis-server
fi

run_throughput_benchmark() {
    local prefix=$1
    echo "Running throughput benchmark for ${prefix}..."
    memtier \
        --hide-histogram \
        --pipeline="${PIPELINE}" \
        --clients="${CLIENTS}" \
        --threads="${THREADS}" \
        --key-maximum="${KEY_MAX}" \
        --ratio=0:1 \
        --data-size=1024 \
        --distinct-client-seed \
        --test-time "${TEST_TIME}" \
        | tee "out/${prefix}_throughput.log"
}

run_latency_benchmark() {
    local prefix=$1
    echo "Running latency benchmark for ${prefix}..."
    memtier \
        --hide-histogram \
        --clients="${LATENCY_CLIENTS}" \
        --threads="${LATENCY_THREADS}" \
        --key-maximum="${KEY_MAX}" \
        --ratio=0:1 \
        --data-size=1024 \
        --distinct-client-seed \
        --test-time "${TEST_TIME}" \
        --hdr-file-prefix="out/${prefix}" \
        | tee "out/${prefix}_latency.log"
}

run_suite() {
    local prefix=$1
    load_data "${prefix}" --pipeline="${PIPELINE}" --clients="${CLIENTS}" --threads="${THREADS}"
    run_throughput_benchmark "${prefix}"
    run_latency_benchmark "${prefix}"
    stop_server
}

mkdir -p out

OURS="redis-rs"
BASELINE="redis v$(redis_version 2>/dev/null || echo unknown)"
REDIS_ARGS=(--port "${PORT}" --save "" --appendonly no)
if [[ -n "${REDIS_IO_THREADS}" ]]; then
    REDIS_ARGS+=(--io-threads "${REDIS_IO_THREADS}")
    BASELINE="${BASELINE} io-threads ${REDIS_IO_THREADS}"
fi

RS_ARGS=(--port "${PORT}" --save "")
if [[ -n "${RS_IO_THREADS}" ]]; then
    RS_ARGS+=(--io-threads "${RS_IO_THREADS}")
    OURS="${OURS} io-threads ${RS_IO_THREADS}"
fi

if wants rs; then
    echo "=== Benchmark: ${OURS} ==="
    build_rs
    start_server "${RS_BIN}" "${RS_ARGS[@]}"
    run_suite "${OURS}"
fi

if wants redis; then
    echo "=== Benchmark: ${BASELINE} ==="
    start_server redis-server "${REDIS_ARGS[@]}"
    run_suite "${BASELINE}"
fi

echo "=== Summary (Totals: ops/sec, ..., avg latency, p50, p99, p99.9, KB/sec) ==="
for f in out/*_throughput.log out/*_latency.log; do
    [[ -f "${f}" ]] && printf '%-40s %s\n' "$(basename "${f}")" "$(grep '^Totals' "${f}" | tail -1)"
done

# Chart every latency run in out/, so separate invocations (e.g. a REDIS_IO_THREADS run) share one chart.
shopt -s nullglob
HDR_FILES=(out/*_FULL_RUN_1.txt)
shopt -u nullglob
if [[ "${#HDR_FILES[@]}" -gt 0 ]]; then
    echo "=== Generating latency chart ==="
    uv run "$SCRIPT_DIR/plot_latency.py" "${HDR_FILES[@]}" -o ../assets/latency.png
fi

echo "Benchmark completed!"
