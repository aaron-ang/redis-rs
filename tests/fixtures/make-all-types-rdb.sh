#!/usr/bin/env bash
# Regenerate redis-8.12-all-types.rdb: one key per value type and encoding
# that redis-rs loads. Needs redis-server and redis-cli on PATH.
set -euo pipefail

OUT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PORT="${PORT:-6421}"
WORK="$(mktemp -d)"
trap 'redis-cli -p "${PORT}" shutdown nosave >/dev/null 2>&1 || true; rm -rf "${WORK}"' EXIT

# Small node limits force multi-node lists and streams; depth 1 compresses
# inner list nodes with LZF; LFU makes Redis write FREQ opcodes.
redis-server --port "${PORT}" --dir "${WORK}" --dbfilename dump.rdb --daemonize yes --save "" \
    --list-max-listpack-size 4 --list-compress-depth 1 --stream-node-max-entries 3 \
    --maxmemory-policy allkeys-lfu --enable-debug-command yes >/dev/null
until redis-cli -p "${PORT}" ping >/dev/null 2>&1; do sleep 0.1; done

c() { redis-cli -p "${PORT}" "$@" >/dev/null; }
repeat() { printf "%${2}s" "" | tr ' ' "$1"; }

c set str hello
c set int -42
c set big "$(printf 'abc%.0s' $(seq 300))"
c set bin "$(printf 'caf\xc3\xa9')"
c set ttlkey v ex 100000
c rpush small a 1 -5 b
for i in $(seq 40); do c rpush long "item-${i}-$(repeat x "${i}")"; done
c debug quicklist-packed-threshold 100
c rpush plain short "$(repeat p 500)" tail
c zadd zsmall 1.5 a 2 b -3 c
for i in $(seq 200); do c zadd zbig "${i}" "m${i}"; done
c zadd zbig inf top -inf bottom 0.125 frac
c xadd s1 1-1 f v
for i in $(seq 10); do c xadd s2 "$((1700000000000 + i))-0" name "n${i}" count "${i}"; done
c xadd s2 1700000000011-0 other field
c xdel s2 1700000000003-0
c xadd s3 5-1 a 1
c xdel s3 5-1
redis-cli -p "${PORT}" -n 1 set otherdb x >/dev/null
c save

cp "${WORK}/dump.rdb" "${OUT_DIR}/redis-8.12-all-types.rdb"
