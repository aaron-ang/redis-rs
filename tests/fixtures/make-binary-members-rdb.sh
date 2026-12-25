#!/usr/bin/env bash
# Regenerate redis-8.12-binary-members.rdb: sorted sets and a geo set whose
# members are not UTF-8, the same dataset tests/it/binary_members.rs writes.
# Needs redis-server and redis-cli on PATH.
set -euo pipefail

OUT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK="$(mktemp -d)"
# A socket in a fresh directory, so the commands and the shutdown reach
# only the server started here.
SOCK="${WORK}/redis.sock"
trap 'redis-cli -s "${SOCK}" shutdown nosave >/dev/null 2>&1 || true; rm -rf "${WORK}"' EXIT

redis-server --port 0 --unixsocket "${SOCK}" --dir "${WORK}" --dbfilename dump.rdb \
    --daemonize yes --save "" >/dev/null
until redis-cli -s "${SOCK}" ping >/dev/null 2>&1; do sleep 0.1; done

c() { redis-cli -s "${SOCK}" "$@" >/dev/null; }

# Saved as a listpack.
c zadd small 1 $'\xff' 2 $'\x80a'
c geoadd g 13.361389 38.115556 $'\xffP'
# More members than zset-max-listpack-entries, so saved as a skiplist.
big=()
for i in $(seq 0 199); do big+=("${i}" $'\xff'"${i}"); done
c zadd big "${big[@]}"
c save

cp "${WORK}/dump.rdb" "${OUT_DIR}/redis-8.12-binary-members.rdb"
