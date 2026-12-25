#!/usr/bin/env bash
# Regenerate redis-8.12-binary-elements.rdb: lists whose elements are not
# UTF-8, the same dataset tests/it/binary_elements.rs writes. Needs
# redis-server and redis-cli on PATH.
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

# Saved as one listpack node.
c rpush small $'\xff' $'\x80a' 12
# Larger than a listpack holds, so saved as several packed nodes.
big=()
for i in $(seq 0 499); do big+=($'\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff'"${i}"); done
c rpush big "${big[@]}"
# An element larger than a listpack node, so saved as a plain node.
c rpush plain "$(printf '\xfe%.0s' $(seq 1 10000))" $'\xff'
c save

cp "${WORK}/dump.rdb" "${OUT_DIR}/redis-8.12-binary-elements.rdb"
