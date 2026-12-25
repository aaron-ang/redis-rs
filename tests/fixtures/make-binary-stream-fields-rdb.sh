#!/usr/bin/env bash
# Regenerate redis-8.12-binary-stream-fields.rdb: streams whose fields and
# values are not UTF-8, the same dataset tests/it/binary_stream_fields.rs
# writes. Needs redis-server and redis-cli on PATH.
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

# Entries whose fields differ from their node's first, so saved with them.
c xadd small 1-1 $'\xff' v
c xadd small 1-2 f $'\xff'
c xadd small 1-3 $'\x80a' $'\xfe' $'\xff' 12
# A stream trimmed to its last entry.
c xadd trimmed 1-1 $'\xff' a
c xadd trimmed maxlen 1 1-2 $'\xfe' b
# Entries with their node's fields, saved without them, over several nodes.
fe=$'\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe\xfe'
for i in $(seq 0 299); do c xadd big "$((i + 1))-1" $'\xff' "${fe}${i}" n "${i}"; done
c save

cp "${WORK}/dump.rdb" "${OUT_DIR}/redis-8.12-binary-stream-fields.rdb"
