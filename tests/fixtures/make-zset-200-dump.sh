#!/usr/bin/env bash
# Regenerate redis-8.12-zset-200.dump: Redis' DUMP of a sorted set of 200
# members, m0 to m199, each scored by its number modulo 50, so members of
# different lengths share each score. That is too many for a listpack, so
# Redis saves it as RDB type ZSET_2, from its last member to its first.
# Needs redis-server and redis-cli on PATH.
set -euo pipefail

OUT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK="$(mktemp -d)"
# A socket in a fresh directory, so the commands and the shutdown reach
# only the server started here.
SOCK="${WORK}/redis.sock"
trap 'redis-cli -s "${SOCK}" shutdown nosave >/dev/null 2>&1 || true; rm -rf "${WORK}"' EXIT

redis-server --port 0 --unixsocket "${SOCK}" --dir "${WORK}" \
    --daemonize yes --save "" >/dev/null
until redis-cli -s "${SOCK}" ping >/dev/null 2>&1; do sleep 0.1; done

args=()
for i in $(seq 0 199); do args+=("$((i % 50))" "m${i}"); done
redis-cli -s "${SOCK}" zadd big "${args[@]}" >/dev/null
# --raw prints the payload as it is, and -D "" puts nothing after it.
redis-cli -s "${SOCK}" -D "" --raw dump big >"${OUT_DIR}/redis-8.12-zset-200.dump"
