#!/usr/bin/env bash
# Regenerate redis-8.12-binary-keys.rdb: keys of every type whose names are
# not UTF-8, in two databases, the dataset tests/it/binary_keys.rs checks: a
# list whose name holds a NUL, a string with an expiry in 2100, so it
# loads live, and one whose name is too long to be held inline.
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

# redis-cli reads each line as Redis' `sdssplitargs` does, so "\xff" in
# double quotes is that byte, a NUL too.
redis-cli -s "${SOCK}" >/dev/null <<'COMMANDS'
set "\xff" v
rpush "\xfe\x00l" a "\xff"
zadd "\x80z" 1 m
xadd "\xffs" 1-1 f v
set "\xfft" t pxat 4102444800000
set "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff" long
select 1
set "\xfe\xff" one
save
COMMANDS

cp "${WORK}/dump.rdb" "${OUT_DIR}/redis-8.12-binary-keys.rdb"
