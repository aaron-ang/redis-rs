#!/usr/bin/env bash
# Regenerate redis-8.12-idmp.rdb: streams carrying the idempotent-producer
# (IDMP) state of XADD ... IDMP and IDMPAUTO. Needs redis-server and
# redis-cli on PATH.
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

# An IID expires once its entry's millisecond is IDMP-DURATION seconds in
# the past. "old" is stamped with the clock, so with a duration of a second
# it is saved, and has expired by the time the file is loaded. The entry at a far-future ID makes every later "*"
# follow it, so the IIDs after it never expire.
c xadd s 1-0 f v
c xcfgset s idmp-duration 1 idmp-maxsize 50
c xadd s idmp old i0 '*' f v
c xadd s 4000000000000-0 f v
c xadd s idmp p1 i1 '*' f v
c xadd s idmp p1 i2 '*' f v
c xadd s idmp p1 i1 '*' f v
c xadd s idmpauto p2 '*' a 1 b 2
# A stream with no IDMP state but a non-default IDMP-MAXSIZE.
c xadd t 1-0 f v
c xcfgset t idmp-maxsize 7
c save

cp "${WORK}/dump.rdb" "${OUT_DIR}/redis-8.12-idmp.rdb"
