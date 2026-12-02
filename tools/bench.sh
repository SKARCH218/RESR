#!/usr/bin/env bash
# Runs every SDK's diamond_test example against tools/mock_plugin.py (no Minecraft needed)
# and prints one conformance + round-trip latency line per language.
#
#   tools/bench.sh                 # all SDKs
#   tools/bench.sh py go rs        # a subset
#   COUNT=1000 tools/bench.sh
#
# Needs a Redis at $RESR_REDIS_URI (default redis://127.0.0.1:6379), python3 with
# `redis` + `msgpack`, and the toolchain of each SDK you benchmark.
set -u
cd "$(dirname "$0")/.."

export RESR_SERVER_ID="${RESR_SERVER_ID:-bench}"
export RESR_REDIS_URI="${RESR_REDIS_URI:-redis://127.0.0.1:6379}"
COUNT="${COUNT:-500}"
PYTHON="${PYTHON:-python3}"
LOG_DIR="$(mktemp -d)"
[ $# -eq 0 ] && set -- py js bun go kt rs cpp

build() { # prints nothing on success, the build log on failure
  if ! "$@" >"$LOG_DIR/build.log" 2>&1; then cat "$LOG_DIR/build.log"; return 1; fi
}

for sdk in "$@"; do
  case "$sdk" in
    py)  build true;                                       cmd=(env PYTHONPATH=py "$PYTHON" py/examples/diamond_test.py) ;;
    js)  build sh -c 'cd js && npm install --silent && npx tsc'; cmd=(node js/dist/examples/diamond_test.js) ;;
    bun) build sh -c 'cd js && bun install --silent';      cmd=(bun run js/examples/diamond_test.ts) ;;
    go)  build sh -c 'cd go && go build -o bin/diamond_test ./cmd/diamond_test'; cmd=(go/bin/diamond_test) ;;
    kt)  build sh -c 'cd kt && ./gradlew -q installDist';  cmd=(kt/build/install/RESR-Script-kt/bin/RESR-Script-kt) ;;
    rs)  build sh -c 'cd rs && cargo build --release --example diamond_test'; cmd=(rs/target/release/examples/diamond_test) ;;
    cpp) build sh -c 'cmake -S c-pp -B c-pp/build && cmake --build c-pp/build -j'; cmd=(c-pp/build/diamond_test) ;;
    *)   echo "[$sdk] unknown SDK (expected: py js bun go kt rs cpp)"; continue ;;
  esac || { echo "[$sdk] SKIP: build failed"; continue; }

  "$PYTHON" - <<PY
import os, redis
redis.Redis.from_url(os.environ["RESR_REDIS_URI"]).delete("resr:rules:" + os.environ["RESR_SERVER_ID"])
PY
  "${cmd[@]}" >"$LOG_DIR/$sdk.log" 2>&1 &
  pid=$!
  "$PYTHON" tools/mock_plugin.py --label "$sdk" --count "$COUNT" \
    --server-id "$RESR_SERVER_ID" --redis-uri "$RESR_REDIS_URI" || tail -n 5 "$LOG_DIR/$sdk.log"
  pkill -TERM -P "$pid" 2>/dev/null; kill -TERM "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
done
