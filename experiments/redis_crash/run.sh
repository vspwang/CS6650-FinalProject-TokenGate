#!/usr/bin/env bash
# Redis-crash experiment (#35): replays a steady over-quota BurstGPT window through the Compose
# cluster, kills Redis mid-run, restarts it, and keeps the logs and the kill/restart times.
#
# Usage: ./experiments/redis_crash/run.sh <run>
#   run: a-closed  (LIMITER=redis ON_LIMITER_ERROR=closed)
#        a-open    (LIMITER=redis ON_LIMITER_ERROR=open)
#        b-sync    (LIMITER=sync, default Δ)
#
# Timeline from the first send: 0-60 s warm-up, 60-120 s steady, docker kill Redis at 120 s,
# 120-180 s outage, docker start Redis at 180 s, 180-240 s recovery.
#
# Env overrides: N (gateways, default 5), SPEED (10), START (trace second, 3708000), SEED (42),
# KILL_AT / OUTAGE (120 / 60 s), BUILD=1 to rebuild images, KEEP=1 to leave the cluster up.
# Then: python3 experiments/redis_crash/analyze.py (reads the compressed copies in logs/<run>/)
set -euo pipefail

if [ $# -ne 1 ]; then
  sed -n '2,14p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
fi
run=$1
case $run in
  a-closed) limiter=redis on_err=closed ;;
  a-open) limiter=redis on_err=open ;;
  b-sync) limiter=sync on_err=open ;; # B never returns a limiter error; the value is unused
  *) echo "run must be a-closed, a-open or b-sync, got: $run" >&2; exit 2 ;;
esac

root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"
here="experiments/redis_crash" # relative, so no home-folder path lands in committed files

lock="$here/raw/.lock"
mkdir -p "$here/raw"
if ! mkdir "$lock" 2>/dev/null; then
  echo "another run is in progress ($(cat "$lock/pid" 2>/dev/null || echo '?')); remove $lock if it is stale" >&2
  exit 1
fi
echo $$ >"$lock/pid"
trap 'rm -rf "$lock"' EXIT

N=${N:-5}
SPEED=${SPEED:-10}
START=${START:-3708000}
SEED=${SEED:-42}
KILL_AT=${KILL_AT:-120}
OUTAGE=${OUTAGE:-60}
WALL=$((KILL_AT + OUTAGE + 60)) # one minute of recovery
DURATION=$((WALL * SPEED))      # trace seconds

raw="$here/raw/$run" # per-request files and container logs
rm -rf "$raw"
mkdir -p "$raw"
now_ns() { python3 -c 'import time; print(time.time_ns())'; }

# 1. Replay file for the window (timestamps start at 0).
replay="$here/raw/replay-${START}-${DURATION}-seed${SEED}.csv"
if [ ! -f "$replay" ]; then
  go run ./cmd/tracegen -start "$START" -duration "$DURATION" -seed "$SEED" -out "$replay" >"$here/raw/tracegen-${START}-${DURATION}.txt"
fi
go build -o "$raw/loadgen" ./cmd/loadgen

# 2. Fresh cluster (fresh, empty Redis). TIME_SCALE=0: the mock doesn't sleep, so latency is
# the LB + gateway + limiter, and a reservation is reconciled right after it is taken.
export LIMITER=$limiter ON_LIMITER_ERROR=$on_err TIME_SCALE=0
unset SYNC_INTERVAL # B: default Δ
./deploy/cluster.sh "$N" down --remove-orphans >/dev/null 2>&1 || true
up_args=(up -d --wait)
[ "${BUILD:-0}" = 1 ] && up_args+=(--build)
./deploy/cluster.sh "$N" "${up_args[@]}" >/dev/null
for _ in $(seq 1 60); do
  up=$(curl -s 'http://localhost:8404/stats;csv' | awk -F, '$1=="gateways" && $2 ~ /^gw-/ && $18=="UP"' | wc -l | tr -d ' ')
  [ "$up" -ge "$N" ] && break
  sleep 1
done
[ "$up" -ge "$N" ] || { echo "only $up/$N gateways UP" >&2; exit 1; }
redis_id=$(./deploy/cluster.sh "$N" ps -q redis)
for i in $(seq 1 "$N"); do : >"deploy/logs/gw-$i.jsonl"; done

# 3. The run: the first minute of the replay is the warm-up. loadgen sends at
# start + timestamp/speed, so the kill and restart are timed from its start.
"$raw/loadgen" -replay "$replay" -target http://localhost:8080 -speed "$SPEED" -max-tokens none \
  -out "$raw/loadgen.csv" >"$raw/loadgen-summary.txt" 2>&1 &
lg=$!
t0=$(now_ns)
echo "$run: load started; killing Redis in ${KILL_AT}s"

sleep "$KILL_AT"
kill_ns=$(now_ns)
docker kill "$redis_id" >/dev/null
kill_done_ns=$(now_ns)
echo "$run: Redis killed; restarting in ${OUTAGE}s"

sleep "$OUTAGE"
restart_ns=$(now_ns)
docker start "$redis_id" >/dev/null
restart_done_ns=$(now_ns)
until docker exec "$redis_id" redis-cli ping 2>/dev/null | grep -q PONG; do sleep 0.05; done
ready_ns=$(now_ns)
echo "$run: Redis restarted; waiting for the replay to finish"

wait "$lg"
t1=$(now_ns)
sleep 2

# 4. Logs: per-request JSONL and each container's stdout (B logs fallback / recovery there).
cp deploy/logs/gw-*.jsonl "$raw/"
for i in $(seq 1 "$N"); do
  ./deploy/cluster.sh "$N" logs -t --no-color --no-log-prefix "gw-$i" >"$raw/gw-$i.stdout.log" 2>&1
done
./deploy/cluster.sh "$N" logs -t --no-color --no-log-prefix redis >"$raw/redis.stdout.log" 2>&1
rm -f "$raw/loadgen"

cat >"$raw/meta.json" <<EOF
{
  "run": "$run",
  "limiter": "$limiter",
  "on_limiter_error": "$on_err",
  "sync_interval": "$([ "$limiter" = sync ] && echo 100ms || echo)",
  "gateways": $N,
  "time_scale": 0,
  "speed": $SPEED,
  "trace_start_s": $START,
  "trace_duration_s": $DURATION,
  "seed": $SEED,
  "replay_sha256": "$(shasum -a 256 "$replay" | cut -d' ' -f1)",
  "git_commit": "$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- . ':!experiments/redis_crash' || echo -dirty)",
  "load_start_ns": $t0,
  "kill_ns": $kill_ns,
  "kill_done_ns": $kill_done_ns,
  "restart_ns": $restart_ns,
  "restart_done_ns": $restart_done_ns,
  "redis_ready_ns": $ready_ns,
  "load_end_ns": $t1,
  "host": {"os": "$(uname -sr)", "cpu": "$(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m)", "docker_cpus": $(docker info --format '{{.NCPU}}'), "docker_mem_bytes": $(docker info --format '{{.MemTotal}}')}
}
EOF

[ "${KEEP:-0}" = 1 ] || ./deploy/cluster.sh "$N" down >/dev/null 2>&1
"$here/archive.sh" "$run"
echo "done: $run ($raw, archived to $here/logs/$run)"
