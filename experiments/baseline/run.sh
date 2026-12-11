#!/usr/bin/env bash
# No-limiter latency baseline (#28): replays a BurstGPT window through the Compose cluster with
# LIMITER=none and keeps the loadgen results, the gateway logs and a summary row.
#
# Usage: ./experiments/baseline/run.sh <setting> <rep>
#   setting: overhead  (mock workers don't sleep: TIME_SCALE=0, so latency is LB + gateway + proxy)
#            realistic (mock workers in real time: TIME_SCALE=1)
#   rep:     repetition number (1, 2, 3, ...)
#
# Env overrides: N (gateways, default 5), SPEED (default 6), START / DURATION (trace window in
# trace seconds, default 1620000 / 3600), SEED (42), BUILD=1 to rebuild images, KEEP=1 to leave
# the cluster up afterwards.
set -euo pipefail

if [ $# -ne 2 ]; then
  sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
fi
setting=$1
rep=$2
case $setting in
  overhead) time_scale=0 ;;
  realistic) time_scale=1 ;;
  *) echo "setting must be overhead or realistic, got: $setting" >&2; exit 2 ;;
esac

root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"
here="experiments/baseline" # relative, so no home-folder path lands in committed files

# One run at a time: each run restarts the shared Compose cluster.
lock="$here/raw/.lock"
mkdir -p "$here/raw"
if ! mkdir "$lock" 2>/dev/null; then
  echo "another baseline run is in progress ($(cat "$lock/pid" 2>/dev/null || echo '?')); remove $lock if it is stale" >&2
  exit 1
fi
echo $$ >"$lock/pid"
trap 'rm -rf "$lock"' EXIT

N=${N:-5}
SPEED=${SPEED:-6}
START=${START:-1620000}
DURATION=${DURATION:-3600}
SEED=${SEED:-42}

run_id="${setting}-n${N}-s${SPEED}-r${rep}"
raw="$here/raw/$run_id"            # gitignored: per-request files
out="$here/results/$run_id"        # committed: summaries
rm -rf "$raw" "$out"
mkdir -p "$raw" "$out"

# 1. Replay file for the window (timestamps start at 0). Reuses the cached raw trace.
replay="$here/raw/replay-${START}-${DURATION}-seed${SEED}.csv"
if [ ! -f "$replay" ]; then
  go run ./cmd/tracegen -start "$START" -duration "$DURATION" -seed "$SEED" -out "$replay" >"$here/raw/tracegen-${START}-${DURATION}.txt"
fi
go build -o "$raw/loadgen" ./cmd/loadgen

# 2. Fresh cluster with the no-op limiter.
export LIMITER=none TIME_SCALE=$time_scale
./deploy/cluster.sh "$N" down --remove-orphans >/dev/null 2>&1 || true
up_args=(up -d --wait)
[ "${BUILD:-0}" = 1 ] && up_args+=(--build)
./deploy/cluster.sh "$N" "${up_args[@]}" >/dev/null
# Wait until HAProxy sees all N gateways UP.
for _ in $(seq 1 60); do
  up=$(curl -s 'http://localhost:8404/stats;csv' | awk -F, '$1=="gateways" && $2 ~ /^gw-/ && $18=="UP"' | wc -l | tr -d ' ')
  [ "$up" -ge "$N" ] && break
  sleep 1
done
[ "$up" -ge "$N" ] || { echo "only $up/$N gateways UP" >&2; exit 1; }

# 3. Warm-up (connections, goroutines, page cache), then clear the gateway logs.
"$raw/loadgen" -replay "$replay" -target http://localhost:8080 -speed 1000 -limit 200 \
  -out "$raw/warmup.csv" >/dev/null 2>&1
sleep 2
# Truncate (not delete: the running gateways keep their files open) gw-1..N, and remove the
# logs of gateways above N, left by an earlier run with a bigger cluster (#37).
for i in $(seq 1 "$N"); do : >"deploy/logs/gw-$i.jsonl"; done
for ((i = N + 1; i <= 10; i++)); do rm -f "deploy/logs/gw-$i.jsonl"; done

# 4. The run.
t0=$(date +%s)
"$raw/loadgen" -replay "$replay" -target http://localhost:8080 -speed "$SPEED" -max-tokens none \
  -out "$raw/loadgen.csv" 2>&1 | grep -v -E '^loadgen: [0-9]+/[0-9]+ done' >"$out/loadgen-summary.txt"
t1=$(date +%s)
sleep 3 # one more Prometheus scrape after the last request

# 5. Limiter-call latency from Prometheus (sanity check: ~0 for none).
window=$((t1 - t0 + 3))
prom_q() {
  curl -s --get http://localhost:9090/api/v1/query --data-urlencode "query=$1" |
    python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(r[0]["value"][1] if r else "nan")'
}
lim_p50=$(prom_q "histogram_quantile(0.50, sum by (le) (increase(tokengate_limiter_call_duration_seconds_bucket{strategy=\"none\",op=\"reserve\"}[${window}s])))")
lim_p99=$(prom_q "histogram_quantile(0.99, sum by (le) (increase(tokengate_limiter_call_duration_seconds_bucket{strategy=\"none\",op=\"reserve\"}[${window}s])))")

for i in $(seq 1 "$N"); do cp "deploy/logs/gw-$i.jsonl" "$raw/"; done

# 6. Metadata, then the summary row.
cat >"$out/meta.json" <<EOF
{
  "run_id": "$run_id",
  "setting": "$setting",
  "limiter": "none",
  "gateways": $N,
  "time_scale": $time_scale,
  "speed": $SPEED,
  "trace_start_s": $START,
  "trace_duration_s": $DURATION,
  "seed": $SEED,
  "replay_sha256": "$(shasum -a 256 "$replay" | cut -d' ' -f1)",
  "git_commit": "$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- . ':!experiments/baseline/results' || echo -dirty)",
  "started_unix": $t0,
  "wall_s": $((t1 - t0)),
  "limiter_reserve_p50_s": "$lim_p50",
  "limiter_reserve_p99_s": "$lim_p99",
  "host": {"os": "$(uname -sr)", "cpu": "$(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m)", "docker_cpus": $(docker info --format '{{.NCPU}}'), "docker_mem_bytes": $(docker info --format '{{.MemTotal}}')}
}
EOF
python3 "$here/summarize.py" "$raw" "$out/meta.json" "$here/results/summary.csv"

[ "${KEEP:-0}" = 1 ] || ./deploy/cluster.sh "$N" down >/dev/null 2>&1
echo "done: $run_id"
