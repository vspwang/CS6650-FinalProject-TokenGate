#!/usr/bin/env bash
# Experiment runner (#31): one strategy x one scenario x one repetition, end to end. Starts a
# fresh Compose cluster, replays a BurstGPT window (optionally transformed, e.g. a spike), fires
# the scenario's fault schedule, keeps every gateway's request log, then runs analyze.py.
#
# Usage: ./experiments/run.sh <strategy> <scenario> <rep>
#   strategy: memory | none | redis | sync | gossip      (the gateway's LIMITER)
#   scenario: a file experiments/scenarios/<scenario>.env (normal, spike, gw-crash, ...)
#   rep:      repetition number (1, 2, 3, ...) or any short tag
#
# Env overrides (win over the scenario file): N, SPEED, START, DURATION, SEED, TIME_SCALE,
# MAX_TOKENS, ON_LIMITER_ERROR, SIZING_PROMPT (C only, default 3389: the trace P99, as docs/gossip.md
# says the cluster experiments use), SYNC_INTERVAL (B's Δ, a Go duration, default 100ms), FAULTS,
# TRANSFORM, TAG (appended to the run id, for sweeps), BUILD=1 to rebuild images, KEEP=1 to leave
# the cluster up, REFILL_WAIT (seconds between the warm-up and the run; default: long enough for
# every tenant's bucket to refill).
set -euo pipefail

if [ $# -ne 3 ]; then
  sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
fi
strategy=$1
scenario=$2
rep=$3
case $strategy in
  memory | none | redis | sync | gossip) ;;
  *) echo "strategy must be memory, none, redis, sync or gossip, got: $strategy" >&2; exit 2 ;;
esac

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"
here="experiments" # relative, so no home-folder path lands in committed files
scen_file="$here/scenarios/$scenario.env"
[ -f "$scen_file" ] || { echo "no scenario file: $scen_file" >&2; exit 2; }

# The scenario file sets defaults with ': "${VAR:=value}"', so the environment wins.
# shellcheck disable=SC1090
source "$scen_file"
N=${N:-5}
SPEED=${SPEED:-6}
START=${START:-1620000}
DURATION=${DURATION:-3600}
SEED=${SEED:-42}
TIME_SCALE=${TIME_SCALE:-0}
MAX_TOKENS=${MAX_TOKENS:-none}
ON_LIMITER_ERROR=${ON_LIMITER_ERROR:-open}
SIZING_PROMPT=${SIZING_PROMPT:-3389}
SYNC_INTERVAL=${SYNC_INTERVAL:-100ms}
# The gateway silently falls back to 100ms on a value Go can't parse, so check it here.
[[ $SYNC_INTERVAL =~ ^[0-9]+(\.[0-9]+)?(ms|s)$ ]] ||
  { echo "SYNC_INTERVAL must look like 20ms or 1s, got: $SYNC_INTERVAL" >&2; exit 2; }
FAULTS=${FAULTS:-}
TRANSFORM=${TRANSFORM:-}
TAG=${TAG:-}

# One run at a time: each run restarts the shared Compose cluster (the #28 baseline too).
mkdir -p "$here/raw"
lock="$here/raw/.lock"
if [ -d "$here/baseline/raw/.lock" ]; then
  echo "a baseline run is in progress; wait for it" >&2
  exit 1
fi
if ! mkdir "$lock" 2>/dev/null; then
  echo "another run is in progress ($(cat "$lock/pid" 2>/dev/null || echo '?')); remove $lock if it is stale" >&2
  exit 1
fi
echo $$ >"$lock/pid"
fault_pid=""
cleanup() {
  [ -n "$fault_pid" ] && kill "$fault_pid" 2>/dev/null || true
  rm -rf "$lock"
}
trap cleanup EXIT

run_id="${strategy}-${scenario}-n${N}-s${SPEED}${TAG:+-$TAG}-r${rep}"
raw="$here/raw/$run_id"      # gitignored: per-request files
out="$here/results/$run_id"  # committed: summaries and analysis
rm -rf "$raw" "$out"
mkdir -p "$raw" "$out"
log() { echo "[$run_id] $*" >&2; }

# 1. Replay file for the window, then the scenario's transform (if any).
base_replay="$here/raw/replay-${START}-${DURATION}-seed${SEED}.csv"
if [ ! -f "$base_replay" ]; then
  log "generating replay file"
  go run ./cmd/tracegen -start "$START" -duration "$DURATION" -seed "$SEED" -out "$base_replay" \
    >"$here/raw/tracegen-${START}-${DURATION}-seed${SEED}.txt"
fi
replay="$base_replay"
if [ -n "$TRANSFORM" ]; then
  replay="$raw/replay.csv"
  # shellcheck disable=SC2086
  $TRANSFORM "$base_replay" "$replay"
fi
go build -o "$raw/loadgen" ./cmd/loadgen

# 2. Fresh cluster with the strategy under test.
sizing_note=""
[ "$strategy" = gossip ] && sizing_note=" SIZING_PROMPT=$SIZING_PROMPT"
[ "$strategy" = sync ] && sizing_note=" SYNC_INTERVAL=$SYNC_INTERVAL"
log "starting cluster: LIMITER=$strategy N=$N TIME_SCALE=$TIME_SCALE ON_LIMITER_ERROR=$ON_LIMITER_ERROR$sizing_note"
export LIMITER=$strategy TIME_SCALE ON_LIMITER_ERROR SIZING_PROMPT SYNC_INTERVAL
./deploy/cluster.sh "$N" down --remove-orphans >/dev/null 2>&1 || true
up_args=(up -d --wait)
[ "${BUILD:-0}" = 1 ] && up_args+=(--build)
./deploy/cluster.sh "$N" "${up_args[@]}" >/dev/null
up=0
for _ in $(seq 1 60); do
  up=$(curl -s 'http://localhost:8404/stats;csv' | awk -F, '$1=="gateways" && $2 ~ /^gw-/ && $18=="UP"' | wc -l | tr -d ' ')
  [ "$up" -ge "$N" ] && break
  sleep 1
done
[ "$up" -ge "$N" ] || { echo "only $up/$N gateways UP" >&2; exit 1; }

# 3. Warm-up, then wait until every tenant's bucket has refilled: the analysis's shadow
# buckets start full, so the real ones must too. Then clear the gateway logs.
log "warm-up"
"$raw/loadgen" -replay "$base_replay" -target http://localhost:8080 -speed 1000 -limit 200 \
  -out "$raw/warmup.csv" >/dev/null 2>&1
refill=${REFILL_WAIT:-$(python3 -c '
import sys; sys.path.insert(0, "experiments"); import analyze, math
t = analyze.load_tenants("config/tenants.yaml")
print(math.ceil(max(b / tpm for tpm, b in t.values()) * 60) + 5)')}
log "waiting ${refill}s for buckets to refill"
sleep "$refill"
# Truncate (not delete: the running gateways keep their files open) gw-1..N, and remove the
# logs of gateways above N, left by an earlier run with a bigger cluster (#37).
for i in $(seq 1 "$N"); do : >"deploy/logs/gw-$i.jsonl"; done
for ((i = N + 1; i <= 10; i++)); do rm -f "deploy/logs/gw-$i.jsonl"; done

# 4. The run, with the fault schedule (if any) started at the same moment.
export FAULT_LOG="$root/$raw/faults.jsonl"
: >"$FAULT_LOG"
if [ -n "$FAULTS" ]; then
  [ -f "$FAULTS" ] || { echo "no fault schedule: $FAULTS" >&2; exit 2; }
  cp "$FAULTS" "$raw/faults.txt"
  ./deploy/fault.sh schedule "$FAULTS" >"$raw/fault-schedule.log" 2>&1 &
  fault_pid=$!
fi
log "replay at speed $SPEED${FAULTS:+ with faults from $FAULTS}"
t0=$(date +%s)
"$raw/loadgen" -replay "$replay" -target http://localhost:8080 -speed "$SPEED" -max-tokens "$MAX_TOKENS" \
  -out "$raw/loadgen.csv" 2>&1 | grep -v -E '^loadgen: [0-9]+/[0-9]+ done' >"$out/loadgen-summary.txt"
t1=$(date +%s)
if [ -n "$fault_pid" ]; then
  if kill -0 "$fault_pid" 2>/dev/null; then
    log "fault schedule still running after the replay; stopping it"
    kill "$fault_pid" 2>/dev/null || true
  fi
  wait "$fault_pid" 2>/dev/null || true
  fault_pid=""
fi
sleep 3 # one more Prometheus scrape after the last request

# 5. Limiter-call latency from Prometheus.
label=$strategy
[ "$strategy" = memory ] && label=stub
window=$((t1 - t0 + 3))
prom_q() {
  curl -s --get http://localhost:9090/api/v1/query --data-urlencode "query=$1" |
    python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(r[0]["value"][1] if r else "nan")' 2>/dev/null ||
    echo nan
}
q() { echo "histogram_quantile($1, sum by (le) (increase(tokengate_limiter_call_duration_seconds_bucket{strategy=\"$label\",op=\"reserve\"}[${window}s])))"; }
lim_p50=$(prom_q "$(q 0.50)")
lim_p99=$(prom_q "$(q 0.99)")

for i in $(seq 1 "$N"); do cp "deploy/logs/gw-$i.jsonl" "$raw/" 2>/dev/null || true; done
# Container logs with Docker's timestamps: membership changes (C), fallback and sync lines (B).
# A restarted gateway's log holds both boots.
for i in $(seq 1 "$N"); do
  docker logs -t "tokengate-gw-$i-1" >"$raw/gw-$i.stdout.log" 2>&1 || true
done

# Strategy B's sync loop over the replay (#37): one Redis round trip per node per Δ, so the
# rate should be about N/Δ; its latency; and how often a node fell back to a fixed share (a
# failed or timed-out sync, over the containers' whole life, warm-up included).
sync_rounds_per_s="" sync_p50="" sync_p99="" sync_fallbacks=""
if [ "$strategy" = sync ]; then
  sync_rounds_per_s=$(prom_q "sum(increase(tokengate_sync_duration_seconds_count[${window}s])) / $window")
  sq() { echo "histogram_quantile($1, sum by (le) (increase(tokengate_sync_duration_seconds_bucket[${window}s])))"; }
  sync_p50=$(prom_q "$(sq 0.50)")
  sync_p99=$(prom_q "$(sq 0.99)")
  sync_fallbacks=$(cat "$raw"/gw-*.stdout.log 2>/dev/null | grep -c 'falling back to a fixed share' || true)
fi

# 6. Metadata, then the analysis.
json_str() { python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$1"; }
cat >"$out/meta.json" <<EOF
{
  "run_id": "$run_id",
  "strategy": "$strategy",
  "scenario": "$scenario",
  "rep": "$rep",
  "tag": "$TAG",
  "gateways": $N,
  "time_scale": $TIME_SCALE,
  "speed": $SPEED,
  "max_tokens": "$MAX_TOKENS",
  "on_limiter_error": "$ON_LIMITER_ERROR",
  "sizing_prompt": $SIZING_PROMPT,
  "sync_interval": "$SYNC_INTERVAL",
  "trace_start_s": $START,
  "trace_duration_s": $DURATION,
  "seed": $SEED,
  "transform": $(json_str "$TRANSFORM"),
  "faults": $(json_str "$( [ -n "$FAULTS" ] && cat "$FAULTS" || true)"),
  "replay_sha256": "$(shasum -a 256 "$replay" | cut -d' ' -f1)",
  "git_commit": "$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- . ':!experiments/results' || echo -dirty)",
  "started_unix": $t0,
  "wall_s": $((t1 - t0)),
  "refill_wait_s": $refill,
  "limiter_reserve_p50_s": "$lim_p50",
  "limiter_reserve_p99_s": "$lim_p99",
  "sync_rounds_per_s": "$sync_rounds_per_s",
  "sync_p50_s": "$sync_p50",
  "sync_p99_s": "$sync_p99",
  "sync_fallbacks": "$sync_fallbacks",
  "host": {"os": "$(uname -sr)", "cpu": "$(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m)", "docker_cpus": $(docker info --format '{{.NCPU}}'), "docker_mem_bytes": $(docker info --format '{{.MemTotal}}')}
}
EOF
python3 "$here/analyze.py" "$raw" --out "$out" --meta "$out/meta.json" --summary "$here/results/summary.csv"

[ "${KEEP:-0}" = 1 ] || ./deploy/cluster.sh "$N" down >/dev/null 2>&1
log "done: $out"
