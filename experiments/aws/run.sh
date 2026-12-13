#!/usr/bin/env bash
# AWS runner (#44): experiments/run.sh for the EC2 cluster in deploy/aws. Runs ON the client host
# (deploy/aws/setup.sh puts it in ~/tokengate; start it inside tmux). One strategy x scenario x
# repetition: stop every gateway, empty Redis, start the gateways with the strategy, wait until
# all are UP, warm up, wait for the buckets to refill, clear the logs, replay, then collect each
# gateway's logs, Prometheus's limiter latency and every host's clock offset, and write meta.json.
# analyze.py runs on the laptop afterwards: ./experiments/aws/pull.sh.
#
# Usage: ./experiments/aws/run.sh <strategy> <scenario> <rep>
#   strategy: none | memory | redis | sync | gossip
#
# Env overrides, as for experiments/run.sh: N (at most the cluster's gateways), SPEED, START,
# DURATION, SEED, TIME_SCALE, MAX_TOKENS, ON_LIMITER_ERROR, SIZING_PROMPT, SYNC_INTERVAL, TAG
# (added after "aws" in the run id), REFILL_WAIT, COST_CAP_USD (default from setup.sh: 9).
# Not here: FAULTS and TRANSFORM (no fault injection on EC2 yet).
# Exit code 3: the run would take the cluster's estimated spend past COST_CAP_USD.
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

cd "$(dirname "$0")/../.." # ~/tokengate on the client
[ -f cluster.env ] || { echo "no cluster.env: run deploy/aws/setup.sh from the laptop" >&2; exit 2; }
# shellcheck disable=SC1091
source cluster.env
here=experiments
scen_file="$here/scenarios/$scenario.env"
[ -f "$scen_file" ] || { echo "no scenario file: $scen_file" >&2; exit 2; }
# shellcheck disable=SC1090
source "$scen_file"
N=${N:-${#GW_IP[@]}}
SPEED=${SPEED:-6}
START=${START:-1620000}
DURATION=${DURATION:-3600}
SEED=${SEED:-42}
TIME_SCALE=${TIME_SCALE:-0}
MAX_TOKENS=${MAX_TOKENS:-none}
ON_LIMITER_ERROR=${ON_LIMITER_ERROR:-open}
SIZING_PROMPT=${SIZING_PROMPT:-3389}
SYNC_INTERVAL=${SYNC_INTERVAL:-100ms}
REFILL_WAIT=${REFILL_WAIT:-$REFILL_WAIT_DEFAULT}
COST_CAP_USD=${COST_CAP_USD:-$COST_CAP_USD_DEFAULT}
[[ $SYNC_INTERVAL =~ ^[0-9]+(\.[0-9]+)?(ms|s)$ ]] ||
  { echo "SYNC_INTERVAL must look like 20ms or 1s, got: $SYNC_INTERVAL" >&2; exit 2; }
[ "$N" -ge 2 ] && [ "$N" -le ${#GW_IP[@]} ] || { echo "N must be 2..${#GW_IP[@]}, got: $N" >&2; exit 2; }
[ -z "${FAULTS:-}" ] || { echo "FAULTS is not supported on EC2 (scenario $scenario sets it)" >&2; exit 2; }
[ -z "${TRANSFORM:-}" ] || { echo "TRANSFORM is not supported on EC2 (scenario $scenario sets it)" >&2; exit 2; }
tag="aws${TAG:+-$TAG}"

mkdir -p "$here/raw" "$here/results"
lock="$here/raw/.lock"
if ! mkdir "$lock" 2>/dev/null; then
  echo "another run is in progress ($(cat "$lock/pid" 2>/dev/null || echo '?')); remove $lock if it is stale" >&2
  exit 1
fi
echo $$ >"$lock/pid"
trap 'rm -rf "$lock"' EXIT

run_id="${strategy}-${scenario}-n${N}-s${SPEED}-${tag}-r${rep}"
raw="$here/raw/$run_id"
out="$here/results/$run_id"
log() { echo "[$(date '+%H:%M:%S')] [$run_id] $*" >&2; }

# Cost guard: the cluster's estimated spend after this run (setup, replay, collection).
run_s=$(awk -v d="$DURATION" -v s="$SPEED" -v r="$REFILL_WAIT" 'BEGIN { printf "%d", d / s + r + 90 }')
read -r spent after < <(awk -v h="$HOURLY_USD" -v s="$CLUSTER_START" -v n="$(date +%s)" -v r="$run_s" \
  'BEGIN { printf "%.2f %.2f\n", h * (n - s) / 3600, h * (n - s + r) / 3600 }')
log "estimated cluster spend: \$$spent so far, \$$after after this run (cap \$$COST_CAP_USD)"
if awk -v a="$after" -v c="$COST_CAP_USD" 'BEGIN { exit !(a > c) }'; then
  log "refusing: past the cost cap. Pull the results and run deploy/aws/down.sh"
  exit 3
fi

rm -rf "$raw" "$out"
mkdir -p "$raw" "$out"

# -n: never read stdin (in tmux it is the terminal; a script piped in would be eaten).
rssh() { local h=$1; shift; ssh -n -i ~/.ssh/cluster -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5 \
  -o ServerAliveInterval=15 -o LogLevel=ERROR "ec2-user@$h" "$@"; }
all() { # all <command for host i, with {i} and {ip}>: on every gateway host 0..N-1 at once
  local pids=() i bad=0 cmd
  for ((i = 0; i < N; i++)); do
    cmd=${1//\{i\}/$((i + 1))}
    rssh "${GW_IP[$i]}" "${cmd//\{ip\}/${GW_IP[$i]}}" &
    pids+=($!)
  done
  for i in "${!pids[@]}"; do wait "${pids[$i]}" || bad=1; done
  return $bad
}

# 1. Replay file (copied by setup.sh; there is no Go here to generate one).
replay="$here/raw/replay-${START}-${DURATION}-seed${SEED}.csv"
[ -f "$replay" ] || { echo "no $replay: rerun deploy/aws/setup.sh with SCENARIOS=$scenario" >&2; exit 2; }

# #44 "Budget alert on before launch": the token-budget alerts (deploy/prometheus/rules/
# token-budget.yml) must be loaded and healthy in Prometheus before the run starts.
alert_rules=$(curl -s "http://$INFRA_IP:9090/api/v1/rules?type=alert" | python3 -c '
import json, sys
groups = json.load(sys.stdin)["data"]["groups"]
rules = {r["name"]: r["health"] for g in groups if g["name"] == "tokengate-token-budget" for r in g["rules"]}
want = ("TenantNearTokenBudget", "TenantOverTokenBudget")
bad = [n for n in want if rules.get(n) not in ("ok", "unknown")]
print(json.dumps(sorted(rules)) if not bad else "", end="")
sys.exit(1 if bad else 0)') || alert_rules=""
if [ -z "$alert_rules" ]; then
  echo "token-budget alerts are not loaded in Prometheus ($INFRA_IP:9090/alerts): rerun deploy/aws/setup.sh" >&2
  exit 2
fi
log "token-budget alerts on: $alert_rules"

# 2. Fresh cluster: stop every gateway (those above N too), empty Redis, start gw-1..N.
nodes="gw-1"
for ((i = 2; i <= N; i++)); do nodes+=",gw-$i"; done
note=""
[ "$strategy" = gossip ] && note=" SIZING_PROMPT=$SIZING_PROMPT"
[ "$strategy" = sync ] && note=" SYNC_INTERVAL=$SYNC_INTERVAL"
log "starting cluster: LIMITER=$strategy N=$N TIME_SCALE=$TIME_SCALE ON_LIMITER_ERROR=$ON_LIMITER_ERROR$note"
for ip in "${GW_IP[@]}"; do rssh "$ip" '~/tokengate/gateway.sh stop' & done
wait
rssh "$INFRA_IP" '~/tokengate/infra.sh reset-redis'
all "NODE_ID=gw-{i} NODES=$nodes SEEDS=$SEEDS GOSSIP_BIND={ip} REDIS_ADDR=$INFRA_IP:6379 LIMITER=$strategy \
ON_LIMITER_ERROR=$ON_LIMITER_ERROR SYNC_INTERVAL=$SYNC_INTERVAL SIZING_PROMPT=$SIZING_PROMPT TIME_SCALE=$TIME_SCALE \
~/tokengate/gateway.sh start" || { echo "a gateway did not start" >&2; exit 1; }
up=0
for _ in $(seq 1 60); do
  up=$(curl -s 'http://localhost:8404/stats;csv' | awk -F, -v n="$N" '$1=="gateways" && $2 ~ /^gw-/ && substr($2, 4) + 0 <= n && $18=="UP"' | wc -l | tr -d ' ')
  [ "$up" -ge "$N" ] && break
  sleep 1
done
[ "$up" -ge "$N" ] || { echo "only $up/$N gateways UP" >&2; exit 1; }

# 3. Warm-up, then wait for every tenant's bucket to refill (the analysis's shadow buckets start
# full), then clear the gateway logs.
log "warm-up"
bin/loadgen -replay "$replay" -target http://localhost:8080 -speed 1000 -limit 200 \
  -out "$raw/warmup.csv" >/dev/null 2>&1
log "waiting ${REFILL_WAIT}s for buckets to refill"
sleep "$REFILL_WAIT"
all "NODE_ID=gw-{i} ~/tokengate/gateway.sh clear-log" || { echo "could not clear a gateway log" >&2; exit 1; }

# 4. The run.
: >"$raw/faults.jsonl"
log "replay at speed $SPEED"
t0=$(date +%s)
bin/loadgen -replay "$replay" -target http://localhost:8080 -speed "$SPEED" -max-tokens "$MAX_TOKENS" \
  -out "$raw/loadgen.csv" 2>&1 | grep -v -E '^loadgen: [0-9]+/[0-9]+ done' >"$out/loadgen-summary.txt"
t1=$(date +%s)
sleep 3 # one more Prometheus scrape after the last request

# 5. Limiter-call latency from Prometheus (on infra).
label=$strategy
[ "$strategy" = memory ] && label=stub
window=$((t1 - t0 + 3))
prom_q() {
  curl -s --get "http://$INFRA_IP:9090/api/v1/query" --data-urlencode "query=$1" |
    python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(r[0]["value"][1] if r else "nan")' 2>/dev/null ||
    echo nan
}
q() { echo "histogram_quantile($1, sum by (le) (increase(tokengate_limiter_call_duration_seconds_bucket{strategy=\"$label\",op=\"reserve\"}[${window}s])))"; }
lim_p50=$(prom_q "$(q 0.50)")
lim_p99=$(prom_q "$(q 0.99)")
sync_rounds_per_s="" sync_p50="" sync_p99="" sync_fallbacks=""
if [ "$strategy" = sync ]; then
  sync_rounds_per_s=$(prom_q "sum(increase(tokengate_sync_duration_seconds_count[${window}s])) / $window")
  sq() { echo "histogram_quantile($1, sum by (le) (increase(tokengate_sync_duration_seconds_bucket[${window}s])))"; }
  sync_p50=$(prom_q "$(sq 0.50)")
  sync_p99=$(prom_q "$(sq 0.99)")
fi
# Token-budget alerts that fired during the replay: seconds firing, per alert and tenant. Prometheus
# writes an ALERTS sample per firing alert at every evaluation of the group (every 5 s).
token_alerts=$(curl -s --get "http://$INFRA_IP:9090/api/v1/query" --data-urlencode \
  "query=sum by (alertname, tenant) (count_over_time(ALERTS{alertstate=\"firing\",alertname=~\"Tenant.*TokenBudget\"}[${window}s]))" |
  python3 -c '
import json, sys
out = {}
for r in json.load(sys.stdin)["data"]["result"]:
    m = r["metric"]
    out.setdefault(m["alertname"], {})[m.get("tenant", "")] = int(float(r["value"][1])) * 5
print(json.dumps(out, sort_keys=True))' 2>/dev/null) || token_alerts=null
log "token-budget alerts fired (seconds): $token_alerts"

# 6. Gateway request logs and container logs (Docker timestamps).
log "collecting logs"
for ((i = 0; i < N; i++)); do
  n=$((i + 1))
  scp -q -i ~/.ssh/cluster -o LogLevel=ERROR "ec2-user@${GW_IP[$i]}:tokengate/logs/gw-$n.jsonl" "$raw/" &
  rssh "${GW_IP[$i]}" '~/tokengate/gateway.sh logs' >"$raw/gw-$n.stdout.log" 2>&1 &
done
wait
if [ "$strategy" = sync ]; then
  sync_fallbacks=$(cat "$raw"/gw-*.stdout.log 2>/dev/null | grep -c 'falling back to a fixed share' || true)
fi

# Clock offsets (chrony against Amazon Time Sync), ms, positive = fast. analyze.py merges the
# gateways' logs in time order, so these bound how far apart two hosts' timestamps can be.
offset_cmd="chronyc tracking | awk '/^System time/ { v = \$4 * 1000; if (\$6 == \"slow\") v = -v; printf \"%.3f\", v }'"
clocks="\"client\": $(bash -c "$offset_cmd" || echo null), \"infra\": $(rssh "$INFRA_IP" "$offset_cmd" || echo null)"
azs="\"client\": \"$CLIENT_AZ\", \"infra\": \"$INFRA_AZ\""
for ((i = 0; i < N; i++)); do
  clocks+=", \"gw-$((i + 1))\": $(rssh "${GW_IP[$i]}" "$offset_cmd" || echo null)"
  azs+=", \"gw-$((i + 1))\": \"${GW_AZ[$i]}\""
done

# 7. Metadata (the same fields as experiments/run.sh, plus "aws").
cat >"$out/meta.json" <<EOF
{
  "run_id": "$run_id",
  "strategy": "$strategy",
  "scenario": "$scenario",
  "rep": "$rep",
  "tag": "$tag",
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
  "transform": "",
  "faults": "",
  "replay_sha256": "$(sha256sum "$replay" | cut -d' ' -f1)",
  "git_commit": "$GIT_COMMIT",
  "started_unix": $t0,
  "wall_s": $((t1 - t0)),
  "refill_wait_s": $REFILL_WAIT,
  "limiter_reserve_p50_s": "$lim_p50",
  "limiter_reserve_p99_s": "$lim_p99",
  "sync_rounds_per_s": "$sync_rounds_per_s",
  "sync_p50_s": "$sync_p50",
  "sync_p99_s": "$sync_p99",
  "sync_fallbacks": "$sync_fallbacks",
  "host": {"os": "$(uname -sr)", "cpu": "$INSTANCE_TYPE ($ARCH)", "docker_cpus": $(nproc), "docker_mem_bytes": $(docker info --format '{{.MemTotal}}')},
  "aws": {
    "region": "$REGION",
    "instance_type": "$INSTANCE_TYPE",
    "azs": {$azs},
    "clock_offsets_ms": {$clocks},
    "budget": ${BUDGET_JSON:-null},
    "token_alert_rules": $alert_rules,
    "token_alerts_fired_s": ${token_alerts:-null}
  }
}
EOF
python3 -m json.tool "$out/meta.json" >/dev/null || { echo "meta.json is not valid JSON" >&2; exit 1; }
log "done: $out ($(grep -c . "$raw/loadgen.csv") loadgen lines; analyze on the laptop with experiments/aws/pull.sh)"
