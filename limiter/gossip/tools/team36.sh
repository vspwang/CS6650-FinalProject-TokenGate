#!/usr/bin/env bash
set -euo pipefail

if [ $# -lt 3 ] || [ $# -gt 4 ]; then
  echo "usage: limiter/gossip/tools/team36.sh normal|worst 2v3|3v2 <rep> [long]   (from the root of a team clone with experiments/run.sh)" >&2
  exit 2
fi
workload=$1
cut=$2
rep=$3
length=${4:-}
tools=limiter/gossip/tools
case $workload in
  normal) scenario=partition ;;
  worst) scenario=partition-worst ;;
  *) echo "workload must be normal or worst, got: $workload" >&2; exit 2 ;;
esac
case $cut in
  2v3) faults=experiments/scenarios/partition.faults ;;
  3v2) faults=$tools/partition-3v2.faults ;;
  *) echo "cut must be 2v3 or 3v2, got: $cut" >&2; exit 2 ;;
esac
case $length in
  "") tag=$cut ;;
  long) faults=$tools/partition-long-$cut.faults; tag=long-$cut; export DURATION=${DURATION:-7200} ;;
  *) echo "the fourth argument must be long or nothing, got: $length" >&2; exit 2 ;;
esac
for f in experiments/run.sh "experiments/scenarios/$scenario.env" "$faults" "$tools/cut36.py" "$tools/tenants_worstcase.yaml" "$tools/holders/main.go"; do
  [ -e "$f" ] || { echo "missing $f: run from the root of a team clone that has experiments/run.sh (#72) and C's tools" >&2; exit 1; }
done
git diff --quiet -- config/tenants.yaml || { echo "config/tenants.yaml has local changes; restore it first" >&2; exit 1; }

export FAULTS=$faults TAG=$tag SIZING_PROMPT=${SIZING_PROMPT:-3389}
source "experiments/scenarios/$scenario.env"
N=${N:-5}
SPEED=${SPEED:-6}
TIME_SCALE=${TIME_SCALE:-0}
run_id="gossip-${scenario}-n${N}-s${SPEED}-${TAG}-r${rep}"

if [ "$workload" = worst ]; then
  backup=$(mktemp)
  cp config/tenants.yaml "$backup"
  trap 'cp "$backup" config/tenants.yaml; rm -f "$backup"' EXIT
  cp "$tools/tenants_worstcase.yaml" config/tenants.yaml
fi

./experiments/run.sh gossip "$scenario" "$rep"

raw=experiments/raw/$run_id
out=experiments/results/$run_id
nodes=$(printf 'gw-%d,' $(seq 1 "$N"))
go run "./$tools/holders" -tenants config/tenants.yaml -sizing "$SIZING_PROMPT" -nodes "${nodes%,}" >"$out/holders.json"
python3 "$tools/cut36.py" --logs "$raw" --events "$raw/faults.jsonl" --holders "$out/holders.json" \
  --loadgen "$raw/loadgen.csv" --time-scale "$TIME_SCALE" --json "$out/cut36.json" >"$out/cut36.txt"
echo "[$run_id] per-side cells: $out/cut36.txt" >&2
