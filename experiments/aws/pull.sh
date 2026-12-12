#!/usr/bin/env bash
# Copies the EC2 runs (#44) from the client host and analyzes them here, like experiments/run.sh
# does at the end of a local run: experiments/raw/<run> (gitignored), experiments/results/<run>
# and their rows in experiments/results/summary.csv. Safe to rerun, also while runs go on: the
# run in progress (no meta.json yet) is skipped.
#
# added_gw_ttft_* is measured against the EC2 `none` run(s), not the local #28 baseline.
#
# Usage: ./experiments/aws/pull.sh
#        PULL=0 ./experiments/aws/pull.sh   # only re-analyze the copies here (no cluster needed)
set -euo pipefail
# shellcheck source=deploy/aws/lib.sh
source "$(dirname "$0")/../../deploy/aws/lib.sh"
cd "$ROOT"

mkdir -p experiments/raw experiments/results
if [ "${PULL:-1}" != 0 ]; then
  check_aws
  load_hosts
  filter=(--include='*-aws*/' --include='*-aws*/**' --exclude='*')
  say "copying runs from the client"
  rsync -a -e "$SSH_CMD" "${filter[@]}" "ec2-user@$CLIENT_PUB:tokengate/experiments/raw/" experiments/raw/
  rsync -a -e "$SSH_CMD" "${filter[@]}" "ec2-user@$CLIENT_PUB:tokengate/experiments/results/" experiments/results/
fi

runs=()
for d in experiments/results/*-aws*-r*/; do
  [ -f "$d/meta.json" ] || continue
  runs+=("$(basename "$d")")
done
[ ${#runs[@]} -gt 0 ] || die "no finished EC2 runs yet"

analyze() { # analyze <run> [baseline csv]
  python3 experiments/analyze.py "experiments/raw/$1" --out "experiments/results/$1" \
    --meta "experiments/results/$1/meta.json" --summary experiments/results/summary.csv \
    --baseline "${2:-/nonexistent}" >/dev/null
}

# The no-limiter runs first: they are the others' latency baseline.
baseline=experiments/raw/aws-baseline.csv
for r in "${runs[@]}"; do
  case $r in none-*) say "analyzing $r"; analyze "$r" ;; esac
done
python3 - "$baseline" <<'EOF'
import csv, sys
rows = [r for r in csv.DictReader(open("experiments/results/summary.csv"))
        if r["strategy"] == "none" and "-aws" in r["run_id"]]
with open(sys.argv[1], "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=rows[0].keys() if rows else ["run_id"])
    w.writeheader()
    w.writerows(rows)
EOF
for r in "${runs[@]}"; do
  case $r in none-*) ;; *) say "analyzing $r"; analyze "$r" "$baseline" ;; esac
done
say "analyzed ${#runs[@]} runs: ${runs[*]}"
