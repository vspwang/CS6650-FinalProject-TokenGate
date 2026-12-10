#!/usr/bin/env bash
# Single-tenant spike experiment (#33): strategies A (redis), B (sync), C (gossip) on the `spike`
# scenario (the normal window at speed 6, plus tenant-medium at 10x its quota from 200 to 300 s),
# REPS repetitions each. Runs one after another with experiments/run.sh (about 2 h for 3 reps),
# then writes each run's phases.csv with phases.py.
#
# Usage: ./experiments/spike/run_all.sh
#
# Env: REPS (default 3), BUILD=1 to rebuild the images before the first run.
#
# Order: repetition, then strategy, rotated each repetition (A B C, B C A, C A B), so a slow
# patch on the host doesn't always land on the same strategy. A failed run is logged and
# skipped; the script exits 1 at the end if any run failed.
#
# The control group is #32's near-quota runs (same window and speed, no spike); their
# phases.csv: python3 experiments/spike/phases.py experiments/raw/*-normal-n5-s6-r? --edges 200,300 --tenant tenant-medium
set -uo pipefail

cd "$(dirname "$0")/../.."

REPS=${REPS:-3}
strategies=(redis sync gossip)
build=${BUILD:-0}
failed=()

for ((rep = 1; rep <= REPS; rep++)); do
  shift_by=$(((rep - 1) % ${#strategies[@]}))
  order=("${strategies[@]:shift_by}" "${strategies[@]:0:shift_by}")
  for s in "${order[@]}"; do
    run_id="$s-spike-n5-s6-r$rep"
    echo "=== $(date '+%H:%M:%S') rep $rep, $s"
    if ! env BUILD="$build" ./experiments/run.sh "$s" spike "$rep"; then
      echo "!!! failed: $run_id"
      failed+=("$run_id")
    elif ! python3 experiments/spike/phases.py "experiments/raw/$run_id"; then
      echo "!!! phases failed: $run_id"
      failed+=("$run_id (phases)")
    fi
    build=0
  done
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "failed runs: ${failed[*]}"
  exit 1
fi
echo "all runs done"
