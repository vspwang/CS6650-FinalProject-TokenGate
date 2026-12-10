#!/usr/bin/env bash
# Normal-load experiment (#32): strategies A (redis), B (sync), C (gossip) on the `normal`
# scenario, near quota (speed 6, ~0.94x every tenant's quota) and below it (speed 3, ~0.47x),
# REPS repetitions each. Runs one after another with experiments/run.sh (about 5 h for 3 reps).
#
# Usage: ./experiments/normal/run_all.sh
#
# Env: REPS (default 3), BUILD=1 to rebuild the images before the first run.
#
# Order: repetition, then load, then strategy, with the strategy order rotated each repetition
# (A B C, B C A, C A B), so a slow patch on the host doesn't always land on the same strategy.
# A failed run is logged and skipped; the script exits 1 at the end if any run failed.
set -uo pipefail

cd "$(dirname "$0")/../.."

REPS=${REPS:-3}
strategies=(redis sync gossip)
build=${BUILD:-0}
failed=()

for ((rep = 1; rep <= REPS; rep++)); do
  shift_by=$(((rep - 1) % ${#strategies[@]}))
  order=("${strategies[@]:shift_by}" "${strategies[@]:0:shift_by}")
  for load in near below; do
    for s in "${order[@]}"; do
      if [ "$load" = near ]; then
        env_args=(SPEED=6)
      else
        env_args=(SPEED=3 TAG=below)
      fi
      echo "=== $(date '+%H:%M:%S') rep $rep, $load, $s"
      if ! env "${env_args[@]}" BUILD="$build" ./experiments/run.sh "$s" normal "$rep"; then
        echo "!!! failed: rep $rep, $load, $s"
        failed+=("$s/$load/r$rep")
      fi
      build=0
    done
  done
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "failed runs: ${failed[*]}"
  exit 1
fi
echo "all runs done"
