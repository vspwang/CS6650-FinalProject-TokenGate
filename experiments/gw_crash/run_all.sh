#!/usr/bin/env bash
# Gateway-crash experiment (#34): strategies A (redis), B (sync), C (gossip) on the `gw-crash`
# scenario (the #32 near-quota window; gw-3 killed at 180 s, restarted at 360 s), with
# experiments/run.sh, one run after another (~13 min each).
#
#   main      REPS repetitions x A B C, TIME_SCALE=0 (comparable with #32's near-quota runs)
#   slow      1 run x A B C with TIME_SCALE=1 (TAG=slow): requests are in flight when gw-3 dies
#   holder    1 run of C on `gw-crash-holder`: gw-2, tenant-small's only holder, is killed
#
# Usage: ./experiments/gw_crash/run_all.sh [main] [slow] [holder]   (default: all three)
#
# Env: REPS (default 3), BUILD=1 to rebuild the images before the first run.
#
# The strategy order rotates each repetition (A B C, B C A, C A B), so a slow patch on the host
# doesn't always land on the same strategy. A failed run is logged and skipped; the script exits 1
# at the end if any run failed.
set -uo pipefail

cd "$(dirname "$0")/../.."

REPS=${REPS:-3}
strategies=(redis sync gossip)
build=${BUILD:-0}
failed=()
parts=("$@")
[ ${#parts[@]} -gt 0 ] || parts=(main slow holder)

run() { # run <label> <env...> -- <run.sh args...>
  local label=$1 envs=()
  shift
  while [ "$1" != -- ]; do envs+=("$1"); shift; done
  shift
  echo "=== $(date '+%H:%M:%S') $label"
  if ! env ${envs[@]+"${envs[@]}"} BUILD="$build" ./experiments/run.sh "$@"; then
    echo "!!! failed: $label"
    failed+=("$label")
  fi
  build=0
}

for part in "${parts[@]}"; do
  case $part in
    main)
      for ((rep = 1; rep <= REPS; rep++)); do
        shift_by=$(((rep - 1) % ${#strategies[@]}))
        for s in "${strategies[@]:shift_by}" "${strategies[@]:0:shift_by}"; do
          run "main $s r$rep" -- "$s" gw-crash "$rep"
        done
      done ;;
    slow)
      for s in "${strategies[@]}"; do
        run "slow $s r1" TIME_SCALE=1 TAG=slow -- "$s" gw-crash 1
      done ;;
    holder) run "holder gossip r1" -- gossip gw-crash-holder 1 ;;
    *) echo "unknown part: $part (main, slow, holder)" >&2; exit 2 ;;
  esac
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "failed runs: ${failed[*]}"
  exit 1
fi
echo "all runs done"
