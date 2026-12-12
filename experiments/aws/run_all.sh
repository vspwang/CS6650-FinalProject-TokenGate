#!/usr/bin/env bash
# EC2 runs for #44, on the client host (inside tmux): the #32 near-quota window (`normal`, N=5,
# speed 6, TIME_SCALE=0) so the results line up with the local cluster's, ~12.5 min each.
#
#   baseline  1 run with LIMITER=none: the EC2 latency baseline (added_gw_ttft for the others)
#   main      REPS repetitions x A (redis), B (sync), C (gossip)
#
# Usage: ./experiments/aws/run_all.sh [baseline] [main]   (default: both, ~2 h 10 min with REPS=3)
# Env: REPS (default 3).
#
# The strategy order rotates each repetition (A B C, B C A, C A B), as in the local runners. A
# failed run is logged and skipped; a run refused by the cost cap (exit 3) stops everything.
set -uo pipefail

cd "$(dirname "$0")"

REPS=${REPS:-3}
strategies=(redis sync gossip)
failed=()
parts=("$@")
[ ${#parts[@]} -gt 0 ] || parts=(baseline main)

run() { # run <label> <run.sh args...>
  local label=$1 rc
  shift
  echo "=== $(date '+%H:%M:%S') $label"
  ./run.sh "$@"
  rc=$?
  if [ $rc -eq 3 ]; then
    echo "!!! cost cap reached; stopping before: $label"
    exit 3
  elif [ $rc -ne 0 ]; then
    echo "!!! failed: $label"
    failed+=("$label")
  fi
}

for part in "${parts[@]}"; do
  case $part in
    baseline) run "baseline none r1" none normal 1 ;;
    main)
      for ((rep = 1; rep <= REPS; rep++)); do
        shift_by=$(((rep - 1) % ${#strategies[@]}))
        for s in "${strategies[@]:shift_by}" "${strategies[@]:0:shift_by}"; do
          run "main $s r$rep" "$s" normal "$rep"
        done
      done ;;
    *) echo "unknown part: $part (baseline, main)" >&2; exit 2 ;;
  esac
done

echo "=== $(date '+%H:%M:%S') finished"
if [ ${#failed[@]} -gt 0 ]; then
  printf '!!! failed runs: %s\n' "${failed[*]}"
  exit 1
fi
