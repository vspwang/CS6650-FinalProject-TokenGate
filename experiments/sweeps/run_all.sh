#!/usr/bin/env bash
# Sweeps (#37), in two parts meant for two nights. Runs one after another with
# experiments/run.sh; each run takes ~11 min (10 min replay + ~77 s setup and refill wait).
#
# Usage: ./experiments/sweeps/run_all.sh delta|size
#   delta: strategy B's sync interval Δ ∈ {20, 50, 100, 250, 500, 1000} ms at N = 5, on
#          `normal` near quota (speed 6) and `overload`: 33 runs, ~6.2 h. Δ = 100 ms near quota
#          is #32's sync-normal-n5-s6-r<rep> (untagged), so it is not rerun.
#   size:  cluster size N ∈ {6, 8, 10} for A, B, C, and N ∈ {5, 6, 8, 10} for `none` (the latency
#          floor), on `normal` near quota with Δ = 100 ms: 39 runs, ~7.3 h. A, B, C at N = 5 are
#          #32's runs.
#
# Env: REPS (default 3), BUILD=1 to rebuild the images before the first run, DRY_RUN=1 to list
# the runs without starting any, FORCE=1 to rerun runs that already have results.
#
# Resumable: a run whose experiments/results/<run>/analysis.csv exists is skipped, so after an
# interruption run the same command again. The order rotates each repetition (Δ values for
# `delta`, N and strategies for `size`), so a slow patch on the host doesn't always land on the same
# point. A failed run is logged and skipped; the script exits 1 at the end if any run failed.
# Keep the Mac awake: caffeinate -i ./experiments/sweeps/run_all.sh delta
set -uo pipefail

cd "$(dirname "$0")/../.."

if [ $# -ne 1 ] || { [ "$1" != delta ] && [ "$1" != size ]; }; then
  sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
fi
part=$1
REPS=${REPS:-3}
build=${BUILD:-0}
dry=${DRY_RUN:-0}
force=${FORCE:-0}

# rotate <shift> <items...>: the items, starting at index shift.
rotate() {
  local shift=$1
  shift
  local items=("$@")
  shift=$((shift % ${#items[@]}))
  echo "${items[@]:shift}" "${items[@]:0:shift}"
}

# Each planned run: "<strategy> <scenario> <rep> <N> <SPEED> <SYNC_INTERVAL> <TAG>" (TAG "-" = none).
plan=()
for ((rep = 1; rep <= REPS; rep++)); do
  if [ "$part" = delta ]; then
    deltas=(20 50 100 250 500 1000)
    # Shift by a third of the list per repetition, so each repetition starts somewhere else.
    for d in $(rotate $(((rep - 1) * ${#deltas[@]} / 3)) "${deltas[@]}"); do
      for scenario in normal overload; do
        # #32's near-quota B runs already are Δ = 100 ms (the default) at N = 5.
        [ "$scenario" = normal ] && [ "$d" = 100 ] && continue
        plan+=("sync $scenario $rep 5 6 ${d}ms d${d}ms")
      done
    done
  else
    strategies=(none redis sync gossip)
    for n in $(rotate $((rep - 1)) 5 6 8 10); do
      for s in $(rotate $((rep - 1)) "${strategies[@]}"); do
        # #32 already has A, B and C at N = 5.
        [ "$n" = 5 ] && [ "$s" != none ] && continue
        plan+=("$s normal $rep $n 6 100ms -")
      done
    done
  fi
done

run_id() { # strategy scenario rep N SPEED SYNC_INTERVAL TAG, as experiments/run.sh names it
  local tag=$7
  [ "$tag" = - ] && tag=""
  echo "$1-$2-n$4-s$5${tag:+-$tag}-r$3"
}

todo=()
for p in "${plan[@]}"; do
  # shellcheck disable=SC2086
  id=$(run_id $p)
  if [ "$force" != 1 ] && [ -f "experiments/results/$id/analysis.csv" ]; then
    echo "skip (done): $id"
    continue
  fi
  todo+=("$p")
done
echo "$part: ${#plan[@]} runs planned, ${#todo[@]} to do (~$((${#todo[@]} * 674 / 60)) min)"

if [ "$dry" = 1 ]; then
  for p in "${todo[@]}"; do
    # shellcheck disable=SC2086
    echo "  $(run_id $p)"
  done
  exit 0
fi

if ! git diff --quiet HEAD -- . ':!experiments/results'; then
  echo "warning: uncommitted changes; every run's git_commit will end in -dirty" >&2
fi

failed=()
k=0
for p in "${todo[@]}"; do
  k=$((k + 1))
  read -r s scenario rep n speed delta tag <<<"$p"
  # shellcheck disable=SC2086
  id=$(run_id $p)
  env_args=(N="$n" SPEED="$speed" SYNC_INTERVAL="$delta" BUILD="$build")
  [ "$tag" != - ] && env_args+=(TAG="$tag")
  echo "=== $(date '+%H:%M:%S') [$k/${#todo[@]}] $id"
  if ! env "${env_args[@]}" ./experiments/run.sh "$s" "$scenario" "$rep"; then
    echo "!!! failed: $id"
    failed+=("$id")
  fi
  build=0
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "failed runs: ${failed[*]}"
  exit 1
fi
echo "all $part runs done at $(date '+%H:%M:%S')"
