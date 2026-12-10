#!/usr/bin/env bash
# Copies one run's files from raw/<run>/ (gitignored) to logs/<run>/ (committed), compressed.
# Usage: ./experiments/redis_crash/archive.sh <run>     (run.sh calls this at the end)
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
src="$here/raw/$1"
dst="$here/logs/$1"
[ -f "$src/meta.json" ] || { echo "no $src/meta.json" >&2; exit 1; }
rm -rf "$dst"
mkdir -p "$dst"
cp "$src/meta.json" "$dst/"
grep -v -E '^loadgen: [0-9]+/[0-9]+ done' "$src/loadgen-summary.txt" >"$dst/loadgen-summary.txt"
for f in "$src"/gw-*.jsonl "$src"/gw-*.stdout.log "$src/redis.stdout.log" "$src/loadgen.csv"; do
  gzip -9 -n -c "$f" >"$dst/$(basename "$f").gz"
done
