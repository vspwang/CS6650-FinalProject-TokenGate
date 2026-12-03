#!/usr/bin/env bash
# Usage: ./deploy/cluster.sh N <compose args>   (N = 2..10)
#   LIMITER=redis ./deploy/cluster.sh 5 up -d
#   STANDIN=1 ./deploy/cluster.sh 5 up -d      # placeholder images
set -euo pipefail

if [ $# -lt 2 ]; then
  sed -n '2,4p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
fi

dir="$(cd "$(dirname "$0")" && pwd)"
n=$1
shift

# Regenerate every run so it matches the template; also validates N.
"$dir/gen-gateways.sh" "$n" >/dev/null

# Point Prometheus at gw-1..gw-N. It watches targets/, so a new N applies without a restart.
# Copy then rename so Prometheus never reads a half-written file.
cp "$dir/prometheus/targets.n${n}.json" "$dir/prometheus/targets/.gateways.json.tmp"
mv "$dir/prometheus/targets/.gateways.json.tmp" "$dir/prometheus/targets/gateways.json"

files=(-f "$dir/docker-compose.yml" -f "$dir/gateways.n${n}.yml")

# STANDIN=1: gateways and workers become traefik/whoami (200 on any path).
if [ "${STANDIN:-0}" = 1 ]; then
  standin="$(mktemp "${TMPDIR:-/tmp}/tokengate-standin.XXXXXX")"
  trap 'rm -f "$standin"' EXIT
  {
    echo "services:"
    for ((i = 1; i <= n; i++)); do
      printf '  gw-%d:\n    build: !reset null\n    image: traefik/whoami:v1.10.3\n    command: ["--port", "8080"]\n' "$i"
    done
    for i in 1 2 3 4; do
      printf '  worker-%d:\n    build: !reset null\n    image: traefik/whoami:v1.10.3\n    command: ["--port", "8000"]\n' "$i"
    done
  } >"$standin"
  files+=(-f "$standin")
fi

mkdir -p "$dir/logs"
docker compose "${files[@]}" "$@"
