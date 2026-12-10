#!/usr/bin/env bash
# Fault injection for the Compose cluster (#30). One command per fault; each appends a JSON line
# with its time to $FAULT_LOG (default deploy/logs/faults.jsonl) for plots.
#
#   ./deploy/fault.sh gw-kill <i>                  docker kill gw-i (stays down: restart "no")
#   ./deploy/fault.sh gw-start <i>                 start it again
#   ./deploy/fault.sh redis-kill                   docker kill Redis (no persistence: state is lost)
#   ./deploy/fault.sh redis-start                  start Redis again (empty)
#   ./deploy/fault.sh redis-down                   Toxiproxy cuts gateways off Redis (Redis keeps state)
#   ./deploy/fault.sh redis-up                     reconnect
#   ./deploy/fault.sh redis-latency <ms> [jitter]  add latency to Redis replies
#   ./deploy/fault.sh redis-clear                  remove all Toxiproxy toxics
#   ./deploy/fault.sh partition <a,b,..> <c,d,..>  cut gateway groups apart (e.g. gw-1,gw-2 gw-3,gw-4,gw-5)
#   ./deploy/fault.sh heal [<a,..> <c,..>]         remove the cut (no lists: every running gateway)
#   ./deploy/fault.sh status                       gateways, Redis, Toxiproxy and partition state
#   ./deploy/fault.sh schedule <file>              run faults at offsets: lines "<seconds> <command> [args]"
#
# Env: FAULT_LOG, TOXIPROXY_API (default http://localhost:8474).
set -euo pipefail

dir="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$dir/.." && pwd)"
partition_sh="$root/limiter/gossip/tools/partition.sh"
PREFIX=tokengate-
SUFFIX=-1
FAULT_LOG=${FAULT_LOG:-$dir/logs/faults.jsonl}
TOXI=${TOXIPROXY_API:-http://localhost:8474}

usage() {
  sed -n '2,18p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

now_ns() { python3 -c 'import time; print(time.time_ns())'; }

# log <fault> <target> <ok> <ts_ns> [docker_ts]
log() {
  mkdir -p "$(dirname "$FAULT_LOG")"
  local extra=""
  [ -n "${5:-}" ] && extra=",\"docker_ts\":\"$5\""
  printf '{"fault":"%s","target":"%s","ts_ns":%s,"ok":%s%s}\n' "$1" "$2" "$4" "$3" "$extra" >>"$FAULT_LOG"
}

gw() { # 3 or gw-3 -> gw-3
  case $1 in
    gw-[0-9]*) echo "$1" ;;
    [0-9]*) echo "gw-$1" ;;
    *) echo "not a gateway: $1" >&2; exit 2 ;;
  esac
}

running_gws() {
  docker ps --filter "name=^${PREFIX}gw-" --format '{{.Names}}' |
    sed -e "s/^$PREFIX//" -e "s/$SUFFIX\$//" | sort -t- -k2 -n | paste -sd, -
}

state_ts() { docker inspect -f "{{.State.$2}}" "$PREFIX$1$SUFFIX"; }

# run_fault <fault> <target> <ts field or ""> <cmd...>: runs cmd, logs the result, keeps its exit code.
run_fault() {
  local fault=$1 target=$2 field=$3 rc=0 dts=""
  shift 3
  "$@" >/dev/null || rc=$?
  local ts
  ts=$(now_ns)
  [ -n "$field" ] && dts=$(state_ts "$target" "$field" 2>/dev/null || true)
  if [ $rc -eq 0 ]; then log "$fault" "$target" true "$ts" "$dts"; else log "$fault" "$target" false "$ts" "$dts"; fi
  echo "$fault $target ok=$([ $rc -eq 0 ] && echo true || echo false) ts_ns=$ts${dts:+ docker_ts=$dts}"
  return $rc
}

toxi() { # toxi <method> <path> [json]
  local args=(-fsS -X "$1" "$TOXI$2")
  [ $# -ge 3 ] && args+=(-H 'Content-Type: application/json' -d "$3")
  curl "${args[@]}"
}

redis_clear() {
  local names
  names=$(toxi GET /proxies/redis/toxics | python3 -c 'import json,sys; print(" ".join(t["name"] for t in json.load(sys.stdin)))')
  for n in $names; do toxi DELETE "/proxies/redis/toxics/$n"; done
}

redis_latency() {
  toxi DELETE /proxies/redis/toxics/latency >/dev/null 2>&1 || true
  toxi POST /proxies/redis/toxics \
    "{\"name\":\"latency\",\"type\":\"latency\",\"stream\":\"downstream\",\"attributes\":{\"latency\":$1,\"jitter\":$2}}"
}

# partition_cmd <fault> <target> <args...>: partition.sh prints its own at_ns; use it as ts_ns.
partition_cmd() {
  local fault=$1 target=$2 out rc=0 ts
  shift 2
  out=$(NODES=$(running_gws) "$partition_sh" "$@") || rc=$?
  ts=$(echo "$out" | grep -Eo 'at_ns=[0-9]+' | cut -d= -f2 || true)
  [ -n "$ts" ] || ts=$(now_ns)
  if [ $rc -eq 0 ]; then log "$fault" "$target" true "$ts"; else log "$fault" "$target" false "$ts"; fi
  echo "$fault $target ok=$([ $rc -eq 0 ] && echo true || echo false) ts_ns=$ts"
  return $rc
}

status() {
  echo "== containers"
  docker ps -a --filter "name=^${PREFIX}(gw-|redis|toxiproxy)" --format '{{.Names}}\t{{.Status}}' | sort
  echo "== toxiproxy"
  toxi GET /proxies/redis | python3 -c '
import json,sys; p=json.load(sys.stdin)
print("redis proxy enabled=%s toxics=%s" % (p["enabled"], [t["name"]+":"+json.dumps(t["attributes"]) for t in p["toxics"]] or "none"))' ||
    echo "unreachable at $TOXI"
  echo "== partition"
  local nodes
  nodes=$(running_gws)
  if [ -n "$nodes" ]; then NODES=$nodes "$partition_sh" status; else echo "no running gateways"; fi
}

schedule() {
  local file=$1 t0 off now wait
  [ -f "$file" ] || { echo "no schedule file: $file" >&2; exit 2; }
  t0=$(now_ns)
  log schedule-start "$file" true "$t0"
  while read -r off rest || [ -n "${off:-}" ]; do
    case ${off:-} in '' | \#*) continue ;; esac
    now=$(now_ns)
    wait=$(python3 -c "print(max(0, $t0/1e9 + $off - $now/1e9))")
    python3 -c "import time; time.sleep($wait)"
    # shellcheck disable=SC2086
    "$0" $rest || echo "schedule: '$rest' at +${off}s failed" >&2
  done <"$file"
}

[ $# -ge 1 ] || usage
cmd=$1
shift
case $cmd in
  gw-kill) [ $# -eq 1 ] || usage; g=$(gw "$1"); run_fault gw-kill "$g" FinishedAt docker kill "$PREFIX$g$SUFFIX" ;;
  gw-start) [ $# -eq 1 ] || usage; g=$(gw "$1"); run_fault gw-start "$g" StartedAt docker start "$PREFIX$g$SUFFIX" ;;
  redis-kill) [ $# -eq 0 ] || usage; run_fault redis-kill redis FinishedAt docker kill "${PREFIX}redis$SUFFIX" ;;
  redis-start) [ $# -eq 0 ] || usage; run_fault redis-start redis StartedAt docker start "${PREFIX}redis$SUFFIX" ;;
  redis-down) [ $# -eq 0 ] || usage; run_fault redis-down redis "" toxi POST /proxies/redis '{"enabled":false}' ;;
  redis-up) [ $# -eq 0 ] || usage; run_fault redis-up redis "" toxi POST /proxies/redis '{"enabled":true}' ;;
  redis-latency)
    [ $# -ge 1 ] && [ $# -le 2 ] || usage
    case "$1${2:-0}" in *[!0-9]*) echo "latency and jitter are whole milliseconds" >&2; exit 2 ;; esac
    run_fault redis-latency "redis:${1}ms+-${2:-0}" "" redis_latency "$1" "${2:-0}" ;;
  redis-clear) [ $# -eq 0 ] || usage; run_fault redis-clear redis "" redis_clear ;;
  partition) [ $# -eq 2 ] || usage; partition_cmd partition "$1|$2" cut "$1" "$2" ;;
  heal)
    [ $# -eq 0 ] || [ $# -eq 2 ] || usage
    if [ $# -eq 2 ]; then partition_cmd heal "$1|$2" heal "$1" "$2"; else partition_cmd heal all heal; fi ;;
  status) [ $# -eq 0 ] || usage; status ;;
  schedule) [ $# -eq 1 ] || usage; schedule "$1" ;;
  *) usage ;;
esac
