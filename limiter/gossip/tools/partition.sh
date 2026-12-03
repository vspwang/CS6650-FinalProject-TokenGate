#!/bin/sh
set -eu
PREFIX=${NAME_PREFIX-tokengate-}
SUFFIX=${NAME_SUFFIX--1}
ALL=${NODES:-gw-1,gw-2,gw-3,gw-4,gw-5}
NETCTL=${NETCTL_IMAGE:-tokengate/gateway:dev}
netctl() { docker image inspect "$NETCTL" >/dev/null 2>&1 || { echo "no image $NETCTL: build the gateway image (docker build -f deploy/Dockerfile.gateway -t tokengate/gateway:dev .) or set NETCTL_IMAGE to an image with sh and iptables" >&2; exit 1; }; }
ts() { python3 -c "import time; print(time.time_ns())" 2>/dev/null || echo "$(($(date +%s) + 1))000000000"; }
usage() { echo "usage: $0 cut <a,b,..> <c,d,..> | heal [<a,b,..> <c,d,..>] | status [a,b,..]  (heal and status with no lists cover NODES, default gw-1..gw-5)" >&2; exit 2; }
inns() { docker run --rm --network "container:$PREFIX$1$SUFFIX" --cap-add NET_ADMIN --entrypoint sh "$NETCTL" -c "$2"; }
ips() {
  addrs=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}' "$PREFIX$1$SUFFIX" | grep -Eo '([0-9]+\.){3}[0-9]+' || true)
  [ -n "$(echo "$addrs" | tr -d ' ')" ] || { echo "no IP for $PREFIX$1$SUFFIX" >&2; return 1; }
  echo "$addrs"
}
rules() {
  self=$1; others=$2
  cmds="iptables -N TGCUT 2>/dev/null || true; iptables -C INPUT -j TGCUT 2>/dev/null || iptables -I INPUT 1 -j TGCUT; iptables -C OUTPUT -j TGCUT 2>/dev/null || iptables -I OUTPUT 1 -j TGCUT; iptables -F TGCUT"
  for o in $(echo "$others" | tr ',' ' '); do
    addrs=$(ips "$o") || return 1
    for ip in $addrs; do
      cmds="$cmds; iptables -A TGCUT -s $ip -j DROP; iptables -A TGCUT -d $ip -j DROP"
    done
  done
  inns "$self" "$cmds"
}
flush() { inns "$1" "iptables -F TGCUT 2>/dev/null || true"; }
waitall() {
  rc=0
  for p in $1; do wait "$p" || rc=1; done
  return $rc
}

case ${1:-} in
  cut)
    [ $# -eq 3 ] || usage
    netctl
    a=$2; b=$3; pids=""
    for n in $(echo "$a" | tr ',' ' '); do rules "$n" "$b" & pids="$pids $!"; done
    for n in $(echo "$b" | tr ',' ' '); do rules "$n" "$a" & pids="$pids $!"; done
    waitall "$pids" || { echo "cut FAILED on at least one node: $a | $b" >&2; exit 1; }
    echo "cut $a | $b at_ns=$(ts)" ;;
  heal)
    [ $# -eq 1 ] || [ $# -eq 3 ] || usage
    netctl
    pids=""
    nodes=${2:+$2,${3:-}}
    nodes=${nodes:-$ALL}
    for n in $(echo "$nodes" | tr ',' ' '); do flush "$n" & pids="$pids $!"; done
    waitall "$pids" || { echo "heal FAILED on at least one node: $nodes" >&2; exit 1; }
    echo "healed $nodes at_ns=$(ts)" ;;
  status)
    [ $# -le 2 ] || usage
    netctl
    for n in $(echo "${2:-$ALL}" | tr ',' ' '); do
      echo "== $n: $(inns "$n" 'iptables -S TGCUT 2>/dev/null | grep -c DROP || true' 2>/dev/null || echo down) drop rules"
    done ;;
  *) usage ;;
esac
