#!/usr/bin/env bash
# SSH into one #44 host by role.
#
# Usage: ./deploy/aws/ssh.sh [ssh options] <client|infra|gw-N> [command]
#   ./deploy/aws/ssh.sh client
#   ./deploy/aws/ssh.sh -L 8404:localhost:8404 client     # HAProxy stats at localhost:8404/stats
#   ./deploy/aws/ssh.sh -L 9090:localhost:9090 infra      # Prometheus at localhost:9090
#   ./deploy/aws/ssh.sh gw-3 docker logs --tail 20 gateway
set -euo pipefail
# shellcheck source=deploy/aws/lib.sh
source "$(dirname "$0")/lib.sh"

opts=()
while [ $# -gt 0 ] && [[ $1 == -* ]]; do
  opts+=("$1")
  [[ $1 == -[LRDiloOpW] ]] && { shift; opts+=("$1"); }
  shift
done
[ $# -ge 1 ] || { sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2; }
role=$1
shift

load_hosts
case $role in
  client) h=$CLIENT_PUB ;;
  infra) h=$INFRA_PUB ;;
  gw-[0-9]*)
    i=$((${role#gw-} - 1))
    [ "$i" -ge 0 ] && [ "$i" -lt ${#GW_PUB[@]} ] || die "no $role"
    h=${GW_PUB[$i]} ;;
  *) die "role must be client, infra or gw-N, got: $role" ;;
esac
exec ssh "${SSH_OPTS[@]}" ${opts[@]+"${opts[@]}"} -t "ec2-user@$h" "$@"
