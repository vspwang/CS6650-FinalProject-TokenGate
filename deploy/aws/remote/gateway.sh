#!/usr/bin/env bash
# Gateway host (#44): one gateway (:8080, gossip :7946) and one mock worker (:8000) on the host
# network. The worker is local, so the only cross-AZ traffic a request adds is the limiter's.
#
# Usage: ~/tokengate/gateway.sh start      (env below; restarts both containers)
#        ~/tokengate/gateway.sh stop | clear-log | logs
#
# start reads: NODE_ID NODES SEEDS GOSSIP_BIND REDIS_ADDR LIMITER ON_LIMITER_ERROR SYNC_INTERVAL
#              SIZING_PROMPT TIME_SCALE
set -euo pipefail
cd "$(dirname "$0")"

case ${1:-} in
  start)
    for v in NODE_ID NODES SEEDS GOSSIP_BIND REDIS_ADDR LIMITER ON_LIMITER_ERROR SYNC_INTERVAL SIZING_PROMPT TIME_SCALE; do
      [ -n "${!v:-}" ] || { echo "gateway.sh: $v is not set" >&2; exit 2; }
    done
    docker rm -f gateway worker >/dev/null 2>&1 || true
    docker run -d --name worker --network host --restart unless-stopped \
      -e LISTEN_ADDR=:8000 -e TIME_SCALE \
      tokengate/mockworker:aws >/dev/null
    # Same environment as deploy/gen-gateways.sh, except addresses: IPs instead of service names,
    # and GOSSIP_BIND so memberlist advertises the host's private IP, not docker0's.
    docker run -d --name gateway --network host --restart no \
      -v "$PWD/tenants.yaml:/etc/tokengate/tenants.yaml:ro" \
      -v "$PWD/logs:/logs" \
      -e NODE_ID -e NODES -e SEEDS -e GOSSIP_BIND -e REDIS_ADDR \
      -e LIMITER -e ON_LIMITER_ERROR -e SYNC_INTERVAL -e SIZING_PROMPT \
      -e LISTEN_ADDR=:8080 \
      -e TENANTS_CONFIG=/etc/tokengate/tenants.yaml \
      -e WORKERS=http://127.0.0.1:8000 \
      -e LOG_PATH="/logs/$NODE_ID.jsonl" \
      tokengate/gateway:aws >/dev/null
    ;;
  stop)
    docker rm -f gateway >/dev/null 2>&1 || true
    ;;
  clear-log)
    # Truncate, don't delete: the running gateway keeps its file open (as experiments/run.sh does).
    # The gateway runs as root, so its file is root's.
    : "${NODE_ID:?gateway.sh clear-log needs NODE_ID}"
    sudo truncate -s 0 "logs/$NODE_ID.jsonl"
    ;;
  logs)
    docker logs -t gateway 2>&1
    ;;
  *)
    sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
    ;;
esac
