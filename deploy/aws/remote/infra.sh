#!/usr/bin/env bash
# Infra host (#44): Redis, Toxiproxy and Prometheus on the host network.
#   Redis       127.0.0.1:6380, no persistence (each reset starts empty)
#   Toxiproxy   :6379 -> Redis (gateways use REDIS_ADDR=<infra>:6379, as toxiproxy:6379 locally); API :8474
#   Prometheus  :9090, scrapes targets/gateways.json (written by deploy/aws/setup.sh); evaluates
#               the token-budget alerts in rules/token-budget.yml
#
# Usage: ~/tokengate/infra.sh start | reset-redis
set -euo pipefail
cd "$(dirname "$0")"

case ${1:-} in
  start)
    docker rm -f redis toxiproxy prometheus >/dev/null 2>&1 || true
    docker run -d --name redis --network host --restart unless-stopped \
      redis:7.4-alpine redis-server --port 6380 --bind 127.0.0.1 --save "" --appendonly no >/dev/null
    docker run -d --name toxiproxy --network host --restart unless-stopped \
      -v "$PWD/toxiproxy.json:/config/toxiproxy.json:ro" \
      ghcr.io/shopify/toxiproxy:2.12.0 -host=0.0.0.0 -config=/config/toxiproxy.json >/dev/null
    docker run -d --name prometheus --network host --restart unless-stopped \
      -v "$PWD/prometheus.yml:/etc/prometheus/prometheus.yml:ro" \
      -v "$PWD/targets:/etc/prometheus/targets:ro" \
      -v "$PWD/rules:/etc/prometheus/rules:ro" \
      prom/prometheus:v3.16.0 >/dev/null
    ;;
  reset-redis)
    # Stop the gateways first: a sync or Lua call in flight would write into the new Redis.
    docker restart redis >/dev/null
    for _ in $(seq 1 50); do
      docker exec redis redis-cli -p 6380 ping 2>/dev/null | grep -q PONG && exit 0
      sleep 0.2
    done
    echo "infra.sh: Redis did not come back" >&2
    exit 1
    ;;
  *)
    sed -n '2,7p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
    ;;
esac
