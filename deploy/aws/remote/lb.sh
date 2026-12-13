#!/usr/bin/env bash
# Client host (#44): HAProxy on the host network, :8080 for traffic and :8404/stats, with the
# haproxy.cfg deploy/aws/setup.sh generates from deploy/haproxy.cfg (gateway private IPs).
#
# Usage: ~/tokengate/lb.sh start
set -euo pipefail
cd "$(dirname "$0")"

case ${1:-} in
  start)
    docker rm -f lb >/dev/null 2>&1 || true
    docker run -d --name lb --network host --restart unless-stopped \
      -v "$PWD/haproxy.cfg:/usr/local/etc/haproxy/haproxy.cfg:ro" \
      haproxy:3.0-alpine >/dev/null
    ;;
  *)
    sed -n '2,5p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
    ;;
esac
