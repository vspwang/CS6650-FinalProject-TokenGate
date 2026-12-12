#!/usr/bin/env bash
# Rough spend estimate for the running #44 hosts: hours since launch x on-demand price, plus
# public IPv4 and EBS. Doesn't see earlier sessions (a stop and start resets the launch time), so
# use the lab's "Used $X of $50" (and a budget with credits excluded, if any) for the real total.
#
# Usage: ./deploy/aws/cost.sh
set -euo pipefail
# shellcheck source=deploy/aws/lib.sh
source "$(dirname "$0")/lib.sh"

check_aws
load_hosts
now=$(date +%s)
awk -v h="$HOURLY_USD" -v s="$CLUSTER_START" -v n="$now" -v c="$HOST_COUNT" -v t="$INSTANCE_TYPE" 'BEGIN {
  hrs = (n - s) / 3600
  printf "%d x %s running for %.2f h at $%.3f/h: about $%.2f so far\n", c, t, hrs, h, h * hrs
}'
