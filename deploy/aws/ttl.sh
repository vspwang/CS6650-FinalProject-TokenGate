#!/usr/bin/env bash
# Shows or resets the power-off timer on every #44 host. Each host terminates TTL minutes after
# boot (user-data.sh); use this when a session needs longer, or to end sooner.
#
# Usage: ./deploy/aws/ttl.sh            # when each host powers off
#        ./deploy/aws/ttl.sh <minutes>  # power off <minutes> from now, on every host
set -euo pipefail
# shellcheck source=deploy/aws/lib.sh
source "$(dirname "$0")/lib.sh"

check_aws
load_hosts
if [ $# -eq 0 ]; then
  for h in "${ALL_PUB[@]}"; do
    printf '%-16s %s\n' "$h" "$(on "$h" "busctl get-property org.freedesktop.login1 /org/freedesktop/login1 org.freedesktop.login1.Manager ScheduledShutdown 2>/dev/null | awk '{ if (\$3 > 0) print strftime(\"%H:%M UTC\", \$3 / 1000000, 1); else print \"none\" }'")"
  done
  exit 0
fi
[[ $1 =~ ^[0-9]+$ ]] && [ "$1" -ge 1 ] || die "minutes must be a positive number"
jobs=()
for h in "${ALL_PUB[@]}"; do
  jobs+=("$h" "on $h 'sudo shutdown -c 2>/dev/null; sudo shutdown -h +$1 \"TokenGate TTL\" 2>/dev/null'")
done
par "${jobs[@]}" || die "could not set the timer on every host"
say "every host powers off (terminates) in $1 min"
