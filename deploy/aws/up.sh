#!/usr/bin/env bash
# Creates the #44 EC2 cluster (Terraform asks before it creates anything), waits for the hosts,
# then runs setup.sh. Also the way back in after your IP changed: SSH is open to one /32 only.
#
# Usage: ./deploy/aws/up.sh [terraform apply args, e.g. -auto-approve]
# Warns when there is no AWS spending alert (budget.sh create). The #44 token-budget alerts are
# checked by experiments/aws/run.sh before every run.
# Env: AWS_REGION (default us-west-2), SSH_KEY (default ~/.ssh/tokengate-p44, created if missing),
#      TTL_MINUTES (default 230: each host terminates that long after boot)
set -euo pipefail
# shellcheck source=deploy/aws/lib.sh
source "$(dirname "$0")/lib.sh"

check_aws
command -v terraform >/dev/null || die "needs terraform"
command -v jq >/dev/null || die "needs jq"

# Optional cost guard: an AWS spending alert on the lab account.
"$AWS_DIR/budget.sh" status 2>/dev/null ||
  say "warning: no AWS spending alert (optional: BUDGET_EMAIL=you@example.edu ./deploy/aws/budget.sh create)"

if [ ! -f "$SSH_KEY" ]; then
  say "creating SSH key $SSH_KEY"
  ssh-keygen -q -t ed25519 -N "" -C tokengate-p44 -f "$SSH_KEY"
fi

ip=$(curl -fsS https://checkip.amazonaws.com | tr -d '[:space:]')
[[ $ip =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "could not find your public IP (got: $ip)"
say "SSH will be open to $ip/32 only"

terraform -chdir="$AWS_DIR" init -input=false >/dev/null
terraform -chdir="$AWS_DIR" apply \
  -var "region=$REGION" \
  -var "azs=[\"${REGION}a\",\"${REGION}b\",\"${REGION}c\"]" \
  -var "ssh_cidr=$ip/32" \
  -var "public_key_path=$SSH_KEY.pub" \
  -var "ttl_minutes=${TTL_MINUTES:-230}" \
  "$@"

say "waiting for every host to finish cloud-init (Docker installed)"
aws ec2 wait instance-running --region "$REGION" \
  --filters Name=tag:Project,Values=tokengate-p44 Name=instance-state-name,Values=pending,running
load_hosts
deadline=$((SECONDS + 600))
for h in "${ALL_PUB[@]}"; do
  until on "$h" test -f /var/lib/tokengate-ready 2>/dev/null; do
    [ $SECONDS -lt $deadline ] || die "$h not ready after 10 min; see: ./deploy/aws/ssh.sh <role> sudo cat /var/log/cloud-init-output.log"
    sleep 5
  done
done
say "all ${#ALL_PUB[@]} hosts ready; estimated cost \$$HOURLY_USD/h while they run"

exec "$AWS_DIR/setup.sh"
