#!/usr/bin/env bash
# Destroys the #44 cluster (Terraform asks first), then checks that nothing tagged
# Project=tokengate-p44 is left that still costs money. Pull results first: ./experiments/aws/pull.sh
#
# Usage: ./deploy/aws/down.sh [terraform destroy args, e.g. -auto-approve]
set -euo pipefail
# shellcheck source=deploy/aws/lib.sh
source "$(dirname "$0")/lib.sh"

check_aws
# ssh_cidr only matters for create; any value lets destroy plan.
terraform -chdir="$AWS_DIR" destroy \
  -var "region=$REGION" \
  -var "azs=[\"${REGION}a\",\"${REGION}b\",\"${REGION}c\"]" \
  -var "ssh_cidr=0.0.0.0/32" \
  -var "public_key_path=$SSH_KEY.pub" \
  "$@"

say "checking for leftovers in $REGION"
left=0
inst=$(aws ec2 describe-instances --region "$REGION" \
  --filters Name=tag:Project,Values=tokengate-p44 Name=instance-state-name,Values=pending,running,stopping,stopped \
  --query 'Reservations[].Instances[].[InstanceId,State.Name,Tags[?Key==`Role`]|[0].Value]' --output text)
vols=$(aws ec2 describe-volumes --region "$REGION" --filters Name=tag:Project,Values=tokengate-p44 \
  --query 'Volumes[].[VolumeId,State,Size]' --output text)
sgs=$(aws ec2 describe-security-groups --region "$REGION" --filters Name=group-name,Values='tokengate-p44-*' \
  --query 'SecurityGroups[].GroupId' --output text)
keys=$(aws ec2 describe-key-pairs --region "$REGION" --filters Name=key-name,Values='tokengate-p44-*' \
  --query 'KeyPairs[].KeyName' --output text)
[ -z "$inst" ] || { echo "instances still there:"; echo "$inst"; left=1; }
[ -z "$vols" ] || { echo "volumes still there (cost money):"; echo "$vols"; left=1; }
[ -z "$sgs" ] || { echo "security groups still there (free): $sgs"; }
[ -z "$keys" ] || { echo "key pairs still there (free): $keys"; }
if [ $left = 0 ]; then
  say "nothing billable left"
else
  die "billable resources are left: rerun this script, or delete them in the EC2 console"
fi
