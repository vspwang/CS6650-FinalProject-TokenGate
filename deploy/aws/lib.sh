# Shared by the deploy/aws/*.sh scripts that run on the laptop (#44). Source it, don't run it.
# shellcheck shell=bash

AWS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$AWS_DIR/../.." && pwd)"
REGION=${AWS_REGION:-us-west-2}
SSH_KEY=${SSH_KEY:-$HOME/.ssh/tokengate-p44}
SSH_OPTS=(-i "$SSH_KEY" -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$AWS_DIR/.known_hosts"
  -o ConnectTimeout=10 -o ServerAliveInterval=15 -o LogLevel=ERROR)
SSH_CMD="ssh ${SSH_OPTS[*]}" # for rsync -e; no path here has spaces
export AWS_PAGER=""

die() { echo "${0##*/}: $*" >&2; exit 1; }
say() { echo "[${0##*/}] $*" >&2; }

# on <public ip> <command...>: run a command on a host as ec2-user.
on() { local h=$1; shift; ssh "${SSH_OPTS[@]}" "ec2-user@$h" "$@"; }

check_aws() {
  aws sts get-caller-identity >/dev/null 2>&1 ||
    die "AWS credentials don't work. Start the Learner Lab session and paste AWS Details -> AWS CLI into ~/.aws/credentials"
}

# On-demand $/h by instance type (us-west-2, Linux); the hourly estimate adds a public IPv4
# ($0.005/h) and a 12 GB gp3 root volume (~$0.0013/h) per host.
price_per_hour() {
  case $1 in
    c7g.large) echo 0.0725 ;; c6g.large) echo 0.068 ;; m7g.large) echo 0.0816 ;;
    t4g.medium) echo 0.0336 ;; c5.large) echo 0.085 ;; c6i.large) echo 0.085 ;;
    c7i.large) echo 0.08925 ;; m5.large) echo 0.096 ;; t3.medium) echo 0.0416 ;;
    *) echo 0.10 ;; # unknown: assume more, not less
  esac
}

# load_hosts: sets INFRA_*, CLIENT_*, GW_PUB/GW_IP/GW_AZ (arrays, gw-1 first), INSTANCE_TYPE, ARCH,
# HOURLY_USD and CLUSTER_START from the running instances tagged Project=tokengate-p44.
# Asks EC2 rather than Terraform: public IPs change when the lab stops and restarts the hosts.
load_hosts() {
  local json env
  json=$(aws ec2 describe-instances --region "$REGION" \
    --filters Name=tag:Project,Values=tokengate-p44 Name=instance-state-name,Values=running \
    --query 'Reservations[].Instances[].{role: Tags[?Key==`Role`]|[0].Value, pub: PublicIpAddress, ip: PrivateIpAddress, az: Placement.AvailabilityZone, type: InstanceType, arch: Architecture, launch: LaunchTime}' \
    --output json) || die "describe-instances failed"
  [ "$(jq length <<<"$json")" -gt 0 ] || die "no running tokengate-p44 hosts in $REGION (run deploy/aws/up.sh)"
  env=$(jq -r '
    def host(r): (map(select(.role == r)) | first) // error("no running \(r) host");
    def launch: .launch | sub("\\.[0-9]+"; "") | sub("\\+00:00$"; "Z") | fromdateiso8601;
    (map(select(.role | startswith("gw-"))) | sort_by(.role | ltrimstr("gw-") | tonumber)) as $gw
    | "INFRA_PUB=\(host("infra").pub)", "INFRA_IP=\(host("infra").ip)", "INFRA_AZ=\(host("infra").az)",
      "CLIENT_PUB=\(host("client").pub)", "CLIENT_IP=\(host("client").ip)", "CLIENT_AZ=\(host("client").az)",
      "GW_ROLES=(\($gw | map(.role) | join(" ")))",
      "GW_PUB=(\($gw | map(.pub) | join(" ")))",
      "GW_IP=(\($gw | map(.ip) | join(" ")))",
      "GW_AZ=(\($gw | map(.az) | join(" ")))",
      "INSTANCE_TYPE=\(first.type)", "ARCH=\(first.arch)", "HOST_COUNT=\(length)",
      "CLUSTER_START=\(map(launch) | min)"' <<<"$json") || die "unexpected hosts: $json"
  eval "$env"
  local i
  for ((i = 0; i < ${#GW_ROLES[@]}; i++)); do
    [ "${GW_ROLES[$i]}" = "gw-$((i + 1))" ] || die "gateway hosts are ${GW_ROLES[*]}: one is missing (TTL or lab stop?)"
  done
  HOURLY_USD=$(awk -v p="$(price_per_hour "$INSTANCE_TYPE")" -v n="$HOST_COUNT" 'BEGIN { printf "%.4f", n * (p + 0.005 + 0.0013) }')
  ALL_PUB=("$INFRA_PUB" "$CLIENT_PUB" "${GW_PUB[@]}")
}

# par <label> <command> [<label> <command>...]: runs each command (a string, eval'd in a
# subshell, so functions like `on` work) in the background, waits for all, and fails if any did.
#   par gw-1 "on 1.2.3.4 true" gw-2 "on 1.2.3.5 true"
par() {
  local pids=() labels=() bad=0 i
  while [ $# -ge 2 ]; do
    labels+=("$1")
    (eval "$2") &
    pids+=($!)
    shift 2
  done
  for i in "${!pids[@]}"; do
    wait "${pids[$i]}" || { echo "  failed: ${labels[$i]}" >&2; bad=1; }
  done
  return $bad
}
