#!/usr/bin/env bash
# Optional AWS spending alert: an AWS Budget that emails before the lab's money runs out. up.sh warns
# without one. (Not #44's "budget alert": that is the token-budget alert, deploy/prometheus/rules/.)
#
# Usage: BUDGET_EMAIL=you@example.edu ./deploy/aws/budget.sh create
#        ./deploy/aws/budget.sh status      # exit 1 if there is no usable alert
#        ./deploy/aws/budget.sh delete
#
# create: a monthly cost budget named tokengate-p44-ec2 whose limit is this month's spend so far
# plus BUDGET_HEADROOM_USD (default 10: the #44 target), with email alerts at 50, 80 and 100 %
# of it (actual) and 100 % (forecast). **Credits are excluded**: Learner Lab pays with credits,
# so a budget that counts them sees ~$0 and never fires. Billing data lags by hours, so this is
# a backstop; the hosts' TTL, run.sh's cost cap and down.sh are the guards that act at once.
set -euo pipefail
# shellcheck source=deploy/aws/lib.sh
source "$(dirname "$0")/lib.sh"

NAME=tokengate-p44-ec2
check_aws
acct=$(aws sts get-caller-identity --query Account --output text)
b() { aws budgets "$@" --region us-east-1 --account-id "$acct"; }

case ${1:-} in
  create)
    : "${BUDGET_EMAIL:?set BUDGET_EMAIL to the address the alerts go to}"
    month=$(date -u +%Y-%m-01)
    tomorrow=$(date -u -v+1d +%Y-%m-%d 2>/dev/null || date -u -d tomorrow +%Y-%m-%d)
    spent=$(aws ce get-cost-and-usage --region us-east-1 --time-period "Start=$month,End=$tomorrow" \
      --granularity MONTHLY --metrics UnblendedCost \
      --filter '{"Not": {"Dimensions": {"Key": "RECORD_TYPE", "Values": ["Credit", "Refund"]}}}' \
      --query 'ResultsByTime[0].Total.UnblendedCost.Amount' --output text)
    limit=$(awk -v s="$spent" -v h="${BUDGET_HEADROOM_USD:-10}" 'BEGIN { printf "%.2f", int((s + h) * 2 + 0.999) / 2 }')
    say "this month so far: \$$(printf '%.2f' "$spent") (credits excluded); budget limit \$$limit"
    b delete-budget --budget-name "$NAME" >/dev/null 2>&1 || true
    budget=$(python3 -c 'import json, sys; print(json.dumps({
      "BudgetName": sys.argv[1], "BudgetType": "COST", "TimeUnit": "MONTHLY",
      "BudgetLimit": {"Amount": sys.argv[2], "Unit": "USD"},
      "TimePeriod": {"Start": sys.argv[3] + "T00:00:00Z"},
      "CostTypes": {"IncludeCredit": False, "IncludeRefund": False, "IncludeDiscount": True, "IncludeTax": True,
                    "IncludeSubscription": True, "UseBlended": False, "IncludeRecurring": True,
                    "IncludeOtherSubscription": True, "IncludeSupport": True, "IncludeUpfront": True,
                    "UseAmortized": False}}))' "$NAME" "$limit" "$month")
    notes=$(python3 -c 'import json, sys
sub = [{"SubscriptionType": "EMAIL", "Address": sys.argv[1]}]
n = lambda t, p: {"Notification": {"NotificationType": t, "ComparisonOperator": "GREATER_THAN", "Threshold": p,
                                   "ThresholdType": "PERCENTAGE"}, "Subscribers": sub}
print(json.dumps([n("ACTUAL", 50), n("ACTUAL", 80), n("ACTUAL", 100), n("FORECASTED", 100)]))' "$BUDGET_EMAIL")
    b create-budget --budget "$budget" --notifications-with-subscribers "$notes"
    exec "$0" status
    ;;
  status)
    info=$(b describe-budget --budget-name "$NAME" --output json 2>/dev/null) || {
      echo "no budget $NAME: create one with BUDGET_EMAIL=... $0 create" >&2
      exit 1
    }
    credit=$(jq -r '.Budget.CostTypes.IncludeCredit' <<<"$info")
    alerts=$(b describe-notifications-for-budget --budget-name "$NAME" --query 'length(Notifications)' --output text)
    jq -r '.Budget | "budget \(.BudgetName): limit $\(.BudgetLimit.Amount) per month, spent $\(.CalculatedSpend.ActualSpend.Amount // "?"), forecast $\(.CalculatedSpend.ForecastedSpend.Amount // "?"), credits included: \(.CostTypes.IncludeCredit)"' <<<"$info"
    echo "email alerts: $alerts"
    [ "$credit" = false ] || { echo "credits are included: it will read ~\$0 and never fire" >&2; exit 1; }
    [ "$alerts" -ge 1 ] || { echo "no alerts on the budget" >&2; exit 1; }
    ;;
  json) # name and limit, for setup.sh to record in each run's meta.json
    b describe-budget --budget-name "$NAME" --query '{name: Budget.BudgetName, limit_usd: Budget.BudgetLimit.Amount, credits_included: Budget.CostTypes.IncludeCredit}' --output json
    ;;
  delete)
    b delete-budget --budget-name "$NAME"
    say "deleted budget $NAME"
    ;;
  *)
    sed -n '2,7p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
    ;;
esac
