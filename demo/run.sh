#!/usr/bin/env bash
# TokenGate in front of a real model (#13): 3 gateways with strategy A, Ollama serving
# qwen2.5:0.5b on the host. See demo/README.md.
#
#   ./demo/run.sh             # starts the cluster, then runs the demo
#   SKIP_UP=1 ./demo/run.sh   # cluster already running
set -euo pipefail
cd "$(dirname "$0")/.."

GW=${GW:-http://localhost:8080}
MODEL=qwen2.5:0.5b

for cmd in curl jq docker; do
  command -v "$cmd" >/dev/null || { echo "needs $cmd" >&2; exit 1; }
done
if ! curl -sf localhost:11434/api/tags | jq -e --arg m "$MODEL" '.models[] | select(.name == $m)' >/dev/null; then
  echo "Ollama isn't running or $MODEL isn't pulled. Run: ollama serve; ollama pull $MODEL" >&2
  exit 1
fi

# Waits for enter when someone is watching, so each step can be talked through.
pause() { if [ -t 0 ]; then read -rp $'\n(enter) '; fi; echo; }
title() { printf '\n\033[1m== %s\033[0m\n\n' "$1"; }

body() { # $1 = prompt, $2 = stream
  jq -nc --arg m "$MODEL" --arg c "$1" --argjson s "$2" \
    '{model: $m, messages: [{role: "user", content: $c}], stream: $s}'
}

if [ "${SKIP_UP:-0}" != 1 ]; then
  LIMITER=redis ./deploy/cluster.sh 3 -f demo/ollama.yml up -d --build
  for _ in $(seq 30); do curl -sf "$GW/healthz" >/dev/null && break; sleep 1; done
fi
curl -sf "$GW/healthz" >/dev/null || { echo "gateway not up at $GW" >&2; exit 1; }
curl -sf localhost:11434/api/generate -d "{\"model\":\"$MODEL\"}" >/dev/null # load the model now, not during the demo

start=$(($(date +%s) * 1000000000)) # log lines from this run only

title "1. A streamed answer through the gateway (tenant-large, 60,000 TPM)"
curl -sN "$GW/v1/chat/completions" -H "X-Tenant-ID: tenant-large" -H "Content-Type: application/json" \
  -d "$(body "In two sentences, why do LLM APIs limit tokens per minute?" true)" |
  sed -un '/\[DONE\]/d; s/^data: //p' |
  jq --unbuffered -rj '.choices[0]?.delta.content // empty'
echo
pause

title "2. Six requests at once from tenant-small (2,000 TPM)"
echo "Each one reserves its prompt estimate + 29 + max_tokens 512, about 550 tokens,"
echo "so only three fit in the bucket. The rest get 429."
echo
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
for i in 1 2 3 4 5 6; do
  curl -s -o "$tmp/$i.json" -w '%{http_code}' "$GW/v1/chat/completions" \
    -H "X-Tenant-ID: tenant-small" -H "Content-Type: application/json" \
    -d "$(body "Name one color. One word only." false)" >"$tmp/$i.code" &
done
wait
for i in 1 2 3 4 5 6; do
  code=$(cat "$tmp/$i.code")
  if [ "$code" = 200 ]; then
    text=$(jq -r '.choices[0].message.content' "$tmp/$i.json" | tr '\n' ' ' | cut -c1-40)
  else
    text=$(jq -r '.error.type' "$tmp/$i.json")
  fi
  printf '  request %d  %s  %s\n' "$i" "$code" "$text"
done
pause

title "3. A few seconds later"
echo "The answers were a few tokens, not 512. Reconcile gave the rest back, so"
echo "tenant-small has room again without waiting a minute for the refill."
sleep 2
echo
code=$(curl -s -o "$tmp/7.json" -w '%{http_code}' "$GW/v1/chat/completions" \
  -H "X-Tenant-ID: tenant-small" -H "Content-Type: application/json" \
  -d "$(body "Name one animal. One word only." false)")
printf '  request 7  %s  %s\n' "$code" "$(jq -r '.choices[0].message.content // .error.type' "$tmp/7.json" | tr '\n' ' ')"
pause

title "What the gateways logged for tenant-small"
printf '  %-5s %-15s %9s %7s\n' node result reserved used
cat deploy/logs/gw-*.jsonl |
  jq -rs --argjson t "$start" '
    map(select(.admit_ts >= $t and .tenant == "tenant-small")) | sort_by(.admit_ts)[] |
    "  \(.node_id)  \(.result | . + " " * (15 - length)) \(.reserved | tostring | " " * (8 - length) + .) \(.actual_input + .actual_output | tostring | " " * (7 - length) + .)"'
echo
echo "Grafana: http://localhost:3000   HAProxy stats: http://localhost:8404/stats"
