# deploy

Docker Compose cluster: HAProxy load balancer, N gateways (`gw-1` … `gw-N`), Redis behind
Toxiproxy, four mock workers, Prometheus and Grafana. Needs only Docker.

## Run

```bash
./deploy/cluster.sh 5 up -d --build           # 5 gateways, in-memory stub (default)
LIMITER=redis  ./deploy/cluster.sh 5 up -d    # strategy A
LIMITER=sync   ./deploy/cluster.sh 5 up -d    # strategy B
LIMITER=gossip ./deploy/cluster.sh 10 up -d   # strategy C, 10 gateways
LIMITER=none   ./deploy/cluster.sh 5 up -d    # no limiter: latency baseline (#28)
./deploy/cluster.sh 5 ps
./deploy/cluster.sh 5 down                    # use the same N as for up
./deploy/cluster.sh 5 down -v                 # also wipe Prometheus data
```

- N is 2–10 (experiments use 5–10). `cluster.sh N <args>` is `docker compose <args>` on
  this cluster, so any Compose command works.
- To switch `LIMITER`, run `up -d` again with the new value; Compose recreates the gateways.
- Per-run env vars: `LIMITER` (`memory` | `none` | `redis` | `sync` | `gossip`), `ON_LIMITER_ERROR`
  (`open` | `closed`, default `open`), `SYNC_INTERVAL` (B only, Δ, default `100ms`),
  `SIZING_PROMPT` (C only, default 262), `TIME_SCALE`
  (mock workers' delay multiplier, default 1; 0 = no delay).
- `STANDIN=1` replaces gateways and workers with a plain HTTP server (`traefik/whoami`) to
  test the LB, network and failover without our images.

## Endpoints

| What | Where |
|---|---|
| Client traffic (LB) | `localhost:8080` |
| HAProxy stats | `localhost:8404/stats` |
| Redis | `localhost:6379` (direct, not through Toxiproxy) |
| Toxiproxy API | `localhost:8474` |
| Fault log | `deploy/logs/faults.jsonl` (gitignored) |
| Gateway request logs | `deploy/logs/gw-i.jsonl` (gitignored) |
| Prometheus | `localhost:9090` (targets: `localhost:9090/targets`) |
| Grafana | `localhost:3000` (no login); dashboard: `localhost:3000/d/tokengate-overview` |

## Metrics

- Prometheus scrapes `GET /metrics` on every gateway (`gw-i:8080`) once a second. Metric names
  are in [`docs/metrics.md`](../docs/metrics.md).
- Targets follow N: `cluster.sh` writes `prometheus/targets/gateways.json` with gw-1 … gw-N on
  every run, and Prometheus picks up a new N within seconds without a restart. A killed gateway
  stays listed as a DOWN target.
- Each gateway series has `node="gw-i"` (and `instance="gw-i:8080"`).
- Grafana's Prometheus datasource is provisioned with uid `prometheus`; dashboards refer to it by
  that uid. Dashboard JSON in `grafana/dashboards/` is loaded into the TokenGate folder.

## Token-budget alerts

Prometheus evaluates [`prometheus/rules/token-budget.yml`](prometheus/rules/token-budget.yml) (#44)
every 5 s: `TenantNearTokenBudget` when a tenant used ≥ 90 % of its `tpm` in the last 60 s (for
10 s), `TenantOverTokenBudget` when it used more than `burst + tpm` (2 × `tpm` with the default
burst), which only overshoot can cause. Firing alerts are on `localhost:9090/alerts` and in the
`ALERTS` series. There is no Alertmanager, so nothing is sent anywhere. Tests:
`docker run --rm -v "$PWD/deploy/prometheus/rules:/r:ro" --entrypoint promtool prom/prometheus:v3.16.0 test rules /r/token-budget.test.yml`.

## Dashboard

`grafana/dashboards/tokengate.json` (uid `tokengate-overview`, #29). Filters: tenant, node,
strategy, and the rate window (default 30 s; Grafana's automatic one would be ~4 s at a 1 s scrape).

| Row | Shows |
|---|---|
| Overview | Requests/s, admitted and rejected share, tokens/min, Reserve p99, gateways up |
| Usage vs quota | One panel per tenant: tokens/min used and reserved against the quota line; usage as % of quota; reserved / used / refunded / charged |
| Rejections | Non-admitted requests/s by `result`, rejected % per tenant, limiter errors by `reason`, Reserve outcomes |
| Limiter latency | Reserve and Reconcile p50/p95/p99 by strategy, request latency (first token, total), Reserve heatmap |
| Throughput per node | Admitted and rejected requests/s, tokens/s, in-flight requests, and scrape up/down, per gateway |
| Strategy C: gossip, Strategy B: sync | Collapsed. Lease tokens, borrows, members; sync lag, fallback, local allowance |

- The quota line is cluster-wide, so with `memory` (one bucket per gateway) usage can reach N × quota.
  Short windows also catch each bucket's burst, so expect spikes above that right after startup.
- Provisioning is read-only (`allowUiUpdates: false`): to change a panel, edit it in the UI, use
  *Export → JSON*, and replace the file. Grafana reloads it within 10 s.
- Prometheus data lives in the `prometheus-data` volume: `down` keeps it, `down -v` wipes it.
- Partition experiments must not drop traffic from Prometheus (172.28.0.3), or every
  partitioned gateway looks down.

## Faults

`fault.sh` breaks the running cluster on purpose (#30). One command per fault; each appends a line
to `logs/faults.jsonl` (or `$FAULT_LOG`) with the time it took effect, for plots.

```bash
./deploy/fault.sh gw-kill 3                         # docker kill gw-3; it stays down
./deploy/fault.sh gw-start 3
./deploy/fault.sh redis-kill                        # Redis crash: state is lost (no persistence)
./deploy/fault.sh redis-start                       # comes back empty
./deploy/fault.sh redis-down                        # Toxiproxy cuts gateways off Redis; Redis keeps state
./deploy/fault.sh redis-up
./deploy/fault.sh redis-latency 50 10               # +50 ms ±10 on every Redis reply
./deploy/fault.sh redis-clear                       # remove latency
./deploy/fault.sh partition gw-1,gw-2 gw-3,gw-4,gw-5
./deploy/fault.sh heal                              # every running gateway
./deploy/fault.sh status
./deploy/fault.sh schedule faults.txt               # lines "<seconds> <command> [args]", from now
```

- Log line: `{"fault":"gw-kill","target":"gw-3","ts_ns":…,"ok":true,"docker_ts":"…"}`. `ts_ns` is
  Unix nanoseconds on the host, taken when the command returns, the same unit as the gateway
  logs' `admit_ts`. Kills and starts also carry `docker_ts`, Docker's own stop/start time (the
  same clock the gateways use); partitions use the time `partition.sh` reports.
- Gateways reach Redis as `toxiproxy:6379`. `redis-down` and `redis-latency` act only on that path;
  `localhost:6379` from the host goes straight to Redis.
- `docker kill` does not trigger Redis's `unless-stopped` restart, so `redis-kill` stays down until
  `redis-start`.
- Partitions call `limiter/gossip/tools/partition.sh` (iptables DROP between the two groups' IPs,
  from a helper container; needs the `tokengate/gateway:dev` image). The LB, workers, Redis and
  Prometheus stay reachable from both sides.
- `schedule` fires each line at its offset from when it starts, in file order; lines with the same
  offset run one after another. The log records when each actually happened (usually 0.1–0.4 s
  after its offset), plus a `schedule-start` line.

## Files

| File | What |
|---|---|
| `cluster.sh` | Entry point: generates the gateway file for N, then runs Compose |
| `docker-compose.yml` | LB, Redis, Toxiproxy, workers, Prometheus, Grafana, network |
| `toxiproxy.json` | Toxiproxy's `redis` proxy (`:6379` → `redis:6379`), loaded at startup |
| `fault.sh` | Fault injection: gateway/Redis crash, Redis cut/latency, partition, heal, schedule |
| `gen-gateways.sh` | Gateway template; writes `gateways.nN.yml` and `prometheus/targets.nN.json` |
| `gateways.nN.yml`, `prometheus/targets.nN.json` | Generated on every run and gitignored. Don't edit; change `gen-gateways.sh` |
| `prometheus/prometheus.yml` | Scrape config (1 s interval, gateway targets from `prometheus/targets/`); loads the alert rules |
| `prometheus/rules/token-budget.yml` | Token-budget alerts, and their `promtool` tests in `token-budget.test.yml` |
| `grafana/provisioning/` | Grafana datasource and dashboard provider |
| `grafana/dashboards/tokengate.json` | The TokenGate dashboard (see [Dashboard](#dashboard)) |
| `haproxy.cfg` | Lists gw-1 … gw-10; gateways that aren't running stay DOWN |
| [`aws/`](aws/README.md) | The same cluster on EC2 across availability zones (#44): Terraform and setup scripts |

Gateways are separate services, not `--scale` replicas: strategy C needs a stable, known
node ID per gateway.

## Network

`172.28.0.0/24`. Use service names inside the cluster; fixed IPs exist for HAProxy and
partition experiments.

| Service | Address |
|---|---|
| `lb` | 172.28.0.2 |
| `prometheus` | 172.28.0.3:9090 |
| `grafana` | 172.28.0.4:3000 |
| `redis` | 172.28.0.5:6379 |
| `toxiproxy` | 172.28.0.6:6379 (Redis proxy), :8474 (API) |
| `gw-i` | 172.28.0.(10+i):8080, gossip 7946 TCP+UDP |
| `worker-i` | 172.28.0.(20+i):8000 |

- HAProxy checks `GET /healthz` every 500 ms; two failures mark a gateway DOWN (~1 s).
- Requests are never retried on another gateway (would reserve tokens twice).
- Gateways have `restart: "no"`, so a killed gateway stays down.
- N tops out at 10: gw-11 would collide with worker-1's IP.

## Gateway environment

The gateway must read these (directly or as flag defaults):

| Variable | Value |
|---|---|
| `NODE_ID` | `gw-i` |
| `NODES` | `gw-1,…,gw-N`, same on every gateway |
| `SEEDS` | `gw-1:7946,gw-2:7946` |
| `LIMITER`, `ON_LIMITER_ERROR`, `SYNC_INTERVAL`, `SIZING_PROMPT` | from the host |
| `LISTEN_ADDR` | `:8080` |
| `TENANTS_CONFIG` | `/etc/tokengate/tenants.yaml` (from `config/tenants.yaml`) |
| `REDIS_ADDR` | `toxiproxy:6379` (Redis through Toxiproxy) |
| `WORKERS` | `http://worker-1:8000,…,http://worker-4:8000` |
| `LOG_PATH` | `/logs/gw-i.jsonl` |

Workers get `LISTEN_ADDR=:8000` and `TIME_SCALE` from the host (default 1).
