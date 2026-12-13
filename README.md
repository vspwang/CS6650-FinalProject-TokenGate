# TokenGate

A distributed rate limiter for multi-tenant LLM serving. Each tenant has a tokens-per-minute
quota, enforced across N gateway replicas by one of three strategies: (A) centralized Redis
token bucket, (B) local buckets synced to Redis, (C) gossip leasing. The gateway reserves
`input + max_tokens` at admission and reconciles with actual usage when the response ends.

```
load generator ──> HAProxy ──┬──> gateway gw-1 ──┐
  (BurstGPT replay)          ├──> gateway gw-2 ──┼──> mock workers, or Ollama for the demo
                             └──> gateway gw-N ──┘
                                      │
                    Redis via Toxiproxy (A, B), or the gateways themselves (C)

             Prometheus scrapes every gateway, Grafana shows the dashboard
```

[`docs/architecture.md`](docs/architecture.md) explains how it works and how the three
strategies differ.

## Running it

Everything runs in Docker Compose. To start 5 gateways with strategy A and send one request:

```bash
LIMITER=redis ./deploy/cluster.sh 5 up -d --build
```

```bash
curl -N localhost:8080/v1/chat/completions -H 'X-Tenant-ID: tenant-small' \
  -d '{"messages":[{"role":"user","content":"hi"}],"stream":true,"max_tokens":20}'
```

`LIMITER` is `redis` (A), `sync` (B), `gossip` (C), `memory` (no coordination) or `none`.
Grafana is at http://localhost:3000; stop with `./deploy/cluster.sh 5 down`. More in
[`deploy/README.md`](deploy/README.md).

- [`demo/`](demo/): the cluster in front of a real model (Ollama).
- [`experiments/`](experiments/): how each experiment is run, and the results.

## Layout and owners

| Directory | What | Owner |
|---|---|---|
| `cmd/gateway`, `cmd/mockworker` | Entrypoints (flags and wiring) | Vesper (vspwang) |
| `gateway/` | Request pipeline: auth, estimate, reserve, proxy, reconcile | Vesper |
| `mockworker/` | OpenAI-compatible mock LLM worker | Vesper |
| `estimate/` | Input-token estimator shared by gateway and mock worker | Vesper |
| `limiter/limiter.go` | **Shared contract**: the `Limiter` interface | Vesper (team review) |
| `limiter/stub/`, `limiter/none/` | In-memory bucket per node; a limiter that admits everything (baseline) | Vesper |
| `limiter/limitertest/` | Conformance tests every strategy runs | Yanni |
| `limiter/redis/` | Strategy A: centralized Redis + Lua | Yanni (Yifeicarrots) |
| `limiter/sync/` | Strategy B: local buckets + periodic sync | Yanni |
| `limiter/gossip/` | Strategy C: gossip leasing (memberlist) | Hanyu (HY-D1) |
| `config/` | **Shared contract**: `tenants.yaml` schema and loader | Yanni |
| `metrics/` | **Shared contract**: Prometheus metric names | Aarushi (aarushikaushikk) |
| `loadgen/`, `cmd/loadgen`, `cmd/tracegen` | BurstGPT trace parsing and open-loop replay | Aarushi |
| `deploy/` | Dockerfiles (gateway, mock worker: Vesper); Compose, Toxiproxy, Prometheus/Grafana (Aarushi) | Vesper, Aarushi |
| `experiments/` | Experiment runner, analysis, results | Aarushi |
| `demo/` | Real-model demo with Ollama | Vesper |
| `docs/` | Design notes and contracts (see [`docs/README.md`](docs/README.md)) | everyone |

Shared contracts change only with agreement from the whole team.

## Build and test

Requires Go 1.26 or newer.

```bash
go build ./...
go vet ./...
go test -race ./...
```

CI runs the same three commands on every pull request.
