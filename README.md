# TokenGate

A distributed rate limiter for multi-tenant LLM serving. Each tenant has a tokens-per-minute
quota, enforced across N gateway replicas by one of three strategies: (A) centralized Redis
token bucket, (B) local buckets synced to Redis, (C) gossip leasing. The gateway reserves
`input + max_tokens` at admission and reconciles with actual usage when the response ends.

```
load generator -> load balancer -> N gateway nodes (one Limiter each) -> worker pool
```

## Layout and owners

| Directory | What | Owner |
|---|---|---|
| `cmd/gateway`, `cmd/mockworker` | Entrypoints (flags and wiring) | Vesper (vspwang) |
| `gateway/` | Request pipeline: auth, estimate, reserve, proxy, reconcile | Vesper |
| `mockworker/` | OpenAI-compatible mock LLM worker | Vesper |
| `estimate/` | Input-token estimator shared by gateway and mock worker | Vesper |
| `limiter/limiter.go` | **Shared contract**: the `Limiter` interface | Vesper (team review) |
| `limiter/stub/` | In-memory single-node token bucket (local testing, baseline) | Vesper |
| `limiter/redis/` | Strategy A: centralized Redis + Lua | Yanni (Yifeicarrots) |
| `limiter/sync/` | Strategy B: local buckets + periodic sync | Yanni |
| `limiter/gossip/` | Strategy C: gossip leasing (memberlist) | Hanyu (HY-D1) |
| `config/` | **Shared contract**: `tenants.yaml` schema and loader | Yanni |
| `metrics/` | **Shared contract**: Prometheus metric names | Aarushi (aarushikaushikk) |
| `loadgen/` | Load generator, BurstGPT trace replay | Aarushi |
| `deploy/` | Dockerfiles (gateway, mock worker: Vesper); Compose, Toxiproxy, Prometheus/Grafana (Aarushi) | Vesper, Aarushi |
| `experiments/` | Experiment runner, analysis, plots | Aarushi |
| `docs/` | Design notes and API contract (`docs/api.md`) | everyone |

Shared contracts change only with agreement from the whole team. Open questions are marked
`TODO(team)` in the code.

## Build and test

Requires Go 1.26 or newer.

```bash
go build ./...
go vet ./...
go test -race ./...
```

CI runs the same three commands on every pull request.
