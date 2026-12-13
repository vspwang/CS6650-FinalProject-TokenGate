# TokenGate

A distributed rate limiter for multi-tenant LLM serving. It holds each tenant to a
tokens-per-minute quota across several gateway replicas, with three interchangeable ways for
the gateways to coordinate, and an experiment setup to compare them under load and failures.
Built for CS6650 (Fall 2026) by Aarushi ([@aarushikaushikk](https://github.com/aarushikaushikk)), Hanyu ([@HY-D1](https://github.com/HY-D1)),
Vesper ([@vspwang](https://github.com/vspwang)) and Yanni ([@Yifeicarrots](https://github.com/Yifeicarrots)).

## Submission (CS6650 final project)

| Graded part | Where |
|---|---|
| 1. Code | This repository. The README introduces the project; [commits](https://github.com/vspwang/CS6650-FinalProject-TokenGate/commits/main), [issues](https://github.com/vspwang/CS6650-FinalProject-TokenGate/issues?q=is%3Aissue) and [pull requests](https://github.com/vspwang/CS6650-FinalProject-TokenGate/pulls?q=is%3Apr) show how it progressed |
| 2. Project management | [`docs/project-management.md`](docs/project-management.md), with the [milestones](https://github.com/vspwang/CS6650-FinalProject-TokenGate/milestones?state=closed) |
| 3. Experiments report | [`submission/experiments-report.pdf`](submission/experiments-report.pdf); the code, data and plots behind it are in [`experiments/`](experiments/) |
| Final presentation | [`submission/presentation.pdf`](submission/presentation.pdf) |

## Why we built it

LLM providers sell capacity in tokens per minute, so a multi-tenant LLM service has to hold each
tenant to a TPM quota. With one gateway that's a token bucket per tenant. A real service runs
several gateways behind a load balancer, and a tenant's requests can land on any of them, so the
gateways have to coordinate somehow. Each option trades accuracy against latency and
availability:

- **A, centralized:** one bucket per tenant in Redis. Exact, but every request pays a Redis round
  trip, and Redis becomes a single point of failure.
- **B, local + sync:** each gateway keeps a local bucket and syncs with Redis every Δ ms. Almost
  free per request, but a tenant can overshoot between syncs.
- **C, gossip leasing:** no Redis. Each tenant's quota is split among a few "holder" gateways
  (all of them for big tenants), which lend to the others. No central dependency, but a crashed or cut-off holder takes its share with it.

LLM traffic adds a second problem: a request's cost is only known once the answer has finished
streaming. The gateway reserves `input + max_tokens` up front and gives back what wasn't used.

We built all three strategies behind the same gateway so the only difference between runs is
`--limiter`, and measured overshoot, false rejections and latency under normal load and under
failures.

## What we built

- **Gateway** (Go): OpenAI-compatible `/v1/chat/completions`, tenant check, Reserve before
  forwarding, SSE streaming proxy, Reconcile with the real token counts afterwards, Prometheus
  metrics and a JSON log line per request.
- **Three limiter strategies** behind one two-method interface (`limiter/limiter.go`), plus an
  in-memory stub and a no-limiter baseline.
- **A test bed:** a Docker Compose cluster (HAProxy, N gateways, Redis behind Toxiproxy, mock
  workers, Prometheus and Grafana), a mock LLM worker timed on Qwen2.5-0.5B, a load generator
  that replays the BurstGPT trace, fault injection, and an analysis that computes overshoot from
  all gateways' merged logs.
- **A real-model demo** with Ollama in place of the mock workers ([`demo/`](demo/)).

## Architecture

```
load generator ──> HAProxy ──┬──> gateway gw-1 ──┐
  (BurstGPT replay)          ├──> gateway gw-2 ──┼──> mock workers, or Ollama for the demo
                             └──> gateway gw-N ──┘
                                      │
                    Redis via Toxiproxy (A, B), or the gateways themselves (C)

             Prometheus scrapes every gateway, Grafana shows the dashboard
```

[`docs/architecture.md`](docs/architecture.md) walks through a request and compares the three
strategies in detail.

## Experiments

Each folder has its question, setup, results and plots. The report summarizes them.

| Experiment | Question | Folder |
|---|---|---|
| No-limiter baseline | How much latency does the cluster add without any limiter? | [`experiments/baseline/`](experiments/baseline/) |
| Normal load | Overshoot, false rejections and latency of A, B and C near quota | [`experiments/normal/`](experiments/normal/) |
| Single-tenant spike | Does one tenant at 10× its quota get through, or hurt the others? | [`experiments/spike/`](experiments/spike/) |
| Gateway crash | What happens when a gateway dies and comes back? | [`experiments/gw_crash/`](experiments/gw_crash/) |
| Redis crash | A failing open vs. closed, and B's fallback, when Redis goes away | [`experiments/redis_crash/`](experiments/redis_crash/) |
| Network partition | Gateways cut into two groups | [`limiter/gossip/tools/run36/`](limiter/gossip/tools/run36/) (C), [`experiments/partition_ab/`](experiments/partition_ab/) (A, B) |
| Sweeps | B's sync interval Δ, and cluster size N from 5 to 10 | [`experiments/sweeps/`](experiments/sweeps/) |
| EC2 | The normal-load runs again on EC2 across three availability zones | [`experiments/aws/`](experiments/aws/) |

## How it progressed

We agreed on the shared contracts first, then worked in three milestones: gateway and strategy A
end to end, B and C plugged in, then experiments. Stand-ins (a stub limiter, a mock worker, a
simulator for C) let everyone build in parallel. Every change went through a pull request with
CI. [`docs/project-management.md`](docs/project-management.md) has the plan, who did what and the
problems we ran into.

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
