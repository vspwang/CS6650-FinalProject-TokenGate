# How TokenGate works

LLM providers sell capacity in tokens per minute, and every tenant gets a TPM quota. Enforcing
that on one machine is a solved problem: keep a token bucket per tenant. It gets harder once
the gateway runs on several nodes behind a load balancer, because a tenant's requests can land
on any of them. If the nodes check a shared counter on every request, each request pays an
extra round trip and the counter becomes a single point of failure. If they don't coordinate,
a tenant can use more than its quota. TokenGate implements three answers to this and measures
how each one behaves, both under normal load and when things fail.

There is a second, LLM-specific problem: the gateway has to decide before it knows the cost.
It knows roughly how long the prompt is, but the output length only becomes known when the
response finishes streaming.

## The cluster

```
load generator ──> load balancer ──┬──> gateway gw-1 ──┐
  (BurstGPT replay)                ├──> gateway gw-2 ──┼──> workers (mock worker or Ollama)
                                   └──> gateway gw-N ──┘
                                            │
                              limiter state: Redis (A, B) or peer nodes (C)
```

All gateways run the same Go binary. The only thing that changes between experiments is the
`--limiter` flag, which picks the strategy. Every gateway exports the same Prometheus metrics
and writes one JSON log line per request, so results from different strategies can be compared
directly.

## What happens to one request

A client sends an OpenAI-style `POST /v1/chat/completions` with an `X-Tenant-ID` header.

The gateway first checks the tenant against `config/tenants.yaml` and returns 401 if it is
unknown. It then estimates the prompt size (characters / 4, plus the chat template's tokens)
and settles on a `max_tokens`: the client's value, or the tenant's default, never more than the
tenant's cap. It
writes that value back into the request body, so the worker can't produce more than was paid
for.

Next it calls `Reserve(tenant, input_estimate + max_tokens)`. If the limiter says no, the
client gets 429. If it says yes, the gateway forwards the request to a worker (round robin)
and streams the response back chunk by chunk.

When the stream ends, the worker's last chunk carries a `usage` block with the real prompt and
completion token counts. The gateway calls `Reconcile(tenant, reserved, actual)` once, which
refunds what wasn't used, or charges extra if the prompt estimate was too low. If the client
disconnects or the worker dies halfway, the gateway still reconciles, using its own estimate of
what was streamed, so a reservation is never leaked.

The reason for reserving the full `max_tokens` up front is safety. The gateway can't know the
output length, and admitting optimistically would let a tenant blow through its quota with a
burst of long answers. The cost is over-reservation. In the BurstGPT trace the median response
is only 36 tokens. With `max_tokens` fixed at 1,024, about 55% of all reserved tokens would end
up refunded. Reconcile gives them back, but while a request is still streaming those tokens are
held, which can make the limiter reject requests it would have had room for. That trade-off
between holding too much and risking overshoot is one of the things we measure.

## The Limiter interface

Every strategy implements the same two methods (`limiter/limiter.go`):

```go
Reserve(ctx context.Context, tenant string, n int64) (bool, error)
Reconcile(ctx context.Context, tenant string, reserved, actual int64) error
```

`false` means over quota. An error means the limiter couldn't decide, for example because Redis
is unreachable. What the gateway does then is a flag: with `--on-limiter-error=closed` it
returns 503, and with `open` it lets the request through without counting it.

| Strategy | Where the quota lives | What it costs | When Redis or the network fails |
|---|---|---|---|
| A, centralized (`limiter/redis`) | One token bucket per tenant in Redis, updated by a Lua script | A Redis round trip on every Reserve and Reconcile | Nodes can't decide, so they fail open or closed depending on the flag |
| B, local + sync (`limiter/sync`) | A local bucket on each node, reconciled with Redis every Δ ms; each node spends its share (remaining / N, but at least one request) of the last global balance | Nearly free per request, but nodes don't see each other's usage until the next sync, so a tenant can overshoot, more so with a larger Δ | Each node falls back to a fixed share (burst / N, tpm / N, but at least one request) until Redis comes back |
| C, gossip leasing (`limiter/gossip`) | Split among a few "holder" gateways per tenant (all of them for big tenants); memberlist only tracks who is alive | Local when the node holds a share or a loan; otherwise it asks a holder, at most 10 ms per try and 20 ms in total, and no answer in time is a "no" (429), not an error | Doesn't use Redis. A crashed holder's share sits idle until it restarts. In a partition each side spends only the shares it can reach, so coordination adds no overshoot, but a side with no holder of a tenant rejects that tenant |

There is also an in-memory stub (`limiter/stub`) with no coordination between nodes, used for
local development and tests. The details of C are in `docs/gossip.md`.

## Workers

Experiments mostly run against a mock worker instead of a real model, so that runs are cheap
and repeatable. Its timing comes from benchmarking Qwen2.5-0.5B on Ollama
(`experiments/preliminary/ollama_bench`):

- time to first token ≈ 11.3 ms + 0.335 ms per input token, so about 36 ms for a 74-token
  prompt and 790 ms at 2,324 tokens (the measured medians were 41 ms and 762–788 ms);
- then one token every 1/87.5 s, which is the median decode rate we measured.

The load generator can tell the mock exactly how many input and output tokens to use, so a
trace can be replayed with the same lengths it was recorded with. For the final demo the mock
can be swapped for a real Ollama worker, since both speak the same API.

## What we measure

The main number is **overshoot**: tokens admitted above a tenant's quota, measured in tokens
since that is the unit LLM capacity is billed in. We compute it afterwards from the merged
per-request logs of all gateways. Alongside it we track false rejections (requests turned away
while the tenant still had quota), the latency each strategy adds on top of a no-limiter
baseline (P50 and P99), throughput, and how long the cluster takes to recover after a fault.

Each strategy runs under normal load, a single-tenant spike, a gateway crash and a network
partition, plus a sweep over the cluster size. A and B also run under a Redis crash (C doesn't
use Redis), and B under a sweep of its sync interval Δ.
