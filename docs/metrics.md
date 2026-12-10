# Metrics

Prometheus metrics every gateway exports at `GET /metrics`. Source of truth:
[`metrics/metrics.go`](../metrics/metrics.go). **Shared contract**: changing a name, label or label
value needs team agreement and must update both files in one PR.

## Rules

- Every name starts with `tokengate_`; units are in the name (`_seconds`, `_tokens`, `_total` for counters).
- No node label in the code: Prometheus adds `instance` (`gw-3:8080`), and the scrape config adds `node` (`gw-3`).
- `tenant` is a configured tenant ID, or `unknown` for an unrecognised `X-Tenant-ID` (the raw header is
  never used as a label).
- The gateway records the two limiter metrics around every `Reserve` / `Reconcile`. Limiters must not
  record them; they record only their own strategy's metrics.

## Gateway

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `tokengate_requests_total` | counter | `tenant`, `result` | Requests by outcome |
| `tokengate_tokens_reserved_total` | counter | `tenant` | Tokens reserved (input estimate + `max_tokens`) |
| `tokengate_tokens_used_total` | counter | `tenant`, `kind` | Tokens actually used (worker's `usage` chunk) |
| `tokengate_tokens_refunded_total` | counter | `tenant` | `reserved - actual` when the request used less than reserved |
| `tokengate_tokens_charged_total` | counter | `tenant` | `actual - reserved` when it used more (input underestimated) |
| `tokengate_request_duration_seconds` | histogram | `tenant`, `phase` | Latency seen by the gateway |
| `tokengate_inflight_requests` | gauge | — | Requests streaming through this node |
| `tokengate_tenant_quota_tpm` | gauge | `tenant` | Configured TPM quota; set once at startup with `metrics.SetTenantQuotas(cfg)` |

- `result`: `admitted`, `rejected_quota` (429), `unknown_tenant` (401), `bad_request` (400, before
  `Reserve`), `worker_error` (admitted, then the worker failed: 502), `rejected_limiter_error` /
  `admitted_fail_open` (limiter errored; which one depends on `--on-limiter-error`)
- `kind`: `input`, `output` · `phase`: `first_token`, `total`
- Each request is counted once, under one `result`. If a stream ends without a `usage` chunk, the
  gateway records its own estimate as used.
- The gateway records refund or charge with `metrics.RecordReconcile(tenant, reserved, actual)`, so
  `reserved + charged = used + refunded` always balances.

## Limiter calls (all strategies, recorded by the gateway)

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `tokengate_limiter_call_duration_seconds` | histogram | `strategy`, `op`, `result` | Time inside `Reserve` / `Reconcile` |
| `tokengate_limiter_errors_total` | counter | `strategy`, `op`, `reason` | Calls that couldn't decide |

- `strategy`: `stub`, `none` (no limiter, the #28 baseline), `redis` (A), `sync` (B), `gossip` (C) · `op`: `reserve`, `reconcile`
- `result`: `ok`, `rejected`, `error` · `reason`: `timeout`, `unavailable`, `other`

## Strategy B (local + sync)

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `tokengate_sync_last_success_timestamp_seconds` | gauge | — | Unix time of last successful sync |
| `tokengate_sync_duration_seconds` | histogram | — | One sync round trip to Redis |
| `tokengate_fallback_active` | gauge | — | `1` while on fixed-share fallback (Redis down) |
| `tokengate_local_allowance_tokens` | gauge | `tenant` | Tokens left before the next sync |

## Strategy C (gossip)

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `tokengate_lease_tokens` | gauge | `tenant` | Quota this node holds ("holder share" in [`gossip.md`](gossip.md)) |
| `tokengate_lease_borrows_total` | counter | `kind`, `result` | Borrow attempts. `kind`: `take`, `loan`; `result`: `granted`, `denied`, `timeout` |
| `tokengate_gossip_members` | gauge | — | Peers seen as alive |

**Buckets:** limiter and sync histograms 0.1 ms – 2 s; request histogram 50 ms – ~100 s.

## Example queries

```promql
sum by (tenant) (rate(tokengate_tokens_used_total[1m])) * 60                         # tokens/min per tenant
max by (tenant) (tokengate_tenant_quota_tpm)                                          # quota line to plot against it
sum by (tenant, result) (rate(tokengate_requests_total{result!="admitted"}[1m]))     # non-admitted/s
histogram_quantile(0.99, sum by (le, strategy) (rate(tokengate_limiter_call_duration_seconds_bucket{op="reserve"}[1m])))  # P99 added latency
sum by (node) (rate(tokengate_requests_total{result=~"admitted.*"}[1m]))             # throughput per node
time() - tokengate_sync_last_success_timestamp_seconds                                # B: sync lag
```

All of these are panels on the Grafana dashboard ([`deploy/README.md`](../deploy/README.md#dashboard)).

**Overshoot and false rejections** come from the gateway's per-request logs (#10, #31), not from these
metrics, which are too coarse for that.
