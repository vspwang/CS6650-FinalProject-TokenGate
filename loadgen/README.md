# loadgen

Load generator with open-loop BurstGPT trace replay (#26, #27).

**Owner: Aarushi.**

- `loadgen/trace/`: parses the BurstGPT CSV, assigns requests to tenants, and reads and writes replay files.
- `cmd/tracegen/`: CLI that downloads the trace and writes the replay file (#26).
- `loadgen/runner/`: replays a replay file open-loop and records one result per request (#27).
- `cmd/loadgen/`: CLI around the runner: flags, the results CSV and a summary (#27).

## Replay file (#26)

### Reproduce

```bash
go run ./cmd/tracegen
```

This downloads the trace into `loadgen/traces/raw/` (about 50 MB, checked against a pinned SHA-256) and writes `loadgen/traces/burstgpt_replay.csv`. Both paths are gitignored: regenerate the files rather than committing them. With the same inputs, flags and seed, the output is byte-identical. The default run has SHA-256 `061f567b18bc6268f8dbea71af9e994502bc183cbf0793143dcfdc82d3372dea`.

| flag | default | meaning |
|---|---|---|
| `-url` | BurstGPT v2.0 `BurstGPT_1.csv` | trace to download |
| `-sha256` | pinned | expected hash; empty skips the check |
| `-cache` | `loadgen/traces/raw/BurstGPT_1.csv` | downloaded trace; reused when the hash matches |
| `-tenants` | `config/tenants.yaml` | tenants to map onto |
| `-seed` | `42` | tenant assignment seed |
| `-start`, `-duration` | `0`, `0` (whole trace) | time window in trace seconds; output timestamps start at 0 |
| `-drop-fails` | `true` | drop failed requests (0 response tokens) |
| `-out` | `loadgen/traces/burstgpt_replay.csv` | output file |

### Format

CSV, sorted by time:

```
timestamp_s,tenant,input_tokens,output_tokens
5,tenant-large,472,18
45,tenant-large,1087,230
```

- `timestamp_s`: seconds from the start of the replay (when to send).
- `tenant`: the `X-Tenant-ID` header value.
- `input_tokens` / `output_tokens`: the prompt size, and how many tokens the mock worker should generate.

### Source

[BurstGPT](https://github.com/HPMLL/BurstGPT), release v2.0, `BurstGPT_1.csv`. It holds 1,429,737 requests to ChatGPT and GPT-4 over about 61 days (5,269,973 s), with columns `Timestamp, Model, Request tokens, Response tokens, Total tokens, Log Type`. 25,443 rows have 0 response tokens (failed requests) and are dropped by default.

### Tenant mapping

The trace has no user or tenant column, so tenants are synthetic. Each request is assigned at random to a tenant from `config/tenants.yaml`, weighted by the tenant's `tpm`:

```
weight(t) = tpm(t) / Σ tpm
```

With the current file (2000 / 10000 / 60000 TPM) that gives 2.8% / 13.9% / 83.3%. Every tenant then receives about the same load *relative to its own quota*, so no tenant is overloaded just because of its size. The seed makes the assignment repeatable. Tenants are sorted by ID first, so the order in the YAML file doesn't matter.

### Tenant size distribution

From the default run (whole trace, seed 42, failures dropped, 1,404,294 requests):

| tenant | tpm | burst | weight | requests | share | input tok | output tok | avg tok/min | avg/tpm | > burst |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| tenant-large | 60000 | 60000 | 83.3% | 1170523 | 83.4% | 727950389 | 147057348 | 9962 | 0.17 | 0 |
| tenant-medium | 10000 | 10000 | 13.9% | 194989 | 13.9% | 121086513 | 24375877 | 1656 | 0.17 | 11 |
| tenant-small | 2000 | 2000 | 2.8% | 38782 | 2.8% | 23936538 | 4845588 | 328 | 0.16 | 4802 |

`tracegen` prints this table at the end of every run.

What the table tells you about experiments:

- **At real-time speed, load averages about 17% of each tenant's quota.** The bursts are what hit the limit, not the average. To create sustained contention, replay faster with the #27 rate multiplier: at about 6x, average load roughly matches the quota.
- **The `> burst` column** counts requests whose `input + output` exceeds the tenant's bucket. The gateway can never admit these, whatever the timing. That is 12% of tenant-small's requests (its burst is only 2000 tokens). They are kept, not filtered, because rejecting them is real gateway behaviour. Exclude them when comparing admission rates across strategies.
- **The trace is sparse early on.** The first hour has only 37 requests, so choose `-start` / `-duration` with that in mind rather than using `-duration 3600` alone.

## Replay runner (#27)

### Run

```bash
go run ./cmd/loadgen -target http://localhost:8080 -speed 6 -max-duration 10m -out loadgen/results/run1.csv
```

`-target` can be the load balancer (`:8080` in Compose), one gateway, or a mock worker directly
(`:8000`), because they all speak the same API (docs/api.md). Ctrl-C stops sending, aborts the
requests in flight (recorded as `canceled`) and still writes the file and summary.

| flag | default | meaning |
|---|---|---|
| `-replay` | `loadgen/traces/burstgpt_replay.csv` | replay file from `cmd/tracegen` |
| `-target` | `http://localhost:8080` | base URL; requests go to `-path` on it |
| `-path` | `/v1/chat/completions` | request path |
| `-speed` | `1` | rate multiplier: each timestamp is divided by it, so `6` sends six times as fast |
| `-max-tokens` | `none` | `none`: no `max_tokens` in the body, so the gateway reserves the tenant's default and reconciles down. `exact`: send the trace's `output_tokens` |
| `-timeout` | `5m` | per request, from send to the end of the stream |
| `-max-inflight` | `0` (no cap) | while this many requests are in flight, new ones are **dropped** (`client_dropped`), never delayed |
| `-max-duration` | `0` (whole file) | stop sending after this much wall time; requests in flight still finish |
| `-limit` | `0` (all) | send only the first N entries |
| `-model` | `qwen2.5:0.5b` | `model` field (the mock ignores it) |
| `-out` | `loadgen/results/results.csv` | per-request results (gitignored) |

### What it sends

For each entry, a streaming request with `X-Tenant-ID`, `X-Mock-Input-Tokens: input_tokens` and
`X-Mock-Output-Tokens: output_tokens`. The prompt is exactly 4 ASCII characters per input token, so
the gateway's characters/4 estimate equals the mock's prompt count, and estimate error stays out of
the overshoot numbers (docs/api.md). `stream_options.include_usage` is set so the usage chunk
comes back even when going to a worker directly.

### Open loop

A single scheduler sends each entry at `start + timestamp_s / speed` and never waits for responses,
so a slow or overloaded server can't slow the arrivals down. Each row has the scheduled time and
the actual send time. If the generator falls behind (`lag_ms` grows), the run stops being a fair
open-loop test. The summary prints send-lag percentiles and warns when the maximum lag is over 100 ms.

**Speed and the mock's time scale.** `-speed` compresses arrivals only. The mock's `--time-scale`
compresses service time. Speeding up arrivals 6x while the mock runs in real time means about six
times as many concurrent streams. For "the same day, six times faster", use `-speed 6` with
`--time-scale 0.1667`. To push a tenant over its quota, use `-speed` alone.

### Results file

One CSV row per entry, in **completion order** (sort by `seq` or `sched_ts` if you need trace order):

```
seq,tenant,sched_ts,send_ts,end_ts,lag_ms,status,outcome,request_id,input_tokens,output_tokens,max_tokens,prompt_tokens,completion_tokens,ttft_ms,total_ms,error
```

- `seq`: row index in the replay file.
- `sched_ts`, `send_ts`, `end_ts`: Unix nanoseconds, the same clock and unit as the gateway's per-request log. `send_ts` is empty for `client_dropped`.
- `request_id`: the gateway's `X-Request-ID`, for joining with the merged gateway logs (#31). Empty when the target is a worker.
- `max_tokens`: what was sent in the body, 0 for none.
- `prompt_tokens`, `completion_tokens`: from the stream's usage chunk, -1 when none arrived.
- `ttft_ms`: send to the first content chunk, 0 if none arrived. `total_ms`: send to end.
- `outcome`, one of:

| outcome | meaning |
|---|---|
| `ok` | 200 and the stream ended with `[DONE]` |
| `rejected_429` | the limiter said no |
| `http_error` | any other status (`error` holds the API error type and message) |
| `stream_incomplete` | 200, but the stream ended without `[DONE]`, which docs/api.md counts as failed |
| `transport_error` | the connection failed |
| `timeout` | hit `-timeout` |
| `canceled` | the run was interrupted while the request was in flight |
| `client_dropped` | not sent because `-max-inflight` was reached |

### Testing

`go test ./loadgen/...` covers replay against the real mock worker handler, the request shape,
the speed multiplier, open-loop sending against a slow server, every failure outcome,
`-max-inflight`, `-limit`, `-max-duration`, cancellation, and the CSV and summary.
