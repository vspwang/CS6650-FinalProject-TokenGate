# loadgen

Load generator with open-loop BurstGPT trace replay (#26, #27).

**Owner: Aarushi.**

- `loadgen/trace/`: parses the BurstGPT CSV, assigns requests to tenants, and reads and writes replay files.
- `cmd/tracegen/`: CLI that downloads the trace and writes the replay file (#26).
- The replay runner itself is #27 (not built yet). It should load the file with `trace.ReadReplay`.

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
