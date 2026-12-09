# Redis crash (#35)

Kill Redis in the middle of an over-quota run and bring it back a minute later. Strategy A
(centralized Redis) is run with both failure modes; strategy B (local + sync) with its
fixed-share fallback. Strategy C (gossip) does not use Redis and is not run here.

Full tables: [`results/summary.md`](results/summary.md) (CSV: [`results/summary.csv`](results/summary.csv),
one row per run × phase × tenant, plus `all`).

![Admitted tokens/s per run](results/admitted_tokens.png)

## Results

One run each, N = 5 gateways, ~2,320 requests per run, ~4× every tenant's quota.

| run | outage: what happened | outage: used / quota-bound, tenant-large | recovery |
|---|---|--:|---|
| A, fail closed | 581 of 583 requests → 503 `limiter_unavailable`, nothing admitted | 0 / 120,298 | errors stop 0.71 s after `docker start`; the empty Redis refills every bucket, so the first 20 s admit a full burst again |
| A, fail open | all 578 requests admitted unmetered (`admitted_fail_open`) | 273,153 / 120,270 (**+152,883**) | as closed, plus 6 more unmetered requests in the first 0.5 s; whole run after warm-up is +214,586 over the bound for tenant-large |
| B, sync | no request saw an error; each node ran on burst/N, tpm/N | 60,682 / 120,241 | nodes left fallback 0.19–0.43 s after `docker start`; then the outage usage is pushed to the fresh bucket and tenant-medium admits nothing for ~40 s (see below) |

- **Latency.** A's outage requests fail on a DNS lookup (`lookup redis … no such host`: Docker
  removes the name of a killed container), P50 9–11 ms / P99 15–22 ms, so they never wait for the
  50 ms limiter timeout. B's latency is unchanged by the outage (P50 0.3 ms over all requests),
  because Reserve never calls Redis. Gateway P50 over all requests: A 0.9–1.4 ms outside the
  outage, B 0.3 ms.
- **Detection.** A's first failed request came 0.09–0.11 s after the kill. B's nodes logged
  "falling back" 0.04–0.21 s after it (the next one or two syncs).

### B starves requests bigger than its share floor

B's per-node bucket holds `max(burst/N, req)` with `req = max_tokens + 262` (the shortest prompt),
and a node gets a share of `max(balance/N, min(balance, req))` at each sync. This trace's prompts
are much longer than 262 tokens, so:

- **tenant-small got 0 tokens in every phase under B** (A: ~1,700 a minute). Its node capacity is
  max(2000/5, 774) = 774 tokens, and its smallest request in this window reserves 807.
- **tenant-medium** (median reservation 1,485 > req 1,286) is only admitted once the global
  balance is ≥ ~5 × 1,485 ≈ 7,400. After the restart the empty Redis starts at burst (10,000), the
  pushed outage usage (10,812) takes it to about 0, and refilling to ~7,400 at 167 tokens/s takes
  ~45 s: medium was admitted nothing from 180 s to 220 s and used 1,939 of ~10,000 in the recovery
  minute. tenant-large dips for ~10 s for the same reason.

This is a limitation of B's sizing, not of the fallback: during the outage B kept every tenant
within its quota. It is not fixed here.

## Setup

- `deploy/cluster.sh 5`, fresh cluster per run (fresh, empty Redis), `TIME_SCALE=0` (mock
  workers don't sleep: latency is LB + gateway + limiter, and a reservation is reconciled
  right after it is taken). A: `--limiter=redis`, limiter timeout 50 ms (A's) / 100 ms (the
  gateway's); B: `--limiter=sync`, default Δ = 100 ms, N = 5.
- Workload: BurstGPT window starting at trace second 3,708,000, 2,400 trace seconds at
  `-speed 10` → 240 s of wall time, `-max-tokens none`, tenant seed 42. Chosen as the steadiest
  4-minute window over quota: every tenant is at 3.7–4.7× its tpm in every minute, and 60 of
  tenant-small's 61 requests fit its 2,000-token bucket. (The baseline's hour at 1,620,000 is
  30× over quota at this speed and 68 of 70 tenant-small requests exceed its burst.)
- Timeline from the load start: 0–60 s warm-up (excluded), 60 s → kill steady, `docker kill`
  Redis at 120 s, outage, `docker start` at 180 s, recovery until the load ends at 240 s.
  Redis answered PING 0.17–0.23 s after `docker start`. Exact times are in the results
  and in each `logs/<run>/meta.json` (Unix ns).
- Redis has `restart: unless-stopped`, but a `docker kill` counts as a manual stop: each
  `redis.stdout.log` shows exactly two starts.

## Definitions

- **Phase** of a request: by its `admit_ts`. Phase windows use the actual kill / restart times.
- **used** = admitted − refunds = Σ (actual_input + actual_output) over `admitted`,
  `admitted_fail_open` and `worker_error`. "admitted" tokens are what was reserved; for
  `admitted_fail_open`, which reserves nothing, its actual cost.
- **bound** per tenant = burst + tpm × window / 60, i.e. what a bucket that starts full can
  allow. **overshoot** = used − bound; > 0 means over quota whatever the starting state.
- **Latency**: the gateway's `total_ms`, nearest-rank percentiles (as `cmd/loadgen`), over every
  request in the phase and over admitted ones.
- **Recovery**: A, the last request after `docker start` that was still `rejected_limiter_error` /
  `admitted_fail_open`; B, each node's "sync recovered" log line (Docker's ns timestamp).

## Files

| Path | What |
|---|---|
| `run.sh <a-closed\|a-open\|b-sync>` | one run: fresh cluster, load, kill, restart, logs |
| `archive.sh <run>` | compresses `raw/<run>/` into `logs/<run>/` (run.sh calls it) |
| `analyze.py` | `logs/` → `results/summary.md`, `summary.csv`, `admitted_tokens.png` |
| `logs/<run>/` | committed: `meta.json`, merged gateway logs `gw-*.jsonl.gz`, `loadgen.csv.gz`, container logs `*.stdout.log.gz`, `loadgen-summary.txt` |
| `raw/` | gitignored working files, the replay file and the trace |

## Reproduce

Needs Docker, Go and Python 3 with matplotlib (for the plot only).

```bash
BUILD=1 ./experiments/redis_crash/run.sh a-closed
./experiments/redis_crash/run.sh a-open
./experiments/redis_crash/run.sh b-sync
python3 experiments/redis_crash/analyze.py
```

`run.sh` writes the replay file to `raw/` with `cmd/tracegen`, which downloads the BurstGPT trace
(release v2.0, `BurstGPT_1.csv`, ~50 MB, from [github.com/HPMLL/BurstGPT](https://github.com/HPMLL/BurstGPT),
hash-checked) into `loadgen/traces/raw/`. Neither the trace nor replay files are committed
(the same as `experiments/preliminary`); `go run ./cmd/tracegen` regenerates them
byte-identically. The window search above used the whole-trace replay
(`go run ./cmd/tracegen -out experiments/redis_crash/raw/full.csv`).

Overrides: `N`, `SPEED`, `START`, `SEED`, `KILL_AT`, `OUTAGE`; `KEEP=1` leaves the cluster up.

## Caveats

- One run per configuration, on one laptop (Docker Desktop, see `meta.json`).
- Run 3's container logs were captured with `docker logs -t` by hand during the run (run.sh
  now does this); runs 1–2 have whole-second timestamps there, which they don't need.
- The bound assumes the bucket is full at the start of each phase, so it is lenient: A's
  recovery minute admitting a fresh burst after Redis lost its state stays under it.
