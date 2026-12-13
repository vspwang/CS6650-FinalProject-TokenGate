# experiments

Experiment runner, overshoot analysis from merged gateway logs, and plots (#28, #31-#37).

**Owner: Aarushi.**

| Path | What |
|---|---|
| [`run.sh`](run.sh) | Runs one strategy × scenario × repetition end to end (#31) |
| [`analyze.py`](analyze.py) | Overshoot, false rejections, latency, throughput, recovery from one run's logs (#31) |
| [`scenarios/`](scenarios/) | Scenario files: trace window, speed, fault schedule, trace transform |
| `results/` | Per-run results (committed) and `summary.csv`, one row per run |
| `raw/` | Per-request files (gitignored) |
| [`baseline/`](baseline/) | No-limiter latency baseline (#28) |
| [`normal/`](normal/) | Normal load: A, B, C near and below quota (#32) |
| [`spike/`](spike/) | Single-tenant spike: A, B, C, against #32 as the control group; per-phase analysis (#33) |
| [`redis_crash/`](redis_crash/) | Redis crash: A closed / A open / B fallback (#35) |
| [`gw_crash/`](gw_crash/) | Gateway crash: A, B, C with gw-3 killed and restarted (#34) |
| [`partition_ab/`](partition_ab/) | Network partition for A and B; C's runs are in `limiter/gossip/tools/run36` (#36) |
| [`sweeps/`](sweeps/) | Sweeps: B's sync interval Δ, and cluster size N for A, B, C (#37) |
| [`aws/`](aws/) | #32's near-quota runs again on EC2, gateways across three availability zones, compared with the local cluster (#44). Cluster: [`deploy/aws/`](../deploy/aws/README.md) |
| [`preliminary/`](preliminary/) | Pre-build measurements: BurstGPT stats, Ollama bench, estimate error |

## Run

Needs Docker, Go and Python 3 (stdlib only). One run takes about 2 min of setup (cluster,
warm-up, bucket refill) plus the replay (10 min for the default scenarios).

```bash
BUILD=1 ./experiments/run.sh gossip normal 1        # BUILD=1 rebuilds the images
./experiments/run.sh memory gw-crash 1
SPEED=3 TAG=below ./experiments/run.sh gossip normal 1   # override any scenario setting
ON_LIMITER_ERROR=closed TAG=closed ./experiments/run.sh redis redis-crash 1
```

- `strategy`: the gateway's `LIMITER`: `memory` (stub, no coordination), `none`, `redis` (A),
  `sync` (B), `gossip` (C).
- Run id: `<strategy>-<scenario>-n<N>-s<SPEED>[-<TAG>]-r<rep>`. A rerun replaces the run's
  folders and its row in `results/summary.csv`.
- One run at a time (`raw/.lock`); it also refuses to start during a baseline run.
- Env overrides: `N`, `SPEED`, `START`, `DURATION`, `SEED`, `TIME_SCALE`, `MAX_TOKENS`,
  `ON_LIMITER_ERROR`, `SIZING_PROMPT` (C only; default **3389**, the trace P99, the setting
  [`docs/gossip.md`](../docs/gossip.md) gives for the cluster experiments), `SYNC_INTERVAL` (B's Δ,
  default `100ms`; `20ms`/`1s` forms only, since the gateway silently uses 100ms for anything Go
  can't parse), `FAULTS`, `TRANSFORM`, `TAG`, `BUILD=1`, `KEEP=1`, `REFILL_WAIT`.
- Quick smoke test: `DURATION=600 TAG=smoke ./experiments/run.sh memory normal 1` (~4 min), then
  delete `results/*-smoke-*` and its rows in `results/summary.csv`.
- Re-analyze a run without rerunning it:
  `python3 experiments/analyze.py experiments/raw/<run> --out experiments/results/<run> --meta experiments/results/<run>/meta.json --summary experiments/results/summary.csv`

What a run does: build the replay file (cached in `raw/`) and apply the scenario's transform;
start a fresh cluster with the strategy; wait for all N gateways to be UP; send a 200-request
warm-up; **wait until every tenant's bucket has refilled** (the analysis assumes they start
full; 65 s with the current `tenants.yaml`); clear the gateway logs; replay at `SPEED` while
`deploy/fault.sh schedule` fires the scenario's faults; copy the logs; write `meta.json`;
run `analyze.py`; take the cluster down.

## Scenarios

All use tenant seed 42, `TIME_SCALE=0` (mock workers don't sleep, so latency is the
gateway's own) and `-max-tokens none` (the gateway reserves the tenant default, 1,024).

| Scenario | Trace | Faults (seconds after the replay starts) | For |
|---|---|---|---|
| `normal` | hour 540 at speed 6: ~0.94× every tenant's quota on average, bursts above. `SPEED=3`: ~0.47× | — | #32 |
| `overload` | hour 450 (the #28 window) at speed 6: ~11× quota | — | sanity, #37 |
| `spike` | `normal` + tenant-medium at 10× its quota for 100 s (wall 200-300 s from the replay start; 190-290 s in `timeseries.csv`, which counts from the first admission) | — | #33 |
| `gw-crash` | `normal` | 180 `gw-kill 3`, 360 `gw-start 3` | #34 |
| `redis-crash` | `normal` | 180 `redis-kill` (state lost), 360 `redis-start` | #35 |
| `redis-cut` | `normal` | 180 `redis-down` (Toxiproxy), 360 `redis-up` | #35 |
| `partition` | `normal` | 180 `partition gw-1,gw-2 gw-3,gw-4,gw-5`, 360 `heal` | #36 |
| `partition-worst` | `normal` with every prompt cut to 20 tokens | as `partition` | #36 |

The trace's load is very uneven: the median hour is ~0.25× quota at speed 6, hour 450 ~11×.
A new scenario is a `.env` file setting defaults with `: "${VAR:=value}"` (so the environment
wins), plus optionally a `.faults` file (lines `<seconds> <fault.sh command>`) and a
`TRANSFORM` command from [`scenarios/transform.py`](scenarios/transform.py).

## Analysis (`analyze.py`)

Per run, in `results/<run>/`:

| File | Rows |
|---|---|
| `analysis.csv` | one per tenant + `ALL` |
| `by_node.csv` | one per (gateway, tenant): e.g. the sides of a partition |
| `timeseries.csv` | one per (second, tenant): for plots |
| `faults.csv` | one per fault, with recovery time |
| `meta.json`, `loadgen-summary.txt` | settings (B's Δ as `sync_interval`), trace hash, commit, host; for B also the sync loop over the replay (`sync_rounds_per_s`, about N/Δ; `sync_p50_s`, `sync_p99_s`; `sync_fallbacks`, switches into the fixed-share fallback over the containers' life); the loadgen summary |

### Overshoot and false rejections: shadow buckets

Both are scored against an ideal **global** token bucket per tenant, with the limiters' own
rules (refill `tpm/60` per second, capacity `burst`, reserve `input_est + max_tokens` at
admission, reconcile to the actual tokens at the end, a refund never past `burst`). It is replayed
over every gateway's log lines in time order. There are two of these buckets per tenant, one
per question, because a single one drifts away from what really happened in one direction or
the other:

- **Overshoot** (overshoot bucket): a request a gateway admitted while the bucket did not have
  its reservation. Its actual tokens are overshoot tokens. It is **not** charged, since the
  ideal limiter would have refused it. Charging it would leave the bucket in debt, and every
  later request would look like overshoot too. So
  `overshoot_tokens ≥ used_tokens − allowed_tokens` always holds, and
  `overshoot_tokens + shadow_charged_tokens = used_tokens`.
- `overshoot_pct` = overshoot tokens / allowed tokens, where allowed = `burst + tpm × span / 60`
  and span is the first admission to the last response.
- **False rejection** (false-rejection bucket): a 429, or a 503 from a limiter error with
  `ON_LIMITER_ERROR=closed`, while this bucket had room for the request. This bucket is charged
  with *everything* the gateways admitted (overshoot too, so it can go below 0) **and** with
  each false rejection, since the ideal limiter would have admitted it. So each spare token
  excuses one rejection only, and `false_rejection_tokens` stays within the quota the run left
  unused. A rejected request's size is `input_est + min(trace output, max_tokens)` from
  `loadgen.csv` (or its full reservation), and its duration is the tenant's median.
  Requests bigger than `burst` can never be admitted and are counted as `oversize_rejections`
  instead.
- Why not one bucket: charging only real admissions makes every rejection after a single
  under-admission look false (gossip smoke run: 100 of 104 "false"). Running a fully ideal
  limiter makes a strategy that admits *later* than the ideal one look like it overshoots
  (same run: 57k tokens of "overshoot" while using 138k of 159k allowed). With two buckets the
  same run scores 0 overshoot and 9 false rejections.
- A perfect single global limiter scores 0 on both. The tests check this by replaying a
  simulated single stub node. `--slack-ms` (default 50) forgives timing noise: a request
  counts only if the shortfall or spare room is above `tpm/60 × 50 ms` tokens.
- `used_60s` in `timeseries.csv` (tokens used in the last 60 s, next to `tpm`) is the
  Grafana-style view. Plot it, but don't score with it: a token bucket legitimately allows up
  to `burst + tpm` in 60 s, so a window can't tell overshoot from a normal burst.

### Other columns

- Latency: `gw_*` from the gateway logs (admitted requests), `client_*` from `loadgen.csv` (`ok`
  requests), nearest-rank percentiles like `cmd/loadgen`. `summary.csv`'s `added_gw_ttft_*` =
  this run − the median #28 baseline at the same N, speed and time scale (blank when there is none).
- Throughput: `admitted_rps`, `used_tokens_per_min`.
- **Recovery** (`faults.csv`): seconds from the fault until the first stretch of 10 healthy
  seconds that holds at least 5 requests. A second is unhealthy if it has any overshoot, false
  rejection or client error (`http_error`, `transport_error`, `stream_incomplete`,
  `timeout`). `0` means the fault had no visible effect; blank means it never recovered before
  the run ended. Fault times use Docker's own timestamp when `fault.sh` has one (the gateways'
  clock).
- `clock_offset_ms`: median gateway `admit_ts` − loadgen `send_ts`, joined on `request_id`.
  It should be a few ms at most. If not, host and Docker VM clocks disagree, and fault times
  without a Docker timestamp (Toxiproxy, partitions) are off by about that much.

### Tests

```bash
python3 -m unittest discover -s experiments -p 'test_*.py'
```

## Caveats

- The same idle-machine and same-setup rules as the [baseline](baseline/README.md#caveats)
  apply, or latency differences are noise.
- Fault offsets are wall seconds from the start of the replay; `deploy/fault.sh` usually fires
  them 0.1–0.4 s late, and `faults.csv` has the real times.
- `meta.json` records B's Δ (`sync_interval`) since #37; earlier runs have no such field and all
  used the default, 100 ms. `summary.csv` has no Δ column: sweeps tag their runs (`d<ms>ms`).
