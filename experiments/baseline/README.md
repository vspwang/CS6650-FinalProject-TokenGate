# No-limiter baseline (#28)

The latency floor that every strategy's *added* P50/P99 is measured against: the full Compose
cluster (HAProxy → 5 gateways → 4 mock workers) with `LIMITER=none`, a limiter that admits
everything and does no work ([`limiter/none`](../../limiter/none/none.go)).

**Added latency of a strategy = its percentile − the baseline percentile at the same setting,
N and speed.** Compare like with like: client to client, gateway to gateway.

## Results

<!-- RESULTS -->

## Settings

| setting | mock `TIME_SCALE` | what latency contains |
|---|---|---|
| `overhead` | 0 (no sleeps) | LB + gateway + proxy + mock bookkeeping. The cleanest number to subtract |
| `realistic` | 1 (Ollama-calibrated, real time) | the above + simulated prefill/decode. Shows how big the added time is next to real service time |

Both: N=5 gateways, `-speed 6`, `-max-tokens none`, `ON_LIMITER_ERROR=open`, BurstGPT window
starting at trace second 1,620,000 (hour 450, a busier-than-p90 hour: 2,752 requests), length
3,600 s → 10 min of wall time, tenant seed 42. Each run starts a fresh cluster and sends a
200-request warm-up (discarded) before the measured replay.

## Columns (`results/summary.csv`)

- `client_*`: loadgen's view (send → first content chunk / end of stream), `ok` requests only.
  Includes HAProxy and the Docker port forward.
- `gw_*`: the gateways' request logs (arrival → first token / end), `admitted` requests only.
  This is the side closest to what a limiter adds: `Reserve` sits inside it.
- `hop_ttft_*`: client ttft − gateway ttft, per request (joined on `request_id`): the LB and
  network share.
- `limiter_reserve_*`: `tokengate_limiter_call_duration_seconds{strategy="none",op="reserve"}`
  from Prometheus. For `none` this is below the smallest bucket (0.1 ms), so read it as
  "< 0.1 ms", not as a measurement.
- `max_lag_ms`: the generator's worst send lag. Over 100 ms means the run was not a fair
  open-loop test (summarize.py warns).

Percentiles use the same rule as `cmd/loadgen`'s summary, so `client_*` matches
`results/<run>/loadgen-summary.txt`.

## Reproduce

Needs Docker, Go and Python 3 (stdlib only). The first run downloads the trace (~50 MB, cached).

```bash
BUILD=1 ./experiments/baseline/run.sh overhead 1     # BUILD=1 rebuilds the images
for r in 1 2 3; do for s in overhead realistic; do ./experiments/baseline/run.sh $s $r; done; done
```

- One run at a time: each run restarts the shared cluster, so `run.sh` holds a lock
  (`raw/.lock`) and refuses to start while another is going.
- Overrides: `N`, `SPEED`, `START`, `DURATION`, `SEED`; `KEEP=1` leaves the cluster up.
- Quick smoke test (~2 min): `DURATION=600 ./experiments/baseline/run.sh overhead smoke`, then
  delete its folder and its line in `results/summary.csv`.

Per run, `results/<run>/` keeps `meta.json` (flags, trace hash, commit, host) and
`loadgen-summary.txt`; per-request files (`loadgen.csv`, `gw-*.jsonl`) stay in `raw/`
(gitignored).

## Caveats

- One laptop (Docker Desktop on macOS, see `meta.json`); loadgen runs on the host and reaches
  HAProxy through Docker's port forward. Strategy runs must use the same machine and setup,
  or the subtraction is meaningless.
- `-speed 6` with `TIME_SCALE=1` compresses arrivals but not service time, so the realistic
  setting has ~6× the concurrent streams of real time. That is the same load #32 uses.
