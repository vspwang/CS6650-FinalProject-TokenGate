# No-limiter baseline (#28)

The latency floor that every strategy's *added* P50/P99 is measured against: the full Compose
cluster (HAProxy → 5 gateways → 4 mock workers) with `LIMITER=none`, a limiter that admits
everything and does no work ([`limiter/none`](../../limiter/none/none.go)).

**Added latency of a strategy = its percentile − the baseline percentile at the same setting,
N and speed.** Compare like with like: client to client, gateway to gateway.

## Results

Median of 3 runs (min–max), ms. N=5, speed 6, 2,752 requests per run, all `ok` and all admitted.

| | overhead (`TIME_SCALE=0`) | realistic (`TIME_SCALE=1`) |
|---|--:|--:|
| gateway ttft P50 | 1.8 (1.7–1.8) | 772 (772–772) |
| gateway ttft P99 | 3.5 (3.4–3.8) | 1198 (1198–1199) |
| gateway total P50 | 5.6 (5.4–5.6) | 3160 (3159–3160) |
| gateway total P99 | 18.5 (18.0–19.6) | 8718 (8718–8718) |
| client ttft P50 | 4.2 (4.1–4.4) | 773 (773–773) |
| client ttft P99 | 9.8 (8.4–10.4) | 1199 (1199–1200) |
| client total P50 | 7.6 (7.6–8.0) | 3161 (3160–3161) |
| client total P99 | 20.1 (19.8–21.6) | 8718 (8718–8719) |
| LB hop ttft P50 | 2.3 (2.2–2.5) | 0.8 (0.8–0.8) |
| LB hop ttft P99 | 7.4 (6.3–8.1) | 3.1 (3.1–3.1) |

Worst send lag across all runs: 10.9 ms. `none`'s Reserve call: below the 0.1 ms bucket in every run.

**Baseline to subtract:** gateway ttft P50 **1.8 ms**, P99 **3.5 ms** (overhead setting). That is
everything the gateway does with a limiter that does nothing; a strategy's added latency is its
own gateway ttft minus these. In the realistic setting the numbers are dominated by the mock's
simulated prefill (772 ms at P50 for this window's ~2,300-token prompts), so use it to judge
whether the added time matters, not to measure it.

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

- **HAProxy needs `option http-no-delay`** ([`deploy/haproxy.cfg`](../../deploy/haproxy.cfg)).
  Without it HAProxy holds back the first SSE chunk of each stream, and client ttft was ~81 ms
  above gateway ttft on every streamed request (the end of the stream was not delayed). Found
  in this baseline: straight to a worker or gateway inside the Docker network added 1.5–3 ms,
  through HAProxy ~83 ms, through HAProxy with the option 3–4 ms. All results here are with it.
- **Run on an idle machine.** Docker Desktop runs everything in one VM, so anything heavy on the
  host pauses the whole cluster. One run hit a ~10 s stall (51 slow requests, P99 ttft +270 ms
  at the client) while the Mac was in use, and was re-run. Check each run: requests where the
  client-to-gateway ttft gap, or the gateway's ttft above the mock's model, exceeds 20 ms should
  be a handful at most and not bunched in one minute.
- One laptop (Docker Desktop on macOS, see `meta.json`); loadgen runs on the host and reaches
  HAProxy through Docker's port forward. Strategy runs must use the same machine and setup,
  or the subtraction is meaningless.
- `-speed 6` with `TIME_SCALE=1` compresses arrivals but not service time, so the realistic
  setting has ~6× the concurrent streams of real time. That is the same load #32 uses.
