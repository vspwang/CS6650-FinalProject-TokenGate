# Normal load (#32)

Steady BurstGPT replay near and below every tenant's quota, for strategy A (centralized Redis),
B (local + sync) and C (gossip). No faults: this is the reference the fault experiments
(#33–#36) compare against.

Full tables: [`summary.md`](summary.md) (all tenants, per tenant, and every run). Per-run results are
in [`../results/`](../results/) (`<strategy>-normal-n5-s6-r<rep>` near quota,
`<strategy>-normal-n5-s3-below-r<rep>` below it), with one row each in
[`../results/summary.csv`](../results/summary.csv).

## Results

3 repetitions per cell, N = 5 gateways, the same 1,396 requests in every run. Mean (min–max over
repetitions when they differ).

| load | strategy | 429s | overshoot | false rejections | gateway TTFT P50 / P99 (ms) |
|---|---|--:|--:|--:|--:|
| near quota (~0.94×) | A · redis | 13 | 0 | 0.7 (0–1) | 2.00 / 11.4 |
| | B · sync | 13.7 (13–14) | **2 requests, 3,830 tokens (0.49 %)** in every repetition | 2.7 (1–4) | **1.02 / 7.5** |
| | C · gossip | 20.7 (20–21) | 0 | **9.7 (9–10)** | 1.17 / 10.3 |
| below quota (~0.47×) | A · redis | 2 | 0 | 0 | 2.02 / 13.6 |
| | B · sync | 3 (2–4) | 0 | 1 (0–2) | 1.04 / 8.4 |
| | C · gossip | 3.3 (3–4) | 0 | 1.3 (1–2) | 1.28 / 10.5 |

![Overshoot and false rejections per strategy and load](accuracy.png)

- **A is the reference for accuracy.** One limiter for the whole cluster scores what a perfect
  global bucket would, up to timing noise: no overshoot, 0–1 false rejections.
- **B is the only strategy that overshoots, and only near quota.** It's the same moment in every
  repetition: tenant-large at t ≈ 498 s, the run's biggest burst (the peak in the plot below),
  2 requests at once in repetitions 1 and 3; in repetition 2 one there and one at 509 s.
  3,830 tokens is far below B's documented bound of
  (N−1)·max(burst/N, req) + tpm·Δ = 48,100 tokens for tenant-large
  ([`limiter/sync/README.md`](../../limiter/sync/README.md)): nodes don't see each other's usage
  until the next sync, and the one-request floor lets each node admit a request. It matches #75's
  normal-load run (2 requests, 3,830 tokens, see [`../redis_crash/`](../redis_crash/README.md#after-77)).
- **C never overshoots, but it falsely rejects the most near quota**: 9–10 requests, 0.7 % of the
  run, all from tenant-large (7–8) and tenant-medium (2–3), during the two biggest bursts (at
  379 s and 477–508 s; B's and A's few false rejections fall in the same moments). This
  is consistent with the cost [`docs/gossip.md`](../../docs/gossip.md) gives for its design: a
  tenant's quota is split into fixed holder shares (tenant-large: 5 × 12,000 tokens,
  tenant-medium: 2 × 5,000), and a request is admitted only if one holder has all of its tokens.
  The global bucket can still have room when it is spread across holders.
- **Below quota all three are nearly exact.** 0–2 false rejections per run, all tenant-medium,
  and no overshoot.
- **The 2 429s tenant-small gets in every run are real**: the ideal global bucket has no room for
  them either (0 false rejections). Each comes 11–23 s after a ~2,000-token request has emptied
  its 2,000-token bucket, which refills at 33 tokens/s.

![Gateway TTFT P50 and P99 per strategy and load](latency.png)

- **Latency: B < C < A.** A goes to Redis on every Reserve and Reconcile (Reserve P50 0.8 ms /
  P99 8.1 ms in the first near-quota run), about 1 ms on the median. B admits from local memory
  and syncs in the background. C admits locally when the gateway holds the tenant and otherwise
  asks a holder (`take`), so it sits between them.
- Mock workers don't sleep (`TIME_SCALE=0`), so this is the latency the load balancer, gateway
  and limiter add, not what a client of a real model would see. The load (speed 3 or 6) barely
  changes it.

![Tokens used in the last 60 s vs tpm, per tenant, near quota](usage_near.png)

- All three strategies admit almost the same traffic: the lines overlap except during the two
  biggest bursts (380–420 s and 460–560 s), where C admits a little less.
- A line above tpm is not overshoot: a token bucket allows up to burst + tpm in any 60 s.
  The markers are the scored events.

## Setup

- `./experiments/normal/run_all.sh`: [`run.sh`](../run.sh) with the
  [`normal`](../scenarios/normal.env) scenario, 3 repetitions × 2 loads × 3 strategies = 18 runs,
  one after another (about 5 h). The strategy order rotates each repetition (A B C, B C A, C A B),
  so a slow stretch on the host doesn't always hit the same strategy.
- Trace: BurstGPT hour 540 (trace seconds 1,944,000–1,947,600), tenant seed 42, `-max-tokens none`
  (the gateway reserves the tenant default). Near quota: speed 6, 10 min, ~0.94× every tenant's
  quota on average, with two bursts above it. Below quota: speed 3, 20 min, ~0.47×.
- Fresh cluster per run (`deploy/cluster.sh 5`, empty Redis), `TIME_SCALE=0`, fail open,
  B's Δ = 100 ms (the default), C's `SIZING_PROMPT` = 3,389 (the trace P99, as the other cluster
  experiments use). The runner warms up and waits for every bucket to refill before the replay.
- Host: Apple M4, Docker with 10 CPUs and ~8 GB, no other containers running. 2026-12-10,
  00:32–05:24.
- Commit: every run recorded `c898f29`. That commit was later amended to add these results; the
  code in the final commit is the same.

## Reading the numbers

- **Overshoot** and **false rejections** are scored by [`analyze.py`](../analyze.py) against an
  ideal global token bucket per tenant (two shadow buckets, see
  [the experiments README](../README.md#overshoot-and-false-rejections-shadow-buckets)). A perfect
  single limiter scores 0 on both, up to 50 ms of timing slack.
- **Overshoot %** = overshoot tokens / allowed tokens, where allowed = burst + tpm × span / 60.
- **Gateway TTFT** is from the gateway logs, over admitted requests, nearest-rank percentiles.
- **Times** (t ≈ 498 s, 379 s, ...) are `timeseries.csv`'s `t_s`: seconds since the run's first
  admitted request, as in `usage_near.png`. The replay started 10 s earlier near quota (20 s below
  it): hour 540's first request is at trace second 60.
- The repetitions differ only by timing: with `TIME_SCALE=0` the same open-loop replay arrives
  at the same moments, so most cells vary by 0–2 requests across repetitions.

## Caveats

- **No latency baseline for these windows.** `summary.csv`'s `added_gw_ttft_*` columns compare
  against the #28 baseline, which used a different window (hour 450, 2,752 requests, ~11× quota).
  They come out negative for B and C, so compare the strategies with each other, not with that
  baseline. There is no speed-3 baseline at all (the columns are blank).
- One host, one Docker VM: the latency ranking holds in every run (A's P50 is ~2× B's and
  ~1.6× C's), but the absolute values would move on other hardware.
- B's overshoot comes from one burst in this window; a burstier window would give more (its
  bound is ~12× what we saw, and the unit test reached 11.8k tokens at Δ = 100 ms).
