# Single-tenant spike (#33)

The normal-load window from [#32](../normal/README.md), with one tenant sending 10× its quota for
100 s while the others keep their usual traffic. Strategies A (centralized Redis), B (local + sync)
and C (gossip). The questions: how much does the spiking tenant get past its quota, and does the
spike hurt anyone else?

Full tables: [`summary.md`](summary.md). Per-run results are in [`../results/`](../results/)
(`<strategy>-spike-n5-s6-r<rep>`), with one row each in
[`../results/summary.csv`](../results/summary.csv) and a `phases.csv` per run (see
[Phases](#phases)).

## The spike

From 200 to 300 s after the replay starts, tenant-medium (10,000 tpm, burst 10,000) gets
239 extra requests of 500 + 200 tokens on top of its own 52. That's 291 requests and 175k tokens
in 100 s, against 16.7k tokens of refill. tenant-large (345 requests) and tenant-small (13) send
exactly what they send in #32 during those seconds. So **#32's near-quota runs are the control
group**: the same seconds, the same requests from the other tenants, no spike.

The spike ends before the window's two big tenant-large bursts (about 389 s and 487–520 s from
the replay start; #32's README gives 379 s and 477–508 s on `timeseries.csv`'s clock, see
[Phases](#phases)), so those bursts don't mix with it.

## Results

3 repetitions per strategy, N = 5 gateways. Mean (min–max over repetitions when they differ).

### The spiking tenant (tenant-medium, 200–300 s)

| strategy | served / 291 | used tokens | overshoot | false rejections | gateway TTFT P99 (ms), spike / no spike |
|---|--:|--:|--:|--:|--:|
| A · redis | 65.3 (64–66) | 21,027 | 0 | 1 | 2.6 / 3.5 |
| B · sync | 66.7 (66–67) | 21,053 | **53 tokens (40–60)** | 1 | 1.8 / 2.2 |
| C · gossip | 66.3 (64–69) | 20,312 | 0 | **3** | **4.5** / 3.9 |

![tenant-medium during the spike: overshoot, false rejections, TTFT P99](accuracy.png)

- **All three strategies held tenant-medium to its quota.** It sent 175k tokens and got about
  21k: the 16.7k refill plus what was left in its bucket at 200 s. The 224–227 rejections are real
  (the ideal global bucket would have refused them too), apart from the 1–3 false ones below.
- **B overshot by 40–60 tokens per run**, about 0.25 % of what tenant-medium used in the phase.
  It's 2–3 requests with 20 actual tokens each, at about 278 and 290 s, just past the
  50 ms timing slack. That's far below B's bound of
  (N−1)·max(burst/N, req) + tpm·Δ ≈ 8,000 tokens for tenant-medium
  ([`limiter/sync/README.md`](../../limiter/sync/README.md)). One explanation, consistent with
  these runs: a spike of 2.9 requests/s spread over 5 gateways rarely puts two admissions inside
  one sync interval (Δ = 100 ms) while the shared balance has room. So the spike seldom hits the
  case the bound describes.
- **C falsely rejects the most: 3 requests in every run**, against 1 for A and B. Two of them
  come at 202.1 and 202.5 s in every run, as the spike starts, and the third at 204.6, 208.0 or
  270.1 s. That fits C's design: tenant-medium's quota sits with only 2 of the 5 gateways
  (holder shares of 5,000 tokens, [`docs/gossip.md`](../../docs/gossip.md)), and a request is
  admitted only if one holder has all of its tokens. B's one false rejection also comes at the
  start (201.7–204 s). A's comes at 290.0 s, the same moment as B's overshoot: a request arriving
  just as the bucket refills, where the 50 ms slack decides.
- **C's tenant-medium latency goes up during the spike** (P99 3.7–6.1 ms, against 3.0–4.4 ms
  without it). Spike requests that reach the 3 gateways not holding tenant-medium's quota have to
  ask a holder for tokens (`take`). A's and B's tenant-medium latency doesn't go up (P99 2.6 and
  1.8 ms, against 3.5 and 2.2 ms without the spike).

### The other tenants (tenant-large + tenant-small, 200–300 s)

| strategy | served / 358, spike / no spike | 429s | false rejections | gateway TTFT P50 (ms), spike / no spike | P99 (ms), spike / no spike |
|---|--:|--:|--:|--:|--:|
| A · redis | 357 / 357 | 1 / 1 | 0 / 0 | 1.83 / 1.95 | 6.2 / 7.7 |
| B · sync | 357 / 357 | 1 / 1 | 0 / 0 | 1.01 / 1.02 | 4.2 / 4.2 |
| C · gossip | 357 / 357 | 1 / 1 | 0.3 (0–1) / 0 | 1.10 / 1.09 | 4.9 / 4.2 |

![The other tenants during the spike, spike vs no spike](impact.png)

- **No strategy let the spike hurt the other tenants.** They get exactly the same admissions as
  without the spike: 357 of 358 served, the same one real tenant-small 429 (at 295.0 s). They
  also get no overshoot.
- **Latency doesn't change measurably.** Every spike/no-spike difference is within the spread
  across repetitions. For example, C's P99 is 3.9–6.0 ms with the spike and 3.5–5.1 ms without;
  A's is lower with the spike.
- **One exception, in 1 of 3 C runs** (gossip-spike-r2): tenant-small's one rejection in this
  window landed on its request at 284.2 s, while the ideal bucket still had room, and not on the
  one at 295.0 s, so it scores as false. The other 8 spike runs and all 9 control runs reject the
  295.0 s request, which is correct. We haven't established whether the spike caused it.

### After the spike (300 s to the end)

tenant-medium is back to normal right away. Of its 3–5 rejections after the spike, one is the
spike's own last request, admitted at 300.0 s. The rest come in the 464–519 s burst, as without
the spike (3–5.3 rejections there). The other
tenants' numbers after 300 s also match #32 (see [`summary.md`](summary.md#after-the-spike-3000-s-to-the-end)).
That includes B's tenant-large overshoot (1,915–3,830 tokens), which comes in the 487–520 s
burst as in #32. It makes up most of B's whole-run overshoot here, so the whole-run totals
(3,245 tokens) aren't a measure of the spike.

![tenant-medium per second, repetition 1](usage.png)

- Top: requests sent (grey) and served per strategy. During the spike the strategies serve
  0.4–1 requests/s out of about 3, then follow tenant-medium's normal traffic again.
- Bottom: tokens used in the last 60 s peak at about 18.6k, under burst + tpm = 20k, the most a
  token bucket allows in 60 s. The markers are the scored events.

## Setup

- `./experiments/spike/run_all.sh`: [`run.sh`](../run.sh) with the
  [`spike`](../scenarios/spike.env) scenario, 3 repetitions × 3 strategies = 9 runs, one after
  another, with the strategy order rotated each repetition (A B C, B C A, C A B). Then
  [`phases.py`](phases.py) per run. About 1 h 40 min.
- Trace: BurstGPT hour 540 at speed 6 (10 min, ~0.94× every tenant's quota on average), tenant seed
  42, `-max-tokens none`: as #32's near-quota runs. The spike comes from
  `transform.py spike --tenant tenant-medium --at 1200 --for 600 --factor 10 --speed 6`
  (trace seconds 1200–1800 = wall 200–300 s).
- Fresh cluster per run (`deploy/cluster.sh 5`, empty Redis), `TIME_SCALE=0`, fail open, B's
  Δ = 100 ms, C's `SIZING_PROMPT` = 3,389, as #32. The runner warms up and waits for every bucket
  to refill before the replay.
- Host: Apple M4, Docker with 10 CPUs and ~8 GB, no other containers running. 2026-12-10,
  06:19–08:00.
- Commit: every run recorded `10e1434-dirty`: the working tree had the uncommitted
  `experiments/spike/` scripts. No Go code differed from `10e1434`.
- Tables and figures: `python3 experiments/spike/plot.py` (needs matplotlib), from committed
  results only.

## Phases

[`phases.py`](phases.py) writes `results/<run>/phases.csv`: one row per phase (before 0–200 s,
spike 200–300 s, after 300 s to the end) and tenant, plus `OTHERS` (every tenant but the spiking
one) and `ALL`. Each row has requests, served, rejected, overshoot, false rejections, used tokens
and gateway/client latency.

- Phases are wall seconds from the **replay start**, the clock the transform uses. `analyze.py`'s
  `timeseries.csv` counts from the first admission instead, 10.0 s later for this window, so
  there the spike shows at 190–290 s. Every `phases.csv` row has `run_t0_s`, the offset between
  the two.
- Overshoot and false rejections are scored over the whole run with `analyze.py`'s two shadow
  buckets (the bucket carries over between phases). Each request then counts in the phase of
  its admission, so the phases always add up to `analysis.csv`. The tests in
  [`../test_spike_phases.py`](../test_spike_phases.py) check this, and so did all 18 runs here.
- The control runs' `phases.csv`:
  `python3 experiments/spike/phases.py experiments/raw/*-normal-n5-s6-r? --edges 200,300 --tenant tenant-medium`.

## Caveats

- **Only one spike shape.** A 10× spike for tenant-medium is about 2.9 requests/s. That's enough to
  test containment and isolation, but it seldom tests B's sync interval (see above). A 30×
  spike, or one from tenant-large (10× = about 14 requests/s), would push B much harder. That
  belongs with the Δ sweep (#37).
- **The mock workers don't sleep** (`TIME_SCALE=0`), so the latency is the load balancer, gateway
  and limiter only. A real model backend wouldn't see more load either, since the limiter turns
  the excess away before it reaches a worker. But this setup doesn't measure worker contention.
- **tenant-small has only 12–13 requests in the spike window**, so its P99 is just its slowest
  request (one control run: 18.6 ms). Compare latency with the `OTHERS` row (~358 requests).
- **One client error** in redis-spike-r1: a tenant-large request near the end of the replay got an
  EOF from HAProxy and never reached a gateway. It isn't related to the limiter. None of the other
  17 runs had a client error.
- The no-limiter baseline (#28) used a different window, so `summary.csv`'s
  `added_gw_ttft_*` columns aren't meaningful here (same caveat as #32).
