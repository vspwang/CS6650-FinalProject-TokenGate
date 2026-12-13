# Sweeps: sync interval Δ and cluster size N (#37)

Two sweeps on top of #32's normal-load setup:

- **Δ**: how strategy B's overshoot and false rejections change with its sync interval (N = 5).
- **N**: how latency (and accuracy) change with the number of gateways, for A, B and C (5 to 10).

Full tables: [`summary.md`](summary.md) (all tenants, per tenant, and every run). Per-run results are
in [`../results/`](../results/), with one row each in [`../results/summary.csv`](../results/summary.csv).

## Results: B's sync interval Δ

N = 5, 3 repetitions per point. Mean (min–max over repetitions when they differ). Near quota the
100 ms point is #32's runs.

| load | Δ | overshoot | false rejections | gateway TTFT P50 / P99 (ms) |
|---|--:|--:|--:|--:|
| near quota (~0.94×) | 20 ms | 1.7 requests, 3,192 tokens (0.41 %) | 2.3 (1–4) | 0.95 / 7.9 |
| | 50 ms | 2, 3,830 (0.49 %) | 3.7 (3–4) | 0.98 / 8.0 |
| | 100 ms | 2, 3,830 (0.49 %) | 2.7 (1–4) | 1.02 / 7.5 |
| | 250 ms | 1.7, 3,192 (0.41 %) | 2.7 (1–4) | 1.03 / 6.8 |
| | 500 ms | 2.3, 4,468 (0.57 %) | 4.7 (3–7) | 1.04 / 6.9 |
| | 1 s | **3 (2–4), 5,745 (0.74 %)** | 4 (2–6) | 0.99 / 7.2 |
| overload (~11×) | 20 ms | 1 (0–2), 2,492 (0.32 %) | 2 (1–3) | 1.54 / 3.9 |
| | 50 ms | 1 (0–2), 2,442 (0.31 %) | 2.3 (2–3) | 1.59 / 3.6 |
| | 100 ms | 0 | 4 | 1.71 / 3.8 |
| | 250 ms | 0 | 5 | 1.67 / 3.5 |
| | 500 ms | 0.7 (0–1), 1,550 (0.20 %) | 6.3 (6–7) | 1.76 / 3.6 |
| | 1 s | **2.7 (2–4), 9,069 (1.15 %)** | 5.7 (5–6) | 1.88 / 3.6 |

![B's overshoot and false rejections vs Δ, near quota and in overload](overshoot_vs_delta.png)

- **Overshoot is flat up to 250 ms and grows at 500 ms and 1 s.** Up to 250 ms, B overshoots
  0–2 requests per run, at the same bursts as in #32, and the differences between Δ values are
  within the spread between repetitions. At 1 s it is 2.7–3 requests, up to 11,908 tokens in one
  overload run (1.51 %). From 500 ms on near quota, tenant-medium overshoots too, not only
  tenant-large.
- **All of it is far below the bound.** (N−1)·max(burst/N, req) + tpm·Δ is about 48–49k tokens for
  tenant-large at N = 5, and the unit test reached 11.8k at 100 ms and 20.8k at 1 s with demand far
  above quota. On the real trace, even at 11× quota, a whole 10-minute run never got there.
- **A longer Δ also rejects more.** In overload, false rejections go from 2 (20 ms) to 6.3 (500 ms)
  and 5.7 (1 s), and B serves 309 → 290 requests. A stale balance errs both ways: a node keeps
  admitting on a share the others have already used, or refuses while the cluster has room.
- **Latency doesn't depend on Δ near quota** (P50 0.95–1.04 ms, admission is local). In overload the
  P50 rises from 1.54 to 1.88 ms. It isn't the mix of tenants admitted: each tenant shows it
  (tenant-large 1.55 → 1.90 ms). It may be that a longer Δ hands out each node's share in bigger
  steps, so admissions bunch up after each sync; not checked.
- **A short Δ is cheap here.** The sync loop ran at N/Δ round trips per second (250/s at 20 ms,
  5/s at 1 s), with a sync P99 of 2.0–2.5 ms at every Δ, far under its 50 ms timeout. Redis was
  not the limit at any Δ we tried.

## Results: cluster size N

`normal` near quota, Δ = 100 ms, 3 repetitions per point; N = 5 is #32's runs (A, B, C) plus `none`.
"No limiter" (`none`, which admits everything) is the floor at each N; added = strategy − floor.

| | N = 5 | 6 | 8 | 10 |
|---|--:|--:|--:|--:|
| **gateway TTFT P50 (ms)** | | | | |
| no limiter | 1.02 | 1.06 | 1.04 | 1.05 |
| A · redis | 2.00 (+0.98) | 1.85 (+0.79) | 1.87 (+0.83) | 1.85 (+0.80) |
| B · sync | 1.02 (+0.00) | 0.98 (−0.08) | 0.95 (−0.09) | 0.94 (−0.11) |
| C · gossip | 1.17 (+0.15) | 1.10 (+0.04) | 1.14 (+0.10) | 1.13 (+0.09) |
| **gateway TTFT P99 (ms)** | | | | |
| no limiter | 7.1 | 8.2 | 8.2 | 9.1 |
| A · redis | 11.4 | 11.4 | 10.6 | 10.9 |
| B · sync | 7.5 | 7.7 | 6.9 | 7.9 |
| C · gossip | 10.3 | 7.9 | 10.3 | 10.9 |
| **false rejections** | | | | |
| A · redis | 0.7 (0–1) | 0.7 (0–1) | 1 | 1 |
| B · sync | 2.7 (1–4) | 2.3 (2–3) | 0.7 (0–1) | 5.3 (5–6) |
| C · gossip | 9.7 (9–10) | 10.7 (10–12) | 12.3 (11–14) | **14.7 (14–16)** |
| **overshoot (tokens)** | | | | |
| B · sync | 3,830 | 3,830 | 1,915 | 1,915 |
| A, C | 0 | 0 | 0 | 0 |

![Gateway TTFT P50 and P99 vs N for A, B, C and no limiter](latency_vs_n.png)

- **Latency doesn't grow with N for any strategy.** The total load is the same at every N, so each
  gateway gets less of it, and none of the three does more work per request in a bigger cluster.
  The order is the same at every N: B ≈ no limiter < C < A at P50. A adds ~0.8–1.0 ms (one Redis
  call to admit), C ~0.04–0.15 ms, B nothing measurable.
- **P99 is noisy** (whiskers of 1–3 ms), and the floor itself rises from 7.1 to 9.1 ms with N: more
  containers share the same 10 CPUs. No strategy's P99 grows faster than the floor.
- **Where C's latency does show up:** a request that lands on a node without a share of its tenant
  needs a `take` from a holder. tenant-medium (2 holders) and tenant-small (1 holder) are at P50
  ~1.75–1.9 ms, against ~1.1 ms for tenant-large (held by every node), at every N. Their share of
  `take`s grows with N (60 % → 80 % for tenant-medium), but tenant-medium's P50 only moves from 1.74
  to 1.82 ms. C's Reserve P99 goes from 5.0 to 8.9 ms at N = 10, which the gateway TTFT P99 doesn't
  show, since most requests don't need a `take`.

![Overshoot and false rejections vs N for A, B, C](accuracy_vs_n.png)

- **C's false rejections grow with N: 9.7 → 14.7.** All of the growth is tenant-large
  (7.3 → 12.3): every node holds it, so each share halves (12,000 → 6,000 tokens), and a `take`
  asks one holder for the whole request. The global bucket can have room while no single holder
  does, as in #32. tenant-medium and tenant-small have the same holders at every N and stay flat.
- **B overshoots less at N ≥ 8 (1 request instead of 2) but rejects more at N = 10 (5.3).** Both
  are tenant-large: a node's share is remaining/N, so at N = 10 each node admits less between
  syncs. Its bound grows with N, but what it does on this trace goes the other way.
- **A doesn't change with N**: one bucket in Redis for the cluster.

## Against what we expected

| expected | result |
|---|---|
| B's overshoot grows with Δ, then levels off; far below the bound | Flat up to 250 ms, then grows at 500 ms and 1 s; at most 11.9k tokens, about a quarter of the bound. No levelling off within 1 s |
| B's latency flat in Δ | Flat near quota; +0.3 ms at P50 in overload at 1 s (above) |
| A flat in N | Yes |
| B latency flat in N, overshoot bound up | Latency flat; overshoot went *down*, false rejections up at N = 10 |
| C latency and false rejections up with N | False rejections up (9.7 → 14.7). Latency: only the Reserve P99 and the `take` tenants, by little; the gateway's P50 and P99 don't move beyond the floor |

## Runs

3 repetitions each, `TIME_SCALE=0`, fresh cluster per run, otherwise the same settings as
[#32](../normal/README.md#setup).

| part | strategies | fixed | varied | new runs | when |
|---|---|---|---|--:|---|
| `delta` | B | N = 5 | Δ ∈ {20, 50, 100, 250, 500, 1000} ms × {[`normal`](../scenarios/normal.env) near quota (speed 6, ~0.94×), [`overload`](../scenarios/overload.env) (hour 450, ~11×)} | 33 | 2026-12-11, 01:14–07:25 |
| `size` | A, B, C, `none` | `normal` near quota, Δ = 100 ms | N ∈ {6, 8, 10}; `none` also at N = 5 | 39 | 2026-12-12, 01:57–09:17 |

- No run failed. Every run had 0 client errors and replayed the same requests (1,396 near quota,
  2,752 in overload); worst send lag 19.8 ms; clock offsets under 0.4 ms.
- Reused from #32: `<strategy>-normal-n5-s6-r<rep>` is the 100 ms near-quota point of the Δ sweep
  and the N = 5 point of A, B and C.
- `none` is the latency floor at each N on this window. The #28 baseline used another window
  (hour 450), so `summary.csv`'s `added_gw_ttft_*` doesn't apply to these runs; added latency here
  is against `none` at the same N.
- Run ids: `sync-<scenario>-n5-s6-d<ms>ms-r<rep>` for Δ, `<strategy>-normal-n<N>-s6-r<rep>` for N.
- B's sync loop per run, in `meta.json`: `sync_rounds_per_s` (≈ N/Δ, one Redis round trip per node
  per Δ for all tenants), `sync_p50_s` / `sync_p99_s`, and `sync_fallbacks` (switches into the
  fixed-share fallback; a sync times out after max(Δ, 50 ms)). Two runs had any:
  `sync-overload-n5-s6-d20ms-r1` (4 nodes at the same moment, 465 s into the replay) and
  `sync-normal-n10-s6-r2` (1 node, 92 s in). Each left the fallback on the next sync, 4–6 ms later.
- The `delta` runs were re-analyzed from their raw logs on 2026-12-11. The runner used to copy every
  `deploy/logs/gw-*.jsonl`, so each run also picked up 28 requests that an N = 10 smoke test had
  left in gw-6..gw-10's logs hours earlier. That stretched each run's span (so `overshoot_pct`) and
  added those requests to the latency percentiles; overshoot tokens and false rejections were the
  same. `run.sh` now removes logs of gateways above N and copies only gw-1..N (`b464e00`), before
  the `size` runs. `meta.json`'s `git_commit` still names the commit each run used.
- Host: Apple M4, Docker with 10 CPUs and ~8 GB (a 10-gateway cluster uses ~0.65 GB), no other
  containers running.

## Reproduce

One part per night, on an idle machine (see the [baseline caveats](../baseline/README.md#caveats)).
Check the list first with `DRY_RUN=1`. The runner skips runs that already have results, so after an
interruption, run the same command again.

```bash
DRY_RUN=1 ./experiments/sweeps/run_all.sh delta
```

```bash
caffeinate -i ./experiments/sweeps/run_all.sh delta 2>&1 | tee experiments/raw/sweeps-delta.log
```

```bash
caffeinate -i ./experiments/sweeps/run_all.sh size 2>&1 | tee experiments/raw/sweeps-size.log
```

```bash
python3 experiments/sweeps/plot.py
```

`caffeinate -i` keeps the Mac from sleeping, which would pause Docker mid-run. `BUILD=1` rebuilds
the images before the first run; `FORCE=1` reruns runs that already have results. `plot.py` needs
matplotlib for the figures; `summary.md` is stdlib only.

## Caveats

- **Total load is fixed** (the same trace at every N), so the N sweep measures what coordination
  costs as the cluster grows, not how much more traffic a bigger cluster can serve.
- **One Docker VM with 10 CPUs.** At N = 10, more containers share the same CPUs (the floor's P99
  rises 7.1 → 9.1 ms). Compare each strategy with `none` at the same N.
- **Small counts.** Overshoot and false rejections are 0–16 requests per run, so a difference of
  1–2 between points is within the spread between repetitions. The trends worth reading are B's
  overshoot at 1 s, B's false rejections vs Δ in overload, and C's false rejections vs N.
- **One window per load.** B's overshoot comes from a few bursts in hour 540 (near quota) and from
  how the overload is spread in hour 450. A burstier window would give more, as #32 noted.
- **Mock workers don't sleep** (`TIME_SCALE=0`): latency is LB + gateway + limiter, not what a
  client of a real model would see.
