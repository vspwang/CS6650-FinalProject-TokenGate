# Sweeps: sync interval Δ and cluster size N (#37)

Two sweeps on top of #32's normal-load setup:

- **Δ**: how strategy B's overshoot (and false rejections) change with its sync interval.
- **N**: how latency (and accuracy) change with the number of gateways, for A, B and C.

**Status: runs pending.** Results, `plot.py`, `summary.md` and the figures
(`overshoot_vs_delta.png`, `latency_vs_n.png`, `accuracy_vs_n.png`) come after both parts have run.

## Runs

3 repetitions each, `TIME_SCALE=0`, fresh cluster per run, the same settings as
[#32](../normal/README.md#setup) unless listed.

| part | strategies | fixed | varied | new runs | time |
|---|---|---|---|--:|--:|
| `delta` | B | N = 5 | Δ ∈ {20, 50, 100, 250, 500, 1000} ms × {[`normal`](../scenarios/normal.env) near quota (speed 6, ~0.94×), [`overload`](../scenarios/overload.env) (hour 450, ~11×)} | 33 | ~6.2 h |
| `size` | A, B, C, `none` | `normal` near quota, Δ = 100 ms | N ∈ {6, 8, 10}; `none` also at N = 5 | 39 | ~7.3 h |

- Reused from #32: `<strategy>-normal-n5-s6-r<rep>` is the Δ = 100 ms near-quota point of the Δ
  sweep (B) and the N = 5 point of the size sweep (A, B, C).
- `none` (a limiter that admits everything) is the latency floor at each N on this window, so
  added latency = strategy − `none` at the same N. The #28 baseline used another window (hour 450),
  so it only fits the `overload` runs at N = 5.
- Run ids: `sync-<scenario>-n5-s6-d<ms>ms-r<rep>` for Δ (the tag keeps Δ = 100 ms `overload` apart
  from other overload runs), `<strategy>-normal-n<N>-s6-r<rep>` for N.
- B's sync loop is recorded per run in `meta.json`: `sync_rounds_per_s` (≈ N/Δ: one Redis round
  trip per node per Δ, all tenants at once), `sync_p50_s` / `sync_p99_s`, and `sync_fallbacks`.
  A sync times out after max(Δ, 50 ms) and a timeout switches the node to the fallback, so
  `sync_fallbacks` > 0 means the run measured the fallback part of the time, not just Δ.

## Run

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

`caffeinate -i` keeps the Mac from sleeping, which would pause Docker mid-run. `BUILD=1` rebuilds
the images before the first run; `FORCE=1` reruns runs that already have results.

## What we expect (to check against the results)

- **B, overshoot vs Δ: grows, then levels off.** In the unit test (5 nodes, demand far above
  quota) the worst momentary overshoot for a 60k-tpm tenant was 5.1k tokens at Δ = 20 ms, 11.8k at
  100 ms and 20.8k at 1 s ([`limiter/sync/README.md`](../../limiter/sync/README.md)). The bound
  (N−1)·max(burst/N, req) + tpm·Δ hardly depends on Δ: for tenant-large at N = 5 it is
  48,000 + 1,000 tokens per second of Δ (48.1k at 100 ms, 49k at 1 s). Near quota, B overshot in
  only one burst at 100 ms (#32), so `overload` is where a trend should show.
- **B, latency vs Δ: flat.** Admission is local; only the Redis load (N/Δ round trips per second)
  changes.
- **A vs N: flat.** One Redis for the cluster, and the same total number of calls at any N.
- **B vs N: latency flat, overshoot bound up.** The bound grows with N − 1.
- **C vs N: latency and false rejections up.** At sizing 3,389 tenant-medium has 2 holders and
  tenant-small 1 at any N ([`docs/gossip.md`](../../docs/gossip.md) §2), so the share of their
  requests that land on a node without a share, and need a `take` from a holder, grows from 60 % / 80 % at N = 5 to 80 % / 90 % at
  N = 10. tenant-large is held by every node, but each share halves (12,000 → 6,000 tokens).

## Caveats

- **Total load is fixed** (the same trace at every N), so the N sweep measures what coordination
  costs as the cluster grows, not how much more traffic a bigger cluster can serve.
- **One Docker VM with 10 CPUs.** At N = 10, more containers share the same CPUs, so part of any
  latency change with N is the host itself. `none` at the same N measures that part.
