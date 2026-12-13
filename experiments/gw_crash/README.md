# Gateway crash (#34)

`docker kill` one gateway in the middle of a near-quota run and `docker start` it 3 minutes later,
for strategy A (centralized Redis), B (local + sync) and C (gossip). The no-fault reference is
#32's near-quota runs ([`../normal/`](../normal/README.md)): the same trace, speed and settings, so
the same requests arrive at the same moments, and any difference is the crash's.

Full tables: [`summary.md`](summary.md) (per phase, per tenant, every run). Per-run results are in
[`../results/`](../results/) (`<strategy>-gw-crash-n5-s6-r<rep>`, `…-slow-r1`,
`gossip-gw-crash-holder-n5-s6-r1`), with one row each in [`../results/summary.csv`](../results/summary.csv).

## Results

N = 5 gateways, 1,396 requests per run. gw-3 killed at t = 170.2–170.3 s and restarted at
350.2–350.4 s (t_s, seconds since the run's first admitted request). 3 repetitions per strategy;
mean (min–max) when they differ. "No fault" = #32's runs of the same strategy over the same seconds.

| strategy | overshoot (crash / no fault) | false rejections while gw-3 is down | after the restart | tokens used vs no fault | client errors |
|---|--:|--:|--:|--:|--:|
| A · redis | 0 / 0 | 0 / 0 | 1 / 0.7 (0–1) | ±0 | 0 |
| B · sync | 3,830 / 3,830 tokens (the same 2 requests) | 0 / 0 | 2.3 (2–3) / 2.7 (1–4) | +0.6k / +0.6k | 0 |
| C · gossip | 0 / 0 | **16.7 (16–17) / 0** | **18 / 9.7 (9–10)** | **−18.0k / −15.1k** | 0 |

![Excess false rejections and tokens used per phase](excess.png)

- **Only C loses capacity, and it never overshoots.** While gw-3 is down, the holder shares it
  holds sit idle ([`docs/gossip.md`](../../docs/gossip.md) §6): 1/5 of tenant-large and 1/2 of
  tenant-medium (holders at sizing 3,389: tenant-large on all 5 gateways, tenant-medium on gw-3 and
  gw-5, tenant-small on gw-2 only). The 16.7 extra false rejections are split evenly between them
  (8.3 each); tenant-medium was served 84.7 of 93 requests, against 93 with no fault. After the
  restart, gw-3's shares wait out the 2.2 s quarantine and then refill from empty (60 s to full),
  which overlaps the burst at ~379 s: +8.3 false rejections, almost all tenant-large (15 vs 7.3;
  tenant-medium 3 vs 2.3).
- **A and B don't notice.** A's state is all in Redis; B's shares are recomputed from the shared
  balance at every sync (100 ms), so the 4 live nodes keep admitting what the bucket allows. B's
  only overshoot is the one it has with no fault (tenant-large at t ≈ 498 s, see #32).
- **B's restart did not overshoot.** [`limiter/sync/README.md`](../../limiter/sync/README.md) warns
  that a restarted node starts on a full share before its first sync. Here the restart came at a
  quiet moment (~0.3k tokens/s) and the first sync is 100 ms later, so it did not show. A restart in
  the middle of a burst could still add up to one share (12,000 tokens for tenant-large); not tested.
- **Detection (C).** All 4 peers marked gw-3 dead 5.2–6.1 s after the kill (memberlist, LAN
  preset; docs/gossip.md says 5–8 s) and saw it rejoin 0.08–0.18 s after `docker start` (the first
  peer within 0.13 s). Until
  then a peer that asks gw-3 first loses one 10 ms `take` attempt. It costs latency, not admissions:
  C's gateway TTFT P99 was 9.8–10.7 ms, as with no fault (9.3–11.2 ms).
- **No client errors at TIME_SCALE=0.** Mock workers don't sleep, so a request lasts a few ms and
  none was in flight on gw-3 when it died. HAProxy marks a gateway down after two failed health
  checks (~1 s); no request was routed to gw-3 in that second in any run.

![Admitted tokens/s, crash vs no fault, repetition 1](timeline.png)

### Requests in flight (TIME_SCALE=1, one run each)

Mock workers stream at real speed (gateway TTFT P50 ~17 ms, P99 ~325 ms), so requests are in flight
when gw-3 dies.

| strategy | requests cut off | overshoot | false rejections: down / after the restart |
|---|--:|--:|--:|
| A · redis | 3 (`stream_incomplete`) | 0 | 0 / 0 |
| B · sync | 3 | 3,830 tokens (the same 2 requests) | 0 / 2 |
| C · gossip | 3 | 0 | 15 / 17 |

- 3 tenant-large requests in each run, all sent ~0.5 s before `fault.sh` returned and cut off
  mid-stream (`unexpected EOF`). No other request failed. `timeseries.csv` bins a request by
  when it was sent, so these count in the second before the kill.
- Their reservations are never reconciled, and the gateway never writes their log line, so the
  scoring doesn't see them: A's Redis keeps their full reservations (charged, never refunded), B
  never pushes gw-3's usage since its last sync, and C's holders never get the refund (tokens lost,
  which is safe). With 3 requests none of this is visible: A had 0 false rejections.
- C's false rejections are close to the main runs' (16.7 / 18). There is no TIME_SCALE=1 no-fault
  run, so these have no control.

### Worst case for C: killing tenant-small's only holder (one run)

Same schedule, but gw-2 is killed: at sizing 3,389 it is tenant-small's only holder.

| tenant | while gw-2 is down: served / requests | false rejections down / after (no fault: after) |
|---|--:|--:|
| tenant-small | **0 / 20** | 19 / 0 (0) |
| tenant-medium | 93 / 93 | 0 / 2 (2.3) |
| tenant-large | 621 / 628 | 7 / 16 (7.3) |

- **tenant-small is refused completely for the 3 minutes gw-2 is down** (the 20th request is the
  429 that every run has at that moment). C will not take over a dead node's share, because a
  partitioned node only looks dead and keeps spending (docs/gossip.md §6). It was served again
  as with no fault after the restart.
- In all: 44 false rejections, against 9.7 with no fault and 34.7 when gw-3 is killed.

## Recovery time

| | fault → detected | fault → serving normally again |
|---|---|---|
| A · redis | HAProxy: ~1 s (2 failed checks at 500 ms) | immediately: nothing to recover |
| B · sync | HAProxy: ~1 s | immediately; the restarted node's first sync is ≤ 100 ms after it starts |
| C · gossip | HAProxy ~1 s; peers 5.2–6.6 s | **only after the restart**: the dead node's shares are idle until it comes back, then 2.2 s of quarantine and up to 60 s of refill |

analyze.py's `recovery_s` (first 10 seconds with no overshoot, false rejection or client error) is
0 for every fault in every run: the first 10 seconds after each fault were clean, and C's extra
false rejections come later, when bursts arrive. It measures a fault that causes errors right away;
for C's lost capacity, compare with the no-fault runs as above.

## Setup

- `./experiments/gw_crash/run_all.sh`: [`run.sh`](../run.sh) with the
  [`gw-crash`](../scenarios/gw-crash.env) scenario (`180 gw-kill 3`, `360 gw-start 3`, seconds
  after the replay starts; the replay's first request is 10 s in, hence t_s 170 and 350):
  3 repetitions × A B C (strategy order rotated each repetition), then `TIME_SCALE=1 TAG=slow` × A
  B C, then C on [`gw-crash-holder`](../scenarios/gw-crash-holder.env) (gw-2). ~11.5 min per run.
- Trace, cluster and settings as #32's near-quota runs: BurstGPT hour 540 at speed 6 (~0.94× every
  tenant's quota, two bursts above it), tenant seed 42, `-max-tokens none`, fresh cluster per run,
  fail open, B's Δ = 100 ms, C's `SIZING_PROMPT` = 3,389. Holders:
  `go run ./limiter/gossip/tools/holders -sizing 3389`.
- `run.sh` now also saves each gateway's `docker logs -t` to `experiments/raw/<run>/` (gitignored);
  [`plot.py`](plot.py) takes C's membership changes and B's fallback lines from them into
  [`events.csv`](events.csv) (committed).
- Host: Apple M4, Docker with 10 CPUs and ~8 GB. 2026-12-10: main runs 08:58–10:40, extra runs
  20:10–20:56 (MST). Every run recorded commit `fdcc3c1`, the runner commit before this branch
  was rebased onto #80 (now `8bb4b55`); the code is the same.
- `python3 experiments/gw_crash/plot.py` rebuilds `summary.md`, `events.csv`, `timeline.png` and
  `excess.png` (matplotlib for the plots).

## Caveats

- One kill time and one restart time. The outage covers a stretch near quota, and the restart is
  just before the window's bursts; other timing would change C's numbers and could show B's
  restart overshoot.
- Phases are cut at whole seconds of t_s, and a burst arrives at t ≈ 169–170 s, so a few requests
  move between "before the kill" and "gateway down" from run to run (e.g. A rep 1: 87 vs 93 before
  the kill). Over both seconds the counts match the no-fault runs.
- The TIME_SCALE=1 and gw-2 runs are one run each.
- Requests that were in flight when the gateway died have no gateway log line, so the scoring
  never sees them (see above). With TIME_SCALE=0 there were none.
