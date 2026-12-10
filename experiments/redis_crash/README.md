# Redis crash (#35)

Kill Redis in the middle of an over-quota run and bring it back a minute later. Strategy A
(centralized Redis) is run with both failure modes; strategy B (local + sync) with its
fixed-share fallback. Strategy C (gossip) does not use Redis and is not run here.

Full tables: [`results/summary.md`](results/summary.md) (CSV: [`results/summary.csv`](results/summary.csv),
one row per run × phase × tenant, plus `all`). B was rerun after #77 fixed its share floor and its
post-outage debt; the run before #77 is kept as `b-sync-pre77` (see [After #77](#after-77)).

![Admitted tokens/s per run](results/admitted_tokens.png)

## Results

One run each, N = 5 gateways, ~2,320 requests per run, ~4× every tenant's quota.

| run | outage: what happened | outage: used / quota-bound, tenant-large | recovery |
|---|---|--:|---|
| A, fail closed | 581 of 583 requests → 503 `limiter_unavailable`, nothing admitted | 0 / 120,298 | errors stop 0.71 s after `docker start`; the empty Redis refills every bucket, so the first 20 s admit a full burst again |
| A, fail open | all 578 requests admitted unmetered (`admitted_fail_open`) | 273,153 / 120,270 (**+152,883**) | as closed, plus 6 more unmetered requests in the first 0.5 s; whole run after warm-up is +214,586 over the bound for tenant-large |
| B, sync (after #77) | no request saw an error; each node ran on burst/N, tpm/N | 55,725 / 120,755 | nodes left fallback 1.40–1.46 s after `docker start` (Redis answered PING after 1.09 s); every tenant admitted again within 1.6 s (tenant-small: at its first request that fit the refilled bucket, 36 s) |

- **Latency.** A's outage requests fail on a DNS lookup (`lookup redis … no such host`: Docker
  removes the name of a killed container), P50 9–11 ms / P99 15–22 ms, so they never wait for the
  50 ms limiter timeout. B's latency is unchanged by the outage (P50 0.3 ms over all requests),
  because Reserve never calls Redis. Gateway P50 over all requests: A 0.9–1.4 ms outside the
  outage, B 0.3 ms (0.5 ms in the rerun after #77, whose host was busier: P99 was higher in every
  phase, warm-up included).
- **Detection.** A's first failed request came 0.09–0.11 s after the kill. B's nodes logged
  "falling back" 0.04–0.21 s after it (the next one or two syncs).

### Before #77: B starved requests bigger than its share floor

In the first B run (`b-sync-pre77`, commit 4dd2b89), a node's bucket held `max(burst/N, req)` with
`req = max_tokens + 262` (the shortest prompt), and its share was `max(balance/N, min(balance, req))`.
This trace's prompts are much longer than 262 tokens, so:

- **tenant-small got 0 tokens in every phase.** Its node capacity was max(2000/5, 774) = 774
  tokens, and its smallest request in this window reserves 807.
- **tenant-medium admitted nothing for 48.6 s after the restart.** The pushed outage usage took the
  fresh bucket to about 0, and a node then needed a balance of ~5 × its median request.

#77 fixed both: the floor now admits one request of its real size per node per sync while the
global balance has room, and the push after an outage never takes the shared bucket below 0.

## After #77

Rerun of B only (main at 041b1f3 plus this branch). Same trace, timeline and cluster.

**Redis crash (`docker kill`, this experiment).** Admitted / all requests, from
[`results/summary.md`](results/summary.md#b-before-and-after-77):

| tenant | steady, before → after | outage | recovery | first admitted after restart (s) | overshoot, steady→end |
|---|--:|--:|--:|--:|--:|
| tenant-small | 0/15 → 4/15 | 0/15 → 4/15 | 0/16 → 2/16 | never → 36.2 | −7,997 → −2,839 |
| tenant-medium | 27/87 → 24/84 | 24/82 → 11/84 | 5/71 → 28/71 | 48.6 → 1.6 | −16,964 → −11,953 |
| tenant-large | 150/491 → 135/484 | 133/482 → 126/488 | 129/471 → 138/471 | 0.5 → 0.5 | −68,385 → −62,769 |

No tenant went over its bound in any phase. tenant-small's 36 s is quota, not starvation: the
fallback pushes took the fresh bucket (2,000) to 0, refill is 33 tokens/s, and its requests are
850–1,100 tokens; the first request that fit arrived at 36 s.

**New trade-off: B now enters the fallback near or below 0.** tenant-medium admitted fewer
requests during the outage (11 vs 24, 5,216 vs 10,812 tokens) and none in its first 36 s; before
#77 nodes admitted from the first second. Under steady over-quota load the global balance sits
near 0, so a node's share is ~0 and a floor admission takes it to about −1,500. The fallback
starts from that local balance (the capacity, 2,000, is the same as before), and refill at
33 tokens/s needs ~36 s to fit a request again. Before #77 the share floor handed each node
min(balance, 1,286) at every sync, so nodes entered the fallback with a request's worth. The
whole cluster admitted nothing from 0.4 s before to 5.8 s after the kill (the gap in the plot),
for the same reason. It is conservative (the negative balance is real usage), but it is a cost of
#77.

**Redis cut (Toxiproxy, Redis keeps its state) and normal load**, with the #31 runner and analysis
(#72, merged locally onto main for these runs, not part of this PR). Results in [`after77/`](after77/):

| run | requests | served | false rejections | overshoot |
|---|--:|--:|--:|--:|
| redis-cut, 2,400 trace s at speed 6, cut 170.6–350.6 s | 1,012 | 916 | 94 (29 during the cut, **65 after it heals**) | 1 request, 1,403 tokens (0.26 %) |
| normal, 3,600 trace s at speed 6 | 1,396 | 1,383 | 5 | 2 requests, 3,830 tokens (0.18 %) |

- **False rejections after the cut heals: 65** (tenant-large 58, medium 7), down from 186 in the
  teammate's run before #77. All of them fall within 351–382 s, the first ~30 s after the heal. The
  push no longer creates debt, but it still charges the outage usage against a bucket whose
  refill was capped at burst during the cut, so a tenant that stayed under quota restarts near 0
  and waits for refill. Removing the rest would need the recovery push to credit the refill the
  fixed shares were allowed (not done here).
- **Overshoot**: the redis-cut request over quota is tenant-small's (one 1,403-token request on a full
  400-token fixed share, the fallback floor). Normal load: 0.18 %, from the share floor.
- tenant-small under normal load: 34 of 36 requests served (0 before #77, per #75's finding).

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
| `after77/<run>/` | #31-runner results for B after #77: `analysis.csv`, `by_node.csv`, `timeseries.csv`, `faults.csv`, `meta.json`, loadgen summary |
| `logs/<run>/` | committed (`b-sync-pre77` is B's run before #77): `meta.json`, merged gateway logs `gw-*.jsonl.gz`, `loadgen.csv.gz`, container logs `*.stdout.log.gz`, `loadgen-summary.txt` |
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
- The rerun after #77 (`b-sync`, `after77/`) used a local, uncommitted change: Grafana's host port
  was 3001 instead of 3000 (3000 was taken on the host; nothing here uses Grafana), so their
  `meta.json` say `-dirty`. `after77/` was run from main 041b1f3 with #72 (af1790d) merged locally,
  commit `4ff05dc` in `meta.json`, which is not on GitHub.
- In the B rerun, short sync timeouts (50 ms) put nodes in fallback for ~10–80 ms about once a
  minute, outside the outage too (gateway stdout logs). That is host load, not Redis. A push right
  after such a blip is a fallback push, so it cannot create debt either; any overshoot it carried
  is forgiven rather than repaid.
- The bound assumes the bucket is full at the start of each phase, so it is lenient: A's
  recovery minute admitting a fresh burst after Redis lost its state stays under it.
