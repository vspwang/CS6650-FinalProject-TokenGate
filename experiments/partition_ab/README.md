# Network partition for A and B (#36)

#36 ran the partition only for C (`limiter/gossip/tools/run36`). These are the same
`partition` scenario for A (redis) and B (sync): normal load, gw-1,gw-2 cut off from
gw-3,gw-4,gw-5 at 180 s, healed at 360 s.

```bash
./experiments/run.sh redis partition 1
./experiments/run.sh sync partition 1
```

The partition only cuts gateways off from each other. Every gateway still reaches Redis, and
A and B never talk between gateways, so they shouldn't notice. They didn't. Compared with
#32's no-fault runs of the same trace ([`../normal/`](../normal/README.md), 3 reps each):

| | served | 429 | overshoot | false rejections |
|---|--:|--:|---|--:|
| A, no fault | 1,383 | 13 | 0 | 0–1 |
| **A, partition** | 1,383 | 13 | 0 | 1 |
| B, no fault | 1,382–1,383 | 13–14 | 2 requests, 3,830 tokens | 1–4 |
| **B, partition** | 1,381 | 15 | 2 requests, 3,830 tokens | 5 |

B's overshoot is the same two requests as without a fault. No client errors in either run, and
`faults.csv` shows both the cut and the heal applied.

So under this kind of partition only C is affected. For A and B the failure that matters is
losing Redis, which #35 covers (`experiments/redis_crash/`).

One run each, on a different machine (M5) from #32's runs (M4), so latency isn't compared here.
Results are in `../results/redis-partition-n5-s6-r1/` and `../results/sync-partition-n5-s6-r1/`,
with one row each in `../results/summary.csv`.
