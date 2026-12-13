# EC2 across availability zones (#44)

The near-quota normal-load runs of [#32](../normal/README.md) again, on EC2 with the five
gateways spread over three availability zones, to see what real machines and cross-AZ round
trips change. Same images, scenario, tenants, gateway settings and the same 1,396 requests; 3
repetitions of A, B and C plus one no-limiter run. The cluster and how to run it:
[`deploy/aws/`](../../deploy/aws/README.md).

Full tables: [`summary.md`](summary.md) (accuracy, latency, where the false rejections fall,
B's sync loop, every run, and the token-budget alert check). Per-run results are in [`../results/`](../results/)
(`<strategy>-normal-n5-s6-aws-r<rep>`), with one row each in
[`../results/summary.csv`](../results/summary.csv).

## Setup

| | local (#32) | EC2 (#44) |
|---|---|---|
| Hosts | One Apple M4 laptop, Docker Desktop | 7 × c7g.large (Graviton, 2 vCPU), us-west-2, AWS Academy Learner Lab |
| Gateways | 5 containers, one bridge network | gw-1, gw-4 in AZ a; gw-2, gw-5 in b; gw-3 in c; one host each |
| Redis, LB, loadgen | Same bridge network | Redis + Toxiproxy + Prometheus on one host in a; HAProxy + loadgen on another in a |
| Mock workers | 4, shared by all gateways | 1 per gateway host, so the only cross-AZ hop a request adds is the limiter's |
| Clocks | One host | chrony against Amazon Time Sync: every host within 0.009 ms in every run |
| Token-budget alerts | [`token-budget.yml`](../../deploy/prometheus/rules/token-budget.yml) in the Compose Prometheus | The same rules in Prometheus on the infra host, checked by `run.sh` before every run |

From AZ a, gw-2, gw-3 and gw-5 reach Redis (A, B) across AZs, and gossip (C) crosses AZs
between most pairs. The 10 runs took 1 h 52 min; with the token-budget alert check below, the
two clusters cost about $1.65 in all.

## Results

3 repetitions per cell, mean (min–max when they differ).

| strategy | where | overshoot | false rejections | gateway TTFT P50 / P99 (ms) | added by the limiter, P50 (ms) | Reserve P50 (ms) |
|---|---|--:|--:|--:|--:|--:|
| A · redis | local | 0 | 0.7 (0–1) | 2.00 / 11.4 | 0.96 | 0.83 |
| | EC2 | 0 | 0.3 (0–1) | **0.98 / 8.9** | **0.54** | 0.53 |
| B · sync | local | 3,830 tokens (0.49 %) | 2.7 (1–4) | 1.02 / 7.5 | ≈ 0 | 0.05 |
| | EC2 | 3,830 tokens (0.49 %) | 2.7 (2–3) | 0.42 / 7.2 | ≈ 0 | 0.05 |
| C · gossip | local | 0 | 9.7 (9–10) | 1.17 / 10.3 | 0.14 | 0.06 |
| | EC2 | 0 | **7.3 (7–8)** | 0.47 / 8.3 | 0.03 | 0.06 |

"Added by the limiter" is gateway TTFT P50 minus the no-limiter run in the same environment
(local 1.03 ms, EC2 0.44 ms). Reserve is the limiter call alone, from Prometheus.

![False rejections, Reserve P50 and gateway TTFT, local vs EC2](ec2_vs_local.png)

- **Accuracy doesn't depend on the network.** Every strategy keeps its #32 profile: A and C
  never overshoot; B overshoots by exactly the same 3,830 tokens in all six runs: two
  tenant-large requests at the window's biggest burst, t ≈ 498 s (or one there and one at 509 s),
  in the same seconds on EC2 as locally. That overshoot comes
  from B's design (each node admits on its own between syncs, with a one-request floor), not
  from sync latency, so cross-AZ round trips don't move it.
- **C falsely rejects a little less on EC2: 7–8 per run against 9–10**, and the ranges don't
  overlap. Both fall in the same bursts; the difference is almost all at t ≈ 379 s (2 over three
  EC2 runs against 7 locally; the 477–488 s burst is 15 against 16, see
  [`summary.md`](summary.md#where-the-false-rejections-fall)). We haven't found why. A guess to
  check: at that burst a gateway that doesn't hold tenant-large asks a holder (`take`), and how
  fast that answer comes back relative to the next requests differs between Docker Desktop and
  EC2. Either way it is the same cost #32 describes (quota split into fixed holder shares), not a
  new one.
- **A pays the most for its network hop, and less on EC2 than locally**: Reserve P50 0.53 ms
  against 0.83 ms, and 0.54 ms added to each request's TTFT against 0.96 ms, even though 3 of 5
  gateways reach Redis across AZs. B (local bucket, background sync) and C (local holder shares;
  a `take` only when a gateway is short) add
  about nothing in either place.
- **The request path is faster on EC2 even without a limiter**: gateway TTFT P50 0.44 ms on EC2
  against 1.03 ms locally, and gateway total P99 roughly halves for every strategy (A 17 against
  35 ms). Two differences we didn't separate: on EC2 each gateway reaches its mock worker over
  loopback on the same host, locally over Docker's bridge to another container; and Docker
  Desktop runs all 14 containers in one Linux VM sharing the laptop's CPUs, where each EC2 host
  runs one gateway on 2 vCPUs of its own. A's Reserve call is faster on EC2 too (0.53 against
  0.83 ms) although it crosses AZs, which points at the VM's network path being slower than an
  AZ hop. Either way the local cluster's latencies are an upper bound for a real deployment,
  and the *ordering* B ≤ C < A holds in both.
- **B's sync loop is unaffected by cross-AZ Redis**: 50.0 rounds/s (N/Δ exactly), sync P50
  0.48 ms and P99 0.99 ms, and no fallback to the fixed share in any run.
- **Clocks**: hosts stayed within 0.009 ms of Amazon Time Sync, far inside `analyze.py`'s 50 ms
  slack, so merging five machines' logs into one timeline is sound. The ~0.4 ms
  `clock_offset_ms` in `summary.csv` for EC2 runs is the client → LB → gateway hop (the column is
  gateway admit time minus loadgen send time), not clock error.

## Token-budget alerts

#44 asks for the budget alert to be on before launch. Prometheus evaluates two alerts per tenant
every 5 s, cluster-wide ([`deploy/prometheus/rules/token-budget.yml`](../../deploy/prometheus/rules/token-budget.yml),
with `promtool` tests):

| Alert | Fires when |
|---|---|
| `TenantNearTokenBudget` (warning) | The tenant used ≥ 90 % of its `tpm` in the last 60 s, for 10 s |
| `TenantOverTokenBudget` (critical) | It used more than `burst + tpm` (2 × `tpm`), which no correct limiter admits: overshoot |

`experiments/aws/run.sh` refuses to start a run unless both are loaded and healthy, and records in
`meta.json` how long each fired. We checked them in one more EC2 run of the same setup: no
limiter, then A, B and C once each ([`summary.md`](summary.md#token-budget-alert-check); its
numbers are not in the results above). The alerts were on before every run;
`TenantNearTokenBudget` fired in all four, mostly for tenant-large (about 4 of the 10 minutes),
as expected at ~0.94× quota; `TenantOverTokenBudget` fired only in the no-limiter run, for all
three tenants, and never for A, B or C.

## Caveats

- One no-limiter run on EC2 (three locally); its P50 is steady, its P99 is a few requests.
- Prometheus percentiles are interpolated within histogram buckets; B's and C's Reserve P50 sit in
  the lowest bucket (≤ 0.1 ms) in both environments, so they can't be told apart.
- Only the steady near-quota window, no faults: `run.sh` here doesn't support `FAULTS` yet.
  Partitions across real AZs (#36) would be the natural next run.
- The EC2 results runs recorded commit `5ec30d5-dirty`: `main` at the time plus the
  then-uncommitted `deploy/aws/` and `experiments/aws/`; the alert check recorded `b67def4`. The
  gateway, limiters, Dockerfiles and `analyze.py` are the same code in both and as in the local
  runs.

## Reproduce

```bash
./deploy/aws/up.sh                                   # ~6 min; Terraform asks first
./deploy/aws/ssh.sh client                           # then, in tmux on the client:
./tokengate/experiments/aws/run_all.sh               # ~1 h 55 min
./experiments/aws/pull.sh                            # on the laptop: copy back and analyze
./deploy/aws/down.sh                                 # destroy, then check nothing is left
python3 experiments/aws/compare.py                   # summary.md and ec2_vs_local.png
```

| File | What | Runs on |
|---|---|---|
| `run.sh` | One strategy × scenario × repetition on the EC2 cluster | client host |
| `run_all.sh` | The no-limiter run, then 3 × A, B, C | client host |
| `pull.sh` | Copy runs back and analyze them (`PULL=0`: analyze only) | laptop |
| `compare.py` | `summary.md` and `ec2_vs_local.png` | laptop |
