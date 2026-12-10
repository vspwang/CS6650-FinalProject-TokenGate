# limiter/gossip

Strategy C: decentralized gossip leasing via hashicorp/memberlist.

**Owner: Hanyu.** So far: `mlnet/`, the membership layer on memberlist (#20); `core/`, the state machine, and `wire/`, the message format (#21–#23); the node layer in this package (`node.go`), which runs one node (#22, #23); the simulator (`sim/`, with its fake network `memnet/`); and the adapter (`adapter.go`), `gossip.New`, which implements `limiter.Limiter` (see `../limiter.go`) and sets C's three metrics (#21). The design is in [`docs/gossip.md`](../../docs/gossip.md).

The gateway selects it with `--limiter=gossip` (`cmd/gateway/limiters.go`).

The gateway builds C's `Cluster` with `gossip.ClusterFromEnv`, which defaults the gossip port to 7946; a hand-built `Cluster` with port 0 gets a random port. The cluster experiments set `SIZING_PROMPT=3389` ([`docs/gossip.md`](../../docs/gossip.md) §2); without it C sizes holders for a 262-token prompt, the default `deploy/gen-gateways.sh` passes.

`tools/partition.sh` splits the gateways into two groups that both keep serving, for the partition experiment (#36): `limiter/gossip/tools/partition.sh cut gw-1,gw-2,gw-3 gw-4,gw-5`, then `heal` (and `status`). It needs Docker and the `tokengate/gateway:dev` image (or `NETCTL_IMAGE` set to any image with `sh` and `iptables`), and `NODES` when N isn't 5.

The #36 runs use four more tools in `tools/`, run from the repo root (they need Docker, Go and Python 3):
- `team36.sh normal|worst 2v3|3v2 <rep> [long]` runs one partition run on the experiment runner (`experiments/run.sh`, #31) with `SIZING_PROMPT=3389`. `2v3` uses `experiments/scenarios/partition.faults`, `3v2` uses `partition-3v2.faults`. With `long`, the run lasts 1,200 s (`DURATION=7200` at speed 6) and uses `partition-long-2v3.faults` or `partition-long-3v2.faults`: the cut at 180 s, the heal at 660 s. `worst` swaps in `tenants_worstcase.yaml` (`max_tokens` 4,096, tenant-small 1,738) for the run and puts `config/tenants.yaml` back afterwards. After the runner's own analysis it writes `holders.json` (from `tools/holders`: which gateways hold each tenant) and `cut36.txt` / `cut36.json` into the run's results folder.
- `cut36.py` counts, per side of the cut and per phase (before, during, after), each tenant's admits, refusals and false rejections against one reference bucket; the wait from a stuck side's first request to its first admit after the heal; and checks that C never admitted more than one global bucket would.
- `plot36.py` draws the per-side figure from the reps' `cut36.json`, plus one run's timeline from its logs (needs matplotlib). `table36.py <dir>` prints the summary table.
- Tests: `python3 -m unittest discover -s limiter/gossip/tools -p 'test_*.py'`.

`tools/run36/` holds the 12 runs (normal and worst, 2v3 and 3v2, reps 1–3): `summary.csv` and `results/<run>/` from the runner plus the files above, `logs/<run>/` (the gateway logs, `loadgen.csv` and `faults.jsonl`, gzipped, and the fault schedule's log), `table.md` and `plot/`. To recompute one run: copy `logs/<run>/` to a temporary folder and `gunzip` it there, then `python3 limiter/gossip/tools/cut36.py --logs <tmp> --events <tmp>/faults.jsonl --holders limiter/gossip/tools/run36/results/<run>/holders.json --loadgen <tmp>/loadgen.csv --time-scale 0 --json <out>.json`. `python3 limiter/gossip/tools/table36.py limiter/gossip/tools/run36` rebuilds `table.md`.

`tools/run36/long/` holds the same 12 cells run with `long`'s settings (the same fault schedules, `DURATION`, run names and tenants files; a 480 s cut instead of 180 s, and 540 s after the heal), in the same layout; `table36.py limiter/gossip/tools/run36/long` rebuilds its `table.md`. They ran on a local merge (recorded as `2c8e8ec`) whose code equals `main` after #76, apart from the figure labels; `-dirty` marks the worst-case runs, where the worst-case tenants file is swapped in.
