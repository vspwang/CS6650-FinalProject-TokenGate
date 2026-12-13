# Strategy C: gossip leasing (design for team review)

**Owner:** Hanyu. **Issue:** #19, and the "crash and partition behavior" box of #23. **Status:** in `main` since PR #46 (2026-11-29); reviewed and agreed by the whole team at a team meeting (2026-11-29), which is #19's done-when box. Later changes go to the team as PRs.

Strategy C limits each tenant's tokens per minute **without Redis**. The quota is split among the gateway nodes. Nodes pass tokens to each other directly when one runs short. memberlist (SWIM gossip) only tells nodes who is alive.

- **Where the code lives:** `limiter/gossip/` (core logic in `core/`, messages in `wire/`, memberlist in `mlnet/`). In `main` so far: `mlnet/` (PR #51), `core/` and `wire/` (PR #55), the node layer (`node.go`, PR #59), the simulator (`sim/` and `memnet/`) and the adapter (`adapter.go`).
- **Built and tested locally** on one laptop: in-process, as 5 processes, and as 5 Docker containers (a C-only rehearsal, without the gateway). Behind the team's gateway on the laptop (3 gateways and the mock worker), then once on the team's Compose cluster in laptop Docker (5 gateways, 2026-12-01: holders as in §2, a cut with the per-side refusals of §6); the partition experiment (#36) then ran its 12 cells on that cluster, and the same 12 again with a longer cut (§6). C also ran in the team's other cluster experiments, in `experiments/`: normal load (#32), the spike (#33), the gateway crash (#34), cluster sizes 5 to 10 (#37) and on EC2 (#44); not in the Redis crash (#35), since C doesn't use Redis. Numbers below say where they come from.
- **More detail:** Hanyu keeps the full design notes (every choice with its reasons, the tests and the results) and can add them to the repo; ask if you want the reasoning behind a pick.

## 1. Words
| Word here | Meaning | Issues' word |
|---|---|---|
| **holder share** | a node's fixed slice of a tenant's quota: a token bucket with capacity and refill rate | "lease" |
| **holder** | a node that has a share for a tenant | |
| **`take`** | a one-off request for exactly n tokens from a holder, for one request | "borrow" |
| **loan** | a block of tokens lent for a short time (TTL), returned or expired | "borrow / return" |
| **epoch** | a random number a node picks at every boot | |
| **quarantine** | a 2.2 s wait after every boot before a node spends its own shares | |
| **N** | the number of gateway nodes in the fixed node list | |

**Note on "lease":** the GitHub issues use "lease" for a node's share of the quota (holder share here). The proposal's "leases" are the short loans in §4. This doc avoids the word.

## 2. How a tenant's quota is split
- A tenant has burst B and refill rate Q (its TPM). One request reserves about **n = prompt + `max_tokens`** (1,286 tokens with the defaults: 262 + 1,024).
- **Holders:** an even split B/N is often smaller than one request (tenant-small, 2,000 TPM with `max_tokens` 512, would get 400 per node at N = 5, less than its 774-token request). So each tenant is held by only **k nodes**:
  - k = clamp(⌊B / n⌋, 1, N);
  - each holder gets capacity B / k and refill Q / k, rounded down, so the shares never add up to more than the quota;
  - which k nodes: the k highest scores of a hash of (tenant, node ID). Every node computes the same set from the same node list, with no messages;
  - the prompt in n is `SIZING_PROMPT` (§7, default 262). The cluster experiments set 3,389, the trace's P99: each holder's share then fits a long request, but there are fewer holders.

| Tenant (`config/tenants.yaml`) | TPM = burst | `max_tokens` | k at N = 5 / 10 (sizing 262) | Holder capacity at N = 5 / 10 (262) | k at N = 5 / 10 (sizing 3,389) | Holder capacity at N = 5 / 10 (3,389) |
|---|---|---|---|---|---|---|
| tenant-small | 2,000 | 512 | 2 / 2 | 1,000 / 1,000 | 1 / 1 | 2,000 / 2,000 |
| tenant-medium | 10,000 | 1,024 (default) | 5 / 7 | 2,000 / 1,428.571 | 2 / 2 | 5,000 / 5,000 |
| tenant-large | 60,000 | 1,024 (default) | 5 / 10 | 12,000 / 6,000 | 5 / 10 | 12,000 / 6,000 |

- **Big tenants are split over every node.** Small ones live on a few nodes, and other nodes fetch from them.
- **All amounts are integers in milli-tokens**, so rounding never creates tokens.

## 3. Request path
```
Reserve(tenant, n)
  ├─ I'm a holder, not in quarantine, with ≥ n tokens   → admit locally (no network)
  ├─ I hold a valid loan with ≥ n tokens                → admit from the loan (no network)
  └─ otherwise: take(n) from a holder, ≤ 10 ms per holder, ≤ 20 ms in total
        ├─ granted in time   → admit
        └─ denied / timeout  → reject (429)
Reconcile(tenant, reserved, actual)
  ├─ I'm a holder → refund into my bucket (capped at its capacity), or charge extra (may go below 0)
  └─ otherwise    → send the difference to the holder that last gave me tokens
```
- **A holder grants a `take` only if it has all n tokens**, and it subtracts them **before** replying ("give before get"). A lost message can lose tokens. It never creates them; the one exception is a lost extra charge (§4).
- **A late grant** (after the requester gave up) is sent back once, so a slow holder doesn't lose tokens for good.
- **Duplicates** are answered from a 30 s dedup table, never granted twice.

## 4. Borrow and return
Two ways to get tokens from another node:
1. **`take`** (the main one): exactly n tokens for one request. This is what makes small tenants work: in simulation (C's own test tenants), a tenant held by one node had 74.4% false rejections at N = 10 without `take` and 0.0% with it.
2. **Loans** (what the proposal calls "leases"):
   - **When:** after 2 `take`s for one tenant within one TTL, a node also asks a holder for a loan of 2 × n_max tokens, all or nothing (n_max = one normal reservation: prompt + the tenant's `max_tokens`: 1,286 with the default `max_tokens`, 774 for tenant-small).
   - **The lender:** lends only from its own share, keeping one request's worth in reserve, and never re-lends borrowed tokens.
   - **The borrower:** uses the loan only until **TTL = 2 s** on its own clock, then returns what is left.
   - **The lender's side:** takes the capacity back at **TTL × 1.1 = 2.2 s**, even if the return message is lost. The 10% margin covers clocks running at slightly different rates. Clocks don't need to be synchronized.
   - **Finding** (simulation): at normal load, loans never changed *what* gets admitted; at three times the quota they shift admissions by a few requests per tenant. Mostly they replace some `take` round trips. They stay on by default, and are rare.
- **Refunds:** a refund goes to the holder that gave the tokens (`settle` message). A lost refund loses tokens, which is safe. Nothing is ever returned twice.
- **Extra charges:** when actual > reserved, the difference goes to the holder the same way (a negative `settle`). If that message is lost, the holder never charges it, so the tenant is under-charged by that request's estimate error (the gateway's `ceil(chars/4)` estimate can be low). This is the only way C admits more than its bound (§6).

## 5. What is gossiped, and what is sent directly
- **Gossiped (memberlist / SWIM):** membership only. C uses it as a list of live peers. Each node can log joins, leaves and name conflicts, one line each (JSON lines with a JSON `slog` logger).
- **Never gossiped:** shares, loans or token counts. Merging gossiped state would copy quota.
- **Sent directly, point to point, over UDP** (memberlist `SendBestEffort`, on port 7946, the adapter's default `GOSSIP_PORT`; JSON; every message at most 1 KB, 1,024 bytes):

| Message | From → to | Purpose |
|---|---|---|
| `take_req` / `take_resp` | requester → holder → requester | n tokens for one request |
| `settle` | requester → holder | refund or extra charge after the response; also sends back a late grant (+n) |
| `loan_req` / `loan_grant` | borrower → holder → borrower | a 2 s loan |
| `loan_return` | borrower → lender | return what is left of a loan |

- **Membership only steers.** A holder that memberlist says is dead is asked last. Correctness never depends on membership, because a node only spends tokens it holds.
- **Demand gossip** (sharing per-tenant demand) is not part of C (dropped 2026-11-26): `take` and loans already move tokens on demand, no issue asks for it, and the simulation suggests little value.

## 6. Join, leave, crash, restart, partition
**The node list is fixed per run** (`NODES` env var, the same on every node), and N is its length. A live count would be unsafe: during a partition both sides would think N is smaller and raise their shares.

| Event | What happens | Overshoot | False rejections | Recovery |
|---|---|---|---|---|
| **Cold start** (whole cluster) | every node starts with **empty** buckets and refills at its rate; with N > 1 it also waits the 2.2 s quarantine | none | high until the buckets fill: about B / TPM, **1 minute** with burst = TPM | the buckets fill in about 1 minute; the team's ~1 min warm-up before measuring covers it |
| **Join** (a listed node starts late) | it joins via `SEEDS`; its shares start empty | none | its tenants run on the other holders' shares until its own fill | refill time |
| **New node** (not in the list) | not supported at runtime: a new N means a new config and a new run | — | — | — |
| **Graceful leave** (`docker stop`, SIGTERM) | C announces a leave (since 2026-11-26, D70); the others stop asking it within about 0.5 s | none | its share is idle until it restarts, as for a crash | as for a crash |
| **Crash** | its shares sit idle: **1/k** of each tenant it holds (20% of tenant-large at N = 5; 50% of tenant-small if it's one of its 2 holders at sizing 262, and all of it at 3,389, where tenant-small has one holder). Loans it lent are used by their borrowers until they expire (≤ 2 s); loans it borrowed come back to their lenders after 2.2 s (measured 2.20 s, live test). Its in-flight requests are never reconciled (tokens lost) | none | requests needing its shares; each request that asks it first loses one 10 ms attempt, until memberlist marks it dead (5–8 s on laptop, LAN preset), then it's asked last | only by restarting it |
| **Restart** | new epoch (replies meant for the old boot are dropped); empty buckets; a **2.2 s quarantine** before it spends its own share, and its bucket only starts refilling when the quarantine ends (D68), so every loan it gave before the crash has expired before it holds any tokens again. It can still `take` from other holders during quarantine; the refunds for those requests go back to the holder that granted them, not into its own bucket | none | its own share is unusable for 2.2 s, then refills from 0 starting at the quarantine's end | it rejoins through its seeds at boot. On the laptop, a restart at the **same address** was back within 1 s; a restart at a **new port** wasn't back 1 s later, probably because the others still listed the old address. Until it has rejoined, its own requests that need a `take` are rejected. Own share usable after 2.2 s (measured 2.20 s), then refill; it serves peers' `take`s again after the quarantine (live test) |
| **Partition** | each side admits only from the holders and loans it can reach. Loans across the cut expire normally; refunds across the cut are lost (safe) | **none** beyond lost extra charges (below): the sides' shares add up to at most the quota | a side with **no holder** of a tenant rejects all of that tenant's requests it receives (after up to 20 ms). A side with fewer holders than its share of traffic rejects more | after the heal, once membership merges again: every node re-joins its seeds every 5 s, so expect up to about 5 s. Until then a node refuses to send to peers memberlist declared dead |

**Partition example:** N = 5 cut into {3 nodes | 2 nodes}, with the load balancer still reaching both sides. (Reasoning first; since then predicted in simulation and rehearsed on laptop Docker with C's own test tenants, see below.)
- **tenant-large (k = 5):** 60% of the quota on one side, 40% on the other. Round-robin sends 60% / 40% of the traffic, so it's balanced. tenant-medium is the same at sizing 262 (k = 5).
- **tenant-small at sizing 262 (k = 2):** its 2 holders land on the sides by hash. Split 1 | 1, each side has half the quota while the 3-node side gets 60% of the traffic, so that side rejects more. If both holders are on one side, the other side rejects all of tenant-small's traffic there.
- **At sizing 3,389, the setting the cluster experiments (#36 included) use:** tenant-small has k = 1, so one side never holds it and rejects all of its traffic during the cut; tenant-medium has k = 2, so if both holders land on one side, the other side rejects all of its traffic too. This is the worst case for #36. In simulation (with C's own test tenants), a side without a tenant's only holders rejected 100% of that tenant's requests during the cut, against 22% at sizing 262 for the same tenant, with no overshoot; the side that keeps the holder does better than at 262.

**Why there is no overshoot:** for every tenant, the capacity of all holder shares (outside quarantine) plus all live loans never exceeds the burst. Admissions are bounded like one global bucket: at most burst + refill × window + refunds. This holds in every case above, as long as clock rates differ by less than 10%, up to one exception: an extra charge that is lost on its way to a holder (§4) is never counted, so admissions can exceed the bound by the estimate error of those requests. Refunds lost across a cut stay safe.
- **Simulation evidence:** 1,000 simulated runs with message loss, duplicates, delay, partitions and crash/restart, with and without loans: 0 violations. Six deliberately broken versions are all caught.
- **Live evidence:** 5 live nodes (one process, mock network and real sockets): 0 violations.
- **Partition prediction and rehearsal:** in simulation (320 runs) and on a C-only laptop-Docker cluster cut with `iptables`, neither side overshot, and a side holding none of a tenant's holders admitted none of that tenant's requests during the cut. Detection took 5–6 s on the larger side (from when the cut was in place) and 14–21 s on a 2-node side; the sides merged 0.9–2.3 s after the heal.
- **On the team's cluster (#36, 12 runs, data in `limiter/gossip/tools/run36/`):** 0 overshoot tokens in every run. During the cut, a side holding none of a tenant's holders falsely rejected 100% of that tenant, and a side with a holder 0–2.8%; tenant-large (k = 5) lost 0.1–0.8%. In the worst case (20-token prompts, `max_tokens` 4,096) tenant-large was also refused 10.5–10.9% before any cut. Our reading (holder levels are not logged): each holder's 12,000-token share fits only two 4,116-token reservations, and a `take` asks one holder for the whole amount.
- **The same 12 cells with a longer cut (data in `limiter/gossip/tools/run36/long/`):** a 480 s cut instead of 180 s. 0 overshoot tokens in every run. A side holding none of a tenant's holders falsely rejected 100% of that tenant for the whole cut, a side with a holder 0–5.8%, and tenant-large lost 0.9–1.4%. After the heal, a refused tenant's next request was admitted at once, except one request that one global bucket would also have refused.

**Cost of this design:** C never overshoots beyond the estimate error of lost extra charges, but it pays in false rejections. A crashed holder's share is idle until it restarts. In a partition, a side without a tenant's holders rejects that tenant. Taking over a "dead" node's share would be unsafe, because a partitioned node only *looks* dead and keeps spending.

## 7. What C needs from the cluster
- **Environment, per gateway:** `NODE_ID` (unique, and listed in `NODES`), `NODES` (the full list, the same everywhere), `SEEDS` (one or two `host:7946`; required when `NODES` lists more than one gateway). Optional: `GOSSIP_BIND` (default `0.0.0.0`), `GOSSIP_PORT` (default 7946), `ATTEMPT_TIMEOUT` (default 10 ms), `SIZING_PROMPT` (default 262 tokens; set per experiment, the same on every gateway). The gateway reads them with `gossip.ClusterFromEnv(os.Getenv)` and passes the result to `gossip.New`; if it takes its ID from `--node-id`, it passes that through the same `getenv` function.
- **Network:** port 7946 open between gateways on UDP **and** TCP, and a fixed IP per gateway.
- **Trust:** C assumes gossip runs on a private network and every peer is an honest gateway: a holder accepts a refund from any known peer up to the bucket's capacity, so an untrusted or buggy peer could refill a tenant; outside the course setup, holders would have to track their grants or gossip would need memberlist's encryption key (an optional `SECRET_KEY`).
- **Stopping:** nothing to set. Docker's default stop grace (10 s) is enough for a stopped gateway to announce its leave before it exits: C's `Close` takes 0.5 s, and at most about 2 s with unreachable seeds. If the gateway drains first, the grace has to cover the drain too. A `docker kill` is still a crash.
- **Config:** the same `config/tenants.yaml` (#4's loader) on every gateway, with per-tenant `max_tokens`; C's own settings (node list, seeds, timeouts) are environment variables, because the loader rejects unknown keys. C accepts every realistic file the loader accepts: both need burst ≥ `max_tokens` + 262 (`config.MinPromptTokens`), the same check. (C also refuses tenant IDs over 64 bytes and quotas over 10¹² tokens, which the loader doesn't check.) C keeps its own constant with the same value (262), pinned by a test.
- **Partitions for experiments:** nothing to add to the gateways. Toxiproxy can't cut UDP, and on one shared Compose network `docker network disconnect` cuts a gateway off from everything, so neither side keeps serving. C's script, `limiter/gossip/tools/partition.sh` (cut, heal, status), adds `iptables` DROP rules between the two groups' IPs from a helper container that shares each gateway's network (`docker run --network container:<gateway> --cap-add NET_ADMIN`, image `tokengate/gateway:dev` by default, which has `iptables`), so the gateways need no extra capability; it only needs the Docker access the #30 harness already uses for `docker kill`. `heal` with no arguments flushes every gateway in `NODES`; every cut and heal line prints its time (`at_ns`, Unix nanoseconds) for the fault log; container names come from `NAME_PREFIX` + node ID + `NAME_SUFFIX` (default `tokengate-` and `-1`, the names `deploy/` gives its gateways). Tested on a C-only 5-container Docker setup and on `deploy/`'s 5-gateway cluster (both sides kept serving, and the side with no holder of a tenant refused it); offered to #30.

## 8. How C fits the team's choices
1. **#2 (`Reserve` returns `bool`):** C returns `(false, nil)` for every rejection, including a peer that doesn't answer in time, and an error only when it can't decide (a closed node, a context that ends before it decides, or an unknown tenant) or the amount is outside 0..10¹², so `--on-limiter-error` never turns a C rejection into an admit. The two `TODO(team)` proposals in `limiter.go` are agreed (on PR #46): A and B will use `New(cfg *config.Config, ...)` and `io.Closer`, and so does C. C's adapter is `gossip.New(cfg *config.Config, cl Cluster)` (the `Cluster` comes from `gossip.ClusterFromEnv`, §7), in `limiter/gossip/adapter.go`; it is an `io.Closer` (it leaves the cluster on shutdown). Its `decide` mapping (C's decision → `(bool, error)`): an admit is `(true, nil)`, every refusal `(false, nil)`, and an error only when C couldn't decide (a closed node, a context that ended, or an unknown tenant, as the stub does) or the amount is outside 0..10¹² (`ErrBadAmount`).
2. **#3 / #4 / #7:** C reads each tenant's `max_tokens` from #4's loader (in `main` since 2026-11-28) and accepts every realistic file the loader accepts (§7). The API in #48 reserves at most prompt + that tenant's `max_tokens`. A request bigger than one holder's share is rejected by C only (§2).
3. **#14:** one test factory per strategy. C starts every boot empty, so its test factory starts full. C can take an injected clock, quarantine included: the node layer runs on `Options.Now`, and quarantine is computed from that clock. Quarantine only applies when loans are on, which needs N > 1, so a single node never quarantines. C's #14 factory (`TestConformance` in `limiter/gossip/conformance_test.go`) runs one node with no network on the suite's clock (`now()` minus its start) and passes all 16 cases.
4. **#34:** C works with or without a restart. Either way, the loans it borrowed go back to their lenders after 2.2 s; with a restart, the node can't spend its own share for the 2.2 s quarantine, and its bucket starts refilling from empty when the quarantine ends; without one, 1/k of each tenant it held stays idle (§6). C's section reports whichever #34 runs.
5. **Experiments:** agreed on PR #46: a warm-up of about 1 minute before measuring, and #35's overshoot check against one global bucket's bound (admitted − refunds − rate × window ≤ burst), which a correct bucket meets even when it exceeds "tokens per 60 s window" by up to 2× (laptop Docker, S15: closest window 0.950 of the bound). C's section explains its own effects: the cold start (every node boots empty, so the first minute under-admits, which the warm-up covers), and the `take` timing slack (time a `take` admission at the holder's grant, or allow about one refund per window).
6. **#5 (metric names):** the adapter sets C's three metrics once a second: `tokengate_lease_tokens{tenant}` is this node's holder share (0 for a tenant it doesn't hold); `tokengate_lease_borrows_total{kind,result}` counts each borrow attempt at the node that borrows (`take` or `loan`; `granted`, `denied` or `timeout`); `tokengate_gossip_members` is the number of peers memberlist sees as alive. It records nothing else: the gateway times the limiter calls.
