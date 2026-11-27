# Strategy C: gossip leasing (design for team review)

**Owner:** Hanyu. **Issue:** #19, and the "crash and partition behavior" box of #23. **Status:** draft for the team review. Every pick is provisional until the team agrees.

Strategy C limits each tenant's tokens per minute **without Redis**. The quota is split among the gateway nodes. Nodes pass tokens to each other directly when one runs short. memberlist (SWIM gossip) only tells nodes who is alive.

- **Where the code lives:** `limiter/gossip/` (core logic in `core/`, messages in `wire/`, memberlist in `mlnet/`).
- **Built and tested locally** on one laptop: in-process, as 5 processes, and as 5 Docker containers (a C-only rehearsal, without the gateway). **Not yet run behind the team's gateway or on the team's cluster.** Numbers below say where they come from.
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
- A tenant has burst B and refill rate Q (its TPM). One request reserves about **n = prompt + `max_tokens`** (1,286 tokens with the draft defaults: 262 + 1,024).
- **Holders:** an even split B/N is often smaller than one request (the 5,000-TPM tenant gets 1,000 per node at N = 5). So each tenant is held by only **k nodes**:
  - k = clamp(⌊B / n⌋, 1, N);
  - each holder gets capacity B / k and refill Q / k, rounded down, so the shares never add up to more than the quota;
  - which k nodes: the k highest scores of a hash of (tenant, node ID). Every node computes the same set from the same node list, with no messages.

| Tenant (draft config) | TPM = burst | k at N = 5 | k at N = 10 | Holder capacity at N = 5 |
|---|---|---|---|---|
| large | 60,000 | 5 | 10 | 12,000 |
| medium | 20,000 | 5 | 10 | 4,000 |
| small | 5,000 | 3 | 3 | 1,666.666 |
| tiny (`max_tokens` 256) | 1,000 | 1 | 1 | 1,000 |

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
- **A holder grants a `take` only if it has all n tokens**, and it subtracts them **before** replying ("give before get"). A lost message can lose tokens. It can never create them.
- **A late grant** (after the requester gave up) is sent back once, so a slow holder doesn't lose tokens for good.
- **Duplicates** are answered from a 30 s dedup table, never granted twice.

## 4. Borrow and return
Two ways to get tokens from another node:
1. **`take`** (the main one): exactly n tokens for one request. This is what makes small tenants work: in simulation, the 1,000-TPM tenant's false rejections at N = 10 dropped from 74.4% to 0.0% once `take` existed.
2. **Loans** (what the proposal calls "leases"):
   - **When:** after 2 `take`s for one tenant within one TTL, a node also asks a holder for a loan of 2 × n_max tokens, all or nothing (n_max = one normal reservation: prompt + the tenant's `max_tokens`, 1,286 with the draft config).
   - **The lender:** lends only from its own share, keeping one request's worth in reserve, and never re-lends borrowed tokens.
   - **The borrower:** uses the loan only until **TTL = 2 s** on its own clock, then returns what is left.
   - **The lender's side:** takes the capacity back at **TTL × 1.1 = 2.2 s**, even if the return message is lost. The 10% margin covers clocks running at slightly different rates. Clocks don't need to be synchronized.
   - **Finding** (simulation): at normal load, loans never changed *what* gets admitted; at three times the quota they shift admissions by a few requests per tenant. Mostly they replace some `take` round trips. They stay on by default, and are rare.
- **Refunds:** a refund goes to the holder that gave the tokens (`settle` message). A lost refund loses tokens, which is safe. Nothing is ever returned twice.

## 5. What is gossiped, and what is sent directly
- **Gossiped (memberlist / SWIM):** membership only. C uses it as a list of live peers. Each node can log joins, leaves and name conflicts, one line each (JSON lines with a JSON `slog` logger).
- **Never gossiped:** shares, loans or token counts. Merging gossiped state would copy quota.
- **Sent directly, point to point, over UDP** (memberlist `SendBestEffort`, on port 7946, which the gateway's adapter sets; JSON; every message under 1 KB):

| Message | From → to | Purpose |
|---|---|---|
| `take_req` / `take_resp` | requester → holder → requester | n tokens for one request |
| `settle` | non-holder → holder | refund or extra charge after the response |
| `loan_req` / `loan_grant` | borrower → holder → borrower | a 2 s loan |
| `loan_return` | borrower → lender | return what is left of a loan |

- **Membership only steers.** A holder that memberlist says is dead is asked last. Correctness never depends on membership, because a node only spends tokens it holds.
- **Demand gossip** (sharing per-tenant demand) is not part of C (dropped 2026-11-26): `take` and loans already move tokens on demand, no issue asks for it, and the simulation suggests little value.

## 6. Join, leave, crash, restart, partition
**The node list is fixed per run** (`NODES` env var, the same on every node), and N is its length. A live count would be unsafe: during a partition both sides would think N is smaller and raise their shares.

| Event | What happens | Overshoot | False rejections | Recovery |
|---|---|---|---|---|
| **Cold start** (whole cluster) | every node starts with **empty** buckets and refills at its rate; with N > 1 it also waits the 2.2 s quarantine | none | high until the buckets fill: about B / TPM, **1 minute** with burst = TPM | start measuring after a ~1 min warm-up |
| **Join** (a listed node starts late) | it joins via `SEEDS`; its shares start empty | none | its tenants run on the other holders' shares until its own fill | refill time |
| **New node** (not in the list) | not supported at runtime: a new N means a new config and a new run | — | — | — |
| **Graceful leave** (`docker stop`, SIGTERM) | C announces a leave (since 2026-11-26, D70); the others stop asking it within about 0.5 s | none | its share is idle until it restarts, as for a crash | as for a crash |
| **Crash** | its shares sit idle: **1/k** of each tenant it holds (20% of the large tenant at N = 5; 100% of the tiny tenant if it's that tenant's holder). Loans it lent are used by their borrowers until they expire (≤ 2 s); loans it borrowed come back to their lenders after 2.2 s (measured 2.20 s, live test). Its in-flight requests are never reconciled (tokens lost) | none | requests needing its shares; each request that asks it first loses one 10 ms attempt, until memberlist marks it dead (5–8 s on laptop, LAN preset), then it's asked last | only by restarting it |
| **Restart** | new epoch (replies meant for the old boot are dropped); empty buckets; a **2.2 s quarantine** before it spends its own share, and its bucket only starts refilling when the quarantine ends (D68), so every loan it gave before the crash has expired before it holds any tokens again. It can still `take` from other holders during quarantine | none | its own share is unusable for 2.2 s, then refills from 0 starting at the quarantine's end | it rejoins through its seeds at boot. On the laptop, a restart at the **same address** was back within 1 s; a restart at a **new port** wasn't back 1 s later, probably because the others still listed the old address. Until it has rejoined, its own requests that need a `take` are rejected. Own share usable after 2.2 s (measured 2.20 s), then refill; it serves peers' `take`s again after the quarantine (live test) |
| **Partition** | each side admits only from the holders and loans it can reach. Loans across the cut expire normally; refunds across the cut are lost (safe) | **none**: the sides' shares add up to at most the quota | a side with **no holder** of a tenant rejects all of that tenant's requests it receives (after up to 20 ms). A side with fewer holders than its share of traffic rejects more | after the heal, once membership merges again: every node re-joins its seeds every 5 s, so expect up to about 5 s. Until then a node refuses to send to peers memberlist declared dead |

**Partition example:** N = 5 cut into {3 nodes | 2 nodes}, with the load balancer still reaching both sides. (Reasoning first; since then predicted in simulation and rehearsed on laptop Docker, see below.)
- **Large tenant (k = 5):** 60% of the quota on one side, 40% on the other. Round-robin sends 60% / 40% of the traffic, so it's balanced.
- **Small tenant (k = 3):** its 3 holders land on the sides by hash. If they are split 3 | 0, the 2-node side rejects all of its traffic (40%).
- **Tiny tenant (k = 1):** the side without its holder rejects all of its traffic there. This is the worst case for #36.

**Why there is no overshoot:** for every tenant, the capacity of all holder shares (outside quarantine) plus all live loans never exceeds the burst. Admissions are bounded like one global bucket: at most burst + refill × window + refunds. This holds in every case above, as long as clock rates differ by less than 10%.
- **Simulation evidence:** 1,000 simulated runs with message loss, duplicates, delay, partitions and crash/restart, with and without loans: 0 violations. Six deliberately broken versions are all caught.
- **Live evidence:** 5 live nodes (one process, mock network and real sockets): 0 violations.
- **Partition prediction and rehearsal:** in simulation (320 runs) and on a C-only laptop-Docker cluster cut with `iptables`, neither side overshot, and a side holding none of a tenant's holders admitted none of that tenant's requests during the cut. Detection took 5–6 s on the larger side (from when the cut was in place) and 14–21 s on a 2-node side; the sides merged 0.9–2.3 s after the heal.
- **Not yet measured on the team's cluster:** issue #36.

**Cost of this design:** C never overshoots, but it pays in false rejections. A crashed holder's share is idle until it restarts. In a partition, a side without a tenant's holders rejects that tenant. Taking over a "dead" node's share would be unsafe, because a partitioned node only *looks* dead and keeps spending.

## 7. What C needs from the cluster
- **Environment, per gateway:** `NODE_ID` (unique), `NODES` (the full list, the same everywhere), `SEEDS` (one or two `host:7946`).
- **Network:** port 7946 open between gateways on UDP **and** TCP, and a fixed IP per gateway.
- **Stopping:** a `stop_grace_period` of at least 6 s, so a stopped gateway can announce its leave before it exits (a `docker kill` is still a crash).
- **Config:** the same `config/tenants.yaml` (#4's loader) on every gateway, with per-tenant `max_tokens`; C's own settings (node list, seeds, timeouts) are environment variables, because the loader rejects unknown keys. A tenant whose burst can't hold one normal request is refused at startup.
- **Partitions for experiments:** Toxiproxy can't cut UDP. The exact method is still to be agreed (#30). Issue #30 currently names `docker network disconnect`, but on one shared network that cuts a gateway off from everything. Suggested instead: `iptables` DROP rules between the two groups' IPs (needs `cap_add: NET_ADMIN` and `iptables` in the image), so both sides keep serving traffic. A script for that (cut, heal, status) is written and was tested on a C-only 5-container Docker setup; it is offered to #30.

## 8. Questions for the team review
1. **#2 (answered 2026-11-27: `Reserve` returns `bool`):** C's adapter returns `(false, nil)` for every rejection, including a peer that doesn't answer in time, and an error only when it can't run, so `--on-limiter-error` never turns a C rejection into an admit. The two `TODO(team)` items in `limiter.go`: C implements `io.Closer` (it must leave the cluster on shutdown); if each package exposes `New(cfg *config.Config, ...)`, C renames its node layer's `New`. Is that fine with everyone?
2. **#4 / #7:** #4's loader keeps per-tenant `max_tokens` (settled 2026-11-26); #7 should reserve at most prompt + that tenant's `max_tokens`. A request bigger than one holder's share is rejected by C only.
3. **#14:** one test factory per strategy. C starts every boot empty, so its test factory starts full.
4. **#34:** is a killed gateway restarted during the run? C's recovery depends on it.
5. **Experiments:** a warm-up of about 1 minute before measuring (cold start above). Overshoot measured on admission times can show a tiny false positive for C, so allow a slack of about one refund per window, or time a `take` admission at the holder's grant. Compare with one global bucket's bound (admitted − refunds − rate × window ≤ burst), not with "tokens per 60 s window", which a correct bucket can exceed by up to 2×; and include an idle-then-burst phase, since steady load never fills the buckets (laptop Docker, S15: closest window 0.950 of the bound).
