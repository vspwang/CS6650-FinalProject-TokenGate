# limiter/sync

Strategy B: local buckets synced to Redis every Δ, with a fixed-share fallback.

**Owner: Yanni.**

`Reserve` and `Reconcile` only touch this node's local bucket; there is no Redis call on the
request path. Every Δ (`--sync-interval`, default 100 ms), each node pushes its net usage
since its last sync to the shared bucket, the same `tokengate:bucket:<tenant>` hash and Lua
script as strategy A (`op = "sync"` in `../redis/bucket.lua`, via `redis.PushUsage`). The
script refills, deducts (the balance may go negative) and returns the global balance. The node
then spends its share of that balance until the next sync, plus tpm/N of local refill:

```
share(remaining) = max(remaining / N, min(remaining, req))   if remaining > 0
                 = remaining / N                              otherwise (debt is split)
req = max_tokens + config.MinPromptTokens                     (one max-size request)
```

N is `--cluster-size` (default: the number of `NODES`, else 1).

**Why the floor.** remaining / N alone is often smaller than one request: tenant-small (burst 2000,
req 774) would be rejected outright at N ≥ 3, and tenant-medium (10000, 1286) at N ≥ 8. The floor
lets each node admit one request per sync. With N = 1 it never applies, and the limiter is exact.

**Overshoot.** Nodes don't see each other's usage until it is pushed, so a node's share is
computed from a balance that is missing the others' unpushed usage. In the unit test (5 nodes,
demand far above quota, 30 s) the worst momentary overshoot for a 60k-tpm tenant was 5.1k tokens
at Δ = 20 ms, 11.8k at 100 ms and 20.8k at 1 s (it levels off around a third of burst). The bound
checked is (N-1)·max(burst/N, req) + tpm·Δ. The excess becomes debt in the shared bucket and is
repaid by refill, so it does not accumulate.

**Fallback (#18).** If a tenant's sync fails, that tenant runs on a fixed share on this node:
capacity max(burst/N, req), refill tpm/N, starting from its current local balance. Its net
usage keeps accumulating, and the first successful sync after Redis returns pushes all of it
and ends the fallback. The shared bucket then knows what was spent during the outage and may go
into debt (by up to the outage's refill, since the bucket caps at burst meanwhile), which
refill repays. `Reserve` never fails because Redis is down; only an unknown tenant is an error.

**Timeouts and double counting.** A loop sync times out after max(Δ, 50 ms). A sync that times
out is retried with the next one, but Redis may already have applied it; that usage is then
counted twice (the error is toward rejecting, never toward overshoot). The 50 ms floor keeps a
short Δ from timing out healthy round trips.
A node also starts on a full share before its first sync, so a restarted node can spend up to
one share before it learns the global balance.

**Metrics** (existing names): `tokengate_sync_last_success_timestamp_seconds` (sync lag =
`time() - …`), `tokengate_sync_duration_seconds`, `tokengate_fallback_active`,
`tokengate_local_allowance_tokens{tenant}`. Switching into or out of the fallback is logged.

```go
l, err := sync.New(cfg, client, sync.WithSyncInterval(100*time.Millisecond), sync.WithClusterSize(5))
defer l.Close() // stops the loop, pushes unsynced usage, closes the client
```

`WithSyncInterval(0)` starts no loop; tests then call `Sync` directly, so every sync is
deterministic. Tests use miniredis, so no real Redis is needed.
