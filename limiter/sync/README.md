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
share = remaining / N        (negative when the bucket is in debt: the debt is split)
```

N is `--cluster-size` (default: the number of `NODES`, else 1).

**One-request floor (#75).** remaining / N alone is often smaller than one request: tenant-small
(burst 2000) gets 400 at N = 5 against requests of ~800 tokens. So `Reserve(n)` admits if

```
spent + n ≤ max(share, n)   and   n ≤ remaining
```

where `spent` is this node's net usage since the last sync and `remaining` is the global balance
that sync returned. In words: a node that has spent nothing since its last sync may admit one
request of any size the global balance has room for. The floor uses the actual request size n,
not an estimate: the old floor assumed a request was at most max_tokens + MinPromptTokens (774
for tenant-small), but real tenant-small requests are ~807 tokens, so it never admitted them.
With N = 1 the floor never admits anything the bucket would not, and the limiter is exact (the
conformance suite checks this).

**Overshoot.** Nodes don't see each other's usage until it is pushed, so a node's share is
computed from a balance that is missing the others' unpushed usage. In the unit test (5 nodes,
demand far above quota, 30 s) the worst momentary overshoot for a 60k-tpm tenant was 5.1k tokens
at Δ = 20 ms, 11.8k at 100 ms and 20.8k at 1 s (it levels off around a third of burst). The bound
checked is (N-1)·max(burst/N, req) + tpm·Δ, where req is the test's request size (the floor lets
each other node add one request). The excess becomes debt in the shared bucket and is
repaid by refill, so it does not accumulate.

**Fallback (#18).** If a tenant's sync fails, that tenant runs on a fixed share on this node:
capacity burst/N, refill tpm/N, starting from its current local balance. The floor here: a
request that does not fit is still admitted if the bucket is full and n ≤ burst, leaving the
bucket negative until refill brings it back to full. `Reserve` never fails because Redis is
down; only an unknown tenant is an error.

**Recovery: outage usage never creates debt.** The tenant's net usage keeps accumulating during
the outage, and the first successful sync after Redis returns pushes all of it (so Redis learns
what was spent) and ends the fallback. That push is sent with `NoDebt` (`ARGV[6] = "1"` for
`op = "sync"` in `bucket.lua`): it takes the shared bucket down to 0 at most, and leaves a
bucket that is already below 0 as it is. The fixed share already kept the tenant within quota,
but the shared bucket's refill was capped at burst during the outage, so pushing the full
usage would leave the tenant minutes in debt, refused while it still had quota (an e2e run
saw 186 false rejections after a 180 s cut). If Redis comes back empty, the missing bucket
counts as full, and the push clamps the same way. Normal-mode pushes can still go negative.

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
