# limiter/redis

Strategy A: centralized Redis token bucket with a Lua script.

**Owner: Yanni.**

Each tenant's bucket is a Redis hash `tokengate:bucket:<tenant>` with `tokens` (float, may go
negative after an overrun) and `ts` (Unix ms of the last refill). `bucket.lua` runs atomically
via `EVALSHA` (go-redis falls back to `EVAL` on `NOSCRIPT`, e.g. after a Redis restart) and:

1. refills at `tpm / 60000` tokens per ms, capped at `burst`, using the **gateway's** clock
   passed in `ARGV` (never Redis `TIME`), and never moves `ts` backwards;
2. **reserve**: takes `n` if `tokens >= n`, otherwise returns 0 and writes nothing;
3. **reconcile**: adds `reserved - actual`, capped at `burst` (may go negative).
4. **sync** (strategy B, via `PushUsage`): adds minus a node's net usage like reconcile and
   returns the new balance; with `Usage.NoDebt` (`ARGV[6] = "1"`) the deduction stops at 0
   (a balance already below 0 is left as it is).

Missing buckets start full. Each write sets a TTL of "time until full + 1 min", after which a
missing key and a full bucket are the same thing.

```go
l, err := redis.New(cfg, client, redis.WithTimeout(50*time.Millisecond), redis.WithClock(now))
```

- `Reserve` returns `(false, nil)` over quota, and an error for Redis failures, timeouts
  (wrapping `context.DeadlineExceeded`) and unknown tenants (`ErrUnknownTenant`).
- `Close` closes the client. Create the client with `ContextTimeoutEnabled: true` so the
  timeout actually interrupts a slow Redis.
- Limiter metrics (`tokengate_limiter_call_duration_seconds`, `tokengate_limiter_errors_total`)
  are recorded by the gateway around every call, as for every strategy, not by this package.

The gateway selects it with `--limiter=redis` and reads `REDIS_ADDR` (default
`localhost:6379`). Tests use miniredis, so no real Redis is needed.
