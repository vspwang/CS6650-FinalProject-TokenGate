# limiter/sync

Strategy B: local buckets synced to Redis every Δ ms, with a fixed-share fallback.

**Owner: Yanni.** Placeholder only. The package must implement `limiter.Limiter` (see `../limiter.go`).

The gateway selects it with `--limiter=sync` once it exists.
