# limiter/redis

Strategy A: centralized Redis token bucket with a Lua script.

**Owner: Yanni.** Placeholder only. The package must implement `limiter.Limiter` (see `../limiter.go`).

The gateway selects it with `--limiter=redis` once it exists.
