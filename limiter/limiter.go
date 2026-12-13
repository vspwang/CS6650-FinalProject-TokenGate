// Package limiter defines the interface every rate-limiting strategy implements.
//
// SHARED CONTRACT. The gateway, the stub and strategies A/B/C all depend on
// this file. Do not change it without agreement from the whole team.
package limiter

import "context"

// Limiter enforces a per-tenant token quota.
//
// Reserve returns (false, nil) when the tenant is over quota. A non-nil error means the
// limiter could not decide (e.g. Redis unreachable); the gateway then applies
// --on-limiter-error.
type Limiter interface {
	// Reserve n tokens for tenant; false if over quota
	Reserve(ctx context.Context, tenant string, n int64) (bool, error)
	// After the response: refund or charge the difference
	Reconcile(ctx context.Context, tenant string, reserved, actual int64) error
}

// Strategies that hold connections or goroutines also implement io.Closer; cmd/gateway calls
// Close on shutdown. Each package has its own New(cfg *config.Config, ...), and
// cmd/gateway/limiters.go picks one with --limiter.
