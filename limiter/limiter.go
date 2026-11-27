// Package limiter defines the interface every rate-limiting strategy implements.
//
// SHARED CONTRACT (draft v0). The gateway, the stub and strategies A/B/C all depend on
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

// TODO(team): strategies that hold connections or goroutines (redis, gossip) need a way to
// shut down. Proposal: also implement io.Closer; the gateway calls Close on exit if present.

// TODO(team): constructors are not part of the contract yet. Proposal: each strategy package
// exposes New(cfg *config.Config, ...) (limiter.Limiter, error) and cmd/gateway picks one
// with --limiter.
