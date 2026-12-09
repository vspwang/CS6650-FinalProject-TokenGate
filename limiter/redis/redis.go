// Package redis is strategy A: one token bucket per tenant, kept in Redis and updated
// atomically by a Lua script. Every gateway node shares the same buckets, so a tenant gets
// exactly its quota however many nodes there are, at the cost of one Redis round trip per
// Reserve and per Reconcile.
//
// Each bucket is a hash at tokengate:bucket:<tenant> with two fields: tokens (a float, may
// go negative after an overrun) and ts (Unix milliseconds of the last refill). The current
// time comes from the calling gateway's clock and is passed to the script; Redis TIME is
// never used, so tests can freeze the clock.
package redis

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
)

// DefaultTimeout bounds each Reserve and Reconcile, on top of the caller's context.
const DefaultTimeout = 50 * time.Millisecond

// KeyPrefix is prepended to the tenant ID to form the bucket's Redis key.
const KeyPrefix = "tokengate:bucket:"

// ErrUnknownTenant is returned for a tenant that is not in the config.
var ErrUnknownTenant = errors.New("redis: unknown tenant")

//go:embed bucket.lua
var bucketLua string

// bucketScript is run with EVALSHA; go-redis falls back to EVAL (which also loads it) when
// Redis answers NOSCRIPT, e.g. after a restart.
var bucketScript = goredis.NewScript(bucketLua)

// Limiter implements limiter.Limiter on top of a Redis client.
type Limiter struct {
	client  goredis.UniversalClient
	tenants map[string]config.Tenant
	now     func() time.Time
	timeout time.Duration
}

var (
	_ limiter.Limiter = (*Limiter)(nil)
	_ io.Closer       = (*Limiter)(nil)
)

// Option configures a Limiter.
type Option func(*Limiter)

// WithClock replaces time.Now. All refill arithmetic uses this clock.
func WithClock(now func() time.Time) Option { return func(l *Limiter) { l.now = now } }

// WithTimeout sets the per-call timeout (default DefaultTimeout). d <= 0 disables it, leaving
// only the caller's context.
func WithTimeout(d time.Duration) Option { return func(l *Limiter) { l.timeout = d } }

// New returns a limiter that keeps the buckets of cfg's tenants in Redis. Buckets that do not
// exist yet start full. The limiter takes ownership of client: Close closes it.
//
// New does not contact Redis, so a gateway can start while Redis is down; calls fail until
// it is back. For the timeout to interrupt a slow Redis, the client should be created with
// ContextTimeoutEnabled: true, otherwise go-redis applies its own ReadTimeout instead.
func New(cfg *config.Config, client goredis.UniversalClient, opts ...Option) (*Limiter, error) {
	if cfg == nil || len(cfg.Tenants) == 0 {
		return nil, errors.New("redis: config has no tenants")
	}
	if client == nil {
		return nil, errors.New("redis: nil client")
	}
	l := &Limiter{
		client:  client,
		tenants: make(map[string]config.Tenant, len(cfg.Tenants)),
		now:     time.Now,
		timeout: DefaultTimeout,
	}
	for id, t := range cfg.Tenants {
		if t.TPM <= 0 || t.Burst <= 0 {
			return nil, fmt.Errorf("redis: tenant %q: tpm and burst must be > 0", id)
		}
		l.tenants[id] = t
	}
	for _, o := range opts {
		o(l)
	}
	return l, nil
}

// Reserve takes n tokens from the tenant's bucket if that many are available. A rejection
// leaves the bucket unchanged.
func (l *Limiter) Reserve(ctx context.Context, tenant string, n int64) (bool, error) {
	if n < 0 {
		return false, fmt.Errorf("redis: negative reserve %d", n)
	}
	return l.run(ctx, "reserve", tenant, n)
}

// Reconcile gives back reserved-actual tokens, or takes more if actual > reserved. A refund
// never fills the bucket past burst; a charge can leave it negative.
func (l *Limiter) Reconcile(ctx context.Context, tenant string, reserved, actual int64) error {
	if reserved < 0 || actual < 0 {
		return fmt.Errorf("redis: negative reconcile (reserved %d, actual %d)", reserved, actual)
	}
	_, err := l.run(ctx, "reconcile", tenant, reserved-actual)
	return err
}

// Close closes the Redis client.
func (l *Limiter) Close() error { return l.client.Close() }

// run executes the bucket script once. It reports whether the operation was applied (always
// true for reconcile).
func (l *Limiter) run(ctx context.Context, op, tenant string, amount int64) (bool, error) {
	t, ok := l.tenants[tenant]
	if !ok {
		return false, fmt.Errorf("%w: %q", ErrUnknownTenant, tenant)
	}
	if l.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, l.timeout)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return false, fmt.Errorf("redis: %s %q: %w", op, tenant, err)
	}
	res, err := bucketScript.Run(ctx, l.client, []string{KeyPrefix + tenant},
		l.now().UnixMilli(), t.TPM, t.Burst, op, amount).Int64()
	if err != nil {
		// Keep context.DeadlineExceeded visible to errors.Is, so the gateway labels the
		// error as a timeout even when go-redis reports a net error instead.
		if cerr := ctx.Err(); cerr != nil && !errors.Is(err, cerr) {
			return false, fmt.Errorf("redis: %s %q: %w: %w", op, tenant, cerr, err)
		}
		return false, fmt.Errorf("redis: %s %q: %w", op, tenant, err)
	}
	return res == 1, nil
}
