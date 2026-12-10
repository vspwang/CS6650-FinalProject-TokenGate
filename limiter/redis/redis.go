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
	"net"
	"strconv"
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
	res, err := bucketScript.Run(ctx, l.client, keys(tenant), args(l.now(), t, op, amount)...).Int64()
	if err != nil {
		return false, wrapErr(ctx, op, tenant, err)
	}
	return res == 1, nil
}

func keys(tenant string) []string { return []string{KeyPrefix + tenant} }

func args(now time.Time, t config.Tenant, op string, amount int64) []any {
	return []any{now.UnixMilli(), t.TPM, t.Burst, op, amount}
}

func syncArgs(now time.Time, u Usage) []any {
	noDebt := "0"
	if u.NoDebt {
		noDebt = "1"
	}
	return append(args(now, u.Tenant, "sync", -u.Used), noDebt)
}

// wrapErr keeps context.DeadlineExceeded visible to errors.Is, so the gateway labels the
// error as a timeout even when go-redis reports a net error instead. A net timeout counts
// even if ctx.Err() is still nil: with ContextTimeoutEnabled the socket deadline is the
// context's, and it can fire just before the context's own timer marks it done.
func wrapErr(ctx context.Context, op, tenant string, err error) error {
	cerr := ctx.Err()
	var nerr net.Error
	if cerr == nil && errors.As(err, &nerr) && nerr.Timeout() {
		cerr = context.DeadlineExceeded
	}
	if cerr != nil && !errors.Is(err, cerr) {
		return fmt.Errorf("redis: %s %q: %w: %w", op, tenant, cerr, err)
	}
	return fmt.Errorf("redis: %s %q: %w", op, tenant, err)
}

// Usage is one tenant's net token usage to push with PushUsage.
type Usage struct {
	Tenant config.Tenant
	// Used is the net number of tokens consumed since the last push: reserves minus
	// refunds plus extra charges. Negative for a net refund.
	Used int64
	// NoDebt keeps this push from taking the balance below 0: the deduction stops there (a
	// balance already below 0 stays as it is). Strategy B sets it for usage spent on its
	// fixed-share fallback, which already kept the tenant within quota.
	NoDebt bool
}

// PushUsage is strategy B's sync: for each tenant it refills the shared bucket (the same one
// strategy A uses) up to now, deducts Used (the balance may go negative unless NoDebt is
// set; a net refund is capped at burst) and returns the new balance. All tenants go in one pipelined round trip.
//
// balance[i] and errs[i] belong to usage[i]. A tenant with errs[i] != nil was not updated
// unless the error is a timeout, in which case Redis may or may not have applied it.
func PushUsage(ctx context.Context, client goredis.UniversalClient, now time.Time, usage []Usage) (balance []float64, errs []error) {
	balance = make([]float64, len(usage))
	errs = make([]error, len(usage))
	cmds := make([]*goredis.Cmd, len(usage))
	// EVALSHA first; any tenant whose Redis answers NOSCRIPT (e.g. after a restart) is
	// retried with EVAL, which also loads the script.
	pipe := func(eval func(goredis.Pipeliner, int) *goredis.Cmd, idx []int) {
		_, _ = client.Pipelined(ctx, func(p goredis.Pipeliner) error {
			for _, i := range idx {
				cmds[i] = eval(p, i)
			}
			return nil
		})
	}
	all := make([]int, len(usage))
	for i := range all {
		all[i] = i
	}
	pipe(func(p goredis.Pipeliner, i int) *goredis.Cmd {
		u := usage[i]
		return bucketScript.EvalSha(ctx, p, keys(u.Tenant.ID), syncArgs(now, u)...)
	}, all)
	var retry []int
	for i, c := range cmds {
		if goredis.HasErrorPrefix(c.Err(), "NOSCRIPT") {
			retry = append(retry, i)
		}
	}
	if len(retry) > 0 {
		pipe(func(p goredis.Pipeliner, i int) *goredis.Cmd {
			u := usage[i]
			return bucketScript.Eval(ctx, p, keys(u.Tenant.ID), syncArgs(now, u)...)
		}, retry)
	}
	for i, c := range cmds {
		s, err := c.Text()
		if err == nil {
			balance[i], err = strconv.ParseFloat(s, 64)
		}
		if err != nil {
			errs[i] = wrapErr(ctx, "sync", usage[i].Tenant.ID, err)
		}
	}
	return balance, errs
}
