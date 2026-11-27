// Package stub is an in-memory token bucket per tenant, for one gateway node.
// Nothing is shared between nodes, so with N gateways each tenant effectively gets N times
// its quota. It exists for local testing, the gateway's own tests and as a baseline.
//
// TODO(team): issue #12 calls this --limiter=memory; the plan says stub. Pick one name.
package stub

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
)

// ErrUnknownTenant is returned for a tenant that was not passed to New.
var ErrUnknownTenant = errors.New("stub: unknown tenant")

// Quota is one tenant's limit. The stub has its own type so it does not depend on the
// config package; the gateway copies TPM and Burst from the tenant config.
type Quota struct {
	TPM   int64 // tokens per minute; the bucket refills at TPM/60 tokens per second
	Burst int64 // bucket capacity
}

// Limiter implements limiter.Limiter. One mutex guards all buckets: it is simple and
// fast enough for a single process.
type Limiter struct {
	mu      sync.Mutex
	now     func() time.Time // time.Now, replaced in tests
	quotas  map[string]Quota
	buckets map[string]*bucket
}

type bucket struct {
	tokens float64   // may go below 0 when Reconcile charges more than was reserved
	last   time.Time // when tokens was last refilled
}

var _ limiter.Limiter = (*Limiter)(nil)

// New returns a limiter whose buckets all start full.
func New(quotas map[string]Quota) (*Limiter, error) {
	return newWithClock(quotas, time.Now)
}

func newWithClock(quotas map[string]Quota, now func() time.Time) (*Limiter, error) {
	l := &Limiter{
		now:     now,
		quotas:  make(map[string]Quota, len(quotas)),
		buckets: make(map[string]*bucket, len(quotas)),
	}
	start := now()
	for id, q := range quotas {
		if q.TPM <= 0 || q.Burst <= 0 {
			return nil, fmt.Errorf("stub: tenant %q: tpm and burst must be > 0", id)
		}
		l.quotas[id] = q
		l.buckets[id] = &bucket{tokens: float64(q.Burst), last: start}
	}
	return l, nil
}

// Reserve takes n tokens from the tenant's bucket if that many are available.
func (l *Limiter) Reserve(ctx context.Context, tenant string, n int64) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if n < 0 {
		return false, fmt.Errorf("stub: negative reserve %d", n)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	b, _, err := l.refilled(tenant)
	if err != nil {
		return false, err
	}
	if b.tokens < float64(n) {
		return false, nil
	}
	b.tokens -= float64(n)
	return true, nil
}

// Reconcile gives back reserved-actual tokens, or takes more if actual > reserved.
// A refund never fills the bucket past Burst; a charge can leave it negative, and then
// the tenant must wait for refill before the next request is admitted.
func (l *Limiter) Reconcile(ctx context.Context, tenant string, reserved, actual int64) error {
	if reserved < 0 || actual < 0 {
		return fmt.Errorf("stub: negative reconcile (reserved %d, actual %d)", reserved, actual)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	b, q, err := l.refilled(tenant)
	if err != nil {
		return err
	}
	b.tokens = min(float64(q.Burst), b.tokens+float64(reserved-actual))
	return nil
}

// refilled returns the tenant's bucket after adding the tokens earned since the last call.
// Refill is lazy (computed on demand), so there is no background goroutine. Caller holds l.mu.
func (l *Limiter) refilled(tenant string) (*bucket, Quota, error) {
	b, ok := l.buckets[tenant]
	if !ok {
		return nil, Quota{}, fmt.Errorf("%w: %q", ErrUnknownTenant, tenant)
	}
	q := l.quotas[tenant]
	now := l.now()
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = min(float64(q.Burst), b.tokens+elapsed*float64(q.TPM)/60)
		b.last = now
	}
	return b, q, nil
}
