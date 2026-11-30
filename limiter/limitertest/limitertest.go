// Package limitertest is a conformance suite every limiter.Limiter strategy runs from its
// own tests:
//
//	func TestConformance(t *testing.T) { limitertest.Run(t, newForTest) }
//
// The tests are single-instance and exact: with the clock frozen, a strategy must admit
// exactly what the tenant's bucket holds, no more and no less. Expected counts are derived
// from the config, so the YAML below can change without touching the tests.
package limitertest

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
)

// NewFunc builds the limiter under test. now is the suite's fake clock; the strategy must
// use it for all time-dependent behaviour (refill). The factory should fail t on error.
type NewFunc func(t *testing.T, cfg *config.Config, now func() time.Time) limiter.Limiter

// Tenant IDs in testConfig.
const (
	large = "large"
	small = "small"
)

// burst defaults to tpm.
const testConfig = `
tenants:
  large: {tpm: 60000, max_tokens: 1024}
  small: {tpm: 5000, max_tokens: 1024}
`

// Clock is a fake clock the tests advance by hand. Safe for concurrent use.
type Clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *Clock { return &Clock{t: time.Unix(1_700_000_000, 0)} }

// Now returns the current fake time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

// Advance moves the clock forward by d.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// env is one subtest's limiter, clock and config.
type env struct {
	t   *testing.T
	l   limiter.Limiter
	clk *Clock
	cfg *config.Config
}

func parseConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(testConfig))
	if err != nil {
		t.Fatalf("limitertest: parse test config: %v", err)
	}
	return cfg
}

func setup(t *testing.T, newLimiter NewFunc) *env {
	t.Helper()
	cfg := parseConfig(t)
	clk := newClock()
	l := newLimiter(t, cfg, clk.Now)
	if l == nil {
		t.Fatal("limitertest: factory returned nil limiter")
	}
	if c, ok := l.(io.Closer); ok {
		t.Cleanup(func() {
			if err := c.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
	}
	return &env{t: t, l: l, clk: clk, cfg: cfg}
}

func (e *env) tenant(id string) config.Tenant {
	e.t.Helper()
	tn, ok := e.cfg.Tenant(id)
	if !ok {
		e.t.Fatalf("limitertest: tenant %q not in test config", id)
	}
	return tn
}

// reqSize is what one request reserves: the tenant's max_tokens plus prompt headroom.
func reqSize(tn config.Tenant) int64 { return tn.MaxTokens + config.MinPromptTokens }

func (e *env) reserve(tenant string, n int64) bool {
	e.t.Helper()
	ok, err := e.l.Reserve(context.Background(), tenant, n)
	if err != nil {
		e.t.Fatalf("Reserve(%s, %d): %v", tenant, n, err)
	}
	return ok
}

func (e *env) mustReserve(tenant string, n int64, want bool) {
	e.t.Helper()
	if got := e.reserve(tenant, n); got != want {
		e.t.Fatalf("Reserve(%s, %d) = %v, want %v", tenant, n, got, want)
	}
}

func (e *env) mustReconcile(tenant string, reserved, actual int64) {
	e.t.Helper()
	if err := e.l.Reconcile(context.Background(), tenant, reserved, actual); err != nil {
		e.t.Fatalf("Reconcile(%s, %d, %d): %v", tenant, reserved, actual, err)
	}
}

// fill reserves whole requests until the tenant's budget is spent, checks the count is
// exactly burst/req, and returns the leftover balance (burst % req).
func (e *env) fill(tn config.Tenant) int64 {
	e.t.Helper()
	req := reqSize(tn)
	want := tn.Burst / req
	for i := range want {
		if !e.reserve(tn.ID, req) {
			e.t.Fatalf("%s: request %d of %d rejected (burst %d, req %d)", tn.ID, i+1, want, tn.Burst, req)
		}
	}
	e.mustReserve(tn.ID, req, false)
	return tn.Burst - want*req
}

// drain spends the tenant's whole bucket so its balance is exactly 0.
func (e *env) drain(tn config.Tenant) {
	e.t.Helper()
	if rem := e.fill(tn); rem > 0 {
		e.mustReserve(tn.ID, rem, true)
	}
	e.mustReserve(tn.ID, 1, false)
}

// assertBalance checks that the tenant's bucket holds exactly want tokens (want > 0) by
// probing: want+1 is rejected, then want is admitted. It leaves the bucket at 0.
//
// This is the only place the suite reserves an arbitrary amount to observe the balance.
// If a strategy only admits whole requests, relax it here.
func (e *env) assertBalance(tenant string, want int64) {
	e.t.Helper()
	if want <= 0 {
		e.t.Fatalf("limitertest: assertBalance(%s, %d): want must be > 0", tenant, want)
	}
	if e.reserve(tenant, want+1) {
		e.t.Fatalf("%s: balance > %d (Reserve(%d) admitted)", tenant, want, want+1)
	}
	if !e.reserve(tenant, want) {
		e.t.Fatalf("%s: balance < %d (Reserve(%d) rejected)", tenant, want, want)
	}
}

// Run runs the conformance suite against limiters built by newLimiter. Every subtest gets
// a fresh limiter and clock.
func Run(t *testing.T, newLimiter NewFunc) {
	tests := []struct {
		name string
		fn   func(e *env, tn config.Tenant)
	}{
		{"FillsToBudget", testFillsToBudget},
		{"RefundsUnused", testRefundsUnused},
		{"ConcurrentNeverOvershoots", testConcurrentNeverOvershoots},
		{"RefillsAfterMinute", testRefillsAfterMinute},
		{"OverrunChargesDebt", testOverrunChargesDebt},
		{"ManyRefundedReservations", testManyRefundedReservations},
		{"OverBurstAlwaysRejected", testOverBurstAlwaysRejected},
	}
	for _, id := range []string{large, small} {
		t.Run(id, func(t *testing.T) {
			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					e := setup(t, newLimiter)
					tc.fn(e, e.tenant(id))
				})
			}
		})
	}
	t.Run("TenantsIsolated", func(t *testing.T) {
		for _, pair := range [][2]string{{large, small}, {small, large}} {
			t.Run(pair[0]+"Full", func(t *testing.T) {
				e := setup(t, newLimiter)
				e.drain(e.tenant(pair[0]))
				other := e.tenant(pair[1])
				e.assertBalance(other.ID, other.Burst)
			})
		}
	})
}

// 1. Exactly burst/req requests fit; the leftover is exactly burst % req.
func testFillsToBudget(e *env, tn config.Tenant) {
	rem := e.fill(tn)
	if rem > 0 {
		e.assertBalance(tn.ID, rem)
	}
}

// 2. Reconcile with actual far below reserved gives the difference back.
func testRefundsUnused(e *env, tn config.Tenant) {
	req := reqSize(tn)
	rem := e.fill(tn)
	actual := req / 10
	e.mustReconcile(tn.ID, req, actual)
	e.assertBalance(tn.ID, rem+req-actual)
}

// 3. 100 concurrent Reserves on a frozen clock admit exactly burst/req.
func testConcurrentNeverOvershoots(e *env, tn config.Tenant) {
	req := reqSize(tn)
	const goroutines = 100
	if want := tn.Burst / req; want >= goroutines {
		e.t.Fatalf("limitertest: %d goroutines cannot exhaust %s (fits %d)", goroutines, tn.ID, want)
	}
	var admitted atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range goroutines {
		wg.Go(func() {
			<-start
			ok, err := e.l.Reserve(context.Background(), tn.ID, req)
			if err != nil {
				e.t.Errorf("Reserve(%s, %d): %v", tn.ID, req, err)
				return
			}
			if ok {
				admitted.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()
	if e.t.Failed() {
		return
	}
	if got, want := admitted.Load(), tn.Burst/req; got != want {
		e.t.Fatalf("%s: admitted %d of %d concurrent requests, want exactly %d", tn.ID, got, goroutines, want)
	}
	if rem := tn.Burst % req; rem > 0 {
		e.assertBalance(tn.ID, rem)
	}
}

// 4. An empty bucket refills by tpm (capped at burst) after one minute.
func testRefillsAfterMinute(e *env, tn config.Tenant) {
	e.drain(tn)
	e.clk.Advance(time.Minute)
	e.assertBalance(tn.ID, min(tn.Burst, tn.TPM))
}

// 5. actual > reserved charges the extra; the debt blocks Reserve until refill repays it.
func testOverrunChargesDebt(e *env, tn config.Tenant) {
	req := reqSize(tn)
	e.drain(tn)
	e.mustReconcile(tn.ID, req, 2*req) // balance now -req
	e.mustReserve(tn.ID, 1, false)
	e.clk.Advance(time.Minute)
	e.assertBalance(tn.ID, min(tn.Burst, tn.TPM-req))
}

// 6. Many sequential reserve/reconcile pairs, each mostly refunded, end at the right balance.
func testManyRefundedReservations(e *env, tn config.Tenant) {
	req := reqSize(tn)
	const actual = 100
	n := (tn.Burst - req) / actual // every reserve still has req available
	if n < 10 {
		e.t.Fatalf("limitertest: only %d iterations for %s; config too small", n, tn.ID)
	}
	for i := range n {
		if !e.reserve(tn.ID, req) {
			e.t.Fatalf("%s: reserve %d of %d rejected; balance should be %d", tn.ID, i+1, n, tn.Burst-i*actual)
		}
		e.mustReconcile(tn.ID, req, actual)
	}
	e.assertBalance(tn.ID, tn.Burst-n*actual)
}

// 7. A request larger than burst can never be admitted.
func testOverBurstAlwaysRejected(e *env, tn config.Tenant) {
	e.mustReserve(tn.ID, tn.Burst+1, false)
	e.mustReserve(tn.ID, 2*tn.Burst, false)
	e.mustReconcile(tn.ID, tn.Burst, 0) // refund into a full bucket must not raise it past burst
	e.mustReserve(tn.ID, tn.Burst+1, false)
	e.clk.Advance(time.Hour)
	e.mustReserve(tn.ID, tn.Burst+1, false)
	e.assertBalance(tn.ID, tn.Burst) // rejections took nothing
}
