package sync

import (
	"context"
	"errors"
	"strconv"
	gosync "sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	goredis "github.com/redis/go-redis/v9"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/limitertest"
	redislimiter "github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/redis"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/metrics"
)

func newClient(addr string) *goredis.Client {
	return goredis.NewClient(&goredis.Options{Addr: addr, ContextTimeoutEnabled: true, MaxRetries: -1, DialerRetries: 1})
}

func parse(t *testing.T, yaml string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// fakeClock is a settable clock shared by several limiters.
type fakeClock struct {
	mu gosync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// newManual builds a limiter with no sync loop: the test calls Sync.
func newManual(t *testing.T, cfg *config.Config, addr string, now func() time.Time, n int) *Limiter {
	t.Helper()
	l, err := New(cfg, newClient(addr), WithClock(now), WithSyncInterval(0), WithClusterSize(n))
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func mustSync(t *testing.T, l *Limiter) {
	t.Helper()
	if err := l.Sync(context.Background()); err != nil {
		t.Fatalf("Sync: %v", err)
	}
}

func mustReserve(t *testing.T, l limiter.Limiter, tenant string, n int64, want bool) {
	t.Helper()
	ok, err := l.Reserve(context.Background(), tenant, n)
	if err != nil {
		t.Fatalf("Reserve(%s, %d): %v", tenant, n, err)
	}
	if ok != want {
		t.Fatalf("Reserve(%s, %d) = %v, want %v", tenant, n, ok, want)
	}
}

// N = 1 without syncs: the local bucket alone must be exact.
func TestConformanceLocal(t *testing.T) {
	limitertest.Run(t, func(t *testing.T, cfg *config.Config, now func() time.Time) limiter.Limiter {
		return newManual(t, cfg, miniredis.RunT(t).Addr(), now, 1)
	})
}

// syncEveryCall syncs after every Reserve and Reconcile, so the suite also checks that a
// sync with N = 1 hands back exactly the balance the local bucket had.
type syncEveryCall struct{ *Limiter }

func (s syncEveryCall) Reserve(ctx context.Context, tenant string, n int64) (bool, error) {
	ok, err := s.Limiter.Reserve(ctx, tenant, n)
	if err == nil {
		err = s.Sync(ctx)
	}
	return ok, err
}

func (s syncEveryCall) Reconcile(ctx context.Context, tenant string, reserved, actual int64) error {
	if err := s.Limiter.Reconcile(ctx, tenant, reserved, actual); err != nil {
		return err
	}
	return s.Sync(ctx)
}

func TestConformanceSyncEveryCall(t *testing.T) {
	limitertest.Run(t, func(t *testing.T, cfg *config.Config, now func() time.Time) limiter.Limiter {
		return syncEveryCall{newManual(t, cfg, miniredis.RunT(t).Addr(), now, 1)}
	})
}

// Two nodes share one Redis bucket: after a sync, each sees the other's usage.
func TestNodesShareGlobalBalance(t *testing.T) {
	cfg := parse(t, "tenants:\n  t: {tpm: 60000, max_tokens: 1024}\n")
	mr := miniredis.RunT(t)
	clk := newFakeClock()
	a := newManual(t, cfg, mr.Addr(), clk.Now, 2)
	b := newManual(t, cfg, mr.Addr(), clk.Now, 2)
	defer a.Close()
	defer b.Close()

	mustReserve(t, a, "t", 30000, true) // a's whole share (60000 / 2)
	mustReserve(t, a, "t", 1, false)
	mustSync(t, a) // global: 30000 left
	mustSync(t, b) // b's share: 30000 / 2
	mustReserve(t, b, "t", 15000, true)
	mustReserve(t, b, "t", 1, false)
	if got := mr.HGet(redislimiter.KeyPrefix+"t", "tokens"); got != "30000" {
		t.Fatalf("global tokens = %q, want 30000 (b has not synced its usage yet)", got)
	}
	mustSync(t, b)
	if got := mr.HGet(redislimiter.KeyPrefix+"t", "tokens"); got != "15000" {
		t.Fatalf("global tokens = %q, want 15000", got)
	}
}

// Usage between the snapshot and the reply of a sync is not lost.
func TestUsageDuringSyncIsKept(t *testing.T) {
	cfg := parse(t, "tenants:\n  t: {tpm: 60000, max_tokens: 1024}\n")
	mr := miniredis.RunT(t)
	clk := newFakeClock()
	l := newManual(t, cfg, mr.Addr(), clk.Now, 1)
	defer l.Close()
	var wg gosync.WaitGroup
	for range 50 {
		wg.Go(func() { _, _ = l.Reserve(context.Background(), "t", 100) })
		wg.Go(func() { _ = l.Sync(context.Background()) })
	}
	wg.Wait()
	mustSync(t, l)
	if got := mr.HGet(redislimiter.KeyPrefix+"t", "tokens"); got != "55000" {
		t.Fatalf("global tokens = %q, want 55000 after 50 x 100", got)
	}
	mustReserve(t, l, "t", 55001, false)
	mustReserve(t, l, "t", 55000, true)
}

// #75: with N = 5, tenant-small's share (2000/5 = 400) is below one request, and real
// requests (~807 tokens) are bigger than max_tokens + MinPromptTokens (774). The floor
// admits one request of any size per node per sync while the global balance has room.
func TestShareFloorAdmitsOneRequest(t *testing.T) {
	cfg := parse(t, "tenants:\n  small: {tpm: 2000, max_tokens: 512}\n")
	mr := miniredis.RunT(t)
	clk := newFakeClock()
	const req = 512 + config.MinPromptTokens + 33 // 807, a real tenant-small request
	ls := make([]*Limiter, 5)
	for i := range ls {
		ls[i] = newManual(t, cfg, mr.Addr(), clk.Now, 5)
		defer ls[i].Close()
	}
	for i, l := range ls {
		mustSync(t, l)
		// Global 2000 -> 1193 -> 386: two requests fit, the third does not.
		mustReserve(t, l, "small", req, i < 2)
		if i < 2 {
			mustReserve(t, l, "small", 1, false) // one request per sync, and the share is spent
		}
		mustSync(t, l)
	}
	// Quota remains again once refill covers a request: 386 + 421 = 807 after 12.63 s.
	clk.Advance(12630 * time.Millisecond)
	mustSync(t, ls[0])
	mustReserve(t, ls[0], "small", req, true)
	mustSync(t, ls[0]) // push it
	mustSync(t, ls[1])
	mustReserve(t, ls[1], "small", req, false) // ls[0]'s request used it up
}

// #75 in fallback: the fixed share (400) cannot fit a request, but a full bucket admits one.
func TestFallbackFloorAdmitsOneRequest(t *testing.T) {
	cfg := parse(t, "tenants:\n  small: {tpm: 2000, max_tokens: 512}\n")
	mr := miniredis.RunT(t)
	clk := newFakeClock()
	l := newManual(t, cfg, mr.Addr(), clk.Now, 5)
	defer l.Close()
	mr.Close()
	if err := l.Sync(context.Background()); err == nil || !l.Fallback("small") {
		t.Fatalf("Sync with Redis down = %v, fallback %v; want an error and fallback", err, l.Fallback("small"))
	}
	const req = 807
	mustReserve(t, l, "small", 2001, false) // more than burst never fits
	mustReserve(t, l, "small", req, true)   // full fixed share: one request
	mustReserve(t, l, "small", 1, false)    // 400 - 807 < 0
	// Back to full (400) after refilling 807 tokens at tpm/N = 400/min: 2m01.05s.
	clk.Advance(2*time.Minute + time.Second)
	mustReserve(t, l, "small", req, false)
	clk.Advance(100 * time.Millisecond)
	mustReserve(t, l, "small", req, true)
}

// #17: overshoot grows with Δ but stays bounded. N nodes on one Redis, a fake clock, every
// node asking for one request every 20 ms (far above the quota) for 30 s. Admitted tokens
// are compared at every step with what one exact bucket could have admitted (burst + tpm·t).
//
// Where the overshoot comes from: nodes sync one after another, so a node's share is
// computed from a balance that does not yet include the other nodes' usage since their last
// push. Each node holds at most cap = max(burst/N, req) tokens, so that stale usage, plus
// the share floor, is at most (N-1)·cap; local refill adds up to tpm·Δ. The pushed usage
// leaves the shared bucket in debt, which refill repays, so the excess does not accumulate.
func TestOvershootBoundedVsDelta(t *testing.T) {
	const (
		nodes = 5
		step  = 20 * time.Millisecond
		span  = 30 * time.Second
	)
	tenants := []struct {
		name, yaml string
		tpm, burst int64
		req        int64
	}{
		{"large", "tenants:\n  x: {tpm: 60000, max_tokens: 1024}\n", 60000, 60000, 1024 + config.MinPromptTokens},
		{"small", "tenants:\n  x: {tpm: 2000, max_tokens: 512}\n", 2000, 2000, 512 + config.MinPromptTokens},
	}
	deltas := []time.Duration{20 * time.Millisecond, 100 * time.Millisecond, time.Second, 5 * time.Second}
	for _, tn := range tenants {
		worstByDelta := make([]int64, len(deltas))
		for di, delta := range deltas {
			t.Run(tn.name+"/"+delta.String(), func(t *testing.T) {
				cfg := parse(t, tn.yaml)
				mr := miniredis.RunT(t)
				clk := newFakeClock()
				ls := make([]*Limiter, nodes)
				for i := range ls {
					ls[i] = newManual(t, cfg, mr.Addr(), clk.Now, nodes)
					defer ls[i].Close()
				}
				var admitted, worst int64
				for elapsed := time.Duration(0); elapsed < span; elapsed += step {
					if elapsed%delta == 0 {
						for _, l := range ls {
							mustSync(t, l)
						}
					}
					for _, l := range ls {
						if ok, _ := l.Reserve(context.Background(), "x", tn.req); ok {
							admitted += tn.req
						}
					}
					allowed := tn.burst + int64(float64(tn.tpm)*elapsed.Minutes())
					worst = max(worst, admitted-allowed)
					clk.Advance(step)
				}
				allowed := tn.burst + int64(float64(tn.tpm)*span.Minutes())
				capacity := max(tn.burst/nodes, tn.req)
				bound := (nodes-1)*capacity + int64(float64(tn.tpm)*delta.Minutes())
				worstByDelta[di] = worst
				t.Logf("Δ=%v: worst overshoot %d tokens (bound %d), admitted %d of %d allowed (%.0f%%)",
					delta, worst, bound, admitted, allowed, 100*float64(admitted)/float64(allowed))
				if worst > bound {
					t.Fatalf("overshoot %d > bound %d", worst, bound)
				}
				if admitted == 0 {
					t.Fatal("nothing admitted")
				}
			})
		}
		// For the large tenant the share floor never applies, so all of its overshoot comes
		// from stale shares, which a longer Δ makes worse.
		if tn.name == "large" && worstByDelta[0] >= worstByDelta[len(deltas)-1] {
			t.Errorf("large: overshoot at Δ=%v (%d) not below Δ=%v (%d)",
				deltas[0], worstByDelta[0], deltas[len(deltas)-1], worstByDelta[len(deltas)-1])
		}
	}
}

// #18: Redis goes down, the tenant falls back to a fixed share (burst/N capacity, tpm/N
// refill) without Reserve ever failing, and recovers when Redis is back.
func TestFallbackAndRecovery(t *testing.T) {
	cfg := parse(t, "tenants:\n  t: {tpm: 60000, max_tokens: 1024}\n")
	mr := miniredis.RunT(t)
	clk := newFakeClock()
	l := newManual(t, cfg, mr.Addr(), clk.Now, 2)
	defer l.Close()

	mustSync(t, l)
	if l.Fallback("t") || testutil.ToFloat64(metrics.FallbackActive) != 0 {
		t.Fatal("fallback active with Redis up")
	}
	mustReserve(t, l, "t", 10000, true) // pending usage that must reach Redis later

	mr.Close()
	if err := l.Sync(context.Background()); err == nil {
		t.Fatal("Sync with Redis down returned nil")
	}
	if !l.Fallback("t") || testutil.ToFloat64(metrics.FallbackActive) != 1 {
		t.Fatal("fallback not active after a failed sync")
	}
	// Fixed share: capacity 30000, of which 10000 is already spent.
	mustReserve(t, l, "t", 20001, false)
	mustReserve(t, l, "t", 20000, true)
	mustReserve(t, l, "t", 1, false)
	clk.Advance(time.Minute)             // refill tpm/N = 30000, capped at 30000
	mustReserve(t, l, "t", 60001, false) // more than burst
	mustReserve(t, l, "t", 30001, true)  // too big for the share, but the bucket is full
	mustReserve(t, l, "t", 1, false)
	if err := l.Reconcile(context.Background(), "t", 30001, 30001); err != nil {
		t.Fatalf("Reconcile in fallback: %v", err)
	}
	if _, err := l.Reserve(context.Background(), "nobody", 1); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("Reserve(unknown) in fallback = %v, want ErrUnknownTenant", err)
	}

	if err := mr.Restart(); err != nil {
		t.Fatal(err)
	}
	before := testutil.ToFloat64(metrics.SyncLastSuccess)
	mustSync(t, l)
	if l.Fallback("t") || testutil.ToFloat64(metrics.FallbackActive) != 0 {
		t.Fatal("fallback still active after Redis came back")
	}
	if testutil.ToFloat64(metrics.SyncLastSuccess) < before {
		t.Fatal("sync last-success timestamp not updated")
	}
	// Redis got everything: 10000 from before the outage plus 50001 spent on the fixed share
	// (the reconcile was net zero), against a bucket a minute of refill kept at 60000. That
	// push stops at 0 rather than going 1 into debt.
	if got := mr.HGet(redislimiter.KeyPrefix+"t", "tokens"); got != "0" {
		t.Fatalf("global tokens = %q, want 0", got)
	}
	mustReserve(t, l, "t", 1, false) // share 0 / 2
}

// Usage on the fixed share is pushed by the first sync after Redis returns, but never takes
// the shared bucket below 0: the fixed share already kept the tenant within quota, while the
// shared bucket stopped refilling at burst during the outage. Before, a 3-minute outage left
// the tenant 180000 tokens (3 minutes) in debt, refused while it still had quota.
func TestFallbackUsagePushedOnRecovery(t *testing.T) {
	for _, tc := range []struct {
		name  string
		empty bool // Redis restarted without its data: the bucket starts full
	}{{"state-kept", false}, {"restart-empty", true}} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := parse(t, "tenants:\n  t: {tpm: 60000, max_tokens: 1024}\n")
			mr := miniredis.RunT(t)
			clk := newFakeClock()
			a := newManual(t, cfg, mr.Addr(), clk.Now, 2)
			b := newManual(t, cfg, mr.Addr(), clk.Now, 2)
			defer a.Close()
			defer b.Close()
			mustSync(t, a)
			mustSync(t, b)
			nodes := []*Limiter{a, b}

			mr.Close()
			for _, l := range nodes {
				if err := l.Sync(context.Background()); err == nil || !l.Fallback("t") {
					t.Fatalf("Sync with Redis down = %v, fallback %v; want an error and fallback", err, l.Fallback("t"))
				}
			}
			// A 3-minute outage: each node spends its whole fixed share (30000) and every
			// minute's refill (tpm/N = 30000), with one partly refunded request: 120000 each,
			// exactly the 60000 + 3·60000 the tenant was allowed.
			for _, l := range nodes {
				mustReserve(t, l, "t", 30000, true)
				if err := l.Reconcile(context.Background(), "t", 30000, 29000); err != nil {
					t.Fatal(err)
				}
				mustReserve(t, l, "t", 1000, true)
				mustReserve(t, l, "t", 1, false)
			}
			for range 3 {
				clk.Advance(time.Minute)
				for _, l := range nodes {
					mustReserve(t, l, "t", 30000, true)
				}
			}

			if err := mr.Restart(); err != nil {
				t.Fatal(err)
			}
			if tc.empty {
				mr.FlushAll()
			} else if !mr.Exists(redislimiter.KeyPrefix + "t") {
				t.Fatal("bucket lost across the restart")
			}
			// Each node pushes its 120000 against a bucket at burst (60000). The first push
			// stops at 0 and the second leaves it there.
			for _, l := range nodes {
				mustSync(t, l)
				if got := mr.HGet(redislimiter.KeyPrefix+"t", "tokens"); got != "0" {
					t.Fatalf("global tokens after the outage push = %q, want 0", got)
				}
			}
			if a.Fallback("t") || b.Fallback("t") || testutil.ToFloat64(metrics.FallbackActive) != 0 {
				t.Fatal("fallback still active after Redis came back")
			}
			const req = 1024 + config.MinPromptTokens // 1286
			mustReserve(t, a, "t", req, false)

			// Admitted again once refill covers one request (1286 tokens at 1000/s).
			clk.Advance(1286 * time.Millisecond)
			for _, l := range nodes {
				mustSync(t, l)
				mustReserve(t, l, "t", req, true) // both nodes saw 1286: the floor's overshoot
			}
			// Normal-mode pushes may still go negative.
			for _, l := range nodes {
				mustSync(t, l)
			}
			if got := mr.HGet(redislimiter.KeyPrefix+"t", "tokens"); got != "-1286" {
				t.Fatalf("global tokens after normal pushes = %q, want -1286", got)
			}
		})
	}
}

// Reserve never returns an error because Redis is unreachable, even before the first sync.
func TestReserveWithoutRedis(t *testing.T) {
	cfg := parse(t, "tenants:\n  t: {tpm: 60000, max_tokens: 1024}\n")
	mr := miniredis.RunT(t)
	addr := mr.Addr()
	mr.Close()
	l, err := New(cfg, newClient(addr), WithSyncInterval(5*time.Millisecond), WithClusterSize(3))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for range 20 {
		if _, err := l.Reserve(context.Background(), "t", 1000); err != nil {
			t.Fatalf("Reserve with Redis down: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
}

// The background loop pushes usage every Δ, and Close stops it after a final push.
func TestLoopSyncsAndCloseStops(t *testing.T) {
	cfg := parse(t, "tenants:\n  t: {tpm: 60000, max_tokens: 1024}\n")
	mr := miniredis.RunT(t)
	l, err := New(cfg, newClient(mr.Addr()), WithSyncInterval(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	mustReserve(t, l, "t", 1000, true)
	deadline := time.Now().Add(2 * time.Second)
	for !mr.Exists(redislimiter.KeyPrefix + "t") {
		if time.Now().After(deadline) {
			t.Fatal("sync loop never pushed to Redis")
		}
		time.Sleep(5 * time.Millisecond)
	}
	mustReserve(t, l, "t", 2000, true)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	// The final push carried the usage the loop had not synced yet (refill is real time,
	// so allow a little).
	tokens, err := strconv.ParseFloat(mr.HGet(redislimiter.KeyPrefix+"t", "tokens"), 64)
	// 60000 - 3000 plus real-time refill (1000/s, the test takes well under a second). A lost
	// final push would leave about 59000.
	if err != nil || tokens < 56500 || tokens >= 58000 {
		t.Fatalf("global tokens = %v (%v), want 60000 - 3000 plus a little real-time refill", tokens, err)
	}
}
