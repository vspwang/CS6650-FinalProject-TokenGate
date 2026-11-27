package stub

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is a clock the test moves by hand, so refill math is exact.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

// newTest returns a limiter with one tenant "t": 600 tpm (10 tokens/s), burst 100.
func newTest(t *testing.T) (*Limiter, *fakeClock) {
	t.Helper()
	clk := &fakeClock{t: time.Unix(0, 0)}
	l, err := newWithClock(map[string]Quota{"t": {TPM: 600, Burst: 100}}, clk.now)
	if err != nil {
		t.Fatal(err)
	}
	return l, clk
}

// mustReserve fails the test unless Reserve(n) returns want.
func mustReserve(t *testing.T, l *Limiter, n int64, want bool) {
	t.Helper()
	got, err := l.Reserve(context.Background(), "t", n)
	if err != nil {
		t.Fatalf("Reserve(%d): %v", n, err)
	}
	if got != want {
		t.Fatalf("Reserve(%d) = %v, want %v", n, got, want)
	}
}

func mustReconcile(t *testing.T, l *Limiter, reserved, actual int64) {
	t.Helper()
	if err := l.Reconcile(context.Background(), "t", reserved, actual); err != nil {
		t.Fatalf("Reconcile(%d, %d): %v", reserved, actual, err)
	}
}

func TestRefill(t *testing.T) {
	l, clk := newTest(t)
	mustReserve(t, l, 100, true) // starts full
	mustReserve(t, l, 1, false)  // empty

	clk.advance(time.Second) // +10
	mustReserve(t, l, 11, false)
	mustReserve(t, l, 10, true)
	mustReserve(t, l, 1, false)

	clk.advance(time.Hour) // refill stops at burst
	mustReserve(t, l, 101, false)
	mustReserve(t, l, 100, true)
}

func TestReconcileRefund(t *testing.T) {
	l, _ := newTest(t)
	mustReserve(t, l, 100, true)
	mustReconcile(t, l, 100, 30) // 70 back
	mustReserve(t, l, 71, false)
	mustReserve(t, l, 70, true)
}

func TestReconcileRefundCappedAtBurst(t *testing.T) {
	l, _ := newTest(t)
	mustReconcile(t, l, 50, 0) // bucket already full
	mustReserve(t, l, 101, false)
	mustReserve(t, l, 100, true)
}

func TestReconcileChargeAndDebt(t *testing.T) {
	l, clk := newTest(t)
	mustReconcile(t, l, 10, 60) // used 50 more than reserved: 100 -> 50
	mustReserve(t, l, 51, false)
	mustReserve(t, l, 50, true) // 0
	mustReconcile(t, l, 0, 20)  // -20: in debt

	clk.advance(2 * time.Second) // +20 -> 0
	mustReserve(t, l, 1, false)
	clk.advance(time.Second) // +10
	mustReserve(t, l, 10, true)
}

// Many goroutines race for one bucket: exactly Burst single-token reserves may succeed.
// The clock does not move, so there is no refill. Run with -race.
func TestConcurrentReserveNeverOvershoots(t *testing.T) {
	l, _ := newTest(t)
	var admitted atomic.Int64
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 { // 5000 attempts in total
				ok, err := l.Reserve(context.Background(), "t", 1)
				if err != nil {
					t.Error(err)
					return
				}
				if ok {
					admitted.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if got := admitted.Load(); got != 100 {
		t.Fatalf("admitted %d, want exactly 100 (burst)", got)
	}
}

func TestTenantsAreIsolated(t *testing.T) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	l, err := newWithClock(map[string]Quota{
		"a": {TPM: 60, Burst: 10},
		"b": {TPM: 60, Burst: 10},
	}, clk.now)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if ok, _ := l.Reserve(ctx, "a", 10); !ok {
		t.Fatal("a: first reserve rejected")
	}
	if ok, _ := l.Reserve(ctx, "b", 10); !ok {
		t.Fatal("b rejected after a emptied its own bucket")
	}
}

func TestErrors(t *testing.T) {
	l, _ := newTest(t)
	ctx := context.Background()
	if _, err := l.Reserve(ctx, "nope", 1); !errors.Is(err, ErrUnknownTenant) {
		t.Errorf("Reserve unknown tenant: err = %v, want ErrUnknownTenant", err)
	}
	if err := l.Reconcile(ctx, "nope", 1, 1); !errors.Is(err, ErrUnknownTenant) {
		t.Errorf("Reconcile unknown tenant: err = %v, want ErrUnknownTenant", err)
	}
	if _, err := l.Reserve(ctx, "t", -1); err == nil {
		t.Error("Reserve(-1): want error")
	}
	if err := l.Reconcile(ctx, "t", -1, 0); err == nil {
		t.Error("Reconcile(-1, 0): want error")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := l.Reserve(cancelled, "t", 1); !errors.Is(err, context.Canceled) {
		t.Errorf("Reserve with cancelled ctx: err = %v, want context.Canceled", err)
	}
	if _, err := New(map[string]Quota{"x": {TPM: 0, Burst: 10}}); err == nil {
		t.Error("New with tpm 0: want error")
	}
}
