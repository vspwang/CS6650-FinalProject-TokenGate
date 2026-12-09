package redis

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/limitertest"
)

const testTenants = `
tenants:
  acme: {tpm: 60000, max_tokens: 1024}
`

func newClient(addr string) *goredis.Client {
	return goredis.NewClient(&goredis.Options{Addr: addr, ContextTimeoutEnabled: true, MaxRetries: -1})
}

func mustParse(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(testTenants))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestConformance(t *testing.T) {
	limitertest.Run(t, func(t *testing.T, cfg *config.Config, now func() time.Time) limiter.Limiter {
		mr := miniredis.RunT(t)
		// The suite's 100 concurrent reserves must not trip the timeout under -race.
		l, err := New(cfg, newClient(mr.Addr()), WithClock(now), WithTimeout(5*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		return l
	})
}

func TestReserveErrorsWhenRedisDown(t *testing.T) {
	mr := miniredis.RunT(t)
	l, err := New(mustParse(t), newClient(mr.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if ok, err := l.Reserve(context.Background(), "acme", 100); err != nil || !ok {
		t.Fatalf("Reserve with Redis up = %v, %v; want true, nil", ok, err)
	}
	mr.Close()
	if ok, err := l.Reserve(context.Background(), "acme", 100); err == nil || ok {
		t.Fatalf("Reserve with Redis down = %v, %v; want false and an error", ok, err)
	}
	if err := l.Reconcile(context.Background(), "acme", 100, 50); err == nil {
		t.Fatal("Reconcile with Redis down returned nil error")
	}
}

// A Redis that accepts connections but never answers must hit the timeout, reported so that
// errors.Is(err, context.DeadlineExceeded) holds (the gateway's "timeout" reason).
func TestReserveTimesOut(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close() // hold it open, never reply
		}
	}()
	l, err := New(mustParse(t), newClient(ln.Addr().String()), WithTimeout(20*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	start := time.Now()
	_, err = l.Reserve(context.Background(), "acme", 1)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Reserve = %v, want context.DeadlineExceeded", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Reserve took %v, want about 20ms", d)
	}
}

func TestUnknownTenant(t *testing.T) {
	mr := miniredis.RunT(t)
	l, err := New(mustParse(t), newClient(mr.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if _, err := l.Reserve(context.Background(), "nobody", 1); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("Reserve(nobody) = %v, want ErrUnknownTenant", err)
	}
	if err := l.Reconcile(context.Background(), "nobody", 1, 1); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("Reconcile(nobody) = %v, want ErrUnknownTenant", err)
	}
}

// Two limiters on the same Redis (two gateway nodes) share one bucket per tenant.
func TestStateSharedAcrossInstances(t *testing.T) {
	mr := miniredis.RunT(t)
	clk := time.Unix(1_700_000_000, 0)
	now := func() time.Time { return clk }
	cfg := mustParse(t)
	a, _ := New(cfg, newClient(mr.Addr()), WithClock(now))
	b, _ := New(cfg, newClient(mr.Addr()), WithClock(now))
	defer a.Close()
	defer b.Close()
	ctx := context.Background()
	if ok, err := a.Reserve(ctx, "acme", 60000); err != nil || !ok {
		t.Fatalf("a.Reserve(full burst) = %v, %v", ok, err)
	}
	if ok, err := b.Reserve(ctx, "acme", 1); err != nil || ok {
		t.Fatalf("b.Reserve after a drained the bucket = %v, %v; want false", ok, err)
	}
	if got := mr.HGet(KeyPrefix+"acme", "tokens"); got != "0" {
		t.Fatalf("tokens = %q, want 0", got)
	}
}

// fakeTimeout is a net.Error that reports a timeout.
type fakeTimeout struct{}

func (fakeTimeout) Error() string   { return "i/o timeout" }
func (fakeTimeout) Timeout() bool   { return true }
func (fakeTimeout) Temporary() bool { return true }

// The socket deadline can fire just before the context's timer marks it done; that net
// timeout must still be reported as context.DeadlineExceeded (the flake behind this test).
func TestNetTimeoutReportedAsDeadline(t *testing.T) {
	err := wrapErr(context.Background(), "reserve", "acme", &net.OpError{Op: "read", Net: "tcp", Err: fakeTimeout{}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wrapErr(net timeout) = %v, want context.DeadlineExceeded", err)
	}
	if err := wrapErr(context.Background(), "reserve", "acme", errors.New("connection refused")); errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wrapErr(non-timeout) = %v, must not be a deadline", err)
	}
}
