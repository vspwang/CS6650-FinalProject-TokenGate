package gossip

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/mlnet"
)

type fakeTransport struct {
	name    string
	inbox   chan []byte
	changed chan struct{}
	mu      sync.Mutex
	sent    int
}

func newFake(name string) *fakeTransport {
	return &fakeTransport{name: name, inbox: make(chan []byte, 8), changed: make(chan struct{}, 1)}
}

func (f *fakeTransport) Name() string             { return f.name }
func (f *fakeTransport) Inbox() <-chan []byte     { return f.inbox }
func (f *fakeTransport) Changed() <-chan struct{} { return f.changed }
func (f *fakeTransport) Alive() []string          { return nil }
func (f *fakeTransport) Send(string, []byte) error {
	f.mu.Lock()
	f.sent++
	f.mu.Unlock()
	return mlnet.ErrUnknownPeer
}

func draftTenants() []core.Tenant {
	return []core.Tenant{
		{ID: "tenant-large", TPM: 60000, Burst: 60000},
		{ID: "tenant-medium", TPM: 20000},
		{ID: "tenant-small", TPM: 5000},
		{ID: "tenant-tiny", TPM: 1000, MaxTokens: 256},
	}
}

func names(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "gw-" + string(rune('1'+i))
	}
	return out
}

func nonHolder(t *testing.T, tenant string, n int) string {
	t.Helper()
	plans, err := core.PlanTenants(core.Config{Self: "gw-1", Nodes: names(n), Tenants: draftTenants()})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range plans {
		if p.ID == tenant {
			return p.Ranked[n-1]
		}
	}
	t.Fatalf("no tenant %s", tenant)
	return ""
}

func TestNewChecksTheNameAndPicksARandomEpoch(t *testing.T) {
	cfg := core.Config{Self: "gw-1", Nodes: names(5), Tenants: draftTenants()}
	if _, err := NewNode(Options{Core: cfg, Transport: newFake("gw-2")}); !errors.Is(err, ErrNameMismatch) {
		t.Fatalf("a transport with another name was accepted: %v", err)
	}
	a, err := NewNode(Options{Core: cfg, Transport: newFake("gw-1")})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewNode(Options{Core: cfg, Transport: newFake("gw-1")})
	if a.core.Epoch() == 0 || a.core.Epoch() == b.core.Epoch() {
		t.Fatalf("epochs %d and %d: want random, nonzero and different per boot", a.core.Epoch(), b.core.Epoch())
	}
	if _, err := a.Reserve(context.Background(), "tenant-tiny", 1); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("reserve before Start: %v", err)
	}
}

func TestTimerEndsAFetchWithNoPeers(t *testing.T) {
	self := nonHolder(t, "tenant-tiny", 5)
	f := newFake(self)
	n, err := NewNode(Options{Core: core.Config{Self: self, Nodes: names(5), Tenants: draftTenants()}, Transport: f})
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	defer n.Close()
	start := time.Now()
	d, err := n.Reserve(context.Background(), "tenant-tiny", core.Tokens(300))
	took := time.Since(start)
	if err != nil || d.Allowed || d.Reason != core.ReasonFetchTimeout {
		t.Fatalf("got %+v %v, want fetch_timeout", d, err)
	}
	if took < core.DefaultAttemptTimeout || took > time.Second {
		t.Fatalf("decided after %v; the 5 ms attempt timer should end it", took)
	}
	st, _ := n.Stats(context.Background())
	if st.SendErrors == 0 || st.Pending != 0 {
		t.Fatalf("stats %+v", st)
	}
	t.Logf("RESULT timer_fetch_timeout took=%v", took.Round(100*time.Microsecond))
}

func TestReserveHonorsTheContextAndClose(t *testing.T) {
	self := nonHolder(t, "tenant-tiny", 5)
	n, _ := NewNode(Options{Core: core.Config{Self: self, Nodes: names(5), Tenants: draftTenants(), FetchDeadline: 10 * time.Second, AttemptTimeout: 10 * time.Second}, Transport: newFake(self)})
	n.Start()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := n.Reserve(ctx, "tenant-tiny", core.Tokens(300)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a long fetch must give way to the context: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := n.Reserve(context.Background(), "tenant-tiny", core.Tokens(300))
		done <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, err := n.Stats(context.Background())
		if err == nil && st.Pending == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the second reserve never became pending: %+v %v", st, err)
		}
		time.Sleep(time.Millisecond)
	}
	n.Close()
	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("pending reserve after Close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("a pending reserve hung after Close")
	}
}

func TestLocalAdmitAndReconcileOnOneNode(t *testing.T) {
	var clock atomic.Int64
	clock.Store(int64(time.Minute))
	n, err := NewNode(Options{Core: core.Config{Self: "gw-1", Nodes: []string{"gw-1"}, Tenants: draftTenants()}, Transport: newFake("gw-1"),
		Now: func() time.Duration { return time.Duration(clock.Load()) }})
	if err != nil {
		t.Fatal(err)
	}
	clock.Store(int64(2 * time.Minute))
	n.Start()
	defer n.Close()
	d, err := n.Reserve(context.Background(), "tenant-tiny", core.Tokens(518))
	if err != nil || !d.Allowed || d.Reason != core.ReasonLocal {
		t.Fatalf("got %+v %v", d, err)
	}
	s, err := n.Reconcile(context.Background(), "tenant-tiny", core.Tokens(518), core.Tokens(300))
	if err != nil || !s.Local || s.Applied != core.Tokens(218) {
		t.Fatalf("reconcile %+v %v", s, err)
	}
	if _, err := n.Reserve(context.Background(), "tenant-tiny", 0); !errors.Is(err, core.ErrZeroAmount) {
		t.Fatalf("zero reserve: %v", err)
	}
}

type stuckTransport struct {
	*fakeTransport
	block chan struct{}
}

func (s *stuckTransport) Send(string, []byte) error {
	<-s.block
	return nil
}

func TestABlockedTransportNeverStallsTheLoop(t *testing.T) {
	self := nonHolder(t, "tenant-tiny", 5)
	st := &stuckTransport{fakeTransport: newFake(self), block: make(chan struct{})}
	defer close(st.block)
	n, err := NewNode(Options{Core: core.Config{Self: self, Nodes: names(5), Tenants: draftTenants()}, Transport: st, OutboxSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	defer n.Close()
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		d, err := n.Reserve(ctx, "tenant-tiny", core.Tokens(300))
		cancel()
		if err != nil || d.Reason != core.ReasonFetchTimeout {
			t.Fatalf("request %d with a stuck transport: %+v %v; the loop must keep deciding", i, d, err)
		}
	}
	stats, err := n.Stats(context.Background())
	if err != nil || stats.OutboxDropped == 0 {
		t.Fatalf("a full outbox must drop and count: %+v %v", stats, err)
	}
}

func TestLifecycleIsSafeUnderConcurrentCalls(t *testing.T) {
	self := nonHolder(t, "tenant-tiny", 5)
	never, _ := NewNode(Options{Core: core.Config{Self: self, Nodes: names(5), Tenants: draftTenants()}, Transport: newFake(self)})
	never.Close()
	n, _ := NewNode(Options{Core: core.Config{Self: self, Nodes: names(5), Tenants: draftTenants()}, Transport: newFake(self)})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n.Start()
		}()
	}
	wg.Wait()
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n.Close()
		}()
	}
	wg.Wait()
	ctx := context.Background()
	if _, err := n.Reserve(ctx, "tenant-tiny", core.Tokens(1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("reserve after Close: %v", err)
	}
	if _, err := n.Reconcile(ctx, "tenant-tiny", 1, 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("reconcile after Close: %v", err)
	}
	if _, err := n.Stats(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("stats after Close: %v", err)
	}
}

type gatedTransport struct {
	*fakeTransport
	gate   chan struct{}
	closed atomic.Bool
	after  atomic.Int64
}

func (g *gatedTransport) Send(string, []byte) error {
	if g.closed.Load() {
		g.after.Add(1)
	}
	<-g.gate
	return nil
}

func TestNoSendStartsAfterCloseReturns(t *testing.T) {
	self := nonHolder(t, "tenant-tiny", 5)
	var after int64
	for trial := 0; trial < 20; trial++ {
		g := &gatedTransport{fakeTransport: newFake(self), gate: make(chan struct{})}
		n, err := NewNode(Options{Core: core.Config{Self: self, Nodes: names(5), Tenants: draftTenants(), FetchDeadline: 10 * time.Second, AttemptTimeout: 10 * time.Second}, Transport: g})
		if err != nil {
			t.Fatal(err)
		}
		n.Start()
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = n.Reserve(context.Background(), "tenant-tiny", core.Tokens(300))
			}()
		}
		for st, _ := n.Stats(context.Background()); st.Pending < 8; st, _ = n.Stats(context.Background()) {
			time.Sleep(time.Millisecond)
		}
		n.Close()
		g.closed.Store(true)
		close(g.gate)
		wg.Wait()
		time.Sleep(20 * time.Millisecond)
		after += g.after.Load()
	}
	if after > 0 {
		t.Errorf("Transport.Send started %d times after Close returned (20 trials)", after)
	}
}

func TestCloseBeforeStartIsFinal(t *testing.T) {
	n, err := NewNode(Options{Core: core.Config{Self: "gw-1", Nodes: []string{"gw-1"}, Tenants: draftTenants(), UnsafeStartFull: true}, Transport: newFake("gw-1")})
	if err != nil {
		t.Fatal(err)
	}
	n.Close()
	n.Start()
	defer n.Close()
	if d, err := n.Reserve(context.Background(), "tenant-tiny", core.Tokens(1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("Close, then Start, then Reserve = %+v, %v; want ErrClosed", d, err)
	}
}

func TestACancelledContextNeverSpends(t *testing.T) {
	n, err := NewNode(Options{Core: core.Config{Self: "gw-1", Nodes: []string{"gw-1"}, Tenants: draftTenants(), UnsafeStartFull: true}, Transport: newFake("gw-1"), Now: func() time.Duration { return time.Minute }})
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	defer n.Close()
	level := func() core.Milli {
		st, err := n.Stats(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for _, ts := range st.Tenants {
			if ts.Tenant == "tenant-large" {
				return ts.Level
			}
		}
		t.Fatal("tenant-large missing")
		return 0
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	before := level()
	for i := 0; i < 2000; i++ {
		if d, err := n.Reserve(ctx, "tenant-large", core.Tokens(1)); err == nil || d.Allowed {
			t.Fatalf("a cancelled context was served: %+v, %v", d, err)
		}
	}
	if spent := before - level(); spent != 0 {
		t.Fatalf("2000 calls with a cancelled context all failed, yet %d milli-tokens were spent", spent)
	}
}
