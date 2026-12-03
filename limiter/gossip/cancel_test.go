package gossip

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
)

type pairHub struct {
	mu    sync.Mutex
	hold  bool
	held  []heldMsg
	ends  map[string]*pairEnd
	names []string
}

type heldMsg struct {
	to string
	b  []byte
}

type pairEnd struct {
	hub     *pairHub
	name    string
	inbox   chan []byte
	changed chan struct{}
}

func newPair(names ...string) *pairHub {
	h := &pairHub{ends: map[string]*pairEnd{}, names: names}
	for _, n := range names {
		h.ends[n] = &pairEnd{hub: h, name: n, inbox: make(chan []byte, 64), changed: make(chan struct{}, 1)}
	}
	return h
}

func (e *pairEnd) Name() string             { return e.name }
func (e *pairEnd) Inbox() <-chan []byte     { return e.inbox }
func (e *pairEnd) Changed() <-chan struct{} { return e.changed }
func (e *pairEnd) Alive() []string          { return append([]string(nil), e.hub.names...) }
func (e *pairEnd) Send(to string, b []byte) error {
	e.hub.mu.Lock()
	defer e.hub.mu.Unlock()
	if e.hub.hold {
		e.hub.held = append(e.hub.held, heldMsg{to, append([]byte(nil), b...)})
		return nil
	}
	e.hub.ends[to].inbox <- append([]byte(nil), b...)
	return nil
}

func (h *pairHub) setHold(v bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.hold = v
	if !v {
		for _, m := range h.held {
			h.ends[m.to].inbox <- m.b
		}
		h.held = nil
	}
}

func (h *pairHub) heldCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.held)
}

func twoNodes(t *testing.T, tenant string, attempt time.Duration) (holder, other *Node, hub *pairHub) {
	t.Helper()
	nodes := names(2)
	plans, err := core.PlanTenants(core.Config{Self: nodes[0], Nodes: nodes, Tenants: draftTenants()})
	if err != nil {
		t.Fatal(err)
	}
	var h, o string
	for _, p := range plans {
		if p.ID == tenant {
			if p.K != 1 {
				t.Skipf("tenant %s has K=%d on 2 nodes", tenant, p.K)
			}
			h, o = p.Ranked[0], p.Ranked[1]
		}
	}
	hub = newPair(nodes...)
	mk := func(self string) *Node {
		n, err := NewNode(Options{Core: core.Config{Self: self, Nodes: nodes, Tenants: draftTenants(), UnsafeStartFull: true, UnsafeNoQuarantine: true,
			LoanTTL: core.NoLoans, FetchDeadline: 10 * time.Second, AttemptTimeout: attempt}, Transport: hub.ends[self]})
		if err != nil {
			t.Fatal(err)
		}
		n.Start()
		t.Cleanup(n.Close)
		return n
	}
	return mk(h), mk(o), hub
}

func levelOf(t *testing.T, n *Node, tenant string) core.Milli {
	t.Helper()
	st, err := n.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, ts := range st.Tenants {
		if ts.Tenant == tenant {
			return ts.Level
		}
	}
	t.Fatalf("no %s", tenant)
	return 0
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCancelledReserveRefundsAGrantThatArrivesLater(t *testing.T) {
	const tenant = "tenant-tiny"
	holder, other, hub := twoNodes(t, tenant, 10*time.Second)
	before := levelOf(t, holder, tenant)
	hub.setHold(true)
	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan error, 1)
	go func() {
		_, err := other.Reserve(ctx, tenant, core.Tokens(200))
		got <- err
	}()
	waitUntil(t, "take request in flight", func() bool { return hub.heldCount() > 0 })
	cancel()
	if err := <-got; !errors.Is(err, context.Canceled) {
		t.Fatalf("reserve after cancel: %v", err)
	}
	hub.setHold(false)
	waitUntil(t, "the abandoned grant refunded at the holder", func() bool { return levelOf(t, holder, tenant) == before })
	st, _ := other.Stats(context.Background())
	if st.Pending != 0 || st.Counters.SettlesSent != 1 {
		t.Fatalf("want no pending ticket and one settle sent, got pending %d counters %+v", st.Pending, st.Counters)
	}
}

func TestAbandonedReplyAlreadyAdmittedIsRefunded(t *testing.T) {
	const tenant = "tenant-tiny"
	holder, _, _ := twoNodes(t, tenant, 10*time.Second)
	before := levelOf(t, holder, tenant)
	d, err := holder.Reserve(context.Background(), tenant, core.Tokens(200))
	if err != nil || !d.Allowed || d.Reason != core.ReasonLocal {
		t.Fatalf("local admit at the holder: %+v %v", d, err)
	}
	reply := make(chan result, 1)
	reply <- result{d: d}
	if err := holder.do(context.Background(), func() { holder.orphan(1<<62, tenant, core.Tokens(200), reply) }); err != nil {
		t.Fatal(err)
	}
	if after := levelOf(t, holder, tenant); after != before {
		t.Fatalf("a reply that was already admitted when the caller gave up must be refunded: before %v after %v", before, after)
	}
}
