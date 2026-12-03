package gossip

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
)

func metricValue(t *testing.T, name string, labels map[string]string) (float64, bool) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			match := len(m.GetLabel()) == len(labels)
			for _, l := range m.GetLabel() {
				if labels[l.GetName()] != l.GetValue() {
					match = false
				}
			}
			if !match {
				continue
			}
			if g := m.GetGauge(); g != nil {
				return g.GetValue(), true
			}
			return m.GetCounter().GetValue(), true
		}
	}
	return 0, false
}

func borrowValue(t *testing.T, kind, result string) float64 {
	t.Helper()
	v, _ := metricValue(t, "tokengate_lease_borrows_total", map[string]string{"kind": kind, "result": result})
	return v
}

func leaseValue(t *testing.T, tenant string) float64 {
	t.Helper()
	v, _ := metricValue(t, "tokengate_lease_tokens", map[string]string{"tenant": tenant})
	return v
}

func TestPublishMapsCsCountersToTheTeamMetrics(t *testing.T) {
	kinds := [][2]string{{"take", "granted"}, {"take", "denied"}, {"take", "timeout"}, {"loan", "granted"}, {"loan", "denied"}, {"loan", "timeout"}}
	before := map[[2]string]float64{}
	for _, k := range kinds {
		before[k] = borrowValue(t, k[0], k[1])
	}
	st := Stats{
		Tenants:  []core.TenantStats{{Tenant: "metrics-held", Holder: true, Capacity: core.Tokens(5000)}, {Tenant: "metrics-other"}},
		Counters: core.Counters{TakesAccepted: 3, TakesRefused: 2, AttemptTimeouts: 1, LoansAccepted: 4, LoansRefused: 5, LateLoanGrants: 1, LoansUnanswered: 2},
	}
	prev := publish(st, 4, core.Counters{})
	want := map[[2]string]float64{{"take", "granted"}: 3, {"take", "denied"}: 2, {"take", "timeout"}: 1, {"loan", "granted"}: 4, {"loan", "denied"}: 5, {"loan", "timeout"}: 3}
	for _, k := range kinds {
		if got := borrowValue(t, k[0], k[1]) - before[k]; got != want[k] {
			t.Errorf("lease_borrows_total%v rose by %v, want %v", k, got, want[k])
		}
	}
	if got := leaseValue(t, "metrics-held"); got != 5000 {
		t.Errorf("lease_tokens for a holder = %v, want its share's capacity 5000", got)
	}
	if got, ok := metricValue(t, "tokengate_lease_tokens", map[string]string{"tenant": "metrics-other"}); !ok || got != 0 {
		t.Errorf("lease_tokens for a non-holder = %v (set %v), want 0, set", got, ok)
	}
	if got, ok := metricValue(t, "tokengate_gossip_members", map[string]string{}); !ok || got != 3 {
		t.Errorf("gossip_members with 4 alive (self included) = %v (set %v), want 3 peers", got, ok)
	}
	prev = publish(st, 4, prev)
	if got := borrowValue(t, "take", "granted") - before[kinds[0]]; got != 3 {
		t.Errorf("publishing the same totals again must add nothing: take granted rose by %v, want 3 in all", got)
	}
	st.Counters.TakesAccepted = 10
	publish(st, 4, prev)
	if got := borrowValue(t, "take", "granted") - before[kinds[0]]; got != 10 {
		t.Errorf("take granted rose by %v in all, want 10 (only the new 7 added)", got)
	}
}

type gatedAlive struct {
	noNetwork
	armed   atomic.Bool
	entered chan struct{}
	gate    chan struct{}
}

func (g *gatedAlive) Alive() []string {
	if g.armed.Load() {
		select {
		case g.entered <- struct{}{}:
		default:
		}
		<-g.gate
	}
	return g.noNetwork.Alive()
}

func TestCloseWaitsForABusyReporter(t *testing.T) {
	cfg, err := config.Parse([]byte("tenants:\n  metrics-live: {tpm: 60000, max_tokens: 1024}\n"))
	if err != nil {
		t.Fatal(err)
	}
	cc, err := coreConfig(cfg, Cluster{NodeID: "gw-1", Nodes: []string{"gw-1"}})
	if err != nil {
		t.Fatal(err)
	}
	tr := &gatedAlive{noNetwork: noNetwork{name: "gw-1"}, entered: make(chan struct{}, 1), gate: make(chan struct{})}
	l, err := start(Options{Core: cc, Transport: tr}, nil)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for leaseValue(t, "metrics-live") != 60000 {
		if time.Now().After(deadline) {
			t.Fatalf("the reporter never published the holder share: lease_tokens = %v, want 60000", leaseValue(t, "metrics-live"))
		}
		time.Sleep(10 * time.Millisecond)
	}
	tr.armed.Store(true)
	select {
	case <-tr.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("the reporter never published again after a tick")
	}
	closed := make(chan struct{})
	go func() { _ = l.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close returned while the reporter was still publishing")
	case <-time.After(100 * time.Millisecond):
	}
	close(tr.gate)
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("Close never returned after the reporter was released")
	}
	if _, err := l.node.Stats(context.Background()); err == nil {
		t.Fatal("the node should be closed")
	}
}

func TestTheReporterExportsEachTakeOnceOverManyTicks(t *testing.T) {
	const tenant = "tenant-tiny"
	nodes := names(2)
	plans, err := core.PlanTenants(core.Config{Self: nodes[0], Nodes: nodes, Tenants: draftTenants()})
	if err != nil {
		t.Fatal(err)
	}
	var other string
	for _, p := range plans {
		if p.ID == tenant {
			other = p.Ranked[1]
		}
	}
	kinds := [][2]string{{"take", "granted"}, {"take", "denied"}}
	before := map[[2]string]float64{}
	for _, k := range kinds {
		before[k] = borrowValue(t, k[0], k[1])
	}
	hub := newPair(nodes...)
	ls := map[string]*Limiter{}
	for _, self := range nodes {
		l, err := start(Options{Core: core.Config{Self: self, Nodes: nodes, Tenants: draftTenants(), UnsafeStartFull: true, UnsafeNoQuarantine: true,
			LoanTTL: core.NoLoans, FetchDeadline: 10 * time.Second, AttemptTimeout: 10 * time.Second}, Transport: hub.ends[self]}, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		ls[self] = l
	}
	for range 6 {
		if _, err := ls[other].Reserve(context.Background(), tenant, 300); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(2*metricsEvery + 200*time.Millisecond)
	st, err := ls[other].node.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := map[[2]string]int{kinds[0]: st.Counters.TakesAccepted, kinds[1]: st.Counters.TakesRefused}
	if want[kinds[0]] == 0 || want[kinds[1]] == 0 {
		t.Fatalf("setup: want both grants and refusals at the requester, got %v", want)
	}
	for _, k := range kinds {
		if got := borrowValue(t, k[0], k[1]) - before[k]; got != float64(want[k]) {
			t.Errorf("lease_borrows_total%v rose by %v after several ticks, but the node counted %d", k, got, want[k])
		}
	}
	if got, ok := metricValue(t, "tokengate_gossip_members", map[string]string{}); !ok || got != 1 {
		t.Errorf("gossip_members with 2 nodes = %v (set %v), want 1 peer", got, ok)
	}
}
