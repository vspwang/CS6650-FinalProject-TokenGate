package gossip

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/mlnet"
)

type udpLike struct {
	*memberlist.MockTransport
}

func (u udpLike) WriteToAddress(b []byte, a memberlist.Address) (time.Time, error) {
	cp := append([]byte(nil), b...)
	go func() { _, _ = u.MockTransport.WriteToAddress(cp, a) }()
	return time.Now(), nil
}

func (u udpLike) WriteTo(b []byte, addr string) (time.Time, error) {
	return u.WriteToAddress(b, memberlist.Address{Addr: addr})
}

type liveCluster struct {
	nets  []*mlnet.Net
	nodes []*Node
	start time.Time
}

func startLive(t *testing.T, size int, mock bool) *liveCluster {
	t.Helper()
	ids := names(size)
	var network memberlist.MockNetwork
	transports := make([]*memberlist.MockTransport, size)
	if mock {
		for i := range transports {
			transports[i] = network.NewTransport(ids[i])
		}
	}
	c := &liveCluster{}
	var seed string
	for i, id := range ids {
		cfg := mlnet.Config{Name: id, BindAddr: "127.0.0.1", Seeds: []string{seed}}
		if mock {
			cfg.Transport = udpLike{transports[i]}
		}
		n, err := mlnet.Start(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		c.nets = append(c.nets, n)
		if i == 0 {
			seed = n.Addr()
			if mock {
				seed = n.Name() + "/" + n.Addr()
			}
		}
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		ok := true
		for _, n := range c.nets {
			ok = ok && len(n.Alive()) == size
		}
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cluster did not converge")
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.start = time.Now()
	for i, id := range ids {
		node, err := NewNode(Options{Core: core.Config{Self: id, Nodes: ids, Tenants: draftTenants(), UnsafeStartFull: true}, Transport: c.nets[i]})
		if err != nil {
			t.Fatal(err)
		}
		node.Start()
		t.Cleanup(node.Close)
		c.nodes = append(c.nodes, node)
	}
	return c
}

func burst(tn core.Tenant) int64 {
	if tn.Burst > 0 {
		return tn.Burst
	}
	return tn.TPM
}

type tally struct {
	mu       sync.Mutex
	admits   map[string]map[core.Reason]int
	rejects  map[core.Reason]int
	admitted map[string]core.Milli
	local    map[string]core.Milli
	hot      map[core.Reason]int
	errs     []error
}

func (c *liveCluster) checkI1(t *testing.T) []string {
	var bad []string
	total := map[string]core.Milli{}
	for _, n := range c.nodes {
		st, err := n.Stats(context.Background())
		if err != nil {
			continue
		}
		for _, ts := range st.Tenants {
			if ts.LoanValid {
				total[ts.Tenant] += ts.LoanCap
			}
			if ts.Holder && !ts.Quarantined {
				total[ts.Tenant] += ts.Capacity - ts.Lent
			}
		}
	}
	for _, tn := range draftTenants() {
		if total[tn.ID] > core.Tokens(burst(tn)) {
			bad = append(bad, fmt.Sprintf("%s: %d > %d", tn.ID, total[tn.ID], core.Tokens(burst(tn))))
		}
	}
	return bad
}

func (c *liveCluster) drive(t *testing.T, d time.Duration) *tally {
	t.Helper()
	tl := &tally{admits: map[string]map[core.Reason]int{}, rejects: map[core.Reason]int{}, admitted: map[string]core.Milli{}, local: map[string]core.Milli{}, hot: map[core.Reason]int{}}
	maxTokens := map[string]int64{"tenant-large": 1024, "tenant-medium": 1024, "tenant-small": 1024, "tenant-tiny": 256}
	request := func(i int, n *Node, tenant string, r *rand.Rand) {
		reserved := core.Tokens(int64(50+r.IntN(400)) + maxTokens[tenant])
		dec, err := n.Reserve(context.Background(), tenant, reserved)
		tl.mu.Lock()
		defer tl.mu.Unlock()
		if err != nil {
			tl.errs = append(tl.errs, err)
			return
		}
		if !dec.Allowed {
			tl.rejects[dec.Reason]++
			return
		}
		if tl.admits[tenant] == nil {
			tl.admits[tenant] = map[core.Reason]int{}
		}
		tl.admits[tenant][dec.Reason]++
		if i == 0 && tenant == "tenant-large" {
			tl.hot[dec.Reason]++
		}
		tl.admitted[tenant] += reserved
		tl.mu.Unlock()
		s, err := n.Reconcile(context.Background(), tenant, reserved, reserved/3)
		tl.mu.Lock()
		if err != nil {
			tl.errs = append(tl.errs, err)
		} else if s.Local && s.Applied > 0 {
			tl.local[tenant] += s.Applied
		}
	}
	var wg sync.WaitGroup
	stop := time.Now().Add(d)
	for i, n := range c.nodes {
		wg.Add(2)
		go func(i int, n *Node) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(i), 1))
			small := []string{"tenant-medium", "tenant-small", "tenant-tiny"}
			for time.Now().Before(stop) {
				request(i, n, small[r.IntN(len(small))], r)
				time.Sleep(time.Duration(20+r.IntN(40)) * time.Millisecond)
			}
		}(i, n)
		go func(i int, n *Node) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(i), 2))
			gap := 400 * time.Millisecond
			if i == 0 {
				gap = 15 * time.Millisecond
			}
			for time.Now().Before(stop) {
				request(i, n, "tenant-large", r)
				time.Sleep(gap)
			}
		}(i, n)
	}
	var violations []string
	checkDone := make(chan struct{})
	go func() {
		defer close(checkDone)
		for time.Now().Before(stop) {
			if len(c.checkI1(t)) > 0 {
				violations = append(violations, c.checkI1(t)...)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	wg.Wait()
	<-checkDone
	if len(violations) > 0 {
		t.Errorf("I1 violated %d times, first %s", len(violations), violations[0])
	}
	return tl
}

func (c *liveCluster) report(t *testing.T, label string, tl *tally) core.Counters {
	t.Helper()
	var total core.Counters
	credited := map[string]core.Milli{}
	for _, n := range c.nodes {
		st, err := n.Stats(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if st.Pending != 0 || st.BadPayloads != 0 || st.EncodeErrors != 0 {
			t.Errorf("node stats %+v", st)
		}
		for k, v := range st.Credited {
			credited[k] += v
		}
		c := st.Counters
		total.TakesSent += c.TakesSent
		total.TakesGranted += c.TakesGranted
		total.AttemptTimeouts += c.AttemptTimeouts
		total.SettlesApplied += c.SettlesApplied
		total.LoansAccepted += c.LoansAccepted
		total.LoanReturnsApplied += c.LoanReturnsApplied
		total.LoansRestored += c.LoansRestored
	}
	elapsed := time.Since(c.start)
	for _, tn := range draftTenants() {
		allowed := core.Tokens(burst(tn)) + core.Milli(float64(core.Tokens(tn.TPM))*elapsed.Minutes()*1.05) + credited[tn.ID] + tl.local[tn.ID]
		if tl.admitted[tn.ID] > allowed {
			t.Errorf("%s: admitted %d > burst + refill + credits %d", tn.ID, tl.admitted[tn.ID], allowed)
		}
	}
	if len(tl.errs) > 0 {
		t.Errorf("%d errors, first %v", len(tl.errs), tl.errs[0])
	}
	t.Logf("RESULT %s nodes=%d run=%v admits=%v rejects=%v takes_sent=%d takes_granted=%d attempt_timeouts=%d settles_applied=%d loans_accepted=%d loan_returns=%d loans_restored=%d",
		label, len(c.nodes), elapsed.Round(time.Millisecond), tl.admits, tl.rejects, total.TakesSent, total.TakesGranted, total.AttemptTimeouts, total.SettlesApplied, total.LoansAccepted, total.LoanReturnsApplied, total.LoansRestored)
	return total
}

func TestFiveNodesOverMemberlistMockNetwork(t *testing.T) {
	c := startLive(t, 5, true)
	tl := c.drive(t, 6*time.Second)
	total := c.report(t, "mock_network", tl)
	if tl.admits["tenant-tiny"][core.ReasonTake] == 0 || tl.admits["tenant-small"][core.ReasonTake] == 0 {
		t.Errorf("non-holders should admit small tenants by take: %v", tl.admits)
	}
	if total.LoansAccepted == 0 || tl.admits["tenant-large"][core.ReasonLoan] == 0 {
		t.Errorf("the hot node should borrow and admit from loans: loans %d, admits %v", total.LoansAccepted, tl.admits["tenant-large"])
	}
	if tl.hot[core.ReasonLoan]+tl.hot[core.ReasonTake] == 0 {
		t.Errorf("the hot node gw-1 never admitted with capacity from its peers: %v", tl.hot)
	}
	t.Logf("RESULT hot_node gw-1 tenant-large admits=%v", tl.hot)
	if total.SettlesApplied == 0 {
		t.Error("no refund was ever forwarded")
	}
}

func TestFiveNodesOverRealSockets(t *testing.T) {
	if testing.Short() {
		t.Skip("real sockets")
	}
	c := startLive(t, 5, false)
	tl := c.drive(t, 4*time.Second)
	total := c.report(t, "real_sockets", tl)
	if tl.admits["tenant-tiny"][core.ReasonTake] == 0 || total.TakesGranted == 0 {
		t.Errorf("takes should work over UDP: %v", tl.admits)
	}
}

func TestACrashedBorrowersLoanReturnsAndARestartWaitsOutTheQuarantine(t *testing.T) {
	if testing.Short() {
		t.Skip("real sockets")
	}
	ctx := context.Background()
	ids := names(5)
	plans, err := core.PlanTenants(core.Config{Self: ids[0], Nodes: ids, Tenants: draftTenants()})
	if err != nil {
		t.Fatal(err)
	}
	var victim string
	for _, p := range plans {
		if p.ID == "tenant-tiny" {
			victim = p.Holders()[0]
		}
	}
	v := slices.Index(ids, victim)
	asker := (v + 1) % len(ids)
	c := startLive(t, 5, false)
	hot := c.nodes[v]
	before, err := hot.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if d, err := hot.Reserve(ctx, "tenant-large", core.Tokens(1200)); err == nil && d.Allowed {
				_, _ = hot.Reconcile(ctx, "tenant-large", core.Tokens(1200), core.Tokens(400))
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	lent := func() core.Milli {
		var sum core.Milli
		for i, n := range c.nodes {
			if i == v {
				continue
			}
			st, err := n.Stats(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, ts := range st.Tenants {
				if ts.Tenant == "tenant-large" {
					sum += ts.Lent
				}
			}
		}
		return sum
	}
	_, portText, err := net.SplitHostPort(c.nets[v].Addr())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	var crashed time.Time
	for deadline := time.Now().Add(15 * time.Second); crashed.IsZero(); time.Sleep(2 * time.Millisecond) {
		st, err := hot.Stats(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if st.Counters.LoansAccepted > before.Counters.LoansAccepted {
			crashed = time.Now()
			hot.Close()
			_ = c.nets[v].Close()
		} else if time.Now().After(deadline) {
			close(stop)
			<-done
			t.Fatal("the hot node never borrowed")
		}
	}
	close(stop)
	<-done
	if lent() == 0 {
		t.Fatal("no capacity was lent out when the borrower crashed")
	}
	for lent() > 0 && time.Since(crashed) < 5*time.Second {
		time.Sleep(5 * time.Millisecond)
	}
	restored := time.Since(crashed)
	if restored < 2100*time.Millisecond || restored > 3*time.Second {
		t.Fatalf("lent capacity came back %v after the crash; want about TTL × (1 + margin) = 2.2 s", restored)
	}

	reborn, err := mlnet.Start(mlnet.Config{Name: victim, BindAddr: "127.0.0.1", BindPort: port, Seeds: []string{c.nets[asker].Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reborn.Close() })
	node, err := NewNode(Options{Core: core.Config{Self: victim, Nodes: ids, Tenants: draftTenants()}, Transport: reborn})
	if err != nil {
		t.Fatal(err)
	}
	node.Start()
	t.Cleanup(node.Close)
	booted := time.Now()
	stats := func() Stats {
		st, err := node.Stats(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if st.Epoch == before.Epoch {
			t.Fatal("the restarted node reused its old epoch")
		}
		return st
	}
	quarantined := func() bool {
		for _, ts := range stats().Tenants {
			if ts.Tenant == "tenant-large" {
				return ts.Quarantined
			}
		}
		t.Fatal("tenant-large missing")
		return false
	}
	if !quarantined() {
		t.Fatal("a restarted holder is not quarantined")
	}
	time.Sleep(time.Second - time.Since(booted))
	own, err := node.Reserve(ctx, "tenant-large", core.Tokens(100))
	if err != nil {
		t.Fatal(err)
	}
	if own.Reason == core.ReasonLocal {
		t.Fatalf("admitted from its own share %v after the restart, inside the quarantine", time.Since(booted))
	}
	time.Sleep(1500*time.Millisecond - time.Since(booted))
	peer := c.nodes[asker]
	var peerInside core.Reason
	for stats().Counters.TakesDenied == 0 && time.Since(booted) < 2050*time.Millisecond {
		d, err := peer.Reserve(ctx, "tenant-tiny", core.Tokens(20))
		if err != nil {
			t.Fatal(err)
		}
		if d.Allowed {
			t.Fatalf("a peer got tiny-tenant tokens %v after the restart, inside the quarantine: %+v", time.Since(booted), d)
		}
		peerInside = d.Reason
		time.Sleep(20 * time.Millisecond)
	}
	if st := stats(); st.Counters.TakesDenied == 0 || st.Counters.TakesGranted != 0 {
		t.Fatalf("inside the quarantine the restarted holder should refuse peers' takes: %+v", st.Counters)
	}
	for quarantined() && time.Since(booted) < 5*time.Second {
		time.Sleep(5 * time.Millisecond)
	}
	quarantine := time.Since(booted)
	if quarantine < 2100*time.Millisecond || quarantine > 3*time.Second {
		t.Fatalf("quarantine lasted %v; want about TTL × (1 + margin) = 2.2 s", quarantine)
	}
	level := func(tenant string) core.Milli {
		for _, ts := range stats().Tenants {
			if ts.Tenant == tenant {
				return ts.Level
			}
		}
		return 0
	}
	if l := level("tenant-large"); l >= core.Tokens(100) {
		t.Fatalf("the restarted holder refilled %v during its quarantine; refill must start when the quarantine ends", l)
	}
	for level("tenant-large") < core.Tokens(100) && time.Since(booted) < 6*time.Second {
		time.Sleep(10 * time.Millisecond)
	}
	after, err := node.Reserve(ctx, "tenant-large", core.Tokens(100))
	if err != nil {
		t.Fatal(err)
	}
	if !after.Allowed || after.Reason != core.ReasonLocal {
		t.Fatalf("once it refilled after the quarantine, the restarted holder should admit from its own share: %+v", after)
	}
	for level("tenant-tiny") < core.Tokens(20) && time.Since(booted) < 8*time.Second {
		time.Sleep(10 * time.Millisecond)
	}
	var peerAfter core.Decision
	for i := 0; i < 10 && stats().Counters.TakesGranted == 0; i++ {
		if peerAfter, err = peer.Reserve(ctx, "tenant-tiny", core.Tokens(20)); err != nil {
			t.Fatal(err)
		}
	}
	if stats().Counters.TakesGranted == 0 {
		t.Fatalf("after the quarantine the restarted holder should grant a peer's take: %+v %+v", peerAfter, stats().Counters)
	}
	t.Logf("RESULT live_crash victim=%s loan_restored_after=%v quarantine=%v own_reason_inside=%s peer_reason_inside=%s own_reason_after=%s peer_reason_after=%s", victim, restored.Round(time.Millisecond), quarantine.Round(time.Millisecond), own.Reason, peerInside, after.Reason, peerAfter.Reason)
}
