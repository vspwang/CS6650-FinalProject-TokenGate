package core

import (
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/wire"
)

type restartFlow struct {
	at     time.Duration
	milli  Milli
	credit bool
	what   string
}

type restartCluster struct {
	t     *testing.T
	nodes map[string]*Node
	flows []restartFlow
}

func (c *restartCluster) route(now time.Duration) {
	for {
		moved := false
		for _, n := range c.nodes {
			r := n.Drain()
			for _, cr := range r.Credits {
				c.flows = append(c.flows, restartFlow{at: now, milli: cr.Amount, credit: true, what: "credit"})
			}
			for _, d := range r.Done {
				if d.Decision.Allowed && d.Decision.Reason != ReasonTake {
					c.t.Fatalf("unexpected async admit %+v", d)
				}
			}
			for _, o := range r.Out {
				if o.Msg.Ty == wire.TakeResp && o.Msg.OK {
					c.flows = append(c.flows, restartFlow{at: now, milli: Milli(o.Msg.N), what: "take grant by " + n.Self()})
				}
				if dst, ok := c.nodes[o.To]; ok {
					dst.Receive(o.Msg, now)
					moved = true
				}
			}
		}
		if !moved {
			return
		}
	}
}

func (c *restartCluster) reserve(node string, amount Milli, now time.Duration) Decision {
	d, err := c.nodes[node].Reserve("hot", amount, now)
	if err != nil {
		c.t.Fatal(err)
	}
	if d.Allowed {
		c.flows = append(c.flows, restartFlow{at: now, milli: amount, what: string(d.Reason) + " at " + node})
	}
	c.route(now)
	return d
}

func fullAt(n *Node) time.Duration { return n.quarantineUntil + time.Minute }

func restartMaxExcess(flows []restartFlow, burstMilli Milli, tpm int64) (excess Milli, from, to time.Duration) {
	excess = -1 << 62
	for i, a := range flows {
		if a.credit {
			continue
		}
		for _, b := range flows[i:] {
			if b.credit || b.at < a.at {
				continue
			}
			var w, cr Milli
			for _, f := range flows {
				if f.at < a.at || f.at > b.at {
					continue
				}
				if f.credit {
					cr += f.milli
				} else {
					w += f.milli
				}
			}
			refill := Milli(int64(b.at-a.at) / int64(time.Millisecond) * tpm * 1000 / 60000)
			if e := w - cr - burstMilli - refill; e > excess {
				excess, from, to = e, a.at, b.at
			}
		}
	}
	return excess, from, to
}

func TestRestartedLenderCannotOverlapItsOldLoan(t *testing.T) {
	tenants := []Tenant{{ID: "hot", TPM: 360_000, Burst: 8_000}}
	ids := []string{"gw-1", "gw-2"}
	mk := func(self string, ep uint64, now time.Duration) *Node {
		n, err := New(Config{Self: self, Nodes: ids, Tenants: tenants, Epoch: ep, LoanAfter: 1}, now)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	c := &restartCluster{t: t, nodes: map[string]*Node{"gw-1": mk("gw-1", 1, 0), "gw-2": mk("gw-2", 2, 0)}}
	p, _ := c.nodes["gw-1"].Plan("hot")
	t.Logf("plan: k=%d holder_cap=%d milli holder_rate=%d milli/min nmax=%d", p.K, p.HolderCap, p.HolderRatePerMin, p.NMax)
	if p.K != 2 {
		t.Fatalf("want both nodes holders, got k=%d", p.K)
	}
	n := Tokens(1286)
	t0 := 10 * time.Second
	for i := 0; i < 3; i++ {
		if d := c.reserve("gw-2", n, t0); d.Reason != ReasonLocal {
			t.Fatalf("drain gw-2: %+v", d)
		}
	}
	c.reserve("gw-2", n, t0)
	st := c.nodes["gw-2"].Stats(t0)[0]
	t.Logf("t=%v gw-2 loan tokens=%d valid=%v; gw-1 lent=%d", t0, st.LoanTokens, st.LoanValid, c.nodes["gw-1"].Stats(t0)[0].Lent)
	if st.LoanTokens == 0 {
		t.Fatal("gw-2 did not get a loan")
	}

	c.nodes["gw-1"] = mk("gw-1", 3, t0+2*time.Millisecond)

	a := t0 + 1999*time.Millisecond
	for i := 0; i < 5; i++ {
		d := c.reserve("gw-2", n, a)
		t.Logf("t=%v gw-2 reserve -> %v %v", a, d.Allowed, d.Reason)
	}
	b := t0 + 2*time.Millisecond + 2200*time.Millisecond
	h1 := c.nodes["gw-1"].Stats(b)[0]
	t.Logf("t=%v gw-1 (new boot) level=%d capacity=%d quarantined=%v", b, h1.Level, h1.Capacity, h1.Quarantined)
	for i := 0; i < 3; i++ {
		d := c.reserve("gw-1", n, b)
		t.Logf("t=%v gw-1 reserve -> %v %v", b, d.Allowed, d.Reason)
	}
	excess, from, to := restartMaxExcess(c.flows, Tokens(p.Burst), p.TPM)
	var w Milli
	for _, f := range c.flows {
		if !f.credit && f.at >= from && f.at <= to {
			w += f.milli
		}
	}
	t.Logf("worst window [%v, %v]: withdrawn %d milli, bound burst %d + refill, excess %d milli (%.1f tokens)", from, to, w, Tokens(p.Burst), excess, excess.Tokens())
	if excess > Milli(p.K) {
		t.Errorf("C withdrew %.1f tokens more than one global bucket (burst %d, %d TPM) allows in [%v, %v]", excess.Tokens(), p.Burst, p.TPM, from, to)
	}
}

func (c *restartCluster) reconcile(node string, reserved, actual Milli, now time.Duration) Settlement {
	s, err := c.nodes[node].Reconcile("hot", reserved, actual, now)
	if err != nil {
		c.t.Fatal(err)
	}
	if s.Local && s.Applied > 0 {
		c.flows = append(c.flows, restartFlow{at: now, milli: s.Applied, credit: true, what: "local credit at " + node})
	}
	c.route(now)
	return s
}

func (c *restartCluster) drain(node string, now time.Duration) {
	for _, u := range []int64{4000, 1286, 100, 10, 1} {
		for i := 0; i < 1000; i++ {
			if d := c.reserve(node, Tokens(u), now); !d.Allowed {
				break
			}
		}
	}
}

func TestQuarantinedHolderCannotBankRefundsOverItsOldLoan(t *testing.T) {
	tenants := []Tenant{{ID: "hot", TPM: 8_000, Burst: 8_000}}
	ids := []string{"gw-1", "gw-2"}
	mk := func(self string, ep uint64, now time.Duration) *Node {
		n, err := New(Config{Self: self, Nodes: ids, Tenants: tenants, Epoch: ep, LoanAfter: 1}, now)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	c := &restartCluster{t: t, nodes: map[string]*Node{"gw-1": mk("gw-1", 1, 0), "gw-2": mk("gw-2", 2, 0)}}
	p, _ := c.nodes["gw-1"].Plan("hot")
	if p.K != 2 {
		t.Fatalf("want both nodes holders, got k=%d", p.K)
	}
	tA := fullAt(c.nodes["gw-2"]) + time.Second
	if d := c.reserve("gw-2", Tokens(4000), tA); d.Reason != ReasonLocal {
		t.Fatalf("first spend at gw-2: %+v", d)
	}
	t0 := tA + 61*time.Second
	if d := c.reserve("gw-2", Tokens(4000), t0); d.Reason != ReasonLocal {
		t.Fatalf("second spend at gw-2: %+v", d)
	}
	c.reserve("gw-2", Tokens(1286), t0)
	if st := c.nodes["gw-2"].Stats(t0)[0]; st.LoanTokens == 0 {
		t.Fatalf("gw-2 did not borrow: %+v", st)
	}
	c.nodes["gw-1"] = mk("gw-1", 3, t0+time.Millisecond)
	c.reconcile("gw-2", Tokens(4000), Tokens(143), t0+10*time.Millisecond)
	d := c.reserve("gw-1", Tokens(3857), t0+10*time.Millisecond)
	if d.Reason != ReasonTake && !d.Pending {
		t.Fatalf("quarantined gw-1 should take from gw-2: %+v", d)
	}
	c.reconcile("gw-1", Tokens(3857), 0, t0+20*time.Millisecond)
	c.reconcile("gw-2", Tokens(4000), 0, t0+30*time.Millisecond)
	c.drain("gw-2", t0+1999*time.Millisecond)
	qend := c.nodes["gw-1"].quarantineUntil
	c.drain("gw-1", qend)
	c.drain("gw-2", qend)
	excess, from, to := restartMaxExcess(c.flows, Tokens(p.Burst), p.TPM)
	t.Logf("worst window [%v, %v]: excess %d milli (%.1f tokens)", from, to, excess, excess.Tokens())
	if excess > Milli(p.K) {
		t.Errorf("C withdrew %.1f tokens more than one global bucket (burst %d, %d TPM) allows in [%v, %v]", excess.Tokens(), p.Burst, p.TPM, from, to)
	}
}

func TestRetryAfterDuringQuarantineCoversTheRefill(t *testing.T) {
	const tiny = "tenant-tiny"
	cfg := draftConfig("gw-1", 5)
	for _, id := range nodeNames(5) {
		c := cfg
		c.Self = id
		if n, err := New(c, 0); err == nil && n.tenants[tiny].bucket != nil {
			cfg.Self = id
			break
		}
	}
	fresh := func() *Node {
		n, err := New(cfg, 0)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	p, _ := fresh().Plan(tiny)
	if p.K != 1 {
		t.Fatalf("want a sole holder, got k=%d", p.K)
	}
	amt := Tokens(p.NMax)
	at := time.Second
	d, err := fresh().Reserve(tiny, amt, at)
	if err != nil || d.Allowed {
		t.Fatalf("during quarantine: %+v %v", d, err)
	}
	if early, _ := fresh().Reserve(tiny, amt, at+d.RetryAfter-time.Millisecond); early.Allowed {
		t.Fatalf("admitted 1 ms before the hint (RetryAfter %v): the hint is too long", d.RetryAfter)
	}
	if ok, _ := fresh().Reserve(tiny, amt, at+d.RetryAfter); !ok.Allowed {
		t.Fatalf("not admitted at the hint (RetryAfter %v): %+v", d.RetryAfter, ok)
	}
}

func TestRestartedLenderCannotOverlapItsOldLoanAtTheLoanEnd(t *testing.T) {
	tenants := []Tenant{{ID: "hot", TPM: 360_000, Burst: 8_000}}
	ids := []string{"gw-1", "gw-2"}
	mk := func(self string, ep uint64, now time.Duration) *Node {
		n, err := New(Config{Self: self, Nodes: ids, Tenants: tenants, Epoch: ep, LoanAfter: 1}, now)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	c := &restartCluster{t: t, nodes: map[string]*Node{"gw-1": mk("gw-1", 1, 0), "gw-2": mk("gw-2", 2, 0)}}
	p, _ := c.nodes["gw-1"].Plan("hot")
	t0 := 10 * time.Second
	for i := 0; i < 4; i++ {
		c.reserve("gw-2", Tokens(1286), t0)
	}
	loan := c.nodes["gw-2"].tenants["hot"].loan
	if loan == nil || loan.tokens == 0 {
		t.Fatal("gw-2 did not borrow")
	}
	c.nodes["gw-1"] = mk("gw-1", 3, t0+2*time.Millisecond)
	loanEnd := loan.useUntil - 1
	for i := 0; i < 5; i++ {
		c.reserve("gw-2", Tokens(1286), loanEnd)
	}
	c.drain("gw-1", loanEnd)
	c.drain("gw-2", loanEnd)
	qend := c.nodes["gw-1"].quarantineUntil
	c.drain("gw-1", qend)
	c.drain("gw-2", qend)
	excess, from, to := restartMaxExcess(c.flows, Tokens(p.Burst), p.TPM)
	t.Logf("worst window [%v, %v]: excess %d milli (%.1f tokens)", from, to, excess, excess.Tokens())
	if excess > Milli(p.K) {
		t.Errorf("C withdrew %.1f tokens more than one global bucket (burst %d, %d TPM) allows in [%v, %v]", excess.Tokens(), p.Burst, p.TPM, from, to)
	}
}
