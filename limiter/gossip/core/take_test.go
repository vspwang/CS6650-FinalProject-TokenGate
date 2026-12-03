package core

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/wire"
)

type cluster struct {
	t     *testing.T
	nodes map[string]*Node
	plan  TenantPlan
	done  []Done
	held  []held
}

type held struct {
	from string
	out  Outbound
}

func newCluster(t *testing.T, tenant string, n int) *cluster {
	return newClusterWith(t, tenant, n, func(c *Config) { c.LoanTTL = NoLoans })
}

func newClusterWith(t *testing.T, tenant string, n int, tweak func(*Config)) *cluster {
	t.Helper()
	c := &cluster{t: t, nodes: map[string]*Node{}}
	for i, self := range nodeNames(n) {
		cfg := draftConfig(self, n)
		cfg.Epoch = uint64(100 + i)
		tweak(&cfg)
		node, err := New(cfg, 0)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[self] = node
	}
	c.plan, _ = c.nodes["gw-1"].Plan(tenant)
	return c
}

func (c *cluster) holder(i int) *Node { return c.nodes[c.plan.Ranked[i]] }

func (c *cluster) nonHolder() *Node { return c.nodes[c.plan.Ranked[len(c.plan.Ranked)-1]] }

func (c *cluster) collect(n *Node) {
	r := n.Drain()
	c.done = append(c.done, r.Done...)
	for _, o := range r.Out {
		c.held = append(c.held, held{from: n.Self(), out: o})
	}
}

func (c *cluster) deliver(h held, now time.Duration) {
	c.t.Helper()
	b, err := wire.Encode(h.out.Msg)
	if err != nil {
		c.t.Fatalf("encode: %v", err)
	}
	m, err := wire.Decode(b)
	if err != nil {
		c.t.Fatalf("decode: %v", err)
	}
	to := c.nodes[h.out.To]
	to.Receive(m, now)
	c.collect(to)
}

func (c *cluster) pop() held {
	c.t.Helper()
	if len(c.held) == 0 {
		c.t.Fatal("no message in flight")
	}
	h := c.held[0]
	c.held = c.held[1:]
	return h
}

func (c *cluster) run(now time.Duration) {
	for len(c.held) > 0 {
		c.deliver(c.pop(), now)
	}
}

func (c *cluster) fill(now time.Duration) {
	for _, h := range c.plan.Holders() {
		c.nodes[h].tenants[c.plan.ID].bucket.refill(now)
	}
}

func TestTakeFromAHolderAndSettleBack(t *testing.T) {
	c := newCluster(t, "tenant-tiny", 5)
	h, req := c.holder(0), c.nonHolder()
	now := time.Minute
	d, err := req.Reserve("tenant-tiny", Tokens(300), now)
	if err != nil || !d.Pending || d.Ticket == 0 {
		t.Fatalf("want a pending ticket, got %+v %v", d, err)
	}
	c.collect(req)
	if len(c.held) != 1 || c.held[0].out.To != h.Self() || c.held[0].out.Msg.Ty != wire.TakeReq {
		t.Fatalf("want one take_req to the holder, got %+v", c.held)
	}
	c.run(now)
	if len(c.done) != 1 || !c.done[0].Decision.Allowed || c.done[0].Decision.Reason != ReasonTake || c.done[0].Decision.Remaining != Tokens(700) || c.done[0].Ticket != d.Ticket {
		t.Fatalf("want one take admit leaving 700, got %+v", c.done)
	}
	s, err := req.Reconcile("tenant-tiny", Tokens(300), Tokens(100), now)
	if err != nil || !s.Forwarded || s.Delta != Tokens(200) {
		t.Fatalf("reconcile: %+v %v", s, err)
	}
	c.collect(req)
	settle := c.pop()
	if settle.out.Msg.Ty != wire.Settle || settle.out.Msg.ToEp != h.Epoch() || settle.out.Msg.D != int64(Tokens(200)) {
		t.Fatalf("bad settle %+v", settle.out.Msg)
	}
	h.Receive(settle.out.Msg, now)
	r := h.Drain()
	if len(r.Credits) != 1 || r.Credits[0].Amount != Tokens(200) {
		t.Fatalf("want a credit of 200, got %+v", r.Credits)
	}
	if got := h.tenants["tenant-tiny"].bucket.Level(now); got != Tokens(900) {
		t.Fatalf("holder level %d, want 900", got)
	}
	h.Receive(settle.out.Msg, now)
	if got := h.tenants["tenant-tiny"].bucket.Level(now); got != Tokens(900) || h.Counters().Duplicates != 1 {
		t.Fatalf("duplicate settle applied: level %d, counters %+v", got, h.Counters())
	}
}

func TestSettledChargeGoesBelowZero(t *testing.T) {
	c := newCluster(t, "tenant-tiny", 5)
	h, req := c.holder(0), c.nonHolder()
	now := time.Minute
	req.Reserve("tenant-tiny", Tokens(1000), now)
	c.collect(req)
	c.run(now)
	req.Reconcile("tenant-tiny", Tokens(10), Tokens(60), now)
	c.collect(req)
	c.run(now)
	if got := h.tenants["tenant-tiny"].bucket.Level(now); got != -Tokens(50) {
		t.Fatalf("after a forwarded extra charge: %d, want -50", got)
	}
	h.Receive(wire.Msg{V: wire.Version, Ty: wire.Settle, From: req.Self(), Ep: req.Epoch(), T: "tenant-tiny", Seq: 999, ToEp: h.Epoch(), D: math.MinInt64}, now)
	if got := h.tenants["tenant-tiny"].bucket.Level(now); got != math.MinInt64 {
		t.Fatalf("the largest charge must saturate, got %d", got)
	}
}

func TestForwardedSettleKeepsItsOwnTenant(t *testing.T) {
	c := newCluster(t, "tenant-tiny", 10)
	small, _ := c.nodes["gw-1"].Plan("tenant-small")
	var req *Node
	for _, id := range nodeNames(10) {
		if !c.plan.IsHolder(id) && !small.IsHolder(id) {
			req = c.nodes[id]
			break
		}
	}
	now := time.Minute
	tenants := []string{"tenant-tiny", "tenant-small"}
	for _, tn := range tenants {
		if d, err := req.Reserve(tn, Tokens(200), now); err != nil || !d.Pending {
			t.Fatalf("%s: want a pending ticket, got %+v %v", tn, d, err)
		}
		c.collect(req)
		c.run(now)
	}
	if len(c.done) != 2 || !c.done[0].Decision.Allowed || !c.done[1].Decision.Allowed {
		t.Fatalf("want two take admits, got %+v", c.done)
	}
	for i, tn := range tenants {
		actual := Tokens(int64(50 + 30*i))
		delta := Tokens(200) - actual
		if s, err := req.Reconcile(tn, Tokens(200), actual, now); err != nil || !s.Forwarded || s.Delta != delta {
			t.Fatalf("%s: reconcile %+v %v", tn, s, err)
		}
		c.collect(req)
		settle := c.pop()
		plan, _ := req.Plan(tn)
		if m := settle.out.Msg; m.Ty != wire.Settle || m.T != tn || m.D != int64(delta) || !plan.IsHolder(settle.out.To) {
			t.Fatalf("%s: want settle{t: %s, d: %d} to one of its holders, got %+v to %s", tn, tn, delta, m, settle.out.To)
		}
		h := c.nodes[settle.out.To]
		h.Receive(settle.out.Msg, now)
		if r := h.Drain(); len(r.Credits) != 1 || r.Credits[0].Tenant != tn || r.Credits[0].Amount != delta {
			t.Fatalf("%s: want a credit of %d to %s, got %+v", tn, delta, tn, r.Credits)
		}
	}
}

func TestDeniedEverywhereIsOverQuotaWithAHint(t *testing.T) {
	c := newCluster(t, "tenant-small", 10)
	req := c.nonHolder()
	if len(req.AskOrder("tenant-small")) != 3 {
		t.Fatalf("a non-holder should ask all 3 holders, got %v", req.AskOrder("tenant-small"))
	}
	req.Reserve("tenant-small", Tokens(1286), time.Millisecond)
	c.collect(req)
	asked := 0
	for len(c.held) > 0 {
		h := c.pop()
		if h.out.Msg.Ty == wire.TakeReq {
			asked++
		}
		c.deliver(h, time.Millisecond)
	}
	if asked != 3 || len(c.done) != 1 {
		t.Fatalf("asked %d holders, %d decisions", asked, len(c.done))
	}
	d := c.done[0].Decision
	if d.Allowed || d.Reason != ReasonOverQuota || d.RetryAfter <= 0 {
		t.Fatalf("want over_quota with a retry hint, got %+v", d)
	}
}

func TestHolderShortLocallyAsksTheOtherHolders(t *testing.T) {
	c := newCluster(t, "tenant-small", 10)
	now := time.Minute
	c.fill(now)
	h := c.holder(0)
	h.tenants["tenant-small"].bucket.level = 0
	d, _ := h.Reserve("tenant-small", Tokens(1286), now)
	if !d.Pending {
		t.Fatalf("an empty holder should fetch from the other two, got %+v", d)
	}
	if len(h.AskOrder("tenant-small")) != 2 {
		t.Fatalf("a holder must not ask itself: %v", h.AskOrder("tenant-small"))
	}
	c.collect(h)
	c.run(now)
	if len(c.done) != 1 || c.done[0].Decision.Reason != ReasonTake {
		t.Fatalf("got %+v", c.done)
	}
}

func TestSlowHolderTimesOutAndItsLateGrantIsReturnedOnce(t *testing.T) {
	c := newCluster(t, "tenant-small", 10)
	now := time.Minute
	c.fill(now)
	req := c.nonHolder()
	order := req.AskOrder("tenant-small")
	first := c.nodes[order[0]]
	req.Reserve("tenant-small", Tokens(1286), now)
	c.collect(req)
	slow := c.pop()
	wake, ok := req.NextWake()
	if !ok || wake != now+DefaultAttemptTimeout {
		t.Fatalf("next wake %v %v, want %v", wake, ok, now+DefaultAttemptTimeout)
	}
	req.Expire(wake - 1)
	c.collect(req)
	if len(c.held) != 0 {
		t.Fatal("expired before the attempt deadline")
	}
	req.Expire(wake)
	c.collect(req)
	c.run(wake)
	if len(c.done) != 1 || c.done[0].Decision.Reason != ReasonTake {
		t.Fatalf("second holder should grant, got %+v", c.done)
	}
	before := first.tenants["tenant-small"].bucket.Level(wake)
	c.deliver(slow, wake+time.Millisecond)
	if first.tenants["tenant-small"].bucket.Level(wake+time.Millisecond) != before-Tokens(1286) {
		t.Fatal("the slow holder should have granted")
	}
	grant := c.pop()
	c.deliver(grant, wake+2*time.Millisecond)
	c.deliver(grant, wake+2*time.Millisecond)
	if req.Counters().LateGrantsReturned != 1 || req.Counters().Unmatched != 1 {
		t.Fatalf("want one return and one ignored duplicate, got %+v", req.Counters())
	}
	ret := c.pop()
	if ret.out.Msg.Ty != wire.Settle || ret.out.To != first.Self() || ret.out.Msg.D != int64(Tokens(1286)) || len(c.held) != 0 {
		t.Fatalf("want one settle returning 1286 to the slow holder, got %+v", ret)
	}
	c.deliver(ret, wake+3*time.Millisecond)
	if got := first.tenants["tenant-small"].bucket.Level(wake + 3*time.Millisecond); got < before {
		t.Fatalf("slow holder level %d, want at least %d after the return", got, before)
	}
	if len(c.done) != 1 {
		t.Fatalf("the late grant must not produce a second decision: %+v", c.done)
	}
}

func TestGrantAtTheAttemptDeadlineIsLate(t *testing.T) {
	c := newCluster(t, "tenant-small", 10)
	now := time.Minute
	c.fill(now)
	req := c.nonHolder()
	req.Reserve("tenant-small", Tokens(1286), now)
	c.collect(req)
	ask := c.pop()
	c.deliver(ask, now)
	grant := c.pop()
	c.deliver(grant, now+DefaultAttemptTimeout)
	if req.Counters().LateGrantsReturned != 1 {
		t.Fatalf("a grant arriving at the attempt deadline must be returned, not used: %+v", req.Counters())
	}
	for _, d := range c.done {
		if d.Decision.Allowed {
			t.Fatalf("admitted on a grant that arrived at the deadline: %+v", d)
		}
	}
}

func TestDenyThenTimeoutIsFetchTimeout(t *testing.T) {
	c := newCluster(t, "tenant-small", 10)
	req := c.nonHolder()
	now := time.Millisecond
	req.Reserve("tenant-small", Tokens(1286), now)
	c.collect(req)
	c.deliver(c.pop(), now)
	c.deliver(c.pop(), now)
	for len(c.done) == 0 {
		c.held = nil
		wake, ok := req.NextWake()
		if !ok {
			t.Fatal("no wake while a ticket is pending")
		}
		req.Expire(wake)
		c.collect(req)
	}
	if d := c.done[0].Decision; d.Reason != ReasonFetchTimeout || d.RetryAfter <= 0 {
		t.Fatalf("one deny then timeouts: got %+v, want fetch_timeout with a retry hint", d)
	}
}

func TestEpochZeroIsRejectedForAMultiNodeCluster(t *testing.T) {
	cfg := draftConfig("gw-1", 5)
	cfg.Epoch = 0
	if _, err := New(cfg, 0); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("epoch 0 with 5 nodes accepted: %v", err)
	}
	cfg = draftConfig("gw-1", 1)
	cfg.Epoch = 0
	if _, err := New(cfg, 0); err != nil {
		t.Fatalf("a single node needs no epoch: %v", err)
	}
}

func TestNoRepliesEndInFetchTimeout(t *testing.T) {
	c := newCluster(t, "tenant-small", 10)
	req := c.nonHolder()
	now := time.Minute
	req.Reserve("tenant-small", Tokens(1286), now)
	sent := 0
	for {
		c.collect(req)
		sent += len(c.held)
		c.held = nil
		if len(c.done) > 0 {
			break
		}
		wake, ok := req.NextWake()
		if !ok {
			t.Fatal("no wake while a ticket is pending")
		}
		req.Expire(wake)
	}
	d := c.done[0].Decision
	want := min(3, int((DefaultFetchDeadline+DefaultAttemptTimeout-1)/DefaultAttemptTimeout))
	if d.Reason != ReasonFetchTimeout || sent != want {
		t.Fatalf("got %+v after %d attempts, want fetch_timeout after %d", d, sent, want)
	}
	if _, ok := req.NextWake(); ok {
		t.Fatal("a wake is still set after the ticket finished")
	}
}

func TestDeadlineCapsTheAttempts(t *testing.T) {
	cfg := draftConfig("gw-1", 10)
	cfg.FetchDeadline = 7 * time.Millisecond
	cfg.AttemptTimeout = 5 * time.Millisecond
	plans, _ := PlanTenants(cfg)
	for _, p := range plans {
		if p.ID == "tenant-small" {
			cfg.Self = p.Ranked[9]
		}
	}
	req, _ := New(cfg, 0)
	req.Reserve("tenant-small", Tokens(1286), 0)
	attempts := len(req.Drain().Out)
	decisions := 0
	for {
		wake, ok := req.NextWake()
		if !ok {
			break
		}
		if wake > 7*time.Millisecond {
			t.Fatalf("an attempt runs past the deadline: %v", wake)
		}
		req.Expire(wake)
		r := req.Drain()
		attempts += len(r.Out)
		decisions += len(r.Done)
		if len(r.Done) > 0 {
			if r.Done[0].Decision.Reason != ReasonFetchTimeout || wake != 7*time.Millisecond {
				t.Fatalf("got %+v at %v", r.Done[0], wake)
			}
		}
	}
	if attempts != 2 || decisions != 1 {
		t.Fatalf("%d attempts and %d decisions in a 7 ms deadline with 5 ms attempts, want 2 and 1", attempts, decisions)
	}
}

func TestDuplicateTakeReqSubtractsOnce(t *testing.T) {
	c := newCluster(t, "tenant-tiny", 5)
	h, req := c.holder(0), c.nonHolder()
	now := time.Minute
	req.Reserve("tenant-tiny", Tokens(300), now)
	c.collect(req)
	ask := c.pop()
	c.deliver(ask, now)
	c.deliver(ask, now)
	if got := h.tenants["tenant-tiny"].bucket.Level(now); got != Tokens(700) {
		t.Fatalf("level %d after a duplicated take_req, want 700", got)
	}
	if len(c.held) != 2 || c.held[0].out.Msg != c.held[1].out.Msg {
		t.Fatalf("want the stored reply resent, got %+v", c.held)
	}
	c.run(now)
	if len(c.done) != 1 {
		t.Fatalf("one ticket, %d decisions", len(c.done))
	}
}

func TestDedupForgetsAfterTheWindow(t *testing.T) {
	c := newCluster(t, "tenant-tiny", 5)
	h, req := c.holder(0), c.nonHolder()
	now := time.Minute
	req.Reserve("tenant-tiny", Tokens(300), now)
	c.collect(req)
	ask := c.pop()
	c.deliver(ask, now)
	c.held = nil
	c.deliver(ask, now+DedupWindow-1)
	if got := h.Counters(); got.Duplicates != 1 || got.TakesGranted != 1 {
		t.Fatalf("inside the window the copy must be a duplicate: %+v", got)
	}
	c.deliver(ask, now+DedupWindow)
	if got := h.Counters(); got.Duplicates != 1 || got.TakesGranted != 2 {
		t.Fatalf("a copy older than the window is treated as new (documented limit): %+v", got)
	}
}

func TestStaleEpochsAreIgnored(t *testing.T) {
	c := newCluster(t, "tenant-tiny", 5)
	h, req := c.holder(0), c.nonHolder()
	now := time.Minute
	req.Reserve("tenant-tiny", Tokens(300), now)
	c.collect(req)
	c.run(now)
	req.Reconcile("tenant-tiny", Tokens(300), 0, now)
	c.collect(req)
	settle := c.pop()

	cfg := draftConfig(h.Self(), 5)
	cfg.Epoch = h.Epoch() + 1000
	cfg.LoanTTL = NoLoans
	restarted, _ := New(cfg, now)
	c.nodes[h.Self()] = restarted
	c.deliver(settle, now)
	if restarted.Counters().StaleEpoch != 1 || restarted.tenants["tenant-tiny"].bucket.Level(now) != 0 {
		t.Fatalf("a settle for the old boot was applied: %+v", restarted.Counters())
	}

	req.Reserve("tenant-tiny", Tokens(1), now)
	c.collect(req)
	ask := c.pop()
	cfgReq := draftConfig(req.Self(), 5)
	cfgReq.Epoch = req.Epoch() + 1000
	cfgReq.LoanTTL = NoLoans
	reqRestarted, _ := New(cfgReq, now)
	c.deliver(ask, now+time.Minute)
	c.nodes[req.Self()] = reqRestarted
	c.run(now + time.Minute)
	if reqRestarted.Counters().StaleEpoch != 1 || len(c.done) != 1 {
		t.Fatalf("a reply for the old boot was used: %+v, done %+v", reqRestarted.Counters(), c.done)
	}
}

func TestMessagesFromStrangersAreIgnored(t *testing.T) {
	c := newCluster(t, "tenant-tiny", 5)
	h := c.holder(0)
	base := wire.Msg{V: wire.Version, Ty: wire.TakeReq, From: "gw-99", T: "tenant-tiny", Seq: 1, N: 1}
	h.Receive(base, time.Minute)
	self := base
	self.From = h.Self()
	h.Receive(self, time.Minute)
	unknown := base
	unknown.From, unknown.T = c.nonHolder().Self(), "nobody"
	h.Receive(unknown, time.Minute)
	broken := base
	broken.From, broken.N = c.nonHolder().Self(), 0
	h.Receive(broken, time.Minute)
	got := h.Counters()
	if got.UnknownSender != 2 || got.UnknownTenant != 1 || got.BadMessage != 1 || len(h.Drain().Out) != 0 {
		t.Fatalf("counters %+v", got)
	}
}

func TestNonHolderAnswersDenyAndIgnoresSettles(t *testing.T) {
	c := newCluster(t, "tenant-tiny", 5)
	other, asker := c.nonHolder(), c.holder(0)
	other.Receive(wire.Msg{V: wire.Version, Ty: wire.TakeReq, From: asker.Self(), Ep: asker.Epoch(), T: "tenant-tiny", Seq: 1, N: 1}, 0)
	r := other.Drain()
	if len(r.Out) != 1 || r.Out[0].Msg.OK {
		t.Fatalf("want a deny, got %+v", r.Out)
	}
	other.Receive(wire.Msg{V: wire.Version, Ty: wire.Settle, From: asker.Self(), Ep: asker.Epoch(), T: "tenant-tiny", Seq: 2, ToEp: other.Epoch(), D: 5}, 0)
	if other.Counters().NotHolder != 2 {
		t.Fatalf("counters %+v", other.Counters())
	}
}

func TestAskOrderSpreadsTheFirstHolder(t *testing.T) {
	plans, _ := PlanTenants(draftConfig("gw-1", 10))
	for _, p := range plans {
		firsts := map[string]bool{}
		for _, self := range nodeNames(10) {
			order := askOrder(p, self)
			want := p.K
			if p.IsHolder(self) {
				want--
			}
			if len(order) != want {
				t.Fatalf("%s from %s: order %v", p.ID, self, order)
			}
			for _, o := range order {
				if o == self || !p.IsHolder(o) {
					t.Fatalf("%s from %s: bad entry %s", p.ID, self, o)
				}
			}
			if len(order) > 0 {
				firsts[order[0]] = true
			}
		}
		if p.K >= 3 && len(firsts) < 2 {
			t.Errorf("%s: every node asks %v first", p.ID, firsts)
		}
	}
}

func TestUnsafeStartFullIsFull(t *testing.T) {
	cfg := draftConfig("gw-1", 1)
	cfg.UnsafeStartFull = true
	n, _ := New(cfg, 0)
	if d, _ := n.Reserve("tenant-tiny", Tokens(1000), 0); !d.Allowed {
		t.Fatalf("the broken variant should start full: %+v", d)
	}
}

func TestWireLimitsMatchConfigLimits(t *testing.T) {
	if wire.MaxNodeIDBytes != MaxNodeIDBytes || wire.MaxTenantIDBytes != MaxTenantIDBytes {
		t.Fatal("wire and config disagree on ID limits; a valid config could produce unsendable messages")
	}
}

func TestFetchConfigValidation(t *testing.T) {
	for _, cfg := range []Config{
		{Self: "a", Nodes: []string{"a"}, FetchDeadline: -2},
		{Self: "a", Nodes: []string{"a"}, AttemptTimeout: -1},
	} {
		if _, err := PlanTenants(cfg); err == nil {
			t.Fatalf("accepted %+v", cfg)
		}
	}
	if _, err := PlanTenants(Config{Self: "a", Nodes: []string{"a"}, FetchDeadline: NoFetch}); err != nil {
		t.Fatal(err)
	}
}

func TestDeadHoldersAreAskedLast(t *testing.T) {
	c := newCluster(t, "tenant-small", 10)
	req := c.nonHolder()
	order := req.AskOrder("tenant-small")
	req.SetAlive(order[0], false)
	req.SetAlive("gw-99", false)
	req.SetAlive(req.Self(), false)
	got := req.AskOrder("tenant-small")
	if got[len(got)-1] != order[0] || got[0] != order[1] || len(got) != len(order) {
		t.Fatalf("a dead holder should move to the end: before %v, after %v", order, got)
	}
	now := time.Minute
	c.fill(now)
	req.Reserve("tenant-small", Tokens(1286), now)
	c.collect(req)
	if c.held[0].out.To != order[1] {
		t.Fatalf("the first take went to %s, want the first live holder %s", c.held[0].out.To, order[1])
	}
	req.SetAlive(order[0], true)
	if again := req.AskOrder("tenant-small"); again[0] != order[0] {
		t.Fatalf("a holder back alive should return to its place: %v", again)
	}
}

func TestCraftedTakeRespIsIgnored(t *testing.T) {
	c := newCluster(t, "tenant-small", 10)
	tiny, _ := c.nodes["gw-1"].Plan("tenant-tiny")
	var req *Node
	for _, id := range c.plan.Ranked[3:] {
		if !tiny.IsHolder(id) {
			req = c.nodes[id]
			break
		}
	}
	now := time.Hour
	req.Reserve("tenant-small", Tokens(300), now)
	c.collect(req)
	ask := c.pop()
	asked := ask.out.To
	other := ""
	for _, h := range c.plan.Holders() {
		if h != asked {
			other = h
		}
	}
	base := wire.Msg{V: wire.Version, Ty: wire.TakeResp, From: asked, Ep: c.nodes[asked].Epoch(), T: "tenant-small", Re: ask.out.Msg.Seq, ReEp: req.Epoch(), OK: true, N: int64(Tokens(300)), Lvl: 1}
	wrongTenant := base
	wrongTenant.T = "tenant-tiny"
	wrongHolder := base
	wrongHolder.From, wrongHolder.Ep = other, c.nodes[other].Epoch()
	wrongAmount := base
	wrongAmount.N = int64(Tokens(299))
	for name, m := range map[string]wire.Msg{"wrong tenant": wrongTenant, "wrong holder": wrongHolder, "wrong amount": wrongAmount} {
		req.Receive(m, now)
		r := req.Drain()
		if len(r.Done) != 0 || len(r.Out) != 0 || req.tenants["tenant-tiny"].hasTarget || req.tenants["tenant-small"].hasTarget {
			t.Fatalf("%s: a crafted grant was used: %+v", name, r)
		}
	}
	if req.Counters().Unmatched != 3 {
		t.Fatalf("counters %+v", req.Counters())
	}
}

func snapshotLevels(c *cluster, now time.Duration) map[string]Milli {
	out := map[string]Milli{}
	for id, n := range c.nodes {
		for tn, ts := range n.tenants {
			if ts.bucket != nil {
				out[id+"/"+tn] = ts.bucket.Level(now)
			}
		}
	}
	return out
}

func diffLevels(before, after map[string]Milli) map[string]Milli {
	out := map[string]Milli{}
	for k, v := range after {
		if v != before[k] {
			out[k] = v - before[k]
		}
	}
	return out
}

func TestForwardedSettleGoesOnlyToItsGranter(t *testing.T) {
	c := newCluster(t, "tenant-tiny", 10)
	small, _ := c.nodes["gw-1"].Plan("tenant-small")
	var req *Node
	for _, id := range nodeNames(10) {
		if !c.plan.IsHolder(id) && !small.IsHolder(id) {
			req = c.nodes[id]
			break
		}
	}
	now := fullAt(req) + time.Minute
	c.fill(now)
	for _, h := range small.Holders() {
		c.nodes[h].tenants["tenant-small"].bucket.refill(now)
	}
	granter := map[string]held{}
	for _, tn := range []string{"tenant-tiny", "tenant-small"} {
		req.Reserve(tn, Tokens(200), now)
		c.collect(req)
		ask := c.pop()
		c.deliver(ask, now)
		grant := c.pop()
		granter[tn] = grant
		c.deliver(grant, now)
	}
	for _, tc := range []struct {
		tn     string
		actual Milli
	}{{"tenant-tiny", Tokens(50)}, {"tenant-small", Tokens(80)}, {"tenant-tiny", Tokens(260)}, {"tenant-small", Tokens(290)}} {
		before := snapshotLevels(c, now)
		s, err := req.Reconcile(tc.tn, Tokens(200), tc.actual, now)
		if err != nil || !s.Forwarded {
			t.Fatalf("%+v %v", s, err)
		}
		c.collect(req)
		settle := c.pop()
		g := granter[tc.tn]
		if settle.out.To != g.from || settle.out.Msg.ToEp != c.nodes[g.from].Epoch() || settle.out.Msg.T != tc.tn {
			t.Fatalf("settle for %s went to %s ep %d, granter %s ep %d", tc.tn, settle.out.To, settle.out.Msg.ToEp, g.from, c.nodes[g.from].Epoch())
		}
		c.deliver(settle, now)
		d := diffLevels(before, snapshotLevels(c, now))
		want := Tokens(200) - tc.actual
		if len(d) != 1 || d[g.from+"/"+tc.tn] != want {
			t.Fatalf("%s actual %d: level changes %v, want only %s/%s by %d", tc.tn, tc.actual, d, g.from, tc.tn, want)
		}
	}
}

func TestLostExtraChargesAreCountedInTokens(t *testing.T) {
	c := newCluster(t, "tenant-small", 10)
	req := c.nonHolder()
	now := fullAt(req) + time.Minute
	c.fill(now)
	if d, err := req.Reserve("tenant-small", Tokens(200), now); err != nil || !d.Pending {
		t.Fatalf("%+v %v", d, err)
	}
	c.collect(req)
	c.deliver(c.pop(), now)
	grant := c.pop()
	c.deliver(grant, now)
	cfg := draftConfig(grant.from, 10)
	cfg.Epoch = 999
	restarted, err := New(cfg, now)
	if err != nil {
		t.Fatal(err)
	}
	c.nodes[grant.from] = restarted
	if s, err := req.Reconcile("tenant-small", Tokens(200), Tokens(260), now); err != nil || !s.Forwarded {
		t.Fatalf("%+v %v", s, err)
	}
	c.collect(req)
	settle := c.pop()
	c.deliver(settle, now)
	c.deliver(settle, now)
	if got := restarted.Counters(); got.ChargesLost != Tokens(60) || got.StaleEpoch != 1 || got.Duplicates != 1 {
		t.Fatalf("a 60-token charge to the old boot, delivered twice: %+v", got)
	}
	idle := c.nodes[c.plan.Ranked[len(c.plan.Ranked)-2]]
	if s, err := idle.Reconcile("tenant-small", Tokens(100), Tokens(130), now); err != nil || !s.Lost {
		t.Fatalf("%+v %v", s, err)
	}
	if got := idle.Counters().ChargesLost; got != Tokens(30) {
		t.Fatalf("a requester with no holder to send to loses 30 tokens of charge, counted %d milli", got)
	}
}

func TestTheRequesterCountsEachTakeAttemptOnce(t *testing.T) {
	const tn = "tenant-small"
	c := newCluster(t, tn, 10)
	now := time.Minute
	c.fill(now)
	req := c.nonHolder()
	order := req.AskOrder(tn)
	if len(order) < 3 {
		t.Fatalf("want at least 3 holders for %s on 10 nodes, got %v", tn, order)
	}
	c.nodes[order[0]].tenants[tn].bucket.level = 0
	req.Reserve(tn, Tokens(1286), now)
	c.collect(req)
	c.deliver(c.pop(), now)
	c.deliver(c.pop(), now)
	slow := c.pop()
	at := now + DefaultAttemptTimeout
	req.Expire(at)
	c.collect(req)
	c.run(at)
	if len(c.done) != 1 || c.done[0].Decision.Reason != ReasonTake {
		t.Fatalf("a deny, a timeout, then a grant should admit by take: %+v", c.done)
	}
	c.deliver(slow, at)
	c.deliver(c.pop(), at)
	got := req.Counters()
	if got.TakesSent != 3 || got.TakesRefused != 1 || got.AttemptTimeouts != 1 || got.TakesAccepted != 1 || got.LateGrantsReturned != 1 {
		t.Fatalf("want 3 attempts, each counted once at the requester: 1 denied, 1 timed out (its late grant returned, not counted as granted), 1 granted; got %+v", got)
	}
}
