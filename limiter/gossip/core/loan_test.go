package core

import (
	"math"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/wire"
)

const large = "tenant-large"

func loanCluster(t *testing.T) (*cluster, *Node, *Node) {
	t.Helper()
	c := newClusterWith(t, large, 5, func(cfg *Config) { cfg.LoanAfter = 1 })
	b := c.holder(0)
	lender := c.nodes[b.AskOrder(large)[0]]
	return c, b, lender
}

func bucketOf(n *Node) *Bucket { return n.tenants[large].bucket }

func borrowOnce(t *testing.T, c *cluster, b *Node, now time.Duration) {
	t.Helper()
	c.fill(now)
	bucketOf(b).level = 0
	d, _ := b.Reserve(large, Tokens(1286), now)
	if !d.Pending {
		t.Fatalf("an empty holder should fetch: %+v", d)
	}
	c.collect(b)
	if len(c.held) != 2 || c.held[0].out.Msg.Ty != wire.LoanReq || c.held[1].out.Msg.Ty != wire.TakeReq {
		t.Fatalf("want loan_req then take_req, got %+v", c.held)
	}
	c.run(now)
	if b.tenants[large].loan == nil {
		t.Fatalf("no loan accepted: %+v", b.Counters())
	}
}

func TestLoanIsGrantedUsedAndReturned(t *testing.T) {
	c, b, lender := loanCluster(t)
	now := fullAt(lender)
	borrowOnce(t, c, b, now)
	if got := bucketOf(lender); got.Lent() != Tokens(2572) || got.Level(now) != Tokens(12000-1286-2572) {
		t.Fatalf("lender: lent %d level %d", got.Lent(), got.Level(now))
	}
	if d, _ := b.Reserve(large, Tokens(1286), now+time.Millisecond); !d.Allowed || d.Reason != ReasonLoan || d.Remaining != Tokens(1286) {
		t.Fatalf("want a loan admit leaving 1286, got %+v", d)
	}
	useUntil := now + DefaultLoanTTL
	if wake, ok := b.NextWake(); !ok || wake != useUntil {
		t.Fatalf("borrower wake %v %v, want the loan's end %v", wake, ok, useUntil)
	}
	if d, _ := b.Reserve(large, Tokens(1000), useUntil); d.Reason == ReasonLoan {
		t.Fatal("a loan was used at its expiry time; expiry must be checked at use")
	}
	c.held = nil
	b.Expire(useUntil)
	c.collect(b)
	var ret held
	for _, h := range c.held {
		if h.out.Msg.Ty == wire.LoanReturn {
			ret = h
		}
	}
	if ret.out.Msg.R != int64(Tokens(1286)) || ret.out.To != lender.Self() || b.tenants[large].loan != nil {
		t.Fatalf("want the 1286 left returned to the lender, got %+v", ret)
	}
	before := bucketOf(lender).Level(useUntil)
	c.deliver(ret, useUntil)
	if got := bucketOf(lender); got.Lent() != 0 || got.Level(useUntil) != min(before+Tokens(1286), Tokens(12000)) {
		t.Fatalf("after the return: lent %d level %d (before %d)", got.Lent(), got.Level(useUntil), before)
	}
	c.deliver(ret, useUntil)
	if lender.Counters().LoanReturnsApplied != 1 || lender.Counters().LoanReturnsIgnored != 1 {
		t.Fatalf("a duplicated return must be ignored: %+v", lender.Counters())
	}
}

func TestLenderRestoresEmptyAtRestoreTimeAndIgnoresALaterReturn(t *testing.T) {
	c, b, lender := loanCluster(t)
	now := time.Minute
	borrowOnce(t, c, b, now)
	restoreAt := now + time.Duration(float64(DefaultLoanTTL)*(1+DefaultLoanMargin))
	if wake, ok := lender.NextWake(); !ok || wake != restoreAt {
		t.Fatalf("lender wake %v %v, want %v", wake, ok, restoreAt)
	}
	lender.Expire(restoreAt - 1)
	if bucketOf(lender).Lent() == 0 {
		t.Fatal("restored before restoreAt")
	}
	level := bucketOf(lender).Level(restoreAt)
	lender.Expire(restoreAt)
	if got := bucketOf(lender); got.Lent() != 0 || got.Level(restoreAt) != level {
		t.Fatalf("restore must return capacity empty: lent %d level %d, want level %d", got.Lent(), got.Level(restoreAt), level)
	}
	lender.Receive(wire.Msg{V: wire.Version, Ty: wire.LoanReturn, From: b.Self(), Ep: b.Epoch(), T: large, ToEp: lender.Epoch(), Loan: 1, R: int64(Tokens(2572))}, restoreAt)
	if got := bucketOf(lender).Level(restoreAt); got != level || lender.Counters().LoanReturnsIgnored != 1 {
		t.Fatalf("a return after the restore was applied: level %d, counters %+v", got, lender.Counters())
	}
}

func TestLateLoanGrantIsReturnedWhole(t *testing.T) {
	c, b, lender := loanCluster(t)
	now := time.Minute
	c.fill(now)
	bucketOf(b).level = 0
	b.Reserve(large, Tokens(1286), now)
	c.collect(b)
	c.deliver(c.pop(), now)
	c.held = c.held[1:]
	grant := c.pop()
	c.deliver(grant, now+DefaultLoanTTL)
	ret := c.pop()
	if b.Counters().LateLoanGrants != 1 || b.tenants[large].loan != nil || ret.out.Msg.Ty != wire.LoanReturn || ret.out.Msg.R != int64(Tokens(2572)) {
		t.Fatalf("a grant at s+T must be returned whole, never used: %+v, %+v", b.Counters(), ret.out.Msg)
	}
	c.deliver(ret, now+DefaultLoanTTL)
	if bucketOf(lender).Lent() != 0 {
		t.Fatal("the late return did not restore the lender")
	}
}

func TestLenderKeepsItsReserveAndNeverLendsBorrowedTokens(t *testing.T) {
	c, b, lender := loanCluster(t)
	now := time.Minute
	c.fill(now)
	bucketOf(lender).level = Tokens(1286 + 2572 - 1)
	bucketOf(b).level = 0
	b.Reserve(large, Tokens(1286), now)
	c.collect(b)
	c.run(now)
	if lender.Counters().LoansDenied != 1 || b.Counters().LoansRefused != 1 || b.tenants[large].loan != nil {
		t.Fatalf("lent into the n_max reserve: lender %+v borrower %+v", lender.Counters(), b.Counters())
	}
	c2, b2, lender2 := loanCluster(t)
	borrowOnce(t, c2, b2, now)
	bucketOf(b2).level = 0
	asker := c2.nodes[lender2.Self()]
	b2.Receive(wire.Msg{V: wire.Version, Ty: wire.LoanReq, From: asker.Self(), Ep: asker.Epoch(), T: large, Seq: 999, A: int64(Tokens(1000)), TTL: 2000}, now)
	if b2.Counters().LoansDenied != 1 {
		t.Fatalf("lent borrowed tokens: %+v", b2.Counters())
	}
}

func TestOneOutstandingLoanRequestPerTenant(t *testing.T) {
	c, b, _ := loanCluster(t)
	now := time.Minute
	c.fill(now)
	bucketOf(b).level = 0
	b.Reserve(large, Tokens(1286), now)
	b.Reserve(large, Tokens(1286), now+time.Millisecond)
	c.collect(b)
	loanReqs := 0
	for _, h := range c.held {
		if h.out.Msg.Ty == wire.LoanReq {
			loanReqs++
		}
	}
	if loanReqs != 1 || b.Counters().LoansRequested != 1 {
		t.Fatalf("want one outstanding loan request, got %d", loanReqs)
	}
}

func TestDuplicateLoanMessagesActOnce(t *testing.T) {
	c, b, lender := loanCluster(t)
	now := time.Minute
	c.fill(now)
	bucketOf(b).level = 0
	b.Reserve(large, Tokens(1286), now)
	c.collect(b)
	ask := c.pop()
	c.held = nil
	c.deliver(ask, now)
	c.deliver(ask, now)
	if bucketOf(lender).Lent() != Tokens(2572) || lender.Counters().Duplicates != 1 {
		t.Fatalf("a duplicated loan_req lent twice: lent %d", bucketOf(lender).Lent())
	}
	c.run(now)
	if b.Counters().LoansAccepted != 1 || b.Counters().Unmatched != 1 || b.tenants[large].loan.tokens != Tokens(2572) {
		t.Fatalf("a duplicated grant was used twice: %+v", b.Counters())
	}
}

func TestLoanReturnsAreCheckedAndCapped(t *testing.T) {
	c, b, lender := loanCluster(t)
	now := time.Minute
	borrowOnce(t, c, b, now)
	stranger := c.holder(1)
	if stranger == lender {
		stranger = c.holder(2)
	}
	base := wire.Msg{V: wire.Version, Ty: wire.LoanReturn, From: b.Self(), Ep: b.Epoch(), T: large, ToEp: lender.Epoch() + 1, Loan: 1, R: 1}
	lender.Receive(base, now)
	wrong := base
	wrong.ToEp, wrong.From, wrong.Ep = lender.Epoch(), stranger.Self(), stranger.Epoch()
	lender.Receive(wrong, now)
	if lender.Counters().StaleEpoch != 1 || lender.Counters().LoanReturnsIgnored != 1 || bucketOf(lender).Lent() == 0 {
		t.Fatalf("a stale or foreign return was applied: %+v", lender.Counters())
	}
	bucketOf(lender).level = 0
	huge := base
	huge.ToEp, huge.R = lender.Epoch(), int64(Tokens(9000))
	lender.Receive(huge, now)
	if got := bucketOf(lender).Level(now); got != Tokens(2572) {
		t.Fatalf("a return may give back at most what was lent: level %d", got)
	}
}

func TestQuarantineBlocksTheBaseShareAfterBoot(t *testing.T) {
	cfg := draftConfig("gw-1", 5)
	cfg.UnsafeStartFull = true
	n, err := New(cfg, 0)
	if err != nil {
		t.Fatal(err)
	}
	q := time.Duration(float64(DefaultLoanTTL) * (1 + DefaultLoanMargin))
	d, _ := n.Reserve(large, Tokens(1286), q-1)
	if d.Reason == ReasonLocal {
		t.Fatalf("admitted from the base share during quarantine: %+v", d)
	}
	n.Drain()
	asker := "gw-2"
	n.Receive(wire.Msg{V: wire.Version, Ty: wire.TakeReq, From: asker, Ep: 7, T: large, Seq: 1, N: int64(Tokens(10))}, q-1)
	n.Receive(wire.Msg{V: wire.Version, Ty: wire.LoanReq, From: asker, Ep: 7, T: large, Seq: 2, A: int64(Tokens(10)), TTL: 2000}, q-1)
	out := n.Drain().Out
	if len(out) != 2 {
		t.Fatalf("want a deny for the take and the loan, got %d replies", len(out))
	}
	for _, o := range out {
		if o.Msg.OK {
			t.Fatalf("granted during quarantine: %+v", o.Msg)
		}
	}
	if d, _ := n.Reserve(large, Tokens(1286), q); d.Reason != ReasonLocal {
		t.Fatalf("still blocked after the quarantine: %+v", d)
	}
	cfg.UnsafeNoQuarantine = true
	free, _ := New(cfg, 0)
	if d, _ := free.Reserve(large, Tokens(1286), 0); d.Reason != ReasonLocal {
		t.Fatalf("the broken variant should skip quarantine: %+v", d)
	}
}

func TestLoanConfigValidation(t *testing.T) {
	base := draftConfig("gw-1", 5)
	for name, tweak := range map[string]func(*Config){
		"negative ttl":     func(c *Config) { c.LoanTTL = -2 },
		"margin NaN":       func(c *Config) { c.LoanMargin = math.NaN() },
		"huge fetch":       func(c *Config) { c.FetchDeadline = DedupWindow + 1 },
		"huge attempt":     func(c *Config) { c.AttemptTimeout = DedupWindow + 1 },
		"bad utf8 node":    func(c *Config) { c.Nodes[1] = "gw-\xff" },
		"bad utf8 ten":     func(c *Config) { c.Tenants = append(c.Tenants, Tenant{ID: "t\xfe", TPM: 5000}) },
		"ttl too long":     func(c *Config) { c.LoanTTL = DedupWindow + 1 },
		"margin above1":    func(c *Config) { c.LoanMargin = 1.5 },
		"chunk negative":   func(c *Config) { c.LoanChunk = -1 },
		"trigger negative": func(c *Config) { c.LoanAfter = -1 },
	} {
		cfg := base
		cfg.Nodes = append([]string(nil), base.Nodes...)
		cfg.Tenants = append([]Tenant(nil), base.Tenants...)
		tweak(&cfg)
		if _, err := New(cfg, 0); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	off := base
	off.LoanTTL = NoLoans
	if n, err := New(off, 0); err != nil || n.quarantined(0) {
		t.Fatalf("loans off: err %v, quarantined %v", err, n.quarantined(0))
	}
}

func TestAStaleEpochLoanGrantIsNeverUsed(t *testing.T) {
	c, b, lender := loanCluster(t)
	now := time.Minute
	c.fill(now)
	bucketOf(b).level = 0
	b.Reserve(large, Tokens(1286), now)
	c.collect(b)
	c.deliver(c.pop(), now)
	c.held = c.held[1:]
	oldGrant := c.pop()
	cfg := draftConfig(b.Self(), 5)
	cfg.Epoch, cfg.LoanAfter = b.Epoch()+1000, 1
	reborn, _ := New(cfg, now)
	c.nodes[b.Self()] = reborn
	reborn.tenants[large].hasTarget = true
	reborn.tenants[large].target = peer{node: lender.Self(), epoch: lender.Epoch()}
	reborn.Reserve(large, Tokens(1286), now+3*time.Second)
	reborn.Drain()
	reborn.Receive(oldGrant.out.Msg, now+3*time.Second)
	if reborn.tenants[large].loan != nil || reborn.Counters().StaleEpoch != 1 {
		t.Fatalf("a grant for the borrower's previous boot was used: loan %+v, counters %+v", reborn.tenants[large].loan, reborn.Counters())
	}
	other := oldGrant.out.Msg
	other.ReEp, other.From = reborn.Epoch(), c.holder(4).Self()
	if other.From == lender.Self() {
		other.From = c.holder(3).Self()
	}
	reborn.Receive(other, now+3*time.Second)
	if reborn.tenants[large].loan != nil || reborn.Counters().Unmatched != 1 {
		t.Fatalf("a grant from a node that wasn't asked was used: %+v", reborn.Counters())
	}
}

func TestHugeGrantedTTLIsCappedNotOverflowed(t *testing.T) {
	c, b, _ := loanCluster(t)
	now := time.Minute
	c.fill(now)
	bucketOf(b).level = 0
	b.Reserve(large, Tokens(1286), now)
	c.collect(b)
	c.deliver(c.pop(), now)
	c.held = c.held[1:]
	grant := c.pop()
	grant.out.Msg.TTL = math.MaxInt64
	c.deliver(grant, now)
	l := b.tenants[large].loan
	if l == nil || l.useUntil != now+DefaultLoanTTL {
		t.Fatalf("a huge granted TTL must be capped at the requested one: %+v, counters %+v", l, b.Counters())
	}
}

func TestTimedOutAttemptsAndLoanRequestsAreForgotten(t *testing.T) {
	c, b, _ := loanCluster(t)
	now := time.Minute
	c.fill(now)
	bucketOf(b).level = 0
	b.Reserve(large, Tokens(1286), now)
	c.collect(b)
	c.held = nil
	for {
		wake, ok := b.NextWake()
		if !ok {
			break
		}
		b.Expire(wake)
		c.collect(b)
		c.held = nil
	}
	if len(b.attempts) == 0 || len(b.loanReqs) == 0 {
		t.Fatal("expected remembered attempts and loan requests inside the window")
	}
	b.Expire(now + DedupWindow + time.Second)
	if len(b.attempts) != 0 || len(b.loanReqs) != 0 || len(b.gaveUp) != 0 || len(b.loanReqQ) != 0 {
		t.Fatalf("tables not pruned after the window: attempts %d, loanReqs %d", len(b.attempts), len(b.loanReqs))
	}
}

func TestALoanGrantOfTheWrongSizeIsReturnedNotUsed(t *testing.T) {
	c, b, _ := loanCluster(t)
	now := time.Minute
	c.fill(now)
	bucketOf(b).level = 0
	b.Reserve(large, Tokens(1286), now)
	c.collect(b)
	ask := c.pop()
	if ask.out.Msg.Ty != wire.LoanReq {
		t.Fatalf("want a loan_req first, got %+v", ask.out.Msg)
	}
	c.held = nil
	c.deliver(ask, now)
	grant := c.pop()
	if grant.out.Msg.Ty != wire.LoanGrant || !grant.out.Msg.OK {
		t.Fatalf("want a loan grant, got %+v", grant.out.Msg)
	}
	grant.out.Msg.A = ask.out.Msg.A * 10
	unmatched := b.Counters().Unmatched
	c.deliver(grant, now)
	if l := b.tenants[large].loan; l != nil {
		t.Fatalf("asked for %d, installed a loan of %d", ask.out.Msg.A, l.tokens)
	}
	if b.Counters().Unmatched != unmatched+1 {
		t.Fatalf("the wrong-size grant was not counted: %+v", b.Counters())
	}
	if len(c.held) != 1 || c.held[0].out.Msg.Ty != wire.LoanReturn || c.held[0].out.Msg.R != grant.out.Msg.A {
		t.Fatalf("the grant should go back whole, got %+v", c.held)
	}
}

func TestTimeGoingBackwardsNeverRevivesALoan(t *testing.T) {
	c, b, _ := loanCluster(t)
	now := time.Minute
	borrowOnce(t, c, b, now)
	useUntil := b.tenants[large].loan.useUntil
	if d, _ := b.Reserve(large, Tokens(1286), useUntil); d.Reason == ReasonLoan {
		t.Fatal("setup: loan used at its expiry")
	}
	if d, _ := b.Reserve(large, Tokens(1286), useUntil-time.Millisecond); d.Reason == ReasonLoan {
		t.Fatalf("a clock that stepped back re-validated a loan already past its end: %+v", d)
	}
}

func TestALoanRequestNobodyAnswersIsCountedOnceWhenForgotten(t *testing.T) {
	c, b, _ := loanCluster(t)
	now := time.Minute
	c.fill(now)
	bucketOf(b).level = 0
	b.Reserve(large, Tokens(1286), now)
	c.collect(b)
	c.held = nil
	b.Expire(now + DedupWindow - time.Millisecond)
	if got := b.Counters().LoansUnanswered; got != 0 {
		t.Fatalf("a loan request still inside the window counted as unanswered: %d", got)
	}
	b.Expire(now + DedupWindow)
	b.Expire(now + DedupWindow + time.Second)
	if got := b.Counters(); got.LoansRequested != 1 || got.LoansUnanswered != 1 {
		t.Fatalf("want 1 loan request, counted unanswered once when forgotten; got %+v", got)
	}

	c2, b2, _ := loanCluster(t)
	borrowOnce(t, c2, b2, now)
	b2.Expire(now + DedupWindow + time.Second)
	if got := b2.Counters(); got.LoansAccepted != 1 || got.LoansUnanswered != 0 {
		t.Fatalf("an answered loan request must not count as unanswered: %+v", got)
	}
}
