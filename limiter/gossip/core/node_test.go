package core

import (
	"errors"
	"testing"
	"time"
)

func holderAndNonHolder(t *testing.T, tenant string, n int) (*Node, *Node) {
	t.Helper()
	plans, err := PlanTenants(draftConfig("gw-1", n))
	if err != nil {
		t.Fatal(err)
	}
	var p TenantPlan
	for _, pl := range plans {
		if pl.ID == tenant {
			p = pl
		}
	}
	holder, err := New(draftConfig(p.Ranked[0], n), 0)
	if err != nil {
		t.Fatal(err)
	}
	other, err := New(draftConfig(p.Ranked[n-1], n), 0)
	if err != nil {
		t.Fatal(err)
	}
	return holder, other
}

func TestNewHolderStartsEmpty(t *testing.T) {
	holder, _ := holderAndNonHolder(t, "tenant-tiny", 5)
	d, err := holder.Reserve("tenant-tiny", Tokens(300), 0)
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed || d.Reason != ReasonOverQuota || d.RetryAfter <= 0 {
		t.Fatalf("a fresh holder admitted or gave no retry hint: %+v", d)
	}
}

func TestHolderAdmitsLocallyAfterRefill(t *testing.T) {
	holder, _ := holderAndNonHolder(t, "tenant-tiny", 5)
	d, err := holder.Reserve("tenant-tiny", Tokens(300), fullAt(holder))
	if err != nil {
		t.Fatal(err)
	}
	if !d.Allowed || d.Reason != ReasonLocal || d.Remaining != Tokens(700) {
		t.Fatalf("got %+v, want local admit leaving 700 tokens", d)
	}
}

func TestNonHolderNeedsFetchWhenFetchIsOff(t *testing.T) {
	cfg := draftConfig("gw-1", 5)
	cfg.FetchDeadline = NoFetch
	plans, _ := PlanTenants(cfg)
	for _, p := range plans {
		if p.ID == "tenant-tiny" {
			cfg.Self = p.Ranked[4]
		}
	}
	other, err := New(cfg, 0)
	if err != nil {
		t.Fatal(err)
	}
	d, err := other.Reserve("tenant-tiny", Tokens(300), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed || d.Reason != ReasonFetchNeeded {
		t.Fatalf("got %+v, want fetch_needed", d)
	}
}

func TestUnadmittableAndUnknown(t *testing.T) {
	holder, _ := holderAndNonHolder(t, "tenant-tiny", 5)
	d, _ := holder.Reserve("tenant-tiny", Tokens(1001), time.Hour)
	if d.Allowed || d.Reason != ReasonUnadmittable {
		t.Fatalf("bigger than a holder: got %+v", d)
	}
	d, _ = holder.Reserve("nobody", Tokens(1), time.Hour)
	if d.Allowed || d.Reason != ReasonUnknownTenant {
		t.Fatalf("unknown tenant: got %+v", d)
	}
	if _, err := holder.Reserve("tenant-tiny", -1, 0); !errors.Is(err, ErrNegativeAmount) {
		t.Fatalf("negative reserve: err %v", err)
	}
	_, other := holderAndNonHolder(t, "tenant-tiny", 5)
	if _, err := other.Reserve("tenant-tiny", 0, time.Hour); !errors.Is(err, ErrZeroAmount) || len(other.Drain().Out) != 0 {
		t.Fatalf("zero reserve at a non-holder: err %v; it must not queue an invalid take_req", err)
	}
	if _, err := holder.Reconcile("nobody", 1, 1, 0); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("reconcile unknown: err %v", err)
	}
	if _, err := holder.Reconcile("tenant-tiny", 1, -1, 0); !errors.Is(err, ErrNegativeAmount) {
		t.Fatalf("reconcile negative: err %v", err)
	}
}

func TestReconcileAtAHolder(t *testing.T) {
	holder, _ := holderAndNonHolder(t, "tenant-tiny", 5)
	now := fullAt(holder)
	holder.Reserve("tenant-tiny", Tokens(518), now)
	s, err := holder.Reconcile("tenant-tiny", Tokens(518), Tokens(298), now)
	if err != nil || !s.Local || s.Delta != Tokens(220) || s.Applied != Tokens(220) {
		t.Fatalf("refund: %+v, %v", s, err)
	}
	if got := holder.tenants["tenant-tiny"].bucket.Level(now); got != Tokens(702) {
		t.Fatalf("after refund: %d, want %d", got, Tokens(702))
	}
	if s, _ := holder.Reconcile("tenant-tiny", Tokens(0), Tokens(800), now); s.Applied != -Tokens(800) {
		t.Fatalf("charge applied %d, want %d", s.Applied, -Tokens(800))
	}
	if got := holder.tenants["tenant-tiny"].bucket.Level(now); got != -Tokens(98) {
		t.Fatalf("after extra charge: %d, want %d", got, -Tokens(98))
	}
	if s, _ := holder.Reconcile("tenant-tiny", Tokens(5000), 0, now); s.Applied != Tokens(1098) {
		t.Fatalf("capped refund applied %d, want %d (only up to capacity)", s.Applied, Tokens(1098))
	}
	if got := holder.tenants["tenant-tiny"].bucket.Level(now); got != Tokens(1000) {
		t.Fatalf("refund above capacity: %d, want capacity %d", got, Tokens(1000))
	}
}

func TestReconcileAtANonHolderWithoutATargetIsLost(t *testing.T) {
	_, other := holderAndNonHolder(t, "tenant-tiny", 5)
	s, err := other.Reconcile("tenant-tiny", Tokens(518), Tokens(298), 0)
	if err != nil || s.Local || s.Forwarded || !s.Lost || s.Delta != Tokens(220) {
		t.Fatalf("got %+v, %v; want a lost delta of 220 tokens", s, err)
	}
	if other.Counters().SettlesLost != 1 || len(other.Drain().Out) != 0 {
		t.Fatal("a settle with no target must be counted and not sent")
	}
	if s, _ := other.Reconcile("tenant-tiny", Tokens(5), Tokens(5), 0); s != (Settlement{}) {
		t.Fatalf("zero delta: %+v", s)
	}
}

func TestStatsDescribeTheSplit(t *testing.T) {
	holder, other := holderAndNonHolder(t, "tenant-tiny", 5)
	for _, s := range holder.Stats(fullAt(holder)) {
		if s.Tenant == "tenant-tiny" && (!s.Holder || s.Capacity != Tokens(1000) || s.Level != Tokens(1000) || s.K != 1) {
			t.Fatalf("holder stats: %+v", s)
		}
	}
	for _, s := range other.Stats(time.Minute) {
		if s.Tenant == "tenant-tiny" && (s.Holder || s.Capacity != 0 || len(s.Holders) != 1) {
			t.Fatalf("non-holder stats: %+v", s)
		}
	}
}

func TestEveryTenantHasExactlyKHoldersAcrossTheCluster(t *testing.T) {
	const n = 10
	count := map[string]int{}
	for _, self := range nodeNames(n) {
		node, err := New(draftConfig(self, n), 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range node.Stats(0) {
			if s.Holder {
				count[s.Tenant]++
			}
			if s.K != len(s.Holders) {
				t.Fatalf("%s %s: K=%d but %d holders", self, s.Tenant, s.K, len(s.Holders))
			}
		}
	}
	want := map[string]int{"tenant-large": 10, "tenant-medium": 10, "tenant-small": 3, "tenant-tiny": 1}
	for tenant, k := range want {
		if count[tenant] != k {
			t.Errorf("%s: %d nodes think they hold it, want %d", tenant, count[tenant], k)
		}
	}
}

func TestPlanAndSelfAreCopies(t *testing.T) {
	holder, _ := holderAndNonHolder(t, "tenant-small", 10)
	p, ok := holder.Plan("tenant-small")
	if !ok || p.K != 3 || !p.IsHolder(holder.Self()) {
		t.Fatalf("plan %+v, ok %v, self %s", p, ok, holder.Self())
	}
	p.Ranked[0] = "changed"
	again, _ := holder.Plan("tenant-small")
	if again.Ranked[0] == "changed" {
		t.Fatal("Plan returned the node's own slice")
	}
	if _, ok := holder.Plan("nobody"); ok {
		t.Fatal("plan for an unknown tenant")
	}
}
