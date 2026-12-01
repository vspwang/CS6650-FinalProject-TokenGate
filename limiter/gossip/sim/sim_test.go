package sim

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
)

func draftTenants() []core.Tenant {
	return []core.Tenant{
		{ID: "tenant-large", TPM: 60000, Burst: 60000},
		{ID: "tenant-medium", TPM: 20000},
		{ID: "tenant-small", TPM: 5000},
		{ID: "tenant-tiny", TPM: 1000, MaxTokens: 256},
	}
}

func manyTenants(n int) []core.Tenant {
	out := draftTenants()
	for i := 0; i < n; i++ {
		out = append(out, core.Tenant{ID: fmt.Sprintf("t-small-%03d", i), TPM: 5000})
	}
	return out
}

func mustRun(t *testing.T, cfg Config) Result {
	t.Helper()
	res, err := Run(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func kinds(res Result) map[string]int {
	return res.Kinds
}

func TestSameSeedSameResult(t *testing.T) {
	cfg := Config{Seed: 42, Nodes: 5, Tenants: draftTenants(), Load: 1.5, Duration: 5 * time.Minute, ClockSkew: 0.01}
	a, b := mustRun(t, cfg), mustRun(t, cfg)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("same seed gave different results")
	}
	cfg.Seed = 43
	if c := mustRun(t, cfg); reflect.DeepEqual(a.Tenants, c.Tenants) {
		t.Fatal("different seeds gave identical results")
	}
}

func TestBrokenVariantIsDeterministic(t *testing.T) {
	cfg := Config{Seed: 1, Nodes: 10, Tenants: draftTenants(), Load: 10, Duration: 2 * time.Minute, EveryNodeAlone: true}
	a := mustRun(t, cfg)
	for i := 0; i < 5; i++ {
		if b := mustRun(t, cfg); !reflect.DeepEqual(a, b) {
			t.Fatal("same seed gave different violations")
		}
	}
	if a.ViolationCount == 0 {
		t.Fatal("the variant produced no violations to compare")
	}
}

func TestRejectionReasonsAddUp(t *testing.T) {
	res := mustRun(t, Config{Seed: 11, Nodes: 10, Tenants: draftTenants(), Load: 1, Duration: 30 * time.Minute})
	for _, tr := range res.Tenants {
		sum := 0
		for _, c := range tr.Rejected {
			sum += c
		}
		if tr.Admitted+sum != tr.Offered {
			t.Fatalf("%s: admitted %d + rejected %d != offered %d (%v)", tr.Tenant, tr.Admitted, sum, tr.Offered, tr.Rejected)
		}
	}
}

func TestOneNodeIsExactlyTheReference(t *testing.T) {
	res := mustRun(t, Config{Seed: 1, Nodes: 1, Tenants: draftTenants(), Load: 2, Duration: 10 * time.Minute})
	for _, tr := range res.Tenants {
		if tr.Admitted != tr.RefAdmitted || tr.FalseRejections != 0 {
			t.Fatalf("%s: one node admitted %d, reference %d, false rejections %d", tr.Tenant, tr.Admitted, tr.RefAdmitted, tr.FalseRejections)
		}
	}
	if res.ViolationCount != 0 {
		t.Fatalf("violations: %+v", res.Violations)
	}
}

func TestTenNodesTenMinutesUnderFiveSeconds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		tenants []core.Tenant
		load    float64
	}{
		{"draft tenants, load 1", draftTenants(), 1},
		{"104 tenants, load 3", manyTenants(100), 3},
	} {
		start := time.Now()
		res := mustRun(t, Config{Seed: 7, Nodes: 10, Tenants: tc.tenants, Load: tc.load, Duration: 10 * time.Minute, ClockSkew: 0.01})
		took := time.Since(start)
		t.Logf("RESULT speed case=%q nodes=10 simulated=10m requests=%d events=%d wall=%v", tc.name, res.Requests, res.Events, took.Round(time.Millisecond))
		if !raceEnabled && took > 5*time.Second {
			t.Errorf("%s: took %v, want < 5s", tc.name, took)
		}
		if res.ViolationCount != 0 {
			t.Errorf("%s: %d violations, first %+v", tc.name, res.ViolationCount, res.Violations[0])
		}
	}
}

func TestHealthyRunsKeepEveryInvariant(t *testing.T) {
	seeds := uint64(5)
	if raceEnabled {
		seeds = 1
	}
	for _, n := range []int{1, 2, 5, 10} {
		for _, load := range []float64{0.5, 1, 3, 10} {
			for seed := uint64(1); seed <= seeds; seed++ {
				res := mustRun(t, Config{Seed: seed, Nodes: n, Tenants: draftTenants(), Load: load, Duration: 10 * time.Minute, ClockSkew: 0.02})
				if res.ViolationCount != 0 {
					t.Fatalf("N=%d load=%v seed=%d: %d violations, first %+v", n, load, seed, res.ViolationCount, res.Violations[0])
				}
			}
		}
	}
}

func TestBrokenNodeListIsCaught(t *testing.T) {
	res := mustRun(t, Config{Seed: 1, Nodes: 10, Tenants: draftTenants(), Load: 10, Duration: 5 * time.Minute, EveryNodeAlone: true})
	k := kinds(res)
	t.Logf("RESULT broken_variant=every_node_alone violations=%d by_kind=%v", res.ViolationCount, k)
	if k["I1 capacity"] == 0 || k["I3 window bound"] == 0 {
		t.Fatalf("each node believing it is alone copies the quota 10x; want I1 and I3 violations, got %v", k)
	}
}

func TestFastClocksAreCaughtUnlessTheCheckerAllowsThem(t *testing.T) {
	broken := mustRun(t, Config{Seed: 1, Nodes: 5, Tenants: draftTenants(), Load: 10, Duration: 10 * time.Minute, FixedClockRate: 1.5, CheckerSkew: 0.02})
	t.Logf("RESULT broken_variant=clocks_50pct_fast checker_assumes=2%% violations=%d by_kind=%v", broken.ViolationCount, kinds(broken))
	if kinds(broken)["I3 window bound"] == 0 {
		t.Fatal("clocks running 50% fast mint 50% more tokens; the window bound should catch it")
	}
	allowed := mustRun(t, Config{Seed: 1, Nodes: 5, Tenants: draftTenants(), Load: 10, Duration: 10 * time.Minute, FixedClockRate: 1.5, CheckerSkew: 0.5})
	t.Logf("RESULT same_run checker_assumes=50%% violations=%d", allowed.ViolationCount)
	if allowed.ViolationCount != 0 {
		t.Fatalf("with the true clock rate allowed, no violation should remain: %+v", allowed.Violations[0])
	}
}

func TestWorkloadMatchesItsParameters(t *testing.T) {
	reqs := Workload(WorkloadOptions{Seed: 3, Tenants: draftTenants(), Load: 1, Duration: 60 * time.Minute})
	reserved := map[string]core.Milli{}
	for i, r := range reqs {
		if i > 0 && r.At < reqs[i-1].At {
			t.Fatal("requests not in time order")
		}
		if r.ID != i || r.Reserved <= 0 || r.Actual <= 0 || r.Service <= 0 {
			t.Fatalf("bad request %+v", r)
		}
		reserved[r.Tenant] += r.Reserved
	}
	for _, tn := range draftTenants() {
		perMinute := reserved[tn.ID].Tokens() / 60
		ratio := perMinute / float64(tn.TPM)
		t.Logf("RESULT workload tenant=%s offered_reserved_per_min=%.0f tpm=%d ratio=%.2f", tn.ID, perMinute, tn.TPM, ratio)
		if ratio < 0.8 || ratio > 1.2 {
			t.Errorf("%s: offered %.2f x TPM at load 1, want about 1", tn.ID, ratio)
		}
	}
}

func TestBadConfigsAreRejected(t *testing.T) {
	if _, err := Run(Config{Nodes: 0, Duration: time.Minute}); err == nil {
		t.Fatal("zero nodes accepted")
	}
	if _, err := Run(Config{Nodes: 1}); err == nil {
		t.Fatal("zero duration accepted")
	}
	if _, err := Run(Config{Nodes: 1, Duration: time.Minute, Tenants: []core.Tenant{{ID: "t", TPM: 100}}}); err == nil {
		t.Fatal("invalid tenant accepted")
	}
}

func TestReportStaticSplitBaseline(t *testing.T) {
	for _, n := range []int{5, 10} {
		res := mustRun(t, Config{Seed: 11, Nodes: n, Tenants: draftTenants(), Load: 1, Duration: 30 * time.Minute, ClockSkew: 0.01, FetchDeadline: core.NoFetch})
		if res.ViolationCount != 0 {
			t.Fatalf("N=%d: violations %+v", n, res.Violations[0])
		}
		t.Logf("RESULT baseline_static_split N=%d load=1 simulated=30m\n%s", n, indent(res.Table()))
	}
}

func TestSizingPromptCutsUnadmittable(t *testing.T) {
	base := Config{Seed: 11, Nodes: 10, Tenants: draftTenants(), Load: 1, Duration: 30 * time.Minute, ClockSkew: 0.01, FetchDeadline: core.NoFetch}
	sized := base
	sized.SizingPrompt = 1357
	a, b := mustRun(t, base), mustRun(t, sized)
	for _, res := range []Result{a, b} {
		if res.ViolationCount != 0 {
			t.Fatalf("violations: %+v", res.Violations[0])
		}
	}
	t.Logf("RESULT sizing_prompt=default(262) N=10 load=1 simulated=30m\n%s", indent(a.Table()))
	t.Logf("RESULT sizing_prompt=1357 N=10 load=1 simulated=30m\n%s", indent(b.Table()))
	for i := range a.Tenants {
		name := a.Tenants[i].Tenant
		before, after := a.Tenants[i].Rejected[core.ReasonUnadmittable], b.Tenants[i].Rejected[core.ReasonUnadmittable]
		if after > before {
			t.Errorf("%s: unadmittable rose from %d to %d", name, before, after)
		}
		if (name == "tenant-small" || name == "tenant-medium") && after >= before {
			t.Errorf("%s: unadmittable did not drop (%d -> %d)", name, before, after)
		}
	}
}

func indent(s string) string {
	return "    " + strings.ReplaceAll(s, "\n", "\n    ")
}
