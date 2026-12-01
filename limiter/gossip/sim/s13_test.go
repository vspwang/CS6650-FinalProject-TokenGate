package sim

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
)

const (
	s13WarmUp   = time.Minute
	s13CutAt    = 3 * time.Minute
	s13CutFor   = time.Minute
	s13Duration = 6 * time.Minute
	s13Detect   = 6 * time.Second
	s13Merge    = 5 * time.Second
)

var s13ThreeTwo = []string{"gw-1", "gw-2", "gw-3"}

func s13Window() Window {
	return Window{WarmUp: s13WarmUp, CutAt: s13CutAt, HealAt: s13CutAt + s13CutFor, End: s13Duration}
}

func s13Config(seed uint64, tenants []core.Tenant, prompt int64, side []string, merge time.Duration) Config {
	return Config{
		Seed:         seed,
		Nodes:        5,
		Tenants:      tenants,
		PromptMedian: prompt,
		Load:         1,
		Duration:     s13Duration,
		Cut:          &Cut{Side: side, At: s13CutAt, For: s13CutFor, DetectAfter: s13Detect, MergeAfter: merge},
	}
}

func worstTenants() []core.Tenant {
	return []core.Tenant{
		{ID: "tenant-large", TPM: 60000, Burst: 60000, MaxTokens: 4096},
		{ID: "tenant-medium", TPM: 20000, MaxTokens: 4096},
		{ID: "tenant-small", TPM: 5000, MaxTokens: 4096},
		{ID: "tenant-tiny", TPM: 1000, MaxTokens: 256},
	}
}

func holdersOf(t *testing.T, nodes int, tenants []core.Tenant) map[string][]string {
	t.Helper()
	ids := NodeIDs(nodes)
	plans, err := core.PlanTenants(core.Config{Self: ids[0], Nodes: ids, Tenants: tenants})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]string{}
	for _, p := range plans {
		out[p.ID] = p.Holders()
	}
	return out
}

func sideOf(side []string, node string) int {
	if slices.Contains(side, node) {
		return 0
	}
	return 1
}

func holdersOnSide(holders, side []string, s int) int {
	c := 0
	for _, h := range holders {
		if sideOf(side, h) == s {
			c++
		}
	}
	return c
}

func TestRecoveryIsTheFirstAdmissionOnTheSideAfterTheHeal(t *testing.T) {
	w := Window{WarmUp: time.Minute, CutAt: 3 * time.Minute, HealAt: 4 * time.Minute, End: 6 * time.Minute}
	at := func(d time.Duration) time.Duration { return w.HealAt + d }
	outs := []Outcome{
		{ID: 1, At: w.CutAt - time.Second, Tenant: "t", Side: 1, Admitted: true},
		{ID: 2, At: w.HealAt - time.Millisecond, Tenant: "t", Side: 1, Admitted: true},
		{ID: 3, At: at(time.Second), Tenant: "t", Side: 1, Admitted: false, RefAllowed: true},
		{ID: 4, At: at(2 * time.Second), Tenant: "other", Side: 1, Admitted: true},
		{ID: 5, At: at(3 * time.Second), Tenant: "t", Side: 0, Admitted: true},
		{ID: 6, At: at(7 * time.Second), Tenant: "t", Side: 1, Admitted: true},
		{ID: 7, At: at(9 * time.Second), Tenant: "t", Side: 1, Admitted: true},
	}
	if d, ok := RecoveryAfterHeal(outs, "t", 1, w); !ok || d != 7*time.Second {
		t.Errorf("side 1: got %v, %v; want 7s, true", d, ok)
	}
	if d, ok := RecoveryAfterHeal(outs, "t", 0, w); !ok || d != 3*time.Second {
		t.Errorf("side 0: got %v, %v; want 3s, true", d, ok)
	}
	if d, ok := RecoveryAfterHeal(outs[:3], "t", 1, w); ok {
		t.Errorf("no admission after the heal, yet recovered after %v", d)
	}
	if d, ok := RecoveryAfterHeal(nil, "t", 1, w); ok {
		t.Errorf("no outcomes, yet recovered after %v", d)
	}
	edge := []Outcome{{ID: 1, At: w.HealAt, Tenant: "t", Side: 1, Admitted: true}}
	if d, ok := RecoveryAfterHeal(edge, "t", 1, w); !ok || d != 0 {
		t.Errorf("an admission exactly at the heal: got %v, %v; want 0, true", d, ok)
	}
}

func TestCutConfigIsChecked(t *testing.T) {
	base := Config{Seed: 1, Nodes: 5, Tenants: draftTenants(), Load: 1, Duration: time.Minute}
	for name, c := range map[string]Cut{
		"empty side":      {At: time.Second, For: time.Second},
		"every node":      {Side: NodeIDs(5), At: time.Second, For: time.Second},
		"unknown node":    {Side: []string{"gw-9"}, At: time.Second, For: time.Second},
		"repeated node":   {Side: []string{"gw-1", "gw-1"}, At: time.Second, For: time.Second},
		"zero length":     {Side: []string{"gw-1"}, At: time.Second},
		"negative start":  {Side: []string{"gw-1"}, At: -time.Second, For: time.Second},
		"negative detect": {Side: []string{"gw-1"}, At: time.Second, For: time.Second, DetectAfter: -time.Second},
		"negative merge":  {Side: []string{"gw-1"}, At: time.Second, For: time.Second, MergeAfter: -time.Second},
	} {
		cfg, c := base, c
		cfg.Cut = &c
		if _, err := Run(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	cfg := base
	cfg.Cut = &Cut{Side: []string{"gw-1"}, At: time.Second, For: time.Second}
	cfg.PartitionEvery, cfg.PartitionFor = 10*time.Second, time.Second
	if _, err := Run(cfg); err == nil {
		t.Error("a scripted cut together with random partitions accepted")
	}
	cfg.PartitionEvery, cfg.PartitionFor = 0, 0
	if _, err := Run(cfg); err != nil {
		t.Errorf("a valid cut refused: %v", err)
	}
	cfg.Cut = nil
	cfg.PromptMedian = -1
	if _, err := Run(cfg); err == nil {
		t.Error("a negative prompt median accepted")
	}
}

func TestOutcomesAddUpToTheTenantCounts(t *testing.T) {
	plain := mustRun(t, Config{Seed: 3, Nodes: 5, Tenants: draftTenants(), Load: 2, Duration: 2 * time.Minute})
	if len(plain.Outcomes) != 0 {
		t.Fatalf("%d outcomes recorded without a cut", len(plain.Outcomes))
	}
	res := mustRun(t, s13Config(3, draftTenants(), 0, s13ThreeTwo, s13Merge))
	type count struct{ offered, admitted, falseRej int }
	got := map[string]*count{}
	for i, o := range res.Outcomes {
		if i > 0 && o.ID <= res.Outcomes[i-1].ID {
			t.Fatalf("outcomes not in request order at %d", i)
		}
		if o.Node == "" || o.Side != sideOf(s13ThreeTwo, o.Node) {
			t.Fatalf("outcome %+v has the wrong side", o)
		}
		if o.Cross && (!o.Admitted || o.Reason != core.ReasonTake) {
			t.Fatalf("outcome %+v is cross-side but not an admitted take", o)
		}
		c := got[o.Tenant]
		if c == nil {
			c = &count{}
			got[o.Tenant] = c
		}
		c.offered++
		if o.Admitted {
			c.admitted++
		} else if o.RefAllowed {
			c.falseRej++
		}
	}
	for _, tr := range res.Tenants {
		c := got[tr.Tenant]
		if c == nil || c.offered != tr.Offered || c.admitted != tr.Admitted || c.falseRej != tr.FalseRejections {
			t.Errorf("%s: outcomes %+v vs offered %d admitted %d false rejections %d", tr.Tenant, c, tr.Offered, tr.Admitted, tr.FalseRejections)
		}
	}
	w := s13Window()
	if res.Partitions != 1 || res.CutAt != w.CutAt || res.HealAt != w.HealAt || res.MergedAt != w.HealAt+s13Merge {
		t.Errorf("cut timing: partitions %d, cut %v, heal %v, merged %v", res.Partitions, res.CutAt, res.HealAt, res.MergedAt)
	}
	short := s13Config(3, draftTenants(), 0, s13ThreeTwo, s13Merge)
	short.Cut.For = s13Detect / 2
	if s := mustRun(t, short); s.MergedAt != s.HealAt {
		t.Errorf("a cut shorter than failure detection still waited for a merge: heal %v, merged %v", s.HealAt, s.MergedAt)
	}
}

func TestACutIsolatesTheSidesUntilMembershipMerges(t *testing.T) {
	tenants := manyTenants(10)
	holders := holdersOf(t, 5, tenants)
	lone := 0
	for _, h := range holders {
		if holdersOnSide(h, s13ThreeTwo, 0) == 0 || holdersOnSide(h, s13ThreeTwo, 1) == 0 {
			lone++
		}
	}
	if lone == 0 {
		t.Fatal("no tenant has all its holders on one side; the isolation check would prove nothing")
	}
	quiet := time.Duration(float64(core.DefaultLoanTTL) * (1 + core.DefaultLoanMargin))
	for _, merge := range []time.Duration{0, s13Merge} {
		cfg := s13Config(7, tenants, 0, s13ThreeTwo, merge)
		cfg.Load = 3
		res := mustRun(t, cfg)
		if res.ViolationCount != 0 {
			t.Fatalf("merge %v: %d violations, first %+v", merge, res.ViolationCount, res.Violations[0])
		}
		closed := res.MergedAt - core.DefaultFetchDeadline
		var before, after, window int
		for _, o := range res.Outcomes {
			if o.Cross && o.At >= res.HealAt && o.At < res.HealAt+s13Merge {
				window++
			}
			switch {
			case o.Cross && o.At < res.CutAt:
				before++
			case o.Cross && o.At >= res.MergedAt:
				after++
			case o.Cross && o.At >= res.CutAt && o.At < closed:
				t.Errorf("merge %v: %s on %s got a take from across the cut at %v (cut %v, merged %v)", merge, o.Tenant, o.Node, o.At, res.CutAt, res.MergedAt)
			}
			if o.Admitted && o.At >= res.CutAt+quiet && o.At < closed && holdersOnSide(holders[o.Tenant], s13ThreeTwo, o.Side) == 0 {
				t.Errorf("merge %v: %s admitted on %s at %v, a side with none of its holders", merge, o.Tenant, o.Node, o.At)
			}
		}
		t.Logf("RESULT isolation merge=%v cross_side_takes before_cut=%d after_merge=%d first_5s_after_heal=%d", merge, before, after, window)
		if before == 0 || after == 0 {
			t.Errorf("merge %v: cross-side takes before the cut %d, after the merge %d; the check can't see the cut", merge, before, after)
		}
		if merge == 0 && window == 0 {
			t.Errorf("no cross-side take in the first %v after the heal even without a merge delay; the check can't see the delay", s13Merge)
		}
	}
}

func TestDetectionAsksTheCutOffHoldersLast(t *testing.T) {
	steered := s13Config(5, manyTenants(10), 0, s13ThreeTwo, 0)
	steered.Load = 3
	blind := s13Config(5, manyTenants(10), 0, s13ThreeTwo, 0)
	blind.Load = 3
	blind.Cut.DetectAfter = 0
	a, b := mustRun(t, steered), mustRun(t, blind)
	for _, res := range []Result{a, b} {
		if res.ViolationCount != 0 {
			t.Fatalf("%d violations, first %+v", res.ViolationCount, res.Violations[0])
		}
	}
	if a.HealAt != b.HealAt || a.MergedAt != b.MergedAt {
		t.Fatalf("the two runs differ in more than steering: heal %v/%v, merged %v/%v", a.HealAt, b.HealAt, a.MergedAt, b.MergedAt)
	}
	t.Logf("RESULT steering messages_dropped_at_the_cut steered=%d blind=%d", a.Net.Partitioned, b.Net.Partitioned)
	if a.Net.Partitioned >= b.Net.Partitioned {
		t.Errorf("marking the cut-off side dead should send fewer messages into the cut: steered %d, blind %d", a.Net.Partitioned, b.Net.Partitioned)
	}
}

func TestShortPromptWorkloadKeepsItsLoad(t *testing.T) {
	reqs := Workload(WorkloadOptions{Seed: 3, Tenants: worstTenants(), Load: 1, Duration: 60 * time.Minute, PromptMedian: 50})
	reserved := map[string]core.Milli{}
	inputs := map[string][]int64{}
	maxTok := map[string]int64{}
	for _, tn := range worstTenants() {
		maxTok[tn.ID] = tn.MaxTokens
	}
	for _, r := range reqs {
		reserved[r.Tenant] += r.Reserved
		inputs[r.Tenant] = append(inputs[r.Tenant], int64(r.Reserved/1000)-maxTok[r.Tenant])
	}
	for _, tn := range worstTenants() {
		ratio := reserved[tn.ID].Tokens() / 60 / float64(tn.TPM)
		in := inputs[tn.ID]
		slices.Sort(in)
		median := in[len(in)/2]
		t.Logf("RESULT short_prompt_workload tenant=%s requests=%d median_prompt=%d ratio=%.2f", tn.ID, len(in), median, ratio)
		if ratio < 0.8 || ratio > 1.2 || median < 40 || median > 60 {
			t.Errorf("%s: offered %.2f x TPM, median prompt %d; want about 1 and about 50", tn.ID, ratio, median)
		}
	}
}

type sideKey struct {
	tenant string
	side   int
	phase  string
}

type sideRow struct{ offered, admitted, falseRej int }

func durStats(ds []time.Duration) string {
	if len(ds) == 0 {
		return "median=n/a max=n/a"
	}
	slices.Sort(ds)
	return fmt.Sprintf("median=%v max=%v", ds[len(ds)/2].Round(time.Millisecond), ds[len(ds)-1].Round(time.Millisecond))
}

func TestReportPartitionPrediction(t *testing.T) {
	seeds := uint64(40)
	if testing.Short() {
		seeds = 8
	}
	draft := holdersOf(t, 5, draftTenants())
	tiny := draft["tenant-tiny"][0]
	partner := "gw-1"
	if tiny == partner {
		partner = "gw-2"
	}
	cuts := []struct {
		name string
		side []string
	}{
		{"gw-1,2,3|gw-4,5", s13ThreeTwo},
		{"tiny_holder_on_the_2_side", []string{tiny, partner}},
	}
	workloads := []struct {
		name    string
		tenants []core.Tenant
		prompt  int64
	}{
		{"draft", draftTenants(), 0},
		{"short_prompt_large_max_tokens", worstTenants(), 50},
	}
	w := s13Window()
	for _, cut := range cuts {
		for _, wl := range workloads {
			holders := holdersOf(t, 5, wl.tenants)
			for _, merge := range []time.Duration{0, s13Merge} {
				var mu sync.Mutex
				rows := map[sideKey]*sideRow{}
				recovered := map[[2]string][]time.Duration{}
				arrived := map[[2]string][]time.Duration{}
				maxUse := map[string]float64{}
				violations := 0
				t.Run(fmt.Sprintf("%s/%s/merge=%v", cut.name, wl.name, merge), func(t *testing.T) {
					for seed := uint64(1); seed <= seeds; seed++ {
						seed := seed
						t.Run(fmt.Sprint(seed), func(t *testing.T) {
							t.Parallel()
							res := mustRun(t, s13Config(seed, wl.tenants, wl.prompt, cut.side, merge))
							if res.ViolationCount != 0 {
								t.Errorf("seed %d: %d violations, first %+v", seed, res.ViolationCount, res.Violations[0])
							}
							mu.Lock()
							defer mu.Unlock()
							violations += res.ViolationCount
							for _, o := range res.Outcomes {
								ph := PhaseOf(w, o.At)
								if ph == "" || o.Side < 0 {
									continue
								}
								k := sideKey{o.Tenant, o.Side, ph}
								r := rows[k]
								if r == nil {
									r = &sideRow{}
									rows[k] = r
								}
								r.offered++
								if o.Admitted {
									r.admitted++
								} else if o.RefAllowed {
									r.falseRej++
								}
							}
							for _, tr := range res.Tenants {
								maxUse[tr.Tenant] = max(maxUse[tr.Tenant], tr.MaxWindowUse)
								for side := 0; side < 2; side++ {
									if holdersOnSide(holders[tr.Tenant], cut.side, side) > 0 {
										continue
									}
									key := [2]string{tr.Tenant, fmt.Sprint(side)}
									if d, ok := RecoveryAfterHeal(res.Outcomes, tr.Tenant, side, w); ok {
										recovered[key] = append(recovered[key], d)
										if d < merge-core.DefaultFetchDeadline {
											t.Errorf("seed %d: %s recovered on side %d after %v, before the %v merge delay", seed, tr.Tenant, side, d, merge)
										}
									}
									if d, ok := FirstAfterHeal(res.Outcomes, tr.Tenant, side, w, false); ok {
										arrived[key] = append(arrived[key], d)
									}
								}
							}
						})
					}
				})
				var b strings.Builder
				fmt.Fprintf(&b, "%-14s %3s %-9s %-4s %-7s %8s %9s %10s %8s\n", "tenant", "k", "holders", "side", "phase", "offered", "admitted", "false_rej", "fr_rate")
				names := make([]string, 0, len(holders))
				for name := range holders {
					names = append(names, name)
				}
				sort.Strings(names)
				for _, name := range names {
					h := holders[name]
					split := fmt.Sprintf("%d|%d", holdersOnSide(h, cut.side, 0), holdersOnSide(h, cut.side, 1))
					for side := 0; side < 2; side++ {
						size := len(cut.side)
						if side == 1 {
							size = 5 - size
						}
						label := fmt.Sprintf("%c(%d)", 'A'+side, size)
						for _, ph := range []string{"before", "during", "after"} {
							r := rows[sideKey{name, side, ph}]
							if r == nil {
								r = &sideRow{}
							}
							rate := 0.0
							if r.offered > 0 {
								rate = 100 * float64(r.falseRej) / float64(r.offered)
							}
							fmt.Fprintf(&b, "%-14s %3d %-9s %-4s %-7s %8d %9d %10d %7.1f%%\n", name, len(h), split, label, ph, r.offered, r.admitted, r.falseRej, rate)
						}
					}
				}
				for _, name := range names {
					for side := 0; side < 2; side++ {
						if holdersOnSide(holders[name], cut.side, side) > 0 {
							continue
						}
						key := [2]string{name, fmt.Sprint(side)}
						ds := recovered[key]
						fmt.Fprintf(&b, "recovery %-14s side=%c (no holders) recovered=%d/%d %s | first_request_after_heal %s\n", name, 'A'+side, len(ds), seeds, durStats(ds), durStats(arrived[key]))
					}
				}
				for _, name := range names {
					fmt.Fprintf(&b, "max_window_use %-14s %.3f\n", name, maxUse[name])
				}
				fmt.Fprintf(&b, "violations=%d", violations)
				t.Logf("RESULT partition_prediction (simulation) cut=%s workload=%s N=5 load=1 seeds=%d warm_up=%v cut_at=%v cut_for=%v detect=%v merge=%v\n%s",
					cut.name, wl.name, seeds, w.WarmUp, w.CutAt, s13CutFor, s13Detect, merge, indent(b.String()))
			}
		}
	}
}
