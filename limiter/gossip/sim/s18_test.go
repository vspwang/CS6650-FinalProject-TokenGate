package sim

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
)

func sampleTenants() []core.Tenant {
	return []core.Tenant{
		{ID: "tenant-large", TPM: 60000, Burst: 60000, MaxTokens: 1024},
		{ID: "tenant-medium", TPM: 10000, Burst: 10000, MaxTokens: 1024},
		{ID: "tenant-small", TPM: 2000, Burst: 2000, MaxTokens: 512},
	}
}

func within(got, want, frac float64) bool {
	return math.Abs(got-want) <= frac*want
}

func TestTracePromptModelMatchesTheTrace(t *testing.T) {
	for _, c := range []struct {
		z    float64
		want int64
	}{
		{0, MedianInput},
		{traceZ90, TraceP90Input},
		{traceZ99, TraceP99Input},
		{-1, int64(math.Round(MedianInput * math.Exp(-InputSigma)))},
		{-40, 1},
		{40, MaxInput},
	} {
		if got := traceInput(c.z); got != c.want {
			t.Errorf("traceInput(%v) = %d, want %d", c.z, got, c.want)
		}
	}
	const n = 200_000
	r := rand.New(rand.NewPCG(18, 1))
	draws := make([]int64, n)
	sum := 0.0
	for i := range draws {
		draws[i] = promptInput(r, PromptTrace, 0)
		sum += float64(draws[i])
	}
	slices.Sort(draws)
	p50, p90, p99 := draws[n/2], draws[n*90/100], draws[n*99/100]
	empirical, numeric := sum/n, traceMeanInput()
	t.Logf("RESULT trace_prompt_model draws=%d p50=%d p90=%d p99=%d max=%d mean_empirical=%.1f mean_numeric=%.1f lognormal_mean=%.1f",
		n, p50, p90, p99, draws[n-1], empirical, numeric, MeanInput())
	for _, q := range []struct {
		name string
		got  int64
		want float64
	}{{"P50", p50, MedianInput}, {"P90", p90, TraceP90Input}, {"P99", p99, TraceP99Input}} {
		if !within(float64(q.got), q.want, 0.03) {
			t.Errorf("%s of %d draws = %d, want %.0f within 3%%", q.name, n, q.got, q.want)
		}
	}
	if !within(numeric, empirical, 0.01) {
		t.Errorf("numeric mean %.1f, empirical mean %.1f: more than 1%% apart", numeric, empirical)
	}
}

func TestTracePromptWorkloadKeepsItsLoad(t *testing.T) {
	reqs := Workload(WorkloadOptions{Seed: 3, Tenants: draftTenants(), Load: 1, Duration: 600 * time.Minute, PromptModel: PromptTrace})
	reserved := map[string]core.Milli{}
	var inputs []int64
	maxTok := map[string]int64{}
	for _, tn := range draftTenants() {
		maxTok[tn.ID] = maxTokens(tn)
	}
	for _, r := range reqs {
		reserved[r.Tenant] += r.Reserved
		inputs = append(inputs, int64(r.Reserved/1000)-maxTok[r.Tenant])
	}
	slices.Sort(inputs)
	p50, p90 := inputs[len(inputs)/2], inputs[len(inputs)*90/100]
	t.Logf("RESULT trace_prompt_workload requests=%d p50=%d p90=%d", len(inputs), p50, p90)
	if !within(float64(p50), MedianInput, 0.05) || !within(float64(p90), TraceP90Input, 0.05) {
		t.Errorf("workload prompts p50 %d, p90 %d; want about %d and %d", p50, p90, MedianInput, TraceP90Input)
	}
	var allReserved, allTPM float64
	for _, tn := range draftTenants() {
		ratio := reserved[tn.ID].Tokens() / 600 / float64(tn.TPM)
		allReserved += reserved[tn.ID].Tokens()
		allTPM += float64(tn.TPM)
		t.Logf("RESULT trace_prompt_workload tenant=%s ratio=%.2f", tn.ID, ratio)
		if ratio < 0.8 || ratio > 1.2 {
			t.Errorf("%s: offered %.2f x TPM at load 1 with trace prompts, want about 1", tn.ID, ratio)
		}
	}
	if ratio := allReserved / 600 / allTPM; !within(ratio, 1, 0.05) {
		t.Errorf("all tenants: offered %.3f x TPM at load 1 with trace prompts, want 1 within 5%%", ratio)
	}

	base := Config{Seed: 1, Nodes: 2, Tenants: draftTenants(), Load: 1, Duration: 10 * time.Minute}
	traced := base
	traced.PromptModel = PromptTrace
	want := len(Workload(WorkloadOptions{Seed: 1, Tenants: draftTenants(), Load: 1, Duration: 10 * time.Minute, PromptModel: PromptTrace}))
	if got, lognormal := mustRun(t, traced).Requests, mustRun(t, base).Requests; got != want || got == lognormal {
		t.Errorf("Run with the trace model saw %d requests, its workload has %d, the lognormal run %d", got, want, lognormal)
	}
	for _, bad := range []Config{
		{Nodes: 1, Duration: time.Minute, Tenants: draftTenants(), PromptModel: PromptModel(2)},
		{Nodes: 1, Duration: time.Minute, Tenants: draftTenants(), PromptModel: PromptModel(-1)},
		{Nodes: 1, Duration: time.Minute, Tenants: draftTenants(), PromptModel: PromptTrace, PromptMedian: 50},
	} {
		if _, err := Run(bad); err == nil {
			t.Errorf("accepted prompt model %d with prompt median %d", bad.PromptModel, bad.PromptMedian)
		}
	}
}

type s18Cell struct {
	set     string
	tenants []core.Tenant
	nodes   int
	model   PromptModel
	sizing  int64
}

func (c s18Cell) modelName() string {
	if c.model == PromptTrace {
		return "trace"
	}
	return "lognormal"
}

func sizingLabel(s int64) int64 {
	if s == 0 {
		return core.DefaultTypicalPrompt
	}
	return s
}

func refAlsoRejected(tr TenantResult) int {
	rejected := 0
	for _, c := range tr.Rejected {
		rejected += c
	}
	return rejected - tr.FalseRejections
}

func TestReportRealPromptSizes(t *testing.T) {
	sets := []struct {
		name    string
		tenants []core.Tenant
	}{{"draft", draftTenants()}, {"sample", sampleTenants()}}
	nodes := []int{5, 10}
	models := []PromptModel{PromptLognormal, PromptTrace}
	sizings := []int64{0, 1357, 1824, 3389}
	seeds := []uint64{11, 12, 13}
	if raceEnabled {
		sets, nodes, models, sizings, seeds = sets[1:], nodes[:1], models[1:], []int64{1824}, seeds[:1]
	}
	var cells []s18Cell
	for _, s := range sets {
		for _, n := range nodes {
			for _, m := range models {
				for _, sz := range sizings {
					cells = append(cells, s18Cell{set: s.name, tenants: s.tenants, nodes: n, model: m, sizing: sz})
				}
			}
		}
	}
	results := make([][]Result, len(cells))
	errs := make([][]error, len(cells))
	var wg sync.WaitGroup
	for i, c := range cells {
		results[i], errs[i] = make([]Result, len(seeds)), make([]error, len(seeds))
		for j, seed := range seeds {
			wg.Add(1)
			go func() {
				defer wg.Done()
				results[i][j], errs[i][j] = Run(Config{Seed: seed, Nodes: c.nodes, Tenants: c.tenants, PromptModel: c.model, SizingPrompt: c.sizing,
					Load: 1, Duration: 30 * time.Minute, ClockSkew: 0.01})
			}()
		}
	}
	wg.Wait()
	var seedNames []string
	for _, s := range seeds {
		seedNames = append(seedNames, fmt.Sprint(s))
	}
	seedList := strings.Join(seedNames, ",")
	type cellTenant struct {
		cell   int
		tenant string
	}
	meanFR := map[cellTenant]float64{}
	for i, c := range cells {
		var b strings.Builder
		fmt.Fprintf(&b, "%-6s %-14s %3s %8s %10s %8s %13s %13s\n", "seed", "tenant", "k", "offered", "false_rej", "fr_rate", "unadmittable", "ref_also_rej")
		type sums struct{ offered, falseRej, unadm, both, rate float64 }
		total := map[string]*sums{}
		var names []string
		for j, seed := range seeds {
			if errs[i][j] != nil {
				t.Fatalf("%s N=%d %s sizing=%d seed=%d: %v", c.set, c.nodes, c.modelName(), c.sizing, seed, errs[i][j])
			}
			res := results[i][j]
			if res.ViolationCount != 0 {
				t.Fatalf("%s N=%d %s sizing=%d seed=%d: %d violations, first %+v", c.set, c.nodes, c.modelName(), c.sizing, seed, res.ViolationCount, res.Violations[0])
			}
			for _, tr := range res.Tenants {
				fmt.Fprintf(&b, "%-6d %-14s %3d %8d %10d %7.1f%% %13d %13d\n", seed, tr.Tenant, tr.K, tr.Offered, tr.FalseRejections, frRate(tr), tr.Rejected[core.ReasonUnadmittable], refAlsoRejected(tr))
				s := total[tr.Tenant]
				if s == nil {
					s = &sums{}
					total[tr.Tenant] = s
					names = append(names, tr.Tenant)
				}
				s.offered += float64(tr.Offered)
				s.falseRej += float64(tr.FalseRejections)
				s.unadm += float64(tr.Rejected[core.ReasonUnadmittable])
				s.both += float64(refAlsoRejected(tr))
				s.rate += frRate(tr)
			}
		}
		k := float64(len(seeds))
		for _, name := range names {
			s := total[name]
			fmt.Fprintf(&b, "%-6s %-14s %3s %8.1f %10.1f %7.1f%% %13.1f %13.1f\n", "mean", name, "", s.offered/k, s.falseRej/k, s.rate/k, s.unadm/k, s.both/k)
			meanFR[cellTenant{i, name}] = s.rate / k
		}
		fmt.Fprintf(&b, "violations=0")
		t.Logf("RESULT real_prompt_sizes (simulation) tenants=%s N=%d prompt=%s sizing_prompt=%d load=1 simulated=30m net=clean skew=0.01 fetch=on loans=on seeds=%s\n%s",
			c.set, c.nodes, c.modelName(), sizingLabel(c.sizing), seedList, indent(b.String()))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%-7s %3s %-10s %-14s", "tenants", "N", "prompt", "tenant")
	for _, sz := range sizings {
		fmt.Fprintf(&b, " %9s", fmt.Sprintf("sp=%d", sizingLabel(sz)))
	}
	for i := 0; i < len(cells); i += len(sizings) {
		c := cells[i]
		for _, tr := range results[i][0].Tenants {
			fmt.Fprintf(&b, "\n%-7s %3d %-10s %-14s", c.set, c.nodes, c.modelName(), tr.Tenant)
			for j := range sizings {
				fmt.Fprintf(&b, " %8.1f%%", meanFR[cellTenant{i + j, tr.Tenant}])
			}
		}
	}
	t.Logf("RESULT real_prompt_sizes_summary (simulation) false-rejection rate, mean of seeds %s, load=1 simulated=30m net=clean fetch=on loans=on\n%s", seedList, indent(b.String()))
}
