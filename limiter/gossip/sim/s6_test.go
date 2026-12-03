package sim

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/memnet"
)

func loanHeavy(seed uint64) Config {
	return Config{Seed: seed, Nodes: 5, Tenants: draftTenants(), Load: 1, Duration: 10 * time.Minute, ClockSkew: 0.02, Sticky: 0.8,
		LoanAfter: 1, LoanChunk: 1, LoanTTL: 8 * time.Second, CrashEvery: 2 * time.Second, Downtime: 100 * time.Millisecond}
}

func faultyLoanHeavy(seed uint64) Config {
	cfg := loanHeavy(seed)
	cfg.LoanTTL = 250 * time.Millisecond
	cfg.Net = memnet.Options{MaxDelay: 50 * time.Millisecond, DropRate: 0.05, DupRate: 0.2}
	return cfg
}

func TestFaultyLoanHeavySeedsKeepEveryInvariant(t *testing.T) {
	var mu sync.Mutex
	var total core.Counters
	t.Run("seeds", func(t *testing.T) {
		for seed := uint64(1); seed <= 20; seed++ {
			seed := seed
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				t.Parallel()
				res := mustRun(t, faultyLoanHeavy(seed))
				if res.ViolationCount != 0 {
					t.Fatalf("seed %d: %d violations, first %+v", seed, res.ViolationCount, res.Violations[0])
				}
				mu.Lock()
				defer mu.Unlock()
				AddCounters(&total, res.Counters)
			})
		}
	})
	t.Logf("RESULT faulty_loan_heavy seeds=20 loans_accepted=%d loan_returns_applied=%d loan_returns_ignored=%d loans_restored=%d duplicates=%d",
		total.LoansAccepted, total.LoanReturnsApplied, total.LoanReturnsIgnored, total.LoansRestored, total.Duplicates)
	for name, v := range map[string]int{"loans accepted": total.LoansAccepted, "loan returns applied": total.LoanReturnsApplied,
		"loan returns ignored": total.LoanReturnsIgnored, "loans restored": total.LoansRestored, "duplicate hits": total.Duplicates} {
		if v == 0 {
			t.Errorf("the group never exercised %s; it proves less than it claims", name)
		}
	}
}

func TestSkippingQuarantineIsCaught(t *testing.T) {
	healthy := mustRun(t, loanHeavy(4))
	cfg := loanHeavy(4)
	cfg.NoQuarantine = true
	broken := mustRun(t, cfg)
	t.Logf("RESULT broken_variant=no_quarantine crashes=%d loans=%d violations=%d by_kind=%v", broken.Crashes, broken.Counters.LoansAccepted, broken.ViolationCount, kinds(broken))
	t.Logf("RESULT same_schedule quarantine crashes=%d loans=%d violations=%d", healthy.Crashes, healthy.Counters.LoansAccepted, healthy.ViolationCount)
	if healthy.ViolationCount != 0 {
		t.Fatalf("with quarantine the same crashes must be safe: %+v", healthy.Violations[0])
	}
	if healthy.Counters.LoansAccepted == 0 {
		t.Fatal("no loans happened; the variant proves nothing")
	}
	if kinds(broken)["I1 capacity"] == 0 {
		t.Fatal("a restarted lender that skips quarantine counts capacity its old loans still hold; I1 should catch it")
	}
}

func TestClockDriftBeyondTheMarginIsCaught(t *testing.T) {
	var safeLoans, safeViolations, brokenLoans, brokenViolations, brokenI1 int
	for seed := uint64(1); seed <= 8; seed++ {
		ok := loanHeavy(seed)
		ok.CrashEvery = 0
		drift := ok
		drift.ClockSkew = 0.3
		safe, broken := mustRun(t, ok), mustRun(t, drift)
		safeLoans += safe.Counters.LoansAccepted
		safeViolations += safe.ViolationCount
		brokenLoans += broken.Counters.LoansAccepted
		brokenViolations += broken.ViolationCount
		brokenI1 += kinds(broken)["I1 capacity"]
	}
	t.Logf("RESULT broken_variant=clock_drift_30pct margin=10%% seeds=8 loans=%d violations=%d i1=%d", brokenLoans, brokenViolations, brokenI1)
	t.Logf("RESULT same_seeds clock_drift_2pct loans=%d violations=%d", safeLoans, safeViolations)
	if safeViolations != 0 || safeLoans == 0 {
		t.Fatalf("±2%% drift must be safe and loans must happen: %d violations, %d loans", safeViolations, safeLoans)
	}
	if brokenI1 == 0 {
		t.Fatal("a lender whose clock runs 30% faster than its borrower's restores before the loan ends; I1 should catch it")
	}
}

func sweepRow(label string, res Result) string {
	var b strings.Builder
	msgs := res.Net.Sent
	admitted := 0
	for _, tr := range res.Tenants {
		admitted += tr.Admitted
	}
	fmt.Fprintf(&b, "%-10s msgs/admit=%5.2f takes_sent=%6d loans=%5d late_loans=%3d restored=%4d |", label, float64(msgs)/float64(max(admitted, 1)), res.Counters.TakesSent, res.Counters.LoansAccepted, res.Counters.LateLoanGrants, res.Counters.LoansRestored)
	for _, tr := range res.Tenants {
		fmt.Fprintf(&b, " %s fr=%4.1f%% take=%4d loan=%4d |", strings.TrimPrefix(tr.Tenant, "tenant-"), frRate(tr), tr.Admits[core.ReasonTake], tr.Admits[core.ReasonLoan])
	}
	return b.String()
}

func TestReportLoanTTLSweep(t *testing.T) {
	var rows []string
	for _, ttl := range []time.Duration{core.NoLoans, 250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second} {
		res := mustRun(t, Config{Seed: 11, Nodes: 5, Tenants: draftTenants(), Load: 1, Duration: 30 * time.Minute, ClockSkew: 0.01, Sticky: 0.8, LoanTTL: ttl, LoanAfter: 1})
		if res.ViolationCount != 0 {
			t.Fatalf("ttl %v: %+v", ttl, res.Violations[0])
		}
		label := ttl.String()
		if ttl == core.NoLoans {
			label = "no_loans"
		}
		rows = append(rows, sweepRow(label, res))
	}
	t.Logf("RESULT loan_ttl_sweep N=5 load=1 sticky=0.8 loan_after=1 chunk=2 simulated=30m net=clean\n%s", indent(strings.Join(rows, "\n")))
}

func TestReportLoanTriggerAndChunkSweep(t *testing.T) {
	var rows []string
	for _, after := range []int{1, 2, 4} {
		for _, chunk := range []int64{1, 2, 4} {
			res := mustRun(t, Config{Seed: 11, Nodes: 5, Tenants: draftTenants(), Load: 1, Duration: 30 * time.Minute, ClockSkew: 0.01, Sticky: 0.8, LoanAfter: after, LoanChunk: chunk})
			if res.ViolationCount != 0 {
				t.Fatalf("after %d chunk %d: %+v", after, chunk, res.Violations[0])
			}
			rows = append(rows, sweepRow(fmt.Sprintf("after=%d,x%d", after, chunk), res))
		}
	}
	t.Logf("RESULT loan_trigger_chunk_sweep ttl=2s N=5 load=1 sticky=0.8 simulated=30m net=clean\n%s", indent(strings.Join(rows, "\n")))
}

func TestLoansAtNonHoldersKeepEveryInvariant(t *testing.T) {
	var mu sync.Mutex
	var total core.Counters
	var nonHolder int
	t.Run("seeds", func(t *testing.T) {
		for seed := uint64(1); seed <= 10; seed++ {
			seed := seed
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				t.Parallel()
				cfg := faultyLoanHeavy(seed)
				cfg.SizingPrompt = 4000
				res := mustRun(t, cfg)
				if res.ViolationCount != 0 {
					t.Fatalf("seed %d: %d violations, first %+v", seed, res.ViolationCount, res.Violations[0])
				}
				mu.Lock()
				defer mu.Unlock()
				AddCounters(&total, res.Counters)
				nonHolder += res.NonHolderLoans
			})
		}
	})
	t.Logf("RESULT non_holder_loans seeds=10 sizing_prompt=4000 loans_accepted=%d at_non_holders=%d loans_refused=%d late_loan_grants=%d loans_unanswered=%d loans_restored=%d",
		total.LoansAccepted, nonHolder, total.LoansRefused, total.LateLoanGrants, total.LoansUnanswered, total.LoansRestored)
	if nonHolder == 0 {
		t.Error("no loan was ever accepted at a non-holder; the group proves less than it claims")
	}
}
