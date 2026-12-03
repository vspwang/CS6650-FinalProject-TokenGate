package sim

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/memnet"
)

func tenant(res Result, id string) TenantResult {
	for _, t := range res.Tenants {
		if t.Tenant == id {
			return t
		}
	}
	return TenantResult{}
}

func frRate(t TenantResult) float64 {
	return 100 * float64(t.FalseRejections) / float64(t.Offered)
}

func TestReportFetchBeforeAndAfter(t *testing.T) {
	for _, sizing := range []int64{0, 1357} {
		before := mustRun(t, Config{Seed: 11, Nodes: 10, Tenants: draftTenants(), SizingPrompt: sizing, Load: 1, Duration: 30 * time.Minute, ClockSkew: 0.01, FetchDeadline: core.NoFetch})
		after := mustRun(t, Config{Seed: 11, Nodes: 10, Tenants: draftTenants(), SizingPrompt: sizing, Load: 1, Duration: 30 * time.Minute, ClockSkew: 0.01, LoanTTL: core.NoLoans})
		for _, res := range []Result{before, after} {
			if res.ViolationCount != 0 {
				t.Fatalf("sizing %d: violations %+v", sizing, res.Violations[0])
			}
		}
		t.Logf("RESULT fetch=off sizing_prompt=%d N=10 load=1 simulated=30m net=clean\n%s", sizing, indent(before.Table()))
		t.Logf("RESULT fetch=on sizing_prompt=%d N=10 load=1 simulated=30m net=clean counters=%+v\n%s", sizing, after.Counters, indent(after.Table()))
		tiny := tenant(after, "tenant-tiny")
		t.Logf("RESULT tiny_false_rejection sizing_prompt=%d before=%.1f%% after=%.1f%%", sizing, frRate(tenant(before, "tenant-tiny")), frRate(tiny))
		if sizing == 0 && frRate(tiny) >= 5 {
			t.Errorf("tiny tenant false rejections %.1f%% on a clean network, target < 5%%", frRate(tiny))
		}
		for _, tr := range after.Tenants {
			if tr.Rejected[core.ReasonFetchNeeded] != 0 {
				t.Errorf("%s: fetch_needed %d with fetching on", tr.Tenant, tr.Rejected[core.ReasonFetchNeeded])
			}
		}
	}
}

type faultCase struct {
	cfg  Config
	desc string
}

func randomFaultCase(seed uint64) faultCase {
	r := rand.New(rand.NewPCG(seed, 0x5555))
	pick := func(xs ...time.Duration) time.Duration { return xs[r.IntN(len(xs))] }
	pickF := func(xs ...float64) float64 { return xs[r.IntN(len(xs))] }
	nodes := []int{2, 3, 5, 10}[r.IntN(4)]
	net := memnet.Options{
		MinDelay: pick(0, 100*time.Microsecond, time.Millisecond),
		MaxDelay: pick(time.Millisecond, 8*time.Millisecond, 50*time.Millisecond, 3*time.Second),
		DropRate: pickF(0, 0.05, 0.2),
		DupRate:  pickF(0, 0.05, 0.2),
	}
	cfg := Config{
		Seed:           seed,
		Nodes:          nodes,
		Tenants:        draftTenants(),
		SizingPrompt:   []int64{0, 1357}[r.IntN(2)],
		Load:           pickF(0.5, 1, 3, 10),
		Duration:       2 * time.Minute,
		ClockSkew:      0.02,
		Net:            net,
		CrashEvery:     pick(0, 5*time.Second, 20*time.Second),
		Downtime:       pick(500*time.Millisecond, 3*time.Second),
		PartitionEvery: pick(0, 10*time.Second, 30*time.Second),
		PartitionFor:   pick(time.Second, 10*time.Second),
	}
	cfg.Sticky = pickF(0, 0.8)
	cfg.LoanTTL = pick(core.NoLoans, 250*time.Millisecond, core.DefaultLoanTTL)
	desc := fmt.Sprintf("N=%d load=%v sizing=%d delay=%v..%v drop=%v dup=%v crash=%v/%v partition=%v/%v sticky=%v loan_ttl=%v",
		nodes, cfg.Load, cfg.SizingPrompt, net.MinDelay, net.MaxDelay, net.DropRate, net.DupRate, cfg.CrashEvery, cfg.Downtime, cfg.PartitionEvery, cfg.PartitionFor, cfg.Sticky, cfg.LoanTTL)
	return faultCase{cfg: cfg, desc: desc}
}

func TestThousandFaultySeedsKeepEveryInvariant(t *testing.T) {
	seeds := uint64(1000)
	if testing.Short() || raceEnabled {
		seeds = 100
	}
	var mu sync.Mutex
	var total core.Counters
	var crashes, partitions, lost, dropped, duplicated, partitioned, requests int
	t.Run("seeds", func(t *testing.T) {
		for seed := uint64(1); seed <= seeds; seed++ {
			seed := seed
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				t.Parallel()
				fc := randomFaultCase(seed)
				res, err := Run(fc.cfg)
				if err != nil {
					t.Fatal(err)
				}
				if res.ViolationCount != 0 || res.BadPayloads != 0 {
					t.Fatalf("seed %d (%s): %d violations, %d bad payloads, first %+v", seed, fc.desc, res.ViolationCount, res.BadPayloads, res.Violations)
				}
				mu.Lock()
				defer mu.Unlock()
				AddCounters(&total, res.Counters)
				crashes += res.Crashes
				partitions += res.Partitions
				dropped += res.Net.Dropped
				duplicated += res.Net.Duplicated
				partitioned += res.Net.Partitioned
				requests += res.Requests
				for _, tr := range res.Tenants {
					lost += tr.LostReconciles
				}
			})
		}
	})
	t.Logf("RESULT fault_suite seeds=%d requests=%d crashes=%d partitions=%d net_dropped=%d net_duplicated=%d net_partitioned=%d lost_reconciles=%d charges_lost_tokens=%.1f counters=%+v",
		seeds, requests, crashes, partitions, dropped, duplicated, partitioned, lost, total.ChargesLost.Tokens(), total)
	for name, v := range map[string]int{
		"crashes": crashes, "partitions": partitions, "dropped": dropped, "duplicated": duplicated,
		"duplicate hits": total.Duplicates, "late grants returned": total.LateGrantsReturned,
		"stale epochs": total.StaleEpoch, "attempt timeouts": total.AttemptTimeouts, "lost reconciles": lost,
		"loans accepted": total.LoansAccepted, "loans refused": total.LoansRefused, "late loan grants": total.LateLoanGrants,
		"loan returns applied": total.LoanReturnsApplied, "loan returns ignored": total.LoanReturnsIgnored, "loans restored": total.LoansRestored,
	} {
		if v == 0 {
			t.Errorf("the suite never exercised %s; it proves less than it claims", name)
		}
	}
}

func TestFaultyRunIsDeterministic(t *testing.T) {
	fc := randomFaultCase(7)
	fc.cfg.Nodes, fc.cfg.CrashEvery, fc.cfg.PartitionEvery = 5, 5*time.Second, 10*time.Second
	fc.cfg.Net = memnet.Options{MaxDelay: 8 * time.Millisecond, DropRate: 0.05, DupRate: 0.05}
	a, b := mustRun(t, fc.cfg), mustRun(t, fc.cfg)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("same seed with faults gave different results")
	}
	if a.Crashes == 0 || a.Partitions == 0 || a.Counters.LateGrantsReturned == 0 {
		t.Fatalf("the run had no faults to be deterministic about: %+v", a.Counters)
	}
}

func crashHeavy(full bool) Config {
	return Config{Seed: 3, Nodes: 5, Tenants: draftTenants(), Load: 10, Duration: 10 * time.Minute, ClockSkew: 0.01,
		CrashEvery: 5 * time.Second, Downtime: 500 * time.Millisecond, StartFullOnRestart: full}
}

func TestFullBucketOnRestartIsCaught(t *testing.T) {
	healthy := mustRun(t, crashHeavy(false))
	broken := mustRun(t, crashHeavy(true))
	t.Logf("RESULT broken_variant=full_bucket_on_restart crashes=%d violations=%d by_kind=%v", broken.Crashes, broken.ViolationCount, kinds(broken))
	t.Logf("RESULT same_schedule empty_start crashes=%d violations=%d", healthy.Crashes, healthy.ViolationCount)
	if healthy.ViolationCount != 0 {
		t.Fatalf("empty start with the same crashes must be safe: %+v", healthy.Violations[0])
	}
	if kinds(broken)["I3 window bound"] == 0 {
		t.Fatal("restarting with a full bucket mints a holder's capacity per restart; I3 should catch it")
	}
}

func TestDuplicatesBeyondTheDedupWindowAreCaught(t *testing.T) {
	cfg := Config{Seed: 5, Nodes: 5, Tenants: draftTenants(), Load: 3, Duration: 5 * time.Minute, ClockSkew: 0.01,
		Net: memnet.Options{MaxDelay: 2 * core.DedupWindow, DupRate: 0.5}}
	res := mustRun(t, cfg)
	t.Logf("RESULT broken_variant=delay_beyond_dedup_window violations=%d by_kind=%v counters=%+v", res.ViolationCount, kinds(res), res.Counters)
	if kinds(res)["I4r settle applied twice"] == 0 {
		t.Fatal("a settle duplicated more than the dedup window apart is applied twice; I4r should catch it")
	}
	if kinds(res)["I3 window bound"] != 0 {
		t.Log("note: I3 also fired")
	}
	cfg.Net.MaxDelay = core.DedupWindow / 2
	if ok := mustRun(t, cfg); ok.ViolationCount != 0 {
		t.Fatalf("delays inside the window must stay safe: %+v", ok.Violations[0])
	}
}

func TestTakeTimingIsNotAViolation(t *testing.T) {
	fast := []core.Tenant{{ID: "fast-small-burst", TPM: 60000, Burst: 2000}}
	bad := 0
	seeds := uint64(300)
	if raceEnabled {
		seeds = 30
	}
	for seed := uint64(1); seed <= seeds; seed++ {
		for _, n := range []int{2, 5} {
			res := mustRun(t, Config{Seed: seed, Nodes: n, Tenants: fast, Load: 2, Duration: 2 * time.Minute, ClockSkew: 0.01,
				Net: memnet.Options{MinDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond}})
			if res.ViolationCount != 0 {
				bad++
				if bad <= 3 {
					t.Errorf("seed %d N=%d: a correct core was flagged: %d violations, first %+v", seed, n, res.ViolationCount, res.Violations[0])
				}
			}
		}
	}
	t.Logf("RESULT take_timing runs=%d flagged=%d", 2*seeds, bad)
}
