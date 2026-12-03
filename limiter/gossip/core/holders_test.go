package core

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestDraftPlanMatchesSpec(t *testing.T) {
	want := map[int]map[string]struct {
		k         int
		cap, rate Milli
	}{
		5: {
			"tenant-large":  {5, 12_000_000, 12_000_000},
			"tenant-medium": {5, 4_000_000, 4_000_000},
			"tenant-small":  {3, 1_666_666, 1_666_666},
			"tenant-tiny":   {1, 1_000_000, 1_000_000},
		},
		10: {
			"tenant-large":  {10, 6_000_000, 6_000_000},
			"tenant-medium": {10, 2_000_000, 2_000_000},
			"tenant-small":  {3, 1_666_666, 1_666_666},
			"tenant-tiny":   {1, 1_000_000, 1_000_000},
		},
	}
	for n, tenants := range want {
		plans, err := PlanTenants(draftConfig("gw-1", n))
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range plans {
			w := tenants[p.ID]
			if p.K != w.k || p.HolderCap != w.cap || p.HolderRatePerMin != w.rate {
				t.Errorf("N=%d %s: got k=%d cap=%d rate=%d, want k=%d cap=%d rate=%d",
					n, p.ID, p.K, p.HolderCap, p.HolderRatePerMin, w.k, w.cap, w.rate)
			}
			if len(p.Holders()) != p.K {
				t.Errorf("N=%d %s: %d holders, want %d", n, p.ID, len(p.Holders()), p.K)
			}
		}
	}
}

func TestSizingPromptOnlyChangesK(t *testing.T) {
	want := map[int]map[string]int{
		5:  {"tenant-large": 5, "tenant-medium": 5, "tenant-small": 2, "tenant-tiny": 1},
		10: {"tenant-large": 10, "tenant-medium": 8, "tenant-small": 2, "tenant-tiny": 1},
	}
	for n, ks := range want {
		cfg := draftConfig("gw-1", n)
		cfg.SizingPrompt = 1357
		plans, err := PlanTenants(cfg)
		if err != nil {
			t.Fatalf("N=%d: a sizing prompt above the tiny tenant's burst must still validate: %v", n, err)
		}
		for _, p := range plans {
			if p.K != ks[p.ID] {
				t.Errorf("N=%d %s: k=%d, want %d", n, p.ID, p.K, ks[p.ID])
			}
			wantNMax := DefaultTypicalPrompt + DefaultMaxTokens
			if p.ID == "tenant-tiny" {
				wantNMax = DefaultTypicalPrompt + 256
			}
			if p.NMax != wantNMax || p.SizingNMax != p.NMax-DefaultTypicalPrompt+1357 {
				t.Errorf("N=%d %s: n_max %d (want %d), sizing n_max %d", n, p.ID, p.NMax, wantNMax, p.SizingNMax)
			}
		}
	}
}

func TestRankingIgnoresListOrder(t *testing.T) {
	nodes := nodeNames(10)
	want := RankNodes("tenant-small", nodes)
	r := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 20; i++ {
		shuffled := append([]string(nil), nodes...)
		r.Shuffle(len(shuffled), func(a, b int) { shuffled[a], shuffled[b] = shuffled[b], shuffled[a] })
		if got := RankNodes("tenant-small", shuffled); !slices.Equal(got, want) {
			t.Fatalf("ranking depends on list order:\n got %v\nwant %v", got, want)
		}
	}
}

func TestRemovingANodeKeepsTheOthersInOrder(t *testing.T) {
	nodes := nodeNames(10)
	full := RankNodes("tenant-small", nodes)
	for _, gone := range nodes {
		rest := slices.DeleteFunc(append([]string(nil), nodes...), func(s string) bool { return s == gone })
		want := slices.DeleteFunc(append([]string(nil), full...), func(s string) bool { return s == gone })
		if got := RankNodes("tenant-small", rest); !slices.Equal(got, want) {
			t.Fatalf("removing %s reordered the rest:\n got %v\nwant %v", gone, got, want)
		}
	}
}

func TestSplitNeverExceedsQuotaAndFitsOneRequest(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 7))
	for i := 0; i < 5000; i++ {
		n := 1 + r.IntN(12)
		maxTokens := int64(1 + r.IntN(4096))
		nmax := DefaultTypicalPrompt + maxTokens
		burst := nmax + r.Int64N(200_000)
		tpm := int64(1 + r.IntN(200_000))
		sizing := DefaultTypicalPrompt + r.Int64N(8000)
		cfg := Config{Self: "gw-1", Nodes: nodeNames(n), SizingPrompt: sizing, Tenants: []Tenant{{ID: "t", TPM: tpm, Burst: burst, MaxTokens: maxTokens}}}
		plans, err := PlanTenants(cfg)
		if err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		p := plans[0]
		k := Milli(p.K)
		switch {
		case p.K < 1 || p.K > n:
			t.Fatalf("case %d: k=%d outside 1..%d", i, p.K, n)
		case p.HolderCap*k > Tokens(burst):
			t.Fatalf("case %d: k*cap=%d > burst=%d", i, p.HolderCap*k, Tokens(burst))
		case p.HolderRatePerMin*k > Tokens(tpm):
			t.Fatalf("case %d: k*rate=%d > tpm=%d", i, p.HolderRatePerMin*k, Tokens(tpm))
		case Tokens(burst)-p.HolderCap*k >= k:
			t.Fatalf("case %d: rounding lost %d milli-tokens, more than k-1", i, Tokens(burst)-p.HolderCap*k)
		case p.HolderCap < Tokens(nmax):
			t.Fatalf("case %d: holder cap %d can't fit n_max %d", i, p.HolderCap, Tokens(nmax))
		}
	}
}

func TestFirstHoldersSpreadAcrossNodes(t *testing.T) {
	for _, n := range []int{5, 10} {
		nodes := make([]string, n)
		for i := range nodes {
			nodes[i] = fmt.Sprintf("gw-%d", i+1)
		}
		const tenants = 1000
		first := map[string]int{}
		for i := range tenants {
			first[RankNodes(fmt.Sprintf("tenant-%d", i), nodes)[0]]++
		}
		fair := tenants / n
		for _, id := range nodes {
			if c := first[id]; c < fair*2/3 || c > fair*4/3 {
				t.Errorf("N=%d: %s is the first holder of %d of %d tenants, want %d±1/3", n, id, c, tenants, fair)
			}
		}
	}
}
