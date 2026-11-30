package core

import (
	"errors"
	"strings"
	"testing"
)

func TestDefaultsApplied(t *testing.T) {
	c := Config{Self: "a", Nodes: []string{"a"}, Tenants: []Tenant{{ID: "t", TPM: 5000}}}.withDefaults()
	got := c.Tenants[0]
	if got.Burst != 5000 || got.MaxTokens != DefaultMaxTokens || c.TypicalPrompt != DefaultTypicalPrompt {
		t.Fatalf("defaults not applied: %+v, typical prompt %d", got, c.TypicalPrompt)
	}
	if c.NMax(got) != 262+1024 {
		t.Fatalf("n_max = %d, want 1286", c.NMax(got))
	}
	if c.SizingPrompt != c.TypicalPrompt || c.SizingNMax(got) != c.NMax(got) {
		t.Fatalf("sizing prompt %d should default to the typical prompt %d", c.SizingPrompt, c.TypicalPrompt)
	}
}

func TestDefaultsDoNotMutateInput(t *testing.T) {
	in := Config{Self: "a", Nodes: []string{"a"}, Tenants: []Tenant{{ID: "t", TPM: 5000}}}
	_ = in.withDefaults()
	if in.Tenants[0].Burst != 0 {
		t.Fatalf("withDefaults changed the caller's tenant slice")
	}
}

func TestValidation(t *testing.T) {
	long := strings.Repeat("x", 65)
	ok := Tenant{ID: "t", TPM: 5000}
	cases := []struct {
		name string
		cfg  Config
		want string
	}{
		{"no nodes", Config{Self: "a"}, "node list is empty"},
		{"empty node", Config{Self: "a", Nodes: []string{"a", ""}}, "empty node ID"},
		{"long node", Config{Self: "a", Nodes: []string{"a", strings.Repeat("n", 33)}}, "longer than 32"},
		{"duplicate node", Config{Self: "a", Nodes: []string{"a", "b", "a"}}, "duplicate node ID"},
		{"self missing", Config{Self: "z", Nodes: []string{"a", "b"}}, "not in the node list"},
		{"negative prompt", Config{Self: "a", Nodes: []string{"a"}, TypicalPrompt: -1}, "negative"},
		{"sizing below typical", Config{Self: "a", Nodes: []string{"a"}, SizingPrompt: 100}, "sizing prompt 100 out of range (262.."},
		{"negative sizing", Config{Self: "a", Nodes: []string{"a"}, SizingPrompt: -1}, "sizing prompt -1"},
		{"huge sizing", Config{Self: "a", Nodes: []string{"a"}, SizingPrompt: MaxTokensPerTenant + 1}, "sizing prompt"},
		{"empty tenant", Config{Self: "a", Nodes: []string{"a"}, Tenants: []Tenant{{TPM: 5000}}}, "empty tenant ID"},
		{"long tenant", Config{Self: "a", Nodes: []string{"a"}, Tenants: []Tenant{{ID: long, TPM: 5000}}}, "longer than 64"},
		{"duplicate tenant", Config{Self: "a", Nodes: []string{"a"}, Tenants: []Tenant{ok, ok}}, "duplicate tenant"},
		{"zero tpm", Config{Self: "a", Nodes: []string{"a"}, Tenants: []Tenant{{ID: "t"}}}, "TPM 0"},
		{"huge tpm", Config{Self: "a", Nodes: []string{"a"}, Tenants: []Tenant{{ID: "t", TPM: MaxTokensPerTenant + 1, Burst: 5000}}}, "TPM"},
		{"negative burst", Config{Self: "a", Nodes: []string{"a"}, Tenants: []Tenant{{ID: "t", TPM: 5000, Burst: -1}}}, "burst -1"},
		{"burst too small", Config{Self: "a", Nodes: []string{"a"}, Tenants: []Tenant{{ID: "t", TPM: 1000}}}, "can't hold one reservation"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := PlanTenants(tc.cfg)
			if err == nil {
				t.Fatalf("want error containing %q, got nil", tc.want)
			}
			if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want ErrInvalidConfig containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestBurstFloorMatchesTheTeamLoader(t *testing.T) {
	cases := []struct {
		name    string
		typical int64
		tpm     int64
		ok      bool
	}{
		{"loader minimum", 0, 1024 + 262, true},
		{"one below the loader minimum", 0, 1024 + 261, false},
		{"small typical prompt keeps its own floor", 50, 1024 + 50, true},
		{"one below a small typical prompt", 50, 1024 + 49, false},
	}
	for _, tc := range cases {
		for _, n := range []int{1, 5} {
			cfg := Config{Self: "gw-1", Nodes: nodeNames(n), TypicalPrompt: tc.typical, Tenants: []Tenant{{ID: "t", TPM: tc.tpm, MaxTokens: 1024}}}
			plans, err := PlanTenants(cfg)
			if !tc.ok {
				if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "can't hold one reservation") {
					t.Fatalf("%s, N=%d: want a burst error, got %v", tc.name, n, err)
				}
				continue
			}
			if err != nil {
				t.Fatalf("%s, N=%d: %v", tc.name, n, err)
			}
			if plans[0].K != 1 || plans[0].HolderCap != Tokens(tc.tpm) {
				t.Fatalf("%s, N=%d: k=%d holder cap %d, want 1 and the whole burst", tc.name, n, plans[0].K, plans[0].HolderCap)
			}
		}
	}
}

func TestDraftConfigIsValid(t *testing.T) {
	for _, n := range []int{1, 5, 10} {
		if _, err := PlanTenants(draftConfig("gw-1", n)); err != nil {
			t.Fatalf("N=%d: %v", n, err)
		}
	}
}
