package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// TestLoadSample makes sure the committed sample file stays valid.
func TestLoadSample(t *testing.T) {
	cfg, err := Load("tenants.yaml")
	if err != nil {
		t.Fatalf("Load(tenants.yaml): %v", err)
	}
	want := map[string]Tenant{
		"tenant-small":  {ID: "tenant-small", TPM: 2000, Burst: 2000, MaxTokens: 512, Tier: TierStandard},
		"tenant-medium": {ID: "tenant-medium", TPM: 10000, Burst: 10000, MaxTokens: 1024, Tier: TierStandard},
		"tenant-large":  {ID: "tenant-large", TPM: 60000, Burst: 60000, MaxTokens: 1024, Tier: TierPremium},
	}
	if !reflect.DeepEqual(cfg.Tenants, want) {
		t.Errorf("tenants:\n got %+v\nwant %+v", cfg.Tenants, want)
	}
	if got, ok := cfg.Tenant("tenant-large"); !ok || got.Tier != TierPremium {
		t.Errorf("Tenant(tenant-large) = %+v, %v", got, ok)
	}
	if _, ok := cfg.Tenant("nope"); ok {
		t.Error("Tenant(nope) found a tenant")
	}
}

func TestLoadErrors(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Error("Load of missing file: want error")
	}

	path := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(path, []byte("tenants:\n  a: {tpm: 0}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Load(path)
	if err == nil || !strings.Contains(err.Error(), path) {
		t.Errorf("Load error should name the file %q, got %v", path, err)
	}
}

func TestParseValid(t *testing.T) {
	tests := []struct {
		name         string
		yaml         string
		wantDefaults Defaults
		want         map[string]Tenant
	}{
		{
			name: "all fields set",
			yaml: `
defaults: {max_tokens: 512, max_tokens_cap: 2048}
tenants:
  a: {tpm: 1000, burst: 3000, max_tokens: 2048, tier: premium}
`,
			wantDefaults: Defaults{MaxTokens: 512, MaxTokensCap: 2048},
			want: map[string]Tenant{
				"a": {ID: "a", TPM: 1000, Burst: 3000, MaxTokens: 2048, Tier: TierPremium},
			},
		},
		{
			name: "defaults block omitted uses built-ins",
			yaml: `
tenants:
  a: {tpm: 5000}
`,
			wantDefaults: Defaults{MaxTokens: DefaultMaxTokens, MaxTokensCap: DefaultMaxTokensCap},
			want: map[string]Tenant{
				"a": {ID: "a", TPM: 5000, Burst: 5000, MaxTokens: 1024, Tier: TierStandard},
			},
		},
		{
			name: "partial defaults block",
			yaml: `
defaults: {max_tokens: 256}
tenants:
  a: {tpm: 600}
`,
			wantDefaults: Defaults{MaxTokens: 256, MaxTokensCap: DefaultMaxTokensCap},
			want: map[string]Tenant{
				"a": {ID: "a", TPM: 600, Burst: 600, MaxTokens: 256, Tier: TierStandard},
			},
		},
		{
			name: "burst defaults to tpm, max_tokens to defaults, tier to standard",
			yaml: `
defaults: {max_tokens: 1024, max_tokens_cap: 4096}
tenants:
  a: {tpm: 2000}
  b: {tpm: 2000, max_tokens: 100, tier: standard}
`,
			wantDefaults: Defaults{MaxTokens: 1024, MaxTokensCap: 4096},
			want: map[string]Tenant{
				"a": {ID: "a", TPM: 2000, Burst: 2000, MaxTokens: 1024, Tier: TierStandard},
				"b": {ID: "b", TPM: 2000, Burst: 2000, MaxTokens: 100, Tier: TierStandard},
			},
		},
		{
			name: "burst exactly max_tokens + MinPromptTokens",
			yaml: `
tenants:
  a: {tpm: 1286}
`,
			wantDefaults: Defaults{MaxTokens: 1024, MaxTokensCap: 4096},
			want: map[string]Tenant{
				"a": {ID: "a", TPM: 1286, Burst: 1286, MaxTokens: 1024, Tier: TierStandard},
			},
		},
		{
			name: "low tpm made valid by larger burst",
			yaml: `
tenants:
  a: {tpm: 100, burst: 1286}
`,
			wantDefaults: Defaults{MaxTokens: 1024, MaxTokensCap: 4096},
			want: map[string]Tenant{
				"a": {ID: "a", TPM: 100, Burst: 1286, MaxTokens: 1024, Tier: TierStandard},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Parse([]byte(tc.yaml))
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if cfg.Defaults != tc.wantDefaults {
				t.Errorf("defaults = %+v, want %+v", cfg.Defaults, tc.wantDefaults)
			}
			if !reflect.DeepEqual(cfg.Tenants, tc.want) {
				t.Errorf("tenants:\n got %+v\nwant %+v", cfg.Tenants, tc.want)
			}
		})
	}
}

func TestParseInvalid(t *testing.T) {
	tests := []struct {
		name string
		yaml string
		// every substring must appear in the error
		want []string
	}{
		{"empty file", ``, []string{"file is empty"}},
		{"no tenants key", "defaults: {max_tokens: 10}\n", []string{"at least one tenant"}},
		{"empty tenants map", "tenants: {}\n", []string{"at least one tenant"}},
		{"not yaml", "tenants: [\n", []string{"parse"}},
		{"two documents", "tenants:\n  a: {tpm: 5000}\n---\ntenants: {}\n", []string{"single YAML document"}},

		{"tpm missing", "tenants:\n  a: {tier: standard}\n", []string{`tenants."a": tpm is required`}},
		{"tenant with no body", "tenants:\n  a:\n", []string{`tenants."a": tpm is required`}},
		{"tpm zero", "tenants:\n  a: {tpm: 0}\n", []string{`tenants."a": tpm must be > 0, got 0`}},
		{"tpm negative", "tenants:\n  a: {tpm: -5}\n", []string{"tpm must be > 0, got -5"}},
		{"tpm float is not truncated", "tenants:\n  a: {tpm: 1.5}\n", []string{"parse", `expected an integer, got "1.5"`}},
		{"tpm quoted string", "tenants:\n  a: {tpm: \"5000\"}\n", []string{`expected an integer, got "5000"`}},
		{"tpm exponent", "tenants:\n  a: {tpm: 1e4}\n", []string{`expected an integer, got "1e4"`}},
		{"burst float", "tenants:\n  a: {tpm: 5000, burst: 6000.5}\n", []string{`expected an integer, got "6000.5"`}},
		{"max_tokens float", "defaults: {max_tokens: 10.0}\ntenants:\n  a: {tpm: 5000}\n", []string{`expected an integer, got "10.0"`}},

		{"burst below tpm", "tenants:\n  a: {tpm: 5000, burst: 4999}\n", []string{`tenants."a": burst (4999) must be >= tpm (5000)`}},
		{"defaulted burst cannot fit request", "tenants:\n  a: {tpm: 1000}\n",
			[]string{`tenants."a"`, "burst (defaulted to tpm) 1000 cannot fit one request", "= 1286"}},
		{"explicit burst cannot fit request", "tenants:\n  a: {tpm: 500, burst: 1285}\n",
			[]string{"burst 1285 cannot fit one request", "max_tokens (1024) + MinPromptTokens (262) = 1286"}},
		{"tenant max_tokens used for fit check", "tenants:\n  a: {tpm: 3000, max_tokens: 4000}\n",
			[]string{"cannot fit one request", "= 4262"}},

		{"unknown tier", "tenants:\n  a: {tpm: 5000, tier: gold}\n", []string{`tenants."a": unknown tier "gold"`}},
		{"empty tier", "tenants:\n  a: {tpm: 5000, tier: \"\"}\n", []string{`unknown tier ""`}},
		{"tier wrong case", "tenants:\n  a: {tpm: 5000, tier: Premium}\n", []string{`unknown tier "Premium"`}},

		{"duplicate id", "tenants:\n  a: {tpm: 5000}\n  a: {tpm: 6000}\n", []string{`"a" already defined`}},
		{"empty id", "tenants:\n  \"\": {tpm: 5000}\n", []string{"tenant id must not be empty"}},
		{"null id", "tenants:\n  ~: {tpm: 5000}\n", []string{"tenant id must not be empty"}},
		{"null id next to a valid tenant is not dropped", "tenants:\n  a: {tpm: 5000}\n  ~: {tpm: 5000}\n",
			[]string{"line 3: tenant id must not be empty (null key)"}},
		{"whitespace id", "tenants:\n  \" a\": {tpm: 5000}\n", []string{"leading or trailing whitespace"}},

		{"max_tokens zero", "tenants:\n  a: {tpm: 5000, max_tokens: 0}\n", []string{"max_tokens must be > 0, got 0"}},
		{"max_tokens over cap", "tenants:\n  a: {tpm: 10000, max_tokens: 4097}\n",
			[]string{"max_tokens (4097) must be <= defaults.max_tokens_cap (4096)"}},
		{"defaults max_tokens over cap", "defaults: {max_tokens: 5000, max_tokens_cap: 4096}\ntenants:\n  a: {tpm: 10000}\n",
			[]string{"defaults: max_tokens (5000) must be <= max_tokens_cap (4096)"}},
		{"defaults max_tokens zero", "defaults: {max_tokens: 0}\ntenants:\n  a: {tpm: 10000}\n",
			[]string{"defaults: max_tokens must be > 0"}},
		{"defaults cap zero", "defaults: {max_tokens_cap: 0}\ntenants:\n  a: {tpm: 10000}\n",
			[]string{"defaults: max_tokens_cap must be > 0"}},

		{"misspelled tenant field", "tenants:\n  a: {tmp: 5000}\n", []string{"field tmp not found"}},
		{"unknown top-level field", "tenant:\n  a: {tpm: 5000}\n", []string{"field tenant not found"}},
		{"unknown defaults field", "defaults: {max_token: 10}\ntenants:\n  a: {tpm: 5000}\n", []string{"field max_token not found"}},

		{"all tenant errors reported", "tenants:\n  a: {tpm: 0}\n  b: {tpm: 5000, tier: gold}\n",
			[]string{`tenants."a": tpm must be > 0`, `tenants."b": unknown tier "gold"`}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Parse([]byte(tc.yaml))
			if err == nil {
				t.Fatalf("Parse succeeded, want error; got %+v", cfg)
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q\n does not contain %q", err, w)
				}
			}
		})
	}
}
