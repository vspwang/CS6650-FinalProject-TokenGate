// Package config loads the tenant quota file (config/tenants.yaml) shared by
// the gateway and every limiter strategy.
//
// See config/README.md and the comment block at the top of tenants.yaml for
// the schema.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	// DefaultMaxTokens is used when defaults.max_tokens is not set.
	DefaultMaxTokens int64 = 1024
	// DefaultMaxTokensCap is used when defaults.max_tokens_cap is not set.
	DefaultMaxTokensCap int64 = 4096

	// MinPromptTokens is the prompt headroom a tenant's bucket must hold on
	// top of max_tokens. It is the median prompt length in the BurstGPT
	// trace. A tenant whose burst is below max_tokens + MinPromptTokens
	// could never admit even a median-length request, so the loader
	// rejects it.
	MinPromptTokens int64 = 262
)

// Tier is a tenant's priority tier. It has no behaviour yet; it is reserved
// for the priority-tiers stretch goal (#42).
type Tier string

const (
	TierStandard Tier = "standard"
	TierPremium  Tier = "premium"
)

func (t Tier) valid() bool {
	switch t {
	case TierStandard, TierPremium:
		return true
	}
	return false
}

// Defaults holds the top-level defaults block, after built-in defaults have
// been applied.
type Defaults struct {
	// MaxTokens is the completion budget used for tenants that don't set
	// their own max_tokens.
	MaxTokens int64
	// MaxTokensCap is the largest max_tokens any tenant may be configured with.
	MaxTokensCap int64
}

// Tenant is one tenant's validated quota with all defaults applied.
type Tenant struct {
	// ID is the tenant's map key; it must match the X-Tenant-ID header exactly.
	ID string
	// TPM is the refill rate in tokens per minute (input + output).
	TPM int64
	// Burst is the bucket capacity. It is always >= TPM and
	// >= MaxTokens + MinPromptTokens.
	Burst int64
	// MaxTokens is the max_tokens used for requests that omit it, and the
	// most any single request may ask for. Always <= the file's max_tokens_cap.
	MaxTokens int64
	// Tier is the tenant's priority tier.
	Tier Tier
}

// Config is the validated contents of a tenants file.
type Config struct {
	Defaults Defaults
	// Tenants is keyed by tenant ID.
	Tenants map[string]Tenant
}

// Tenant returns the tenant with the given ID, and false if there is none.
func (c *Config) Tenant(id string) (Tenant, bool) {
	t, ok := c.Tenants[id]
	return t, ok
}

// Raw YAML shapes. Pointer fields let validation tell "missing" from an
// explicit zero.
type rawFile struct {
	Defaults *rawDefaults          `yaml:"defaults"`
	Tenants  map[string]*rawTenant `yaml:"tenants"`
}

type rawDefaults struct {
	MaxTokens    *strictInt `yaml:"max_tokens"`
	MaxTokensCap *strictInt `yaml:"max_tokens_cap"`
}

type rawTenant struct {
	TPM       *strictInt `yaml:"tpm"`
	Burst     *strictInt `yaml:"burst"`
	MaxTokens *strictInt `yaml:"max_tokens"`
	Tier      *string    `yaml:"tier"`
}

// strictInt accepts only YAML integers. Plain int64 fields would let yaml.v3
// silently truncate floats (tpm: 1.5 becomes 1).
type strictInt int64

func (s *strictInt) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode || n.ShortTag() != "!!int" {
		return fmt.Errorf("line %d: expected an integer, got %q", n.Line, n.Value)
	}
	var v int64
	if err := n.Decode(&v); err != nil {
		return err
	}
	*s = strictInt(v)
	return nil
}

// Load reads, validates and applies defaults to the tenants file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	cfg, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	return cfg, nil
}

// Parse validates tenants-file contents and applies defaults. Unknown fields,
// duplicate tenant IDs and invalid quotas are errors; when several tenants
// are invalid, every problem is reported (joined with errors.Join).
func Parse(data []byte) (*Config, error) {
	var raw rawFile
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&raw); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("file is empty")
		}
		return nil, fmt.Errorf("parse: %w", err)
	}
	// Reject a second YAML document ("---") rather than silently ignoring it.
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, errors.New("parse: file must contain a single YAML document")
	}

	defaults, err := buildDefaults(raw.Defaults)
	if err != nil {
		return nil, err
	}

	var errs []error
	if err := checkTenantKeys(data); err != nil {
		errs = append(errs, err)
	}
	if len(raw.Tenants) == 0 && len(errs) == 0 {
		return nil, errors.New("tenants: at least one tenant is required")
	}

	ids := make([]string, 0, len(raw.Tenants))
	for id := range raw.Tenants {
		ids = append(ids, id)
	}
	sort.Strings(ids) // deterministic error order

	tenants := make(map[string]Tenant, len(ids))
	for _, id := range ids {
		t, tErrs := buildTenant(id, raw.Tenants[id], defaults)
		if len(tErrs) > 0 {
			errs = append(errs, tErrs...)
			continue
		}
		tenants[id] = t
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return &Config{Defaults: defaults, Tenants: tenants}, nil
}

// checkTenantKeys catches null tenant IDs ("~:" or a bare key), which yaml.v3
// silently drops when decoding into a map[string]. Duplicate keys are already
// rejected by the decoder.
func checkTenantKeys(data []byte) error {
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil || len(root.Content) == 0 {
		return nil // already decoded successfully above; nothing more to check
	}
	doc := root.Content[0]
	if doc.Kind != yaml.MappingNode {
		return nil
	}
	var errs []error
	for i := 0; i+1 < len(doc.Content); i += 2 {
		if doc.Content[i].Value != "tenants" || doc.Content[i+1].Kind != yaml.MappingNode {
			continue
		}
		m := doc.Content[i+1]
		for j := 0; j+1 < len(m.Content); j += 2 {
			if k := m.Content[j]; k.ShortTag() == "!!null" {
				errs = append(errs, fmt.Errorf("tenants: line %d: tenant id must not be empty (null key)", k.Line))
			}
		}
	}
	return errors.Join(errs...)
}

func buildDefaults(raw *rawDefaults) (Defaults, error) {
	d := Defaults{MaxTokens: DefaultMaxTokens, MaxTokensCap: DefaultMaxTokensCap}
	if raw != nil {
		if raw.MaxTokens != nil {
			d.MaxTokens = int64(*raw.MaxTokens)
		}
		if raw.MaxTokensCap != nil {
			d.MaxTokensCap = int64(*raw.MaxTokensCap)
		}
	}
	var errs []error
	if d.MaxTokensCap <= 0 {
		errs = append(errs, fmt.Errorf("defaults: max_tokens_cap must be > 0, got %d", d.MaxTokensCap))
	}
	if d.MaxTokens <= 0 {
		errs = append(errs, fmt.Errorf("defaults: max_tokens must be > 0, got %d", d.MaxTokens))
	} else if d.MaxTokensCap > 0 && d.MaxTokens > d.MaxTokensCap {
		errs = append(errs, fmt.Errorf("defaults: max_tokens (%d) must be <= max_tokens_cap (%d)", d.MaxTokens, d.MaxTokensCap))
	}
	return d, errors.Join(errs...)
}

func buildTenant(id string, raw *rawTenant, d Defaults) (Tenant, []error) {
	where := fmt.Sprintf("tenants.%q", id)
	var errs []error
	fail := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(where+": "+format, args...))
	}

	switch {
	case id == "":
		fail("tenant id must not be empty")
	case strings.TrimSpace(id) != id:
		fail("tenant id must not have leading or trailing whitespace (it must match X-Tenant-ID exactly)")
	}

	if raw == nil {
		fail("tpm is required")
		return Tenant{}, errs
	}

	t := Tenant{ID: id, MaxTokens: d.MaxTokens, Tier: TierStandard}

	if raw.TPM == nil {
		fail("tpm is required")
	} else if *raw.TPM <= 0 {
		fail("tpm must be > 0, got %d", *raw.TPM)
	} else {
		t.TPM = int64(*raw.TPM)
	}

	if raw.MaxTokens != nil {
		t.MaxTokens = int64(*raw.MaxTokens)
		if t.MaxTokens <= 0 {
			fail("max_tokens must be > 0, got %d", t.MaxTokens)
		} else if t.MaxTokens > d.MaxTokensCap {
			fail("max_tokens (%d) must be <= defaults.max_tokens_cap (%d)", t.MaxTokens, d.MaxTokensCap)
		}
	}

	if raw.Tier != nil {
		t.Tier = Tier(*raw.Tier)
		if !t.Tier.valid() {
			fail("unknown tier %q (want %q or %q)", *raw.Tier, TierStandard, TierPremium)
		}
	}

	// Burst checks only make sense once tpm is valid.
	if t.TPM > 0 {
		t.Burst = t.TPM
		if raw.Burst != nil {
			t.Burst = int64(*raw.Burst)
		}
		if t.Burst < t.TPM {
			fail("burst (%d) must be >= tpm (%d)", t.Burst, t.TPM)
		} else if need := t.MaxTokens + MinPromptTokens; t.MaxTokens > 0 && t.Burst < need {
			src := "burst"
			if raw.Burst == nil {
				src = "burst (defaulted to tpm)"
			}
			fail("%s %d cannot fit one request: need >= max_tokens (%d) + MinPromptTokens (%d) = %d; raise burst/tpm or lower max_tokens",
				src, t.Burst, t.MaxTokens, MinPromptTokens, need)
		}
	}

	return t, errs
}
