package core

import (
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

const (
	DefaultTypicalPrompt int64 = 262
	MinPromptTokens      int64 = 262
	DefaultMaxTokens     int64 = 1024
	MaxNodeIDBytes             = 32
	MaxTenantIDBytes           = 64
	MaxTokensPerTenant   int64 = 1_000_000_000_000

	DefaultFetchDeadline  = 20 * time.Millisecond
	DefaultAttemptTimeout = 10 * time.Millisecond
	NoFetch               = time.Duration(-1)
	DedupWindow           = 30 * time.Second

	DefaultLoanTTL    = 2 * time.Second
	DefaultLoanMargin = 0.10
	DefaultLoanChunk  = 2
	DefaultLoanAfter  = 2
	NoLoans           = time.Duration(-1)
)

var ErrInvalidConfig = errors.New("core: invalid config")

type Tenant struct {
	ID        string
	TPM       int64
	Burst     int64
	MaxTokens int64
}

type Config struct {
	Self          string
	Nodes         []string
	Tenants       []Tenant
	TypicalPrompt int64
	SizingPrompt  int64

	Epoch           uint64
	FetchDeadline   time.Duration
	AttemptTimeout  time.Duration
	UnsafeStartFull bool

	LoanTTL            time.Duration
	LoanMargin         float64
	LoanChunk          int64
	LoanAfter          int
	UnsafeNoQuarantine bool
}

func (c Config) LoansOn() bool {
	return c.LoanTTL != NoLoans && c.FetchDeadline != NoFetch && len(c.Nodes) > 1
}

func (c Config) withDefaults() Config {
	out := c
	out.Nodes = append([]string(nil), c.Nodes...)
	out.Tenants = make([]Tenant, len(c.Tenants))
	for i, t := range c.Tenants {
		if t.Burst == 0 {
			t.Burst = t.TPM
		}
		if t.MaxTokens == 0 {
			t.MaxTokens = DefaultMaxTokens
		}
		out.Tenants[i] = t
	}
	if out.TypicalPrompt == 0 {
		out.TypicalPrompt = DefaultTypicalPrompt
	}
	if out.SizingPrompt == 0 {
		out.SizingPrompt = out.TypicalPrompt
	}
	if out.FetchDeadline == 0 {
		out.FetchDeadline = DefaultFetchDeadline
	}
	if out.AttemptTimeout == 0 {
		out.AttemptTimeout = DefaultAttemptTimeout
	}
	if out.LoanTTL == 0 {
		out.LoanTTL = DefaultLoanTTL
	}
	if out.LoanMargin == 0 {
		out.LoanMargin = DefaultLoanMargin
	}
	if out.LoanChunk == 0 {
		out.LoanChunk = DefaultLoanChunk
	}
	if out.LoanAfter == 0 {
		out.LoanAfter = DefaultLoanAfter
	}
	return out
}

func (c Config) NMax(t Tenant) int64 {
	return c.TypicalPrompt + t.MaxTokens
}

func (c Config) SizingNMax(t Tenant) int64 {
	return c.SizingPrompt + t.MaxTokens
}

func (c Config) minBurst(t Tenant) int64 {
	return min(c.TypicalPrompt, MinPromptTokens) + t.MaxTokens
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidConfig}, args...)...)
}

func (c Config) validate() error {
	if len(c.Nodes) == 0 {
		return invalid("node list is empty")
	}
	seen := make(map[string]bool, len(c.Nodes))
	for _, n := range c.Nodes {
		switch {
		case n == "":
			return invalid("empty node ID")
		case !utf8.ValidString(n):
			return invalid("node ID %q is not valid UTF-8", n)
		case len(n) > MaxNodeIDBytes:
			return invalid("node ID %q longer than %d bytes", n, MaxNodeIDBytes)
		case seen[n]:
			return invalid("duplicate node ID %q", n)
		}
		seen[n] = true
	}
	if !seen[c.Self] {
		return invalid("self %q is not in the node list", c.Self)
	}
	if c.TypicalPrompt < 0 {
		return invalid("typical prompt %d is negative", c.TypicalPrompt)
	}
	if c.SizingPrompt < c.TypicalPrompt || c.SizingPrompt > MaxTokensPerTenant {
		return invalid("sizing prompt %d out of range (%d..%d)", c.SizingPrompt, c.TypicalPrompt, MaxTokensPerTenant)
	}
	if c.FetchDeadline < 0 && c.FetchDeadline != NoFetch {
		return invalid("fetch deadline %v is negative; use NoFetch to turn fetching off", c.FetchDeadline)
	}
	if c.AttemptTimeout < 0 || c.AttemptTimeout > DedupWindow || c.FetchDeadline > DedupWindow {
		return invalid("fetch deadline %v or attempt timeout %v out of range (0..%v)", c.FetchDeadline, c.AttemptTimeout, DedupWindow)
	}
	if c.LoanTTL != NoLoans && (c.LoanTTL < time.Millisecond || c.LoanTTL > DedupWindow) {
		return invalid("loan TTL %v out of range (1ms..%v); use NoLoans to turn loans off", c.LoanTTL, DedupWindow)
	}
	if !(c.LoanMargin >= 0 && c.LoanMargin <= 1) {
		return invalid("loan margin %v out of range [0..1]", c.LoanMargin)
	}
	if c.LoanChunk < 1 || c.LoanChunk > 1000 || c.LoanAfter < 1 {
		return invalid("loan chunk %d (1..1000) or loan trigger %d (>= 1) out of range", c.LoanChunk, c.LoanAfter)
	}
	ids := make(map[string]bool, len(c.Tenants))
	for _, t := range c.Tenants {
		switch {
		case t.ID == "":
			return invalid("empty tenant ID")
		case !utf8.ValidString(t.ID):
			return invalid("tenant ID %q is not valid UTF-8", t.ID)
		case len(t.ID) > MaxTenantIDBytes:
			return invalid("tenant ID %q longer than %d bytes", t.ID, MaxTenantIDBytes)
		case ids[t.ID]:
			return invalid("duplicate tenant ID %q", t.ID)
		case t.TPM <= 0 || t.TPM > MaxTokensPerTenant:
			return invalid("tenant %q: TPM %d out of range (1..%d)", t.ID, t.TPM, MaxTokensPerTenant)
		case t.Burst <= 0 || t.Burst > MaxTokensPerTenant:
			return invalid("tenant %q: burst %d out of range (1..%d)", t.ID, t.Burst, MaxTokensPerTenant)
		case t.MaxTokens <= 0 || t.MaxTokens > MaxTokensPerTenant:
			return invalid("tenant %q: max_tokens %d out of range (1..%d)", t.ID, t.MaxTokens, MaxTokensPerTenant)
		case t.Burst < c.minBurst(t):
			return invalid("tenant %q: burst %d can't hold one reservation of %d (a %d-token prompt + max_tokens)", t.ID, t.Burst, c.minBurst(t), c.minBurst(t)-t.MaxTokens)
		}
		ids[t.ID] = true
	}
	return nil
}
