package trace

import (
	"errors"
	"math/rand/v2"
	"sort"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
)

// Assigner maps trace requests to tenants. BurstGPT has no user column, so
// each request is given to a tenant at random, weighted by the tenant's TPM:
// a tenant with 6x the budget gets about 6x the requests. Every tenant then
// sees roughly the same load relative to its quota.
//
// The same tenants and seed always produce the same sequence of picks.
type Assigner struct {
	ids     []string
	weights []float64
	cum     []float64 // cumulative weights; the last element is 1
	rng     *rand.Rand
}

// NewAssigner builds an Assigner over tenants, seeded with seed.
func NewAssigner(tenants []config.Tenant, seed uint64) (*Assigner, error) {
	if len(tenants) == 0 {
		return nil, errors.New("trace: no tenants to assign to")
	}
	sorted := append([]config.Tenant(nil), tenants...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })

	var total int64
	for _, t := range sorted {
		if t.TPM <= 0 {
			return nil, errors.New("trace: tenant " + t.ID + " has non-positive tpm")
		}
		total += t.TPM
	}

	a := &Assigner{rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
	var acc float64
	for _, t := range sorted {
		w := float64(t.TPM) / float64(total)
		acc += w
		a.ids = append(a.ids, t.ID)
		a.weights = append(a.weights, w)
		a.cum = append(a.cum, acc)
	}
	a.cum[len(a.cum)-1] = 1
	return a, nil
}

// TenantsOf returns the tenants in a loaded config, in no particular order.
func TenantsOf(cfg *config.Config) []config.Tenant {
	out := make([]config.Tenant, 0, len(cfg.Tenants))
	for _, t := range cfg.Tenants {
		out = append(out, t)
	}
	return out
}

// Pick returns the tenant ID for the next request.
func (a *Assigner) Pick() string {
	u := a.rng.Float64()
	i := sort.SearchFloat64s(a.cum, u)
	if i < len(a.cum) && a.cum[i] == u {
		i++ // u lands exactly on a boundary: it belongs to the next bucket
	}
	if i >= len(a.ids) {
		i = len(a.ids) - 1
	}
	return a.ids[i]
}

// Weight returns the share of requests tenant id is expected to get, or 0 if
// it is not one of the Assigner's tenants.
func (a *Assigner) Weight(id string) float64 {
	for i, x := range a.ids {
		if x == id {
			return a.weights[i]
		}
	}
	return 0
}

// IDs returns the tenant IDs in the order the Assigner uses (sorted).
func (a *Assigner) IDs() []string { return append([]string(nil), a.ids...) }
