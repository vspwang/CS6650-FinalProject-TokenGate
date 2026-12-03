package core

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
)

type TenantPlan struct {
	ID               string
	TPM              int64
	Burst            int64
	NMax             int64
	SizingNMax       int64
	K                int
	Ranked           []string
	HolderCap        Milli
	HolderRatePerMin Milli
}

func (p TenantPlan) Holders() []string {
	return append([]string(nil), p.Ranked[:p.K]...)
}

func (p TenantPlan) IsHolder(node string) bool {
	for _, h := range p.Ranked[:p.K] {
		if h == node {
			return true
		}
	}
	return false
}

func score(tenant, node string) uint64 {
	s := sha256.Sum256([]byte(tenant + "\x00" + node))
	return binary.BigEndian.Uint64(s[:8])
}

func RankNodes(tenant string, nodes []string) []string {
	ranked := append([]string(nil), nodes...)
	scores := make(map[string]uint64, len(ranked))
	for _, n := range ranked {
		scores[n] = score(tenant, n)
	}
	sort.Slice(ranked, func(i, j int) bool {
		si, sj := scores[ranked[i]], scores[ranked[j]]
		if si != sj {
			return si > sj
		}
		return ranked[i] < ranked[j]
	})
	return ranked
}

func HolderCount(burst, nmax int64, nodes int) int {
	k := burst / nmax
	if k < 1 {
		k = 1
	}
	if k > int64(nodes) {
		k = int64(nodes)
	}
	return int(k)
}

func PlanTenants(cfg Config) ([]TenantPlan, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	plans := make([]TenantPlan, 0, len(cfg.Tenants))
	for _, t := range cfg.Tenants {
		sizing := cfg.SizingNMax(t)
		k := HolderCount(t.Burst, sizing, len(cfg.Nodes))
		plans = append(plans, TenantPlan{
			ID:               t.ID,
			TPM:              t.TPM,
			Burst:            t.Burst,
			NMax:             cfg.NMax(t),
			SizingNMax:       sizing,
			K:                k,
			Ranked:           RankNodes(t.ID, cfg.Nodes),
			HolderCap:        Tokens(t.Burst) / Milli(k),
			HolderRatePerMin: Tokens(t.TPM) / Milli(k),
		})
	}
	return plans, nil
}
