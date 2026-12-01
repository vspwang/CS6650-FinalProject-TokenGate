package sim

import (
	"cmp"
	"math"
	"slices"
	"time"
)

type Window struct {
	WarmUp time.Duration
	CutAt  time.Duration
	HealAt time.Duration
	End    time.Duration
}

func PhaseOf(w Window, at time.Duration) string {
	switch {
	case at < w.WarmUp:
		return ""
	case at < w.CutAt:
		return "before"
	case at < w.HealAt:
		return "during"
	default:
		return "after"
	}
}

func RecoveryAfterHeal(outs []Outcome, tenant string, side int, w Window) (time.Duration, bool) {
	return FirstAfterHeal(outs, tenant, side, w, true)
}

func FirstAfterHeal(outs []Outcome, tenant string, side int, w Window, admittedOnly bool) (time.Duration, bool) {
	for _, o := range outs {
		if o.Tenant == tenant && o.Side == side && o.At >= w.HealAt && (o.Admitted || !admittedOnly) {
			return o.At - w.HealAt, true
		}
	}
	return 0, false
}

type Flow struct {
	At     time.Duration
	Milli  int64
	Credit bool
}

func MaxWindowUse(flows []Flow, burstMilli, tpm int64, holders int) (use, excessMilli float64) {
	sorted := slices.Clone(flows)
	slices.SortStableFunc(sorted, func(a, b Flow) int {
		if c := cmp.Compare(a.At, b.At); c != 0 {
			return c
		}
		return cmp.Compare(b2i(a.Credit), b2i(b.Credit))
	})
	w := newWindowCheck(burstMilli, tpm, 0, holders)
	excessMilli = math.Inf(-1)
	for _, f := range sorted {
		if f.Credit {
			w.credit(f.At, f.Milli)
			continue
		}
		excessMilli = math.Max(excessMilli, w.admit(f.At, f.Milli))
	}
	return w.maxUse, excessMilli
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}
