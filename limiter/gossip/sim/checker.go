package sim

import (
	"math"
	"time"
)

type Violation struct {
	At     time.Duration
	Tenant string
	Kind   string
	Detail string
}

type windowCheck struct {
	burst      float64
	slack      float64
	ratePerNS  float64
	cumAdmit   float64
	cumCredit  float64
	minF       float64
	maxUse     float64
	admissions int
}

func newWindowCheck(burstMilli, tpm int64, skew float64, holders int) *windowCheck {
	return &windowCheck{
		burst:     float64(burstMilli),
		slack:     float64(holders),
		ratePerNS: float64(tpm) * 1000 / float64(time.Minute) * (1 + skew),
	}
}

func (w *windowCheck) f(t time.Duration) float64 {
	return w.cumAdmit - w.cumCredit - w.ratePerNS*float64(t)
}

func (w *windowCheck) mark(t time.Duration) {
	w.minF = math.Min(w.minF, w.f(t))
}

func (w *windowCheck) admit(t time.Duration, milli int64) (excess float64) {
	w.mark(t)
	w.cumAdmit += float64(milli)
	w.admissions++
	use := w.f(t) - w.minF
	w.maxUse = math.Max(w.maxUse, use/w.burst)
	tolerance := w.slack + 1e-9*math.Abs(use)
	return use - w.burst - tolerance
}

func (w *windowCheck) credit(t time.Duration, milli int64) {
	w.mark(t)
	w.cumCredit += float64(milli)
}
