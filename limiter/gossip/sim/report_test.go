package sim

import (
	"math"
	"testing"
	"time"
)

func TestMaxWindowUseMatchesOneGlobalBucket(t *testing.T) {
	const burst, tpm = 60_000_000, 60_000
	perSec := int64(tpm * 1000 / 60)
	cases := []struct {
		name   string
		flows  []Flow
		use    float64
		excess bool
	}{
		{"the whole burst at once", []Flow{{At: 0, Milli: burst}}, 1, false},
		{"one token more than the burst", []Flow{{At: 0, Milli: burst + 1000}}, 1 + 1000.0/burst, true},
		{"the burst, then ten seconds of refill", []Flow{{At: 0, Milli: burst}, {At: 10 * time.Second, Milli: 10 * perSec}}, 1, false},
		{"the burst, then more than the refill", []Flow{{At: 0, Milli: burst}, {At: 10 * time.Second, Milli: 10*perSec + 5000}}, 1 + 5000.0/burst, true},
		{"a refund lets its tokens be spent again", []Flow{{At: 0, Milli: burst}, {At: time.Second - time.Millisecond, Milli: 7000, Credit: true}, {At: time.Second, Milli: 7000 + perSec}}, 1, false},
		{"at the same instant an admission counts before a refund", []Flow{{At: 0, Milli: burst}, {At: time.Second, Milli: 7000, Credit: true}, {At: time.Second, Milli: 7000 + perSec}}, 1 + 7000.0/burst, true},
		{"a refund counts only once it is credited", []Flow{{At: 0, Milli: burst}, {At: time.Second, Milli: 7000 + perSec}, {At: 2 * time.Second, Milli: 7000, Credit: true}}, 1 + 7000.0/burst, true},
		{"order of the input does not matter", []Flow{{At: 10 * time.Second, Milli: 10 * perSec}, {At: 0, Milli: burst}}, 1, false},
	}
	for _, c := range cases {
		use, excess := MaxWindowUse(c.flows, burst, tpm, 1)
		if math.Abs(use-c.use) > 1e-6 || (excess > 0) != c.excess {
			t.Errorf("%s: use %.6f excess %.0f, want use %.6f over=%v", c.name, use, excess, c.use, c.excess)
		}
	}
}
