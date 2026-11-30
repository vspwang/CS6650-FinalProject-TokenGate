package core

import (
	"math"
	"math/bits"
	"time"
)

const minuteNS = uint64(time.Minute)

type Bucket struct {
	capacity   Milli
	ratePerMin Milli
	level      Milli
	lent       Milli
	last       time.Duration
	rem        uint64
}

func NewBucket(capacity, ratePerMin, level Milli, now time.Duration) *Bucket {
	if level > capacity {
		level = capacity
	}
	return &Bucket{capacity: capacity, ratePerMin: ratePerMin, level: level, last: now}
}

func (b *Bucket) Capacity() Milli { return b.capacity }
func (b *Bucket) Lent() Milli     { return b.lent }

func (b *Bucket) effective() Milli  { return b.capacity - b.lent }
func (b *Bucket) RatePerMin() Milli { return b.ratePerMin }

func (b *Bucket) Level(now time.Duration) Milli {
	b.refill(now)
	return b.level
}

func gap(capacity, level Milli) uint64 {
	return uint64(capacity) - uint64(level)
}

func (b *Bucket) fill() {
	b.level, b.rem = b.effective(), 0
}

func (b *Bucket) refill(now time.Duration) {
	if now <= b.last {
		return
	}
	elapsed := uint64(now - b.last)
	b.last = now
	if b.level >= b.effective() {
		b.fill()
		return
	}
	if b.ratePerMin <= 0 {
		return
	}
	hi, lo := bits.Mul64(elapsed, uint64(b.ratePerMin))
	var carry uint64
	lo, carry = bits.Add64(lo, b.rem, 0)
	hi += carry
	if hi >= minuteNS {
		b.fill()
		return
	}
	q, r := bits.Div64(hi, lo, minuteNS)
	if q >= gap(b.effective(), b.level) {
		b.fill()
		return
	}
	b.level += Milli(q)
	b.rem = r
}

func (b *Bucket) TryTake(n Milli, now time.Duration) bool {
	b.refill(now)
	if n < 0 || b.level < n {
		return false
	}
	b.level -= n
	return true
}

func (b *Bucket) Credit(d Milli, now time.Duration) Milli {
	b.refill(now)
	if d <= 0 || b.level >= b.effective() {
		return 0
	}
	if g := gap(b.effective(), b.level); uint64(d) >= g {
		b.fill()
		return Milli(min(g, uint64(math.MaxInt64)))
	}
	b.level += d
	return d
}

func (b *Bucket) Charge(d Milli, now time.Duration) Milli {
	b.refill(now)
	if d <= 0 {
		return 0
	}
	if b.level < math.MinInt64+d {
		charged := b.level - math.MinInt64
		b.level = math.MinInt64
		return charged
	}
	b.level -= d
	return d
}

func (b *Bucket) RetryAfter(n Milli, now time.Duration) time.Duration {
	b.refill(now)
	if n <= b.level || n > b.effective() || b.ratePerMin <= 0 {
		return 0
	}
	deficit := uint64(n) - uint64(b.level)
	hi, lo := bits.Mul64(deficit, minuteNS)
	if hi >= uint64(b.ratePerMin) {
		return time.Duration(math.MaxInt64)
	}
	q, r := bits.Div64(hi, lo, uint64(b.ratePerMin))
	if r > 0 {
		q++
	}
	if q > math.MaxInt64 {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(q)
}

func (b *Bucket) Lend(a Milli, reserve Milli, now time.Duration) bool {
	b.refill(now)
	if a <= 0 || b.level < reserve || b.level-reserve < a {
		return false
	}
	b.level -= a
	b.lent += a
	return true
}

func (b *Bucket) Restore(a Milli, now time.Duration) {
	b.refill(now)
	b.lent -= min(a, b.lent)
}
