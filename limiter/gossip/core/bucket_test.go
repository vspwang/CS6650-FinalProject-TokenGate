package core

import (
	"math"
	"testing"
	"time"
)

func perSecond(tokens int64) Milli { return Tokens(tokens * 60) }

func TestRefillIsExactAndCapped(t *testing.T) {
	b := NewBucket(Tokens(10), perSecond(1), 0, 0)
	if got := b.Level(1500 * time.Millisecond); got != 1500 {
		t.Fatalf("after 1.5 s at 1 token/s: %d, want 1500", got)
	}
	if got := b.Level(20 * time.Second); got != Tokens(10) {
		t.Fatalf("after 20 s: %d, want capacity %d", got, Tokens(10))
	}
}

func TestRemainderCarriesAcrossTinySteps(t *testing.T) {
	b := NewBucket(Tokens(10), Tokens(1), 0, 0)
	for ms := 1; ms <= 60_000; ms++ {
		b.Level(time.Duration(ms) * time.Millisecond)
	}
	if got := b.Level(time.Minute); got != Tokens(1) {
		t.Fatalf("60,000 steps of 1 ms at 1 token/min gave %d, want exactly %d", got, Tokens(1))
	}
}

func TestTakeAndRejectDoNotChangeOnFailure(t *testing.T) {
	b := NewBucket(Tokens(10), 0, Tokens(5), 0)
	if !b.TryTake(Tokens(5), 0) {
		t.Fatal("could not take the whole level")
	}
	if b.TryTake(1, 0) {
		t.Fatal("took from an empty bucket")
	}
	if b.TryTake(-1, 0) {
		t.Fatal("accepted a negative take")
	}
	if got := b.Level(0); got != 0 {
		t.Fatalf("level %d, want 0", got)
	}
}

func TestCreditIsCappedAndFillsExactly(t *testing.T) {
	b := NewBucket(Tokens(10), perSecond(1), Tokens(8), 0)
	b.Credit(Tokens(5), 0)
	if got := b.Level(0); got != Tokens(10) {
		t.Fatalf("credit overflowed the cap: %d", got)
	}
	b.TryTake(Tokens(10), 0)
	b.Credit(Tokens(3), 0)
	if got := b.Level(0); got != Tokens(3) {
		t.Fatalf("partial credit: %d, want %d", got, Tokens(3))
	}
	b.Credit(-Tokens(3), 0)
	if got := b.Level(0); got != Tokens(3) {
		t.Fatalf("negative credit changed the level: %d", got)
	}
}

func TestDebtIsAllowedAndRefillPaysItBack(t *testing.T) {
	b := NewBucket(Tokens(10), perSecond(1), Tokens(2), 0)
	b.Charge(Tokens(5), 0)
	if got := b.Level(0); got != -Tokens(3) {
		t.Fatalf("debt: %d, want %d", got, -Tokens(3))
	}
	if b.TryTake(1, 0) {
		t.Fatal("admitted while in debt")
	}
	if got := b.Level(4 * time.Second); got != Tokens(1) {
		t.Fatalf("after 4 s: %d, want %d", got, Tokens(1))
	}
}

func TestChargeSaturatesInsteadOfWrapping(t *testing.T) {
	b := NewBucket(Tokens(10), 0, math.MinInt64+5, 0)
	b.Charge(10, 0)
	if got := b.Level(0); got != math.MinInt64 {
		t.Fatalf("charge wrapped around: %d", got)
	}
}

func TestHugeGapsAndHugeRatesFillWithoutOverflow(t *testing.T) {
	b := NewBucket(Tokens(MaxTokensPerTenant), Tokens(MaxTokensPerTenant), math.MinInt64, 0)
	if got := b.Level(time.Duration(math.MaxInt64)); got != Tokens(MaxTokensPerTenant) {
		t.Fatalf("level %d, want capacity", got)
	}
	c := NewBucket(Tokens(10), 1, 0, 0)
	if got := c.Level(100 * 365 * 24 * time.Hour); got != Tokens(10) {
		t.Fatalf("1 milli-token per minute for 100 years: %d, want capacity", got)
	}
}

func TestTimeGoingBackwardsIsIgnored(t *testing.T) {
	b := NewBucket(Tokens(10), perSecond(1), 0, 5*time.Second)
	if got := b.Level(time.Second); got != 0 {
		t.Fatalf("refilled on a backwards clock: %d", got)
	}
	if got := b.Level(6 * time.Second); got != Tokens(1) {
		t.Fatalf("after recovering: %d, want %d", got, Tokens(1))
	}
}

func TestRetryAfter(t *testing.T) {
	b := NewBucket(Tokens(100), perSecond(1), 0, 0)
	if got := b.RetryAfter(Tokens(30), 0); got != 30*time.Second {
		t.Fatalf("retry after %v, want 30s", got)
	}
	if got := b.RetryAfter(Tokens(101), 0); got != 0 {
		t.Fatalf("bigger than capacity should give 0, got %v", got)
	}
	if got := b.RetryAfter(0, 0); got != 0 {
		t.Fatalf("already affordable should give 0, got %v", got)
	}
}

func TestNewBucketClampsLevelAndHolderCountClamps(t *testing.T) {
	if got := NewBucket(Tokens(10), 0, Tokens(50), 0).Level(0); got != Tokens(10) {
		t.Fatalf("start level above capacity: %d", got)
	}
	if got := HolderCount(100, 1286, 5); got != 1 {
		t.Fatalf("HolderCount below one request: %d, want 1", got)
	}
	if got := Tokens(1500).Tokens(); got != 1500 {
		t.Fatalf("Milli.Tokens: %v", got)
	}
	if got := Milli(1500).Tokens(); got != 1.5 {
		t.Fatalf("Milli(1500).Tokens(): %v, want 1.5", got)
	}
}

func TestLendShrinksCapacityAndRestoreReturnsItEmpty(t *testing.T) {
	b := NewBucket(Tokens(1000), Tokens(600), Tokens(1000), 0)
	if b.Lend(Tokens(600), Tokens(500), 0) {
		t.Fatal("lent into the reserve")
	}
	if !b.Lend(Tokens(400), Tokens(500), 0) || b.Level(0) != Tokens(600) || b.Lent() != Tokens(400) {
		t.Fatalf("after lending 400: level %d lent %d", b.Level(0), b.Lent())
	}
	if got := b.Credit(Tokens(1000), 0); got != 0 || b.Level(0) != Tokens(600) {
		t.Fatalf("credit above the effective capacity: applied %d, level %d", got, b.Level(0))
	}
	if b.Level(time.Hour) != Tokens(600) {
		t.Fatalf("refill went above capacity - lent: %d", b.Level(time.Hour))
	}
	b.Restore(Tokens(400), time.Hour)
	if b.Level(time.Hour) != Tokens(600) || b.Lent() != 0 {
		t.Fatalf("restored capacity must come back empty: level %d lent %d", b.Level(time.Hour), b.Lent())
	}
	if b.Level(time.Hour+40*time.Second) != Tokens(1000) {
		t.Fatalf("after restore the bucket refills to full capacity: %d", b.Level(time.Hour+40*time.Second))
	}
	b.Restore(Tokens(5), time.Hour+40*time.Second)
	if b.Lent() != 0 {
		t.Fatal("restoring more than lent went negative")
	}
	debt := NewBucket(Tokens(1000), Tokens(600), math.MinInt64, 0)
	if debt.Lend(math.MaxInt64, Tokens(500), 0) {
		t.Fatal("lent from a bucket in deep debt")
	}
}
