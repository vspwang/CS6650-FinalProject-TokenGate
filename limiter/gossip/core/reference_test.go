package core

import (
	"container/heap"
	"math"
	"math/big"
	"math/rand/v2"
	"testing"
	"time"
)

type refBucket struct {
	capacity *big.Int
	rate     *big.Int
	base     *big.Int
	delta    *big.Int
	resetAt  time.Duration
}

var bigMinute = big.NewInt(int64(time.Minute))

func newRefBucket(capacity, ratePerMin Milli, now time.Duration) *refBucket {
	return &refBucket{
		capacity: big.NewInt(int64(capacity)),
		rate:     big.NewInt(int64(ratePerMin)),
		base:     big.NewInt(0),
		delta:    big.NewInt(0),
		resetAt:  now,
	}
}

func (r *refBucket) current(now time.Duration) *big.Int {
	minted := new(big.Int).Mul(big.NewInt(int64(now-r.resetAt)), r.rate)
	minted.Quo(minted, bigMinute)
	v := new(big.Int).Add(r.base, minted)
	v.Add(v, r.delta)
	if v.Cmp(r.capacity) >= 0 {
		r.base.Set(r.capacity)
		r.delta.SetInt64(0)
		r.resetAt = now
		return new(big.Int).Set(r.capacity)
	}
	return v
}

func (r *refBucket) take(n Milli, now time.Duration) bool {
	if r.current(now).Cmp(big.NewInt(int64(n))) < 0 {
		return false
	}
	r.delta.Sub(r.delta, big.NewInt(int64(n)))
	return true
}

func (r *refBucket) settle(delta Milli, now time.Duration) {
	v := r.current(now)
	if delta > 0 && new(big.Int).Add(v, big.NewInt(int64(delta))).Cmp(r.capacity) >= 0 {
		r.base.Set(r.capacity)
		r.delta.SetInt64(0)
		r.resetAt = now
		return
	}
	r.delta.Add(r.delta, big.NewInt(int64(delta)))
}

type traceEvent struct {
	at       time.Duration
	seq      int
	settle   bool
	reserved Milli
	actual   Milli
}

type eventQueue struct {
	items []traceEvent
}

func (q *eventQueue) Len() int { return len(q.items) }
func (q *eventQueue) Less(i, j int) bool {
	if q.items[i].at != q.items[j].at {
		return q.items[i].at < q.items[j].at
	}
	return q.items[i].seq < q.items[j].seq
}
func (q *eventQueue) Swap(i, j int) { q.items[i], q.items[j] = q.items[j], q.items[i] }
func (q *eventQueue) Push(x any)    { q.items = append(q.items, x.(traceEvent)) }
func (q *eventQueue) Pop() any {
	last := len(q.items) - 1
	e := q.items[last]
	q.items = q.items[:last]
	return e
}

func lognormal(r *rand.Rand, median, sigma float64, lo, hi int64) int64 {
	v := int64(math.Round(median * math.Exp(sigma*r.NormFloat64())))
	return min(max(v, lo), hi)
}

func syntheticTrace(seed uint64, requests int, meanGap time.Duration, maxTokens int64) []traceEvent {
	r := rand.New(rand.NewPCG(seed, seed^0x5eed))
	events := make([]traceEvent, 0, requests)
	var at time.Duration
	for i := 0; i < requests; i++ {
		at += time.Duration(r.ExpFloat64() * float64(meanGap))
		input := lognormal(r, 262, 1.0, 1, 8000)
		output := lognormal(r, 36, 1.5, 1, maxTokens)
		actualInput := input
		if r.IntN(20) == 0 {
			actualInput += input/10 + 1
		}
		events = append(events, traceEvent{
			at:       at,
			seq:      i,
			reserved: Tokens(input + maxTokens),
			actual:   Tokens(actualInput + output),
		})
	}
	return events
}

func serviceTime(e traceEvent) time.Duration {
	inputTokens := float64(e.reserved/PerToken) - 1024
	outputTokens := max(float64(e.actual/PerToken)-inputTokens, 0)
	ttft := 11.3*float64(time.Millisecond) + 0.335*float64(time.Millisecond)*inputTokens
	return time.Duration(ttft + outputTokens/87.5*float64(time.Second))
}

type replayResult struct {
	firstMismatch int
	admitted      int
	rejected      int
	events        int
}

func replay(t *testing.T, trace []traceEvent, mutate func(*Bucket)) replayResult {
	t.Helper()
	cfg := Config{Self: "gw-1", Nodes: []string{"gw-1"}, Tenants: []Tenant{{ID: "t", TPM: 20000}}}
	node, err := New(cfg, 0)
	if err != nil {
		t.Fatal(err)
	}
	b := node.tenants["t"].bucket
	ref := newRefBucket(b.Capacity(), b.RatePerMin(), 0)
	q := &eventQueue{items: append([]traceEvent(nil), trace...)}
	heap.Init(q)
	res := replayResult{firstMismatch: -1}
	next := len(trace)
	for q.Len() > 0 {
		e := heap.Pop(q).(traceEvent)
		res.events++
		if e.settle {
			if _, err := node.Reconcile("t", e.reserved, e.actual, e.at); err != nil {
				t.Fatal(err)
			}
			ref.settle(e.reserved-e.actual, e.at)
		} else {
			d, err := node.Reserve("t", e.reserved, e.at)
			if err != nil {
				t.Fatal(err)
			}
			if d.Allowed != ref.take(e.reserved, e.at) && res.firstMismatch < 0 {
				res.firstMismatch = res.events
			}
			if d.Allowed {
				res.admitted++
				done := e
				done.settle, done.seq, done.at = true, next, e.at+serviceTime(e)
				next++
				heap.Push(q, done)
			} else {
				res.rejected++
			}
		}
		if mutate != nil {
			mutate(b)
		}
		if b.Level(e.at) != Milli(ref.current(e.at).Int64()) && res.firstMismatch < 0 {
			res.firstMismatch = res.events
		}
	}
	return res
}

func TestSingleNodeMatchesBigIntReferenceExactly(t *testing.T) {
	for _, seed := range []uint64{1, 2, 3} {
		res := replay(t, syntheticTrace(seed, 10_000, 600*time.Millisecond, 1024), nil)
		t.Logf("RESULT reference seed=%d events=%d admitted=%d rejected=%d mismatches=none", seed, res.events, res.admitted, res.rejected)
		if res.firstMismatch >= 0 {
			t.Fatalf("seed %d: first mismatch at event %d", seed, res.firstMismatch)
		}
		if res.admitted < 1000 || res.rejected < 1000 {
			t.Fatalf("seed %d: trace too easy (%d admitted, %d rejected); the comparison proves little", seed, res.admitted, res.rejected)
		}
	}
}

func TestReferenceCatchesADroppedRemainder(t *testing.T) {
	res := replay(t, syntheticTrace(1, 10_000, 600*time.Millisecond, 1024), func(b *Bucket) { b.rem = 0 })
	if res.firstMismatch < 0 {
		t.Fatal("dropping the refill remainder went unnoticed; the reference test can't fail")
	}
	t.Logf("RESULT broken_variant=drop_remainder detected_at_event=%d", res.firstMismatch)
}
