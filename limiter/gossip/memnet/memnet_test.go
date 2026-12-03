package memnet

import (
	"container/heap"
	"fmt"
	"reflect"
	"testing"
	"time"
)

type job struct {
	at  time.Duration
	seq int
	fn  func()
}

type testSched struct {
	jobs []job
	seq  int
}

func (s *testSched) Len() int { return len(s.jobs) }
func (s *testSched) Less(i, j int) bool {
	if s.jobs[i].at != s.jobs[j].at {
		return s.jobs[i].at < s.jobs[j].at
	}
	return s.jobs[i].seq < s.jobs[j].seq
}
func (s *testSched) Swap(i, j int) { s.jobs[i], s.jobs[j] = s.jobs[j], s.jobs[i] }
func (s *testSched) Push(x any)    { s.jobs = append(s.jobs, x.(job)) }
func (s *testSched) Pop() any {
	last := len(s.jobs) - 1
	j := s.jobs[last]
	s.jobs = s.jobs[:last]
	return j
}

func (s *testSched) At(t time.Duration, fn func()) {
	s.seq++
	heap.Push(s, job{at: t, seq: s.seq, fn: fn})
}

func (s *testSched) run() {
	for s.Len() > 0 {
		heap.Pop(s).(job).fn()
	}
}

type received struct {
	from string
	msg  string
	at   time.Duration
}

func setup(seed uint64, opts Options, nodes ...string) (*testSched, *Network, map[string][]received) {
	s := &testSched{}
	n := New(s, seed, opts)
	got := map[string][]received{}
	for _, node := range nodes {
		node := node
		n.Register(node, func(from string, payload []byte, now time.Duration) {
			got[node] = append(got[node], received{from, string(payload), now})
		})
	}
	return s, n, got
}

func TestDeliversWithinTheDelayRange(t *testing.T) {
	s, n, got := setup(1, Options{MinDelay: time.Millisecond, MaxDelay: 3 * time.Millisecond}, "a", "b")
	for i := 0; i < 200; i++ {
		n.Send(time.Duration(i)*time.Second, "a", "b", []byte(fmt.Sprint(i)))
	}
	s.run()
	if len(got["b"]) != 200 {
		t.Fatalf("delivered %d of 200", len(got["b"]))
	}
	for _, r := range got["b"] {
		var sent int
		fmt.Sscan(r.msg, &sent)
		d := r.at - time.Duration(sent)*time.Second
		if d < time.Millisecond || d > 3*time.Millisecond || r.from != "a" {
			t.Fatalf("message %s: delay %v, from %s", r.msg, d, r.from)
		}
	}
	if st := n.Stats(); st.Sent != 200 || st.Delivered != 200 {
		t.Fatalf("stats %+v", st)
	}
}

func TestRandomDelaysReorderMessages(t *testing.T) {
	s, n, got := setup(2, Options{MinDelay: 0, MaxDelay: 10 * time.Millisecond}, "a", "b")
	for i := 0; i < 100; i++ {
		n.Send(time.Duration(i)*100*time.Microsecond, "a", "b", []byte(fmt.Sprint(i)))
	}
	s.run()
	inOrder := true
	for i, r := range got["b"] {
		if r.msg != fmt.Sprint(i) {
			inOrder = false
		}
	}
	if inOrder {
		t.Fatal("random delays never reordered 100 messages sent 0.1 ms apart")
	}
}

func TestSenderCanReuseItsBuffer(t *testing.T) {
	s, n, got := setup(3, Options{MinDelay: time.Millisecond, MaxDelay: time.Millisecond}, "a", "b")
	buf := []byte("first")
	n.Send(0, "a", "b", buf)
	copy(buf, "XXXXX")
	s.run()
	if got["b"][0].msg != "first" {
		t.Fatalf("network kept a reference to the sender's buffer: %q", got["b"][0].msg)
	}
}

func TestDropAndDuplicateRatesAreApplied(t *testing.T) {
	s, n, got := setup(4, Options{DropRate: 0.2, DupRate: 0.1}, "a", "b")
	const sends = 10_000
	for i := 0; i < sends; i++ {
		n.Send(0, "a", "b", []byte("x"))
	}
	s.run()
	st := n.Stats()
	if st.Dropped < 1800 || st.Dropped > 2200 {
		t.Fatalf("dropped %d of %d, want about 20%%", st.Dropped, sends)
	}
	if st.Duplicated < 650 || st.Duplicated > 950 {
		t.Fatalf("duplicated %d of %d kept messages, want about 10%%", st.Duplicated, sends-st.Dropped)
	}
	if len(got["b"]) != sends-st.Dropped+st.Duplicated || st.Delivered != len(got["b"]) {
		t.Fatalf("delivered %d, stats %+v", len(got["b"]), st)
	}
}

func TestPartitionBlocksAcrossGroupsAndHealRestores(t *testing.T) {
	s, n, got := setup(5, Options{MinDelay: time.Millisecond, MaxDelay: time.Millisecond}, "a", "b", "c")
	n.Partition([]string{"a", "b"}, []string{"c"})
	n.Send(0, "a", "b", []byte("same side"))
	n.Send(0, "a", "c", []byte("across"))
	s.run()
	if len(got["b"]) != 1 || len(got["c"]) != 0 || n.Stats().Partitioned != 1 {
		t.Fatalf("partition: b=%v c=%v stats %+v", got["b"], got["c"], n.Stats())
	}
	n.Heal()
	n.Send(time.Second, "a", "c", []byte("after heal"))
	s.run()
	if len(got["c"]) != 1 {
		t.Fatalf("heal did not restore a-c: %v", got["c"])
	}
}

func TestMessagesInFlightAreLostWhenAPartitionStarts(t *testing.T) {
	s, n, got := setup(6, Options{MinDelay: 10 * time.Millisecond, MaxDelay: 10 * time.Millisecond}, "a", "b")
	n.Send(0, "a", "b", []byte("in flight"))
	s.At(5*time.Millisecond, func() { n.Partition([]string{"a"}, []string{"b"}) })
	s.run()
	if len(got["b"]) != 0 || n.Stats().Partitioned != 1 {
		t.Fatalf("in-flight message crossed a new partition: %v, %+v", got["b"], n.Stats())
	}
}

func TestUnregisteredNodeIsUndeliverable(t *testing.T) {
	s, n, _ := setup(7, Options{}, "a", "b")
	n.Unregister("b")
	n.Send(0, "a", "b", []byte("to a crashed node"))
	s.run()
	if st := n.Stats(); st.Undeliverable != 1 || st.Delivered != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestSameSeedSameHistory(t *testing.T) {
	trace := func(seed uint64) []received {
		s, n, got := setup(seed, Options{MaxDelay: 5 * time.Millisecond, DropRate: 0.1, DupRate: 0.1}, "a", "b")
		for i := 0; i < 500; i++ {
			n.Send(time.Duration(i)*time.Millisecond, "a", "b", []byte(fmt.Sprint(i)))
		}
		s.run()
		return got["b"]
	}
	if !reflect.DeepEqual(trace(9), trace(9)) {
		t.Fatal("same seed gave different histories")
	}
	if reflect.DeepEqual(trace(9), trace(10)) {
		t.Fatal("different seeds gave identical histories")
	}
}
