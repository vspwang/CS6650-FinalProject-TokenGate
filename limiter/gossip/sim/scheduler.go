package sim

import (
	"container/heap"
	"time"
)

type job struct {
	at  time.Duration
	seq uint64
	fn  func()
}

type jobQueue struct {
	jobs []job
}

func (q *jobQueue) Len() int { return len(q.jobs) }
func (q *jobQueue) Less(i, j int) bool {
	if q.jobs[i].at != q.jobs[j].at {
		return q.jobs[i].at < q.jobs[j].at
	}
	return q.jobs[i].seq < q.jobs[j].seq
}
func (q *jobQueue) Swap(i, j int) { q.jobs[i], q.jobs[j] = q.jobs[j], q.jobs[i] }
func (q *jobQueue) Push(x any)    { q.jobs = append(q.jobs, x.(job)) }
func (q *jobQueue) Pop() any {
	last := len(q.jobs) - 1
	j := q.jobs[last]
	q.jobs = q.jobs[:last]
	return j
}

type Scheduler struct {
	queue  jobQueue
	seq    uint64
	now    time.Duration
	events int
}

func (s *Scheduler) Now() time.Duration { return s.now }

func (s *Scheduler) Events() int { return s.events }

func (s *Scheduler) At(t time.Duration, fn func()) {
	if t < s.now {
		t = s.now
	}
	s.seq++
	heap.Push(&s.queue, job{at: t, seq: s.seq, fn: fn})
}

func (s *Scheduler) Run() {
	for s.queue.Len() > 0 {
		j := heap.Pop(&s.queue).(job)
		s.now = j.at
		s.events++
		j.fn()
	}
}
