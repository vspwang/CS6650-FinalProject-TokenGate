package memnet

import (
	"math/rand/v2"
	"time"
)

type Scheduler interface {
	At(t time.Duration, fn func())
}

type Handler func(from string, payload []byte, now time.Duration)

type Options struct {
	MinDelay time.Duration
	MaxDelay time.Duration
	DropRate float64
	DupRate  float64
}

type Stats struct {
	Sent          int
	Delivered     int
	Dropped       int
	Duplicated    int
	Partitioned   int
	Undeliverable int
}

type Network struct {
	opts     Options
	sched    Scheduler
	rng      *rand.Rand
	handlers map[string]Handler
	group    map[string]int
	stats    Stats
}

func New(sched Scheduler, seed uint64, opts Options) *Network {
	if opts.MaxDelay < opts.MinDelay {
		opts.MaxDelay = opts.MinDelay
	}
	return &Network{
		opts:     opts,
		sched:    sched,
		rng:      rand.New(rand.NewPCG(seed, seed^0x6e6574)),
		handlers: map[string]Handler{},
		group:    map[string]int{},
	}
}

func (n *Network) Register(node string, h Handler) { n.handlers[node] = h }

func (n *Network) Unregister(node string) { delete(n.handlers, node) }

func (n *Network) Partition(groups ...[]string) {
	n.group = map[string]int{}
	for i, g := range groups {
		for _, node := range g {
			n.group[node] = i + 1
		}
	}
}

func (n *Network) Heal() { n.group = map[string]int{} }

func (n *Network) Connected(a, b string) bool { return n.group[a] == n.group[b] }

func (n *Network) Stats() Stats { return n.stats }

func (n *Network) delay() time.Duration {
	span := n.opts.MaxDelay - n.opts.MinDelay
	if span <= 0 {
		return n.opts.MinDelay
	}
	return n.opts.MinDelay + time.Duration(n.rng.Int64N(int64(span)+1))
}

func (n *Network) Send(now time.Duration, from, to string, payload []byte) {
	n.stats.Sent++
	if !n.Connected(from, to) {
		n.stats.Partitioned++
		return
	}
	if n.rng.Float64() < n.opts.DropRate {
		n.stats.Dropped++
		return
	}
	copies := 1
	if n.rng.Float64() < n.opts.DupRate {
		copies = 2
		n.stats.Duplicated++
	}
	for i := 0; i < copies; i++ {
		msg := append([]byte(nil), payload...)
		at := now + n.delay()
		n.sched.At(at, func() { n.deliver(at, from, to, msg) })
	}
}

func (n *Network) deliver(at time.Duration, from, to string, msg []byte) {
	if !n.Connected(from, to) {
		n.stats.Partitioned++
		return
	}
	h, ok := n.handlers[to]
	if !ok {
		n.stats.Undeliverable++
		return
	}
	n.stats.Delivered++
	h(from, msg, at)
}
