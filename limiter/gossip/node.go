package gossip

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/wire"
)

const DefaultOutboxSize = 4096

var (
	ErrClosed        = errors.New("gossip: node closed")
	ErrNotStarted    = errors.New("gossip: node not started")
	ErrNameMismatch  = errors.New("gossip: core Self and transport name differ")
	ErrNotSingleNode = errors.New("gossip: a single node needs Nodes to be exactly [Self]")
	errNoNetwork     = errors.New("gossip: a single node has no network")
)

type Transport interface {
	Name() string
	Send(to string, payload []byte) error
	Inbox() <-chan []byte
	Alive() []string
	Changed() <-chan struct{}
}

type noNetwork struct{ name string }

func (s noNetwork) Name() string              { return s.name }
func (s noNetwork) Send(string, []byte) error { return errNoNetwork }
func (s noNetwork) Inbox() <-chan []byte      { return nil }
func (s noNetwork) Alive() []string           { return []string{s.name} }
func (s noNetwork) Changed() <-chan struct{}  { return nil }

func NewSingleNode(cfg core.Config) (*Node, error) {
	if len(cfg.Nodes) != 1 || cfg.Nodes[0] != cfg.Self {
		return nil, ErrNotSingleNode
	}
	return NewNode(Options{Core: cfg, Transport: noNetwork{name: cfg.Self}})
}

type Options struct {
	Core       core.Config
	Transport  Transport
	Now        func() time.Duration
	OutboxSize int
}

type Stats struct {
	Epoch         uint64
	Tenants       []core.TenantStats
	Counters      core.Counters
	Credited      map[string]core.Milli
	Pending       int
	BadPayloads   int
	EncodeErrors  int
	SendErrors    int
	OutboxDropped int
}

type outMsg struct {
	to      string
	payload []byte
}

type result struct {
	d   core.Decision
	err error
}

type orphaned struct {
	tenant string
	amount core.Milli
}

type Node struct {
	tr   Transport
	now  func() time.Duration
	cmds chan func()
	stop chan struct{}
	done chan struct{}

	outbox  chan outMsg
	sendErr atomic.Int64
	dropped atomic.Int64

	core     *core.Node
	waiters  map[uint64]chan result
	orphans  map[uint64]orphaned
	timer    *time.Timer
	credited map[string]core.Milli
	bad      int
	encode   int

	started   atomic.Bool
	startOnce sync.Once
	stopOnce  sync.Once
}

func randomEpoch() (uint64, error) {
	var b [8]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			return 0, err
		}
		if e := binary.BigEndian.Uint64(b[:]); e != 0 {
			return e, nil
		}
	}
}

func NewNode(opts Options) (*Node, error) {
	if opts.Transport == nil {
		return nil, errors.New("gossip: no transport")
	}
	if opts.Transport.Name() != opts.Core.Self {
		return nil, fmt.Errorf("%w: %q vs %q", ErrNameMismatch, opts.Core.Self, opts.Transport.Name())
	}
	if opts.Now == nil {
		start := time.Now()
		opts.Now = func() time.Duration { return time.Since(start) }
	}
	cfg := opts.Core
	if cfg.Epoch == 0 {
		e, err := randomEpoch()
		if err != nil {
			return nil, err
		}
		cfg.Epoch = e
	}
	c, err := core.New(cfg, opts.Now())
	if err != nil {
		return nil, err
	}
	if opts.OutboxSize <= 0 {
		opts.OutboxSize = DefaultOutboxSize
	}
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	return &Node{
		tr:       opts.Transport,
		now:      opts.Now,
		cmds:     make(chan func()),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
		outbox:   make(chan outMsg, opts.OutboxSize),
		core:     c,
		waiters:  map[uint64]chan result{},
		orphans:  map[uint64]orphaned{},
		timer:    timer,
		credited: map[string]core.Milli{},
	}, nil
}

func (n *Node) Start() {
	n.startOnce.Do(func() {
		select {
		case <-n.stop:
			return
		default:
		}
		n.started.Store(true)
		go n.loop()
		go n.sender()
	})
}

func (n *Node) sender() {
	for {
		select {
		case <-n.stop:
			return
		case m := <-n.outbox:
			select {
			case <-n.stop:
				return
			default:
			}
			if err := n.tr.Send(m.to, m.payload); err != nil {
				n.sendErr.Add(1)
			}
		}
	}
}

func (n *Node) Close() {
	n.stopOnce.Do(func() { close(n.stop) })
	if n.started.Load() {
		<-n.done
	}
}

func (n *Node) loop() {
	defer close(n.done)
	defer n.timer.Stop()
	n.syncMembers()
	for {
		select {
		case <-n.stop:
			return
		case f := <-n.cmds:
			f()
		case b := <-n.tr.Inbox():
			n.receive(b)
		case <-n.tr.Changed():
			n.syncMembers()
		case <-n.timer.C:
			n.core.Expire(n.now())
		}
		n.flush()
	}
}

func (n *Node) receive(b []byte) {
	m, err := wire.Decode(b)
	if err != nil {
		n.bad++
		return
	}
	n.core.Receive(m, n.now())
}

func (n *Node) syncMembers() {
	alive := map[string]bool{}
	for _, name := range n.tr.Alive() {
		alive[name] = true
	}
	for _, st := range n.core.Stats(n.now()) {
		for _, h := range st.Holders {
			n.core.SetAlive(h, alive[h])
		}
	}
}

func (n *Node) flush() {
	for {
		rd := n.core.Drain()
		if len(rd.Credits) == 0 && len(rd.Out) == 0 && len(rd.Done) == 0 {
			break
		}
		for _, c := range rd.Credits {
			n.credited[c.Tenant] += c.Amount
		}
		for _, o := range rd.Out {
			b, err := wire.Encode(o.Msg)
			if err != nil {
				n.encode++
				continue
			}
			select {
			case n.outbox <- outMsg{to: o.To, payload: b}:
			default:
				n.dropped.Add(1)
			}
		}
		for _, d := range rd.Done {
			if w, ok := n.waiters[d.Ticket]; ok {
				delete(n.waiters, d.Ticket)
				w <- result{d: d.Decision}
			} else if o, ok := n.orphans[d.Ticket]; ok {
				delete(n.orphans, d.Ticket)
				if d.Decision.Allowed {
					n.refund(o.tenant, o.amount)
				}
			}
		}
	}
	if at, ok := n.core.NextWake(); ok {
		n.timer.Reset(max(at-n.now(), 0))
	} else {
		n.timer.Stop()
	}
}

func (n *Node) do(ctx context.Context, f func()) error {
	select {
	case <-n.stop:
		return ErrClosed
	default:
	}
	if !n.started.Load() {
		return ErrNotStarted
	}
	select {
	case n.cmds <- f:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return ErrClosed
	}
}

func (n *Node) Reserve(ctx context.Context, tenant string, amount core.Milli) (core.Decision, error) {
	if err := ctx.Err(); err != nil {
		return core.Decision{}, err
	}
	reply := make(chan result, 1)
	queued := make(chan struct{})
	var ticket uint64
	err := n.do(ctx, func() {
		d, err := n.core.Reserve(tenant, amount, n.now())
		if err == nil && d.Pending {
			ticket = d.Ticket
			n.waiters[d.Ticket] = reply
			close(queued)
			return
		}
		reply <- result{d: d, err: err}
	})
	if err != nil {
		return core.Decision{}, err
	}
	select {
	case r := <-reply:
		return r.d, r.err
	case <-queued:
	case <-n.done:
		return core.Decision{}, ErrClosed
	}
	select {
	case r := <-reply:
		return r.d, r.err
	case <-ctx.Done():
		_ = n.do(context.Background(), func() { n.orphan(ticket, tenant, amount, reply) })
		return core.Decision{}, ctx.Err()
	case <-n.done:
		return core.Decision{}, ErrClosed
	}
}

func (n *Node) orphan(ticket uint64, tenant string, amount core.Milli, reply chan result) {
	if _, ok := n.waiters[ticket]; ok {
		delete(n.waiters, ticket)
		n.orphans[ticket] = orphaned{tenant: tenant, amount: amount}
		return
	}
	select {
	case r := <-reply:
		if r.err == nil && r.d.Allowed {
			n.refund(tenant, amount)
		}
	default:
	}
}

func (n *Node) refund(tenant string, amount core.Milli) {
	_, _ = n.core.Reconcile(tenant, amount, 0, n.now())
}

func (n *Node) Reconcile(ctx context.Context, tenant string, reserved, actual core.Milli) (core.Settlement, error) {
	type out struct {
		s   core.Settlement
		err error
	}
	reply := make(chan out, 1)
	if err := n.do(ctx, func() {
		s, err := n.core.Reconcile(tenant, reserved, actual, n.now())
		reply <- out{s, err}
	}); err != nil {
		return core.Settlement{}, err
	}
	r := <-reply
	return r.s, r.err
}

func (n *Node) Stats(ctx context.Context) (Stats, error) {
	reply := make(chan Stats, 1)
	if err := n.do(ctx, func() {
		credited := make(map[string]core.Milli, len(n.credited))
		for k, v := range n.credited {
			credited[k] = v
		}
		reply <- Stats{
			Epoch:         n.core.Epoch(),
			Tenants:       n.core.Stats(n.now()),
			Counters:      n.core.Counters(),
			Credited:      credited,
			Pending:       len(n.waiters) + len(n.orphans),
			BadPayloads:   n.bad,
			EncodeErrors:  n.encode,
			SendErrors:    int(n.sendErr.Load()),
			OutboxDropped: int(n.dropped.Load()),
		}
	}); err != nil {
		return Stats{}, err
	}
	return <-reply, nil
}
