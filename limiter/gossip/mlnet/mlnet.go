package mlnet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/memberlist"
)

const (
	DefaultInboxSize    = 4096
	DefaultRejoinEvery  = 5 * time.Second
	DeadNodeReclaimTime = time.Second
	TCPTimeout          = time.Second
	LeaveTimeout        = 500 * time.Millisecond
	joinFirstBackoff    = 100 * time.Millisecond
	joinMaxBackoff      = 2 * time.Second
)

var ErrUnknownPeer = errors.New("mlnet: peer not in the member table")

type Config struct {
	Name          string
	BindAddr      string
	BindPort      int
	AdvertiseAddr string
	AdvertisePort int
	Seeds         []string
	InboxSize     int
	Transport     memberlist.Transport
	Tweak         func(*memberlist.Config)
	RejoinEvery   time.Duration
	Logger        *slog.Logger
}

type Stats struct {
	InboxDropped int64
	SendErrors   int64
	UnknownPeer  int64
	JoinAttempts int64
	Joined       bool
	Conflicts    int64
}

type peer struct {
	node memberlist.Node
}

type Net struct {
	name    string
	ml      *memberlist.Memberlist
	inbox   chan []byte
	changed chan struct{}

	mu    sync.Mutex
	peers map[string]peer

	dropped    atomic.Int64
	sendErrors atomic.Int64
	unknown    atomic.Int64
	joins      atomic.Int64
	joined     atomic.Bool
	conflicts  atomic.Int64
	rejoin     time.Duration

	stop      context.CancelFunc
	joinDone  chan struct{}
	closeOnce sync.Once
	closeErr  error
	log       *slog.Logger
}

type delegate struct{ n *Net }

func (d delegate) NodeMeta(int) []byte             { return nil }
func (d delegate) LocalState(bool) []byte          { return nil }
func (d delegate) MergeRemoteState([]byte, bool)   {}
func (d delegate) GetBroadcasts(int, int) [][]byte { return nil }
func (d delegate) NotifyMsg(b []byte)              { d.n.deliver(b) }
func (d delegate) NotifyJoin(node *memberlist.Node) {
	d.n.setPeer(node, true)
	d.n.event("join", node)
}
func (d delegate) NotifyUpdate(node *memberlist.Node) {
	d.n.setPeer(node, true)
	d.n.event("update", node)
}
func (d delegate) NotifyLeave(node *memberlist.Node) {
	d.n.setPeer(node, false)
	d.n.event("leave", node)
}
func (d delegate) NotifyConflict(existing, other *memberlist.Node) {
	d.n.conflicts.Add(1)
	if d.n.log != nil {
		d.n.log.Warn("member", "event", "conflict", "peer", existing.Name, "addr", nodeAddr(existing), "other_addr", nodeAddr(other))
	}
}

func nodeAddr(node *memberlist.Node) string {
	return net.JoinHostPort(node.Addr.String(), strconv.Itoa(int(node.Port)))
}

func (n *Net) event(kind string, node *memberlist.Node) {
	if n.log == nil {
		return
	}
	n.log.Info("member", "event", kind, "peer", node.Name, "addr", nodeAddr(node), "self", node.Name == n.name)
}

func (n *Net) deliver(b []byte) {
	c := append([]byte(nil), b...)
	select {
	case n.inbox <- c:
	default:
		n.dropped.Add(1)
	}
}

func (n *Net) setPeer(node *memberlist.Node, alive bool) {
	n.mu.Lock()
	if alive {
		cp := *node
		cp.Addr = append(net.IP(nil), node.Addr...)
		cp.Meta = nil
		n.peers[node.Name] = peer{node: cp}
	} else {
		delete(n.peers, node.Name)
	}
	n.mu.Unlock()
	select {
	case n.changed <- struct{}{}:
	default:
	}
}

func Start(cfg Config) (*Net, error) {
	if cfg.Name == "" {
		return nil, errors.New("mlnet: empty node name")
	}
	if cfg.InboxSize <= 0 {
		cfg.InboxSize = DefaultInboxSize
	}
	if cfg.RejoinEvery <= 0 {
		cfg.RejoinEvery = DefaultRejoinEvery
	}
	if cfg.AdvertiseAddr != "" && cfg.AdvertisePort == 0 {
		if cfg.BindPort == 0 {
			return nil, errors.New("mlnet: an advertise address needs a port (AdvertisePort or BindPort)")
		}
		cfg.AdvertisePort = cfg.BindPort
	}
	n := &Net{
		name:     cfg.Name,
		inbox:    make(chan []byte, cfg.InboxSize),
		changed:  make(chan struct{}, 1),
		peers:    map[string]peer{},
		joinDone: make(chan struct{}),
		rejoin:   cfg.RejoinEvery,
		log:      cfg.Logger,
	}
	mc := memberlist.DefaultLANConfig()
	mc.Name = cfg.Name
	if cfg.BindAddr != "" {
		mc.BindAddr = cfg.BindAddr
	}
	mc.BindPort = cfg.BindPort
	mc.AdvertiseAddr = cfg.AdvertiseAddr
	mc.AdvertisePort = cfg.AdvertisePort
	mc.DeadNodeReclaimTime = DeadNodeReclaimTime
	mc.TCPTimeout = TCPTimeout
	mc.LogOutput = io.Discard
	mc.Delegate = delegate{n}
	mc.Events = delegate{n}
	mc.Conflict = delegate{n}
	if cfg.Transport != nil {
		mc.Transport = cfg.Transport
	}
	if cfg.Tweak != nil {
		cfg.Tweak(mc)
	}
	ml, err := memberlist.Create(mc)
	if err != nil {
		return nil, fmt.Errorf("mlnet: create %s: %w", cfg.Name, err)
	}
	n.ml = ml
	ctx, cancel := context.WithCancel(context.Background())
	n.stop = cancel
	go n.joinLoop(ctx, cfg.Seeds)
	return n, nil
}

func (n *Net) joinLoop(ctx context.Context, seeds []string) {
	defer close(n.joinDone)
	var others []string
	self := n.Addr()
	for _, s := range seeds {
		if s != "" && s != self && s != n.name+"/"+self {
			others = append(others, s)
		}
	}
	if len(others) == 0 {
		n.joined.Store(true)
		return
	}
	backoff := joinFirstBackoff
	for {
		n.joins.Add(1)
		if _, err := n.ml.Join(others); err == nil && n.ml.NumMembers() > 1 {
			n.joined.Store(true)
		}
		wait := backoff
		if n.joined.Load() {
			wait = n.rejoin
		} else {
			backoff = min(2*backoff, joinMaxBackoff)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func (n *Net) Name() string { return n.name }

func (n *Net) Addr() string {
	return nodeAddr(n.ml.LocalNode())
}

func (n *Net) Inbox() <-chan []byte { return n.inbox }

func (n *Net) Changed() <-chan struct{} { return n.changed }

func (n *Net) Alive() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]string, 0, len(n.peers))
	for name := range n.peers {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func (n *Net) Send(to string, payload []byte) error {
	n.mu.Lock()
	p, ok := n.peers[to]
	n.mu.Unlock()
	if !ok {
		n.unknown.Add(1)
		return ErrUnknownPeer
	}
	if err := n.ml.SendBestEffort(&p.node, payload); err != nil {
		n.sendErrors.Add(1)
		return err
	}
	return nil
}

func (n *Net) Stats() Stats {
	return Stats{
		InboxDropped: n.dropped.Load(),
		SendErrors:   n.sendErrors.Load(),
		UnknownPeer:  n.unknown.Load(),
		JoinAttempts: n.joins.Load(),
		Joined:       n.joined.Load(),
		Conflicts:    n.conflicts.Load(),
	}
}

func (n *Net) Close() error {
	n.closeOnce.Do(func() {
		n.stop()
		_ = n.ml.Leave(LeaveTimeout)
		<-n.joinDone
		n.closeErr = n.ml.Shutdown()
	})
	return n.closeErr
}
