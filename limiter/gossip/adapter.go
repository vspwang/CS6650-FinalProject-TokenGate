package gossip

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/mlnet"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/metrics"
)

const (
	DefaultGossipPort = 7946
	metricsEvery      = time.Second
)

var ErrBadAmount = errors.New("gossip: token amount out of range")

type Cluster struct {
	NodeID         string
	Nodes          []string
	Seeds          []string
	BindAddr       string
	Port           int
	AttemptTimeout time.Duration
	SizingPrompt   int64
}

func ClusterFromEnv(getenv func(string) string) (Cluster, error) {
	cl := Cluster{
		NodeID:   getenv("NODE_ID"),
		Nodes:    splitList(getenv("NODES")),
		Seeds:    splitList(getenv("SEEDS")),
		BindAddr: getenv("GOSSIP_BIND"),
		Port:     DefaultGossipPort,
	}
	if cl.NodeID == "" || len(cl.Nodes) == 0 {
		return Cluster{}, errors.New("gossip: NODE_ID and NODES are required")
	}
	if !slices.Contains(cl.Nodes, cl.NodeID) {
		return Cluster{}, fmt.Errorf("gossip: NODE_ID %q is not in NODES", cl.NodeID)
	}
	if len(cl.Nodes) > 1 && len(cl.Seeds) == 0 {
		return Cluster{}, errors.New("gossip: SEEDS is required when NODES lists more than one gateway")
	}
	if p := getenv("GOSSIP_PORT"); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n < 1 || n > 65535 {
			return Cluster{}, fmt.Errorf("gossip: GOSSIP_PORT %q is not a port", p)
		}
		cl.Port = n
	}
	if v := getenv("ATTEMPT_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 || d > core.DedupWindow {
			return Cluster{}, fmt.Errorf("gossip: ATTEMPT_TIMEOUT %q: want a duration in (0, %v]", v, core.DedupWindow)
		}
		cl.AttemptTimeout = d
	}
	if v := getenv("SIZING_PROMPT"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < core.DefaultTypicalPrompt || n > core.MaxTokensPerTenant {
			return Cluster{}, fmt.Errorf("gossip: SIZING_PROMPT %q: want a token count in %d..%d", v, core.DefaultTypicalPrompt, core.MaxTokensPerTenant)
		}
		cl.SizingPrompt = n
	}
	return cl, nil
}

func splitList(s string) []string {
	var out []string
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

type Limiter struct {
	node      *Node
	closeNet  func() error
	closeOnce sync.Once
	closeErr  error
	stop      chan struct{}
	reported  chan struct{}
}

var (
	_ limiter.Limiter = (*Limiter)(nil)
	_ io.Closer       = (*Limiter)(nil)
)

func New(cfg *config.Config, cl Cluster) (limiter.Limiter, error) {
	cc, err := coreConfig(cfg, cl)
	if err != nil {
		return nil, err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("node_id", cl.NodeID)
	nt, err := mlnet.Start(mlnet.Config{Name: cl.NodeID, BindAddr: cmp.Or(cl.BindAddr, "0.0.0.0"), BindPort: cl.Port, Seeds: cl.Seeds, Logger: logger})
	if err != nil {
		return nil, err
	}
	l, err := start(Options{Core: cc, Transport: nt}, nt.Close)
	if err != nil {
		_ = nt.Close()
		return nil, err
	}
	return l, nil
}

func coreConfig(cfg *config.Config, cl Cluster) (core.Config, error) {
	if cfg == nil {
		return core.Config{}, errors.New("gossip: no tenant config")
	}
	tenants := make([]core.Tenant, 0, len(cfg.Tenants))
	for _, t := range cfg.Tenants {
		tenants = append(tenants, core.Tenant{ID: t.ID, TPM: t.TPM, Burst: t.Burst, MaxTokens: t.MaxTokens})
	}
	slices.SortFunc(tenants, func(a, b core.Tenant) int { return strings.Compare(a.ID, b.ID) })
	return core.Config{Self: cl.NodeID, Nodes: cl.Nodes, Tenants: tenants, AttemptTimeout: cl.AttemptTimeout, SizingPrompt: cl.SizingPrompt}, nil
}

func start(opts Options, closeNet func() error) (*Limiter, error) {
	node, err := NewNode(opts)
	if err != nil {
		return nil, err
	}
	node.Start()
	l := &Limiter{node: node, closeNet: closeNet, stop: make(chan struct{}), reported: make(chan struct{})}
	go l.report()
	return l, nil
}

func (l *Limiter) report() {
	defer close(l.reported)
	tick := time.NewTicker(metricsEvery)
	defer tick.Stop()
	var prev core.Counters
	for {
		st, err := l.node.Stats(context.Background())
		if err != nil {
			return
		}
		prev = publish(st, len(l.node.tr.Alive()), prev)
		select {
		case <-l.stop:
			return
		case <-tick.C:
		}
	}
}

func publish(st Stats, alive int, prev core.Counters) core.Counters {
	for _, ts := range st.Tenants {
		share := 0.0
		if ts.Holder {
			share = ts.Capacity.Tokens()
		}
		metrics.LeaseTokens.WithLabelValues(ts.Tenant).Set(share)
	}
	c := st.Counters
	add := func(kind, result string, now, before int) {
		if now > before {
			metrics.LeaseBorrows.WithLabelValues(kind, result).Add(float64(now - before))
		}
	}
	add("take", "granted", c.TakesAccepted, prev.TakesAccepted)
	add("take", "denied", c.TakesRefused, prev.TakesRefused)
	add("take", "timeout", c.AttemptTimeouts, prev.AttemptTimeouts)
	add("loan", "granted", c.LoansAccepted, prev.LoansAccepted)
	add("loan", "denied", c.LoansRefused, prev.LoansRefused)
	add("loan", "timeout", c.LateLoanGrants+c.LoansUnanswered, prev.LateLoanGrants+prev.LoansUnanswered)
	metrics.GossipMembers.Set(float64(max(alive-1, 0)))
	return c
}

func (l *Limiter) Reserve(ctx context.Context, tenant string, n int64) (bool, error) {
	if n < 0 || n > core.MaxTokensPerTenant {
		return false, fmt.Errorf("%w: reserve %d", ErrBadAmount, n)
	}
	if n == 0 {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return true, nil
	}
	return decide(l.node.Reserve(ctx, tenant, core.Tokens(n)))
}

func decide(d core.Decision, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	if d.Reason == core.ReasonUnknownTenant {
		return false, core.ErrUnknownTenant
	}
	return d.Allowed, nil
}

func (l *Limiter) Reconcile(ctx context.Context, tenant string, reserved, actual int64) error {
	if reserved < 0 || actual < 0 || reserved > core.MaxTokensPerTenant || actual > core.MaxTokensPerTenant {
		return fmt.Errorf("%w: reconcile reserved %d, actual %d", ErrBadAmount, reserved, actual)
	}
	_, err := l.node.Reconcile(context.WithoutCancel(ctx), tenant, core.Tokens(reserved), core.Tokens(actual))
	return err
}

func (l *Limiter) Close() error {
	l.closeOnce.Do(func() {
		close(l.stop)
		l.node.Close()
		<-l.reported
		if l.closeNet != nil {
			l.closeErr = l.closeNet()
		}
	})
	return l.closeErr
}
