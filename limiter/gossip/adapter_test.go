package gossip

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
)

const sampleYAML = `
tenants:
  tenant-small:
    tpm: 2000
    max_tokens: 512
  tenant-medium:
    tpm: 10000
  tenant-large:
    tpm: 60000
`

func sampleConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(sampleYAML))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestDecideFollowsTheLimiterContract(t *testing.T) {
	cases := []struct {
		name    string
		d       core.Decision
		err     error
		ok      bool
		wantErr error
	}{
		{"local admit", core.Decision{Allowed: true, Reason: core.ReasonLocal}, nil, true, nil},
		{"take admit", core.Decision{Allowed: true, Reason: core.ReasonTake}, nil, true, nil},
		{"loan admit", core.Decision{Allowed: true, Reason: core.ReasonLoan}, nil, true, nil},
		{"over quota", core.Decision{Reason: core.ReasonOverQuota}, nil, false, nil},
		{"no holder answered in time", core.Decision{Reason: core.ReasonFetchTimeout}, nil, false, nil},
		{"fetch needed but off", core.Decision{Reason: core.ReasonFetchNeeded}, nil, false, nil},
		{"bigger than one holder's share", core.Decision{Reason: core.ReasonUnadmittable}, nil, false, nil},
		{"closed node", core.Decision{}, ErrClosed, false, ErrClosed},
		{"node not started", core.Decision{}, ErrNotStarted, false, ErrNotStarted},
		{"caller gave up", core.Decision{}, context.Canceled, false, context.Canceled},
		{"deadline before C decided", core.Decision{}, context.DeadlineExceeded, false, context.DeadlineExceeded},
		{"negative amount", core.Decision{}, core.ErrNegativeAmount, false, core.ErrNegativeAmount},
		{"unknown tenant", core.Decision{Reason: core.ReasonUnknownTenant}, nil, false, core.ErrUnknownTenant},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ok, err := decide(tc.d, tc.err)
			if ok != tc.ok {
				t.Fatalf("ok = %v, want %v (err %v)", ok, tc.ok, err)
			}
			if tc.wantErr == nil && err != nil {
				t.Fatalf("err = %v, want nil: a C rejection must be (false, nil)", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestDecideNeverAdmitsOnAnError(t *testing.T) {
	ok, err := decide(core.Decision{Allowed: true, Reason: core.ReasonLocal}, ErrClosed)
	if ok || err == nil {
		t.Fatalf("decide(allowed, ErrClosed) = %v, %v; want false and an error", ok, err)
	}
}

func TestClusterFromEnv(t *testing.T) {
	cl, err := ClusterFromEnv(env(map[string]string{"NODE_ID": "gw-2", "NODES": "gw-1, gw-2,gw-3", "SEEDS": "10.0.0.11:7946,10.0.0.12:7946"}))
	if err != nil {
		t.Fatal(err)
	}
	if cl.NodeID != "gw-2" || !slices.Equal(cl.Nodes, []string{"gw-1", "gw-2", "gw-3"}) || len(cl.Seeds) != 2 || cl.Port != DefaultGossipPort || cl.BindAddr != "" || cl.AttemptTimeout != 0 || cl.SizingPrompt != 0 {
		t.Fatalf("got %+v", cl)
	}
	cl, err = ClusterFromEnv(env(map[string]string{"NODE_ID": "a", "NODES": "a", "GOSSIP_PORT": "8000", "GOSSIP_BIND": "10.0.0.5", "ATTEMPT_TIMEOUT": "15ms", "SIZING_PROMPT": "1824"}))
	if err != nil || cl.Port != 8000 || cl.BindAddr != "10.0.0.5" || cl.AttemptTimeout != 15*time.Millisecond || cl.SizingPrompt != 1824 || len(cl.Seeds) != 0 {
		t.Fatalf("got %+v, %v", cl, err)
	}
	bad := []map[string]string{
		{"NODES": "a"},
		{"NODE_ID": "a"},
		{"NODE_ID": "x", "NODES": "a,b"},
		{"NODE_ID": "a", "NODES": "a", "GOSSIP_PORT": "70000"},
		{"NODE_ID": "a", "NODES": "a", "GOSSIP_PORT": "port"},
		{"NODE_ID": "a", "NODES": "a", "ATTEMPT_TIMEOUT": "0s"},
		{"NODE_ID": "a", "NODES": "a", "ATTEMPT_TIMEOUT": "1m"},
		{"NODE_ID": "a", "NODES": "a,b"},
		{"NODE_ID": "a", "NODES": "a", "SIZING_PROMPT": "0"},
		{"NODE_ID": "a", "NODES": "a", "SIZING_PROMPT": "big"},
		{"NODE_ID": "a", "NODES": "a", "SIZING_PROMPT": "261"},
	}
	for _, m := range bad {
		if _, err := ClusterFromEnv(env(m)); err == nil {
			t.Fatalf("%v: want an error", m)
		}
	}
}

func TestCoreConfigCopiesEveryTenant(t *testing.T) {
	cc, err := coreConfig(sampleConfig(t), Cluster{NodeID: "gw-1", Nodes: []string{"gw-1", "gw-2"}, AttemptTimeout: 15 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	want := []core.Tenant{
		{ID: "tenant-large", TPM: 60000, Burst: 60000, MaxTokens: 1024},
		{ID: "tenant-medium", TPM: 10000, Burst: 10000, MaxTokens: 1024},
		{ID: "tenant-small", TPM: 2000, Burst: 2000, MaxTokens: 512},
	}
	if !slices.Equal(cc.Tenants, want) || cc.Self != "gw-1" || len(cc.Nodes) != 2 || cc.AttemptTimeout != 15*time.Millisecond {
		t.Fatalf("got %+v", cc)
	}
	if _, err := core.PlanTenants(cc); err != nil {
		t.Fatalf("C refuses a file the loader accepted: %v", err)
	}
	cc, err = coreConfig(sampleConfig(t), Cluster{NodeID: "gw-1", Nodes: []string{"gw-1", "gw-2", "gw-3", "gw-4", "gw-5"}, SizingPrompt: 1824})
	if err != nil {
		t.Fatal(err)
	}
	plans, err := core.PlanTenants(cc)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range plans {
		if p.ID == "tenant-small" && p.K != 1 {
			t.Fatalf("SIZING_PROMPT 1824: tenant-small k = %d, want 1 (2,000 / (1,824 + 512))", p.K)
		}
	}
	if _, err := coreConfig(nil, Cluster{}); err == nil {
		t.Fatal("nil config: want an error")
	}
}

func oneGateway(t *testing.T) (*Limiter, *atomic.Int64) {
	t.Helper()
	cc, err := coreConfig(sampleConfig(t), Cluster{NodeID: "gw-1", Nodes: []string{"gw-1"}})
	if err != nil {
		t.Fatal(err)
	}
	clock := &atomic.Int64{}
	l, err := start(Options{Core: cc, Transport: noNetwork{name: "gw-1"}, Now: func() time.Duration { return time.Duration(clock.Load()) }}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l, clock
}

func TestReserveChecksTheAmountFirst(t *testing.T) {
	l, _ := oneGateway(t)
	ctx := context.Background()
	for _, n := range []int64{-1, core.MaxTokensPerTenant + 1} {
		if ok, err := l.Reserve(ctx, "tenant-small", n); ok || !errors.Is(err, ErrBadAmount) {
			t.Fatalf("Reserve(%d) = %v, %v; want ErrBadAmount", n, ok, err)
		}
	}
	if err := l.Reconcile(ctx, "tenant-small", -1, 0); !errors.Is(err, ErrBadAmount) {
		t.Fatalf("Reconcile(-1, 0) = %v; want ErrBadAmount", err)
	}
	if ok, err := l.Reserve(ctx, "tenant-small", 0); !ok || err != nil {
		t.Fatalf("Reserve(0) = %v, %v; want true, nil like the stub", ok, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if ok, err := l.Reserve(cancelled, "tenant-small", 0); ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("Reserve(0) on a cancelled ctx = %v, %v; want context.Canceled", ok, err)
	}
}

func TestOneGatewayAdmitsRefusesAndSettles(t *testing.T) {
	l, clock := oneGateway(t)
	ctx := context.Background()
	if ok, err := l.Reserve(ctx, "tenant-small", 774); ok || err != nil {
		t.Fatalf("cold start: Reserve = %v, %v; want (false, nil), the bucket starts empty", ok, err)
	}
	clock.Store(int64(time.Minute))
	if ok, err := l.Reserve(ctx, "tenant-small", 774); !ok || err != nil {
		t.Fatalf("after a minute: Reserve = %v, %v; want (true, nil)", ok, err)
	}
	if ok, err := l.Reserve(ctx, "tenant-small", 774); !ok || err != nil {
		t.Fatalf("second request: Reserve = %v, %v; want (true, nil)", ok, err)
	}
	if ok, err := l.Reserve(ctx, "tenant-small", 774); ok || err != nil {
		t.Fatalf("over quota: Reserve = %v, %v; want (false, nil)", ok, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := l.Reconcile(cancelled, "tenant-small", 774, 0); err != nil {
		t.Fatalf("Reconcile on a cancelled ctx = %v; want the refund to apply", err)
	}
	if ok, err := l.Reserve(ctx, "tenant-small", 774); !ok || err != nil {
		t.Fatalf("after the refund: Reserve = %v, %v; want (true, nil)", ok, err)
	}
	if err := l.Reconcile(ctx, "nobody", 10, 5); err == nil {
		t.Fatal("Reconcile for an unknown tenant: want an error")
	}
}

func TestReserveAfterCloseIsAnError(t *testing.T) {
	l, _ := oneGateway(t)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if ok, err := l.Reserve(context.Background(), "tenant-small", 10); ok || !errors.Is(err, ErrClosed) {
		t.Fatalf("Reserve after Close = %v, %v; want ErrClosed", ok, err)
	}
	if err := l.Reconcile(context.Background(), "tenant-small", 10, 5); !errors.Is(err, ErrClosed) {
		t.Fatalf("Reconcile after Close = %v; want ErrClosed", err)
	}
}

func TestNewJoinsAndClosesOnLoopback(t *testing.T) {
	lim, err := New(sampleConfig(t), Cluster{NodeID: "gw-1", Nodes: []string{"gw-1"}, BindAddr: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	c, ok := lim.(io.Closer)
	if !ok {
		t.Fatal("the limiter New returns is not an io.Closer")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
	if _, err := New(nil, Cluster{NodeID: "gw-1", Nodes: []string{"gw-1"}}); err == nil {
		t.Fatal("New(nil): want an error")
	}
	if _, err := New(sampleConfig(t), Cluster{NodeID: "gw-9", Nodes: []string{"gw-1"}, BindAddr: "127.0.0.1"}); err == nil {
		t.Fatal("NODE_ID not in NODES: want an error from the core config check")
	}
}

func TestCoreConstantsMatchTheTeamLoader(t *testing.T) {
	if core.MinPromptTokens != config.MinPromptTokens {
		t.Fatalf("core.MinPromptTokens = %d, config.MinPromptTokens = %d: C's burst floor no longer matches the loader", core.MinPromptTokens, config.MinPromptTokens)
	}
	if core.DefaultMaxTokens != config.DefaultMaxTokens {
		t.Fatalf("core.DefaultMaxTokens = %d, config.DefaultMaxTokens = %d", core.DefaultMaxTokens, config.DefaultMaxTokens)
	}
}
