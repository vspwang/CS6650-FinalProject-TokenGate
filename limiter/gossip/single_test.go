package gossip

import (
	"context"
	"errors"
	"testing"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
)

func TestSingleNodeRunsWithoutANetwork(t *testing.T) {
	ctx := context.Background()
	n, err := NewSingleNode(core.Config{Self: "gw-1", Nodes: []string{"gw-1"}, Tenants: draftTenants(), UnsafeStartFull: true})
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	defer n.Close()
	d, err := n.Reserve(ctx, "tenant-tiny", core.Tokens(300))
	if err != nil || !d.Allowed || d.Reason != core.ReasonLocal {
		t.Fatalf("a full single node must admit locally: %+v %v", d, err)
	}
	s, err := n.Reconcile(ctx, "tenant-tiny", core.Tokens(300), core.Tokens(100))
	if err != nil || !s.Local || s.Applied != core.Tokens(200) {
		t.Fatalf("refund on a single node: %+v %v", s, err)
	}
	for _, bad := range []core.Config{
		{Self: "gw-1", Nodes: []string{"gw-1", "gw-2"}, Tenants: draftTenants()},
		{Self: "gw-2", Nodes: []string{"gw-1"}, Tenants: draftTenants()},
		{Self: "gw-1", Tenants: draftTenants()},
	} {
		if _, err := NewSingleNode(bad); !errors.Is(err, ErrNotSingleNode) {
			t.Errorf("config %v %v: got %v, want ErrNotSingleNode", bad.Self, bad.Nodes, err)
		}
	}
}
