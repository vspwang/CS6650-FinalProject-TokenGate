package gossip

import (
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/limitertest"
)

func TestConformance(t *testing.T) {
	limitertest.Run(t, func(t *testing.T, cfg *config.Config, now func() time.Time) limiter.Limiter {
		const self = "gw-test"
		cc, err := coreConfig(cfg, Cluster{NodeID: self, Nodes: []string{self}})
		if err != nil {
			t.Fatal(err)
		}
		cc.UnsafeStartFull = true
		t0 := now()
		l, err := start(Options{Core: cc, Transport: noNetwork{name: self}, Now: func() time.Duration { return now().Sub(t0) }}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return l
	})
}
