package main

import (
	"fmt"
	"os"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/none"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/stub"
)

// newLimiter builds the strategy named by --limiter. It returns the limiter and the strategy
// label the metrics use (docs/metrics.md).
//
// TODO(team): redis, sync and gossip get wired in here once their packages export a
// constructor; settings like REDIS_ADDR, NODES and SEEDS can be read from the environment
// at that point, the way Compose passes them.
func newLimiter(name string, cfg *config.Config) (limiter.Limiter, string, error) {
	switch name {
	case "memory":
		quotas := make(map[string]stub.Quota, len(cfg.Tenants))
		for id, t := range cfg.Tenants {
			quotas[id] = stub.Quota{TPM: t.TPM, Burst: t.Burst}
		}
		l, err := stub.New(quotas)
		return l, "stub", err
	case "none":
		return none.Limiter{}, "none", nil
	case "gossip":
		cl, err := gossip.ClusterFromEnv(os.Getenv)
		if err != nil {
			return nil, "", err
		}
		l, err := gossip.New(cfg, cl)
		return l, "gossip", err
	case "redis", "sync":
		return nil, "", fmt.Errorf("--limiter=%s is not implemented yet", name)
	default:
		return nil, "", fmt.Errorf("unknown --limiter %q (want memory, none, redis, sync or gossip)", name)
	}
}
