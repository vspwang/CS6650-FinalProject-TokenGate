package main

import (
	"fmt"
	"os"

	goredis "github.com/redis/go-redis/v9"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/none"
	redislimiter "github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/redis"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/stub"
)

// newLimiter builds the strategy named by --limiter. It returns the limiter and the strategy
// label the metrics use (docs/metrics.md).
//
// Strategy settings come from the environment, the way Compose passes them: REDIS_ADDR for
// redis; NODE_ID, NODES and SEEDS for gossip.
//
// TODO(team): sync gets wired in here once its package exports a constructor.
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
	case "redis":
		addr := os.Getenv("REDIS_ADDR")
		if addr == "" {
			addr = "localhost:6379"
		}
		// ContextTimeoutEnabled: the gateway's --limiter-timeout (and the limiter's own 50 ms)
		// bound each call. MaxRetries -1: a retried EVALSHA after a lost reply could take the
		// tokens twice; a failed call goes to --on-limiter-error instead. DialerRetries 1: with
		// go-redis's default dial retries (100 ms apart) a down Redis looks like a timeout and
		// every call waits the full timeout; one attempt fails at once with connection refused.
		client := goredis.NewClient(&goredis.Options{
			Addr:                  addr,
			ContextTimeoutEnabled: true,
			MaxRetries:            -1,
			DialerRetries:         1,
		})
		l, err := redislimiter.New(cfg, client)
		if err != nil {
			client.Close()
			return nil, "", err
		}
		return l, "redis", nil
	case "sync":
		return nil, "", fmt.Errorf("--limiter=%s is not implemented yet", name)
	default:
		return nil, "", fmt.Errorf("unknown --limiter %q (want memory, none, redis, sync or gossip)", name)
	}
}
