package main

import (
	"fmt"
	"os"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/none"
	redislimiter "github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/redis"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/stub"
	synclimiter "github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/sync"
)

// limiterOptions holds the flags that only some strategies use.
type limiterOptions struct {
	SyncInterval time.Duration // sync: Δ (--sync-interval)
	ClusterSize  int           // sync: N (--cluster-size)
}

// newLimiter builds the strategy named by --limiter. It returns the limiter and the strategy
// label the metrics use (docs/metrics.md).
//
// Strategy settings come from the environment, the way Compose passes them: REDIS_ADDR for
// redis and sync; NODE_ID, NODES and SEEDS for gossip.
func newLimiter(name string, cfg *config.Config, opt limiterOptions) (limiter.Limiter, string, error) {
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
		client := newRedisClient()
		l, err := redislimiter.New(cfg, client)
		if err != nil {
			client.Close()
			return nil, "", err
		}
		return l, "redis", nil
	case "sync":
		if opt.SyncInterval <= 0 {
			return nil, "", fmt.Errorf("--sync-interval must be > 0, got %v", opt.SyncInterval)
		}
		client := newRedisClient()
		l, err := synclimiter.New(cfg, client,
			synclimiter.WithSyncInterval(opt.SyncInterval), synclimiter.WithClusterSize(opt.ClusterSize))
		if err != nil {
			client.Close()
			return nil, "", err
		}
		return l, "sync", nil
	default:
		return nil, "", fmt.Errorf("unknown --limiter %q (want memory, none, redis, sync or gossip)", name)
	}
}

// newRedisClient connects to REDIS_ADDR (default localhost:6379) for strategies A and B.
//
// ContextTimeoutEnabled: the callers' timeouts (A: --limiter-timeout and its own 50 ms; B:
// one Δ per sync) actually interrupt a slow Redis. MaxRetries -1: a retried EVALSHA after a
// lost reply could take the tokens twice; A sends a failed call to --on-limiter-error, B
// retries the usage on its next sync. DialerRetries 1: with go-redis's default dial retries
// (100 ms apart) a down Redis looks like a timeout and every call waits the full timeout;
// one attempt fails at once with connection refused.
func newRedisClient() *goredis.Client {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	return goredis.NewClient(&goredis.Options{
		Addr:                  addr,
		ContextTimeoutEnabled: true,
		MaxRetries:            -1,
		DialerRetries:         1,
	})
}
