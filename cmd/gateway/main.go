// Command gateway runs one TokenGate gateway node (package gateway).
//
//	gateway --config config/tenants.yaml --workers http://localhost:8000 --limiter memory
//
// Every flag can also be set by an environment variable, which is how the Compose cluster
// configures it (deploy/README.md). A flag on the command line wins over the variable.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/gateway"
	synclimiter "github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/sync"
)

func main() {
	if err := run(); err != nil {
		slog.Error("gateway stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	host, _ := os.Hostname()
	var (
		listen         = flag.String("listen", env("LISTEN_ADDR", ":8080"), "address to listen on (LISTEN_ADDR)")
		configPath     = flag.String("config", env("TENANTS_CONFIG", "config/tenants.yaml"), "tenant quota file (TENANTS_CONFIG)")
		workers        = flag.String("workers", env("WORKERS", ""), "comma-separated worker base URLs (WORKERS)")
		limiterName    = flag.String("limiter", env("LIMITER", "memory"), "memory, none, redis, sync or gossip (LIMITER)")
		onLimiterError = flag.String("on-limiter-error", env("ON_LIMITER_ERROR", "open"), "open or closed: what to do when the limiter errors (ON_LIMITER_ERROR)")
		nodeID         = flag.String("node-id", env("NODE_ID", host), "this gateway's ID in logs (NODE_ID)")
		logPath        = flag.String("log-path", env("LOG_PATH", ""), "per-request JSONL log file, empty for none (LOG_PATH)")
		limiterTimeout = flag.Duration("limiter-timeout", envDuration("LIMITER_TIMEOUT", 100*time.Millisecond), "timeout per Reserve / Reconcile call (LIMITER_TIMEOUT)")
		requestTimeout = flag.Duration("request-timeout", envDuration("REQUEST_TIMEOUT", 5*time.Minute), "timeout for one worker request, stream included (REQUEST_TIMEOUT)")
		promptOverhead = flag.Int64("prompt-overhead", envInt("PROMPT_OVERHEAD", 0), "tokens added to every prompt estimate for the chat template, ~30 for Ollama (PROMPT_OVERHEAD)")
		drainDelay     = flag.Duration("drain-delay", envDuration("DRAIN_DELAY", time.Second), "how long /healthz fails before the server stops, so the load balancer notices (DRAIN_DELAY)")
		shutdownWait   = flag.Duration("shutdown-timeout", envDuration("SHUTDOWN_TIMEOUT", 5*time.Second), "how long to let running streams finish on shutdown (SHUTDOWN_TIMEOUT)")
		syncInterval   = flag.Duration("sync-interval", envDuration("SYNC_INTERVAL", synclimiter.DefaultSyncInterval), "sync only: Δ, how often each node syncs with Redis (SYNC_INTERVAL)")
		clusterSize    = flag.Int("cluster-size", int(envInt("CLUSTER_SIZE", int64(max(1, len(splitList(os.Getenv("NODES"))))))), "sync only: N, the number of gateways sharing the quota (CLUSTER_SIZE; default: the number of NODES, else 1)")
	)
	flag.Parse()

	if *onLimiterError != "open" && *onLimiterError != "closed" {
		return fmt.Errorf("--on-limiter-error must be open or closed, got %q", *onLimiterError)
	}
	workerList := splitList(*workers)
	if len(workerList) == 0 {
		return errors.New("--workers (or WORKERS) is required")
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	lim, strategy, err := newLimiter(*limiterName, cfg, limiterOptions{SyncInterval: *syncInterval, ClusterSize: *clusterSize})
	if err != nil {
		return err
	}
	if strategy == "sync" {
		slog.Info("strategy B settings", "sync_interval", *syncInterval, "cluster_size", *clusterSize)
	}

	var reqLog *gateway.LogWriter
	if *logPath != "" {
		f, err := os.OpenFile(*logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		reqLog = gateway.NewLogWriter(f)
	}

	g, err := gateway.New(cfg, gateway.Options{
		NodeID:         *nodeID,
		Workers:        workerList,
		Limiter:        lim,
		Strategy:       strategy,
		FailOpen:       *onLimiterError == "open",
		LimiterTimeout: *limiterTimeout,
		RequestTimeout: *requestTimeout,
		PromptOverhead: *promptOverhead,
		Log:            reqLog,
	})
	if err != nil {
		return err
	}
	srv := &http.Server{Addr: *listen, Handler: g.Handler(), ReadHeaderTimeout: 10 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	failed := make(chan error, 1)
	go func() {
		slog.Info("gateway listening", "addr", *listen, "node", *nodeID, "limiter", *limiterName,
			"on_limiter_error", *onLimiterError, "workers", len(workerList), "tenants", len(cfg.Tenants))
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			failed <- err
		}
	}()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done(): // Ctrl-C or docker stop
	}

	// Shutdown, in order:
	// 1. fail /healthz so the load balancer stops sending new requests here;
	// 2. stop accepting connections and let running streams finish;
	// 3. wait for every request's Reconcile, so no reservation leaks;
	// 4. close the limiter (gossip has to leave the cluster, redis close its connections).
	slog.Info("shutting down")
	g.StartDraining()
	time.Sleep(*drainDelay)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), *shutdownWait)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Warn("streams still running after the shutdown timeout, cutting them off", "err", err)
		srv.Close() // cancels their contexts; they still reconcile with the estimate
	}
	g.Wait()
	if c, ok := lim.(io.Closer); ok {
		if err := c.Close(); err != nil {
			slog.Warn("closing limiter", "err", err)
		}
	}
	return nil
}

func splitList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, strings.TrimRight(part, "/"))
		}
	}
	return out
}

// env, envInt and envDuration give each flag its default from the environment.
func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int64) int64 {
	if v, err := strconv.ParseInt(os.Getenv(key), 10, 64); err == nil {
		return v
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(key)); err == nil {
		return v
	}
	return def
}
