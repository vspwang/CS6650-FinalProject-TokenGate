// Command mockworker runs the mock LLM worker (package mockworker).
//
//	mockworker --listen :8000 --time-scale 0.1
//
// LISTEN_ADDR, TIME_SCALE and DECODE_RATE set the defaults for --listen, --time-scale and
// --decode-rate, which is how Docker Compose configures it. A flag on the command line wins.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/mockworker"
)

func main() {
	cfg := mockworker.DefaultConfig()
	listen := flag.String("listen", envOr("LISTEN_ADDR", ":8000"), "address to listen on (env LISTEN_ADDR)")
	flag.Float64Var(&cfg.TimeScale, "time-scale", envFloat("TIME_SCALE", cfg.TimeScale), "multiply every delay by this (1 = real time, 0 = no delay) (env TIME_SCALE)")
	flag.Float64Var(&cfg.DecodeRate, "decode-rate", envFloat("DECODE_RATE", cfg.DecodeRate), "output tokens per second (env DECODE_RATE)")
	flag.Float64Var(&cfg.DecodeDropPer1K, "decode-drop-per-1k", cfg.DecodeDropPer1K, "lower the decode rate by this many tokens/s per 1000 input tokens (0 = off)")
	flag.Int64Var(&cfg.DefaultMaxTokens, "default-max-tokens", cfg.DefaultMaxTokens, "max_tokens for requests that don't set it")
	flag.Parse()

	if cfg.TimeScale < 0 || cfg.DecodeRate <= 0 || cfg.DefaultMaxTokens <= 0 {
		slog.Error("--time-scale must be >= 0, --decode-rate and --default-max-tokens > 0")
		os.Exit(2)
	}

	srv := &http.Server{
		Addr:              *listen,
		Handler:           mockworker.New(cfg).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	failed := make(chan error, 1)
	go func() {
		slog.Info("mockworker listening", "addr", *listen, "time_scale", cfg.TimeScale,
			"decode_rate", cfg.DecodeRate, "decode_drop_per_1k", cfg.DecodeDropPer1K)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			failed <- err
		}
	}()

	select {
	case err := <-failed:
		slog.Error("server failed", "err", err)
		os.Exit(1)
	case <-ctx.Done(): // Ctrl-C or docker stop
	}

	// Stop accepting requests and give in-flight streams a few seconds to finish.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Warn("shutdown timed out, closing open streams", "err", err)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(key), 64); err == nil {
		return v
	}
	return def
}
