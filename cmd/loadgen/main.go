// Command loadgen replays a trace file (from cmd/tracegen) open-loop against the gateway, the
// load balancer, or a mock worker directly, and writes one CSV row per request.
//
// Usage:
//
//	go run ./cmd/loadgen -target http://localhost:8000 -speed 6 -max-duration 5m
//
// See loadgen/README.md.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/loadgen/runner"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/loadgen/trace"
)

func main() {
	var (
		replay    = flag.String("replay", "loadgen/traces/burstgpt_replay.csv", "replay file written by cmd/tracegen")
		out       = flag.String("out", "loadgen/results/results.csv", "per-request results CSV to write")
		cfg       runner.Config
		maxTokens string
	)
	flag.StringVar(&cfg.Target, "target", "http://localhost:8080", "base URL of the gateway, load balancer or worker")
	flag.StringVar(&cfg.Path, "path", "/v1/chat/completions", "request path")
	flag.Float64Var(&cfg.Speed, "speed", 1, "rate multiplier: trace timestamps are divided by this (6 = six times as fast)")
	flag.StringVar(&maxTokens, "max-tokens", "none", "max_tokens to send: none (tenant default, gateway reconciles) or exact (the trace's output_tokens)")
	flag.StringVar(&cfg.Model, "model", "qwen2.5:0.5b", "model field in the body")
	flag.DurationVar(&cfg.Timeout, "timeout", 5*time.Minute, "per-request timeout (0 = none)")
	flag.IntVar(&cfg.MaxInflight, "max-inflight", 0, "drop (not delay) requests while this many are in flight (0 = no cap)")
	flag.DurationVar(&cfg.MaxDuration, "max-duration", 0, "stop sending after this much wall time (0 = whole file)")
	flag.IntVar(&cfg.Limit, "limit", 0, "send only the first N entries (0 = all)")
	flag.Parse()
	log.SetFlags(0)
	log.SetPrefix("loadgen: ")

	switch maxTokens {
	case "none":
	case "exact":
		cfg.SendMaxTokens = true
	default:
		log.Fatalf("-max-tokens must be none or exact, got %q", maxTokens)
	}
	if cfg.Speed <= 0 || cfg.MaxInflight < 0 || cfg.Limit < 0 || cfg.Timeout < 0 || cfg.MaxDuration < 0 {
		log.Fatal("-speed must be > 0; -max-inflight, -limit, -timeout and -max-duration >= 0")
	}

	f, err := os.Open(*replay)
	if err != nil {
		log.Fatalf("%v (generate it with: go run ./cmd/tracegen)", err)
	}
	entries, err := trace.ReadReplay(f)
	f.Close()
	if err != nil {
		log.Fatal(err)
	}
	if len(entries) == 0 {
		log.Fatal("replay file has no entries")
	}

	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		log.Fatal(err)
	}
	of, err := os.Create(*out)
	if err != nil {
		log.Fatal(err)
	}
	cw, err := runner.NewCSVWriter(of)
	if err != nil {
		log.Fatal(err)
	}

	n := len(entries)
	if cfg.Limit > 0 {
		n = min(n, cfg.Limit)
	}
	last := entries[n-1].TimestampS / cfg.Speed
	log.Printf("replaying %d entries from %s to %s at %gx (trace end at %s wall time)",
		n, *replay, cfg.Target, cfg.Speed, (time.Duration(last * float64(time.Second))).Round(time.Second))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	sum := runner.NewSummary()
	var writeErr error
	done := 0
	progress := time.NewTicker(10 * time.Second)
	defer progress.Stop()
	err = runner.Run(ctx, cfg, entries, func(r runner.Result) {
		sum.Add(r)
		if err := cw.Write(r); err != nil && writeErr == nil {
			writeErr = err
		}
		done++
		select {
		case <-progress.C:
			log.Printf("%d/%d done, %d ok, %d rejected", done, n,
				sum.Count("", runner.OutcomeOK), sum.Count("", runner.OutcomeRejected))
		default:
		}
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := cw.Flush(); err != nil && writeErr == nil {
		writeErr = err
	}
	if err := of.Close(); err != nil && writeErr == nil {
		writeErr = err
	}
	if writeErr != nil {
		log.Fatalf("writing %s: %v", *out, writeErr)
	}

	if ctx.Err() != nil {
		log.Print("interrupted; results so far were written")
	}
	log.Printf("wrote %d rows to %s", done, *out)
	sum.Print(os.Stderr)
	if lag := sum.MaxLag(); lag > 100*time.Millisecond {
		log.Printf("WARNING: max send lag %s: the generator fell behind the schedule, so the run was not fully open-loop", lag.Round(time.Millisecond))
	}
}
