// Command tracegen downloads the public BurstGPT trace and converts it into a
// replay file for the load generator: one row per request with a timestamp,
// a tenant, and input/output token counts.
//
// BurstGPT has no user column, so each request is assigned to a tenant from
// config/tenants.yaml at random, weighted by the tenant's TPM. The same
// trace, tenants file, seed and window always produce a byte-identical file.
//
// Usage:
//
//	go run ./cmd/tracegen                     # whole trace
//	go run ./cmd/tracegen -duration 3600      # first hour only
//
// See loadgen/README.md.
package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/loadgen/trace"
)

const (
	defaultURL    = "https://github.com/HPMLL/BurstGPT/releases/download/v2.0/BurstGPT_1.csv"
	defaultSHA256 = "4bb3783693d0a435686fbfc885615d2349bd067239079fa4b749f2e679e12122"
)

func main() {
	var (
		url       = flag.String("url", defaultURL, "BurstGPT CSV to download")
		sum       = flag.String("sha256", defaultSHA256, "expected SHA-256 of the downloaded CSV (empty skips the check)")
		cache     = flag.String("cache", "loadgen/traces/raw/BurstGPT_1.csv", "where to keep the downloaded CSV; reused if its hash matches")
		tenants   = flag.String("tenants", "config/tenants.yaml", "tenant quota file")
		seed      = flag.Uint64("seed", 42, "seed for tenant assignment")
		start     = flag.Float64("start", 0, "window start, seconds into the trace")
		duration  = flag.Float64("duration", 0, "window length in seconds (0 = to the end of the trace)")
		dropFails = flag.Bool("drop-fails", true, "drop failed requests (0 response tokens)")
		out       = flag.String("out", "loadgen/traces/burstgpt_replay.csv", "replay file to write")
	)
	flag.Parse()
	log.SetFlags(0)
	log.SetPrefix("tracegen: ")

	if *start < 0 || *duration < 0 {
		log.Fatal("-start and -duration must be >= 0")
	}

	cfg, err := config.Load(*tenants)
	if err != nil {
		log.Fatal(err)
	}
	assigner, err := trace.NewAssigner(trace.TenantsOf(cfg), *seed)
	if err != nil {
		log.Fatal(err)
	}

	if err := fetch(*url, *cache, *sum); err != nil {
		log.Fatal(err)
	}

	entries, stats, err := convert(*cache, *start, *duration, *dropFails, assigner)
	if err != nil {
		log.Fatal(err)
	}
	if len(entries) == 0 {
		log.Fatal("no requests in the selected window")
	}

	if err := writeFile(*out, entries); err != nil {
		log.Fatal(err)
	}

	windowS := *duration
	if windowS == 0 {
		windowS = entries[len(entries)-1].TimestampS
	}
	fmt.Printf("source:  %s\n", *url)
	fmt.Printf("window:  start=%gs duration=%gs (%.1f h), seed=%d, drop-fails=%v\n",
		*start, windowS, windowS/3600, *seed, *dropFails)
	fmt.Printf("rows:    %d read, %d failed dropped, %d outside window, %d written to %s\n\n",
		stats.read, stats.failed, stats.outside, len(entries), *out)
	printSummary(os.Stdout, entries, cfg, assigner, windowS)
}

type convertStats struct{ read, failed, outside int }

// convert reads the BurstGPT CSV at path and returns the requests in
// [start, start+duration) as replay entries, rebased so the window starts at
// 0 and sorted by time.
func convert(path string, start, duration float64, dropFails bool, a *trace.Assigner) ([]trace.Entry, convertStats, error) {
	var st convertStats
	f, err := os.Open(path)
	if err != nil {
		return nil, st, err
	}
	defer f.Close()

	var entries []trace.Entry
	err = trace.ParseBurstGPT(bufio.NewReader(f), func(r trace.Record) error {
		st.read++
		if dropFails && r.Failed() {
			st.failed++
			return nil
		}
		if r.Timestamp < start || (duration > 0 && r.Timestamp >= start+duration) {
			st.outside++
			return nil
		}
		// Pick only for kept rows, so the window and filters decide the
		// sequence and the output does not depend on rows we skipped.
		entries = append(entries, trace.Entry{
			TimestampS:   r.Timestamp - start,
			Tenant:       a.Pick(),
			InputTokens:  r.Input,
			OutputTokens: r.Output,
		})
		return nil
	})
	if err != nil {
		return nil, st, err
	}
	sort.SliceStable(entries, func(i, j int) bool { return entries[i].TimestampS < entries[j].TimestampS })
	return entries, st, nil
}

// fetch makes sure path holds the file at url with the expected hash,
// downloading it only when needed.
func fetch(url, path, want string) error {
	if got, err := hashFile(path); err == nil {
		if want == "" || got == want {
			return nil
		}
		log.Printf("%s has SHA-256 %s, want %s; downloading again", path, got, want)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	log.Printf("downloading %s", url)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	client := &http.Client{Timeout: 10 * time.Minute}
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download %s: %s", url, resp.Status)
	}

	tmp, err := os.CreateTemp(filepath.Dir(path), ".download-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // no-op after the rename succeeds
	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(tmp, h), resp.Body); err != nil {
		tmp.Close()
		return fmt.Errorf("download %s: %w", url, err)
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if got := hex.EncodeToString(h.Sum(nil)); want != "" && got != want {
		return fmt.Errorf("download %s: SHA-256 %s, want %s", url, got, want)
	}
	return os.Rename(tmp.Name(), path)
}

func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func writeFile(path string, entries []trace.Entry) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	bw := bufio.NewWriter(f)
	if err := trace.WriteReplay(bw, entries); err != nil {
		f.Close()
		return err
	}
	if err := bw.Flush(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// printSummary writes the per-tenant distribution as a Markdown table.
func printSummary(w io.Writer, entries []trace.Entry, cfg *config.Config, a *trace.Assigner, windowS float64) {
	type agg struct{ reqs, in, out, oversize int64 }
	byTenant := map[string]*agg{}
	for _, id := range a.IDs() {
		byTenant[id] = &agg{}
	}
	for _, e := range entries {
		g := byTenant[e.Tenant]
		g.reqs++
		g.in += e.InputTokens
		g.out += e.OutputTokens
		if t, _ := cfg.Tenant(e.Tenant); e.InputTokens+e.OutputTokens > t.Burst {
			g.oversize++
		}
	}

	minutes := windowS / 60
	fmt.Fprintln(w, "| tenant | tpm | burst | weight | requests | share | input tok | output tok | avg tok/min | avg/tpm | > burst |")
	fmt.Fprintln(w, "|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|")
	for _, id := range a.IDs() {
		t, _ := cfg.Tenant(id)
		g := byTenant[id]
		perMin := 0.0
		if minutes > 0 {
			perMin = float64(g.in+g.out) / minutes
		}
		fmt.Fprintf(w, "| %s | %d | %d | %.1f%% | %d | %.1f%% | %d | %d | %.0f | %.2f | %d |\n",
			id, t.TPM, t.Burst, 100*a.Weight(id), g.reqs, 100*float64(g.reqs)/float64(len(entries)),
			g.in, g.out, perMin, perMin/float64(t.TPM), g.oversize)
	}
}
