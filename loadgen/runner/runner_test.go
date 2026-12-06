package runner

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/estimate"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/loadgen/trace"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/mockworker"
)

func run(t *testing.T, cfg Config, entries []trace.Entry) []Result {
	t.Helper()
	var out []Result
	if err := Run(context.Background(), cfg, entries, func(r Result) { out = append(out, r) }); err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(out, func(a, b Result) int { return a.Seq - b.Seq })
	return out
}

func mockServer(t *testing.T) *httptest.Server {
	cfg := mockworker.DefaultConfig()
	cfg.TimeScale = 0
	srv := httptest.NewServer(mockworker.New(cfg).Handler())
	t.Cleanup(srv.Close)
	return srv
}

// Replaying against the mock worker directly: every entry gets a row, and the counts the mock
// reports back match the trace.
func TestReplayAgainstMockWorker(t *testing.T) {
	srv := mockServer(t)
	entries := []trace.Entry{
		{TimestampS: 0, Tenant: "tenant-small", InputTokens: 10, OutputTokens: 5},
		{TimestampS: 0, Tenant: "tenant-large", InputTokens: 300, OutputTokens: 0},
		{TimestampS: 0.01, Tenant: "tenant-medium", InputTokens: 1, OutputTokens: 40},
	}
	res := run(t, Config{Target: srv.URL, Speed: 1}, entries)
	if len(res) != len(entries) {
		t.Fatalf("got %d results, want %d", len(res), len(entries))
	}
	for i, r := range res {
		e := entries[i]
		if r.Outcome != OutcomeOK || r.Status != 200 || r.Err != "" {
			t.Fatalf("entry %d: outcome %s status %d err %q", i, r.Outcome, r.Status, r.Err)
		}
		if r.Tenant != e.Tenant || r.PromptTokens != e.InputTokens || r.CompletionTokens != e.OutputTokens {
			t.Fatalf("entry %d: got %+v for %+v", i, r, e)
		}
		if r.SendTS.IsZero() || r.EndTS.Before(r.SendTS) || r.Total <= 0 {
			t.Fatalf("entry %d: bad times %+v", i, r)
		}
		if (e.OutputTokens > 0) != (r.TTFT > 0) {
			t.Fatalf("entry %d: ttft %v with %d output tokens", i, r.TTFT, e.OutputTokens)
		}
	}
}

// The prompt is 4 characters per token, so the gateway's estimate equals X-Mock-Input-Tokens.
// The body and headers are what docs/api.md describes.
func TestRequestShape(t *testing.T) {
	type seen struct {
		h    http.Header
		body chatRequest
	}
	var (
		mu  sync.Mutex
		got []seen
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b chatRequest
		json.NewDecoder(r.Body).Decode(&b)
		mu.Lock()
		got = append(got, seen{r.Header.Clone(), b})
		mu.Unlock()
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	entries := []trace.Entry{{Tenant: "t", InputTokens: 123, OutputTokens: 7}}
	for _, exact := range []bool{false, true} {
		got = nil
		run(t, Config{Target: srv.URL + "/", Speed: 1, SendMaxTokens: exact}, entries)
		s := got[0]
		if s.h.Get("X-Tenant-ID") != "t" || s.h.Get("X-Mock-Input-Tokens") != "123" || s.h.Get("X-Mock-Output-Tokens") != "7" {
			t.Fatalf("headers %v", s.h)
		}
		raw, _ := json.Marshal(s.body.Messages[0].Content)
		if n := (estimate.CharsPerToken{}).InputTokens([]estimate.Message{{Content: raw}}); n != 123 {
			t.Fatalf("estimate of prompt = %d, want 123", n)
		}
		if !s.body.Stream || !s.body.StreamOptions.IncludeUsage {
			t.Fatalf("body %+v", s.body)
		}
		want := int64(0)
		if exact {
			want = 7
		}
		if s.body.MaxTokens != want {
			t.Fatalf("exact=%v: max_tokens %d, want %d", exact, s.body.MaxTokens, want)
		}
	}
}

// Speed divides the timestamps: 0, 1, 2 s at 10x go out about 100 ms apart.
func TestSpeedMultiplier(t *testing.T) {
	srv := mockServer(t)
	entries := []trace.Entry{
		{TimestampS: 0, Tenant: "t", InputTokens: 1, OutputTokens: 1},
		{TimestampS: 1, Tenant: "t", InputTokens: 1, OutputTokens: 1},
		{TimestampS: 2, Tenant: "t", InputTokens: 1, OutputTokens: 1},
	}
	res := run(t, Config{Target: srv.URL, Speed: 10}, entries)
	for i := 1; i < len(res); i++ {
		gap := res[i].SendTS.Sub(res[i-1].SendTS)
		if gap < 90*time.Millisecond || gap > 150*time.Millisecond {
			t.Fatalf("gap %d = %v, want about 100ms", i, gap)
		}
		if res[i].SchedTS.Sub(res[i-1].SchedTS) != 100*time.Millisecond {
			t.Fatalf("scheduled gap %d = %v", i, res[i].SchedTS.Sub(res[i-1].SchedTS))
		}
	}
}

// Open loop: a server that holds every request for 300 ms doesn't delay the next send.
func TestOpenLoop(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()
	var entries []trace.Entry
	for i := range 5 {
		entries = append(entries, trace.Entry{TimestampS: float64(i) * 0.02, Tenant: "t"})
	}
	start := time.Now()
	res := run(t, Config{Target: srv.URL, Speed: 1}, entries)
	for _, r := range res {
		if r.Outcome != OutcomeOK {
			t.Fatalf("outcome %s: %s", r.Outcome, r.Err)
		}
		if r.Lag() > 30*time.Millisecond {
			t.Fatalf("entry %d sent %v late", r.Seq, r.Lag())
		}
	}
	if el := time.Since(start); el > 600*time.Millisecond {
		t.Fatalf("took %v; requests were serialized", el)
	}
}

func TestFailureOutcomes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", "rid-"+r.Header.Get("X-Tenant-ID"))
		switch r.Header.Get("X-Tenant-ID") {
		case "over":
			w.WriteHeader(http.StatusTooManyRequests)
			io.WriteString(w, `{"error":{"message":"tenant over quota","type":"quota_exceeded"}}`)
		case "broken":
			w.WriteHeader(http.StatusBadGateway)
			io.WriteString(w, `{"error":{"message":"no worker","type":"worker_error"}}`)
		case "cut":
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
		case "slow":
			w.(http.Flusher).Flush()
			time.Sleep(200 * time.Millisecond)
		}
	}))
	defer srv.Close()

	tenants := []string{"over", "broken", "cut", "slow"}
	var entries []trace.Entry
	for _, tn := range tenants {
		entries = append(entries, trace.Entry{Tenant: tn, InputTokens: 1, OutputTokens: 1})
	}
	res := run(t, Config{Target: srv.URL, Speed: 1, Timeout: 50 * time.Millisecond}, entries)
	want := map[string]Result{
		"over":   {Status: 429, Outcome: OutcomeRejected, Err: "quota_exceeded: tenant over quota"},
		"broken": {Status: 502, Outcome: OutcomeHTTPError, Err: "worker_error: no worker"},
		"cut":    {Status: 200, Outcome: OutcomeStreamIncomplete, Err: "stream ended without [DONE]"},
		"slow":   {Status: 200, Outcome: OutcomeTimeout},
	}
	for _, r := range res {
		w := want[r.Tenant]
		if r.Status != w.Status || r.Outcome != w.Outcome || (w.Err != "" && r.Err != w.Err) {
			t.Errorf("%s: status %d outcome %s err %q, want %d %s %q", r.Tenant, r.Status, r.Outcome, r.Err, w.Status, w.Outcome, w.Err)
		}
		if r.RequestID != "rid-"+r.Tenant {
			t.Errorf("%s: request id %q", r.Tenant, r.RequestID)
		}
	}
	if res[2].TTFT <= 0 {
		t.Errorf("cut stream should still record ttft")
	}
}

func TestTransportError(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	res := run(t, Config{Target: url, Speed: 1}, []trace.Entry{{Tenant: "t"}})
	if res[0].Outcome != OutcomeTransportError || res[0].Status != 0 || res[0].Err == "" {
		t.Fatalf("%+v", res[0])
	}
}

// With MaxInflight, requests due while the cap is reached are dropped, not queued.
func TestMaxInflightDrops(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()
	entries := []trace.Entry{{Tenant: "t"}, {TimestampS: 0.02, Tenant: "t"}, {TimestampS: 0.04, Tenant: "t"}}
	time.AfterFunc(150*time.Millisecond, func() { close(release) })
	res := run(t, Config{Target: srv.URL, Speed: 1, MaxInflight: 1}, entries)
	got := []string{res[0].Outcome, res[1].Outcome, res[2].Outcome}
	if !slices.Equal(got, []string{OutcomeOK, OutcomeClientDropped, OutcomeClientDropped}) {
		t.Fatalf("outcomes %v", got)
	}
	if !res[1].SendTS.IsZero() {
		t.Fatal("dropped request has a send time")
	}
}

func TestLimitAndMaxDuration(t *testing.T) {
	srv := mockServer(t)
	var entries []trace.Entry
	for i := range 10 {
		entries = append(entries, trace.Entry{TimestampS: float64(i), Tenant: "t"})
	}
	if n := len(run(t, Config{Target: srv.URL, Speed: 1000, Limit: 4}, entries)); n != 4 {
		t.Fatalf("limit: %d results", n)
	}
	// At 100x the entries are 10 ms apart; 35 ms covers timestamps 0..3.
	if n := len(run(t, Config{Target: srv.URL, Speed: 100, MaxDuration: 35 * time.Millisecond}, entries)); n != 4 {
		t.Fatalf("max duration: %d results", n)
	}
}

func TestCancelStopsScheduling(t *testing.T) {
	srv := mockServer(t)
	entries := []trace.Entry{{Tenant: "t"}, {TimestampS: 10, Tenant: "t"}}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var n int
	start := time.Now()
	Run(ctx, Config{Target: srv.URL, Speed: 1}, entries, func(Result) { n++ })
	if n != 1 || time.Since(start) > time.Second {
		t.Fatalf("%d results after %v", n, time.Since(start))
	}
}

func TestCSVAndSummary(t *testing.T) {
	srv := mockServer(t)
	entries := []trace.Entry{
		{Tenant: "a", InputTokens: 2, OutputTokens: 3},
		{Tenant: "b", InputTokens: 4, OutputTokens: 5},
	}
	var buf bytes.Buffer
	cw, err := NewCSVWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	sum := NewSummary()
	for _, r := range run(t, Config{Target: srv.URL, Speed: 1}, entries) {
		cw.Write(r)
		sum.Add(r)
	}
	if err := cw.Flush(); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(&buf).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || !slices.Equal(rows[0], CSVHeader) {
		t.Fatalf("rows %v", rows)
	}
	col := func(name string) int { return slices.Index(CSVHeader, name) }
	if rows[2][col("tenant")] != "b" || rows[2][col("outcome")] != "ok" || rows[2][col("completion_tokens")] != "5" {
		t.Fatalf("row %v", rows[2])
	}
	if sum.Count("", OutcomeOK) != 2 || sum.Count("a", OutcomeOK) != 1 {
		t.Fatal("summary counts")
	}
	var out strings.Builder
	sum.Print(&out)
	if !strings.Contains(out.String(), "all") || !strings.Contains(out.String(), "p99") {
		t.Fatalf("summary:\n%s", out.String())
	}
}

func TestRejectsBadConfig(t *testing.T) {
	if Run(context.Background(), Config{Target: "http://x", Speed: 0}, nil, func(Result) {}) == nil {
		t.Fatal("speed 0 accepted")
	}
	if Run(context.Background(), Config{Speed: 1}, nil, func(Result) {}) == nil {
		t.Fatal("empty target accepted")
	}
}
