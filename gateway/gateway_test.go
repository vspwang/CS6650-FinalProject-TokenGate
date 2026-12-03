package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/stub"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/mockworker"
)

// Two tenants: "big" never runs out in these tests, "tiny" fits three 102-token requests.
const testTenants = `
tenants:
  big:  {tpm: 60000, max_tokens: 100}
  tiny: {tpm: 400, max_tokens: 100}
`

// recorder wraps a limiter and remembers every call, so tests can check that Reconcile runs
// exactly once, or not at all.
type recorder struct {
	inner      limiter.Limiter
	reserveErr error // if set, Reserve fails with it

	mu         sync.Mutex
	reserves   []int64
	reconciles [][2]int64    // {reserved, actual}
	reconciled chan struct{} // gets a value on every Reconcile
}

func (r *recorder) Reserve(ctx context.Context, tenant string, n int64) (bool, error) {
	r.mu.Lock()
	r.reserves = append(r.reserves, n)
	r.mu.Unlock()
	if r.reserveErr != nil {
		return false, r.reserveErr
	}
	return r.inner.Reserve(ctx, tenant, n)
}

func (r *recorder) Reconcile(ctx context.Context, tenant string, reserved, actual int64) error {
	r.mu.Lock()
	r.reconciles = append(r.reconciles, [2]int64{reserved, actual})
	r.mu.Unlock()
	r.reconciled <- struct{}{}
	return r.inner.Reconcile(ctx, tenant, reserved, actual)
}

func (r *recorder) calls() (reserves []int64, reconciles [][2]int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64(nil), r.reserves...), append([][2]int64(nil), r.reconciles...)
}

// worker is a mock worker that also remembers the last request it got.
type worker struct {
	*httptest.Server
	mu       sync.Mutex
	requests int
	body     map[string]any
	header   http.Header
}

func newWorker(t *testing.T, timeScale float64) *worker {
	cfg := mockworker.DefaultConfig()
	cfg.TimeScale = timeScale
	mock := mockworker.New(cfg).Handler()
	wk := &worker{}
	wk.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		wk.mu.Lock()
		wk.requests++
		wk.body = nil
		json.Unmarshal(b, &wk.body)
		wk.header = r.Header.Clone()
		wk.mu.Unlock()
		r.Body = io.NopCloser(bytes.NewReader(b))
		mock.ServeHTTP(w, r)
	}))
	t.Cleanup(wk.Close)
	return wk
}

func (wk *worker) last() (map[string]any, http.Header, int) {
	wk.mu.Lock()
	defer wk.mu.Unlock()
	return wk.body, wk.header, wk.requests
}

type testEnv struct {
	gw   *Gateway
	url  string
	lim  *recorder
	logs *bytes.Buffer
}

// newEnv starts a gateway in front of the given workers, with a stub limiter.
func newEnv(t *testing.T, workers []string, edit func(*Options)) *testEnv {
	t.Helper()
	cfg, err := config.Parse([]byte(testTenants))
	if err != nil {
		t.Fatal(err)
	}
	quotas := map[string]stub.Quota{}
	for id, tn := range cfg.Tenants {
		quotas[id] = stub.Quota{TPM: tn.TPM, Burst: tn.Burst}
	}
	inner, err := stub.New(quotas)
	if err != nil {
		t.Fatal(err)
	}
	e := &testEnv{lim: &recorder{inner: inner, reconciled: make(chan struct{}, 100)}, logs: &bytes.Buffer{}}
	opt := Options{
		NodeID:   "gw-test",
		Workers:  workers,
		Limiter:  e.lim,
		Strategy: "stub",
		Log:      NewLogWriter(e.logs),
	}
	if edit != nil {
		edit(&opt)
	}
	e.gw, err = New(cfg, opt)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(e.gw.Handler())
	t.Cleanup(srv.Close)
	e.url = srv.URL
	return e
}

// entries waits for running requests to finish, then returns the log lines.
func (e *testEnv) entries(t *testing.T) []LogEntry {
	t.Helper()
	e.gw.Wait()
	var out []LogEntry
	for _, line := range strings.Split(strings.TrimSpace(e.logs.String()), "\n") {
		if line == "" {
			continue
		}
		var le LogEntry
		if err := json.Unmarshal([]byte(line), &le); err != nil {
			t.Fatalf("bad log line %q: %v", line, err)
		}
		out = append(out, le)
	}
	return out
}

func (e *testEnv) onlyEntry(t *testing.T) LogEntry {
	t.Helper()
	es := e.entries(t)
	if len(es) != 1 {
		t.Fatalf("got %d log lines, want 1: %+v", len(es), es)
	}
	return es[0]
}

func (e *testEnv) post(t *testing.T, ctx context.Context, tenant, body string, headers map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, "POST", e.url+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if tenant != "" {
		req.Header.Set("X-Tenant-ID", tenant)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// "abcdefgh" is 8 characters, so the gateway estimates 2 prompt tokens.
const streamBody = `{"model":"m","messages":[{"role":"user","content":"abcdefgh"}],"stream":true,"max_tokens":20}`

// readSSE returns the content chunks' text and whether the stream ended with [DONE].
func readSSE(t *testing.T, resp *http.Response) ([]string, bool) {
	t.Helper()
	defer resp.Body.Close()
	var content []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		if data == "[DONE]" {
			return content, true
		}
		var c streamChunk
		json.Unmarshal([]byte(data), &c)
		for _, ch := range c.Choices {
			if ch.Delta.Content != "" {
				content = append(content, ch.Delta.Content)
			}
		}
	}
	return content, false
}

func errorType(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	var e struct {
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&e); err != nil {
		t.Fatalf("error body: %v", err)
	}
	return e.Error.Type
}

func TestStreamReconcilesWithUsage(t *testing.T) {
	wk := newWorker(t, 0)
	e := newEnv(t, []string{wk.URL}, nil)
	resp := e.post(t, context.Background(), "big", streamBody, map[string]string{
		"X-Mock-Input-Tokens":  "50",
		"X-Mock-Output-Tokens": "7",
	})
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Request-ID") == "" {
		t.Fatalf("status %d, X-Request-ID %q", resp.StatusCode, resp.Header.Get("X-Request-ID"))
	}
	content, done := readSSE(t, resp)
	if len(content) != 7 || !done {
		t.Fatalf("got %d content chunks, [DONE]=%v; want 7, true", len(content), done)
	}

	le := e.onlyEntry(t)
	reserves, reconciles := e.lim.calls()
	if len(reserves) != 1 || reserves[0] != 22 { // 2 estimated + 20 max_tokens
		t.Fatalf("reserves = %v, want [22]", reserves)
	}
	if len(reconciles) != 1 || reconciles[0] != [2]int64{22, 57} { // usage: 50 + 7
		t.Fatalf("reconciles = %v, want [[22 57]]", reconciles)
	}
	want := LogEntry{NodeID: "gw-test", Tenant: "big", InputEst: 2, MaxTokens: 20, Reserved: 22,
		Result: "admitted", ActualInput: 50, ActualOutput: 7, ReconcileSource: "usage"}
	got := le
	got.RequestID, got.AdmitTS, got.EndTS, got.TTFTMS, got.TotalMS = "", 0, 0, 0, 0
	if got != want {
		t.Fatalf("log entry\n got %+v\nwant %+v", got, want)
	}
	if le.RequestID != resp.Header.Get("X-Request-ID") || le.EndTS < le.AdmitTS || le.TTFTMS <= 0 {
		t.Fatalf("ids/times off: %+v", le)
	}
}

func TestRewritesRequestForWorker(t *testing.T) {
	wk := newWorker(t, 0)
	e := newEnv(t, []string{wk.URL}, nil)
	cases := []struct {
		name, body    string
		wantMaxTokens float64
	}{
		{"over the tenant's limit is lowered", `{"messages":[],"stream":true,"max_tokens":500,"temperature":0.5}`, 100},
		{"missing uses the tenant's max_tokens", `{"messages":[],"stream":true}`, 100},
		{"max_completion_tokens is a synonym", `{"messages":[],"stream":true,"max_completion_tokens":30}`, 30},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			readSSE(t, e.post(t, context.Background(), "big", tc.body, map[string]string{"X-Mock-Output-Tokens": "1"}))
			body, header, _ := wk.last()
			if body["max_tokens"] != tc.wantMaxTokens {
				t.Errorf("worker got max_tokens %v, want %v", body["max_tokens"], tc.wantMaxTokens)
			}
			if _, ok := body["max_completion_tokens"]; ok {
				t.Error("max_completion_tokens should be removed")
			}
			if opts, _ := body["stream_options"].(map[string]any); opts["include_usage"] != true {
				t.Errorf("stream_options = %v, want include_usage true", body["stream_options"])
			}
			if strings.Contains(tc.body, "temperature") && body["temperature"] != 0.5 {
				t.Errorf("unknown field temperature not passed through: %v", body)
			}
			if header.Get("X-Mock-Output-Tokens") != "1" {
				t.Error("X-Mock-Output-Tokens not forwarded")
			}
		})
	}
}

func TestOverQuota(t *testing.T) {
	wk := newWorker(t, 0)
	e := newEnv(t, []string{wk.URL}, nil)
	body := `{"messages":[{"role":"user","content":"abcdefgh"}],"stream":true}` // 2 + 100 = 102
	for i := range 3 {                                                          // tiny's burst 400 fits three
		resp := e.post(t, context.Background(), "tiny", body, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request %d: status %d", i, resp.StatusCode)
		}
		readSSE(t, resp)
	}
	resp := e.post(t, context.Background(), "tiny", body, nil)
	if resp.StatusCode != http.StatusTooManyRequests || errorType(t, resp) != "quota_exceeded" {
		t.Fatalf("4th request: status %d, want 429 quota_exceeded", resp.StatusCode)
	}
	// Find the rejection by result, not position: the 3rd request's log line is written after
	// its stream ends, so it can land after the 4th request's.
	var rejected []LogEntry
	for _, le := range e.entries(t) {
		if le.Result == "rejected_quota" {
			rejected = append(rejected, le)
		}
	}
	if len(rejected) != 1 {
		t.Fatalf("%d rejected_quota log entries, want 1", len(rejected))
	}
	if r := rejected[0]; r.Reserved != 0 || r.ReconcileSource != "" || r.MaxTokens != 100 {
		t.Fatalf("rejected log entry = %+v", r)
	}
	if _, reconciles := e.lim.calls(); len(reconciles) != 3 {
		t.Fatalf("%d reconciles, want 3 (the rejected request has nothing to reconcile)", len(reconciles))
	}
}

func TestUnknownTenant(t *testing.T) {
	wk := newWorker(t, 0)
	e := newEnv(t, []string{wk.URL}, nil)
	for _, tenant := range []string{"", "nobody"} {
		resp := e.post(t, context.Background(), tenant, streamBody, nil)
		if resp.StatusCode != http.StatusUnauthorized || errorType(t, resp) != "unknown_tenant" {
			t.Fatalf("tenant %q: status %d, want 401 unknown_tenant", tenant, resp.StatusCode)
		}
	}
	for _, le := range e.entries(t) {
		if le.Tenant != "unknown" || le.Result != "unknown_tenant" {
			t.Fatalf("log entry %+v", le)
		}
	}
	if reserves, _ := e.lim.calls(); len(reserves) != 0 {
		t.Fatal("unknown tenant reached the limiter")
	}
}

func TestBadRequest(t *testing.T) {
	wk := newWorker(t, 0)
	e := newEnv(t, []string{wk.URL}, nil)
	for _, body := range []string{`{`, `[]`, `{"stream":true}`, `{"messages":[],"max_tokens":0}`, `{"messages":[],"max_tokens":"ten"}`} {
		resp := e.post(t, context.Background(), "big", body, nil)
		if resp.StatusCode != http.StatusBadRequest || errorType(t, resp) != "invalid_request_error" {
			t.Fatalf("body %s: status %d, want 400", body, resp.StatusCode)
		}
	}
	for _, le := range e.entries(t) {
		if le.Result != "bad_request" || le.Tenant != "big" {
			t.Fatalf("log entry %+v", le)
		}
	}
	if reserves, _ := e.lim.calls(); len(reserves) != 0 {
		t.Fatal("bad request reached the limiter")
	}
}

// The client hangs up after the first token of a 100-token answer (about 1.1 s in real time).
// The reservation must still be reconciled, once, with the gateway's own estimate.
func TestClientDisconnectReconcilesOnce(t *testing.T) {
	wk := newWorker(t, 1)
	e := newEnv(t, []string{wk.URL}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	resp := e.post(t, ctx, "big", `{"messages":[{"role":"user","content":"abcdefgh"}],"stream":true}`, nil)
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if strings.Contains(sc.Text(), `"content"`) {
			break
		}
	}
	cancel()
	resp.Body.Close()

	select {
	case <-e.lim.reconciled:
	case <-time.After(2 * time.Second):
		t.Fatal("no Reconcile within 2 s of the client leaving")
	}
	le := e.onlyEntry(t)
	_, reconciles := e.lim.calls()
	if len(reconciles) != 1 {
		t.Fatalf("%d reconciles, want exactly 1", len(reconciles))
	}
	if le.ReconcileSource != "estimate" || le.Result != "admitted" {
		t.Fatalf("log entry %+v, want admitted with source estimate", le)
	}
	if le.ActualOutput < 1 || le.ActualOutput >= 100 || reconciles[0] != [2]int64{102, 2 + le.ActualOutput} {
		t.Fatalf("reconcile %v with %d chunks streamed", reconciles[0], le.ActualOutput)
	}
}

func TestLimiterError(t *testing.T) {
	wk := newWorker(t, 0)
	down := errors.New("redis down")

	t.Run("fail open admits and never reconciles", func(t *testing.T) {
		e := newEnv(t, []string{wk.URL}, func(o *Options) { o.FailOpen = true })
		e.lim.reserveErr = down
		content, done := readSSE(t, e.post(t, context.Background(), "big", streamBody, map[string]string{"X-Mock-Output-Tokens": "3"}))
		if len(content) != 3 || !done {
			t.Fatalf("stream: %d chunks, done %v", len(content), done)
		}
		le := e.onlyEntry(t)
		if _, reconciles := e.lim.calls(); len(reconciles) != 0 {
			t.Fatalf("fail-open request was reconciled: %v", reconciles)
		}
		if le.Result != "admitted_fail_open" || le.Reserved != 0 || le.ReconcileSource != "" || le.ActualOutput != 3 {
			t.Fatalf("log entry %+v", le)
		}
	})

	t.Run("fail closed returns 503", func(t *testing.T) {
		e := newEnv(t, []string{wk.URL}, nil)
		e.lim.reserveErr = down
		resp := e.post(t, context.Background(), "big", streamBody, nil)
		if resp.StatusCode != http.StatusServiceUnavailable || errorType(t, resp) != "limiter_unavailable" {
			t.Fatalf("status %d, want 503 limiter_unavailable", resp.StatusCode)
		}
		if le := e.onlyEntry(t); le.Result != "rejected_limiter_error" {
			t.Fatalf("log entry %+v", le)
		}
	})
}

func TestWorkerUnreachable(t *testing.T) {
	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close() // nothing listens here any more
	e := newEnv(t, []string{dead.URL}, nil)
	resp := e.post(t, context.Background(), "big", streamBody, nil)
	if resp.StatusCode != http.StatusBadGateway || errorType(t, resp) != "worker_error" {
		t.Fatalf("status %d, want 502 worker_error", resp.StatusCode)
	}
	le := e.onlyEntry(t)
	if _, reconciles := e.lim.calls(); len(reconciles) != 1 || reconciles[0] != [2]int64{22, 2} {
		t.Fatalf("reconciles = %v, want the prompt estimate only: [[22 2]]", reconciles)
	}
	if le.Result != "worker_error" || le.ReconcileSource != "estimate" {
		t.Fatalf("log entry %+v", le)
	}
}

// A worker that dies mid-stream: two tokens, then the connection ends without [DONE].
func TestWorkerCutsStream(t *testing.T) {
	cut := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, word := range []string{"a", "b"} {
			w.Write([]byte(`data: {"choices":[{"delta":{"content":"` + word + `"}}]}` + "\n\n"))
			w.(http.Flusher).Flush()
		}
	}))
	defer cut.Close()
	e := newEnv(t, []string{cut.URL}, nil)
	content, done := readSSE(t, e.post(t, context.Background(), "big", streamBody, nil))
	if len(content) != 2 || done {
		t.Fatalf("client got %d chunks, done %v; want 2, false", len(content), done)
	}
	le := e.onlyEntry(t)
	if le.Result != "worker_error" || le.ReconcileSource != "estimate" || le.ActualOutput != 2 {
		t.Fatalf("log entry %+v", le)
	}
}

func TestNonStreaming(t *testing.T) {
	wk := newWorker(t, 0)
	e := newEnv(t, []string{wk.URL}, nil)
	resp := e.post(t, context.Background(), "big", `{"messages":[{"role":"user","content":"abcdefgh"}],"max_tokens":5}`,
		map[string]string{"X-Mock-Input-Tokens": "40"})
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(b), `"chat.completion"`) {
		t.Fatalf("status %d body %s", resp.StatusCode, b)
	}
	if _, reconciles := e.lim.calls(); len(reconciles) != 1 || reconciles[0] != [2]int64{7, 45} {
		t.Fatalf("reconciles = %v, want [[7 45]]", reconciles)
	}
	if le := e.onlyEntry(t); le.ReconcileSource != "usage" {
		t.Fatalf("log entry %+v", le)
	}
}

func TestRoundRobin(t *testing.T) {
	a, b := newWorker(t, 0), newWorker(t, 0)
	e := newEnv(t, []string{a.URL, b.URL}, nil)
	for range 4 {
		readSSE(t, e.post(t, context.Background(), "big", streamBody, map[string]string{"X-Mock-Output-Tokens": "1"}))
	}
	_, _, na := a.last()
	_, _, nb := b.last()
	if na != 2 || nb != 2 {
		t.Fatalf("worker requests %d and %d, want 2 each", na, nb)
	}
}

func TestDraining(t *testing.T) {
	wk := newWorker(t, 0)
	e := newEnv(t, []string{wk.URL}, nil)
	get := func() int {
		resp, err := http.Get(e.url + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if get() != http.StatusOK {
		t.Fatal("healthz not 200 before draining")
	}
	e.gw.StartDraining()
	if get() != http.StatusServiceUnavailable {
		t.Fatal("healthz not 503 while draining")
	}
	resp := e.post(t, context.Background(), "big", streamBody, nil)
	if resp.StatusCode != http.StatusServiceUnavailable || errorType(t, resp) != "shutting_down" {
		t.Fatalf("chat while draining: status %d", resp.StatusCode)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	wk := newWorker(t, 0)
	e := newEnv(t, []string{wk.URL}, nil)
	readSSE(t, e.post(t, context.Background(), "big", streamBody, map[string]string{"X-Mock-Output-Tokens": "1"}))
	e.gw.Wait()
	resp, err := http.Get(e.url + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, want := range []string{
		`tokengate_requests_total{result="admitted",tenant="big"}`,
		`tokengate_tenant_quota_tpm{tenant="tiny"} 400`,
		`tokengate_limiter_call_duration_seconds_count{op="reconcile",result="ok",strategy="stub"}`,
	} {
		if !strings.Contains(string(b), want) {
			t.Errorf("/metrics is missing %s", want)
		}
	}
}
