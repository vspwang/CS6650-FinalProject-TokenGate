package mockworker

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// startServer runs the mock with the given time scale and returns its URL.
func startServer(t *testing.T, scale float64) string {
	t.Helper()
	cfg := DefaultConfig()
	cfg.TimeScale = scale
	srv := httptest.NewServer(New(cfg).Handler())
	t.Cleanup(srv.Close)
	return srv.URL
}

func post(t *testing.T, ctx context.Context, url, body string, headers map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, "POST", url+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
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

// sseChunk is what the tests read back from a stream.
type sseChunk struct {
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *usage `json:"usage"`
}

// readStream reads an SSE body until [DONE]. It returns the chunks and whether [DONE] came.
func readStream(t *testing.T, resp *http.Response) ([]sseChunk, bool) {
	t.Helper()
	defer resp.Body.Close()
	var chunks []sseChunk
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue // blank separator line
		}
		if data == "[DONE]" {
			return chunks, true
		}
		var c sseChunk
		if err := json.Unmarshal([]byte(data), &c); err != nil {
			t.Fatalf("bad chunk %q: %v", data, err)
		}
		chunks = append(chunks, c)
	}
	return chunks, false
}

// contentChunks counts chunks that carry text.
func contentChunks(chunks []sseChunk) int {
	n := 0
	for _, c := range chunks {
		if len(c.Choices) > 0 && c.Choices[0].Delta.Content != "" {
			n++
		}
	}
	return n
}

const streamBody = `{"model":"m","messages":[{"role":"user","content":"abcdefgh"}],"stream":true,` +
	`"stream_options":{"include_usage":true},"max_tokens":20}`

func TestStreamWithUsage(t *testing.T) {
	url := startServer(t, 0)
	resp := post(t, context.Background(), url, streamBody, map[string]string{
		"X-Mock-Input-Tokens":  "100",
		"X-Mock-Output-Tokens": "7",
	})
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q", ct)
	}
	chunks, done := readStream(t, resp)
	if !done {
		t.Fatal("stream ended without [DONE]")
	}
	if got := contentChunks(chunks); got != 7 {
		t.Fatalf("content chunks = %d, want 7", got)
	}
	finish := chunks[len(chunks)-2]
	if r := finish.Choices[0].FinishReason; r == nil || *r != "stop" {
		t.Fatalf("finish_reason = %v, want stop (7 < max_tokens 20)", r)
	}
	last := chunks[len(chunks)-1]
	if len(last.Choices) != 0 || last.Usage == nil {
		t.Fatalf("last chunk should have empty choices and usage, got %+v", last)
	}
	if u := *last.Usage; u.PromptTokens != 100 || u.CompletionTokens != 7 || u.TotalTokens != 107 {
		t.Fatalf("usage = %+v", u)
	}
}

func TestOutputCappedAtMaxTokens(t *testing.T) {
	url := startServer(t, 0)
	resp := post(t, context.Background(), url, streamBody, map[string]string{"X-Mock-Output-Tokens": "500"})
	chunks, _ := readStream(t, resp)
	if got := contentChunks(chunks); got != 20 {
		t.Fatalf("content chunks = %d, want max_tokens 20", got)
	}
	if r := chunks[len(chunks)-2].Choices[0].FinishReason; *r != "length" {
		t.Fatalf("finish_reason = %q, want length", *r)
	}
	// No X-Mock-Input-Tokens: "abcdefgh" is 8 characters, so the estimate is 2.
	if u := chunks[len(chunks)-1].Usage; u.PromptTokens != 2 {
		t.Fatalf("prompt_tokens = %d, want estimate 2", u.PromptTokens)
	}
}

func TestNoUsageUnlessAsked(t *testing.T) {
	url := startServer(t, 0)
	body := `{"messages":[{"role":"user","content":"hi"}],"stream":true,"max_tokens":3}`
	chunks, done := readStream(t, post(t, context.Background(), url, body, nil))
	if !done {
		t.Fatal("no [DONE]")
	}
	for _, c := range chunks {
		if c.Usage != nil {
			t.Fatal("usage sent without stream_options.include_usage, Ollama doesn't do that")
		}
	}
}

func TestNonStreaming(t *testing.T) {
	url := startServer(t, 0)
	body := `{"messages":[{"role":"user","content":"hi"}],"max_tokens":3}`
	resp := post(t, context.Background(), url, body, map[string]string{"X-Mock-Input-Tokens": "40"})
	defer resp.Body.Close()
	var c completion
	if err := json.NewDecoder(resp.Body).Decode(&c); err != nil {
		t.Fatal(err)
	}
	if c.Choices[0].Message.Content != "lorem ipsum dolor" || c.Choices[0].FinishReason != "length" {
		t.Fatalf("choice = %+v", c.Choices[0])
	}
	if *c.Usage != (usage{PromptTokens: 40, CompletionTokens: 3, TotalTokens: 43}) {
		t.Fatalf("usage = %+v", *c.Usage)
	}
}

func TestBadRequests(t *testing.T) {
	url := startServer(t, 0)
	cases := []struct {
		name, body string
		headers    map[string]string
	}{
		{"not json", `{`, nil},
		{"max_tokens 0", `{"messages":[],"max_tokens":0}`, nil},
		{"bad output header", `{"messages":[]}`, map[string]string{"X-Mock-Output-Tokens": "ten"}},
		{"negative input header", `{"messages":[]}`, map[string]string{"X-Mock-Input-Tokens": "-1"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := post(t, context.Background(), url, tc.body, tc.headers)
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", resp.StatusCode)
			}
		})
	}
}

// Real delays at a tenth of real time. Only lower bounds are checked, so a slow CI machine
// can't make this flaky.
func TestTiming(t *testing.T) {
	url := startServer(t, 0.1)
	start := time.Now()
	resp := post(t, context.Background(), url, streamBody, map[string]string{
		"X-Mock-Input-Tokens":  "1000",
		"X-Mock-Output-Tokens": "10",
	})
	defer resp.Body.Close()

	sc := bufio.NewScanner(resp.Body)
	var ttft time.Duration
	for sc.Scan() {
		if strings.Contains(sc.Text(), `"content"`) {
			ttft = time.Since(start)
			break
		}
	}
	for sc.Scan() { // drain the rest
	}
	total := time.Since(start)

	cfg := DefaultConfig()
	cfg.TimeScale = 0.1
	wantTTFT := cfg.TTFT(1000)                        // (11.3 + 335) ms / 10 ≈ 34.6 ms
	wantTotal := wantTTFT + 9*cfg.TokenInterval(1000) // + 9 gaps of 1.14 ms
	if ttft < wantTTFT {
		t.Errorf("first token after %v, want >= %v", ttft, wantTTFT)
	}
	if total < wantTotal {
		t.Errorf("stream took %v, want >= %v", total, wantTotal)
	}
}

func TestLatencyModel(t *testing.T) {
	cfg := DefaultConfig()
	if got, want := cfg.TTFT(1000), 346300*time.Microsecond; got != want {
		t.Errorf("TTFT(1000) = %v, want %v", got, want)
	}
	rate := 87.5 // a variable, so the division happens at run time like in TokenInterval
	if got := cfg.TokenInterval(0); got != time.Duration(float64(time.Second)/rate) {
		t.Errorf("TokenInterval = %v, want 1/87.5 s", got)
	}
	cfg.DecodeRate, cfg.DecodeDropPer1K = 94.8, 6
	if got, want := cfg.TokenInterval(2324), time.Duration(float64(time.Second)/(cfg.DecodeRate-6*2.324)); got != want {
		t.Errorf("TokenInterval(2324) with drop = %v, want %v", got, want)
	}
}

// A client that disconnects mid-stream must stop the handler right away, not after the full
// answer (here 1000 tokens, about 11 s in real time).
func TestClientDisconnect(t *testing.T) {
	cfg := DefaultConfig()
	finished := make(chan struct{})
	h := New(cfg).Handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r)
		close(finished)
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	body := `{"messages":[{"role":"user","content":"hi"}],"stream":true,"max_tokens":1000}`
	resp := post(t, ctx, srv.URL, body, nil)
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if strings.Contains(sc.Text(), `"content"`) {
			break // got the first token
		}
	}
	cancel()
	resp.Body.Close()

	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("handler still running 2 s after the client disconnected")
	}
}

func TestHealthz(t *testing.T) {
	url := startServer(t, 0)
	resp, err := http.Get(url + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}
