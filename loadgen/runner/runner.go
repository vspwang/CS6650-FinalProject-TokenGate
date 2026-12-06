// Package runner replays a trace open-loop against a /v1/chat/completions endpoint (the gateway,
// the load balancer, or a worker directly) and reports one Result per request.
//
// Open loop means a request is sent when the trace says, whether or not earlier requests have
// finished. A slow server therefore can't slow the arrivals down, which is what a closed-loop
// generator would do and what would hide overload. Each Result records both when the request was
// due and when it actually went out, so a generator that falls behind shows up in the data.
package runner

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/loadgen/trace"
)

// Outcomes, one per Result.
const (
	OutcomeOK               = "ok"                // 200 and a complete stream ending in [DONE]
	OutcomeRejected         = "rejected_429"      // the limiter said no
	OutcomeHTTPError        = "http_error"        // any other non-200 status
	OutcomeStreamIncomplete = "stream_incomplete" // 200, but the stream ended without [DONE]
	OutcomeTransportError   = "transport_error"   // connection failed or broke
	OutcomeTimeout          = "timeout"           // hit Config.Timeout
	OutcomeCanceled         = "canceled"          // the run was interrupted while the request was in flight
	OutcomeClientDropped    = "client_dropped"    // not sent: Config.MaxInflight was reached
)

// Config controls a replay.
type Config struct {
	// Target is the base URL, e.g. http://localhost:8080. The request goes to Target + Path.
	Target string
	Path   string // default /v1/chat/completions

	// Speed divides every trace timestamp: 1 is real time, 6 sends six times as fast.
	Speed float64

	// SendMaxTokens puts each entry's output_tokens in the body as max_tokens. When false (the
	// default) no max_tokens is sent, so the gateway reserves the tenant's default and has to
	// reconcile, as with a real client that doesn't know how long the answer will be.
	SendMaxTokens bool

	Model string // passed through; the mock ignores it

	// Timeout bounds one request from send to the end of the stream. 0 means no limit.
	Timeout time.Duration

	// MaxInflight caps concurrent requests. A request due while the cap is reached is dropped
	// (OutcomeClientDropped), not delayed, so the replay stays open-loop. 0 means no cap.
	MaxInflight int

	// MaxDuration stops scheduling new requests this long after the start (wall time).
	// Requests already in flight still finish. 0 means replay the whole file.
	MaxDuration time.Duration

	// Limit stops after this many entries. 0 means all of them.
	Limit int

	Client *http.Client // default NewClient()
}

// Result is the outcome of one entry.
type Result struct {
	Seq    int    // index in the replay file
	Tenant string // X-Tenant-ID sent

	SchedTS time.Time // when the trace said to send it
	SendTS  time.Time // when it actually went out (zero for client_dropped)
	EndTS   time.Time // when the response finished or failed

	Status    int    // HTTP status, 0 if none was received
	Outcome   string // one of the Outcome* constants
	RequestID string // X-Request-ID from the gateway, to join with its per-request log

	InputTokens  int64 // from the trace, sent as X-Mock-Input-Tokens
	OutputTokens int64 // from the trace, sent as X-Mock-Output-Tokens
	MaxTokens    int64 // max_tokens sent in the body, 0 if none

	// From the usage chunk, -1 if the stream didn't include one.
	PromptTokens     int64
	CompletionTokens int64

	TTFT  time.Duration // send to first content chunk, 0 if none arrived
	Total time.Duration // send to end

	Err string // error detail for failures, empty on success
}

// Lag is how late the request went out compared to the schedule.
func (r Result) Lag() time.Duration {
	if r.SendTS.IsZero() {
		return 0
	}
	return r.SendTS.Sub(r.SchedTS)
}

// NewClient returns an HTTP client sized for many concurrent streams to one host, so that the
// client's connection pool isn't what limits the load.
func NewClient() *http.Client {
	return &http.Client{Transport: &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        0, // no limit
		MaxIdleConnsPerHost: 4096,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true, // SSE must not be buffered by gzip
		ForceAttemptHTTP2:   false,
	}}
}

// Run replays entries and calls record once per entry that was scheduled. record is called from
// a single goroutine, so it needn't be safe for concurrent use. Run returns once every request it
// sent has finished and been recorded.
//
// Cancelling ctx stops scheduling and aborts requests in flight (recorded as canceled).
func Run(ctx context.Context, cfg Config, entries []trace.Entry, record func(Result)) error {
	if cfg.Speed <= 0 {
		return fmt.Errorf("runner: speed must be > 0, got %v", cfg.Speed)
	}
	if cfg.Target == "" {
		return errors.New("runner: no target")
	}
	if cfg.Path == "" {
		cfg.Path = "/v1/chat/completions"
	}
	if cfg.Client == nil {
		cfg.Client = NewClient()
	}
	if cfg.Limit > 0 && cfg.Limit < len(entries) {
		entries = entries[:cfg.Limit]
	}
	url := strings.TrimRight(cfg.Target, "/") + cfg.Path
	p := newPrompts(entries)

	results := make(chan Result, 1024)
	recorded := make(chan struct{})
	go func() {
		for r := range results {
			record(r)
		}
		close(recorded)
	}()

	var (
		wg       sync.WaitGroup
		inflight atomic.Int64
	)
	start := time.Now()
	timer := time.NewTimer(0)
	<-timer.C

schedule:
	for i, e := range entries {
		offset := time.Duration(e.TimestampS / cfg.Speed * float64(time.Second))
		if cfg.MaxDuration > 0 && offset >= cfg.MaxDuration {
			break
		}
		due := start.Add(offset)
		if d := time.Until(due); d > 0 {
			timer.Reset(d)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				break schedule
			}
		} else if ctx.Err() != nil {
			break
		}

		if cfg.MaxInflight > 0 && inflight.Load() >= int64(cfg.MaxInflight) {
			now := time.Now()
			results <- Result{
				Seq: i, Tenant: e.Tenant, SchedTS: due, EndTS: now, Outcome: OutcomeClientDropped,
				InputTokens: e.InputTokens, OutputTokens: e.OutputTokens,
				PromptTokens: -1, CompletionTokens: -1, Err: "max inflight reached",
			}
			continue
		}
		inflight.Add(1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer inflight.Add(-1)
			results <- send(ctx, cfg, url, p, i, e, due)
		}()
	}

	wg.Wait()
	close(results)
	<-recorded
	return nil
}

// chatRequest is the body sent for each entry.
type chatRequest struct {
	Model         string        `json:"model"`
	Messages      []chatMessage `json:"messages"`
	Stream        bool          `json:"stream"`
	MaxTokens     int64         `json:"max_tokens,omitempty"`
	StreamOptions streamOptions `json:"stream_options"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// prompts hands out filler prompts of exactly 4 ASCII characters per input token, so the
// gateway's characters/4 estimate matches X-Mock-Input-Tokens (docs/api.md) and estimate error
// stays out of the results. All prompts are prefixes of one shared string.
type prompts struct{ text string }

func newPrompts(entries []trace.Entry) prompts {
	var maxIn int64
	for _, e := range entries {
		maxIn = max(maxIn, e.InputTokens)
	}
	return prompts{text: strings.Repeat("lor ", int(maxIn))}
}

func (p prompts) forTokens(n int64) string { return p.text[:4*n] }

func send(ctx context.Context, cfg Config, url string, p prompts, seq int, e trace.Entry, due time.Time) Result {
	r := Result{
		Seq: seq, Tenant: e.Tenant, SchedTS: due,
		InputTokens: e.InputTokens, OutputTokens: e.OutputTokens,
		PromptTokens: -1, CompletionTokens: -1,
	}
	body := chatRequest{
		Model:         cfg.Model,
		Messages:      []chatMessage{{Role: "user", Content: p.forTokens(e.InputTokens)}},
		Stream:        true,
		StreamOptions: streamOptions{IncludeUsage: true},
	}
	if cfg.SendMaxTokens {
		// max_tokens must be > 0; a 0-output entry asks for 1 and the header still says 0.
		body.MaxTokens = max(e.OutputTokens, 1)
		r.MaxTokens = body.MaxTokens
	}
	b, _ := json.Marshal(body) // plain structs, can't fail

	if cfg.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return r.fail(time.Now(), OutcomeTransportError, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("X-Tenant-ID", e.Tenant)
	req.Header.Set("X-Mock-Input-Tokens", fmt.Sprint(e.InputTokens))
	req.Header.Set("X-Mock-Output-Tokens", fmt.Sprint(e.OutputTokens))

	r.SendTS = time.Now()
	resp, err := cfg.Client.Do(req)
	if err != nil {
		return r.fail(time.Now(), classify(ctx, OutcomeTransportError), err)
	}
	defer resp.Body.Close()
	r.Status = resp.StatusCode
	r.RequestID = resp.Header.Get("X-Request-ID")

	if resp.StatusCode != http.StatusOK {
		msg := errorMessage(resp.Body)
		outcome := OutcomeHTTPError
		if resp.StatusCode == http.StatusTooManyRequests {
			outcome = OutcomeRejected
		}
		r.EndTS = time.Now()
		r.Total = r.EndTS.Sub(r.SendTS)
		r.Outcome = outcome
		r.Err = msg
		return r
	}

	done, err := readStream(resp.Body, &r)
	end := time.Now()
	switch {
	case err != nil:
		return r.fail(end, classify(ctx, OutcomeStreamIncomplete), err)
	case !done:
		return r.fail(end, OutcomeStreamIncomplete, errors.New("stream ended without [DONE]"))
	}
	r.EndTS = end
	r.Total = end.Sub(r.SendTS)
	r.Outcome = OutcomeOK
	return r
}

func (r Result) fail(end time.Time, outcome string, err error) Result {
	r.EndTS = end
	if !r.SendTS.IsZero() {
		r.Total = end.Sub(r.SendTS)
	}
	r.Outcome = outcome
	r.Err = err.Error()
	return r
}

// classify turns an error into timeout or canceled when the context explains it.
func classify(ctx context.Context, fallback string) string {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return OutcomeTimeout
	case errors.Is(ctx.Err(), context.Canceled):
		return OutcomeCanceled
	}
	return fallback
}

// streamChunk is the part of an SSE chunk the runner reads.
type streamChunk struct {
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens     int64 `json:"prompt_tokens"`
		CompletionTokens int64 `json:"completion_tokens"`
	} `json:"usage"`
}

// readStream reads an SSE body, filling in TTFT and usage. It reports whether [DONE] arrived.
func readStream(body io.Reader, r *Result) (bool, error) {
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		data, ok := bytes.CutPrefix(line, []byte("data:"))
		if !ok {
			continue // blank separator lines, comments, other SSE fields
		}
		data = bytes.TrimSpace(data)
		if string(data) == "[DONE]" {
			return true, nil
		}
		var c streamChunk
		if json.Unmarshal(data, &c) != nil {
			continue // ignore what we can't parse; [DONE] still decides success
		}
		if r.TTFT == 0 {
			for _, ch := range c.Choices {
				if ch.Delta.Content != "" {
					r.TTFT = time.Since(r.SendTS)
					break
				}
			}
		}
		if c.Usage != nil {
			r.PromptTokens = c.Usage.PromptTokens
			r.CompletionTokens = c.Usage.CompletionTokens
		}
	}
	return false, sc.Err()
}

// errorMessage reads an error body and returns its message, or the start of the body.
func errorMessage(body io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(body, 4096))
	var e struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
		} `json:"error"`
	}
	if json.Unmarshal(b, &e) == nil && e.Error.Message != "" {
		if e.Error.Type != "" {
			return e.Error.Type + ": " + e.Error.Message
		}
		return e.Error.Message
	}
	return strings.TrimSpace(string(b))
}
