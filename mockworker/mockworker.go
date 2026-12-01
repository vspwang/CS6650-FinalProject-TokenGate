// Package mockworker is a fake LLM worker that speaks the same /v1/chat/completions API as
// Ollama (see docs/api.md). It doesn't run a model: it waits as long as a real model would,
// then streams filler words, one token per chunk.
//
// The timing comes from benchmarking Qwen2.5-0.5B on Ollama (experiments/preliminary/ollama_bench):
// the first token arrives after 11.3 ms + 0.335 ms per input token, then one token every
// 1/87.5 s.
package mockworker

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/estimate"
)

// Config controls the latency model.
type Config struct {
	TTFTBase     time.Duration // fixed part of time to first token
	TTFTPerToken time.Duration // extra time to first token per input token (prefill)
	DecodeRate   float64       // output tokens per second

	// DecodeDropPer1K lowers the decode rate by this many tokens/s per 1,000 input tokens, to
	// model generation getting slower with longer context. 0 turns it off. The benchmark saw
	// about 94.4 tok/s at 74 input tokens and 80.9 at 2,324, so DecodeRate 94.8 with a drop of
	// 6 reproduces it.
	DecodeDropPer1K float64

	// TimeScale multiplies every delay: 1 is real time, 0.1 runs ten times faster, 0 doesn't sleep.
	TimeScale float64

	// DefaultMaxTokens is used when a request has no max_tokens. 1024 matches config's default.
	DefaultMaxTokens int64

	Estimator estimate.Estimator // input tokens when X-Mock-Input-Tokens is missing
}

// DefaultConfig returns the parameters from the Ollama benchmark, in real time.
func DefaultConfig() Config {
	return Config{
		TTFTBase:         11300 * time.Microsecond,
		TTFTPerToken:     335 * time.Microsecond,
		DecodeRate:       87.5,
		TimeScale:        1,
		DefaultMaxTokens: 1024,
		Estimator:        estimate.CharsPerToken{},
	}
}

// TTFT is how long the worker waits before the first token of a prompt with this many tokens.
func (c Config) TTFT(inputTokens int64) time.Duration {
	d := c.TTFTBase + time.Duration(inputTokens)*c.TTFTPerToken
	return time.Duration(float64(d) * c.TimeScale)
}

// TokenInterval is the time between two output tokens.
func (c Config) TokenInterval(inputTokens int64) time.Duration {
	rate := c.DecodeRate - c.DecodeDropPer1K*float64(inputTokens)/1000
	rate = max(rate, 1) // never stall completely, however long the prompt
	return time.Duration(float64(time.Second) / rate * c.TimeScale)
}

// Server handles the worker's HTTP endpoints.
type Server struct {
	cfg    Config
	nextID atomic.Uint64
}

func New(cfg Config) *Server {
	return &Server{cfg: cfg}
}

// Handler returns the routes: the chat endpoint and a health check.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", s.chat)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok\n"))
	})
	return mux
}

// chatRequest is the part of the request body the mock reads. Everything else is ignored.
type chatRequest struct {
	Model               string             `json:"model"`
	Messages            []estimate.Message `json:"messages"`
	Stream              bool               `json:"stream"`
	MaxTokens           *int64             `json:"max_tokens"`
	MaxCompletionTokens *int64             `json:"max_completion_tokens"`
	StreamOptions       *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

// job is one request after parsing: what to generate and how long to take.
type job struct {
	id, model     string
	created       int64
	input, output int64
	maxTokens     int64
	ttft, step    time.Duration
	includeUsage  bool
}

func (s *Server) chat(w http.ResponseWriter, r *http.Request) {
	var req chatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	j, err := s.plan(r, &req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Stream {
		s.stream(w, r, j)
	} else {
		s.complete(w, r, j)
	}
}

// plan works out the token counts and delays for a request.
func (s *Server) plan(r *http.Request, req *chatRequest) (job, error) {
	maxTokens := s.cfg.DefaultMaxTokens
	switch {
	case req.MaxTokens != nil:
		maxTokens = *req.MaxTokens
	case req.MaxCompletionTokens != nil:
		maxTokens = *req.MaxCompletionTokens
	}
	if maxTokens <= 0 {
		return job{}, fmt.Errorf("max_tokens must be > 0, got %d", maxTokens)
	}

	input, err := headerInt(r, "X-Mock-Input-Tokens")
	if err != nil {
		return job{}, err
	}
	if input < 0 {
		input = s.cfg.Estimator.InputTokens(req.Messages)
	}

	output, err := headerInt(r, "X-Mock-Output-Tokens")
	if err != nil {
		return job{}, err
	}
	if output < 0 || output > maxTokens {
		output = maxTokens // no header: generate up to the limit, like a model that never stops early
	}

	model := req.Model
	if model == "" {
		model = "mock"
	}
	return job{
		id:           fmt.Sprintf("chatcmpl-mock-%d", s.nextID.Add(1)),
		model:        model,
		created:      time.Now().Unix(),
		input:        input,
		output:       output,
		maxTokens:    maxTokens,
		ttft:         s.cfg.TTFT(input),
		step:         s.cfg.TokenInterval(input),
		includeUsage: req.StreamOptions != nil && req.StreamOptions.IncludeUsage,
	}, nil
}

// headerInt reads a non-negative integer header. It returns -1 if the header is absent.
func headerInt(r *http.Request, name string) (int64, error) {
	v := r.Header.Get(name)
	if v == "" {
		return -1, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer, got %q", name, v)
	}
	return n, nil
}

// finishReason is "length" if the output was cut off by max_tokens, "stop" otherwise.
func (j job) finishReason() string {
	if j.output == j.maxTokens {
		return "length"
	}
	return "stop"
}

func (j job) usage() *usage {
	return &usage{PromptTokens: j.input, CompletionTokens: j.output, TotalTokens: j.input + j.output}
}

// stream sends the response as SSE. Token i goes out at start + ttft + i*step, measured from
// the start of the request, so small delays in writing don't add up over a long answer.
func (s *Server) stream(w http.ResponseWriter, r *http.Request, j job) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming not supported")
		return
	}
	start := time.Now()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flusher.Flush() // send headers now; the client is waiting on them before the first token

	send := func(c chunk) bool {
		b, _ := json.Marshal(c) // our own structs, can't fail
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return false // client is gone
		}
		flusher.Flush()
		return true
	}
	base := chunk{ID: j.id, Object: "chat.completion.chunk", Created: j.created, Model: j.model}

	for i := range j.output {
		if !sleepUntil(r, start.Add(j.ttft+time.Duration(i)*j.step)) {
			return
		}
		c := base
		d := delta{Content: word(i)}
		if i == 0 {
			d.Role = "assistant"
		}
		c.Choices = []chunkChoice{{Delta: d}}
		if !send(c) {
			return
		}
	}
	if j.output == 0 && !sleepUntil(r, start.Add(j.ttft)) {
		return
	}

	reason := j.finishReason()
	c := base
	c.Choices = []chunkChoice{{FinishReason: &reason}}
	if !send(c) {
		return
	}
	if j.includeUsage {
		c := base
		c.Choices = []chunkChoice{} // must encode as [], not null
		c.Usage = j.usage()
		if !send(c) {
			return
		}
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()
}

// complete waits for the whole answer and returns it as one JSON object.
func (s *Server) complete(w http.ResponseWriter, r *http.Request, j job) {
	total := j.ttft + time.Duration(max(j.output-1, 0))*j.step
	if !sleepUntil(r, time.Now().Add(total)) {
		return
	}
	text := ""
	for i := range j.output {
		text += word(i)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(completion{
		ID: j.id, Object: "chat.completion", Created: j.created, Model: j.model,
		Choices: []completionChoice{{
			Message:      message{Role: "assistant", Content: text},
			FinishReason: j.finishReason(),
		}},
		Usage: j.usage(),
	})
}

// sleepUntil waits until t, or returns false early if the client disconnects.
func sleepUntil(r *http.Request, t time.Time) bool {
	d := time.Until(t)
	if d <= 0 {
		return r.Context().Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-r.Context().Done():
		return false
	}
}

var words = []string{"lorem", "ipsum", "dolor", "sit", "amet", "consectetur", "adipiscing", "elit"}

// word is the text of output token i: filler words separated by spaces.
func word(i int64) string {
	w := words[i%int64(len(words))]
	if i == 0 {
		return w
	}
	return " " + w
}

func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false) // keep "max_tokens must be > 0" readable instead of >
	enc.Encode(map[string]any{"error": map[string]any{
		"message": msg, "type": "invalid_request_error", "param": nil, "code": nil,
	}})
}

// Response shapes, following OpenAI and Ollama (docs/api.md).

type chunk struct {
	ID      string        `json:"id"`
	Object  string        `json:"object"`
	Created int64         `json:"created"`
	Model   string        `json:"model"`
	Choices []chunkChoice `json:"choices"`
	Usage   *usage        `json:"usage,omitempty"`
}

type chunkChoice struct {
	Index        int     `json:"index"`
	Delta        delta   `json:"delta"`
	FinishReason *string `json:"finish_reason"`
}

type delta struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
}

type usage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	TotalTokens      int64 `json:"total_tokens"`
}

type completion struct {
	ID      string             `json:"id"`
	Object  string             `json:"object"`
	Created int64              `json:"created"`
	Model   string             `json:"model"`
	Choices []completionChoice `json:"choices"`
	Usage   *usage             `json:"usage"`
}

type completionChoice struct {
	Index        int     `json:"index"`
	Message      message `json:"message"`
	FinishReason string  `json:"finish_reason"`
}

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}
