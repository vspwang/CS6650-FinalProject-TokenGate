package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/metrics"
)

// usage is the token count a worker reports at the end of a response.
type usage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
}

// outcome is what the gateway learned while forwarding one request.
type outcome struct {
	ttft         time.Duration // arrival to first content chunk; 0 if none was sent
	usage        *usage        // nil if the worker's usage never arrived
	chunks       int64         // content chunks streamed, for the estimate when usage is missing
	workerFailed bool          // the worker, not the client, ended the request badly
}

// forward sends the rewritten body to the next worker and copies the answer to the client.
func (g *Gateway) forward(w http.ResponseWriter, r *http.Request, body []byte, stream bool, start time.Time) outcome {
	metrics.InflightRequests.Inc()
	defer metrics.InflightRequests.Dec()

	// The worker request ends when the client hangs up (r's context) or after RequestTimeout.
	ctx, cancel := context.WithTimeout(r.Context(), g.opt.RequestTimeout)
	defer cancel()
	up, err := http.NewRequestWithContext(ctx, http.MethodPost, g.pickWorker()+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		writeError(w, http.StatusBadGateway, "worker_error", "bad worker URL")
		return outcome{workerFailed: true}
	}
	up.Header.Set("Content-Type", "application/json")
	for k, v := range r.Header { // the load generator's X-Mock-* hints go to the mock worker
		if strings.HasPrefix(k, "X-Mock-") {
			up.Header[k] = v
		}
	}

	resp, err := g.client.Do(up)
	if err != nil {
		if r.Context().Err() != nil {
			return outcome{} // the client left before the worker answered
		}
		writeError(w, http.StatusBadGateway, "worker_error", "worker unreachable")
		return outcome{workerFailed: true}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Pass the worker's own error through so the client sees why.
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
		return outcome{workerFailed: true}
	}
	if stream && strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		return proxyStream(w, r, resp.Body, start)
	}
	return proxyBody(w, resp, start)
}

// streamChunk is the part of an SSE chunk the gateway reads.
type streamChunk struct {
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *usage `json:"usage"`
}

// proxyStream copies an SSE stream line by line, flushing after each event so the client
// gets every token as soon as the worker sends it. Lines are forwarded byte for byte; the
// gateway only peeks at them for the first token, the content chunk count and usage.
func proxyStream(w http.ResponseWriter, r *http.Request, body io.Reader, start time.Time) outcome {
	var out outcome
	flusher, _ := w.(http.Flusher) // net/http's ResponseWriter always is one
	flush := func() {
		if flusher != nil {
			flusher.Flush()
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flush()

	done := false // saw data: [DONE]
	br := bufio.NewReader(body)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			done = inspect(line, &out, start) || done
			if _, werr := w.Write(line); werr != nil {
				break // client gone
			}
			if len(bytes.TrimSpace(line)) == 0 {
				flush() // a blank line ends an SSE event
			}
		}
		if err != nil {
			break // io.EOF, or the read failed because the client hung up
		}
	}
	flush()
	// A stream that stops before [DONE] while the client is still there was cut by the worker.
	out.workerFailed = !done && r.Context().Err() == nil
	return out
}

// inspect looks at one SSE line and updates out. It returns true for data: [DONE].
func inspect(line []byte, out *outcome, start time.Time) bool {
	data, ok := bytes.CutPrefix(bytes.TrimSpace(line), []byte("data:"))
	if !ok {
		return false
	}
	data = bytes.TrimSpace(data)
	if string(data) == "[DONE]" {
		return true
	}
	var c streamChunk
	if json.Unmarshal(data, &c) != nil {
		return false // not ours to judge; pass it on
	}
	if c.Usage != nil {
		out.usage = c.Usage
	}
	for _, ch := range c.Choices {
		if ch.Delta.Content == "" {
			continue
		}
		out.chunks++
		if out.ttft == 0 {
			out.ttft = time.Since(start)
		}
	}
	return false
}

// proxyBody handles a non-streaming answer: read it whole, take usage, pass it on.
func proxyBody(w http.ResponseWriter, resp *http.Response, start time.Time) outcome {
	b, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		writeError(w, http.StatusBadGateway, "worker_error", "worker response cut off")
		return outcome{workerFailed: true}
	}
	out := outcome{ttft: time.Since(start)} // the whole answer arrives at once
	var parsed struct {
		Usage *usage `json:"usage"`
	}
	if json.Unmarshal(b, &parsed) == nil {
		out.usage = parsed.Usage
	}
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(http.StatusOK)
	w.Write(b)
	return out
}
