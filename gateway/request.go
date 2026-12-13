package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/estimate"
)

const maxBodyBytes = 4 << 20 // 4 MiB; prompts in the trace are at most ~30k tokens

// chatRequest is what the gateway needs to know about a request.
type chatRequest struct {
	stream    bool
	maxTokens int64 // after defaulting and capping
	messages  []estimate.Message
}

// readRequest parses a chat request and returns the body to forward to the worker.
//
// The body is kept as a map of raw JSON values so fields the gateway doesn't know about
// (temperature, model, ...) pass through unchanged. Two things are rewritten (docs/api.md):
//   - max_tokens becomes the value the gateway reserves for: the request's value, or the
//     tenant's max_tokens if missing, and never more than the tenant's max_tokens;
//   - stream_options.include_usage is forced to true on streaming requests, because without
//     it neither OpenAI nor Ollama sends token counts and the gateway couldn't reconcile.
func readRequest(w http.ResponseWriter, r *http.Request, t config.Tenant) ([]byte, chatRequest, error) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		return nil, chatRequest{}, fmt.Errorf("reading body: %w", err)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(raw, &body); err != nil || body == nil {
		return nil, chatRequest{}, errors.New("body must be a JSON object")
	}

	var req chatRequest
	msgs, ok := body["messages"]
	if !ok {
		return nil, chatRequest{}, errors.New("messages is required")
	}
	if err := json.Unmarshal(msgs, &req.messages); err != nil {
		return nil, chatRequest{}, errors.New("messages must be an array of {role, content}")
	}
	if v, ok := body["stream"]; ok {
		if err := json.Unmarshal(v, &req.stream); err != nil {
			return nil, chatRequest{}, errors.New("stream must be true or false")
		}
	}

	// max_completion_tokens, OpenAI's newer name for it, is accepted as a synonym of max_tokens.
	req.maxTokens = t.MaxTokens
	for _, key := range []string{"max_tokens", "max_completion_tokens"} {
		v, ok := body[key]
		if !ok || string(v) == "null" {
			continue
		}
		var n int64
		if err := json.Unmarshal(v, &n); err != nil {
			return nil, chatRequest{}, fmt.Errorf("%s must be an integer", key)
		}
		if n <= 0 {
			return nil, chatRequest{}, fmt.Errorf("%s must be > 0, got %d", key, n)
		}
		req.maxTokens = min(n, t.MaxTokens)
		break // max_tokens wins if both are set
	}
	delete(body, "max_completion_tokens")
	body["max_tokens"] = json.RawMessage(strconv.FormatInt(req.maxTokens, 10))

	if req.stream {
		opts := map[string]json.RawMessage{}
		if v, ok := body["stream_options"]; ok && string(v) != "null" {
			if err := json.Unmarshal(v, &opts); err != nil {
				return nil, chatRequest{}, errors.New("stream_options must be an object")
			}
		}
		opts["include_usage"] = json.RawMessage("true")
		b, _ := json.Marshal(opts) // a map of raw values can't fail
		body["stream_options"] = b
	}

	out, err := json.Marshal(body)
	if err != nil {
		return nil, chatRequest{}, err
	}
	return out, req, nil
}
