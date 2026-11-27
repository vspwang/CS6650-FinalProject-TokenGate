// Package estimate guesses the number of input tokens in a chat request before it is sent.
// The gateway reserves input_est + max_tokens, and the mock worker uses the same estimate
// when the load generator does not send X-Mock-Input-Tokens.
package estimate

import (
	"encoding/json"
	"unicode/utf8"
)

// Message is the part of an OpenAI chat message we need. Content stays raw because the API
// allows either a string or an array of parts like [{"type":"text","text":"..."}].
type Message struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

// Estimator returns an estimated input token count for a list of chat messages.
type Estimator interface {
	InputTokens(messages []Message) int64
}

// CharsPerToken estimates tokens as ceil(characters / 4) over all message text.
//
// TODO(team): exact tokenization is an open decision. This ignores the chat template, so it
// underestimates: in the Ollama benchmark a prompt sized for ~50 tokens counted 74.
type CharsPerToken struct{}

func (CharsPerToken) InputTokens(messages []Message) int64 {
	chars := 0
	for _, m := range messages {
		chars += utf8.RuneCountInString(Text(m.Content))
	}
	return int64((chars + 3) / 4) // ceiling division
}

// Text returns the text of a message content: the string itself, or the "text" fields of an
// array of parts joined together. Anything else counts as empty.
func Text(content json.RawMessage) string {
	var s string
	if json.Unmarshal(content, &s) == nil {
		return s
	}
	var parts []struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(content, &parts) != nil {
		return ""
	}
	out := ""
	for _, p := range parts {
		out += p.Text
	}
	return out
}
