package estimate

import (
	"encoding/json"
	"testing"
)

func TestCharsPerToken(t *testing.T) {
	msgs := []Message{
		{Role: "system", Content: json.RawMessage(`"abcd"`)},                         // 4 chars
		{Role: "user", Content: json.RawMessage(`[{"type":"text","text":"efghi"}]`)}, // 5 chars
		{Role: "user", Content: json.RawMessage(`null`)},                             // 0 chars
	}
	if got := (CharsPerToken{}).InputTokens(msgs); got != 3 { // ceil(9/4)
		t.Fatalf("InputTokens = %d, want 3", got)
	}
	if got := (CharsPerToken{}).InputTokens(nil); got != 0 {
		t.Fatalf("InputTokens(nil) = %d, want 0", got)
	}
}
