package gateway

import (
	"encoding/json"
	"io"
	"sync"
)

// LogEntry is one line of the per-request log. The overshoot analysis merges these files
// from every gateway, so the field names are a SHARED CONTRACT, documented in docs/api.md.
// Times are Unix nanoseconds so lines from different nodes sort together.
type LogEntry struct {
	NodeID          string  `json:"node_id"`
	RequestID       string  `json:"request_id"`
	Tenant          string  `json:"tenant"`   // tenant ID, or metrics.UnknownTenant
	AdmitTS         int64   `json:"admit_ts"` // when the request arrived
	EndTS           int64   `json:"end_ts"`   // when the response or rejection was sent
	InputEst        int64   `json:"input_est"`
	MaxTokens       int64   `json:"max_tokens"` // the value forwarded to the worker
	Reserved        int64   `json:"reserved"`   // 0 if nothing was reserved
	Result          string  `json:"result"`     // same values as the metrics result label
	ActualInput     int64   `json:"actual_input"`
	ActualOutput    int64   `json:"actual_output"`
	TTFTMS          float64 `json:"ttft_ms"`
	TotalMS         float64 `json:"total_ms"`
	ReconcileSource string  `json:"reconcile_source"` // "usage", "estimate", or "" if not reconciled
}

// Values of LogEntry.Result and of the tokengate_requests_total result label (docs/metrics.md).
const (
	resultAdmitted       = "admitted"
	resultRejectedQuota  = "rejected_quota"
	resultUnknownTenant  = "unknown_tenant"
	resultBadRequest     = "bad_request"
	resultWorkerError    = "worker_error"
	resultLimiterError   = "rejected_limiter_error"
	resultAdmittedFailOp = "admitted_fail_open"
)

// LogWriter appends LogEntry values as JSON lines. It is safe for concurrent use.
type LogWriter struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func NewLogWriter(w io.Writer) *LogWriter {
	return &LogWriter{enc: json.NewEncoder(w)}
}

// Write appends one line. A nil LogWriter discards it, so logging can be turned off.
func (l *LogWriter) Write(e LogEntry) error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.enc.Encode(e) // Encode adds the newline
}
