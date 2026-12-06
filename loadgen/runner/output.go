package runner

import (
	"encoding/csv"
	"fmt"
	"io"
	"slices"
	"strconv"
	"text/tabwriter"
	"time"
)

// CSVHeader is the header row of a results file. Times are Unix nanoseconds, like the gateway's
// per-request log (docs/api.md), so the two can be joined on request_id and sorted together.
var CSVHeader = []string{
	"seq", "tenant", "sched_ts", "send_ts", "end_ts", "lag_ms",
	"status", "outcome", "request_id",
	"input_tokens", "output_tokens", "max_tokens", "prompt_tokens", "completion_tokens",
	"ttft_ms", "total_ms", "error",
}

// CSVWriter writes Results one row at a time.
type CSVWriter struct {
	w   *csv.Writer
	buf []string
}

// NewCSVWriter writes the header to w. Call Flush when done.
func NewCSVWriter(w io.Writer) (*CSVWriter, error) {
	cw := csv.NewWriter(w)
	if err := cw.Write(CSVHeader); err != nil {
		return nil, err
	}
	return &CSVWriter{w: cw, buf: make([]string, len(CSVHeader))}, nil
}

func (cw *CSVWriter) Write(r Result) error {
	b := cw.buf
	b[0] = strconv.Itoa(r.Seq)
	b[1] = r.Tenant
	b[2] = unixNano(r.SchedTS)
	b[3] = unixNano(r.SendTS)
	b[4] = unixNano(r.EndTS)
	b[5] = ms(r.Lag())
	b[6] = strconv.Itoa(r.Status)
	b[7] = r.Outcome
	b[8] = r.RequestID
	b[9] = strconv.FormatInt(r.InputTokens, 10)
	b[10] = strconv.FormatInt(r.OutputTokens, 10)
	b[11] = strconv.FormatInt(r.MaxTokens, 10)
	b[12] = strconv.FormatInt(r.PromptTokens, 10)
	b[13] = strconv.FormatInt(r.CompletionTokens, 10)
	b[14] = ms(r.TTFT)
	b[15] = ms(r.Total)
	b[16] = r.Err
	return cw.w.Write(b)
}

// Flush writes buffered rows and returns the first write error, if any.
func (cw *CSVWriter) Flush() error {
	cw.w.Flush()
	return cw.w.Error()
}

func unixNano(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return strconv.FormatInt(t.UnixNano(), 10)
}

func ms(d time.Duration) string {
	return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 3, 64)
}

// Summary aggregates Results for the end-of-run report.
type Summary struct {
	counts map[string]map[string]int // tenant -> outcome -> n
	ttft   []time.Duration           // ok requests with a first token
	total  []time.Duration           // ok requests
	lag    []time.Duration           // every request that was sent
	first  time.Time
	last   time.Time
}

func NewSummary() *Summary {
	return &Summary{counts: map[string]map[string]int{}}
}

func (s *Summary) Add(r Result) {
	m := s.counts[r.Tenant]
	if m == nil {
		m = map[string]int{}
		s.counts[r.Tenant] = m
	}
	m[r.Outcome]++
	if !r.SendTS.IsZero() {
		s.lag = append(s.lag, r.Lag())
	}
	if r.Outcome == OutcomeOK {
		s.total = append(s.total, r.Total)
		if r.TTFT > 0 {
			s.ttft = append(s.ttft, r.TTFT)
		}
	}
	if s.first.IsZero() || r.SchedTS.Before(s.first) {
		s.first = r.SchedTS
	}
	if r.EndTS.After(s.last) {
		s.last = r.EndTS
	}
}

// Count returns how many results for tenant had outcome. An empty tenant counts all tenants.
func (s *Summary) Count(tenant, outcome string) int {
	n := 0
	for t, m := range s.counts {
		if tenant == "" || t == tenant {
			n += m[outcome]
		}
	}
	return n
}

// MaxLag is the worst scheduling lag of the run.
func (s *Summary) MaxLag() time.Duration {
	if len(s.lag) == 0 {
		return 0
	}
	return slices.Max(s.lag)
}

var summaryOutcomes = []string{
	OutcomeOK, OutcomeRejected, OutcomeHTTPError, OutcomeStreamIncomplete,
	OutcomeTransportError, OutcomeTimeout, OutcomeCanceled, OutcomeClientDropped,
}

// Print writes the report: outcomes per tenant, then latency and scheduling lag percentiles.
func (s *Summary) Print(w io.Writer) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprint(tw, "tenant\t")
	for _, o := range summaryOutcomes {
		fmt.Fprintf(tw, "%s\t", o)
	}
	fmt.Fprint(tw, "total\t\n")
	tenants := make([]string, 0, len(s.counts))
	for t := range s.counts {
		tenants = append(tenants, t)
	}
	slices.Sort(tenants)
	row := func(name, tenant string) {
		fmt.Fprintf(tw, "%s\t", name)
		sum := 0
		for _, o := range summaryOutcomes {
			n := s.Count(tenant, o)
			sum += n
			fmt.Fprintf(tw, "%d\t", n)
		}
		fmt.Fprintf(tw, "%d\t\n", sum)
	}
	for _, t := range tenants {
		row(t, t)
	}
	row("all", "")
	tw.Flush()

	fmt.Fprintf(w, "\nwall time %s\n", s.last.Sub(s.first).Round(time.Millisecond))
	pct := func(name string, ds []time.Duration) {
		if len(ds) == 0 {
			fmt.Fprintf(w, "%-10s n=0\n", name)
			return
		}
		ds = slices.Clone(ds)
		slices.Sort(ds)
		fmt.Fprintf(w, "%-10s n=%d  p50=%s  p95=%s  p99=%s  max=%s\n", name, len(ds),
			ms(quantile(ds, 0.50)), ms(quantile(ds, 0.95)), ms(quantile(ds, 0.99)), ms(ds[len(ds)-1]))
	}
	fmt.Fprintln(w, "ms; ttft and total over ok requests, send lag over every request sent:")
	pct("ttft", s.ttft)
	pct("total", s.total)
	pct("send lag", s.lag)
}

// quantile returns the q-th quantile of sorted ds (nearest rank).
func quantile(ds []time.Duration, q float64) time.Duration {
	i := int(q*float64(len(ds))+0.5) - 1
	return ds[min(max(i, 0), len(ds)-1)]
}
