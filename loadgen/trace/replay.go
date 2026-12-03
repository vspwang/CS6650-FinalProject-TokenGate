package trace

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// replayHeader is the header row of a replay file.
var replayHeader = []string{"timestamp_s", "tenant", "input_tokens", "output_tokens"}

// Entry is one request in a replay file.
type Entry struct {
	// TimestampS is when to send the request, in seconds from the start of the replay.
	TimestampS float64
	// Tenant is the X-Tenant-ID to send.
	Tenant string
	// InputTokens is the prompt size in tokens.
	InputTokens int64
	// OutputTokens is how many tokens the (mock) worker should generate.
	OutputTokens int64
}

// ReplayWriter writes a replay file one entry at a time.
type ReplayWriter struct {
	w   *csv.Writer
	buf []string
}

// NewReplayWriter writes the header to w and returns a writer for entries.
// Call Flush when done.
func NewReplayWriter(w io.Writer) (*ReplayWriter, error) {
	cw := csv.NewWriter(w)
	if err := cw.Write(replayHeader); err != nil {
		return nil, err
	}
	return &ReplayWriter{w: cw, buf: make([]string, len(replayHeader))}, nil
}

// Write appends one entry.
func (rw *ReplayWriter) Write(e Entry) error {
	rw.buf[0] = strconv.FormatFloat(e.TimestampS, 'f', -1, 64)
	rw.buf[1] = e.Tenant
	rw.buf[2] = strconv.FormatInt(e.InputTokens, 10)
	rw.buf[3] = strconv.FormatInt(e.OutputTokens, 10)
	return rw.w.Write(rw.buf)
}

// Flush writes any buffered data and returns the first write error, if any.
func (rw *ReplayWriter) Flush() error {
	rw.w.Flush()
	return rw.w.Error()
}

// WriteReplay writes a whole replay file.
func WriteReplay(w io.Writer, entries []Entry) error {
	rw, err := NewReplayWriter(w)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := rw.Write(e); err != nil {
			return err
		}
	}
	return rw.Flush()
}

// ReadReplay reads a replay file written by WriteReplay.
func ReadReplay(r io.Reader) ([]Entry, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = len(replayHeader)
	cr.ReuseRecord = true

	header, err := cr.Read()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("replay: empty file")
		}
		return nil, fmt.Errorf("replay: reading header: %w", err)
	}
	for i, want := range replayHeader {
		if header[i] != want {
			return nil, fmt.Errorf("replay: header column %d is %q, want %q", i+1, header[i], want)
		}
	}

	var out []Entry
	for {
		row, err := cr.Read()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("replay: %w", err)
		}
		line, _ := cr.FieldPos(0)
		ts, err1 := strconv.ParseFloat(row[0], 64)
		in, err2 := strconv.ParseInt(row[2], 10, 64)
		outTok, err3 := strconv.ParseInt(row[3], 10, 64)
		if err1 != nil || err2 != nil || err3 != nil || row[1] == "" || ts < 0 || in < 0 || outTok < 0 {
			return nil, fmt.Errorf("replay: line %d: malformed row %q", line, row)
		}
		out = append(out, Entry{TimestampS: ts, Tenant: row[1], InputTokens: in, OutputTokens: outTok})
	}
}
