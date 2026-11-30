// Package trace reads the public BurstGPT trace, assigns each request to a
// tenant, and reads and writes the replay file the load generator plays back.
//
// See loadgen/README.md for how the replay file is produced.
package trace

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// burstGPTHeader is the header row of the BurstGPT CSV files (v1.1 and v2.0).
var burstGPTHeader = []string{"Timestamp", "Model", "Request tokens", "Response tokens", "Total tokens", "Log Type"}

// Record is one row of the BurstGPT trace.
type Record struct {
	// Timestamp is seconds since the start of the trace.
	Timestamp float64
	// Model is the model name, e.g. "ChatGPT" or "GPT-4".
	Model string
	// Input is the request (prompt) token count.
	Input int64
	// Output is the response token count. 0 marks a failed request.
	Output int64
	// LogType is "Conversation log" or "API log".
	LogType string
}

// Failed reports whether the request failed (the trace records 0 response tokens).
func (r Record) Failed() bool { return r.Output == 0 }

// ParseBurstGPT reads a BurstGPT CSV from r and calls fn for each row in
// file order. It checks the header and stops at the first malformed row,
// returning an error that names its line. An error from fn stops parsing and
// is returned as is.
func ParseBurstGPT(r io.Reader, fn func(Record) error) error {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = len(burstGPTHeader)
	cr.ReuseRecord = true

	header, err := cr.Read()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("burstgpt: empty file")
		}
		return fmt.Errorf("burstgpt: reading header: %w", err)
	}
	for i, want := range burstGPTHeader {
		if header[i] != want {
			return fmt.Errorf("burstgpt: header column %d is %q, want %q", i+1, header[i], want)
		}
	}

	for {
		row, err := cr.Read()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("burstgpt: %w", err)
		}
		line, _ := cr.FieldPos(0)
		rec, err := parseRow(row)
		if err != nil {
			return fmt.Errorf("burstgpt: line %d: %w", line, err)
		}
		if err := fn(rec); err != nil {
			return err
		}
	}
}

func parseRow(row []string) (Record, error) {
	ts, err := strconv.ParseFloat(row[0], 64)
	if err != nil || ts < 0 {
		return Record{}, fmt.Errorf("bad timestamp %q", row[0])
	}
	in, err := strconv.ParseInt(row[2], 10, 64)
	if err != nil || in < 0 {
		return Record{}, fmt.Errorf("bad request tokens %q", row[2])
	}
	out, err := strconv.ParseInt(row[3], 10, 64)
	if err != nil || out < 0 {
		return Record{}, fmt.Errorf("bad response tokens %q", row[3])
	}
	return Record{Timestamp: ts, Model: row[1], Input: in, Output: out, LogType: row[5]}, nil
}
