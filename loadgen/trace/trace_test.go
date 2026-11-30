package trace

import (
	"bytes"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
)

const sampleTrace = `Timestamp,Model,Request tokens,Response tokens,Total tokens,Log Type
5,ChatGPT,472,18,490,Conversation log
45.5,GPT-4,1087,0,1087,API log
`

func TestParseBurstGPT(t *testing.T) {
	var got []Record
	err := ParseBurstGPT(strings.NewReader(sampleTrace), func(r Record) error {
		got = append(got, r)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []Record{
		{Timestamp: 5, Model: "ChatGPT", Input: 472, Output: 18, LogType: "Conversation log"},
		{Timestamp: 45.5, Model: "GPT-4", Input: 1087, Output: 0, LogType: "API log"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if got[0].Failed() || !got[1].Failed() {
		t.Fatal("Failed() wrong")
	}
}

func TestParseBurstGPTErrors(t *testing.T) {
	cases := map[string]struct{ in, wantErr string }{
		"empty":      {"", "empty file"},
		"bad header": {"ts,Model,Request tokens,Response tokens,Total tokens,Log Type\n", "header column 1"},
		"bad tokens": {"Timestamp,Model,Request tokens,Response tokens,Total tokens,Log Type\n1,ChatGPT,x,1,1,API log\n", "line 2: bad request tokens"},
		"neg ts":     {"Timestamp,Model,Request tokens,Response tokens,Total tokens,Log Type\n-1,ChatGPT,1,1,2,API log\n", "line 2: bad timestamp"},
		"short row":  {"Timestamp,Model,Request tokens,Response tokens,Total tokens,Log Type\n1,ChatGPT,1\n", "wrong number of fields"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := ParseBurstGPT(strings.NewReader(tc.in), func(Record) error { return nil })
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got %v, want error containing %q", err, tc.wantErr)
			}
		})
	}
}

var testTenants = []config.Tenant{
	{ID: "tenant-large", TPM: 60000},
	{ID: "tenant-small", TPM: 2000},
	{ID: "tenant-medium", TPM: 10000},
}

func TestAssignerDeterministic(t *testing.T) {
	a, _ := NewAssigner(testTenants, 7)
	// Same tenants in a different order must give the same picks.
	b, _ := NewAssigner([]config.Tenant{testTenants[2], testTenants[0], testTenants[1]}, 7)
	c, _ := NewAssigner(testTenants, 8)
	same, diff := true, false
	for i := 0; i < 1000; i++ {
		x, y, z := a.Pick(), b.Pick(), c.Pick()
		if x != y {
			same = false
		}
		if x != z {
			diff = true
		}
	}
	if !same {
		t.Fatal("same seed gave different picks")
	}
	if !diff {
		t.Fatal("different seeds gave identical picks")
	}
}

func TestAssignerProportions(t *testing.T) {
	a, err := NewAssigner(testTenants, 42)
	if err != nil {
		t.Fatal(err)
	}
	const n = 100000
	counts := map[string]int{}
	for i := 0; i < n; i++ {
		counts[a.Pick()]++
	}
	for _, tn := range testTenants {
		want := float64(tn.TPM) / 72000
		if w := a.Weight(tn.ID); math.Abs(w-want) > 1e-12 {
			t.Errorf("%s: Weight %v, want %v", tn.ID, w, want)
		}
		got := float64(counts[tn.ID]) / n
		if math.Abs(got-want) > 0.01 {
			t.Errorf("%s: share %.4f, want %.4f ± 0.01", tn.ID, got, want)
		}
	}
}

func TestAssignerErrors(t *testing.T) {
	if _, err := NewAssigner(nil, 1); err == nil {
		t.Fatal("want error for no tenants")
	}
	if _, err := NewAssigner([]config.Tenant{{ID: "x", TPM: 0}}, 1); err == nil {
		t.Fatal("want error for zero tpm")
	}
}

func TestReplayRoundTrip(t *testing.T) {
	in := []Entry{
		{TimestampS: 0, Tenant: "tenant-small", InputTokens: 472, OutputTokens: 18},
		{TimestampS: 40.25, Tenant: "tenant-large", InputTokens: 1087, OutputTokens: 230},
	}
	var buf bytes.Buffer
	if err := WriteReplay(&buf, in); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(buf.String(), "timestamp_s,tenant,input_tokens,output_tokens\n0,tenant-small,472,18\n") {
		t.Fatalf("unexpected output:\n%s", buf.String())
	}
	out, err := ReadReplay(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("got %+v, want %+v", out, in)
	}
}

func TestReadReplayErrors(t *testing.T) {
	for _, in := range []string{
		"",
		"time,tenant,input_tokens,output_tokens\n",
		"timestamp_s,tenant,input_tokens,output_tokens\n1,,2,3\n",
		"timestamp_s,tenant,input_tokens,output_tokens\n1,t,x,3\n",
	} {
		if _, err := ReadReplay(strings.NewReader(in)); err == nil {
			t.Errorf("want error for %q", in)
		}
	}
}
