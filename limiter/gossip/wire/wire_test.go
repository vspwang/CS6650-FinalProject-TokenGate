package wire

import (
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
)

func worstCase() []Msg {
	from := strings.Repeat("<", MaxNodeIDBytes)
	tenant := strings.Repeat("<", MaxTenantIDBytes)
	return []Msg{
		{Ty: TakeReq, From: from, Ep: math.MaxUint64, T: tenant, Seq: math.MaxUint64, N: math.MaxInt64},
		{Ty: TakeResp, From: from, Ep: math.MaxUint64, T: tenant, Re: math.MaxUint64, ReEp: math.MaxUint64, OK: true, N: math.MaxInt64, Lvl: math.MinInt64},
		{Ty: Settle, From: from, Ep: math.MaxUint64, T: tenant, Seq: math.MaxUint64, ToEp: math.MaxUint64, D: math.MinInt64},
		{Ty: LoanReq, From: from, Ep: math.MaxUint64, T: tenant, Seq: math.MaxUint64, A: math.MaxInt64, TTL: math.MaxInt64},
		{Ty: LoanGrant, From: from, Ep: math.MaxUint64, T: tenant, Re: math.MaxUint64, ReEp: math.MaxUint64, OK: true, Loan: math.MaxUint64, A: math.MaxInt64, TTL: math.MaxInt64},
		{Ty: LoanReturn, From: from, Ep: math.MaxUint64, T: tenant, ToEp: math.MaxUint64, Loan: math.MaxUint64, R: math.MaxInt64},
	}
}

func TestEveryTypeFitsTheBudgetAndRoundTrips(t *testing.T) {
	for _, m := range worstCase() {
		b, err := Encode(m)
		if err != nil {
			t.Fatalf("%s: %v", m.Ty, err)
		}
		t.Logf("RESULT wire_size type=%s worst_case_bytes=%d budget=%d", m.Ty, len(b), MaxBytes)
		got, err := Decode(b)
		if err != nil {
			t.Fatalf("%s: decode: %v", m.Ty, err)
		}
		m.V = Version
		if !reflect.DeepEqual(got, m) {
			t.Fatalf("%s: round trip changed the message\n got %+v\nwant %+v", m.Ty, got, m)
		}
	}
}

func TestZeroValuedFieldsRoundTrip(t *testing.T) {
	m := Msg{Ty: TakeResp, From: "gw-1", T: "t", Re: 1}
	b, err := Encode(m)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil || got.OK || got.N != 0 || got.Lvl != 0 || got.Ep != 0 {
		t.Fatalf("deny with zero level: %+v, %v (encoded %s)", got, err, b)
	}
}

func TestBadMessagesAreRejected(t *testing.T) {
	ok := Msg{V: Version, Ty: TakeReq, From: "gw-1", T: "t", Seq: 1, N: 5}
	cases := map[string][]byte{
		"not json":         []byte("{"),
		"too big":          []byte(`{"v":1,"pad":"` + strings.Repeat("x", MaxBytes) + `"}`),
		"wrong version":    []byte(`{"v":2,"ty":"take_req","from":"gw-1","t":"t","seq":1,"n":5}`),
		"unknown type":     []byte(`{"v":1,"ty":"gossip","from":"gw-1","t":"t","seq":1,"n":5}`),
		"no sender":        []byte(`{"v":1,"ty":"take_req","t":"t","seq":1,"n":5}`),
		"long sender":      []byte(`{"v":1,"ty":"take_req","from":"` + strings.Repeat("n", 33) + `","t":"t","seq":1,"n":5}`),
		"no tenant":        []byte(`{"v":1,"ty":"take_req","from":"gw-1","seq":1,"n":5}`),
		"take no seq":      []byte(`{"v":1,"ty":"take_req","from":"gw-1","t":"t","n":5}`),
		"take negative":    []byte(`{"v":1,"ty":"take_req","from":"gw-1","t":"t","seq":1,"n":-5}`),
		"grant of zero":    []byte(`{"v":1,"ty":"take_resp","from":"gw-1","t":"t","re":1,"ok":true}`),
		"deny with n":      []byte(`{"v":1,"ty":"take_resp","from":"gw-1","t":"t","re":1,"n":5}`),
		"resp no re":       []byte(`{"v":1,"ty":"take_resp","from":"gw-1","t":"t","ok":true,"n":5}`),
		"settle zero":      []byte(`{"v":1,"ty":"settle","from":"gw-1","t":"t","seq":1}`),
		"seq overflows":    []byte(`{"v":1,"ty":"take_req","from":"gw-1","t":"t","seq":18446744073709551616,"n":5}`),
		"loan no ttl":      []byte(`{"v":1,"ty":"loan_req","from":"gw-1","t":"t","seq":1,"a":5}`),
		"loan grant half":  []byte(`{"v":1,"ty":"loan_grant","from":"gw-1","t":"t","re":1,"ok":true,"a":5,"ttl_ms":5}`),
		"loan deny with a": []byte(`{"v":1,"ty":"loan_grant","from":"gw-1","t":"t","re":1,"a":5}`),
		"return no loan":   []byte(`{"v":1,"ty":"loan_return","from":"gw-1","t":"t","r":5}`),
		"return negative":  []byte(`{"v":1,"ty":"loan_return","from":"gw-1","t":"t","loan":1,"r":-5}`),
		"string for int":   []byte(`{"v":1,"ty":"take_req","from":"gw-1","t":"t","seq":"1","n":5}`),
	}
	for name, b := range cases {
		if _, err := Decode(b); !errors.Is(err, ErrBadMessage) {
			t.Errorf("%s: want ErrBadMessage, got %v", name, err)
		}
	}
	if _, err := Encode(Msg{Ty: Settle, From: "gw-1", T: "t", Seq: 1}); !errors.Is(err, ErrBadMessage) {
		t.Errorf("encode of an invalid settle: %v", err)
	}
	if b, err := Encode(ok); err != nil {
		t.Fatal(err)
	} else if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
}
