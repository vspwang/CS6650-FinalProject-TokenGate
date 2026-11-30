package wire

import (
	"encoding/json"
	"errors"
	"fmt"
)

const (
	Version          = 1
	MaxBytes         = 1024
	MaxNodeIDBytes   = 32
	MaxTenantIDBytes = 64
)

type Type string

const (
	TakeReq  Type = "take_req"
	TakeResp Type = "take_resp"
	Settle   Type = "settle"

	LoanReq    Type = "loan_req"
	LoanGrant  Type = "loan_grant"
	LoanReturn Type = "loan_return"
)

var ErrBadMessage = errors.New("wire: bad message")

type Msg struct {
	V    int    `json:"v"`
	Ty   Type   `json:"ty"`
	From string `json:"from"`
	Ep   uint64 `json:"ep"`
	T    string `json:"t"`
	Seq  uint64 `json:"seq,omitempty"`
	Re   uint64 `json:"re,omitempty"`
	ReEp uint64 `json:"re_ep,omitempty"`
	ToEp uint64 `json:"to_ep,omitempty"`
	OK   bool   `json:"ok,omitempty"`
	N    int64  `json:"n,omitempty"`
	Lvl  int64  `json:"lvl,omitempty"`
	D    int64  `json:"d,omitempty"`
	Loan uint64 `json:"loan,omitempty"`
	A    int64  `json:"a,omitempty"`
	TTL  int64  `json:"ttl_ms,omitempty"`
	R    int64  `json:"r,omitempty"`
}

func bad(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrBadMessage}, args...)...)
}

func (m Msg) Validate() error {
	if m.V != Version {
		return bad("version %d, want %d", m.V, Version)
	}
	if m.From == "" || len(m.From) > MaxNodeIDBytes {
		return bad("sender ID length %d", len(m.From))
	}
	if m.T == "" || len(m.T) > MaxTenantIDBytes {
		return bad("tenant ID length %d", len(m.T))
	}
	switch m.Ty {
	case TakeReq:
		if m.Seq == 0 || m.N <= 0 {
			return bad("take_req needs seq > 0 and n > 0")
		}
	case TakeResp:
		if m.Re == 0 || m.N < 0 || m.OK != (m.N > 0) {
			return bad("take_resp needs re > 0, and n > 0 exactly when ok")
		}
	case Settle:
		if m.Seq == 0 || m.D == 0 {
			return bad("settle needs seq > 0 and d != 0")
		}
	case LoanReq:
		if m.Seq == 0 || m.A <= 0 || m.TTL <= 0 {
			return bad("loan_req needs seq > 0, a > 0 and ttl_ms > 0")
		}
	case LoanGrant:
		granted := m.Loan > 0 && m.A > 0 && m.TTL > 0
		empty := m.Loan == 0 && m.A == 0 && m.TTL == 0
		if m.Re == 0 || (m.OK && !granted) || (!m.OK && !empty) {
			return bad("loan_grant needs re > 0, and loan, a and ttl_ms > 0 exactly when ok")
		}
	case LoanReturn:
		if m.Loan == 0 || m.R < 0 {
			return bad("loan_return needs loan > 0 and r >= 0")
		}
	default:
		return bad("unknown type %q", m.Ty)
	}
	return nil
}

func Encode(m Msg) ([]byte, error) {
	m.V = Version
	if err := m.Validate(); err != nil {
		return nil, err
	}
	b, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxBytes {
		return nil, bad("%d bytes, budget %d", len(b), MaxBytes)
	}
	return b, nil
}

func Decode(b []byte) (Msg, error) {
	if len(b) > MaxBytes {
		return Msg{}, bad("%d bytes, budget %d", len(b), MaxBytes)
	}
	var m Msg
	if err := json.Unmarshal(b, &m); err != nil {
		return Msg{}, fmt.Errorf("%w: %v", ErrBadMessage, err)
	}
	if err := m.Validate(); err != nil {
		return Msg{}, err
	}
	return m, nil
}
