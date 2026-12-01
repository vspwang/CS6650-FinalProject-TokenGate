// Package none is a limiter that admits everything. It is the baseline for measuring how
// much latency a real strategy adds (#28): --limiter=none.
package none

import (
	"context"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
)

type Limiter struct{}

var _ limiter.Limiter = Limiter{}

func (Limiter) Reserve(context.Context, string, int64) (bool, error)  { return true, nil }
func (Limiter) Reconcile(context.Context, string, int64, int64) error { return nil }
