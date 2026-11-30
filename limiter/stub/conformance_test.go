package stub

import (
	"testing"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/limitertest"
)

func TestConformance(t *testing.T) {
	limitertest.Run(t, func(t *testing.T, cfg *config.Config, now func() time.Time) limiter.Limiter {
		quotas := make(map[string]Quota, len(cfg.Tenants))
		for id, tn := range cfg.Tenants {
			quotas[id] = Quota{TPM: tn.TPM, Burst: tn.Burst}
		}
		l, err := newWithClock(quotas, now)
		if err != nil {
			t.Fatal(err)
		}
		return l
	})
}
