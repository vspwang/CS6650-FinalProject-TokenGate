package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
)

// value returns the current value of the gauge or counter named name with label tenant.
func value(t *testing.T, name, tenant string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			if m.GetLabel()[0].GetValue() == tenant {
				if g := m.GetGauge(); g != nil {
					return g.GetValue()
				}
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestSetTenantQuotas(t *testing.T) {
	cfg, err := config.Parse([]byte(`
tenants:
  small: {tpm: 2000, max_tokens: 512}
  large: {tpm: 60000}
`))
	if err != nil {
		t.Fatal(err)
	}
	SetTenantQuotas(cfg)

	for tenant, want := range map[string]float64{"small": 2000, "large": 60000} {
		if got := value(t, "tokengate_tenant_quota_tpm", tenant); got != want {
			t.Errorf("tenant %q: quota = %v, want %v", tenant, got, want)
		}
	}
}

func TestRecordReconcile(t *testing.T) {
	const tenant = "reconcile-test"
	RecordReconcile(tenant, 1000, 300) // refund 700
	RecordReconcile(tenant, 500, 520)  // charge 20
	RecordReconcile(tenant, 400, 400)  // exact: neither

	if got := value(t, "tokengate_tokens_refunded_total", tenant); got != 700 {
		t.Errorf("refunded = %v, want 700", got)
	}
	if got := value(t, "tokengate_tokens_charged_total", tenant); got != 20 {
		t.Errorf("charged = %v, want 20", got)
	}
}
