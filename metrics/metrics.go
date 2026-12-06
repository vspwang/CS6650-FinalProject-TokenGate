// Package metrics holds every Prometheus metric TokenGate exports (proposal v0).
// One shared file means one Grafana dashboard works for all three strategies.
// Prometheus adds an `instance` label per node when it scrapes, so no node label here.
//
// SHARED CONTRACT. Do not rename metrics or labels without agreement from the whole team.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
)

var (
	// Limiter calls are sub-millisecond locally: 0.1 ms .. 100 ms, extended to 2 s so
	// injected latency (Toxiproxy) and limiter timeouts don't all land in +Inf.
	limiterBuckets = []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
		0.25, 0.5, 1, 2}
	// LLM requests stream for seconds: 50 ms .. ~100 s.
	requestBuckets = prometheus.ExponentialBuckets(0.05, 2, 12)
)

// UnknownTenant is the tenant label for requests whose X-Tenant-ID is not configured.
// The raw header is never used as a label, so clients cannot blow up label cardinality.
// config validation rejects a tenant literally named "unknown".
const UnknownTenant = "unknown"

// ---- Gateway (Person 1) -----------------------------------------------------

var (
	// result: admitted | rejected_quota | rejected_limiter_error | admitted_fail_open |
	//         unknown_tenant | bad_request | worker_error
	// tenant: the configured tenant ID, or UnknownTenant.
	// Each request is counted once. bad_request: malformed request (400), rejected before
	// Reserve. worker_error: admitted, but the worker failed (502); its reservation is still
	// reconciled, so it is not also counted as admitted.
	Requests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tokengate_requests_total",
		Help: "Requests seen by the gateway, by outcome.",
	}, []string{"tenant", "result"})

	TokensReserved = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tokengate_tokens_reserved_total",
		Help: "Tokens held by Reserve (input + max_tokens).",
	}, []string{"tenant"})

	// kind: input | output
	// TODO(team): when a stream breaks before the usage chunk, the gateway adds its estimate
	// (input_est, content chunks streamed) so reserved + charged = used + refunded still balances.
	TokensUsed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tokengate_tokens_used_total",
		Help: "Tokens actually used, from the worker's usage chunk.",
	}, []string{"tenant", "kind"})

	// Reconcile records reserved - actual in exactly one of these two counters (counters can't
	// go down): a refund when the request used less than it reserved, a charge when it used more
	// (the worker's prompt_tokens can exceed our input estimate).
	TokensRefunded = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tokengate_tokens_refunded_total",
		Help: "Tokens returned by Reconcile when actual < reserved (reserved - actual).",
	}, []string{"tenant"})

	TokensCharged = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tokengate_tokens_charged_total",
		Help: "Extra tokens charged by Reconcile when actual > reserved (actual - reserved).",
	}, []string{"tenant"})

	// phase: first_token | total
	RequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "tokengate_request_duration_seconds",
		Help:    "End-to-end latency seen by the gateway.",
		Buckets: requestBuckets,
	}, []string{"tenant", "phase"})

	InflightRequests = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "tokengate_inflight_requests",
		Help: "Requests currently streaming through this node.",
	})

	// Set once at startup with SetTenantQuotas, so dashboards can draw each tenant's quota line.
	TenantQuotaTPM = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tokengate_tenant_quota_tpm",
		Help: "Configured tokens-per-minute quota for each tenant.",
	}, []string{"tenant"})
)

// RecordReconcile adds reserved - actual to TokensRefunded or TokensCharged, whichever applies.
// The gateway calls it once per request, alongside Limiter.Reconcile.
func RecordReconcile(tenant string, reserved, actual int64) {
	switch d := reserved - actual; {
	case d > 0:
		TokensRefunded.WithLabelValues(tenant).Add(float64(d))
	case d < 0:
		TokensCharged.WithLabelValues(tenant).Add(float64(-d))
	}
}

// SetTenantQuotas sets TenantQuotaTPM from the tenant config. The gateway calls it once at startup.
func SetTenantQuotas(cfg *config.Config) {
	for id, t := range cfg.Tenants {
		TenantQuotaTPM.WithLabelValues(id).Set(float64(t.TPM))
	}
}

// ---- All limiters (Persons 2 and 3) -----------------------------------------

var (
	// strategy: stub | none | redis | sync | gossip; op: reserve | reconcile; result: ok | rejected | error
	// TODO(team): the gateway observes this (and LimiterErrors) around every call, so it is
	// uniform across strategies. Limiter implementations should NOT also record them.
	LimiterCallDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "tokengate_limiter_call_duration_seconds",
		Help:    "Time spent inside Reserve / Reconcile.",
		Buckets: limiterBuckets,
	}, []string{"strategy", "op", "result"})

	// reason: timeout | unavailable | other
	LimiterErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tokengate_limiter_errors_total",
		Help: "Limiter calls that could not decide.",
	}, []string{"strategy", "op", "reason"})
)

// ---- Strategy B: local + sync (Person 2) ------------------------------------

var (
	// Sync lag in Grafana: time() - tokengate_sync_last_success_timestamp_seconds
	SyncLastSuccess = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "tokengate_sync_last_success_timestamp_seconds",
		Help: "Unix time of this node's last successful sync with Redis.",
	})

	SyncDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "tokengate_sync_duration_seconds",
		Help:    "Time for one sync round-trip to Redis.",
		Buckets: limiterBuckets,
	})

	FallbackActive = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "tokengate_fallback_active",
		Help: "1 while this node runs on a fixed share because Redis is unreachable.",
	})

	LocalAllowance = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tokengate_local_allowance_tokens",
		Help: "Tokens this node may still spend before the next sync.",
	}, []string{"tenant"})
)

// ---- Strategy C: gossip (Person 3, suggested) -------------------------------

var (
	LeaseTokens = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tokengate_lease_tokens",
		Help: "Quota currently leased to this node.",
	}, []string{"tenant"})

	// kind: take (exactly n tokens for one request) | loan (a short-lived block of tokens)
	// result: granted | denied | timeout
	LeaseBorrows = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tokengate_lease_borrows_total",
		Help: "Attempts to borrow quota from peers.",
	}, []string{"kind", "result"})

	GossipMembers = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "tokengate_gossip_members",
		Help: "Peers this node currently sees as alive.",
	})
)
