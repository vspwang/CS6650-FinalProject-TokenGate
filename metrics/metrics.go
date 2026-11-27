// Package metrics holds every Prometheus metric TokenGate exports (proposal v0).
// One shared file means one Grafana dashboard works for all three strategies.
// Prometheus adds an `instance` label per node when it scrapes, so no node label here.
//
// SHARED CONTRACT. Do not rename metrics or labels without agreement from the whole team.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Limiter calls are sub-millisecond locally: 0.1 ms .. 100 ms, extended to 2 s so
	// injected latency (Toxiproxy) and limiter timeouts don't all land in +Inf.
	limiterBuckets = []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
		0.25, 0.5, 1, 2}
	// LLM requests stream for seconds: 50 ms .. ~100 s.
	// TODO(team): mock TTFT is 11.3 ms + 0.335 ms/input token, so phase=first_token for any
	// prompt under ~115 tokens falls in the first (50 ms) bucket. Consider a separate
	// first-token bucket set starting around 5 ms.
	requestBuckets = prometheus.ExponentialBuckets(0.05, 2, 12)
)

// UnknownTenant is the tenant label for requests whose X-Tenant-ID is not configured.
// The raw header is never used as a label, so clients cannot blow up label cardinality.
// config validation rejects a tenant literally named "unknown".
const UnknownTenant = "unknown"

// ---- Gateway (Person 1) -----------------------------------------------------

var (
	// result: admitted | rejected_quota | rejected_limiter_error | admitted_fail_open | unknown_tenant
	// tenant: the configured tenant ID, or UnknownTenant.
	// TODO(team): there is no value for a malformed request (400) or a worker failure (502).
	// For now a 400 (rejected before Reserve) is not counted here, and a worker failure after
	// admission stays counted as admitted (it was reserved and is reconciled).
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
	// (input_est, content chunks streamed) so reserved = used + refunded still balances.
	TokensUsed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tokengate_tokens_used_total",
		Help: "Tokens actually used, from the worker's usage chunk.",
	}, []string{"tenant", "kind"})

	// TODO(team): reserved - actual can be negative (the worker's prompt_tokens can exceed
	// our input estimate), and Counter.Add panics on negative values. The gateway adds only
	// max(0, reserved - actual) here; a separate "charged" counter may be needed.
	TokensRefunded = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tokengate_tokens_refunded_total",
		Help: "Tokens returned by Reconcile (reserved - actual).",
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
)

// ---- All limiters (Persons 2 and 3) -----------------------------------------

var (
	// strategy: stub | redis | sync | gossip; op: reserve | reconcile; result: ok | rejected | error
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

	// result: granted | denied | timeout
	LeaseBorrows = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tokengate_lease_borrows_total",
		Help: "Attempts to borrow quota from peers.",
	}, []string{"result"})

	GossipMembers = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "tokengate_gossip_members",
		Help: "Peers this node currently sees as alive.",
	})
)
