// Package gateway is the TokenGate request pipeline. For each chat request it:
//
//  1. checks X-Tenant-ID against the tenant config (401 if unknown),
//  2. estimates the prompt and settles max_tokens (400 if the body is bad),
//  3. reserves input_est + max_tokens from the limiter (429 if over quota),
//  4. forwards the request to a worker and streams the answer back,
//  5. reconciles the reservation with the real usage, exactly once,
//  6. records metrics and one log line.
//
// docs/api.md describes what clients see; docs/architecture.md explains why.
package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/estimate"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/metrics"
)

// Options configures a Gateway. cmd/gateway fills it from flags.
type Options struct {
	NodeID   string
	Workers  []string        // worker base URLs, e.g. http://worker-1:8000; used round robin
	Limiter  limiter.Limiter // the strategy
	Strategy string          // strategy label for the limiter metrics: stub, redis, sync, gossip

	// FailOpen decides what happens when the limiter returns an error: admit without
	// counting (true) or reply 503 (false). Set by --on-limiter-error.
	FailOpen bool

	LimiterTimeout time.Duration // per Reserve / Reconcile call
	RequestTimeout time.Duration // for the whole worker request, stream included

	Estimator estimate.Estimator
	// PromptOverhead is added to every prompt estimate, for the tokens a chat template adds
	// (about 30 on Ollama, 0 on the mock worker).
	PromptOverhead int64

	Log    *LogWriter   // nil turns the request log off
	Client *http.Client // nil uses a client tuned for streaming
}

// Gateway serves the chat endpoint, /healthz and /metrics.
type Gateway struct {
	cfg      *config.Config
	opt      Options
	client   *http.Client
	next     atomic.Uint64  // round-robin position
	draining atomic.Bool    // set by StartDraining
	active   sync.WaitGroup // requests still running, including their Reconcile
}

func New(cfg *config.Config, opt Options) (*Gateway, error) {
	switch {
	case cfg == nil:
		return nil, errors.New("gateway: no tenant config")
	case opt.Limiter == nil:
		return nil, errors.New("gateway: no limiter")
	case len(opt.Workers) == 0:
		return nil, errors.New("gateway: no workers")
	}
	if opt.Estimator == nil {
		opt.Estimator = estimate.CharsPerToken{}
	}
	if opt.LimiterTimeout <= 0 {
		opt.LimiterTimeout = 100 * time.Millisecond
	}
	if opt.RequestTimeout <= 0 {
		opt.RequestTimeout = 5 * time.Minute
	}
	g := &Gateway{cfg: cfg, opt: opt, client: opt.Client}
	if g.client == nil {
		g.client = newStreamingClient()
	}
	metrics.SetTenantQuotas(cfg)
	return g, nil
}

// newStreamingClient has no overall timeout (streams can last minutes; RequestTimeout covers
// that per request), keeps many connections open to each worker, and never compresses, so
// SSE chunks arrive as they are sent.
func newStreamingClient() *http.Client {
	return &http.Client{Transport: &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        1024,
		MaxIdleConnsPerHost: 256,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}}
}

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", g.chat)
	mux.HandleFunc("GET /healthz", g.healthz)
	mux.Handle("GET /metrics", promhttp.Handler())
	return mux
}

// StartDraining makes /healthz fail so the load balancer stops sending traffic here, and
// turns away new chat requests. Requests already running carry on.
func (g *Gateway) StartDraining() { g.draining.Store(true) }

// Wait blocks until every request that has started has finished, Reconcile included. Call it
// after http.Server.Shutdown: Shutdown doesn't wait for handlers whose client hung up.
func (g *Gateway) Wait() { g.active.Wait() }

func (g *Gateway) healthz(w http.ResponseWriter, r *http.Request) {
	if g.draining.Load() {
		http.Error(w, "draining", http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ok\n"))
}

func (g *Gateway) chat(w http.ResponseWriter, r *http.Request) {
	g.active.Add(1)
	defer g.active.Done()
	if g.draining.Load() {
		// Not logged or counted: there is no result value for it, and the load balancer
		// stops sending traffic within about a second of /healthz failing.
		writeError(w, http.StatusServiceUnavailable, "shutting_down", "gateway is shutting down")
		return
	}

	start := time.Now()
	rec := LogEntry{
		NodeID:    g.opt.NodeID,
		RequestID: newRequestID(),
		Tenant:    metrics.UnknownTenant,
		AdmitTS:   start.UnixNano(),
	}
	w.Header().Set("X-Request-ID", rec.RequestID)
	defer func() { g.finish(&rec, start) }()

	// 1. Tenant. The raw header is never used as a metric label, only configured IDs.
	tenant, ok := g.cfg.Tenant(r.Header.Get("X-Tenant-ID"))
	if !ok {
		rec.Result = resultUnknownTenant
		writeError(w, http.StatusUnauthorized, "unknown_tenant", "missing or unknown X-Tenant-ID")
		return
	}
	rec.Tenant = tenant.ID

	// 2. Body, estimate, max_tokens.
	body, req, err := readRequest(w, r, tenant)
	if err != nil {
		rec.Result = resultBadRequest
		writeError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	rec.InputEst = g.opt.Estimator.InputTokens(req.messages) + g.opt.PromptOverhead
	rec.MaxTokens = req.maxTokens
	want := rec.InputEst + rec.MaxTokens

	// 3. Reserve.
	// The limiter calls ignore the client hanging up: see reserve.
	limCtx := context.WithoutCancel(r.Context())
	admitted, err := g.reserve(limCtx, tenant.ID, want)
	switch {
	case err != nil && !g.opt.FailOpen:
		rec.Result = resultLimiterError
		writeError(w, http.StatusServiceUnavailable, "limiter_unavailable", "rate limiter unavailable")
		return
	case err != nil:
		// Fail open: let it through without a reservation, so it is never reconciled.
		rec.Result = resultAdmittedFailOp
	case !admitted:
		rec.Result = resultRejectedQuota
		writeError(w, http.StatusTooManyRequests, "quota_exceeded", "tenant over quota")
		return
	default:
		rec.Result = resultAdmitted
		rec.Reserved = want
		metrics.TokensReserved.WithLabelValues(tenant.ID).Add(float64(want))
	}

	// 4. Forward and stream.
	out := g.forward(w, r, body, req.stream, start)
	if out.workerFailed && rec.Result == resultAdmitted {
		rec.Result = resultWorkerError
	}
	if out.ttft > 0 {
		rec.TTFTMS = ms(out.ttft)
		metrics.RequestDuration.WithLabelValues(tenant.ID, "first_token").Observe(out.ttft.Seconds())
	}

	// 5. What was actually used. Without the worker's usage chunk (client hung up, worker
	// died), fall back to our own estimate: input_est plus one token per content chunk
	// streamed so far. The mock sends one token per chunk, and Ollama is close to that.
	source := "usage"
	if out.usage != nil {
		rec.ActualInput, rec.ActualOutput = out.usage.PromptTokens, out.usage.CompletionTokens
	} else {
		source = "estimate"
		rec.ActualInput, rec.ActualOutput = rec.InputEst, out.chunks
	}
	metrics.TokensUsed.WithLabelValues(tenant.ID, "input").Add(float64(rec.ActualInput))
	metrics.TokensUsed.WithLabelValues(tenant.ID, "output").Add(float64(rec.ActualOutput))

	// 6. Reconcile, once, only if something was reserved.
	if rec.Reserved > 0 {
		rec.ReconcileSource = source
		g.reconcile(limCtx, tenant.ID, rec.Reserved, rec.ActualInput+rec.ActualOutput)
	}
}

// finish records the request's outcome in the metrics and the log.
func (g *Gateway) finish(rec *LogEntry, start time.Time) {
	end := time.Now()
	rec.EndTS = end.UnixNano()
	rec.TotalMS = ms(end.Sub(start))
	metrics.Requests.WithLabelValues(rec.Tenant, rec.Result).Inc()
	if rec.Result == resultAdmitted || rec.Result == resultAdmittedFailOp || rec.Result == resultWorkerError {
		metrics.RequestDuration.WithLabelValues(rec.Tenant, "total").Observe(end.Sub(start).Seconds())
	}
	if err := g.opt.Log.Write(*rec); err != nil {
		slog.Error("writing request log", "err", err)
	}
}

// reserve calls Limiter.Reserve with a timeout. ctx must not be cancelled when the client
// hangs up: a limiter that had already taken the tokens would then report an error, and those
// tokens would never be given back.
func (g *Gateway) reserve(ctx context.Context, tenant string, n int64) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, g.opt.LimiterTimeout)
	defer cancel()
	start := time.Now()
	ok, err := g.opt.Limiter.Reserve(ctx, tenant, n)
	g.observeLimiter("reserve", start, ok, err)
	if err != nil {
		slog.Warn("limiter reserve failed", "tenant", tenant, "err", err)
	}
	return ok, err
}

// reconcile calls Limiter.Reconcile. It runs after the response is done, often because the
// client went away, so ctx must not be cancelled by that either.
func (g *Gateway) reconcile(ctx context.Context, tenant string, reserved, actual int64) {
	ctx, cancel := context.WithTimeout(ctx, g.opt.LimiterTimeout)
	defer cancel()
	start := time.Now()
	err := g.opt.Limiter.Reconcile(ctx, tenant, reserved, actual)
	g.observeLimiter("reconcile", start, true, err)
	if err != nil {
		slog.Warn("limiter reconcile failed", "tenant", tenant, "reserved", reserved, "actual", actual, "err", err)
		return
	}
	metrics.RecordReconcile(tenant, reserved, actual)
}

// observeLimiter records one limiter call. The gateway does this for every strategy, so
// limiters don't have to (metrics.LimiterCallDuration).
func (g *Gateway) observeLimiter(op string, start time.Time, ok bool, err error) {
	result := "ok"
	switch {
	case err != nil:
		result = "error"
		// Only timeouts are told apart; the limiters have no common "unreachable" error, so
		// the "unavailable" reason is never reported.
		reason := "other"
		if errors.Is(err, context.DeadlineExceeded) {
			reason = "timeout"
		}
		metrics.LimiterErrors.WithLabelValues(g.opt.Strategy, op, reason).Inc()
	case !ok:
		result = "rejected"
	}
	metrics.LimiterCallDuration.WithLabelValues(g.opt.Strategy, op, result).Observe(time.Since(start).Seconds())
}

// pickWorker returns the next worker in round-robin order.
func (g *Gateway) pickWorker() string {
	i := g.next.Add(1) - 1
	return g.opt.Workers[i%uint64(len(g.opt.Workers))]
}

// writeError sends an error in the OpenAI / Ollama shape (docs/api.md).
func writeError(w http.ResponseWriter, status int, typ, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.Encode(map[string]any{"error": map[string]any{"message": msg, "type": typ, "param": nil, "code": nil}})
}

func newRequestID() string {
	b := make([]byte, 8)
	rand.Read(b) // never fails (crypto/rand)
	return hex.EncodeToString(b)
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
