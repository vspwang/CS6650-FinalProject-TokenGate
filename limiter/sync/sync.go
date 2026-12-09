// Package sync is strategy B: each gateway node admits requests from a local bucket and,
// every Δ (the sync interval), pushes its net usage to the shared Redis bucket (the one
// strategy A uses, via limiter/redis.PushUsage) and pulls back the global balance.
//
// Reserve and Reconcile never touch Redis. Between syncs a node may spend its share of the
// last global balance, plus what its share of the refill (tpm/N) adds locally:
//
//	share(remaining) = max(remaining/N, min(remaining, req))   for remaining > 0
//	                 = remaining/N                              otherwise (debt is split)
//
// where N is the cluster size and req = max_tokens + config.MinPromptTokens, one max-size
// request. The floor exists because remaining/N alone is often smaller than one request
// (tenant-small: burst 2000, req 774, so any N >= 3 would reject every request). It lets
// each node admit one request per sync even then, so the cluster can overshoot by up to
// (N-1)·req; that overshoot shows up as debt in the shared bucket and is repaid by refill.
// With N = 1 the floor never applies and the limiter is exact.
//
// If a sync fails for a tenant, that tenant falls back to a fixed share of the quota on this
// node: capacity max(burst/N, req), refill tpm/N, starting from its current local balance.
// Its net usage keeps accumulating meanwhile, and the first successful sync after Redis
// returns pushes all of it, so the shared bucket learns what was spent during the outage
// (and may go into debt, which refill repays). That sync also ends the fallback.
package sync

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	gosync "sync"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/config"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter"
	redislimiter "github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/redis"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/metrics"
)

// DefaultSyncInterval is Δ when WithSyncInterval is not given.
const DefaultSyncInterval = 100 * time.Millisecond

// closeSyncTimeout bounds the final push Close makes.
const closeSyncTimeout = 100 * time.Millisecond

// minSyncTimeout is the shortest timeout a loop sync gets; otherwise it is Δ. A very short
// Δ (the experiments sweep down to a few ms) would otherwise time out healthy round trips
// under load, putting tenants in fallback and, when Redis had already applied the push,
// counting that usage twice. Δ itself, the time between syncs, is not changed.
const minSyncTimeout = 50 * time.Millisecond

// ErrUnknownTenant is returned for a tenant that is not in the config.
var ErrUnknownTenant = errors.New("sync: unknown tenant")

// Limiter implements limiter.Limiter.
type Limiter struct {
	client   goredis.UniversalClient
	now      func() time.Time
	interval time.Duration
	n        int

	mu      gosync.Mutex // guards every bucket's mutable fields
	buckets map[string]*bucket
	order   []*bucket // sorted by tenant ID, for pushes

	syncMu    gosync.Mutex // one Sync at a time
	stop      chan struct{}
	done      chan struct{}
	closeOnce gosync.Once
	closeErr  error
}

type bucket struct {
	t   config.Tenant
	cap float64 // max(burst/N, req), never above burst
	req float64 // one max-size request: the share floor
	tpm float64 // local refill is tpm/N per minute
	n   float64 // cluster size

	tokens   float64   // may go negative after an overrun or a debt-carrying sync
	last     time.Time // when tokens was last refilled
	pending  int64     // net usage not yet pushed, fallback included
	fallback bool      // last sync failed: running on the fixed share
}

var (
	_ limiter.Limiter = (*Limiter)(nil)
	_ io.Closer       = (*Limiter)(nil)
)

// Option configures a Limiter.
type Option func(*Limiter)

// WithClock replaces time.Now for refill and for the time passed to Redis. The sync loop's
// ticker still runs on real time.
func WithClock(now func() time.Time) Option { return func(l *Limiter) { l.now = now } }

// WithSyncInterval sets Δ (default DefaultSyncInterval). d <= 0 starts no sync loop: the
// caller syncs with Sync, which is how the tests make syncs deterministic.
func WithSyncInterval(d time.Duration) Option { return func(l *Limiter) { l.interval = d } }

// WithClusterSize sets N, the number of gateway nodes sharing the quota (default 1).
func WithClusterSize(n int) Option { return func(l *Limiter) { l.n = n } }

// New returns a limiter whose local buckets start at a full share and starts the sync loop,
// which syncs once immediately and then every Δ. It does not wait for Redis: a node that
// cannot reach Redis on its first sync goes straight to the fallback. The limiter takes
// ownership of client: Close closes it. Create the client with ContextTimeoutEnabled so a
// slow Redis cannot hold a sync past its timeout (max(Δ, 50 ms)).
func New(cfg *config.Config, client goredis.UniversalClient, opts ...Option) (*Limiter, error) {
	if cfg == nil || len(cfg.Tenants) == 0 {
		return nil, errors.New("sync: config has no tenants")
	}
	if client == nil {
		return nil, errors.New("sync: nil client")
	}
	l := &Limiter{client: client, now: time.Now, interval: DefaultSyncInterval, n: 1}
	for _, o := range opts {
		o(l)
	}
	if l.n < 1 {
		return nil, fmt.Errorf("sync: cluster size must be >= 1, got %d", l.n)
	}
	start := l.now()
	l.buckets = make(map[string]*bucket, len(cfg.Tenants))
	for id, t := range cfg.Tenants {
		if t.TPM <= 0 || t.Burst <= 0 {
			return nil, fmt.Errorf("sync: tenant %q: tpm and burst must be > 0", id)
		}
		n := float64(l.n)
		req := float64(t.MaxTokens + config.MinPromptTokens)
		b := &bucket{
			t:    t,
			req:  req,
			cap:  min(float64(t.Burst), max(float64(t.Burst)/n, req)),
			tpm:  float64(t.TPM),
			n:    n,
			last: start,
		}
		b.tokens = b.share(float64(t.Burst), l.n)
		l.buckets[id] = b
		l.order = append(l.order, b)
	}
	slices.SortFunc(l.order, func(a, b *bucket) int { return cmp.Compare(a.t.ID, b.t.ID) })
	if l.interval > 0 {
		l.stop = make(chan struct{})
		l.done = make(chan struct{})
		go l.loop()
	}
	return l, nil
}

// share is what this node may spend out of a global balance of remaining tokens.
func (b *bucket) share(remaining float64, n int) float64 {
	s := remaining / float64(n)
	if remaining > 0 {
		s = max(s, min(remaining, b.req))
	}
	return s
}

// refill adds the local share of refill since the last call. Caller holds l.mu.
func (b *bucket) refill(now time.Time) {
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		if b.tokens < b.cap {
			// Multiply before dividing so a whole minute adds exactly tpm/N.
			b.tokens = min(b.cap, b.tokens+elapsed*b.tpm/(60*b.n))
		}
		b.last = now
	}
}

// Reserve takes n tokens from the local bucket if that many are available. It never calls
// Redis, so it never fails because Redis is down; only an unknown tenant (or a negative n)
// is an error.
func (l *Limiter) Reserve(_ context.Context, tenant string, n int64) (bool, error) {
	if n < 0 {
		return false, fmt.Errorf("sync: negative reserve %d", n)
	}
	b, ok := l.buckets[tenant]
	if !ok {
		return false, fmt.Errorf("%w: %q", ErrUnknownTenant, tenant)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	b.refill(l.now())
	if b.tokens < float64(n) {
		return false, nil
	}
	b.tokens -= float64(n)
	b.pending += n
	return true, nil
}

// Reconcile gives back reserved-actual tokens locally, or takes more if actual > reserved,
// and records the difference for the next sync. A local refund never raises the bucket past
// its capacity; a charge can leave it negative.
func (l *Limiter) Reconcile(_ context.Context, tenant string, reserved, actual int64) error {
	if reserved < 0 || actual < 0 {
		return fmt.Errorf("sync: negative reconcile (reserved %d, actual %d)", reserved, actual)
	}
	b, ok := l.buckets[tenant]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownTenant, tenant)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	b.refill(l.now())
	b.tokens = min(b.cap, b.tokens+float64(reserved-actual))
	b.pending -= reserved - actual
	return nil
}

// Sync pushes every tenant's net usage since the last sync to Redis in one round trip and
// resets each local bucket to its share of the global balance, minus what was used while
// the push was in flight. Tenants whose push fails switch to the fixed-share fallback;
// tenants whose push succeeds leave it. The sync loop calls this every Δ; tests call it
// directly. The returned error joins the failed tenants' errors.
func (l *Limiter) Sync(ctx context.Context) error {
	l.syncMu.Lock()
	defer l.syncMu.Unlock()

	now := l.now()
	usage := make([]redislimiter.Usage, len(l.order))
	l.mu.Lock()
	for i, b := range l.order {
		usage[i] = redislimiter.Usage{Tenant: b.t, Used: b.pending}
		b.pending = 0
	}
	l.mu.Unlock()

	start := time.Now()
	balance, errs := redislimiter.PushUsage(ctx, l.client, now, usage)
	metrics.SyncDuration.Observe(time.Since(start).Seconds())

	l.mu.Lock()
	wasFallback, isFallback := false, false
	for i, b := range l.order {
		wasFallback = wasFallback || b.fallback
		if errs[i] != nil {
			// Not applied (or unknown, after a timeout): push it again next time. A timed-out
			// push that Redis did apply is then counted twice, which errs on the safe side.
			b.pending += usage[i].Used
			b.fallback = true
			b.tokens = min(b.tokens, b.cap)
		} else {
			// b.pending now holds only what was used during the push.
			b.tokens = b.share(balance[i], l.n) - float64(b.pending)
			if now.After(b.last) {
				b.last = now
			}
			b.fallback = false
		}
		isFallback = isFallback || b.fallback
		metrics.LocalAllowance.WithLabelValues(b.t.ID).Set(b.tokens)
	}
	l.mu.Unlock()

	err := errors.Join(errs...)
	if isFallback {
		metrics.FallbackActive.Set(1)
	} else {
		metrics.FallbackActive.Set(0)
		metrics.SyncLastSuccess.SetToCurrentTime()
	}
	switch {
	case isFallback && !wasFallback:
		slog.Warn("sync: Redis sync failed, falling back to a fixed share (burst/N, tpm/N)",
			"cluster_size", l.n, "err", err)
	case !isFallback && wasFallback:
		slog.Info("sync: Redis sync recovered, leaving fallback")
	}
	return err
}

// Fallback reports whether tenant is currently on the fixed-share fallback.
func (l *Limiter) Fallback(tenant string) bool {
	b, ok := l.buckets[tenant]
	if !ok {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return b.fallback
}

func (l *Limiter) loop() {
	defer close(l.done)
	t := time.NewTicker(l.interval)
	defer t.Stop()
	for {
		ctx, cancel := context.WithTimeout(context.Background(), max(l.interval, minSyncTimeout))
		_ = l.Sync(ctx) // failures switch tenants to fallback and are logged there
		cancel()
		select {
		case <-l.stop:
			return
		case <-t.C:
		}
	}
}

// Close stops the sync loop, pushes the usage not yet synced (best effort, so a clean
// shutdown loses none) and closes the Redis client. It is safe to call more than once.
func (l *Limiter) Close() error {
	l.closeOnce.Do(func() {
		if l.stop != nil {
			close(l.stop)
			<-l.done
		}
		ctx, cancel := context.WithTimeout(context.Background(), closeSyncTimeout)
		_ = l.Sync(ctx)
		cancel()
		l.closeErr = l.client.Close()
	})
	return l.closeErr
}
