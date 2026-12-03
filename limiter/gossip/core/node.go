package core

import (
	"errors"
	"hash/fnv"
	"math"
	"sort"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/wire"
)

type Reason string

const (
	ReasonLocal         Reason = "local"
	ReasonTake          Reason = "take"
	ReasonLoan          Reason = "loan"
	ReasonOverQuota     Reason = "over_quota"
	ReasonFetchTimeout  Reason = "fetch_timeout"
	ReasonFetchNeeded   Reason = "fetch_needed"
	ReasonUnadmittable  Reason = "unadmittable"
	ReasonUnknownTenant Reason = "unknown_tenant"
)

var (
	ErrNegativeAmount = errors.New("core: negative token amount")
	ErrZeroAmount     = errors.New("core: a reservation of zero tokens")
	ErrUnknownTenant  = errors.New("core: unknown tenant")
)

type Decision struct {
	Allowed    bool
	Pending    bool
	Ticket     uint64
	Reason     Reason
	Remaining  Milli
	RetryAfter time.Duration
}

type Settlement struct {
	Local     bool
	Forwarded bool
	Lost      bool
	Delta     Milli
	Applied   Milli
}

type TenantStats struct {
	Tenant      string
	Holder      bool
	K           int
	Holders     []string
	Level       Milli
	Capacity    Milli
	Lent        Milli
	RatePerMin  Milli
	Quarantined bool
	LoanTokens  Milli
	LoanCap     Milli
	LoanValid   bool
}

type Outbound struct {
	To  string
	Msg wire.Msg
}

type Done struct {
	Ticket   uint64
	Tenant   string
	Decision Decision
}

type Credit struct {
	Tenant string
	Amount Milli
}

type Ready struct {
	Out     []Outbound
	Done    []Done
	Credits []Credit
}

type Counters struct {
	TakesSent          int
	TakesGranted       int
	TakesDenied        int
	AttemptTimeouts    int
	LateGrantsReturned int
	TakesAccepted      int
	TakesRefused       int
	SettlesSent        int
	SettlesApplied     int
	SettlesLost        int
	Duplicates         int
	StaleEpoch         int
	UnknownSender      int
	UnknownTenant      int
	Unmatched          int
	NotHolder          int
	BadMessage         int
	LoansRequested     int
	LoansGranted       int
	LoansDenied        int
	LoansAccepted      int
	LoansRefused       int
	LateLoanGrants     int
	LoansUnanswered    int
	LoansReturned      int
	LoanReturnsApplied int
	LoanReturnsIgnored int
	LoansRestored      int
	ChargesLost        Milli
}

type peer struct {
	node  string
	epoch uint64
}

type tenantState struct {
	plan      TenantPlan
	bucket    *Bucket
	order     []string
	target    peer
	hasTarget bool

	loan       *borrowed
	reqSeq     uint64
	reqUntil   time.Duration
	takes      int
	takesSince time.Duration
}

type borrowed struct {
	id       uint64
	lender   peer
	tokens   Milli
	cap      Milli
	useUntil time.Duration
}

type lent struct {
	id        uint64
	tenant    *tenantState
	borrower  string
	a         Milli
	restoreAt time.Duration
}

type loanRequest struct {
	tenant *tenantState
	to     string
	sent   time.Duration
	a      Milli
}

type ticket struct {
	id       uint64
	tenant   *tenantState
	order    []string
	amount   Milli
	next     int
	deadline time.Duration
	timedOut bool
	denied   bool
	lastLvl  Milli
}

type attempt struct {
	seq      uint64
	ticket   *ticket
	holder   string
	waiting  bool
	deadline time.Duration
}

type dedupKey struct {
	from string
	ep   uint64
	seq  uint64
}

type dedupEntry struct {
	reply    wire.Msg
	hasReply bool
}

type seqExpiry struct {
	at  time.Duration
	seq uint64
}

type expiry struct {
	at  time.Duration
	key dedupKey
	seq uint64
}

type Node struct {
	self      string
	epoch     uint64
	members   map[string]bool
	fetch     time.Duration
	attemptTO time.Duration
	tenants   map[string]*tenantState

	seq        uint64
	lastTicket uint64
	attempts   map[uint64]*attempt
	waiting    map[uint64]*attempt
	gaveUp     []expiry
	dedup      map[dedupKey]dedupEntry
	dedupQ     []expiry

	loansOn         bool
	loanTTL         time.Duration
	loanMargin      float64
	loanChunk       int64
	loanAfter       int
	quarantineUntil time.Duration
	lastNow         time.Duration
	lastLoan        uint64
	down            map[string]bool
	lentOut         map[uint64]*lent
	borrowing       map[string]*tenantState
	loanReqs        map[uint64]*loanRequest
	loanReqQ        []seqExpiry

	ready    Ready
	counters Counters
}

func New(cfg Config, now time.Duration) (*Node, error) {
	plans, err := PlanTenants(cfg)
	if err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	if cfg.Epoch == 0 && len(cfg.Nodes) > 1 {
		return nil, invalid("epoch 0 with %d nodes: every boot needs its own random nonzero epoch", len(cfg.Nodes))
	}
	n := &Node{
		self:      cfg.Self,
		lastNow:   now,
		epoch:     cfg.Epoch,
		members:   make(map[string]bool, len(cfg.Nodes)),
		fetch:     cfg.FetchDeadline,
		attemptTO: cfg.AttemptTimeout,
		tenants:   make(map[string]*tenantState, len(plans)),
		attempts:  map[uint64]*attempt{},
		waiting:   map[uint64]*attempt{},
		dedup:     map[dedupKey]dedupEntry{},

		loansOn:    cfg.LoansOn(),
		loanTTL:    cfg.LoanTTL,
		loanMargin: cfg.LoanMargin,
		loanChunk:  cfg.LoanChunk,
		loanAfter:  cfg.LoanAfter,
		down:       map[string]bool{},
		lentOut:    map[uint64]*lent{},
		borrowing:  map[string]*tenantState{},
		loanReqs:   map[uint64]*loanRequest{},
	}
	if n.loansOn && !cfg.UnsafeNoQuarantine {
		n.quarantineUntil = now + n.restoreDelay(cfg.LoanTTL)
	}
	for _, id := range cfg.Nodes {
		n.members[id] = true
	}
	for _, p := range plans {
		ts := &tenantState{plan: p, order: askOrder(p, cfg.Self)}
		if p.IsHolder(cfg.Self) {
			level := Milli(0)
			if cfg.UnsafeStartFull {
				level = p.HolderCap
			}
			ts.bucket = NewBucket(p.HolderCap, p.HolderRatePerMin, level, max(now, n.quarantineUntil))
		}
		n.tenants[p.ID] = ts
	}
	return n, nil
}

func askOrder(p TenantPlan, self string) []string {
	holders := p.Holders()
	h := fnv.New64a()
	h.Write([]byte(self))
	start := int(h.Sum64() % uint64(len(holders)))
	out := make([]string, 0, len(holders))
	for i := range holders {
		if node := holders[(start+i)%len(holders)]; node != self {
			out = append(out, node)
		}
	}
	return out
}

func (n *Node) restoreDelay(ttl time.Duration) time.Duration {
	return time.Duration(float64(ttl) * (1 + n.loanMargin))
}

func (n *Node) quarantined(now time.Duration) bool { return now < n.quarantineUntil }

func (n *Node) clock(now time.Duration) time.Duration {
	if now < n.lastNow {
		return n.lastNow
	}
	n.lastNow = now
	return now
}

func (n *Node) Self() string { return n.self }

func (n *Node) SetAlive(node string, alive bool) {
	if alive {
		delete(n.down, node)
	} else if n.members[node] && node != n.self {
		n.down[node] = true
	}
}

func (n *Node) liveOrder(ts *tenantState) []string {
	if len(n.down) == 0 {
		return ts.order
	}
	out := make([]string, 0, len(ts.order))
	for _, h := range ts.order {
		if !n.down[h] {
			out = append(out, h)
		}
	}
	for _, h := range ts.order {
		if n.down[h] {
			out = append(out, h)
		}
	}
	return out
}

func (n *Node) Epoch() uint64 { return n.epoch }

func (n *Node) Counters() Counters { return n.counters }

func (n *Node) Plan(tenant string) (TenantPlan, bool) {
	ts, ok := n.tenants[tenant]
	if !ok {
		return TenantPlan{}, false
	}
	p := ts.plan
	p.Ranked = append([]string(nil), p.Ranked...)
	return p, true
}

func (n *Node) AskOrder(tenant string) []string {
	ts, ok := n.tenants[tenant]
	if !ok {
		return nil
	}
	return append([]string(nil), n.liveOrder(ts)...)
}

func (n *Node) Drain() Ready {
	r := n.ready
	n.ready = Ready{}
	return r
}

func (n *Node) NextWake() (time.Duration, bool) {
	var at time.Duration
	found := false
	consider := func(t time.Duration) {
		if !found || t < at {
			at, found = t, true
		}
	}
	for _, a := range n.waiting {
		consider(a.deadline)
	}
	for _, l := range n.lentOut {
		consider(l.restoreAt)
	}
	for _, ts := range n.borrowing {
		consider(ts.loan.useUntil)
	}
	return at, found
}

func (n *Node) Reserve(tenant string, amount Milli, now time.Duration) (Decision, error) {
	now = n.clock(now)
	if amount < 0 {
		return Decision{}, ErrNegativeAmount
	}
	if amount == 0 {
		return Decision{}, ErrZeroAmount
	}
	ts, ok := n.tenants[tenant]
	if !ok {
		return Decision{Reason: ReasonUnknownTenant}, nil
	}
	if amount > ts.plan.HolderCap {
		return Decision{Reason: ReasonUnadmittable}, nil
	}
	quarantined := n.quarantined(now)
	if ts.bucket != nil && !quarantined && ts.bucket.TryTake(amount, now) {
		return Decision{Allowed: true, Reason: ReasonLocal, Remaining: ts.bucket.level}, nil
	}
	if l := ts.loan; l != nil && now < l.useUntil && l.tokens >= amount {
		l.tokens -= amount
		return Decision{Allowed: true, Reason: ReasonLoan, Remaining: l.tokens}, nil
	}
	if n.fetch == NoFetch || len(ts.order) == 0 {
		if ts.bucket == nil {
			return Decision{Reason: ReasonFetchNeeded}, nil
		}
		retry := ts.bucket.RetryAfter(amount, now)
		if wait := n.quarantineUntil - now; quarantined && wait > 0 {
			if retry > time.Duration(math.MaxInt64)-wait {
				retry = time.Duration(math.MaxInt64)
			} else {
				retry += wait
			}
		}
		return Decision{Reason: ReasonOverQuota, Remaining: ts.bucket.level, RetryAfter: retry}, nil
	}
	n.maybeBorrow(ts, now)
	n.lastTicket++
	tk := &ticket{id: n.lastTicket, tenant: ts, order: n.liveOrder(ts), amount: amount, deadline: now + n.fetch}
	n.startAttempt(tk, now)
	return Decision{Pending: true, Ticket: tk.id}, nil
}

func (n *Node) startAttempt(tk *ticket, now time.Duration) {
	n.seq++
	deadline := now + n.attemptTO
	if deadline > tk.deadline {
		deadline = tk.deadline
	}
	holder := tk.order[tk.next]
	a := &attempt{seq: n.seq, ticket: tk, holder: holder, waiting: true, deadline: deadline}
	n.attempts[n.seq] = a
	n.waiting[n.seq] = a
	n.counters.TakesSent++
	n.send(holder, wire.Msg{Ty: wire.TakeReq, T: tk.tenant.plan.ID, Seq: n.seq, N: int64(tk.amount)})
}

func (n *Node) advance(tk *ticket, now time.Duration) {
	tk.next++
	if tk.next < len(tk.order) && now < tk.deadline {
		n.startAttempt(tk, now)
		return
	}
	d := Decision{Reason: ReasonOverQuota}
	if tk.timedOut {
		d.Reason = ReasonFetchTimeout
	}
	if tk.denied {
		p := tk.tenant.plan
		d.Remaining = tk.lastLvl
		d.RetryAfter = NewBucket(p.HolderCap, p.HolderRatePerMin, tk.lastLvl, 0).RetryAfter(tk.amount, 0)
	}
	n.finish(tk, d)
}

func (n *Node) finish(tk *ticket, d Decision) {
	d.Ticket = tk.id
	n.ready.Done = append(n.ready.Done, Done{Ticket: tk.id, Tenant: tk.tenant.plan.ID, Decision: d})
}

func (n *Node) Expire(now time.Duration) {
	now = n.clock(now)
	var due []*attempt
	for _, a := range n.waiting {
		if a.deadline <= now {
			due = append(due, a)
		}
	}
	sort.Slice(due, func(i, j int) bool { return due[i].seq < due[j].seq })
	for _, a := range due {
		a.waiting = false
		delete(n.waiting, a.seq)
		n.counters.AttemptTimeouts++
		n.gaveUp = append(n.gaveUp, expiry{at: now + DedupWindow, seq: a.seq})
		a.ticket.timedOut = true
		n.advance(a.ticket, now)
	}
	n.expireLoans(now)
	n.prune(now)
}

func (n *Node) prune(now time.Duration) {
	for len(n.gaveUp) > 0 && n.gaveUp[0].at <= now {
		if a, ok := n.attempts[n.gaveUp[0].seq]; ok && !a.waiting {
			delete(n.attempts, n.gaveUp[0].seq)
		}
		n.gaveUp = n.gaveUp[1:]
	}
	for len(n.dedupQ) > 0 && n.dedupQ[0].at <= now {
		delete(n.dedup, n.dedupQ[0].key)
		n.dedupQ = n.dedupQ[1:]
	}
	for len(n.loanReqQ) > 0 && n.loanReqQ[0].at <= now {
		if _, ok := n.loanReqs[n.loanReqQ[0].seq]; ok {
			n.counters.LoansUnanswered++
		}
		delete(n.loanReqs, n.loanReqQ[0].seq)
		n.loanReqQ = n.loanReqQ[1:]
	}
}

func (n *Node) send(to string, m wire.Msg) {
	m.V = wire.Version
	m.From = n.self
	m.Ep = n.epoch
	n.ready.Out = append(n.ready.Out, Outbound{To: to, Msg: m})
}

func (n *Node) sendSettle(tenant string, to peer, d Milli) {
	n.seq++
	n.counters.SettlesSent++
	n.send(to.node, wire.Msg{Ty: wire.Settle, T: tenant, Seq: n.seq, ToEp: to.epoch, D: int64(d)})
}

func (n *Node) Receive(m wire.Msg, now time.Duration) {
	now = n.clock(now)
	n.Expire(now)
	if m.Validate() != nil {
		n.counters.BadMessage++
		return
	}
	if m.From == n.self || !n.members[m.From] {
		n.counters.UnknownSender++
		return
	}
	ts, ok := n.tenants[m.T]
	if !ok {
		n.counters.UnknownTenant++
		return
	}
	switch m.Ty {
	case wire.TakeReq:
		n.onTakeReq(m, ts, now)
	case wire.TakeResp:
		n.onTakeResp(m, ts, now)
	case wire.Settle:
		n.onSettle(m, ts, now)
	case wire.LoanReq:
		n.onLoanReq(m, ts, now)
	case wire.LoanGrant:
		n.onLoanGrant(m, ts, now)
	case wire.LoanReturn:
		n.onLoanReturn(m, ts, now)
	}
}

func (n *Node) remember(m wire.Msg, e dedupEntry, now time.Duration) {
	key := dedupKey{from: m.From, ep: m.Ep, seq: m.Seq}
	n.dedup[key] = e
	n.dedupQ = append(n.dedupQ, expiry{at: now + DedupWindow, key: key})
}

func (n *Node) onTakeReq(m wire.Msg, ts *tenantState, now time.Duration) {
	if e, ok := n.dedup[dedupKey{from: m.From, ep: m.Ep, seq: m.Seq}]; ok {
		n.counters.Duplicates++
		if e.hasReply {
			n.ready.Out = append(n.ready.Out, Outbound{To: m.From, Msg: e.reply})
		}
		return
	}
	reply := wire.Msg{Ty: wire.TakeResp, T: m.T, Re: m.Seq, ReEp: m.Ep}
	if ts.bucket == nil {
		n.counters.NotHolder++
	} else if n.quarantined(now) {
		n.counters.TakesDenied++
		reply.Lvl = int64(ts.bucket.Level(now))
	} else {
		if ts.bucket.TryTake(Milli(m.N), now) {
			reply.OK, reply.N = true, m.N
			n.counters.TakesGranted++
		} else {
			n.counters.TakesDenied++
		}
		reply.Lvl = int64(ts.bucket.level)
	}
	n.send(m.From, reply)
	n.remember(m, dedupEntry{reply: n.ready.Out[len(n.ready.Out)-1].Msg, hasReply: true}, now)
}

func (n *Node) onTakeResp(m wire.Msg, ts *tenantState, now time.Duration) {
	if m.ReEp != n.epoch {
		n.counters.StaleEpoch++
		return
	}
	a, ok := n.attempts[m.Re]
	if !ok || a.holder != m.From || a.ticket.tenant != ts || (m.OK && Milli(m.N) != a.ticket.amount) {
		n.counters.Unmatched++
		return
	}
	delete(n.attempts, m.Re)
	delete(n.waiting, m.Re)
	if !a.waiting {
		if m.OK {
			n.counters.LateGrantsReturned++
			n.sendSettle(m.T, peer{node: m.From, epoch: m.Ep}, Milli(m.N))
		}
		return
	}
	tk := a.ticket
	if m.OK {
		n.counters.TakesAccepted++
		ts.target, ts.hasTarget = peer{node: m.From, epoch: m.Ep}, true
		n.finish(tk, Decision{Allowed: true, Reason: ReasonTake, Remaining: Milli(m.Lvl)})
		return
	}
	n.counters.TakesRefused++
	tk.denied, tk.lastLvl = true, Milli(m.Lvl)
	n.advance(tk, now)
}

func (n *Node) onSettle(m wire.Msg, ts *tenantState, now time.Duration) {
	if _, ok := n.dedup[dedupKey{from: m.From, ep: m.Ep, seq: m.Seq}]; ok {
		n.counters.Duplicates++
		return
	}
	n.remember(m, dedupEntry{}, now)
	if m.ToEp != n.epoch {
		n.counters.StaleEpoch++
		n.loseCharge(m.D)
		return
	}
	if ts.bucket == nil {
		n.counters.NotHolder++
		n.loseCharge(m.D)
		return
	}
	n.counters.SettlesApplied++
	if m.D > 0 {
		if got := ts.bucket.Credit(Milli(m.D), now); got > 0 {
			n.ready.Credits = append(n.ready.Credits, Credit{Tenant: m.T, Amount: got})
		}
		return
	}
	charge := Milli(math.MaxInt64)
	if m.D != math.MinInt64 {
		charge = Milli(-m.D)
	}
	ts.bucket.Charge(charge, now)
}

func (n *Node) loseCharge(d int64) {
	if d >= 0 {
		return
	}
	lost := Milli(math.MaxInt64)
	if d != math.MinInt64 {
		lost = Milli(-d)
	}
	n.counters.ChargesLost = min(n.counters.ChargesLost+lost, Milli(math.MaxInt64))
	if n.counters.ChargesLost < 0 {
		n.counters.ChargesLost = Milli(math.MaxInt64)
	}
}

func (n *Node) Reconcile(tenant string, reserved, actual Milli, now time.Duration) (Settlement, error) {
	now = n.clock(now)
	if reserved < 0 || actual < 0 {
		return Settlement{}, ErrNegativeAmount
	}
	ts, ok := n.tenants[tenant]
	if !ok {
		return Settlement{}, ErrUnknownTenant
	}
	delta := reserved - actual
	if ts.bucket != nil && !(delta > 0 && n.quarantined(now)) {
		applied := ts.bucket.Credit(delta, now)
		if delta < 0 {
			applied = -ts.bucket.Charge(-delta, now)
		}
		return Settlement{Local: true, Delta: delta, Applied: applied}, nil
	}
	if delta == 0 {
		return Settlement{}, nil
	}
	if !ts.hasTarget {
		n.counters.SettlesLost++
		n.loseCharge(int64(delta))
		return Settlement{Delta: delta, Lost: true}, nil
	}
	n.sendSettle(tenant, ts.target, delta)
	return Settlement{Forwarded: true, Delta: delta}, nil
}

func (n *Node) Stats(now time.Duration) []TenantStats {
	now = n.clock(now)
	out := make([]TenantStats, 0, len(n.tenants))
	for _, ts := range n.tenants {
		s := TenantStats{Tenant: ts.plan.ID, K: ts.plan.K, Holders: ts.plan.Holders()}
		if ts.bucket != nil {
			s.Holder = true
			s.Level = ts.bucket.Level(now)
			s.Capacity = ts.bucket.Capacity()
			s.Lent = ts.bucket.Lent()
			s.RatePerMin = ts.bucket.RatePerMin()
			s.Quarantined = n.quarantined(now)
		}
		if l := ts.loan; l != nil {
			s.LoanTokens, s.LoanCap, s.LoanValid = l.tokens, l.cap, now < l.useUntil
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Tenant < out[j].Tenant })
	return out
}

func (n *Node) maybeBorrow(ts *tenantState, now time.Duration) {
	if !n.loansOn {
		return
	}
	if now-ts.takesSince >= n.loanTTL {
		ts.takes, ts.takesSince = 0, now
	}
	ts.takes++
	if ts.takes < n.loanAfter || (ts.reqSeq != 0 && now < ts.reqUntil) {
		return
	}
	to := n.liveOrder(ts)[0]
	if ts.hasTarget {
		to = ts.target.node
	}
	a := Tokens(ts.plan.NMax) * Milli(n.loanChunk)
	n.seq++
	n.loanReqs[n.seq] = &loanRequest{tenant: ts, to: to, sent: now, a: a}
	n.loanReqQ = append(n.loanReqQ, seqExpiry{at: now + DedupWindow, seq: n.seq})
	ts.reqSeq, ts.reqUntil, ts.takes = n.seq, now+n.loanTTL, 0
	n.counters.LoansRequested++
	n.send(to, wire.Msg{Ty: wire.LoanReq, T: ts.plan.ID, Seq: n.seq, A: int64(a), TTL: int64(n.loanTTL / time.Millisecond)})
}

func (n *Node) onLoanReq(m wire.Msg, ts *tenantState, now time.Duration) {
	if e, ok := n.dedup[dedupKey{from: m.From, ep: m.Ep, seq: m.Seq}]; ok {
		n.counters.Duplicates++
		if e.hasReply {
			n.ready.Out = append(n.ready.Out, Outbound{To: m.From, Msg: e.reply})
		}
		return
	}
	reply := wire.Msg{Ty: wire.LoanGrant, T: m.T, Re: m.Seq, ReEp: m.Ep}
	switch {
	case ts.bucket == nil:
		n.counters.NotHolder++
	case !n.loansOn || n.quarantined(now) || !ts.bucket.Lend(Milli(m.A), Tokens(ts.plan.NMax), now):
		n.counters.LoansDenied++
	default:
		ttlMs := min(m.TTL, int64(n.loanTTL/time.Millisecond))
		n.lastLoan++
		n.lentOut[n.lastLoan] = &lent{
			id:        n.lastLoan,
			tenant:    ts,
			borrower:  m.From,
			a:         Milli(m.A),
			restoreAt: now + n.restoreDelay(time.Duration(ttlMs)*time.Millisecond),
		}
		reply.OK, reply.Loan, reply.A, reply.TTL = true, n.lastLoan, m.A, ttlMs
		n.counters.LoansGranted++
	}
	n.send(m.From, reply)
	n.remember(m, dedupEntry{reply: n.ready.Out[len(n.ready.Out)-1].Msg, hasReply: true}, now)
}

func (n *Node) onLoanGrant(m wire.Msg, ts *tenantState, now time.Duration) {
	if m.ReEp != n.epoch {
		n.counters.StaleEpoch++
		return
	}
	rq, ok := n.loanReqs[m.Re]
	if !ok || rq.tenant != ts || rq.to != m.From {
		n.counters.Unmatched++
		return
	}
	delete(n.loanReqs, m.Re)
	if ts.reqSeq == m.Re {
		ts.reqSeq = 0
	}
	if !m.OK {
		n.counters.LoansRefused++
		return
	}
	if Milli(m.A) != rq.a {
		n.counters.Unmatched++
		n.send(m.From, wire.Msg{Ty: wire.LoanReturn, T: m.T, ToEp: m.Ep, Loan: m.Loan, R: m.A})
		return
	}
	lender := peer{node: m.From, epoch: m.Ep}
	ttl := time.Duration(min(m.TTL, int64(n.loanTTL/time.Millisecond))) * time.Millisecond
	useUntil := rq.sent + ttl
	if now >= useUntil {
		n.counters.LateLoanGrants++
		n.send(lender.node, wire.Msg{Ty: wire.LoanReturn, T: m.T, ToEp: lender.epoch, Loan: m.Loan, R: m.A})
		return
	}
	if ts.loan != nil {
		n.returnLoan(ts)
	}
	ts.loan = &borrowed{id: m.Loan, lender: lender, tokens: Milli(m.A), cap: Milli(m.A), useUntil: useUntil}
	n.borrowing[ts.plan.ID] = ts
	ts.target, ts.hasTarget = lender, true
	n.counters.LoansAccepted++
}

func (n *Node) returnLoan(ts *tenantState) {
	l := ts.loan
	ts.loan = nil
	delete(n.borrowing, ts.plan.ID)
	n.counters.LoansReturned++
	n.send(l.lender.node, wire.Msg{Ty: wire.LoanReturn, T: ts.plan.ID, ToEp: l.lender.epoch, Loan: l.id, R: int64(l.tokens)})
}

func (n *Node) onLoanReturn(m wire.Msg, ts *tenantState, now time.Duration) {
	if m.ToEp != n.epoch {
		n.counters.StaleEpoch++
		return
	}
	l, ok := n.lentOut[m.Loan]
	if !ok || l.borrower != m.From || l.tenant != ts {
		n.counters.LoanReturnsIgnored++
		return
	}
	delete(n.lentOut, m.Loan)
	ts.bucket.Restore(l.a, now)
	ts.bucket.Credit(min(Milli(m.R), l.a), now)
	n.counters.LoanReturnsApplied++
}

func (n *Node) expireLoans(now time.Duration) {
	var due []*lent
	for _, l := range n.lentOut {
		if l.restoreAt <= now {
			due = append(due, l)
		}
	}
	sort.Slice(due, func(i, j int) bool { return due[i].id < due[j].id })
	for _, l := range due {
		delete(n.lentOut, l.id)
		l.tenant.bucket.Restore(l.a, now)
		n.counters.LoansRestored++
	}
	var ended []*tenantState
	for _, ts := range n.borrowing {
		if now >= ts.loan.useUntil {
			ended = append(ended, ts)
		}
	}
	sort.Slice(ended, func(i, j int) bool { return ended[i].plan.ID < ended[j].plan.ID })
	for _, ts := range ended {
		n.returnLoan(ts)
	}
}
