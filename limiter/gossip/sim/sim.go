package sim

import (
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/memnet"
	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/wire"
)

const (
	maxRecordedViolations = 100
	ReasonNodeDown        = core.Reason("node_down")
)

var CleanNet = memnet.Options{MinDelay: 200 * time.Microsecond, MaxDelay: time.Millisecond}

type Config struct {
	Seed           uint64
	Nodes          int
	Tenants        []core.Tenant
	TypicalPrompt  int64
	SizingPrompt   int64
	Load           float64
	Duration       time.Duration
	ClockSkew      float64
	FixedClockRate float64
	CheckerSkew    float64
	EveryNodeAlone bool

	FetchDeadline  time.Duration
	AttemptTimeout time.Duration
	Net            memnet.Options

	CrashEvery         time.Duration
	Downtime           time.Duration
	PartitionEvery     time.Duration
	PartitionFor       time.Duration
	StartFullOnRestart bool

	LoanTTL      time.Duration
	LoanMargin   float64
	LoanChunk    int64
	LoanAfter    int
	NoQuarantine bool
	Sticky       float64

	Cut          *Cut
	PromptMedian int64
	PromptModel  PromptModel
}

type Cut struct {
	Side        []string
	At          time.Duration
	For         time.Duration
	DetectAfter time.Duration
	MergeAfter  time.Duration
}

type Outcome struct {
	ID         int
	At         time.Duration
	Tenant     string
	Node       string
	Side       int
	Admitted   bool
	Reason     core.Reason
	RefAllowed bool
	Cross      bool
}

type TenantResult struct {
	Tenant          string
	K               int
	Offered         int
	Admitted        int
	Rejected        map[core.Reason]int
	Admits          map[core.Reason]int
	RefAdmitted     int
	FalseRejections int
	AdmittedTokens  core.Milli
	CreditedTokens  core.Milli
	MaxWindowUse    float64
	LostReconciles  int
}

type Result struct {
	Tenants         []TenantResult
	Violations      []Violation
	ViolationCount  int
	Kinds           map[string]int
	Requests        int
	Events          int
	ClockRates      []float64
	CheckerSkewUsed float64
	Net             memnet.Stats
	Counters        core.Counters
	Crashes         int
	Partitions      int
	BadPayloads     int
	NonHolderLoans  int
	Outcomes        []Outcome
	CutAt           time.Duration
	HealAt          time.Duration
	MergedAt        time.Duration
}

type simNode struct {
	idx     int
	id      string
	rate    float64
	core    *core.Node
	boot    int
	up      bool
	wakeSet bool
	wakeAt  time.Duration

	quarUntil time.Duration
	loanBal   map[string]core.Milli
}

func (n *simNode) local(global time.Duration) time.Duration {
	return time.Duration(float64(global) * n.rate)
}

func (n *simNode) global(local time.Duration) time.Duration {
	g := time.Duration(math.Ceil(float64(local) / n.rate))
	for n.local(g) < local {
		g++
	}
	return g
}

type pendingKey struct {
	node   int
	boot   int
	ticket uint64
}

type pending struct {
	req        Request
	refAllowed bool
	node       string
}

type grantKey struct {
	holder   string
	holderEp uint64
	to       string
	reEp     uint64
	re       uint64
}

type settleKey struct {
	holder string
	from   string
	ep     uint64
	seq    uint64
}

type grant struct {
	tenant string
	n      core.Milli
	used   bool
}

type loanKey struct {
	lender string
	ep     uint64
	loan   uint64
}

type loanRec struct {
	tenant   string
	a        core.Milli
	accepted bool
	returned bool
}

type run struct {
	cfg         Config
	sched       *Scheduler
	net         *memnet.Network
	ids         []string
	nodes       []*simNode
	ref         *core.Node
	checks      map[string]*windowCheck
	results     map[string]*TenantResult
	burst       map[string]core.Milli
	pending     map[pendingKey]pending
	grants      map[grantKey]*grant
	using       *grantKey
	settled     map[settleKey]bool
	settling    *settleKey
	loans       map[loanKey]*loanRec
	reconciling *Request
	sentSettle  bool

	refundable   map[string]core.Milli
	granted      map[string]core.Milli
	takeAdmitted map[string]core.Milli

	epochs   *rand.Rand
	faults   *rand.Rand
	route    *rand.Rand
	out      Result
	nextNode int
	side     map[string]int
	cutDown  bool
}

func NodeIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("gw-%d", i+1)
	}
	return ids
}

func Run(cfg Config) (Result, error) {
	if cfg.Nodes < 1 {
		return Result{}, errors.New("sim: need at least one node")
	}
	if cfg.Duration <= 0 {
		return Result{}, errors.New("sim: duration must be positive")
	}
	if (cfg.CrashEvery > 0 && cfg.Downtime <= 0) || (cfg.PartitionEvery > 0 && cfg.PartitionFor <= 0) {
		return Result{}, errors.New("sim: a crash or partition schedule needs a positive downtime or length")
	}
	if cfg.Net == (memnet.Options{}) {
		cfg.Net = CleanNet
	}
	if cfg.PromptMedian < 0 {
		return Result{}, errors.New("sim: the prompt median can't be negative")
	}
	if cfg.PromptModel != PromptLognormal && cfg.PromptModel != PromptTrace {
		return Result{}, fmt.Errorf("sim: unknown prompt model %d", cfg.PromptModel)
	}
	if cfg.PromptModel == PromptTrace && cfg.PromptMedian != 0 {
		return Result{}, errors.New("sim: the trace prompt model has a fixed median; leave PromptMedian at 0")
	}
	side, err := cfg.cutSides()
	if err != nil {
		return Result{}, err
	}
	r := &run{
		cfg:     cfg,
		sched:   &Scheduler{},
		checks:  map[string]*windowCheck{},
		results: map[string]*TenantResult{},
		burst:   map[string]core.Milli{},
		pending: map[pendingKey]pending{},
		grants:  map[grantKey]*grant{},
		settled: map[settleKey]bool{},
		loans:   map[loanKey]*loanRec{},

		refundable:   map[string]core.Milli{},
		granted:      map[string]core.Milli{},
		takeAdmitted: map[string]core.Milli{},
		side:         side,
		epochs:       rand.New(rand.NewPCG(cfg.Seed, 0xe90c)),
		faults:       rand.New(rand.NewPCG(cfg.Seed, 0xfa17)),
		route:        rand.New(rand.NewPCG(cfg.Seed, 0x5711)),
	}
	r.net = memnet.New(r.sched, cfg.Seed, cfg.Net)
	if err := r.build(); err != nil {
		return Result{}, err
	}
	reqs := Workload(WorkloadOptions{Seed: cfg.Seed, Tenants: cfg.Tenants, Load: cfg.Load, Duration: cfg.Duration, PromptMedian: cfg.PromptMedian, PromptModel: cfg.PromptModel})
	r.out.Kinds = map[string]int{}
	r.out.Requests = len(reqs)
	for _, req := range reqs {
		req := req
		r.sched.At(req.At, func() { r.arrive(req) })
	}
	for t := time.Second; t <= cfg.Duration; t += time.Second {
		r.sched.At(t, r.checkSplit)
	}
	r.scheduleFaults()
	r.sched.Run()
	r.out.Events = r.sched.Events()
	r.out.Net = r.net.Stats()
	for _, n := range r.nodes {
		if n.up {
			r.addCounters(n.core.Counters())
		}
	}
	if len(r.pending) > 0 {
		r.violate("stuck ticket", "", fmt.Sprintf("%d tickets never got a decision", len(r.pending)))
	}
	for _, tr := range r.results {
		tr.MaxWindowUse = r.checks[tr.Tenant].maxUse
		r.out.Tenants = append(r.out.Tenants, *tr)
	}
	sort.Slice(r.out.Tenants, func(i, j int) bool { return r.out.Tenants[i].Tenant < r.out.Tenants[j].Tenant })
	sort.Slice(r.out.Outcomes, func(i, j int) bool { return r.out.Outcomes[i].ID < r.out.Outcomes[j].ID })
	return r.out, nil
}

func (cfg Config) cutSides() (map[string]int, error) {
	c := cfg.Cut
	if c == nil {
		return nil, nil
	}
	if cfg.PartitionEvery > 0 {
		return nil, errors.New("sim: a scripted cut can't be combined with random partitions")
	}
	if c.At < 0 || c.For <= 0 || c.DetectAfter < 0 || c.MergeAfter < 0 {
		return nil, errors.New("sim: a cut needs At >= 0, For > 0 and no negative delays")
	}
	side := map[string]int{}
	for _, id := range NodeIDs(cfg.Nodes) {
		side[id] = 1
	}
	listed := 0
	for _, id := range c.Side {
		if s, ok := side[id]; !ok || s == 0 {
			return nil, fmt.Errorf("sim: cut side lists unknown or repeated node %q", id)
		}
		side[id] = 0
		listed++
	}
	if listed == 0 || listed == cfg.Nodes {
		return nil, errors.New("sim: a cut side must hold some but not all nodes")
	}
	return side, nil
}

func (r *run) coreConfig(n *simNode) core.Config {
	members := r.ids
	if r.cfg.EveryNodeAlone {
		members = []string{n.id}
	}
	return core.Config{
		Self:            n.id,
		Nodes:           members,
		Tenants:         r.cfg.Tenants,
		TypicalPrompt:   r.cfg.TypicalPrompt,
		SizingPrompt:    r.cfg.SizingPrompt,
		Epoch:           r.epochs.Uint64(),
		FetchDeadline:   r.cfg.FetchDeadline,
		AttemptTimeout:  r.cfg.AttemptTimeout,
		UnsafeStartFull: r.cfg.StartFullOnRestart && n.boot > 0,

		LoanTTL:            r.cfg.LoanTTL,
		LoanMargin:         r.cfg.LoanMargin,
		LoanChunk:          r.cfg.LoanChunk,
		LoanAfter:          r.cfg.LoanAfter,
		UnsafeNoQuarantine: r.cfg.NoQuarantine,
	}
}

func (r *run) boot(n *simNode, now time.Duration) error {
	c, err := core.New(r.coreConfig(n), n.local(now))
	if err != nil {
		return err
	}
	n.core, n.up, n.wakeSet = c, true, false
	n.quarUntil, n.loanBal = 0, map[string]core.Milli{}
	if r.loansOn() && !r.cfg.NoQuarantine {
		n.quarUntil = n.local(now) + r.restoreDelay(r.loanTTL())
	}
	r.net.Register(n.id, func(from string, payload []byte, at time.Duration) { r.receive(n, payload, at) })
	if r.cutDown {
		r.markAcross(n)
	}
	return nil
}

func (r *run) loanTTL() time.Duration {
	if r.cfg.LoanTTL > 0 {
		return r.cfg.LoanTTL
	}
	return core.DefaultLoanTTL
}

func (r *run) restoreDelay(ttl time.Duration) time.Duration {
	m := r.cfg.LoanMargin
	if m == 0 {
		m = core.DefaultLoanMargin
	}
	return time.Duration(float64(ttl) * (1 + m))
}

func (r *run) loansOn() bool {
	return r.cfg.LoanTTL != core.NoLoans && r.cfg.FetchDeadline != core.NoFetch && r.cfg.Nodes > 1 && !r.cfg.EveryNodeAlone
}

func (r *run) quarantined(n *simNode) bool {
	return n.local(r.sched.Now()) < n.quarUntil
}

func (r *run) loanSpend(n *simNode, tenant string, amount core.Milli, what string) {
	n.loanBal[tenant] -= amount
	if n.loanBal[tenant] < 0 {
		r.violate("loan conservation", tenant, fmt.Sprintf("node %s %s %d beyond the loans it received", n.id, what, amount))
	}
}

func (r *run) build() error {
	r.ids = NodeIDs(r.cfg.Nodes)
	rng := rand.New(rand.NewPCG(r.cfg.Seed, 0xc10c))
	for i, id := range r.ids {
		rate := 1 + r.cfg.ClockSkew*(2*rng.Float64()-1)
		if r.cfg.FixedClockRate > 0 {
			rate = r.cfg.FixedClockRate
		}
		n := &simNode{idx: i, id: id, rate: rate}
		if err := r.boot(n, 0); err != nil {
			return err
		}
		r.nodes = append(r.nodes, n)
		r.out.ClockRates = append(r.out.ClockRates, rate)
	}
	ref, err := core.New(core.Config{Self: "ref", Nodes: []string{"ref"}, Tenants: r.cfg.Tenants, TypicalPrompt: r.cfg.TypicalPrompt, SizingPrompt: r.cfg.SizingPrompt}, 0)
	if err != nil {
		return err
	}
	r.ref = ref
	skew := r.cfg.CheckerSkew
	if skew == 0 {
		skew = r.cfg.ClockSkew
	}
	r.out.CheckerSkewUsed = skew
	plans, err := core.PlanTenants(core.Config{Self: r.ids[0], Nodes: r.ids, Tenants: r.cfg.Tenants, TypicalPrompt: r.cfg.TypicalPrompt, SizingPrompt: r.cfg.SizingPrompt})
	if err != nil {
		return err
	}
	for _, p := range plans {
		r.burst[p.ID] = core.Tokens(p.Burst)
		r.checks[p.ID] = newWindowCheck(int64(core.Tokens(p.Burst)), p.TPM, skew, p.K)
		r.results[p.ID] = &TenantResult{Tenant: p.ID, K: p.K, Rejected: map[core.Reason]int{}, Admits: map[core.Reason]int{}}
	}
	return nil
}

func (r *run) exp(mean time.Duration) time.Duration {
	return time.Duration(r.faults.ExpFloat64() * float64(mean))
}

func (r *run) scheduleFaults() {
	if r.cfg.Cut != nil {
		r.scheduleCut()
	}
	if r.cfg.CrashEvery > 0 {
		for t := r.exp(r.cfg.CrashEvery); t < r.cfg.Duration; t += r.exp(r.cfg.CrashEvery) {
			victim := r.nodes[r.faults.IntN(len(r.nodes))]
			r.sched.At(t, func() { r.crash(victim) })
		}
	}
	if r.cfg.PartitionEvery > 0 && len(r.ids) > 1 {
		for t := r.exp(r.cfg.PartitionEvery); t < r.cfg.Duration; t += r.cfg.PartitionFor + r.exp(r.cfg.PartitionEvery) {
			shuffled := append([]string(nil), r.ids...)
			r.faults.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
			cut := 1 + r.faults.IntN(len(shuffled)-1)
			a, b := shuffled[:cut], shuffled[cut:]
			r.sched.At(t, func() {
				r.out.Partitions++
				r.net.Partition(a, b)
			})
			r.sched.At(t+r.cfg.PartitionFor, r.net.Heal)
		}
	}
}

func (r *run) scheduleCut() {
	c := r.cfg.Cut
	var a, b []string
	for _, id := range r.ids {
		if r.side[id] == 0 {
			a = append(a, id)
		} else {
			b = append(b, id)
		}
	}
	r.out.CutAt, r.out.HealAt = c.At, c.At+c.For
	r.out.MergedAt = r.out.HealAt
	r.sched.At(c.At, func() {
		r.out.Partitions++
		r.net.Partition(a, b)
	})
	if c.DetectAfter == 0 || c.For < c.DetectAfter {
		r.sched.At(r.out.HealAt, r.net.Heal)
		return
	}
	r.out.MergedAt += c.MergeAfter
	r.sched.At(c.At+c.DetectAfter, func() { r.setAcross(true) })
	r.sched.At(r.out.MergedAt, func() {
		r.net.Heal()
		r.setAcross(false)
	})
}

func (r *run) setAcross(down bool) {
	r.cutDown = down
	for _, n := range r.nodes {
		if n.up {
			r.markAcross(n)
		}
	}
}

func (r *run) markAcross(n *simNode) {
	for _, id := range r.ids {
		if r.side[id] != r.side[n.id] {
			n.core.SetAlive(id, !r.cutDown)
		}
	}
}

func (r *run) record(p pending, admitted bool, reason core.Reason, cross bool) {
	if r.side == nil {
		return
	}
	side := -1
	if p.node != "" {
		side = r.side[p.node]
	}
	r.out.Outcomes = append(r.out.Outcomes, Outcome{
		ID: p.req.ID, At: p.req.At, Tenant: p.req.Tenant, Node: p.node, Side: side,
		Admitted: admitted, Reason: reason, RefAllowed: p.refAllowed, Cross: cross,
	})
}

func (r *run) upCount() int {
	c := 0
	for _, n := range r.nodes {
		if n.up {
			c++
		}
	}
	return c
}

func (r *run) crash(n *simNode) {
	if !n.up || r.upCount() == 1 {
		return
	}
	now := r.sched.Now()
	r.out.Crashes++
	r.addCounters(n.core.Counters())
	r.net.Unregister(n.id)
	n.up, n.core = false, nil
	var keys []pendingKey
	for key := range r.pending {
		if key.node == n.idx && key.boot == n.boot {
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].ticket < keys[j].ticket })
	for _, key := range keys {
		p := r.pending[key]
		delete(r.pending, key)
		r.checkDeadline(n, p)
		r.reject(p, ReasonNodeDown)
	}
	n.boot++
	r.sched.At(now+r.cfg.Downtime, func() {
		if err := r.boot(n, r.sched.Now()); err != nil {
			r.violate("error", "", err.Error())
		}
	})
}

func (r *run) addCounters(c core.Counters) { AddCounters(&r.out.Counters, c) }

func AddCounters(o *core.Counters, c core.Counters) {
	dst, src := reflect.ValueOf(o).Elem(), reflect.ValueOf(c)
	for i := 0; i < dst.NumField(); i++ {
		dst.Field(i).SetInt(dst.Field(i).Int() + src.Field(i).Int())
	}
}

func (r *run) violate(kind, tenant, detail string) {
	r.out.ViolationCount++
	r.out.Kinds[kind]++
	if len(r.out.Violations) < maxRecordedViolations {
		r.out.Violations = append(r.out.Violations, Violation{At: r.sched.Now(), Tenant: tenant, Kind: kind, Detail: detail})
	}
}

func (r *run) home(tenant string) *simNode {
	h := fnv.New64a()
	h.Write([]byte(tenant))
	return r.nodes[h.Sum64()%uint64(len(r.nodes))]
}

func (r *run) pickNode(tenant string) *simNode {
	if r.cfg.Sticky > 0 && r.route.Float64() < r.cfg.Sticky {
		if n := r.home(tenant); n.up {
			return n
		}
	}
	for range r.nodes {
		n := r.nodes[r.nextNode%len(r.nodes)]
		r.nextNode++
		if n.up {
			return n
		}
	}
	return nil
}

func (r *run) arrive(req Request) {
	now := r.sched.Now()
	tr := r.results[req.Tenant]
	tr.Offered++
	refD, err := r.ref.Reserve(req.Tenant, req.Reserved, now)
	if err != nil {
		r.violate("error", req.Tenant, err.Error())
		return
	}
	if refD.Allowed {
		tr.RefAdmitted++
		r.sched.At(now+req.Service, func() {
			r.ref.Reconcile(req.Tenant, req.Reserved, req.Actual, r.sched.Now())
		})
	}
	p := pending{req: req, refAllowed: refD.Allowed}
	node := r.pickNode(req.Tenant)
	if node == nil {
		r.reject(p, ReasonNodeDown)
		return
	}
	p.node = node.id
	d, err := node.core.Reserve(req.Tenant, req.Reserved, node.local(now))
	if err != nil {
		r.violate("error", req.Tenant, err.Error())
		return
	}
	if d.Pending {
		r.pending[pendingKey{node: node.idx, boot: node.boot, ticket: d.Ticket}] = p
	} else {
		r.decide(node, p, d)
	}
	r.flush(node)
}

func (r *run) reject(p pending, reason core.Reason) {
	tr := r.results[p.req.Tenant]
	tr.Rejected[reason]++
	if p.refAllowed {
		tr.FalseRejections++
	}
	r.record(p, false, reason, false)
}

func (r *run) fetchDeadline() time.Duration {
	if r.cfg.FetchDeadline > 0 {
		return r.cfg.FetchDeadline
	}
	return core.DefaultFetchDeadline
}

func (r *run) checkDeadline(n *simNode, p pending) {
	if r.sched.Now() > n.global(n.local(p.req.At)+r.fetchDeadline()) {
		r.violate("L1 late decision", p.req.Tenant, fmt.Sprintf("node %s decided at %v a request that arrived at %v", n.id, r.sched.Now(), p.req.At))
	}
}

func (r *run) withdraw(tenant string, amount core.Milli, node string) {
	if excess := r.checks[tenant].admit(r.sched.Now(), int64(amount)); excess > 0 {
		r.violate("I3 window bound", tenant, fmt.Sprintf("withdrew %.0f milli-tokens over the bound at node %s", excess, node))
	}
}

func (r *run) useGrant(node *simNode, req Request) {
	var g *grant
	if r.using != nil {
		g = r.grants[*r.using]
	}
	if g == nil || g.used || g.tenant != req.Tenant || g.n != req.Reserved {
		r.violate("take without grant", req.Tenant, fmt.Sprintf("node %s admitted %d by take with no unused matching grant", node.id, req.Reserved))
		return
	}
	g.used = true
	r.takeAdmitted[req.Tenant] += req.Reserved
}

func (r *run) decide(node *simNode, p pending, d core.Decision) {
	if !d.Allowed {
		r.reject(p, d.Reason)
		return
	}
	now := r.sched.Now()
	req := p.req
	tr := r.results[req.Tenant]
	tr.Admitted++
	tr.Admits[d.Reason]++
	tr.AdmittedTokens += req.Reserved
	r.record(p, true, d.Reason, d.Reason == core.ReasonTake && r.using != nil && r.side != nil && r.side[r.using.holder] != r.side[node.id])
	switch d.Reason {
	case core.ReasonTake:
		r.useGrant(node, req)
	case core.ReasonLoan:
		r.loanSpend(node, req.Tenant, req.Reserved, "admitted from loans")
		r.withdraw(req.Tenant, req.Reserved, node.id)
	default:
		if r.quarantined(node) {
			r.violate("quarantine spend", req.Tenant, fmt.Sprintf("node %s admitted locally during its quarantine", node.id))
		}
		r.withdraw(req.Tenant, req.Reserved, node.id)
	}
	boot := node.boot
	r.sched.At(now+req.Service, func() { r.complete(node, boot, req) })
}

func (r *run) complete(node *simNode, boot int, req Request) {
	if !node.up || node.boot != boot {
		r.results[req.Tenant].LostReconciles++
		return
	}
	now := r.sched.Now()
	if refund := req.Reserved - req.Actual; refund > 0 {
		r.refundable[req.Tenant] += refund
	}
	local := node.local(now)
	before, holder := r.holderLevel(node, req.Tenant, local)
	s, err := node.core.Reconcile(req.Tenant, req.Reserved, req.Actual, local)
	if err != nil {
		r.violate("error", req.Tenant, err.Error())
		return
	}
	if s.Local && s.Applied > 0 {
		r.credit(req.Tenant, s.Applied)
	}
	r.checkCredit(node, req.Tenant, local, before, holder, max(req.Reserved-req.Actual, 0), "a local refund")
	owed := max(req.Actual-req.Reserved, 0)
	if owed > 0 && s.Local {
		if after, _ := r.holderLevel(node, req.Tenant, local); before-after != owed {
			r.violate("CH charge", req.Tenant, fmt.Sprintf("node %s charged %d for a request that used %d beyond its reservation", node.id, before-after, owed))
		}
	}
	r.reconciling, r.sentSettle = &req, false
	r.flush(node)
	r.reconciling = nil
	if owed > 0 && !s.Local && !s.Lost && !r.sentSettle {
		r.violate("CH charge", req.Tenant, fmt.Sprintf("node %s never forwarded the %d a request used beyond its reservation", node.id, owed))
	}
}

func (r *run) holderLevel(n *simNode, tenant string, local time.Duration) (core.Milli, bool) {
	for _, st := range n.core.Stats(local) {
		if st.Tenant == tenant {
			return st.Level, st.Holder
		}
	}
	return 0, false
}

func (r *run) checkCredit(n *simNode, tenant string, local time.Duration, before core.Milli, wasHolder bool, bound core.Milli, what string) {
	for _, st := range n.core.Stats(local) {
		if st.Tenant != tenant || !st.Holder {
			continue
		}
		if st.Level > st.Capacity-st.Lent {
			r.violate("I2 overfill after credit", tenant, fmt.Sprintf("node %s level %d > capacity %d - lent %d right after %s", n.id, st.Level, st.Capacity, st.Lent, what))
		}
		if wasHolder && st.Level-before > bound {
			r.violate("CB credit bound", tenant, fmt.Sprintf("node %s level rose %d, more than the %d that %s carries", n.id, st.Level-before, bound, what))
		}
	}
}

func (r *run) returnBound(n *simNode, m wire.Msg) core.Milli {
	rec := r.loans[loanKey{lender: n.id, ep: m.ToEp, loan: m.Loan}]
	if rec == nil || rec.returned {
		return 0
	}
	rec.returned = true
	return max(min(core.Milli(m.R), rec.a), 0)
}

func (r *run) credit(tenant string, amount core.Milli) {
	tr := r.results[tenant]
	if r.settling != nil {
		if r.settled[*r.settling] {
			r.violate("I4r settle applied twice", tenant, fmt.Sprintf("node %s credited settle %d from %s again", r.settling.holder, r.settling.seq, r.settling.from))
		}
		r.settled[*r.settling] = true
	}
	tr.CreditedTokens += amount
	r.checks[tenant].credit(r.sched.Now(), int64(amount))
	allowed := r.refundable[tenant] + r.granted[tenant] - r.takeAdmitted[tenant]
	if tr.CreditedTokens > allowed {
		r.violate("I4r refund conservation", tenant, fmt.Sprintf("credited %d > refunds owed %d plus unused grants", tr.CreditedTokens, allowed))
	}
}

func (r *run) receive(n *simNode, payload []byte, at time.Duration) {
	m, err := wire.Decode(payload)
	if err != nil {
		r.out.BadPayloads++
		return
	}
	if m.Ty == wire.TakeResp && m.OK {
		r.using = &grantKey{holder: m.From, holderEp: m.Ep, to: n.id, reEp: m.ReEp, re: m.Re}
	}
	if m.Ty == wire.Settle {
		r.settling = &settleKey{holder: n.id, from: m.From, ep: m.Ep, seq: m.Seq}
	}
	before := n.core.Counters()
	local := n.local(at)
	var lvl core.Milli
	var holder bool
	if m.Ty == wire.Settle || m.Ty == wire.LoanReturn {
		lvl, holder = r.holderLevel(n, m.T, local)
	}
	n.core.Receive(m, local)
	switch m.Ty {
	case wire.Settle:
		r.checkCredit(n, m.T, local, lvl, holder, max(core.Milli(m.D), 0), "a settle")
	case wire.LoanReturn:
		r.checkCredit(n, m.T, local, lvl, holder, r.returnBound(n, m), "a loan_return")
	}
	if after := n.core.Counters(); m.Ty == wire.LoanGrant && m.OK && (after.LoansAccepted > before.LoansAccepted || after.LateLoanGrants > before.LateLoanGrants) {
		if rec := r.loans[loanKey{lender: m.From, ep: m.Ep, loan: m.Loan}]; rec != nil && !rec.accepted {
			rec.accepted = true
			n.loanBal[rec.tenant] += rec.a
		}
		if p, ok := n.core.Plan(m.T); ok && after.LoansAccepted > before.LoansAccepted && !p.IsHolder(n.id) {
			r.out.NonHolderLoans++
		}
	}
	r.flush(n)
	r.using, r.settling = nil, nil
}

func (r *run) flush(n *simNode) {
	now := r.sched.Now()
	rd := n.core.Drain()
	for _, c := range rd.Credits {
		r.credit(c.Tenant, c.Amount)
	}
	for _, o := range rd.Out {
		if o.Msg.OK && (o.Msg.Ty == wire.TakeResp || o.Msg.Ty == wire.LoanGrant) && r.quarantined(n) {
			r.violate("quarantine spend", o.Msg.T, fmt.Sprintf("node %s granted a %s during its quarantine", n.id, o.Msg.Ty))
		}
		switch {
		case o.Msg.Ty == wire.LoanReturn:
			r.loanSpend(n, o.Msg.T, core.Milli(o.Msg.R), "returned")
		case o.Msg.Ty == wire.LoanReq:
			r.sched.At(n.global(n.local(now)+r.loanTTL())-1, r.checkSplit)
		case o.Msg.Ty == wire.LoanGrant && o.Msg.OK:
			if key := (loanKey{lender: n.id, ep: o.Msg.Ep, loan: o.Msg.Loan}); r.loans[key] == nil {
				r.loans[key] = &loanRec{tenant: o.Msg.T, a: core.Milli(o.Msg.A)}
			}
			r.sched.At(n.global(n.local(now)+r.restoreDelay(time.Duration(o.Msg.TTL)*time.Millisecond))+1, r.checkSplit)
		case o.Msg.Ty == wire.Settle && r.reconciling != nil:
			r.sentSettle = true
			if req := r.reconciling; o.Msg.T != req.Tenant || core.Milli(o.Msg.D) != req.Reserved-req.Actual {
				r.violate("I4r forwarded settle", req.Tenant, fmt.Sprintf("node %s forwarded settle{t: %s, d: %d} for a %s request with reserved - actual = %d", n.id, o.Msg.T, o.Msg.D, req.Tenant, req.Reserved-req.Actual))
			}
		}
		if o.Msg.Ty == wire.TakeResp && o.Msg.OK {
			key := grantKey{holder: n.id, holderEp: o.Msg.Ep, to: o.To, reEp: o.Msg.ReEp, re: o.Msg.Re}
			if _, seen := r.grants[key]; !seen {
				r.grants[key] = &grant{tenant: o.Msg.T, n: core.Milli(o.Msg.N)}
				r.granted[o.Msg.T] += core.Milli(o.Msg.N)
				r.withdraw(o.Msg.T, core.Milli(o.Msg.N), n.id)
			}
		}
		b, err := wire.Encode(o.Msg)
		if err != nil {
			r.violate("encode", o.Msg.T, err.Error())
			continue
		}
		r.net.Send(now, n.id, o.To, b)
	}
	for _, d := range rd.Done {
		key := pendingKey{node: n.idx, boot: n.boot, ticket: d.Ticket}
		p, ok := r.pending[key]
		if !ok {
			r.violate("unknown ticket", d.Tenant, fmt.Sprintf("node %s ticket %d", n.id, d.Ticket))
			continue
		}
		delete(r.pending, key)
		r.checkDeadline(n, p)
		r.decide(n, p, d.Decision)
	}
	if at, ok := n.core.NextWake(); ok {
		g := n.global(at)
		if !n.wakeSet || g < n.wakeAt {
			n.wakeSet, n.wakeAt = true, g
			boot := n.boot
			r.sched.At(g, func() { r.wake(n, boot, g) })
		}
	}
}

func (r *run) wake(n *simNode, boot int, at time.Duration) {
	if !n.up || n.boot != boot {
		return
	}
	if n.wakeAt == at {
		n.wakeSet = false
	}
	n.core.Expire(n.local(r.sched.Now()))
	r.flush(n)
}

func (r *run) checkSplit() {
	now := r.sched.Now()
	total := map[string]core.Milli{}
	for _, n := range r.nodes {
		if !n.up {
			continue
		}
		for _, st := range n.core.Stats(n.local(now)) {
			total[st.Tenant] += st.LoanCap
			if st.LoanTokens > st.LoanCap {
				r.violate("I2 loan overfill", st.Tenant, fmt.Sprintf("node %s loan tokens %d > loan capacity %d", n.id, st.LoanTokens, st.LoanCap))
			}
			if !st.Holder {
				continue
			}
			if !r.quarantined(n) {
				total[st.Tenant] += st.Capacity - st.Lent
			}
			if st.Level > st.Capacity-st.Lent {
				r.violate("I2 bucket overfill", st.Tenant, fmt.Sprintf("node %s level %d > capacity %d - lent %d", n.id, st.Level, st.Capacity, st.Lent))
			}
		}
	}
	for _, t := range r.cfg.Tenants {
		if c := total[t.ID]; c > r.burst[t.ID] {
			r.violate("I1 capacity", t.ID, fmt.Sprintf("sum of holder capacity %d > burst %d", c, r.burst[t.ID]))
		}
	}
}

func (res Result) Table() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%-14s %3s %8s %8s %6s %9s %10s %8s %13s %11s %14s %10s %13s %8s\n",
		"tenant", "k", "offered", "admit_C", "take", "admit_ref", "false_rej", "fr_rate", "fetch_needed", "over_quota", "fetch_timeout", "node_down", "unadmittable", "max_use")
	for _, t := range res.Tenants {
		rate := 0.0
		if t.Offered > 0 {
			rate = 100 * float64(t.FalseRejections) / float64(t.Offered)
		}
		fmt.Fprintf(&b, "%-14s %3d %8d %8d %6d %9d %10d %7.1f%% %13d %11d %14d %10d %13d %8.3f\n",
			t.Tenant, t.K, t.Offered, t.Admitted, t.Admits[core.ReasonTake], t.RefAdmitted, t.FalseRejections, rate,
			t.Rejected[core.ReasonFetchNeeded], t.Rejected[core.ReasonOverQuota], t.Rejected[core.ReasonFetchTimeout],
			t.Rejected[ReasonNodeDown], t.Rejected[core.ReasonUnadmittable], t.MaxWindowUse)
	}
	fmt.Fprintf(&b, "requests=%d events=%d violations=%d", res.Requests, res.Events, res.ViolationCount)
	return b.String()
}
