"""Overshoot analysis for one experiment run (#31), from the merged gateway logs.

    python3 experiments/analyze.py <raw run dir> --out <results run dir> [--meta meta.json]
        [--summary results/summary.csv] [--tenants config/tenants.yaml] [--baseline <csv>]

Reads from the raw run dir: gw-*.jsonl (gateway request logs, required), loadgen.csv (client
view, optional) and faults.jsonl (fault times, optional). Writes into --out:

- analysis.csv:   one row per tenant plus an ALL row: overshoot, false rejections, latency,
                  throughput;
- by_node.csv:    the same counts per (node, tenant), e.g. for the two sides of a partition;
- timeseries.csv: per tenant per second, for plots;
- faults.csv:     one row per fault with its recovery time;

and appends the ALL row (plus run metadata) to --summary.

Overshoot and false rejections are scored against a "shadow" bucket per tenant: one global
token bucket with the limiters' own rules (refill at tpm/60 per second, capacity burst, reserve
input_est + max_tokens at admission, reconcile to the actual tokens when the request ends,
a refund never past burst). It is replayed over every gateway's requests in time order.

- Overshoot: a request a gateway admitted while the shadow bucket did not have its
  reservation. Its actual tokens count as overshoot tokens and it is NOT charged to the shadow
  bucket: the ideal limiter would have turned it away, so that quota stays available for later
  requests. (Charging it would leave the bucket in debt and make every later request look
  like overshoot too.) So overshoot_tokens >= used_tokens - allowed_tokens always holds.
- False rejection: a request a gateway rejected (429, or 503 when the limiter errored and fails
  closed) while quota was left. This uses a second shadow bucket, charged with everything the
  gateways admitted (overshoot included) plus each false rejection, since the ideal limiter
  would have admitted it. So one spare token excuses only one rejection, and false-rejection
  tokens stay within the quota the run left unused. (A rejected request's size is the trace's,
  from loadgen.csv, or else its full reservation.)
- A perfect single global limiter scores 0 on both. Requests whose reservation exceeds burst
  can never be admitted; they are counted as oversize, not as false rejections.
- --slack-ms forgives timing noise: a request counts only if the shortfall (or the spare room)
  is more than tpm/60 * slack tokens. The log's admit_ts is a few ms before the real Reserve.

Percentiles use the nearest-rank rule of cmd/loadgen's summary. Standard library only.
"""

import argparse
import csv
import glob
import heapq
import json
import math
import os
import statistics
import sys
from datetime import datetime, timezone

# Gateway log results (docs/metrics.md).
SERVED = {"admitted", "admitted_fail_open", "worker_error"}  # used tokens
REJECTED = {"rejected_quota", "rejected_limiter_error"}  # turned away by the limiter path
# loadgen outcomes that mean the client did not get an answer (a crash, no backend, ...).
CLIENT_ERRORS = {"http_error", "stream_incomplete", "transport_error", "timeout"}

ALL = "ALL"

TENANT_FIELDS = [
    "tenant", "tpm", "burst", "span_s",
    "requests", "served", "admitted_fail_open", "rejected_quota", "rejected_limiter_error",
    "other",
    "used_tokens", "allowed_tokens", "shadow_charged_tokens",
    "overshoot_requests", "overshoot_tokens", "overshoot_pct",
    "false_rejections", "false_rejection_tokens", "false_rejection_frac", "oversize_rejections",
    "used_tpm_peak_60s", "admitted_rps", "used_tokens_per_min",
    "gw_ttft_p50_ms", "gw_ttft_p95_ms", "gw_ttft_p99_ms",
    "gw_total_p50_ms", "gw_total_p95_ms", "gw_total_p99_ms",
    "client_sent", "client_ok", "client_429", "client_errors",
    "client_ttft_p50_ms", "client_ttft_p99_ms", "client_total_p50_ms", "client_total_p99_ms",
]

NODE_FIELDS = [
    "node", "tenant", "requests", "served", "rejected", "used_tokens",
    "overshoot_requests", "overshoot_tokens", "false_rejections", "false_rejection_tokens",
]

TS_FIELDS = [
    "t_s", "tenant", "requests", "served", "rejected", "overshoot_requests", "overshoot_tokens",
    "false_rejections", "used_tokens", "used_60s", "tpm", "shadow_tokens", "client_errors",
]

FAULT_FIELDS = [
    "fault", "target", "ok", "t_s", "first_unhealthy_s", "recovered_s", "recovery_s",
    "unhealthy_bins",
]

META_FIELDS = [
    "run_id", "strategy", "scenario", "gateways", "time_scale", "speed", "max_tokens",
    "trace_start_s", "trace_duration_s", "rep", "wall_s",
]

SUMMARY_FIELDS = META_FIELDS + [
    "requests", "served", "rejected_quota", "rejected_limiter_error", "used_tokens",
    "allowed_tokens", "overshoot_tokens", "overshoot_pct", "overshoot_requests",
    "false_rejections", "false_rejection_frac", "oversize_rejections",
    "admitted_rps", "used_tokens_per_min",
    "gw_ttft_p50_ms", "gw_ttft_p99_ms", "gw_total_p50_ms", "gw_total_p99_ms",
    "added_gw_ttft_p50_ms", "added_gw_ttft_p99_ms",
    "client_errors", "max_recovery_s", "clock_offset_ms", "git_commit",
]


# ---------------------------------------------------------------- tenants.yaml (stdlib only)

def parse_yaml_maps(text):
    """Parse the subset of YAML config/tenants.yaml uses: nested maps of scalars, # comments."""
    root = {}
    stack = [(-1, root)]  # (indent, map)
    for raw in text.splitlines():
        line = raw.split("#", 1)[0].rstrip()
        if not line.strip():
            continue
        indent = len(line) - len(line.lstrip(" "))
        key, sep, value = line.strip().partition(":")
        if not sep:
            raise ValueError(f"tenants: cannot parse line: {raw!r}")
        while stack[-1][0] >= indent:
            stack.pop()
        parent = stack[-1][1]
        value = value.strip()
        if value == "":
            parent[key] = {}
            stack.append((indent, parent[key]))
        else:
            value = value.strip("'\"")
            parent[key] = int(value) if value.lstrip("-").isdigit() else value
    return root


def load_tenants(path):
    """tenant -> (tpm, burst), with burst defaulting to tpm as in config.Load."""
    doc = parse_yaml_maps(read_text(path))
    out = {}
    for tid, t in (doc.get("tenants") or {}).items():
        tpm = int(t["tpm"])
        out[tid] = (tpm, int(t.get("burst", tpm)))
    if not out:
        raise ValueError(f"no tenants in {path}")
    return out


# ---------------------------------------------------------------- helpers

def pct(xs, q):
    """Nearest-rank quantile of xs (unsorted), the rule of cmd/loadgen's summary. NaN if empty."""
    if not xs:
        return math.nan
    xs = sorted(xs)
    i = int(q * len(xs) + 0.5) - 1
    return xs[min(max(i, 0), len(xs) - 1)]


def fmt(x, nd=3):
    if x is None:
        return ""
    if isinstance(x, float):
        return "" if math.isnan(x) else round(x, nd)
    return x


def parse_docker_ts(s):
    """Docker's RFC 3339 time with nanoseconds -> Unix ns, or None."""
    if not s or s.startswith("0001-"):
        return None
    s = s.strip()
    if s.endswith("Z"):
        s, off = s[:-1], 0
    elif len(s) > 6 and s[-6] in "+-" and s[-3] == ":":
        sign = 1 if s[-6] == "+" else -1
        off = sign * (int(s[-5:-3]) * 3600 + int(s[-2:]) * 60)
        s = s[:-6]
    else:
        off = 0
    base, _, frac = s.partition(".")
    dt = datetime.strptime(base, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    ns = int((frac + "000000000")[:9]) if frac else 0
    return (int(dt.timestamp()) - off) * 1_000_000_000 + ns


def read_text(path):
    with open(path) as f:
        return f.read()


def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def read_jsonl(paths):
    out = []
    for p in paths:
        with open(p) as f:
            for line in f:
                line = line.strip()
                if line:
                    out.append(json.loads(line))
    return out


# ---------------------------------------------------------------- shadow bucket

class Shadow:
    """One tenant's ideal global token bucket (the rules of limiter/stub)."""

    def __init__(self, tpm, burst, t0_ns):
        self.rate = tpm / 60e9  # tokens per ns
        self.burst = float(burst)
        self.tokens = float(burst)  # starts full; run.sh waits for the real buckets to refill
        self.last = t0_ns

    def refill(self, ts):
        if ts > self.last:
            self.tokens = min(self.burst, self.tokens + (ts - self.last) * self.rate)
            self.last = ts


def score(logs, tenants, slack_ms, client=()):
    """Replays two shadow buckets per tenant over every request the gateways decided, in
    admission order, and sets on each log entry: _overshoot, _false_rej, _oversize, and
    _fr_tokens (what a false rejection would have used). Returns (tokens charged to the
    overshoot bucket for served requests, overshoot-bucket level samples) per tenant.

    - Overshoot bucket: charged with each request a gateway admitted, if it fits; one that
      doesn't is overshoot and is not charged (the ideal limiter would have refused it, so the
      quota stays for later requests). Hence overshoot_tokens >= used - allowed.
    - False-rejection bucket: charged with every request a gateway admitted (overshoot too, so it
      can go below 0) and with every rejection it scores as false, since the ideal limiter would
      have admitted that one. Everything it charges comes out of the same quota, so
      false-rejection tokens stay within the quota the run left unused, and each spare token
      excuses one rejection only.

    A rejected request's size is input_est + min(trace output, max_tokens) from loadgen.csv, or
    else the full reservation; its duration is the tenant's median for served requests."""
    t0 = min(e["admit_ts"] for e in logs)
    over = {t: Shadow(tpm, burst, t0) for t, (tpm, burst) in tenants.items()}
    fr = {t: Shadow(tpm, burst, t0) for t, (tpm, burst) in tenants.items()}
    charged = {t: 0 for t in tenants}
    levels = {t: [] for t in tenants}  # (ts, overshoot-bucket tokens) after each event

    sizes = {r["request_id"]: int(r["output_tokens"])
             for r in client if r.get("request_id") and r.get("output_tokens")}
    durs = {}
    for e in logs:
        if e["result"] in SERVED:
            durs.setdefault(e["tenant"], []).append(e["end_ts"] - e["admit_ts"])
    all_durs = [d for v in durs.values() for d in v]
    med_all = statistics.median(all_durs) if all_durs else 0
    med = {t: statistics.median(v) for t, v in durs.items()}

    events = []  # (admit_ts, entry); ends at the same instant are drained first
    for e in logs:
        e["_overshoot"] = e["_false_rej"] = e["_oversize"] = False
        e["_fr_tokens"] = 0
        if e["tenant"] in over and (e["result"] in SERVED or e["result"] in REJECTED):
            events.append((e["admit_ts"], e))
    events.sort(key=lambda x: x[0])

    ends = []  # heap of (end_ts, seq, tenant, bucket, want, actual, count_as_charged)
    seq = 0

    def reserve(sh, t, ts, end, want, actual, count):
        nonlocal seq
        sh.tokens -= want
        if count:
            charged[t] += want
        seq += 1
        heapq.heappush(ends, (max(end, ts), seq, t, sh, want, actual, count))

    def drain(until):
        while ends and ends[0][0] <= until:
            ts, _, t, sh, want, actual, count = heapq.heappop(ends)
            sh.refill(ts)
            sh.tokens = min(sh.burst, sh.tokens + want - actual)
            if count:
                charged[t] += actual - want  # completes the charge to `actual`
                levels[t].append((ts, sh.tokens))

    for ts, e in events:
        drain(ts)
        t = e["tenant"]
        ob, fb = over[t], fr[t]
        ob.refill(ts)
        fb.refill(ts)
        want = e["input_est"] + e["max_tokens"]
        slack = ob.rate * slack_ms * 1e6
        if e["result"] in SERVED:
            actual = e["actual_input"] + e["actual_output"]
            if ob.tokens < want - slack:
                e["_overshoot"] = True
            else:
                reserve(ob, t, ts, e["end_ts"], want, actual, True)
            reserve(fb, t, ts, e["end_ts"], want, actual, False)
        elif want > ob.burst:
            e["_oversize"] = True
        elif fb.tokens >= want + slack:
            e["_false_rej"] = True
            out = sizes.get(e["request_id"])
            actual = want if out is None else e["input_est"] + min(out, e["max_tokens"])
            e["_fr_tokens"] = actual
            reserve(fb, t, ts, ts + int(med.get(t, med_all)), want, actual, False)
        levels[t].append((ts, ob.tokens))
    drain(float("inf"))
    return charged, levels


# ---------------------------------------------------------------- analysis

def bins_of(ts, t0, bin_ns):
    return int((ts - t0) // bin_ns)


def recovery(fault_bin, bins_unhealthy, bins_requests, n_bins, window, min_reqs):
    """First bin b >= fault_bin starting `window` healthy bins with >= min_reqs requests in
    them. Returns (first_unhealthy_bin or None, b or None, unhealthy bins in [fault_bin, b))."""
    first_bad = next((b for b in range(fault_bin, n_bins) if bins_unhealthy[b]), None)
    for b in range(max(fault_bin, 0), n_bins - window + 1):
        w = range(b, b + window)
        if not any(bins_unhealthy[i] for i in w) and sum(bins_requests[i] for i in w) >= min_reqs:
            bad = sum(1 for i in range(max(fault_bin, 0), b) if bins_unhealthy[i])
            return first_bad, b, bad
    return first_bad, None, None


def baseline_ttft(path, meta):
    """Median no-limiter gateway ttft P50/P99 for the same N, speed and time scale (#28)."""
    if not path or not os.path.exists(path) or not meta:
        return math.nan, math.nan
    rows = [r for r in read_csv(path)
            if str(r.get("gateways")) == str(meta.get("gateways"))
            and str(r.get("speed")) == str(meta.get("speed"))
            and str(r.get("time_scale")) == str(meta.get("time_scale"))]
    p50 = [float(r["gw_ttft_p50_ms"]) for r in rows if r.get("gw_ttft_p50_ms")]
    p99 = [float(r["gw_ttft_p99_ms"]) for r in rows if r.get("gw_ttft_p99_ms")]
    return (statistics.median(p50) if p50 else math.nan,
            statistics.median(p99) if p99 else math.nan)


def analyze(raw, tenants, meta=None, slack_ms=50, bin_s=1, window_s=10, min_reqs=5,
            baseline=None):
    logs = read_jsonl(sorted(glob.glob(os.path.join(raw, "gw-*.jsonl"))))
    if not logs:
        raise SystemExit(f"analyze: no gateway log lines in {raw}/gw-*.jsonl")
    lg_path = os.path.join(raw, "loadgen.csv")
    client = read_csv(lg_path) if os.path.exists(lg_path) else []
    f_path = os.path.join(raw, "faults.jsonl")
    faults = read_jsonl([f_path]) if os.path.exists(f_path) else []

    charged, levels = score(logs, tenants, slack_ms, client)

    t0 = min(e["admit_ts"] for e in logs)
    t_end = max(max(e["end_ts"], e["admit_ts"]) for e in logs)
    span_s = max((t_end - t0) / 1e9, 1e-9)
    bin_ns = int(bin_s * 1e9)
    n_bins = bins_of(t_end, t0, bin_ns) + 1
    names = sorted(tenants) + [ALL]

    # ---- per-second series
    def zeros():
        return [0] * n_bins
    series = {t: {k: zeros() for k in ("requests", "served", "rejected", "overshoot_requests",
                                        "overshoot_tokens", "false_rejections", "used_tokens",
                                        "client_errors")} for t in names}
    for e in logs:
        t = e["tenant"]
        b = bins_of(e["admit_ts"], t0, bin_ns)
        for key in (t, ALL) if t in tenants else (ALL,):
            s = series[key]
            s["requests"][b] += 1
            if e["result"] in SERVED:
                s["served"][b] += 1
                be = min(bins_of(e["end_ts"], t0, bin_ns), n_bins - 1)
                s["used_tokens"][be] += e["actual_input"] + e["actual_output"]
            if e["result"] in REJECTED:
                s["rejected"][b] += 1
            if e["_overshoot"]:
                s["overshoot_requests"][b] += 1
                s["overshoot_tokens"][b] += e["actual_input"] + e["actual_output"]
            if e["_false_rej"]:
                s["false_rejections"][b] += 1
    for r in client:
        if r["outcome"] in CLIENT_ERRORS and r.get("send_ts"):
            b = bins_of(int(r["send_ts"]), t0, bin_ns)
            if 0 <= b < n_bins:
                series[ALL]["client_errors"][b] += 1
                if r["tenant"] in series:
                    series[r["tenant"]]["client_errors"][b] += 1

    # shadow level at the end of each bin
    shadow_end = {t: [math.nan] * n_bins for t in tenants}
    for t in tenants:
        lv = levels[t]
        i, cur = 0, float(tenants[t][1])
        for b in range(n_bins):
            edge = t0 + (b + 1) * bin_ns
            while i < len(lv) and lv[i][0] < edge:
                cur = lv[i][1]
                i += 1
            shadow_end[t][b] = cur

    def rolling(xs, w):
        out, acc = [], 0
        for i, x in enumerate(xs):
            acc += x
            if i >= w:
                acc -= xs[i - w]
            out.append(acc)
        return out
    w60 = max(1, int(round(60 / bin_s)))
    used60 = {t: rolling(series[t]["used_tokens"], w60) for t in names}

    ts_rows = []
    for b in range(n_bins):
        for t in names:
            s = series[t]
            ts_rows.append({
                "t_s": round(b * bin_s, 3), "tenant": t,
                **{k: s[k][b] for k in ("requests", "served", "rejected", "overshoot_requests",
                                        "overshoot_tokens", "false_rejections", "used_tokens",
                                        "client_errors")},
                "used_60s": used60[t][b],
                "tpm": tenants[t][0] if t in tenants else sum(v[0] for v in tenants.values()),
                "shadow_tokens": fmt(shadow_end[t][b], 1) if t in tenants else "",
            })

    # ---- per tenant
    def by_tenant(t):
        return [e for e in logs if t == ALL or e["tenant"] == t]

    lg_by = {t: [r for r in client if t == ALL or r["tenant"] == t] for t in names}
    rows = []
    for t in names:
        es = by_tenant(t)
        served = [e for e in es if e["result"] in SERVED]
        used = sum(e["actual_input"] + e["actual_output"] for e in served)
        if t == ALL:
            tpm = sum(v[0] for v in tenants.values())
            burst = sum(v[1] for v in tenants.values())
            ch = sum(charged.values())
        else:
            tpm, burst = tenants[t]
            ch = charged[t]
        allowed = burst + tpm * span_s / 60
        over = [e for e in es if e["_overshoot"]]
        over_tok = sum(e["actual_input"] + e["actual_output"] for e in over)
        rej = [e for e in es if e["result"] in REJECTED]
        fr = [e for e in rej if e["_false_rej"]]
        adm = [e for e in es if e["result"] == "admitted"]
        g_ttft = [e["ttft_ms"] for e in adm if e.get("ttft_ms", 0) > 0]
        g_total = [e["total_ms"] for e in adm]
        lg = lg_by[t]
        ok = [r for r in lg if r["outcome"] == "ok"]
        c_ttft = [float(r["ttft_ms"]) for r in ok]
        c_total = [float(r["total_ms"]) for r in ok]
        rows.append({
            "tenant": t, "tpm": tpm, "burst": burst, "span_s": round(span_s, 3),
            "requests": len(es), "served": len(served),
            "admitted_fail_open": sum(1 for e in es if e["result"] == "admitted_fail_open"),
            "rejected_quota": sum(1 for e in es if e["result"] == "rejected_quota"),
            "rejected_limiter_error": sum(1 for e in es if e["result"] == "rejected_limiter_error"),
            "other": sum(1 for e in es if e["result"] not in SERVED | REJECTED),
            "used_tokens": used, "allowed_tokens": round(allowed),
            "shadow_charged_tokens": ch,
            "overshoot_requests": len(over), "overshoot_tokens": over_tok,
            "overshoot_pct": fmt(100 * over_tok / allowed, 2),
            "false_rejections": len(fr),
            "false_rejection_tokens": sum(e["_fr_tokens"] for e in fr),
            "false_rejection_frac": fmt(len(fr) / len(rej), 4) if rej else "",
            "oversize_rejections": sum(1 for e in rej if e["_oversize"]),
            "used_tpm_peak_60s": max(used60[t]) if span_s >= 60 else "",
            "admitted_rps": fmt(len(served) / span_s, 3),
            "used_tokens_per_min": fmt(used / span_s * 60, 1),
            "gw_ttft_p50_ms": fmt(pct(g_ttft, .50)), "gw_ttft_p95_ms": fmt(pct(g_ttft, .95)),
            "gw_ttft_p99_ms": fmt(pct(g_ttft, .99)),
            "gw_total_p50_ms": fmt(pct(g_total, .50)), "gw_total_p95_ms": fmt(pct(g_total, .95)),
            "gw_total_p99_ms": fmt(pct(g_total, .99)),
            "client_sent": sum(1 for r in lg if r.get("send_ts")),
            "client_ok": len(ok),
            "client_429": sum(1 for r in lg if r["outcome"] == "rejected_429"),
            "client_errors": sum(1 for r in lg if r["outcome"] in CLIENT_ERRORS),
            "client_ttft_p50_ms": fmt(pct(c_ttft, .50)), "client_ttft_p99_ms": fmt(pct(c_ttft, .99)),
            "client_total_p50_ms": fmt(pct(c_total, .50)),
            "client_total_p99_ms": fmt(pct(c_total, .99)),
        })

    # ---- per node
    node_rows = []
    nodes = sorted({e["node_id"] for e in logs}, key=lambda n: (len(n), n))
    for n in nodes:
        for t in names:
            es = [e for e in logs if e["node_id"] == n and (t == ALL or e["tenant"] == t)]
            if not es:
                continue
            node_rows.append({
                "node": n, "tenant": t, "requests": len(es),
                "served": sum(1 for e in es if e["result"] in SERVED),
                "rejected": sum(1 for e in es if e["result"] in REJECTED),
                "used_tokens": sum(e["actual_input"] + e["actual_output"]
                                   for e in es if e["result"] in SERVED),
                "overshoot_requests": sum(1 for e in es if e["_overshoot"]),
                "overshoot_tokens": sum(e["actual_input"] + e["actual_output"]
                                        for e in es if e["_overshoot"]),
                "false_rejections": sum(1 for e in es if e["_false_rej"]),
                "false_rejection_tokens": sum(e["_fr_tokens"] for e in es if e["_false_rej"]),
            })

    # ---- faults and recovery
    s = series[ALL]
    unhealthy = [s["overshoot_requests"][b] > 0 or s["false_rejections"][b] > 0
                 or s["client_errors"][b] > 0 for b in range(n_bins)]
    window = max(1, int(round(window_s / bin_s)))
    fault_rows = []
    for f in faults:
        if f.get("fault") == "schedule-start":
            continue
        ts = parse_docker_ts(f.get("docker_ts")) or f["ts_ns"]
        fb = bins_of(ts, t0, bin_ns)
        first_bad, rec, bad = recovery(fb, unhealthy, s["requests"], n_bins, window, min_reqs)
        t_s = (ts - t0) / 1e9
        if rec is None:
            rec_s = rec_abs = ""
        else:
            rec_abs = round(rec * bin_s, 3)
            rec_s = 0.0 if first_bad is None or first_bad >= rec else round(max(0.0, rec * bin_s - t_s), 3)
        fault_rows.append({
            "fault": f.get("fault"), "target": f.get("target"),
            "ok": str(f.get("ok")).lower(),
            "t_s": round(t_s, 3),
            "first_unhealthy_s": "" if first_bad is None else round(first_bad * bin_s, 3),
            "recovered_s": rec_abs, "recovery_s": rec_s,
            "unhealthy_bins": "" if bad is None else bad,
        })

    # ---- clock offset: gateway admit_ts - client send_ts, joined on request_id
    sends = {r["request_id"]: int(r["send_ts"]) for r in client if r.get("request_id") and r.get("send_ts")}
    offs = [(e["admit_ts"] - sends[e["request_id"]]) / 1e6 for e in logs if e["request_id"] in sends]
    clock_offset = statistics.median(offs) if offs else math.nan

    b50, b99 = baseline_ttft(baseline, meta)
    allrow = rows[-1]
    recs = [r["recovery_s"] for r in fault_rows if r["recovery_s"] != ""]
    meta = meta or {}
    summary = {
        **{k: meta.get(k, "") for k in META_FIELDS},
        **{k: allrow[k] for k in SUMMARY_FIELDS if k in allrow},
        "added_gw_ttft_p50_ms": fmt(allrow["gw_ttft_p50_ms"] - b50) if allrow["gw_ttft_p50_ms"] != "" and not math.isnan(b50) else "",
        "added_gw_ttft_p99_ms": fmt(allrow["gw_ttft_p99_ms"] - b99) if allrow["gw_ttft_p99_ms"] != "" and not math.isnan(b99) else "",
        "max_recovery_s": max(recs) if recs else ("not_recovered" if fault_rows else ""),
        "clock_offset_ms": fmt(clock_offset),
        "git_commit": meta.get("git_commit", ""),
    }
    return {"analysis": rows, "by_node": node_rows, "timeseries": ts_rows,
            "faults": fault_rows, "summary": summary}


def write_csv(path, fields, rows):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def append_summary(path, row):
    """Adds row to the summary CSV, replacing any earlier row with the same run_id."""
    rows = []
    if os.path.exists(path):
        rows = [r for r in read_csv(path) if r.get("run_id") != str(row.get("run_id"))]
    rows.append(row)
    write_csv(path, SUMMARY_FIELDS, [{k: r.get(k, "") for k in SUMMARY_FIELDS} for r in rows])


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("raw", help="raw run dir with gw-*.jsonl, loadgen.csv, faults.jsonl")
    p.add_argument("--out", required=True, help="dir for analysis.csv and the other outputs")
    p.add_argument("--meta", help="meta.json written by run.sh")
    p.add_argument("--summary", help="summary CSV to add this run's row to")
    p.add_argument("--tenants", default="config/tenants.yaml")
    p.add_argument("--baseline", default="experiments/baseline/results/summary.csv",
                   help="no-limiter baseline summary (#28), for added latency")
    p.add_argument("--slack-ms", type=float, default=50)
    p.add_argument("--bin-s", type=float, default=1)
    p.add_argument("--recovery-window-s", type=float, default=10)
    p.add_argument("--recovery-min-requests", type=int, default=5)
    a = p.parse_args(argv)

    meta = json.loads(read_text(a.meta)) if a.meta else None
    res = analyze(a.raw, load_tenants(a.tenants), meta, a.slack_ms, a.bin_s,
                  a.recovery_window_s, a.recovery_min_requests, a.baseline)
    os.makedirs(a.out, exist_ok=True)
    write_csv(os.path.join(a.out, "analysis.csv"), TENANT_FIELDS, res["analysis"])
    write_csv(os.path.join(a.out, "by_node.csv"), NODE_FIELDS, res["by_node"])
    write_csv(os.path.join(a.out, "timeseries.csv"), TS_FIELDS, res["timeseries"])
    write_csv(os.path.join(a.out, "faults.csv"), FAULT_FIELDS, res["faults"])
    if a.summary:
        append_summary(a.summary, res["summary"])

    r = res["analysis"][-1]
    print(f"overshoot {r['overshoot_tokens']} tokens ({r['overshoot_pct']}% of allowed), "
          f"{r['overshoot_requests']} requests; false rejections {r['false_rejections']} "
          f"of {r['rejected_quota'] + r['rejected_limiter_error']} rejected; "
          f"gw ttft P50/P99 {r['gw_ttft_p50_ms']}/{r['gw_ttft_p99_ms']} ms; "
          f"{r['admitted_rps']} admitted/s", file=sys.stderr)
    for f in res["faults"]:
        rec = "not recovered" if f["recovery_s"] == "" else f"{f['recovery_s']} s"
        print(f"  {f['fault']} {f['target']} at {f['t_s']} s: recovery {rec}", file=sys.stderr)


if __name__ == "__main__":
    main()
