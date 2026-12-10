import argparse
import csv
import glob
import heapq
import itertools
import json
import os
from collections import Counter, defaultdict

PHASES = ("before", "during", "after")


def load_logs(paths):
    rows = []
    for p in paths:
        with open(p) as f:
            rows += [json.loads(line) for line in f if line.strip()]
    rows.sort(key=lambda r: (r["admit_ts"], r["request_id"]))
    return rows


def load_events(path):
    side_a = side_b = cut = heal = None
    with open(path) as f:
        for line in f:
            if line.startswith("{"):
                e = json.loads(line)
                if e["fault"] == "partition" and e["ok"]:
                    a, b = e["target"].split("|")
                    side_a, side_b, cut = a.split(","), b.split(","), e["ts_ns"]
                elif e["fault"] == "heal" and e["ok"]:
                    heal = e["ts_ns"]
                continue
            w = line.split()
            if len(w) == 5 and w[0] == "cut" and w[2] == "|":
                side_a, side_b, cut = w[1].split(","), w[3].split(","), int(w[4].split("=")[1])
            elif w and w[0] == "healed":
                heal = int(w[-1].split("=")[1])
    if cut is None or heal is None or heal <= cut:
        raise SystemExit(f"{path}: need a cut and a later heal (partition.sh output or fault.sh faults.jsonl)")
    return side_a, side_b, cut, heal


def load_outputs(path):
    if not path or not os.path.exists(path):
        return {}
    with open(path, newline="") as f:
        return {r["request_id"]: int(r["output_tokens"]) for r in csv.DictReader(f) if r["request_id"]}


def mock_service_ns(input_tokens, output_tokens, time_scale):
    return int(((0.0113 + 0.000335 * input_tokens) + output_tokens / 87.5) * time_scale * 1e9)


def charged(r):
    return r["reserved"] > 0


def actual(r):
    return r["actual_input"] + r["actual_output"] if r["reconcile_source"] else r["reserved"]


class Bucket:
    def __init__(self, burst, tpm, t0):
        self.burst, self.rate, self.level, self.last = burst, tpm / 60e9, float(burst), t0
        self.refunds, self.seq = [], itertools.count()

    def advance(self, t):
        while self.refunds and self.refunds[0][0] <= t:
            rt, _, amount = heapq.heappop(self.refunds)
            self._refill(rt)
            self.level = min(self.burst, self.level + amount)
        self._refill(t)

    def _refill(self, t):
        if t > self.last:
            self.level = min(self.burst, self.level + self.rate * (t - self.last))
            self.last = t

    def refund_at(self, t, amount):
        heapq.heappush(self.refunds, (t, next(self.seq), amount))


def reference(rows, plan, outputs, time_scale):
    if not rows:
        return []
    b = Bucket(plan["burst"], plan["tpm"], rows[0]["admit_ts"])
    ok = []
    for r in rows:
        b.advance(r["admit_ts"])
        need = r["reserved"] if charged(r) else r["input_est"] + r["max_tokens"]
        admit = need <= b.level
        if admit:
            b.level -= need
            if charged(r):
                b.refund_at(r["end_ts"], need - actual(r))
            elif r["request_id"] in outputs:
                used = r["input_est"] + min(outputs[r["request_id"]], r["max_tokens"])
                b.refund_at(r["admit_ts"] + mock_service_ns(r["input_est"], used - r["input_est"], time_scale), need - used)
        ok.append(admit)
    return ok


def bound(rows, plan):
    worst, admits_in_deficit = 0.0, 0
    rows = [r for r in rows if charged(r)]
    if not rows:
        return worst, admits_in_deficit
    b = Bucket(plan["burst"], plan["tpm"], rows[0]["admit_ts"])
    for r in rows:
        b.advance(r["admit_ts"])
        b.level -= r["reserved"]
        if b.level < 0:
            worst, admits_in_deficit = max(worst, -b.level), admits_in_deficit + 1
        b.refund_at(r["end_ts"], r["reserved"] - actual(r))
    return worst, admits_in_deficit


def analyze(rows, holders, side_a, side_b, cut, heal, outputs, time_scale):
    side_of = {n: "A" for n in side_a} | {n: "B" for n in side_b}
    by_tenant = defaultdict(list)
    for r in rows:
        if r["tenant"] in holders:
            by_tenant[r["tenant"]].append(r)
    cells, recovery, bounds = defaultdict(Counter), {}, {}
    for tenant, trows in sorted(by_tenant.items()):
        plan = holders[tenant]
        for r, ref_ok in zip(trows, reference(trows, plan, outputs, time_scale)):
            phase = "before" if r["admit_ts"] < cut else "during" if r["admit_ts"] < heal else "after"
            c = cells[(phase, side_of.get(r["node_id"], "?"), tenant)]
            c["n"] += 1
            c[r["result"]] += 1
            c["ref_admitted"] += ref_ok
            c["false_rejections"] += ref_ok and r["result"] == "rejected_quota"
            c["never_fits"] += r["input_est"] + r["max_tokens"] > plan["burst"]
        bounds[tenant] = bound(trows, plan)
        for side, nodes in (("A", side_a), ("B", side_b)):
            if set(nodes) & set(plan["holders"]):
                continue
            after = [r for r in trows if r["admit_ts"] >= heal and side_of.get(r["node_id"]) == side]
            first_any = after[0]["admit_ts"] if after else None
            first_ok = next((r["admit_ts"] for r in after if r["result"] == "admitted"), None)
            recovery[(tenant, side)] = tuple(None if t is None else (t - heal) / 1e9 for t in (first_ok, first_any))
    return cells, recovery, bounds


def report(cells, recovery, bounds, holders, side_a, side_b, cut, heal):
    lines = [f"cut {(heal - cut) / 1e9:.1f} s; side A = {','.join(side_a)}, side B = {','.join(side_b)}",
             "holders: " + "; ".join(f"{t} k={p['k']} {','.join(p['holders'])}" for t, p in sorted(holders.items())),
             "",
             f"{'phase':7} {'side':4} {'tenant':14} {'n':>6} {'admitted':>8} {'rej_quota':>9} {'other':>5} {'ref_adm':>7} {'false_rej':>9} {'fr_rate':>7} {'never_fits':>10}"]
    for phase in PHASES:
        for (p, side, tenant), c in sorted(cells.items()):
            if p != phase:
                continue
            other = c["n"] - c["admitted"] - c["rejected_quota"]
            rate = c["false_rejections"] / c["ref_admitted"] if c["ref_admitted"] else 0.0
            lines.append(f"{phase:7} {side:4} {tenant:14} {c['n']:6} {c['admitted']:8} {c['rejected_quota']:9} {other:5} "
                         f"{c['ref_admitted']:7} {c['false_rejections']:9} {rate:7.1%} {c['never_fits']:10}")
    lines += ["", "recovery after the heal (first admit after the heal; only sides holding none of the tenant's holders):"]
    for (tenant, side), (ok, first) in sorted(recovery.items()):
        fmt = lambda v: "none" if v is None else f"{v:.2f} s"
        lines.append(f"  {tenant:14} side {side}: first admitted {fmt(ok)}, first request {fmt(first)}")
    lines += ["", "bound check (C's admissions replayed through one global bucket; 0 = never above it):"]
    for tenant, (worst, n) in sorted(bounds.items()):
        lines.append(f"  {tenant:14} max deficit {worst:.1f} tokens, admissions in deficit {n}")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description="per-side false rejections, recovery and bound check for one #36 run")
    ap.add_argument("--logs", required=True, help="folder with the gateways' gw-*.jsonl")
    ap.add_argument("--events", required=True, help="partition.sh output (cut and healed lines) or fault.sh faults.jsonl")
    ap.add_argument("--holders", required=True, help="holders.json from tools/holders")
    ap.add_argument("--loadgen", help="loadgen results CSV, for the output size of refused requests")
    ap.add_argument("--time-scale", type=float, default=1.0, help="the mock workers' TIME_SCALE")
    ap.add_argument("--json", help="also write the numbers here")
    a = ap.parse_args()
    paths = sorted(glob.glob(os.path.join(a.logs, "gw-*.jsonl")))
    if not paths:
        raise SystemExit(f"no gw-*.jsonl in {a.logs}")
    with open(a.holders) as f:
        holders = json.load(f)
    side_a, side_b, cut, heal = load_events(a.events)
    rows = load_logs(paths)
    cells, recovery, bounds = analyze(rows, holders, side_a, side_b, cut, heal, load_outputs(a.loadgen), a.time_scale)
    print(report(cells, recovery, bounds, holders, side_a, side_b, cut, heal))
    if a.json:
        with open(a.json, "w") as f:
            json.dump({"cells": [dict(phase=p, side=s, tenant=t, **c) for (p, s, t), c in sorted(cells.items())],
                       "recovery_s": [dict(tenant=t, side=s, first_admitted=ok, first_request=first) for (t, s), (ok, first) in sorted(recovery.items())],
                       "bound": {t: {"max_deficit_tokens": w, "admissions_in_deficit": n} for t, (w, n) in bounds.items()},
                       "cut_s": (heal - cut) / 1e9}, f, indent=1)


if __name__ == "__main__":
    main()
