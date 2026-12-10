"""Tests for analyze.py. Run: python3 -m unittest discover -s experiments -p 'test_*.py'"""

import csv
import json
import os
import random
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import analyze  # noqa: E402

S = 1_000_000_000  # ns per second
T0 = 1_800_000_000 * S


class StubNode:
    """limiter/stub's rules for one tenant, driven by explicit timestamps."""

    def __init__(self, tpm, burst):
        self.rate, self.burst, self.tokens, self.last = tpm / 60e9, burst, float(burst), T0

    def _refill(self, ts):
        if ts > self.last:
            self.tokens = min(self.burst, self.tokens + (ts - self.last) * self.rate)
            self.last = ts

    def reserve(self, ts, n):
        self._refill(ts)
        if self.tokens < n:
            return False
        self.tokens -= n
        return True

    def reconcile(self, ts, reserved, actual):
        self._refill(ts)
        self.tokens = min(self.burst, self.tokens + reserved - actual)


def simulate(nodes, tpm, burst, n_req, rate_per_s, seed=1, tenant="t", max_tokens=100):
    """Open-loop arrivals spread round robin over `nodes` independent stub buckets. Returns
    log entries shaped like gateway/reqlog.go's."""
    rng = random.Random(seed)
    stubs = [StubNode(tpm, burst) for _ in range(nodes)]
    arrivals, ts = [], T0
    for i in range(n_req):
        ts += int(rng.expovariate(rate_per_s) * S)
        inp, out = rng.randint(10, 200), rng.randint(1, max_tokens)
        arrivals.append((ts, i % nodes, inp, out, int(rng.uniform(0.2, 3.0) * S)))
    # Process admissions and ends in time order on each node.
    events = [(a[0], 1, i) for i, a in enumerate(arrivals)]
    logs, ends = [], []
    import heapq
    for ts, _, i in sorted(events):
        while ends and ends[0][0] <= ts:
            ets, j, want, actual = heapq.heappop(ends)
            stubs[arrivals[j][1]].reconcile(ets, want, actual)
        _, node, inp, out, dur = arrivals[i]
        want = inp + max_tokens
        ok = stubs[node].reserve(ts, want)
        e = {"node_id": f"gw-{node + 1}", "request_id": f"r{i}", "tenant": tenant,
             "admit_ts": ts, "end_ts": ts + (dur if ok else 1000), "input_est": inp,
             "max_tokens": max_tokens, "reserved": want if ok else 0,
             "result": "admitted" if ok else "rejected_quota",
             "actual_input": inp if ok else 0, "actual_output": out if ok else 0,
             "ttft_ms": 5.0 if ok else 0, "total_ms": dur / 1e6 if ok else 0.01,
             "reconcile_source": "usage" if ok else ""}
        logs.append(e)
        if ok:
            heapq.heappush(ends, (ts + dur, i, want, inp + out))
    return logs


def write_raw(d, logs, faults=None, loadgen=None):
    by_node = {}
    for e in logs:
        by_node.setdefault(e["node_id"], []).append(e)
    for n, es in by_node.items():
        with open(os.path.join(d, f"{n}.jsonl"), "w") as f:
            for e in es:
                f.write(json.dumps(e) + "\n")
    if faults:
        with open(os.path.join(d, "faults.jsonl"), "w") as f:
            for x in faults:
                f.write(json.dumps(x) + "\n")
    if loadgen:
        with open(os.path.join(d, "loadgen.csv"), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(loadgen[0]))
            w.writeheader()
            w.writerows(loadgen)


def run(logs, tenants, **kw):
    with tempfile.TemporaryDirectory() as d:
        write_raw(d, logs, kw.pop("faults", None), kw.pop("loadgen", None))
        return analyze.analyze(d, tenants, **kw)


def row(res, tenant):
    return next(r for r in res["analysis"] if r["tenant"] == tenant)


class ShadowBucketTest(unittest.TestCase):
    TENANTS = {"t": (6000, 6000)}  # 100 tokens/s

    def test_single_stub_node_scores_zero(self):
        # One stub node *is* the ideal global bucket: nothing is overshoot or a false rejection,
        # even with no slack at all.
        logs = simulate(1, 6000, 6000, 3000, rate_per_s=3)
        res = run(logs, self.TENANTS, slack_ms=0)
        r = row(res, "t")
        self.assertGreater(r["rejected_quota"], 100, "test load should hit the limit")
        self.assertEqual(r["overshoot_requests"], 0)
        self.assertEqual(r["false_rejections"], 0)

    def test_independent_nodes_overshoot_at_least_the_excess(self):
        logs = simulate(5, 6000, 6000, 4000, rate_per_s=10)
        r = row(run(logs, self.TENANTS), "t")
        excess = r["used_tokens"] - r["allowed_tokens"]
        self.assertGreater(excess, 0)
        self.assertGreaterEqual(r["overshoot_tokens"], excess)
        # Not charging overshoot keeps it close to the excess instead of counting everything.
        self.assertLess(r["overshoot_tokens"], 0.9 * r["used_tokens"])
        self.assertLessEqual(r["shadow_charged_tokens"], r["allowed_tokens"])
        self.assertEqual(r["overshoot_tokens"] + r["shadow_charged_tokens"], r["used_tokens"])

    def test_overshoot_is_not_charged(self):
        # Burst 300; three 200-token requests at once. The first fits, the other two don't.
        # If overshoot were charged, the 4th request (after 2 s of refill = 200) would also
        # look like overshoot.
        tenants = {"t": (6000, 300)}
        logs = [entry("gw-1", T0, 100, 100, 1), entry("gw-2", T0 + 1, 100, 100, 1),
                entry("gw-3", T0 + 2, 100, 100, 1),
                entry("gw-1", T0 + 3 * S, 100, 100, 1)]
        for e in logs:
            e["end_ts"] = e["admit_ts"] + S // 2
        r = row(run(logs, tenants, slack_ms=0), "t")
        self.assertEqual(r["overshoot_requests"], 2)

    def test_false_and_oversize_rejections(self):
        tenants = {"t": (6000, 300)}
        logs = [entry("gw-1", T0, 50, 100, 1, result="rejected_quota"),  # bucket full: false
                entry("gw-1", T0 + S, 250, 100, 1, result="rejected_quota")]  # 350 > burst
        r = row(run(logs, tenants), "t")
        self.assertEqual(r["false_rejections"], 1)
        self.assertEqual(r["oversize_rejections"], 1)
        self.assertEqual(r["false_rejection_tokens"], 150)

    def test_false_rejection_uses_up_the_room(self):
        # Burst 300, three 150-token rejections at once: the ideal limiter would admit two,
        # so only two are false. Without charging them all three would be.
        tenants = {"t": (6, 300)}  # refill negligible
        logs = [entry("gw-1", T0 + i, 50, 100, 1, result="rejected_quota") for i in range(3)]
        r = row(run(logs, tenants, slack_ms=0), "t")
        self.assertEqual(r["false_rejections"], 2)

    def test_late_admission_is_not_overshoot(self):
        # The gateway rejects first and admits later (as gossip does when a holder is busy).
        # The early rejection is false, but the later admissions fit the quota: no overshoot.
        tenants = {"t": (6, 300)}
        logs = [entry("gw-1", T0, 50, 100, 1, result="rejected_quota"),
                entry("gw-2", T0 + 1, 50, 100, 50), entry("gw-3", T0 + 2, 50, 100, 50)]
        r = row(run(logs, tenants, slack_ms=0), "t")
        self.assertEqual(r["overshoot_requests"], 0)
        self.assertEqual(r["false_rejections"], 1)

    def test_false_rejection_tokens_within_unused_quota(self):
        # Five independent stub buckets with an offered load just under one quota rarely
        # reject; whatever they reject as false must fit in what the run left unused.
        for seed in range(5):
            logs = simulate(5, 6000, 6000, 1500, rate_per_s=0.7, seed=seed)
            for i, e in enumerate(logs):  # sprinkle rejections the shadow should mostly excuse
                if i % 7 == 0 and e["result"] == "admitted":
                    e.update(result="rejected_quota", actual_input=0, actual_output=0, reserved=0)
            r = row(run(logs, self.TENANTS), "t")
            unused = r["allowed_tokens"] - r["used_tokens"] + r["overshoot_tokens"]
            self.assertLessEqual(r["false_rejection_tokens"], unused + 6000)

    def test_false_rejection_size_from_loadgen(self):
        logs = [entry("gw-1", T0, 50, 100, 1, result="rejected_quota")]
        lg = [{"seq": 0, "tenant": "t", "send_ts": T0, "outcome": "rejected_429",
               "request_id": logs[0]["request_id"], "input_tokens": 50, "output_tokens": 30,
               "ttft_ms": 0, "total_ms": 1}]
        r = row(run(logs, {"t": (6000, 300)}, loadgen=lg), "t")
        self.assertEqual(r["false_rejection_tokens"], 80)

    def test_single_stub_node_scores_zero_with_loadgen_sizes(self):
        logs = simulate(1, 6000, 6000, 2000, rate_per_s=3, seed=7)
        lg = [{"seq": i, "tenant": "t", "send_ts": e["admit_ts"], "outcome": "ok",
               "request_id": e["request_id"], "input_tokens": e["input_est"], "output_tokens": 50,
               "ttft_ms": 1, "total_ms": 1} for i, e in enumerate(logs)]
        r = row(run(logs, self.TENANTS, slack_ms=0, loadgen=lg), "t")
        self.assertGreater(r["rejected_quota"], 50)
        self.assertEqual((r["overshoot_requests"], r["false_rejections"]), (0, 0))

    def test_limiter_error_rejection_counts_as_false(self):
        logs = [entry("gw-1", T0, 50, 100, 1, result="rejected_limiter_error")]
        r = row(run(logs, {"t": (6000, 300)}), "t")
        self.assertEqual(r["false_rejections"], 1)

    def test_charge_above_reservation(self):
        # Prompt underestimated: actual 600 > reserved 200. The bucket goes negative, and the
        # next request admitted soon after is overshoot.
        tenants = {"t": (60, 300)}  # 1 token/s
        a = entry("gw-1", T0, 100, 100, 500)
        a["actual_input"] = 100
        a["end_ts"] = T0 + S
        b = entry("gw-2", T0 + 2 * S, 50, 100, 10)
        r = row(run([a, b], tenants, slack_ms=0), "t")
        self.assertEqual(r["overshoot_requests"], 1)


class RecoveryTest(unittest.TestCase):
    def test_recovery_from_overshoot_burst(self):
        tenants = {"t": (60_000_000, 60_000_000)}  # never limits on its own
        logs = [entry("gw-1", T0 + int(i * S / 4), 10, 10, 5) for i in range(4 * 60)]
        # Bins 20..24 are unhealthy: mark false rejections there by rejecting.
        for e in logs:
            if 20 * S <= e["admit_ts"] - T0 < 25 * S:
                e["result"] = "rejected_quota"
        faults = [{"fault": "schedule-start", "target": "f", "ts_ns": T0, "ok": True},
                  {"fault": "gw-kill", "target": "gw-2", "ts_ns": T0 + 19 * S + S // 2, "ok": True}]
        res = run(logs, tenants, faults=faults)
        f = res["faults"]
        self.assertEqual(len(f), 1)
        self.assertEqual(f[0]["first_unhealthy_s"], 20)
        self.assertEqual(f[0]["recovered_s"], 25)
        self.assertAlmostEqual(f[0]["recovery_s"], 5.5)
        self.assertEqual(res["summary"]["max_recovery_s"], 5.5)

    def test_client_errors_are_unhealthy(self):
        tenants = {"t": (60_000_000, 60_000_000)}
        logs = [entry("gw-1", T0 + i * S, 10, 10, 5) for i in range(60)]
        lg = [{"seq": i, "tenant": "t", "send_ts": T0 + 30 * S + i * S // 10, "outcome": "transport_error",
               "request_id": "", "ttft_ms": 0, "total_ms": 1} for i in range(20)]  # bins 30, 31
        faults = [{"fault": "gw-kill", "target": "gw-1", "ts_ns": T0 + 30 * S, "ok": True}]
        f = run(logs, tenants, faults=faults, loadgen=lg)["faults"][0]
        self.assertEqual(f["recovery_s"], 2.0)

    def test_no_effect_means_zero(self):
        tenants = {"t": (60_000_000, 60_000_000)}
        logs = [entry("gw-1", T0 + i * S, 10, 10, 5) for i in range(60)]
        faults = [{"fault": "redis-kill", "target": "redis", "ts_ns": T0 + 10 * S, "ok": True}]
        self.assertEqual(run(logs, tenants, faults=faults)["faults"][0]["recovery_s"], 0.0)


class HelpersTest(unittest.TestCase):
    def test_parses_repo_tenants(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        t = analyze.load_tenants(os.path.join(root, "config", "tenants.yaml"))
        self.assertEqual(t["tenant-small"], (2000, 2000))
        self.assertEqual(t["tenant-large"], (60000, 60000))

    def test_burst_override(self):
        doc = analyze.parse_yaml_maps("tenants:\n  a:\n    tpm: 10  # x\n    burst: 20\n  b:\n    tpm: 5\n")
        self.assertEqual(doc, {"tenants": {"a": {"tpm": 10, "burst": 20}, "b": {"tpm": 5}}})

    def test_docker_ts(self):
        self.assertEqual(analyze.parse_docker_ts("2026-12-05T00:00:01.5Z"), 1796428801_500_000_000)
        self.assertEqual(analyze.parse_docker_ts("2026-12-05T01:00:01.000000001+01:00"), 1796428801_000_000_001)
        self.assertIsNone(analyze.parse_docker_ts("0001-01-01T00:00:00Z"))

    def test_pct_matches_loadgen_rule(self):
        self.assertEqual(analyze.pct([5, 1, 3, 2, 4], 0.5), 3)
        self.assertEqual(analyze.pct(list(range(1, 101)), 0.99), 99)


def entry(node, ts, inp, max_tokens, out, result="admitted"):
    served = result in analyze.SERVED
    return {"node_id": node, "request_id": f"{node}-{ts}", "tenant": "t", "admit_ts": ts,
            "end_ts": ts + 1000, "input_est": inp, "max_tokens": max_tokens,
            "reserved": inp + max_tokens if served else 0, "result": result,
            "actual_input": inp if served else 0, "actual_output": out if served else 0,
            "ttft_ms": 1.0 if served else 0, "total_ms": 2.0, "reconcile_source": "usage"}


if __name__ == "__main__":
    unittest.main()
