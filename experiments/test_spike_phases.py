"""Tests for spike/phases.py (#33). Run: python3 -m unittest discover -s experiments -p 'test_*.py'"""

import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "spike"))
import analyze  # noqa: E402
import phases  # noqa: E402
from test_analyze import S, T0, simulate, write_raw  # noqa: E402

TENANTS = {"a": (6000, 6000), "b": (12000, 12000)}


def two_tenants():
    """Tenant a over its quota on 5 independent nodes (overshoot), b on 1 node (exact)."""
    logs = simulate(5, 6000, 6000, 1500, rate_per_s=8, seed=3, tenant="a")
    logs += simulate(1, 12000, 12000, 600, rate_per_s=2, seed=4, tenant="b")
    for i, e in enumerate(logs):
        e["request_id"] = f"q{i}"
    return logs


class SpikeArgsTest(unittest.TestCase):
    def test_spike_scenario(self):
        # The edges come from the transform as run.sh records it, after spike.env expands $SPEED.
        root = os.path.dirname(HERE)
        out = subprocess.run(["bash", "-c", "source experiments/scenarios/spike.env; printf %s \"$TRANSFORM\""],
                             cwd=root, capture_output=True, text=True, check=True).stdout
        edges, tenant = phases.spike_args(out)
        self.assertEqual(edges, [200.0, 300.0])
        self.assertEqual(tenant, "tenant-medium")

    def test_speed_changes_the_edges(self):
        edges, _ = phases.spike_args(
            "python3 transform.py spike --tenant t --at 1200 --for 600 --factor 10 --speed 3")
        self.assertEqual(edges, [400.0, 600.0])

    def test_no_spike(self):
        self.assertEqual(phases.spike_args(""), (None, None))
        self.assertEqual(phases.spike_args("python3 transform.py prompt --input 20"), (None, None))


class PhaseOfTest(unittest.TestCase):
    def test_edges_belong_to_the_later_phase(self):
        edges = [200, 300]
        self.assertEqual(phases.phase_of(-1, edges), 0)  # before the replay start: first phase
        self.assertEqual(phases.phase_of(199.999, edges), 0)
        self.assertEqual(phases.phase_of(200, edges), 1)
        self.assertEqual(phases.phase_of(300, edges), 2)
        self.assertEqual(phases.phase_of(1e9, edges), 2)


class ReplayStartTest(unittest.TestCase):
    def test_start_from_sched_ts(self):
        replay = [{"timestamp_s": "60"}, {"timestamp_s": "64.5"}, {"timestamp_s": "1200"}]
        start = T0
        # loadgen.csv is in completion order, not seq order.
        client = [{"seq": str(i), "sched_ts": str(start + int(float(r["timestamp_s"]) / 6 * S))}
                  for i, r in reversed(list(enumerate(replay)))]
        self.assertAlmostEqual(phases.replay_start_ns(client, replay, 6), start, delta=1)

    def test_wrong_speed_is_refused(self):
        replay = [{"timestamp_s": "60"}, {"timestamp_s": "1200"}]
        client = [{"seq": str(i), "sched_ts": str(T0 + int(float(r["timestamp_s"]) / 6 * S))}
                  for i, r in enumerate(replay)]
        with self.assertRaises(ValueError):
            phases.replay_start_ns(client, replay, 3)


class PhasesTest(unittest.TestCase):
    def setUp(self):
        self.logs = two_tenants()
        self.start = min(e["admit_ts"] for e in self.logs) - 5 * S
        span = (max(e["end_ts"] for e in self.logs) - self.start) / S
        self.edges = [span / 3, 2 * span / 3]

    def rows(self, spike_tenant="a"):
        return phases.phases(self.logs, [], TENANTS, self.start, self.edges, phases.NAMES,
                             spike_tenant)

    def test_phases_add_up_to_the_whole_run(self):
        with tempfile.TemporaryDirectory() as d:
            write_raw(d, [dict(e) for e in self.logs])
            whole = {r["tenant"]: r for r in analyze.analyze(d, TENANTS)["analysis"]}
        rows = self.rows()
        self.assertGreater(whole["a"]["overshoot_tokens"], 0, "test load should overshoot")
        for t in ("a", "b", analyze.ALL):
            got = [r for r in rows if r["tenant"] == t]
            self.assertEqual([r["phase"] for r in got], list(phases.NAMES))
            for k in ("requests", "served", "overshoot_requests", "overshoot_tokens",
                      "false_rejections", "false_rejection_tokens", "used_tokens"):
                self.assertEqual(sum(r[k] for r in got), whole[t][k], f"{t} {k}")

    def test_others_is_all_but_the_spiking_tenant(self):
        rows = {(r["phase"], r["tenant"]): r for r in self.rows()}
        for p in phases.NAMES:
            for k in ("requests", "served", "rejected", "overshoot_tokens", "used_tokens",
                      "refill_tokens"):
                self.assertEqual(rows[(p, phases.OTHERS)][k], rows[(p, "b")][k], f"{p} {k}")

    def test_no_others_row_without_a_spiking_tenant(self):
        self.assertNotIn(phases.OTHERS, {r["tenant"] for r in self.rows(None)})

    def test_bounds_and_refill(self):
        rows = [r for r in self.rows() if r["tenant"] == "a"]
        self.assertEqual(rows[0]["start_s"], 0)
        self.assertEqual(rows[1]["start_s"], round(self.edges[0], 3))
        self.assertEqual(rows[1]["end_s"], round(self.edges[1], 3))
        self.assertEqual({r["run_t0_s"] for r in rows}, {5.0})  # setUp starts the replay 5 s early
        length = self.edges[1] - self.edges[0]
        self.assertEqual(rows[1]["refill_tokens"], round(6000 * length / 60))

    def test_bad_arguments(self):
        with self.assertRaises(ValueError):
            phases.phases(self.logs, [], TENANTS, self.start, [100], phases.NAMES)
        with self.assertRaises(ValueError):
            phases.phases(self.logs, [], TENANTS, self.start, [300, 200], phases.NAMES)
        with self.assertRaises(ValueError):
            phases.phases(self.logs, [], TENANTS, self.start, self.edges, phases.NAMES, "nope")


if __name__ == "__main__":
    unittest.main()
