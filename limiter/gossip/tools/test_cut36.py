import os
import tempfile
import unittest

import cut36
import plot36

S = 1_000_000_000
PLAN = {"t": {"k": 1, "holders": ["gw-3"], "burst": 1000, "tpm": 1000}}


def row(node, t, result, input_est=100, max_tokens=200, reserved=0, actual_out=0, end=None, rid=None):
    return {"node_id": node, "request_id": rid or f"{node}-{t}", "tenant": "t", "admit_ts": t,
            "end_ts": end if end is not None else t, "input_est": input_est, "max_tokens": max_tokens,
            "reserved": reserved, "result": result, "actual_input": input_est if reserved else 0,
            "actual_output": actual_out, "reconcile_source": "usage" if reserved else ""}


class Cut36(unittest.TestCase):
    def run_one(self, rows, cut=10 * S, heal=20 * S):
        return cut36.analyze(rows, PLAN, ["gw-1", "gw-2"], ["gw-3"], cut, heal, {}, 1.0)

    def test_refusal_under_quota_is_a_false_rejection(self):
        cells, _, _ = self.run_one([row("gw-1", 12 * S, "rejected_quota")])
        c = cells[("during", "A", "t")]
        self.assertEqual((c["n"], c["ref_admitted"], c["false_rejections"], c["never_fits"]), (1, 1, 1, 0))

    def test_request_that_never_fits_is_not_a_false_rejection(self):
        cells, _, _ = self.run_one([row("gw-1", 12 * S, "rejected_quota", input_est=900)])
        c = cells[("during", "A", "t")]
        self.assertEqual((c["ref_admitted"], c["false_rejections"], c["never_fits"]), (0, 0, 1))

    def test_admitting_beyond_one_bucket_shows_a_deficit(self):
        rows = [row("gw-3", S, "admitted", reserved=400, actual_out=300, end=2 * S, rid=f"r{i}") for i in range(3)]
        _, _, bounds = self.run_one(rows)
        worst, n = bounds["t"]
        self.assertAlmostEqual(worst, 200, places=6)
        self.assertEqual(n, 1)

    def test_refunds_and_refill_keep_a_fair_run_at_zero(self):
        rows = [row("gw-3", i * 10 * S, "admitted", reserved=300, actual_out=0, end=i * 10 * S + S // 2) for i in range(60)]
        _, _, bounds = self.run_one(rows)
        self.assertEqual(bounds["t"], (0.0, 0))

    def test_recovery_on_the_side_without_holders(self):
        rows = [row("gw-1", 21 * S, "rejected_quota"), row("gw-2", 23 * S, "admitted", reserved=300, end=24 * S),
                row("gw-3", 22 * S, "admitted", reserved=300, end=23 * S)]
        _, recovery, _ = self.run_one(rows)
        self.assertEqual(recovery, {("t", "A"): (3.0, 1.0)})

    def test_events_from_partition_script(self):
        with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False) as f:
            f.write("cut gw-1,gw-2,gw-3 | gw-4,gw-5 at_ns=100\nhealed gw-1,gw-2,gw-3,gw-4,gw-5 at_ns=250\n")
        try:
            self.assertEqual(cut36.load_events(f.name), (["gw-1", "gw-2", "gw-3"], ["gw-4", "gw-5"], 100, 250))
        finally:
            os.unlink(f.name)

    def test_events_from_fault_log(self):
        lines = ['{"fault":"gw-kill","target":"gw-4","ts_ns":50,"ok":true}',
                 '{"fault":"partition","target":"gw-1,gw-2|gw-3,gw-4,gw-5","ts_ns":100,"ok":true}',
                 '{"fault":"heal","target":"all","ts_ns":200,"ok":false}',
                 '{"fault":"heal","target":"all","ts_ns":250,"ok":true}']
        with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as f:
            f.write("\n".join(lines) + "\n")
        try:
            self.assertEqual(cut36.load_events(f.name), (["gw-1", "gw-2"], ["gw-3", "gw-4", "gw-5"], 100, 250))
        finally:
            os.unlink(f.name)

    def test_plot_rates_average_reps_and_skip_empty_cells(self):
        docs = [{"cells": [{"phase": "during", "side": "B", "tenant": "t", "ref_admitted": 4, "false_rejections": 4},
                           {"phase": "during", "side": "A", "tenant": "t", "ref_admitted": 0, "false_rejections": 0}]},
                {"cells": [{"phase": "during", "side": "B", "tenant": "t", "ref_admitted": 4, "false_rejections": 2}]}]
        self.assertEqual(plot36.rates(docs), {("during", "B", "t"): (0.75, 0.5, 1.0)})

    def test_plot_bins_count_per_side(self):
        rows = [row("gw-1", 1 * S, "admitted"), row("gw-3", 12 * S, "rejected_quota"), row("gw-3", 13 * S, "rejected_unknown")]
        b = plot36.bins(rows, ["gw-1", "gw-2"], 0, 10)
        self.assertEqual((b[("t", "A", 0)], b[("t", "B", 1)], len(b)), ([1, 0], [0, 1], 2))


if __name__ == "__main__":
    unittest.main()
