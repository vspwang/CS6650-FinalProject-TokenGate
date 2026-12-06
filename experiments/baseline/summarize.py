"""Summarize one baseline run (#28) into a row of results/summary.csv.

    python3 experiments/baseline/summarize.py <raw run dir> <meta.json> <summary.csv>

Reads the loadgen results (loadgen.csv) and the gateway request logs (gw-*.jsonl) from the raw
run directory. Latency percentiles are nearest-rank, like cmd/loadgen's summary:
- client_*: what the load generator saw (LB + gateway + worker), over outcome == ok;
- gw_*: what the gateways logged (gateway + worker, from admission), over result == admitted;
- hop_*: client minus gateway time per request, joined on request_id (LB, network, client).
Standard library only.
"""

import csv
import glob
import json
import math
import os
import sys

FIELDS = [
    "run_id", "setting", "limiter", "gateways", "time_scale", "speed",
    "trace_start_s", "trace_duration_s", "wall_s",
    "sent", "ok", "ok_frac", "gw_admitted", "max_lag_ms",
    "client_ttft_p50_ms", "client_ttft_p95_ms", "client_ttft_p99_ms",
    "client_total_p50_ms", "client_total_p95_ms", "client_total_p99_ms",
    "gw_ttft_p50_ms", "gw_ttft_p95_ms", "gw_ttft_p99_ms",
    "gw_total_p50_ms", "gw_total_p95_ms", "gw_total_p99_ms",
    "hop_ttft_p50_ms", "hop_ttft_p99_ms",
    "limiter_reserve_p50_ms", "limiter_reserve_p99_ms",
    "git_commit",
]


def pct(xs, q):
    """Quantile of xs (unsorted), the same rule as cmd/loadgen's summary. NaN when empty."""
    if not xs:
        return math.nan
    xs = sorted(xs)
    i = int(q * len(xs) + 0.5) - 1
    return xs[min(max(i, 0), len(xs) - 1)]


def r3(x):
    return "" if isinstance(x, float) and math.isnan(x) else round(x, 3)


def to_ms(s):
    try:
        return float(s) * 1000
    except (TypeError, ValueError):
        return math.nan


def main(raw, meta_path, summary_path):
    meta = json.load(open(meta_path))

    rows = list(csv.DictReader(open(os.path.join(raw, "loadgen.csv"))))
    sent = [r for r in rows if r["send_ts"]]
    ok = [r for r in rows if r["outcome"] == "ok"]
    c_ttft = {r["request_id"]: float(r["ttft_ms"]) for r in ok}
    c_total = [float(r["total_ms"]) for r in ok]
    lags = [float(r["lag_ms"]) for r in sent]

    logs = []
    for path in sorted(glob.glob(os.path.join(raw, "gw-*.jsonl"))):
        with open(path) as f:
            logs += [json.loads(line) for line in f if line.strip()]
    adm = [e for e in logs if e["result"] == "admitted"]
    g_ttft = {e["request_id"]: e["ttft_ms"] for e in adm}
    g_total = [e["total_ms"] for e in adm]
    hop = [c_ttft[k] - g_ttft[k] for k in c_ttft.keys() & g_ttft.keys()]

    out = {
        **{k: meta[k] for k in ("run_id", "setting", "limiter", "gateways", "time_scale", "speed",
                                "trace_start_s", "trace_duration_s", "wall_s", "git_commit")},
        "sent": len(sent),
        "ok": len(ok),
        "ok_frac": round(len(ok) / len(sent), 4) if sent else "",
        "gw_admitted": len(adm),
        "max_lag_ms": r3(max(lags) if lags else math.nan),
        "limiter_reserve_p50_ms": r3(to_ms(meta["limiter_reserve_p50_s"])),
        "limiter_reserve_p99_ms": r3(to_ms(meta["limiter_reserve_p99_s"])),
    }
    for name, xs in (("client_ttft", list(c_ttft.values())), ("client_total", c_total),
                     ("gw_ttft", list(g_ttft.values())), ("gw_total", g_total)):
        for q in (50, 95, 99):
            out[f"{name}_p{q}_ms"] = r3(pct(xs, q / 100))
    out["hop_ttft_p50_ms"] = r3(pct(hop, 0.50))
    out["hop_ttft_p99_ms"] = r3(pct(hop, 0.99))

    # Replace this run's row if it is already there, keep the rest.
    existing = []
    if os.path.exists(summary_path):
        existing = [r for r in csv.DictReader(open(summary_path)) if r["run_id"] != out["run_id"]]
    existing.append(out)
    existing.sort(key=lambda r: r["run_id"])
    with open(summary_path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(existing)

    warn = " WARNING: max send lag > 100 ms, not a fair open-loop run" if lags and max(lags) > 100 else ""
    print(f"{out['run_id']}: ok {out['ok']}/{out['sent']}  client ttft p50/p99 "
          f"{out['client_ttft_p50_ms']}/{out['client_ttft_p99_ms']} ms  gw ttft p50/p99 "
          f"{out['gw_ttft_p50_ms']}/{out['gw_ttft_p99_ms']} ms{warn}")


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    main(*sys.argv[1:])
