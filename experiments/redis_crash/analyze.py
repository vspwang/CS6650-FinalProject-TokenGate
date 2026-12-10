"""Analyze the Redis-crash runs (#35): results tables and the admitted-tokens plot.

    python3 experiments/redis_crash/analyze.py

Reads logs/<run>/ (written by run.sh) for each of a-closed, a-open, b-sync-pre77 (b-sync's run
before #77, kept for comparison), b-sync that exists:
meta.json (kill / restart times), gw-*.jsonl.gz (merged per-request gateway logs),
loadgen.csv.gz, gw-*.stdout.log.gz, redis.stdout.log.gz. Writes results/summary.md, results/summary.csv and
results/admitted_tokens.png. Needs matplotlib for the plot; everything else is stdlib.

Phases, by each request's admit_ts: warm-up [t0, t0+60 s), steady [t0+60 s, kill),
outage [kill, restart), recovery [restart, end of load]. t0 is loadgen's start.

Tokens: a request's cost is actual_input + actual_output. "admitted" tokens are what the
limiter took at admission (reserved; for admitted_fail_open, which reserves nothing, its
actual cost), "refunds" is admitted - cost, so admitted - refunds is what was really used.
Bound per tenant and window: used <= burst + tpm * window / 60. Overshoot = used - bound
(> 0 means the quota was exceeded even if the bucket started full).
"""

import csv
import glob
import gzip
import io
import json
import math
import os
import re
import sys
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
LOGS = os.path.join(HERE, "logs")
RESULTS = os.path.join(HERE, "results")
RUNS = [("a-closed", "A, fail closed"), ("a-open", "A, fail open"),
        ("b-sync-pre77", "B before #77 (4dd2b89)"), ("b-sync", "B after #77, local + sync (Δ = 100 ms)")]
PHASES = ["warmup", "steady", "outage", "recovery"]
RESULTS_KEYS = ["admitted", "rejected_quota", "rejected_limiter_error", "admitted_fail_open"]
USED = {"admitted", "admitted_fail_open", "worker_error"}
WARMUP_S = 60


def load_tenants():
    """tpm and burst from config/tenants.yaml (burst defaults to tpm), without a YAML library."""
    path = os.path.join(HERE, "..", "..", "config", "tenants.yaml")
    tenants, cur = {}, None
    for line in open(path):
        line = line.split("#", 1)[0].rstrip()
        if m := re.match(r"^  (\S+):$", line):
            cur = tenants.setdefault(m.group(1), {})
        elif cur is not None and (m := re.match(r"^    (tpm|burst):\s*(\d+)$", line)):
            cur[m.group(1)] = int(m.group(2))
    for t in tenants.values():
        t.setdefault("burst", t["tpm"])
    return tenants


def pct(xs, q):
    """Nearest-rank quantile, the same rule as cmd/loadgen's summary. NaN when empty."""
    if not xs:
        return math.nan
    xs = sorted(xs)
    i = int(q * len(xs) + 0.5) - 1
    return xs[min(max(i, 0), len(xs) - 1)]


def fmt(x, nd=1):
    return "–" if isinstance(x, float) and math.isnan(x) else f"{x:,.{nd}f}"


def read_jsonl_gz(paths):
    out = []
    for p in paths:
        with gzip.open(p, "rt") as f:
            out += [json.loads(l) for l in f if l.strip()]
    return out


def slog_times(path, needle):
    """Unix ns of each log line in a container log that contains needle. Uses Docker's
    RFC 3339 nanosecond prefix (docker logs -t); falls back to the log package's
    whole-second timestamp (UTC inside the containers)."""
    ts = []
    for line in gzip.open(path, "rt", errors="replace"):
        if needle not in line:
            continue
        if m := re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?Z ", line):
            sec = int(datetime.fromisoformat(m.group(1) + "+00:00").timestamp())
            ts.append(sec * 10**9 + int((m.group(2) or "0").ljust(9, "0")[:9]))
        elif m := re.match(r"(\d{4})/(\d\d)/(\d\d) (\d\d:\d\d:\d\d) ", line):
            iso = f"{m.group(1)}-{m.group(2)}-{m.group(3)}T{m.group(4)}+00:00"
            ts.append(int(datetime.fromisoformat(iso).timestamp()) * 10**9)
    return ts


def load_run(run):
    d = os.path.join(LOGS, run)
    meta = json.load(open(os.path.join(d, "meta.json")))
    logs = read_jsonl_gz(sorted(glob.glob(os.path.join(d, "gw-*.jsonl.gz"))))
    with gzip.open(os.path.join(d, "loadgen.csv.gz"), "rt") as f:
        lg = list(csv.DictReader(f))
    # loadgen's own start: sched_ts = start + timestamp / speed. Recover it from the replay.
    replay = os.path.join(HERE, "raw", f"replay-{meta['trace_start_s']}-{meta['trace_duration_s']}-seed{meta['seed']}.csv")
    t0 = meta["load_start_ns"]
    if os.path.exists(replay):
        offs = [float(r["timestamp_s"]) for r in csv.DictReader(open(replay))]
        t0 = min(int(r["sched_ts"]) - int(offs[int(r["seq"])] * 1e9 / meta["speed"]) for r in lg)
    meta["t0_ns"] = t0
    stdout = sorted(glob.glob(os.path.join(d, "gw-*.stdout.log.gz")))
    meta["fallback_ns"] = [t for p in stdout for t in slog_times(p, "falling back")]
    meta["recovered_ns"] = [t for p in stdout for t in slog_times(p, "sync recovered")]
    meta["redis_starts"] = sum(gzip.open(p, "rt", errors="replace").read().count("Ready to accept connections")
                               for p in glob.glob(os.path.join(d, "redis.stdout.log.gz")))
    return meta, logs, lg


def phase_bounds(meta, logs):
    t0, kill, restart = meta["t0_ns"], meta["kill_ns"], meta["restart_ns"]
    end = max(e["admit_ts"] for e in logs) + 1
    return {
        "warmup": (t0, t0 + WARMUP_S * 10**9),
        "steady": (t0 + WARMUP_S * 10**9, kill),
        "outage": (kill, restart),
        "recovery": (restart, end),
        "steady→end": (t0 + WARMUP_S * 10**9, end),
    }


def cost(e):
    return e["actual_input"] + e["actual_output"]


def charged(e):
    return e["reserved"] if e["reserved"] > 0 else (cost(e) if e["result"] == "admitted_fail_open" else 0)


def analyze(run, label, tenants, rows, md):
    meta, logs, _ = load_run(run)
    bounds = phase_bounds(meta, logs)
    kill, restart = meta["kill_ns"], meta["restart_ns"]

    # Recovery: how long after the restart requests were still affected by the outage.
    after = [e for e in logs if e["admit_ts"] >= restart]
    hurt = [e["admit_ts"] for e in after if e["result"] in ("rejected_limiter_error", "admitted_fail_open")]
    first_ok = min((e["admit_ts"] for e in after if e["result"] == "admitted"), default=None)
    during = [e["admit_ts"] for e in logs if kill <= e["admit_ts"] < restart
              and e["result"] in ("rejected_limiter_error", "admitted_fail_open")]
    rec = {
        "redis_ready_s": (meta["redis_ready_ns"] - restart) / 1e9,
        "last_affected_s": (max(hurt) - restart) / 1e9 if hurt else None,
        "first_admitted_s": (first_ok - restart) / 1e9 if first_ok else None,
        "first_affected_after_kill_s": (min(during) - kill) / 1e9 if during else None,
        "fallback_after_kill_s": [(t - kill) / 1e9 for t in sorted(meta["fallback_ns"]) if t >= kill],
        "recovered_after_restart_s": [(t - restart) / 1e9 for t in sorted(meta["recovered_ns"]) if t >= restart],
        # Per tenant: the first `admitted` request at or after the restart.
        "tenant_first_admitted_s": {
            t: min(((e["admit_ts"] - restart) / 1e9 for e in after if e["tenant"] == t and e["result"] == "admitted"),
                   default=None)
            for t in tenants},
    }

    for ph, (a, b) in bounds.items():
        sel = [e for e in logs if a <= e["admit_ts"] < b]
        window = (b - a) / 1e9
        lat_all = [e["total_ms"] for e in sel]
        lat_adm = [e["total_ms"] for e in sel if e["result"] in USED]
        for ten in sorted(tenants) + ["all"]:
            s = sel if ten == "all" else [e for e in sel if e["tenant"] == ten]
            used = [e for e in s if e["result"] in USED]
            adm = sum(charged(e) for e in used)
            net = sum(cost(e) for e in used)
            if ten == "all":
                bound = sum(t["burst"] + t["tpm"] * window / 60 for t in tenants.values())
                over = sum(max(0.0, r["overshoot_tokens"]) for r in rows if r["run"] == run and r["phase"] == ph)
            else:
                bound = tenants[ten]["burst"] + tenants[ten]["tpm"] * window / 60
                over = net - bound
            row = {
                "run": run, "phase": ph, "tenant": ten, "window_s": round(window, 3),
                "requests": len(s),
                **{k: sum(1 for e in s if e["result"] == k) for k in RESULTS_KEYS},
                "other": sum(1 for e in s if e["result"] not in RESULTS_KEYS),
                "admitted_tokens": adm, "refund_tokens": adm - net, "used_tokens": net,
                "bound_tokens": round(bound, 1),
                "overshoot_tokens": round(over, 1),
                "lat_all_p50_ms": round(pct(lat_all, .5), 2), "lat_all_p99_ms": round(pct(lat_all, .99), 2),
                "lat_admitted_p50_ms": round(pct(lat_adm, .5), 2), "lat_admitted_p99_ms": round(pct(lat_adm, .99), 2),
            }
            if ten != "all":
                row["lat_all_p50_ms"] = row["lat_all_p99_ms"] = row["lat_admitted_p50_ms"] = row["lat_admitted_p99_ms"] = ""
            rows.append(row)
    return meta, logs, rec


def write_md(path, runs, rows, tenants):
    out = io.StringIO()
    p = lambda *a: print(*a, file=out)
    p("# Redis crash: results (#35)")
    p()
    p("Generated by `analyze.py` from `logs/`. See [README](../README.md) for the setup and definitions.")
    p()
    p("## Requests by result, latency")
    p()
    p("All tenants. Latency is the gateway's `total_ms` (arrival → response end, mock workers not sleeping),"
      " over every request in the phase and over admitted ones (`admitted` + `admitted_fail_open`).")
    p()
    p("| run | phase | s | requests | admitted | rejected_quota | rejected_limiter_error | admitted_fail_open "
      "| P50 / P99 all (ms) | P50 / P99 admitted (ms) |")
    p("|---|---|--:|--:|--:|--:|--:|--:|--:|--:|")
    for run, label, *_ in runs:
        for ph in PHASES:
            r = next(r for r in rows if r["run"] == run and r["phase"] == ph and r["tenant"] == "all")
            p(f"| {label} | {ph} | {r['window_s']:.1f} | {r['requests']:,} | {r['admitted']:,} | {r['rejected_quota']:,} "
              f"| {r['rejected_limiter_error']:,} | {r['admitted_fail_open']:,} "
              f"| {fmt(r['lat_all_p50_ms'])} / {fmt(r['lat_all_p99_ms'])} "
              f"| {fmt(r['lat_admitted_p50_ms'])} / {fmt(r['lat_admitted_p99_ms'])} |")
    p()
    p("## Overshoot against the bucket bound")
    p()
    p("Per tenant: used = admitted − refunds; bound = burst + tpm × window / 60; overshoot = used − bound"
      " (positive = over quota). `steady→end` is the whole run after warm-up.")
    p()
    p("| run | phase | " + " | ".join(f"{t} used / bound (overshoot)" for t in sorted(tenants)) + " |")
    p("|---|---|" + "--:|" * len(tenants))
    for run, label, *_ in runs:
        for ph in ["steady", "outage", "recovery", "steady→end"]:
            cells = []
            for t in sorted(tenants):
                r = next(r for r in rows if r["run"] == run and r["phase"] == ph and r["tenant"] == t)
                o = r["overshoot_tokens"]
                tag = f"**+{o:,.0f}**" if o > 0 else f"{o:,.0f}"
                cells.append(f"{r['used_tokens']:,} / {r['bound_tokens']:,.0f} ({tag})")
            p(f"| {label} | {ph} | " + " | ".join(cells) + " |")
    p()
    p("## Timeline and recovery")
    p()
    p("Seconds. Kill and restart are when `docker kill` / `docker start` were issued, relative to the load start;"
      " the other times are relative to the kill (detection) or the restart (recovery).")
    p()
    p("| run | kill at | restart at | Redis answers PING | first affected request after kill "
      "| last affected request after restart | first `admitted` after restart | B: fallback after kill (per node) "
      "| B: recovered after restart (per node) |")
    p("|---|--:|--:|--:|--:|--:|--:|---|---|")
    for run, label, meta, rec in runs:
        t0 = meta["t0_ns"]
        f = lambda x: "–" if x is None else f"{x:.3f}"
        lst = lambda xs: ", ".join(f"{x:.2f}" for x in xs) if xs else "–"
        p(f"| {label} | {(meta['kill_ns'] - t0) / 1e9:.3f} | {(meta['restart_ns'] - t0) / 1e9:.3f} "
          f"| +{rec['redis_ready_s']:.3f} | {f(rec['first_affected_after_kill_s'])} | {f(rec['last_affected_s'])} "
          f"| {f(rec['first_admitted_s'])} | {lst(rec['fallback_after_kill_s'])} | {lst(rec['recovered_after_restart_s'])} |")
    p()
    b_runs = [x for x in runs if x[0] in ("b-sync-pre77", "b-sync")]
    if len(b_runs) == 2:
        p("## B before and after #77")
        p()
        p("#77 made the share floor use the real request size and stopped the push after an outage from"
          " putting the shared bucket into debt. Admitted / all requests per tenant and phase, and the"
          " first `admitted` request per tenant after `docker start` (s).")
        p()
        p("| run | tenant | steady | outage | recovery | used tokens, steady→end | first admitted after restart |")
        p("|---|---|--:|--:|--:|--:|--:|")
        for run, label, meta, rec in b_runs:
            for t in sorted(tenants):
                get = lambda ph: next(r for r in rows if r["run"] == run and r["phase"] == ph and r["tenant"] == t)
                cells = [f"{get(ph)['admitted']} / {get(ph)['requests']}" for ph in ("steady", "outage", "recovery")]
                first = rec["tenant_first_admitted_s"][t]
                p(f"| {label} | {t} | " + " | ".join(cells) + f" | {get('steady→end')['used_tokens']:,} "
                  f"| {'never' if first is None else f'{first:.1f}'} |")
        p()
    p("Exact times (Unix ns):")
    p()
    p("| run | load start | kill | restart | Redis ready |")
    p("|---|--:|--:|--:|--:|")
    for run, label, meta, rec in runs:
        p(f"| {run} | {meta['t0_ns']} | {meta['kill_ns']} | {meta['restart_ns']} | {meta['redis_ready_ns']} |")
    open(path, "w").write(out.getvalue())


def plot(path, runs, all_logs, tenants):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    blue, orange = "#2a78d6", "#eb6834"  # categorical slots 1 and 2 (validated default palette)
    ink, muted, grid, surface = "#0b0b0b", "#52514e", "#e6e5e1", "#fcfcfb"
    quota = sum(t["tpm"] for t in tenants.values()) / 60
    bin_s = 5
    fig, axes = plt.subplots(len(runs), 1, figsize=(9, 2.4 * len(runs) + 0.6), sharex=True, sharey=True,
                             facecolor=surface)
    if len(runs) == 1:
        axes = [axes]
    for ax, (run, label, meta, _), logs in zip(axes, runs, all_logs):
        t0 = meta["t0_ns"]
        nb = int(max((e["admit_ts"] - t0) / 1e9 for e in logs) // bin_s) + 1
        adm, fo = [0.0] * nb, [0.0] * nb
        for e in logs:
            i = int((e["admit_ts"] - t0) / 1e9 // bin_s)
            if 0 <= i < nb and e["result"] in USED:
                (fo if e["result"] == "admitted_fail_open" else adm)[i] += cost(e) / bin_s
        xs = [i * bin_s for i in range(nb + 1)]
        k, r = (meta["kill_ns"] - t0) / 1e9, (meta["restart_ns"] - t0) / 1e9
        ax.set_facecolor(surface)
        ax.axvspan(k, r, color=grid, lw=0, zorder=0)
        ax.stairs(adm, xs, fill=True, color=blue, lw=0, label="admitted", zorder=2)
        ax.stairs([a + b for a, b in zip(adm, fo)], xs, baseline=adm, fill=True, color=orange, lw=0,
                  label="admitted_fail_open", zorder=2)
        ax.axhline(quota, color=muted, lw=1, ls=(0, (4, 3)), zorder=3)
        for x, name in ((k, "kill"), (r, "restart")):
            ax.axvline(x, color=ink, lw=1, zorder=3)
            ax.text(x + 1.5, 0.97, f"{name} {x:.1f} s", transform=ax.get_xaxis_transform(), va="top",
                    fontsize=8, color=ink)
        ax.text(0.0, 1.03, label, transform=ax.transAxes, fontsize=10, color=ink, weight="bold")
        for s in ("top", "right"):
            ax.spines[s].set_visible(False)
        for s in ("left", "bottom"):
            ax.spines[s].set_color(muted)
        ax.tick_params(colors=muted, labelsize=8)
        ax.grid(axis="y", color=grid, lw=0.8)
        ax.set_axisbelow(True)
        ax.set_ylabel("tokens/s", color=muted, fontsize=9)
    axes[0].text(axes[0].get_xlim()[1], quota, " quota\n (Σ tpm/60)", va="center", fontsize=8, color=muted)
    axes[-1].set_xlabel(f"seconds since load start ({bin_s} s bins; outage shaded)", color=muted, fontsize=9)
    h, l = axes[1 if len(axes) > 1 else 0].get_legend_handles_labels()
    fig.legend(h, l, loc="upper right", ncol=2, frameon=False, fontsize=9)
    fig.suptitle("Admitted tokens/s through the cluster (5 gateways, all tenants)", x=0.01, ha="left",
                 fontsize=11, color=ink)
    fig.tight_layout(rect=(0, 0, 0.93, 0.97))
    fig.savefig(path, dpi=150, facecolor=surface)


def main():
    tenants = load_tenants()
    os.makedirs(RESULTS, exist_ok=True)
    rows, runs, all_logs = [], [], []
    for run, label in RUNS:
        if not os.path.exists(os.path.join(LOGS, run, "meta.json")):
            print(f"skipping {run}: no logs/{run}/meta.json", file=sys.stderr)
            continue
        meta, logs, rec = analyze(run, label, tenants, rows, None)
        runs.append((run, label, meta, rec))
        all_logs.append(logs)
        if meta["redis_starts"] != 2:
            print(f"WARNING {run}: Redis started {meta['redis_starts']} times (want 2)", file=sys.stderr)
    with open(os.path.join(RESULTS, "summary.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    write_md(os.path.join(RESULTS, "summary.md"), runs, rows, tenants)
    plot(os.path.join(RESULTS, "admitted_tokens.png"), runs, all_logs, tenants)
    print(open(os.path.join(RESULTS, "summary.md")).read())


if __name__ == "__main__":
    main()
