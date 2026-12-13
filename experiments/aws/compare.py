"""EC2 across availability zones (#44) vs the local cluster (#32): tables and a plot.

Compares, per strategy (A redis, B sync, C gossip), the near-quota `normal` runs on EC2
(`<strategy>-normal-n5-s6-aws-r<rep>`, made by experiments/aws/run_all.sh) with the same runs on
the local Compose cluster (`<strategy>-normal-n5-s6-r<rep>`, #32). Reads summary.csv and each
run's analysis.csv, timeseries.csv and meta.json in experiments/results/, and writes into
experiments/aws/:

    summary.md          mean (min-max) over repetitions 1-3: accuracy, latency, limiter calls, where
                        the false rejections fall, B's sync loop, every run; and the token-budget
                        alert check (EC2 runs made with the alerts, listed on their own)
    ec2_vs_local.png    false rejections, gateway TTFT P50 / P99 and Reserve P50, local vs EC2

Usage: python3 experiments/aws/compare.py
Needs matplotlib for the plot; the tables are stdlib only.
"""
import csv
import io
import json
import os
import re
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "..", "results")

STRATEGIES = ("redis", "sync", "gossip")
LABEL = {"redis": "A · redis", "sync": "B · sync", "gossip": "C · gossip"}
WHERE = ("local", "ec2")
WHERE_LABEL = {"local": "local", "ec2": "EC2"}
TENANTS = ("tenant-large", "tenant-medium", "tenant-small")
RUN_RE = re.compile(r"^(none|redis|sync|gossip)-normal-n5-s6(-aws)?-r(\d+)$")
# The near-quota window's bursts, in timeseries.csv seconds (since the first admission); every
# false rejection in #32 and #44 falls in one of them.
BURSTS = (("379 s", 370, 390), ("454 s", 445, 462), ("477–488 s", 470, 492), ("498–509 s", 494, 512))

# Same strategy colors as experiments/normal/plot.py (validated categorical slots 1-3); local is
# drawn hatched and EC2 solid, so the environment never depends on color alone.
COLOR = {"redis": "#257de0", "sync": "#f47230", "gossip": "#00b894"}
INK, MUTED, GRID, SURFACE = "#191919", "#666666", "#e6e5e1", "#ffffff"


def read_csv(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def load_runs():
    """{(strategy, where): [summary row + meta, ...]} by repetition; strategy "none" is EC2's baseline."""
    runs = defaultdict(list)
    for row in read_csv(os.path.join(RESULTS, "summary.csv")):
        m = RUN_RE.match(row["run_id"])
        if not m:
            continue
        strategy, aws, rep = m.groups()
        row["_rep"] = int(rep)
        row["_meta"] = json.load(open(os.path.join(RESULTS, row["run_id"], "meta.json")))
        row["_all"] = {r["tenant"]: r for r in read_csv(os.path.join(RESULTS, row["run_id"], "analysis.csv"))}
        runs[(strategy, "ec2" if aws else "local")].append(row)
    for v in runs.values():
        v.sort(key=lambda r: r["_rep"])
    return runs


def false_rejection_times(run_id):
    """[(t_s, count)] for the whole run (tenant ALL)."""
    return [(int(r["t_s"]), int(r["false_rejections"]))
            for r in read_csv(os.path.join(RESULTS, run_id, "timeseries.csv"))
            if r["tenant"] == "ALL" and int(r["false_rejections"]) > 0]


def ms(seconds):
    return float(seconds) * 1000


def stats(values):
    vals = [float(v) for v in values]
    return sum(vals) / len(vals), min(vals), max(vals)


def fmt(values, digits=0):
    """Mean, then (min–max) only if they print differently (as experiments/normal/plot.py)."""
    mean, lo, hi = stats(values)
    f = (lambda x, d=digits: f"{x:,.{d}f}")
    if f(lo) == f(hi):
        return f(mean)
    m = f(mean, 1) if digits == 0 and abs(mean) < 100 and abs(mean - round(mean)) > 1e-9 else f(mean)
    return f"{m} ({f(lo)}–{f(hi)})"


# Metrics shared by the tables and the plot: key -> (header, getter, digits)
METRICS = {
    "served": ("served", lambda r: r["served"], 0),
    "429": ("429s", lambda r: r["rejected_quota"], 0),
    "over_tok": ("overshoot tokens", lambda r: r["overshoot_tokens"], 0),
    "over_pct": ("overshoot %", lambda r: r["overshoot_pct"], 2),
    "fr": ("false rejections", lambda r: r["false_rejections"], 0),
    "ttft50": ("gw TTFT P50 ms", lambda r: r["gw_ttft_p50_ms"], 2),
    "ttft99": ("gw TTFT P99 ms", lambda r: r["gw_ttft_p99_ms"], 1),
    "total99": ("gw total P99 ms", lambda r: r["gw_total_p99_ms"], 1),
    "res50": ("Reserve P50 ms", lambda r: ms(r["_meta"]["limiter_reserve_p50_s"]), 2),
    "res99": ("Reserve P99 ms", lambda r: ms(r["_meta"]["limiter_reserve_p99_s"]), 1),
    "cl50": ("client TTFT P50 ms", lambda r: r["_all"]["ALL"]["client_ttft_p50_ms"], 2),
    "cl99": ("client TTFT P99 ms", lambda r: r["_all"]["ALL"]["client_ttft_p99_ms"], 1),
}


def col(rows, key):
    _, get, digits = METRICS[key]
    return fmt([get(r) for r in rows], digits)


def base_ttft(runs, where, key):
    """Median of the no-limiter runs' key in one environment."""
    vals = sorted(float(r[key]) for r in runs[("none", where)])
    mid = len(vals) // 2
    return vals[mid] if len(vals) % 2 else (vals[mid - 1] + vals[mid]) / 2


def added(runs, row, where, key):
    """What the limiter adds: this run's key minus the same environment's no-limiter median.
    (summary.csv's added_gw_ttft_* uses the #28 baseline, another trace window.)"""
    return float(row[key]) - base_ttft(runs, where, key)


def max_host_offset(row):
    offs = row["_meta"].get("aws", {}).get("clock_offsets_ms", {})
    vals = [abs(v) for v in offs.values() if v is not None]
    return f"{max(vals):.3f}" if vals else ""


def reps(runs, where):
    """Repetitions per strategy in one environment, e.g. "3" or "4"."""
    n = sorted({len(v) for (s, w), v in runs.items() if w == where and s in STRATEGIES})
    return "–".join(str(x) for x in n)


def write_summary(runs, alert_runs, path):
    out = io.StringIO()
    p = lambda s="": out.write(s + "\n")
    ec2 = [r for (s, w), v in runs.items() if w == "ec2" for r in v]
    local = [r for (s, w), v in runs.items() if w == "local" for r in v]
    m0 = ec2[0]["_meta"]
    azs = m0["aws"]["azs"]
    p("# EC2 across availability zones (#44) vs local (#32): summary")
    p()
    p(f"Generated by `compare.py` from `experiments/results/`. Mean over the repetitions (local "
      f"{reps(runs, 'local')}, EC2 {reps(runs, 'ec2')} per strategy), (min–max) when "
      "they differ. Both: the `normal` scenario near quota (BurstGPT hour 540 at speed 6, ~0.94× every "
      "tenant's quota), N = 5 gateways, `TIME_SCALE=0`, the same 1,396 requests.")
    p()
    p("| | local (#32) | EC2 (#44) |")
    p("|---|---|---|")
    lh = local[0]["_meta"]["host"]
    p(f"| hosts | one {lh['cpu']} laptop, Docker Desktop ({lh['docker_cpus']} CPUs): every container on one "
      f"bridge network | 7 × {m0['aws']['instance_type']} in {m0['aws']['region']}, containers on the host network |")
    p(f"| placement | — | gateways gw-1…gw-5 in {', '.join(azs[f'gw-{i}'][-1] for i in range(1, 6))}; "
      f"Redis (infra) and HAProxy + loadgen (client) in {azs['infra'][-1]}; one mock worker on each gateway host |")
    p(f"| commit | {', '.join(sorted({r['git_commit'] for r in local}))} | "
      f"{', '.join(sorted({r['git_commit'] for r in ec2}))} |")
    p()
    p("## Accuracy")
    p()
    p("| strategy | where | served | 429s | overshoot tokens | overshoot % | false rejections |")
    p("|---|---|--:|--:|--:|--:|--:|")
    for s in STRATEGIES:
        for w in WHERE:
            rows = runs.get((s, w), [])
            if rows:
                p(f"| {LABEL[s]} | {WHERE_LABEL[w]} | {col(rows, 'served')} | {col(rows, '429')} | "
                  f"{col(rows, 'over_tok')} | {col(rows, 'over_pct')} | {col(rows, 'fr')} |")
    p()
    p("### Where the false rejections fall")
    p()
    p("False rejections summed over each environment's repetitions, by burst of the near-quota window "
      "(`timeseries.csv` seconds, since the first admitted request).")
    p()
    p("| strategy | where | " + " | ".join(b[0] for b in BURSTS) + " | other | total |")
    p("|---|---|" + "--:|" * (len(BURSTS) + 2))
    for s in STRATEGIES:
        for w in WHERE:
            rows = runs.get((s, w), [])
            if not rows:
                continue
            counts = [0] * (len(BURSTS) + 1)
            for r in rows:
                for t, n in false_rejection_times(r["run_id"]):
                    i = next((k for k, (_, lo, hi) in enumerate(BURSTS) if lo <= t <= hi), len(BURSTS))
                    counts[i] += n
            p(f"| {LABEL[s]} | {WHERE_LABEL[w]} | " + " | ".join(str(c) for c in counts) + f" | {sum(counts)} |")
    p()
    p("## Latency")
    p()
    p("Gateway TTFT and total: admitted requests, from the gateway logs (LB → gateway → limiter → local "
      "mock worker, which doesn't sleep). Reserve: the limiter call alone, from Prometheus's histogram "
      "(interpolated within buckets). Client TTFT: from loadgen, so on EC2 it includes the client → "
      "gateway hop, across AZs for 3 of 5 gateways.")
    p()
    p("| strategy | where | gw TTFT P50 ms | gw TTFT P99 ms | gw total P99 ms | Reserve P50 ms | Reserve P99 ms "
      "| client TTFT P50 ms | client TTFT P99 ms |")
    p("|---|---|--:|--:|--:|--:|--:|--:|--:|")
    for s in STRATEGIES:
        for w in WHERE:
            rows = runs.get((s, w), [])
            if rows:
                p(f"| {LABEL[s]} | {WHERE_LABEL[w]} | " + " | ".join(
                    col(rows, k) for k in ("ttft50", "ttft99", "total99", "res50", "res99", "cl50", "cl99")) + " |")
    if all(runs.get(("none", w)) for w in WHERE):
        p()
        p("### Added by the limiter")
        p()
        p("Gateway TTFT minus the median no-limiter run (`LIMITER=none`, same window and settings) in the "
          "same environment: " + "; ".join(
              f"{WHERE_LABEL[w]} {len(runs[('none', w)])} run(s), P50 {base_ttft(runs, w, 'gw_ttft_p50_ms'):.2f} ms, "
              f"P99 {base_ttft(runs, w, 'gw_ttft_p99_ms'):.2f} ms" for w in WHERE) +
          ". A P99 rests on a run's slowest ~14 requests, so it moves between repetitions by itself "
          "(local no-limiter: 6.3–8.6 ms); read P99 differences of a couple of ms as noise.")
        p()
        p("| strategy | where | added P50 ms | added P99 ms |")
        p("|---|---|--:|--:|")
        for s in STRATEGIES:
            for w in WHERE:
                rows = runs.get((s, w), [])
                if rows:
                    p(f"| {LABEL[s]} | {WHERE_LABEL[w]} | {fmt([added(runs, r, w, 'gw_ttft_p50_ms') for r in rows], 2)} "
                      f"| {fmt([added(runs, r, w, 'gw_ttft_p99_ms') for r in rows], 2)} |")
    sync = runs.get(("sync", "ec2"), [])
    if sync:
        p()
        p("## B's sync loop on EC2")
        p()
        p("One Redis round trip per gateway per Δ = 100 ms, so ~N/Δ = 50 rounds/s; 3 of the 5 gateways "
          "sync across AZs.")
        p()
        p("| rounds/s | sync P50 ms | sync P99 ms | fallbacks to the fixed share |")
        p("|--:|--:|--:|--:|")
        m = [r["_meta"] for r in sync]
        p(f"| {fmt([x['sync_rounds_per_s'] for x in m], 1)} | {fmt([ms(x['sync_p50_s']) for x in m], 2)} | "
          f"{fmt([ms(x['sync_p99_s']) for x in m], 2)} | {fmt([x['sync_fallbacks'] for x in m])} |")
    if alert_runs:
        p()
        p("## Token-budget alert check")
        p()
        p("A separate EC2 run of one repetition, on a fresh cluster with the same setup, made to check the "
          "token-budget alerts ([`deploy/prometheus/rules/token-budget.yml`]"
          "(../../deploy/prometheus/rules/token-budget.yml)); its numbers are not in the tables above. "
          "`run.sh` checked that both alerts were loaded before each run started. Fired: seconds each "
          "alert was firing during the replay, per tenant (evaluated every 5 s). Near: a tenant used "
          "≥ 90 % of its tpm in the last 60 s, for 10 s; over: more than burst + tpm, which only "
          "overshoot can cause.")
        p()
        p("| run | alerts loaded | served | 429s | overshoot tokens | false rejections "
          "| TenantNearTokenBudget fired (s) | TenantOverTokenBudget fired (s) |")
        p("|---|---|--:|--:|--:|--:|---|---|")
        order = {s: i for i, s in enumerate(("none",) + STRATEGIES)}
        for r in sorted(alert_runs, key=lambda r: (order.get(r["strategy"], 9), r["_rep"])):
            a = r["_meta"]["aws"]
            fired = a.get("token_alerts_fired_s") or {}
            cell = lambda name: ", ".join(f"{t} {sec}" for t, sec in sorted(fired.get(name, {}).items())) or "—"
            p(f"| {r['run_id']} | {', '.join(a['token_alert_rules'])} | {r['served']} | {r['rejected_quota']} "
              f"| {r['overshoot_tokens']} | {r['false_rejections']} | {cell('TenantNearTokenBudget')} "
              f"| {cell('TenantOverTokenBudget')} |")
    p()
    p("## Runs")
    p()
    p("Clock offset: median gateway `admit_ts` − loadgen `send_ts` (analyze.py). It includes the "
      "client → LB → gateway hop, so EC2's ~0.4 ms is mostly that network hop, not clock error. "
      "Hosts: on EC2, the largest offset of any host from Amazon Time Sync (chrony) at the end of "
      "the run.")
    p()
    p("| run | served | 429s | overshoot tokens | false rejections | gw TTFT P50 / P99 ms "
      "| Reserve P50 / P99 ms | clock offset ms | hosts ms |")
    p("|---|--:|--:|--:|--:|--:|--:|--:|--:|")
    for s in ("none",) + STRATEGIES:
        for w in WHERE:
            for r in runs.get((s, w), []):
                p(f"| {r['run_id']} | {r['served']} | {r['rejected_quota']} | {r['overshoot_tokens']} | "
                  f"{r['false_rejections']} | {r['gw_ttft_p50_ms']} / {r['gw_ttft_p99_ms']} | "
                  f"{ms(r['_meta']['limiter_reserve_p50_s']):.2f} / {ms(r['_meta']['limiter_reserve_p99_s']):.2f} | "
                  f"{r['clock_offset_ms']} | {max_host_offset(r)} |")
    with open(path, "w") as f:
        f.write(out.getvalue())


def style(ax):
    ax.set_facecolor(SURFACE)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(MUTED)
    ax.tick_params(colors=MUTED, labelsize=8)
    ax.grid(axis="y", color=GRID, lw=0.8)
    ax.set_axisbelow(True)


def paired_bars(ax, runs, key, title, label_digits=None):
    """Per strategy: local (hatched) and EC2 (solid) side by side; whiskers min-max over repetitions."""
    _, get, digits = METRICS[key]
    digits = digits if label_digits is None else label_digits
    width = 0.36
    for i, s in enumerate(STRATEGIES):
        for j, w in enumerate(WHERE):
            rows = runs.get((s, w), [])
            if not rows:
                continue
            mean, lo, hi = stats([get(r) for r in rows])
            x = i + (j - 0.5) * (width + 0.04)
            if w == "local":
                ax.bar(x, mean, width, color=SURFACE, edgecolor=COLOR[s], hatch="////", linewidth=1.5, zorder=2)
            else:
                ax.bar(x, mean, width, color=COLOR[s], edgecolor=SURFACE, linewidth=2, zorder=2)
            if hi > lo:
                ax.errorbar(x, mean, yerr=[[mean - lo], [hi - mean]], fmt="none", ecolor=INK, elinewidth=1,
                            capsize=3, zorder=3)
            ax.annotate(f"{mean:,.{digits}f}", (x, hi), xytext=(0, 3), textcoords="offset points",
                        ha="center", va="bottom", fontsize=7.5, color=INK)
    ax.set_xticks(range(len(STRATEGIES)))
    ax.set_xticklabels([LABEL[s] for s in STRATEGIES], color=INK, fontsize=8.5)
    ax.set_title(title, loc="left", fontsize=10, color=INK, weight="bold")
    ax.margins(y=0.2)
    ax.set_ylim(bottom=0)
    style(ax)


def plot(plt, runs, path):
    from matplotlib.patches import Patch

    fig, axes = plt.subplots(2, 2, figsize=(10, 6.6), facecolor=SURFACE)
    paired_bars(axes[0][0], runs, "fr", "False rejections (requests)", label_digits=1)
    paired_bars(axes[0][1], runs, "res50", "Limiter Reserve call, P50 (ms)")
    paired_bars(axes[1][0], runs, "ttft50", "Gateway TTFT, P50 (ms)")
    # The same request path without a limiter (LIMITER=none), per environment.
    for w, dash in (("local", (0, (4, 3))), ("ec2", (0, (1, 2)))):
        if runs.get(("none", w)):
            y = base_ttft(runs, w, "gw_ttft_p50_ms")
            axes[1][0].axhline(y, color=MUTED, lw=1.2, ls=dash, zorder=1)
            axes[1][0].text(1.0, y, f" no limiter,\n {WHERE_LABEL[w]}: {y:.2f}", transform=axes[1][0].get_yaxis_transform(),
                            va="center", ha="left", fontsize=7, color=MUTED)
    paired_bars(axes[1][1], runs, "ttft99", "Gateway TTFT, P99 (ms)")
    handles = [Patch(facecolor=SURFACE, edgecolor=MUTED, hatch="////", label="local: one laptop, Docker Desktop"),
               Patch(facecolor=MUTED, edgecolor=MUTED, label="EC2: gateways across 3 availability zones")]
    fig.legend(handles=handles, loc="upper center", ncol=2, frameon=False, fontsize=9, labelcolor=INK)
    fig.text(0.01, 0.01, "Near-quota normal load, N = 5, the same 1,396 requests. Overshoot is the same in both "
             f"(A and C: 0; B: 3,830 tokens). Mean of local {reps(runs, 'local')} / EC2 {reps(runs, 'ec2')} "
             "repetitions; whiskers min–max.\n"
             "Reserve P50 from Prometheus histograms; B's and C's are in the lowest bucket in both places.",
             fontsize=7.5, color=MUTED)
    fig.tight_layout(rect=(0, 0.05, 1, 0.95), h_pad=2.2)
    fig.savefig(path, dpi=150, facecolor=SURFACE)
    plt.close(fig)


# The reported results: repetitions 1-3 in both environments. EC2 runs made with the token-budget
# alerts (a separate one-repetition check, r4) are listed only in the alert section.
RESULT_REPS = (1, 2, 3)


def main():
    loaded = load_runs()
    runs = {k: [r for r in v if r["_rep"] in RESULT_REPS] for k, v in loaded.items()}
    runs = {k: v for k, v in runs.items() if v}
    alert_runs = [r for (st, w), v in loaded.items() if w == "ec2" for r in v
                  if r["_meta"].get("aws", {}).get("token_alert_rules") is not None]
    if not any(w == "ec2" for _, w in runs):
        raise SystemExit("no EC2 runs (*-normal-n5-s6-aws-r*) in experiments/results/summary.csv")
    write_summary(runs, alert_runs, os.path.join(HERE, "summary.md"))

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plot(plt, runs, os.path.join(HERE, "ec2_vs_local.png"))
    print("wrote summary.md, ec2_vs_local.png in", os.path.relpath(HERE))


if __name__ == "__main__":
    main()
