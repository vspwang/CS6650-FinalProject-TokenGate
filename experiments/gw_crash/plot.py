"""Gateway-crash experiment (#34): tables and plots from experiments/results/.

Reads the runs made by run_all.sh and, as the no-fault control, #32's near-quota runs
(`<strategy>-normal-n5-s6-r<rep>`: the same trace, speed and settings, so the same requests at the
same moments). Writes into experiments/gw_crash/:

    summary.md       per phase (before the kill / gateway down / after the restart): crash runs,
                     the control over the same seconds, and the difference; recovery per fault
    events.csv       per run: client-error window after the kill, C's membership changes, B's
                     fallback lines, from the container logs in experiments/raw/ (when present)
    timeline.png     admitted tokens/s per strategy, crash run vs control, outage shaded, with
                     false rejections, overshoot and client errors marked
    excess.png       false rejections and client errors per phase, crash minus control

Usage: python3 experiments/gw_crash/plot.py
Needs matplotlib for the plots; the tables are stdlib only.
"""
import csv
import io
import json
import os
import re
from collections import defaultdict
from datetime import datetime, timezone
from functools import lru_cache

HERE = os.path.dirname(os.path.abspath(__file__))
EXP = os.path.join(HERE, "..")
RESULTS = os.path.join(EXP, "results")
RAW = os.path.join(EXP, "raw")

STRATEGIES = ("redis", "sync", "gossip")
LABEL = {"redis": "A · redis", "sync": "B · sync", "gossip": "C · gossip"}
TENANTS = ("tenant-large", "tenant-medium", "tenant-small")
PHASES = ("before", "down", "after")
PHASE_LABEL = {"before": "before the kill", "down": "gateway down", "after": "after the restart"}
# Run sets: (key, label). "main" is compared with the #32 control; the others are one run each.
SETS = (("main", "gw-3 killed, TIME_SCALE=0"), ("slow", "gw-3 killed, TIME_SCALE=1 (TAG=slow)"),
        ("holder", "gw-2 killed (tenant-small's only C holder)"))
RUN_RE = re.compile(r"^(redis|sync|gossip)-(gw-crash|gw-crash-holder|normal)-n5-s6(-slow)?-r(\d+)$")

# Validated default categorical slots 1-3 (blue, orange, aqua) and neutral inks, as normal/plot.py.
COLOR = {"redis": "#257de0", "sync": "#f47230", "gossip": "#00b894"}
INK, MUTED, GRID, SURFACE, SHADE = "#191919", "#666666", "#e6e5e1", "#ffffff", "#f1efe8"
SERIES_KEYS = ("requests", "served", "rejected", "overshoot_requests", "overshoot_tokens",
               "false_rejections", "used_tokens", "client_errors")


def classify(run_id):
    """(set, strategy, rep) for a gw-crash run, ("control", strategy, rep) for a #32 near-quota run."""
    m = RUN_RE.match(run_id)
    if not m:
        return None
    strategy, scenario, slow, rep = m.groups()
    if scenario == "normal":
        return None if slow else ("control", strategy, int(rep))
    if scenario == "gw-crash-holder":
        return None if slow else ("holder", strategy, int(rep))
    return ("slow" if slow else "main", strategy, int(rep))


def load_runs():
    """{(set, strategy): [summary row, ...]} sorted by repetition."""
    runs = defaultdict(list)
    with open(os.path.join(RESULTS, "summary.csv")) as f:
        for row in csv.DictReader(f):
            key = classify(row["run_id"])
            if key:
                kind, strategy, rep = key
                row["_rep"] = rep
                runs[(kind, strategy)].append(row)
    for v in runs.values():
        v.sort(key=lambda r: r["_rep"])
    return runs


def read_csv(run_id, name):
    with open(os.path.join(RESULTS, run_id, name)) as f:
        return list(csv.DictReader(f))


@lru_cache(maxsize=None)
def timeseries(run_id):
    """{tenant: {t_s: {key: number}}} including ALL."""
    ts = defaultdict(dict)
    for r in read_csv(run_id, "timeseries.csv"):
        ts[r["tenant"]][int(r["t_s"])] = {k: float(r[k] or 0) for k in SERIES_KEYS}
    return ts


def faults(run_id):
    """(kill_t_s, start_t_s) from faults.csv, plus the rows."""
    rows = read_csv(run_id, "faults.csv")
    kill = next(float(r["t_s"]) for r in rows if r["fault"] == "gw-kill")
    start = next(float(r["t_s"]) for r in rows if r["fault"] == "gw-start")
    return kill, start, rows


def last_s(run_id):
    return max(timeseries(run_id)["ALL"])


def phase_of(t, kill, start):
    # A 1 s bin belongs to the phase its start is in; the kill's own bin counts as "down".
    if t < int(kill):
        return "before"
    if t < int(start):
        return "down"
    return "after"


def phase_sums(ts, kill, start, end=None):
    """{tenant: {phase: {key: sum}}}, over seconds up to `end` (all when None)."""
    out = {}
    for tenant, bins in ts.items():
        acc = {p: defaultdict(float) for p in PHASES}
        for t, row in bins.items():
            if end is not None and t > end:
                continue
            p = phase_of(t, kill, start)
            for k, v in row.items():
                acc[p][k] += v
        out[tenant] = acc
    return out


def mean(xs):
    xs = list(xs)
    return sum(xs) / len(xs) if xs else float("nan")


def fmt(values, digits=0):
    """Mean, then (min–max) only if they print differently (as normal/plot.py)."""
    vals = [float(v) for v in values]
    if not vals:
        return "–"
    m, lo, hi = mean(vals), min(vals), max(vals)
    f = (lambda x, d=digits: f"{x:,.{d}f}")
    if f(lo) == f(hi):
        return f(m)
    mm = f(m, 1) if digits == 0 and abs(m) < 100 and abs(m - round(m)) > 1e-9 else f(m)
    return f"{mm} ({f(lo)}–{f(hi)})"


def signed(x, digits=0):
    s = f"{x:+,.{digits}f}" if digits or abs(x - round(x)) < 1e-9 else f"{x:+,.1f}"
    return "0" if s in ("+0", "-0", "+0.0", "-0.0") else s


# ---- container logs (experiments/raw/<run>/gw-i.stdout.log, written by run.sh)

TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?Z\s+(.*)$")


def docker_ns(stamp, frac):
    sec = datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()
    return int(sec) * 10**9 + int(((frac or ".0")[1:] + "000000000")[:9])


def container_events(run_id, t0_ns, victim):
    """Lines worth timing from the container logs, as (t_s, node, event, detail). t0_ns is the
    run's t_s = 0 in Unix ns. Empty when the raw folder is gone."""
    d = os.path.join(RAW, run_id)
    out = []
    if not os.path.isdir(d):
        return out
    for name in sorted(os.listdir(d)):
        m = re.match(r"^(gw-\d+)\.stdout\.log$", name)
        if not m:
            continue
        node = m.group(1)
        with open(os.path.join(d, name), errors="replace") as f:
            for line in f:
                tm = TS_RE.match(line.strip())
                if not tm:
                    continue
                ns = docker_ns(tm.group(1), tm.group(2))
                body = tm.group(3)
                try:
                    j = json.loads(body)
                except ValueError:
                    j = None
                t = round((ns - t0_ns) / 1e9, 3)
                if t < 0:  # startup and warm-up
                    continue
                if j and j.get("msg") == "member" and j.get("peer") == victim and not j.get("self"):
                    out.append((t, node, "member-" + str(j.get("event")), victim))
                elif j and j.get("msg") == "member" and j.get("self"):
                    continue
                elif re.search(r"fall(ing)? ?back|sync recovered|listening|starting", body, re.I):
                    msg = j.get("msg") if j else body[:80]
                    out.append((t, node, "log", msg))
    out.sort()
    return out


def t0_ns_of(run_id):
    """Unix ns of t_s = 0: the earliest admit_ts in the run's gateway logs (as analyze.py)."""
    d = os.path.join(RAW, run_id)
    best = None
    if not os.path.isdir(d):
        return None
    for name in os.listdir(d):
        if re.match(r"^gw-\d+\.jsonl$", name):
            with open(os.path.join(d, name)) as f:
                for line in f:
                    try:
                        ts = json.loads(line)["admit_ts"]
                    except (ValueError, KeyError):
                        continue
                    best = ts if best is None else min(best, ts)
    return best


def victim_of(kind):
    return "gw-2" if kind == "holder" else "gw-3"


def client_error_window(ts, kill, start):
    """(first, last, count) of client-error seconds in [kill - 5, kill + 30) and the same around the
    restart. timeseries.csv bins a request by when it was sent, so a request in flight when the
    gateway dies lands just before the kill."""
    res = {}
    for name, at in (("kill", kill), ("start", start)):
        secs = [t for t, r in ts["ALL"].items() if int(at) - 5 <= t < int(at) + 30 and r["client_errors"] > 0]
        n = sum(ts["ALL"][t]["client_errors"] for t in secs)
        res[name] = (min(secs) if secs else None, max(secs) if secs else None, int(n))
    return res


# ---- summary.md

def write_summary(runs, path, events):
    out = io.StringIO()
    p = lambda s="": out.write(s + "\n")
    commits = sorted({r["git_commit"] for (k, _), v in runs.items() if k != "control" for r in v})
    n_main = max((len(runs.get(("main", s), [])) for s in STRATEGIES), default=0)
    p("# Gateway crash (#34): summary")
    p()
    p(f"Generated by `plot.py` from `experiments/results/`. N = 5 gateways, the #32 near-quota window "
      f"(1,396 requests per run). Main set: {n_main} repetitions per strategy, mean (min–max) when they "
      f"differ; control: #32's `<strategy>-normal-n5-s6-r*` runs over the same seconds. "
      f"Commit {', '.join(commits) or '–'}.")
    p()
    p("Phases are by `timeseries.csv` second (t_s, from the first admitted request): **before** the kill, "
      "gateway **down** (from the kill's second), **after** the restart (from its second to the end).")
    p()

    # Fault times.
    p("## Fault times and recovery")
    p()
    p("`recovery_s` is analyze.py's: from the fault to the first 10 healthy seconds (no overshoot, false "
      "rejection or client error, ≥ 5 requests). It counts every false rejection, including those the "
      "control has at the same moment, so read it next to the excess columns below.")
    p()
    p("| set | strategy | rep | kill t_s | restart t_s | kill: recovery s | restart: recovery s "
      "| client errors near the kill (t_s, count) | near the restart |")
    p("|---|---|--:|--:|--:|--:|--:|--:|--:|")
    for kind, _ in SETS:
        for s in STRATEGIES:
            for r in runs.get((kind, s), []):
                kill, start, fr = faults(r["run_id"])
                rec = {x["fault"]: x["recovery_s"] or "never" for x in fr}
                ce = client_error_window(timeseries(r["run_id"]), kill, start)
                cell = lambda w: "none" if w[0] is None else f"{w[0]}–{w[1]}, {w[2]}"
                p(f"| {kind} | {LABEL[s]} | {r['_rep']} | {kill:.2f} | {start:.2f} | {rec.get('gw-kill', '')} "
                  f"| {rec.get('gw-start', '')} | {cell(ce['kill'])} | {cell(ce['start'])} |")
    p()

    # Per phase, main set vs control.
    p("## Per phase: crash runs vs the #32 control (all tenants)")
    p()
    p("Excess = crash − control (mean over repetitions). The control is cut at each strategy's mean kill "
      "and restart seconds.")
    p()
    p("| strategy | phase | requests | served (crash / control) | 429s (crash / control) | client errors "
      "| overshoot tokens (crash / control) | false rejections (crash / control) | excess false rejections "
      "| used tokens, excess |")
    p("|---|---|--:|--:|--:|--:|--:|--:|--:|--:|")
    for s in STRATEGIES:
        crash = runs.get(("main", s), [])
        ctrl = runs.get(("control", s), [])
        if not crash:
            continue
        fl = [faults(r["run_id"])[:2] for r in crash]
        kill, start = mean(f[0] for f in fl), mean(f[1] for f in fl)
        end = min(last_s(r["run_id"]) for r in crash)
        cp = [phase_sums(timeseries(r["run_id"]), *f)["ALL"] for r, f in zip(crash, fl)]
        kp = [phase_sums(timeseries(r["run_id"]), kill, start, end)["ALL"] for r in ctrl]
        for ph in PHASES:
            c = lambda k: [x[ph][k] for x in cp]
            k_ = lambda k: [x[ph][k] for x in kp]
            both = lambda k: f"{fmt(c(k))} / {fmt(k_(k))}" if kp else fmt(c(k))
            ex = lambda k: signed(mean(c(k)) - mean(k_(k))) if kp else "–"
            p(f"| {LABEL[s]} | {PHASE_LABEL[ph]} | {fmt(c('requests'))} | {both('served')} | {both('rejected')} "
              f"| {fmt(c('client_errors'))} | {both('overshoot_tokens')} | {both('false_rejections')} "
              f"| {ex('false_rejections')} | {ex('used_tokens')} |")
    p()

    # Per tenant, gateway down + after, main set.
    p("## Per tenant: excess over the control")
    p()
    p("| strategy | tenant | phase | served (crash / control) | false rejections (crash / control) "
      "| overshoot tokens (crash / control) | client errors |")
    p("|---|---|---|--:|--:|--:|--:|")
    for s in STRATEGIES:
        crash = runs.get(("main", s), [])
        ctrl = runs.get(("control", s), [])
        if not crash:
            continue
        fl = [faults(r["run_id"])[:2] for r in crash]
        kill, start = mean(f[0] for f in fl), mean(f[1] for f in fl)
        end = min(last_s(r["run_id"]) for r in crash)
        cp = [phase_sums(timeseries(r["run_id"]), *f) for r, f in zip(crash, fl)]
        kp = [phase_sums(timeseries(r["run_id"]), kill, start, end) for r in ctrl]
        for t in TENANTS:
            for ph in ("down", "after"):
                c = lambda k: [x[t][ph][k] for x in cp]
                k_ = lambda k: [x[t][ph][k] for x in kp]
                both = lambda k: f"{fmt(c(k))} / {fmt(k_(k))}" if kp else fmt(c(k))
                p(f"| {LABEL[s]} | {t} | {PHASE_LABEL[ph]} | {both('served')} | {both('false_rejections')} "
                  f"| {both('overshoot_tokens')} | {fmt(c('client_errors'))} |")
    p()

    # Single runs: slow and holder.
    for kind, label in SETS[1:]:
        rows = [(s, r) for s in STRATEGIES for r in runs.get((kind, s), [])]
        if not rows:
            continue
        p(f"## {label}")
        p()
        p("One run each. Control: " + ("none (#32 ran at TIME_SCALE=0)." if kind == "slow" else
                                       "#32's near-quota runs of the same strategy, mean."))
        p()
        p("| strategy | tenant | phase | requests | served | 429s | client errors | overshoot tokens "
          "| false rejections | false rejections, control |")
        p("|---|---|---|--:|--:|--:|--:|--:|--:|--:|")
        for s, r in rows:
            kill, start, _ = faults(r["run_id"])
            ps = phase_sums(timeseries(r["run_id"]), kill, start)
            ctrl = [] if kind == "slow" else runs.get(("control", s), [])
            kp = [phase_sums(timeseries(c["run_id"]), kill, start, last_s(r["run_id"])) for c in ctrl]
            for t in ("ALL",) + TENANTS:
                for ph in PHASES:
                    x = ps[t][ph]
                    kc = fmt([k[t][ph]["false_rejections"] for k in kp]) if kp else "–"
                    p(f"| {LABEL[s]} | {t} | {PHASE_LABEL[ph]} | {x['requests']:,.0f} | {x['served']:,.0f} "
                      f"| {x['rejected']:,.0f} | {x['client_errors']:,.0f} | {x['overshoot_tokens']:,.0f} "
                      f"| {x['false_rejections']:,.0f} | {kc} |")
        p()

    # Container-log events.
    if events:
        p("## Container-log events")
        p()
        p("From `docker logs -t` (Docker's clock), in t_s. Full list: [`events.csv`](events.csv).")
        p()
        p("| run | first peer marks the victim dead (C) | last peer | victim rejoins (C) | B fallback lines |")
        p("|---|--:|--:|--:|--:|")
        for run_id, evs in events.items():
            leave = [t for t, _, e, _ in evs if e == "member-leave"]
            join = [t for t, _, e, _ in evs if e == "member-join" and leave and t > min(leave)]
            fb = sum(1 for _, _, e, d in evs if e == "log" and re.search(r"fall", d or "", re.I))
            p(f"| {run_id} | {min(leave) if leave else '–'} | {max(leave) if leave else '–'} "
              f"| {min(join) if join else '–'} | {fb} |")
        p()

    # Runs.
    p("## Runs")
    p()
    p("| run | served | 429s | client errors | overshoot tokens | false rejections | gw TTFT P50 / P99 ms "
      "| clock offset ms |")
    p("|---|--:|--:|--:|--:|--:|--:|--:|")
    for kind, _ in SETS:
        for s in STRATEGIES:
            for r in runs.get((kind, s), []):
                p(f"| {r['run_id']} | {r['served']} | {r['rejected_quota']} | {r['client_errors']} "
                  f"| {r['overshoot_tokens']} | {r['false_rejections']} | {r['gw_ttft_p50_ms']} / {r['gw_ttft_p99_ms']} "
                  f"| {r['clock_offset_ms']} |")
    with open(path, "w") as f:
        f.write(out.getvalue())


def write_events(events, path):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["run_id", "t_s", "node", "event", "detail"])
        for run_id, evs in events.items():
            for t, node, e, d in evs:
                w.writerow([run_id, t, node, e, d])


def collect_events(runs):
    """Events per run from experiments/raw/; keeps what an older events.csv had for runs whose raw
    folder is gone."""
    old = defaultdict(list)
    path = os.path.join(HERE, "events.csv")
    if os.path.exists(path):
        with open(path) as f:
            for r in csv.DictReader(f):
                old[r["run_id"]].append((float(r["t_s"]), r["node"], r["event"], r["detail"]))
    events = {}
    for kind, _ in SETS:
        for s in STRATEGIES:
            for r in runs.get((kind, s), []):
                t0 = t0_ns_of(r["run_id"])
                evs = container_events(r["run_id"], t0, victim_of(kind)) if t0 else []
                events[r["run_id"]] = evs or old.get(r["run_id"], [])
    return {k: v for k, v in events.items() if v}


# ---- plots

def style(ax):
    ax.set_facecolor(SURFACE)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(MUTED)
    ax.tick_params(colors=MUTED, labelsize=8)
    ax.grid(axis="y", color=GRID, lw=0.8)
    ax.set_axisbelow(True)


def rolling(xs, ys, w=10):
    """Trailing w-second sum of ys per second, in k tokens/s averaged over w."""
    d = dict(zip(xs, ys))
    lo, hi = min(xs), max(xs)
    t = list(range(lo, hi + 1))
    vals = [sum(d.get(u, 0) for u in range(s - w + 1, s + 1)) / w / 1000 for s in t]
    return t, vals


def plot_timeline(plt, runs, path, rep=1):
    from matplotlib.lines import Line2D

    present = [s for s in STRATEGIES if any(r["_rep"] == rep for r in runs.get(("main", s), []))]
    fig, axes = plt.subplots(len(present), 1, figsize=(10, 2.4 * len(present) + 0.9), sharex=True,
                             facecolor=SURFACE, squeeze=False)
    for ax, s in zip(axes[:, 0], present):
        crash = next(r for r in runs[("main", s)] if r["_rep"] == rep)
        ctrl = next((r for r in runs.get(("control", s), []) if r["_rep"] == rep), None)
        kill, start, _ = faults(crash["run_id"])
        ax.axvspan(kill, start, color=SHADE, zorder=0)
        ax.text((kill + start) / 2, 0.97, "gw-3 down", transform=ax.get_xaxis_transform(), ha="center",
                va="top", fontsize=8, color=MUTED, zorder=5,
                bbox=dict(boxstyle="round,pad=0.2", fc=SHADE, ec="none"))
        ts = timeseries(crash["run_id"])["ALL"]
        xs = sorted(ts)
        if ctrl:
            cts = timeseries(ctrl["run_id"])["ALL"]
            cx = sorted(cts)
            ax.plot(*rolling(cx, [cts[t]["used_tokens"] for t in cx]), color=MUTED, lw=1.2, ls=(0, (4, 2)),
                    zorder=1)
        ax.plot(*rolling(xs, [ts[t]["used_tokens"] for t in xs]), color=COLOR[s], lw=1.6, zorder=2)
        for k, (key, marker) in enumerate((("false_rejections", "x"), ("overshoot_requests", "^"),
                                           ("client_errors", "o"))):
            hits = [t for t in xs if ts[t][key] > 0]
            ax.scatter(hits, [1.05 + 0.08 * k] * len(hits), marker=marker, s=22, color=COLOR[s],
                       facecolors="none" if marker == "o" else COLOR[s], linewidths=1.3,
                       transform=ax.get_xaxis_transform(), clip_on=False, zorder=4)
            if ctrl and key != "client_errors":
                chits = [t for t, r in cts.items() if r[key] > 0]
                ax.scatter(chits, [1.05 + 0.08 * k] * len(chits), marker="|", s=40, color=MUTED, linewidths=1,
                           transform=ax.get_xaxis_transform(), clip_on=False, zorder=3)
        ax.set_ylabel("k tokens/s\n(10 s mean)", color=MUTED, fontsize=8)
        ax.text(0.0, 1.32, LABEL[s], transform=ax.transAxes, fontsize=10, color=INK, weight="bold")
        ax.set_ylim(bottom=0)
        style(ax)
    axes[-1, 0].set_xlabel("seconds since the first admitted request (timeseries.csv t_s)", color=MUTED,
                           fontsize=9)
    handles = [Line2D([], [], color=INK, lw=1.6, label="crash run, used tokens"),
               Line2D([], [], color=MUTED, lw=1.2, ls=(0, (4, 2)), label="#32 control"),
               Line2D([], [], color=INK, lw=0, marker="x", markersize=6, label="false rejection"),
               Line2D([], [], color=INK, lw=0, marker="^", markersize=6, label="overshoot"),
               Line2D([], [], color=INK, lw=0, marker="o", markerfacecolor="none", markersize=6,
                      label="client error"),
               Line2D([], [], color=MUTED, lw=0, marker="|", markersize=8, label="control's event")]
    fig.legend(handles=handles, loc="upper center", ncol=6, frameon=False, fontsize=8, labelcolor=INK)
    fig.text(0.01, 0.005, f"Repetition {rep}. The rows above each panel mark the seconds with a scored event "
             "(false rejection, overshoot, client error); grey ticks are the control's.", fontsize=7.5,
             color=MUTED)
    fig.tight_layout(rect=(0, 0.03, 1, 0.95), h_pad=3.0)
    fig.savefig(path, dpi=150, facecolor=SURFACE)
    plt.close(fig)


def plot_excess(plt, runs, path):
    present = [s for s in STRATEGIES if runs.get(("main", s))]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.6), facecolor=SURFACE)
    width = 0.26
    for ax, key, title, scale in ((axes[0], "false_rejections", "Excess false rejections over the control", 1),
                                  (axes[1], "used_tokens", "Excess tokens used over the control (k)", 1000)):
        for j, s in enumerate(present):
            crash = runs[("main", s)]
            ctrl = runs.get(("control", s), [])
            fl = [faults(r["run_id"])[:2] for r in crash]
            kill, start = mean(f[0] for f in fl), mean(f[1] for f in fl)
            for i, ph in enumerate(PHASES):
                cv = [phase_sums(timeseries(r["run_id"]), *f)["ALL"][ph][key] for r, f in zip(crash, fl)]
                end = min(last_s(r["run_id"]) for r in crash)
                kv = [phase_sums(timeseries(r["run_id"]), kill, start, end)["ALL"][ph][key] for r in ctrl]
                base = mean(kv) if kv else 0.0
                vals = [(v - base) / scale for v in cv]
                m, lo, hi = mean(vals), min(vals), max(vals)
                x = i + (j - 1) * (width + 0.02)
                ax.bar(x, m, width, color=COLOR[s], edgecolor=SURFACE, linewidth=2, zorder=2,
                       label=LABEL[s] if i == 0 else None)
                if hi > lo:
                    ax.errorbar(x, m, yerr=[[m - lo], [hi - m]], fmt="none", ecolor=INK, elinewidth=1, capsize=3,
                                zorder=3)
                below = m < 0
                ax.annotate(f"{m:,.1f}".rstrip("0").rstrip("."), (x, lo if below else max(hi, 0)),
                            xytext=(0, -3 if below else 3), textcoords="offset points", ha="center",
                            va="top" if below else "bottom", fontsize=8, color=INK)
        ax.axhline(0, color=MUTED, lw=0.8)
        ax.set_xticks(range(len(PHASES)))
        ax.set_xticklabels([PHASE_LABEL[p] for p in PHASES], color=INK, fontsize=8)
        ax.set_title(title, loc="left", fontsize=10, color=INK, weight="bold")
        ax.margins(y=0.18)
        style(ax)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=3, frameon=False, fontsize=9, labelcolor=INK)
    fig.text(0.01, 0.01, "All tenants, per phase. Excess = crash run − mean of #32's no-fault runs over the same "
             "seconds. Mean of the repetitions; whiskers min–max.",
             fontsize=7.5, color=MUTED)
    fig.tight_layout(rect=(0, 0.04, 1, 0.92))
    fig.savefig(path, dpi=150, facecolor=SURFACE)
    plt.close(fig)


def main():
    runs = load_runs()
    if not any(k != "control" for k, _ in runs):
        raise SystemExit("no gw-crash runs in experiments/results/summary.csv")
    events = collect_events(runs)
    write_events(events, os.path.join(HERE, "events.csv"))
    write_summary(runs, os.path.join(HERE, "summary.md"), events)

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plot_timeline(plt, runs, os.path.join(HERE, "timeline.png"))
    plot_excess(plt, runs, os.path.join(HERE, "excess.png"))
    print("wrote summary.md, events.csv, timeline.png, excess.png in", os.path.relpath(HERE))


if __name__ == "__main__":
    main()
