import argparse
import glob
import json
import os
from collections import defaultdict

import cut36

SIDES = ("A", "B")
COLORS = {"A": "tab:blue", "B": "tab:orange"}
PHASE_WORDS = {"before": "before the split", "during": "during the split", "after": "after the heal"}


def side_names(side_a, side_b):
    if not side_a or not side_b:
        return {"A": "side A (first group)", "B": "side B (second group)"}
    return {"A": f"{', '.join(side_a)} side", "B": f"{', '.join(side_b)} side"}


def rates(docs):
    per = defaultdict(list)
    for d in docs:
        for c in d["cells"]:
            if c["ref_admitted"]:
                per[(c["phase"], c["side"], c["tenant"])].append(c["false_rejections"] / c["ref_admitted"])
    return {k: (sum(v) / len(v), min(v), max(v)) for k, v in per.items()}


def bins(rows, side_a, start_ns, width_s):
    out = defaultdict(lambda: [0, 0])
    for r in rows:
        if r["result"] not in ("admitted", "rejected_quota"):
            continue
        side = "A" if r["node_id"] in side_a else "B"
        b = int((r["admit_ts"] - start_ns) / 1e9 // width_s)
        out[(r["tenant"], side, b)][0 if r["result"] == "admitted" else 1] += 1
    return out


def main():
    ap = argparse.ArgumentParser(description="Figure for #36: per-side false rejections (from cut36.json) and one run's timeline")
    ap.add_argument("--json", nargs="+", required=True, help="cut36.json of each repetition")
    ap.add_argument("--logs", help="one run's folder with gw-*.jsonl, for the timeline")
    ap.add_argument("--events", help="that run's faults.jsonl or partition.sh output")
    ap.add_argument("--bin", type=float, default=5.0, help="timeline bin in seconds")
    ap.add_argument("--title", default="")
    ap.add_argument("--out", required=True, help="PNG to write")
    a = ap.parse_args()
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    docs = []
    for p in a.json:
        with open(p) as f:
            docs.append(json.load(f))
    r = rates(docs)
    tenants = sorted({t for _, _, t in r})
    timeline = bool(a.logs and a.events)
    names = side_names(*cut36.load_events(a.events)[:2]) if a.events else side_names(None, None)
    fig, axes = plt.subplots(2 if timeline else 1, len(tenants), figsize=(4 * len(tenants), 6.5 if timeline else 3.2), squeeze=False)
    for i, t in enumerate(tenants):
        ax = axes[0][i]
        for j, s in enumerate(SIDES):
            xs, ys, lo, hi = [], [], [], []
            for k, ph in enumerate(cut36.PHASES):
                if (ph, s, t) in r:
                    m, mn, mx = r[(ph, s, t)]
                    xs.append(k + (j - 0.5) * 0.38)
                    ys.append(100 * m)
                    lo.append(100 * (m - mn))
                    hi.append(100 * (mx - m))
            ax.bar(xs, ys, 0.36, yerr=[lo, hi], capsize=3, color=COLORS[s], label=names[s])
        ax.set_xticks(range(len(cut36.PHASES)), [PHASE_WORDS.get(p, p) for p in cut36.PHASES], fontsize=8)
        ax.set_ylim(0, 105)
        ax.set_title(t)
        ax.set_ylabel("wrongly refused, %\n(of requests one shared bucket would serve)" if i == 0 else "")
        if i == 0:
            ax.legend(fontsize=8)
    if timeline:
        side_a, _, cut, heal = cut36.load_events(a.events)
        rows = cut36.load_logs(sorted(glob.glob(os.path.join(a.logs, "gw-*.jsonl"))))
        start = rows[0]["admit_ts"]
        b = bins(rows, side_a, start, a.bin)
        last = max(k[2] for k in b) + 1
        for i, t in enumerate(tenants):
            ax = axes[1][i]
            for s in SIDES:
                xs = [k * a.bin for k in range(last)]
                ax.plot(xs, [b[(t, s, k)][0] for k in range(last)], color=COLORS[s], label=f"{names[s]}: served")
                ax.plot(xs, [b[(t, s, k)][1] for k in range(last)], color=COLORS[s], linestyle=":", label=f"{names[s]}: refused (any reason)")
            for ts, name in ((cut, "split"), (heal, "healed")):
                ax.axvline((ts - start) / 1e9, color="grey", linestyle="--")
                ax.text((ts - start) / 1e9, 1.0, name, fontsize=8, ha="center", va="bottom", transform=ax.get_xaxis_transform())
            ax.set_xlabel("seconds since the first request")
            ax.set_ylabel(f"requests per {a.bin:g} s" if i == 0 else "")
        fig.legend(*axes[1][0].get_legend_handles_labels(), loc="lower center", ncol=4, fontsize=8)
    how = f"bars: mean of {len(docs)} runs, whiskers: lowest and highest" + ("; lines: run 1" if timeline else "")
    fig.suptitle(f"{a.title}\n{how}" if a.title else how)
    fig.tight_layout(rect=(0, 0.04 if timeline else 0, 1, 1))
    fig.savefig(a.out, dpi=150)


if __name__ == "__main__":
    main()
