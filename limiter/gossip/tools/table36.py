import csv
import json
import os
import sys

D = sys.argv[1]
rows = {r["run_id"]: r for r in csv.DictReader(open(os.path.join(D, "summary.csv")))}
CELLS = [("worst", "3v2"), ("worst", "2v3"), ("normal", "3v2"), ("normal", "2v3")]


def rid(w, c, r):
    prefix = "gossip-partition-worst-n5-s6-" if w == "worst" else "gossip-partition-n5-s6-"
    found = [i for i in rows if i.startswith(prefix) and i.endswith(f"{c}-r{r}")]
    if len(found) > 1:
        sys.exit(f"more than one run for {w} {c} rep {r} in {D}: {found}")
    return found[0] if found else None


def span(xs):
    xs = [x for x in xs if x is not None]
    if not xs:
        return "–"
    lo, hi = min(xs), max(xs)
    f = (lambda v: f"{v:g}") if all(float(x).is_integer() for x in xs) else (lambda v: f"{v:.2f}")
    return f(lo) if lo == hi else f"{f(lo)}–{f(hi)}"


print("| Workload | Cut | Reps | #72 false rejections | #72 FR fraction | Overshoot tokens | Max deficit | C during cut: medium A | medium B | small A | small B | large (both) | Medium wait after heal (s) | Small wait after heal (s) |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
for w, c in CELLS:
    fr, frac, over, deficit = [], [], [], []
    cell = {}
    rec = {"tenant-medium": [], "tenant-small": []}
    n = 0
    for r in (1, 2, 3):
        i = rid(w, c, r)
        if i not in rows:
            continue
        n += 1
        s = rows[i]
        fr.append(int(s["false_rejections"]))
        frac.append(float(s["false_rejection_frac"]))
        over.append(float(s["overshoot_tokens"]))
        j = json.load(open(os.path.join(D, "results", i, "cut36.json")))
        deficit.append(max(b["max_deficit_tokens"] for b in j["bound"].values()))
        for x in j["cells"]:
            if x["phase"] != "during":
                continue
            k = (x["tenant"], x["side"])
            a = cell.setdefault(k, [0, 0])
            a[0] += x["false_rejections"]
            a[1] += x["ref_admitted"]
        for x in j["recovery_s"]:
            if x["first_admitted"] is not None and x["first_request"] is not None:
                rec[x["tenant"]].append(x["first_admitted"] - x["first_request"])

    def pct(*keys):
        f = sum(cell.get(k, [0, 0])[0] for k in keys)
        a = sum(cell.get(k, [0, 0])[1] for k in keys)
        return f"{f}/{a} ({100 * f / a:.1f}%)" if a else "–"

    print(f"| {w} | {c} | {n} | {span(fr)} | {span(frac)} | {span(over)} | {span(deficit)} | "
          f"{pct(('tenant-medium', 'A'))} | {pct(('tenant-medium', 'B'))} | {pct(('tenant-small', 'A'))} | "
          f"{pct(('tenant-small', 'B'))} | {pct(('tenant-large', 'A'), ('tenant-large', 'B'))} | "
          f"{span(rec['tenant-medium'])} | {span(rec['tenant-small'])} |")
