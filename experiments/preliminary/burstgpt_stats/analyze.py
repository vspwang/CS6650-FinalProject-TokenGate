"""BurstGPT_1.csv statistics for TokenGate: lengths, over-reservation, burstiness, concurrency.

Writes stats.csv (full precision), summary.md, and three PNG plots next to this script.
Quantiles use pandas' default linear interpolation.
"""
import math, os
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

os.chdir(os.path.dirname(os.path.abspath(__file__)))
DATA = "data/BurstGPT_1.csv"  # release v2.0 asset
TTFT_A_MS, TTFT_B_MS, DECODE_TPS = 11.3, 0.335, 87.5  # mock-worker model from the Ollama benchmark
FIXED_CAPS = [512, 1024, 2048, 4096]

df = pd.read_csv(DATA)
expected = ["Timestamp", "Model", "Request tokens", "Response tokens", "Total tokens", "Log Type"]
assert list(df.columns) == expected, f"unexpected columns: {list(df.columns)}"
failed = df["Response tokens"] == 0  # README: failures have Response tokens == 0
ok = df[~failed].rename(columns={"Request tokens": "inp", "Response tokens": "out"})

stats = []  # rows of (section, group, metric, value)
def add(section, group, metric, value):
    stats.append((section, group, metric, value))
    return value

# 1. Length distributions -------------------------------------------------------------
def lengths(group_name, g):
    for col, label in (("inp", "input"), ("out", "output")):
        add("length", group_name, f"{label}_n", len(g))
        for name, q in (("median", 0.5), ("p90", 0.9), ("p99", 0.99)):
            add("length", group_name, f"{label}_{name}", g[col].quantile(q))
        add("length", group_name, f"{label}_max", g[col].max())

lengths("all", ok)
for col in ("Model", "Log Type"):
    for val, g in ok.groupby(col):
        lengths(f"{col}={val}", g)

# 2. Over-reservation under assumed max_tokens policies -------------------------------
p99_out = ok["out"].quantile(0.99)
policies = {f"fixed {c}": c for c in FIXED_CAPS}
policies[f"P99 of output (ceil {p99_out} = {math.ceil(p99_out)})"] = math.ceil(p99_out)
for name, cap in policies.items():
    reserved = ok["inp"] + cap
    actual = ok["inp"] + ok["out"].clip(upper=cap)  # a capped request can't produce more than cap
    unused = reserved - actual
    add("reservation", name, "max_tokens", cap)
    add("reservation", name, "aggregate_unused_share", unused.sum() / reserved.sum())
    add("reservation", name, "median_per_request_unused_fraction", (unused / reserved).median())
    add("reservation", name, "truncated_share", (ok["out"] > cap).mean())

# 3. Burstiness: per-minute bins over the whole span, empty minutes included -------------
minute = (ok["Timestamp"] // 60).astype(int)
all_minutes = range(minute.min(), minute.max() + 1)
per_min = pd.DataFrame({"requests": minute.value_counts(),
                        "tokens": (ok["inp"] + ok["out"]).groupby(minute).sum()}
                       ).reindex(all_minutes, fill_value=0)
for col in ("requests", "tokens"):
    s = per_min[col]
    add("burstiness", f"{col}_per_minute", "mean", s.mean())
    add("burstiness", f"{col}_per_minute", "p99", s.quantile(0.99))
    add("burstiness", f"{col}_per_minute", "peak", s.max())
    add("burstiness", f"{col}_per_minute", "peak_to_mean", s.max() / s.mean())

# 4. Concurrent streams under OUR mock-worker latency model ---------------------------
dur = (TTFT_A_MS + TTFT_B_MS * ok["inp"]) / 1000 + ok["out"] / DECODE_TPS  # seconds
starts = np.sort(ok["Timestamp"].to_numpy(dtype=float))
ends = np.sort(ok["Timestamp"].to_numpy(dtype=float) + dur.to_numpy())
def in_flight(t):  # number of requests with start <= t < end
    return np.searchsorted(starts, t, "right") - np.searchsorted(ends, t, "right")
grid = np.arange(math.floor(starts[0]), math.ceil(ends[-1]) + 1)  # sample once per second
conc = in_flight(grid)
add("concurrency", "mock_duration_s", "median", dur.median())
add("concurrency", "mock_duration_s", "p99", dur.quantile(0.99))
add("concurrency", "in_flight_1s_samples", "median", float(np.median(conc)))
add("concurrency", "in_flight_1s_samples", "p99", float(np.quantile(conc, 0.99)))
add("concurrency", "in_flight", "peak", int(in_flight(starts).max()))  # exact: peaks occur at a start

pd.DataFrame(stats, columns=["section", "group", "metric", "value"]).to_csv("stats.csv", index=False)

# 5. Plots ----------------------------------------------------------------------------
for col, label in (("inp", "input"), ("out", "output")):
    x = np.sort(ok[col].to_numpy())
    plt.figure(figsize=(6, 4))
    plt.plot(x, np.arange(1, len(x) + 1) / len(x))
    plt.xscale("log"); plt.xlabel(f"{label} tokens (log scale)"); plt.ylabel("CDF")
    plt.title(f"BurstGPT_1: {label} tokens (n={len(x)})"); plt.grid(alpha=0.3)
    plt.tight_layout(); plt.savefig(f"cdf_{label}_tokens.png", dpi=150); plt.close()
plt.figure(figsize=(10, 4))
plt.plot(per_min.index / 1440, per_min["tokens"], linewidth=0.3)
plt.xlabel("day since trace start"); plt.ylabel("tokens per minute (input + output)")
plt.title("BurstGPT_1: tokens per minute"); plt.grid(alpha=0.3)
plt.tight_layout(); plt.savefig("tokens_per_minute.png", dpi=150); plt.close()

# summary.md --------------------------------------------------------------------------
S = {(sec, g, m): v for sec, g, m, v in stats}
fmt = lambda v: f"{v:.10g}"
pct = lambda v: f"{v * 100:.4f}%"
span_s = df["Timestamp"].max() - df["Timestamp"].min()
md = ["# BurstGPT trace statistics", "",
      "Generated by `analyze.py`; full-precision values are in `stats.csv`. "
      "Percentages are shown to 4 decimal places.", "",
      "## Data", "",
      f"- File: `{DATA}`, release v2.0 asset `BurstGPT_1.csv` from github.com/HPMLL/BurstGPT "
      f"({os.path.getsize(DATA)} bytes).",
      f"- Columns: {', '.join(expected)}.",
      f"- Time span: Timestamp {fmt(df['Timestamp'].min())} s to {fmt(df['Timestamp'].max())} s "
      f"= {fmt(span_s)} s ({fmt(span_s / 86400)} days).",
      f"- Rows: total {len(df)}, excluded as failed (Response tokens == 0) {int(failed.sum())} "
      f"(of which Request tokens also 0: {int((failed & (df['Request tokens'] == 0)).sum())}), "
      f"analyzed {len(ok)}.", "",
      "## 1. Length distributions (tokens)", "",
      "| group | n | input median | input P90 | input P99 | input max "
      "| output median | output P90 | output P99 | output max |",
      "|---|---|---|---|---|---|---|---|---|---|"]
for g in dict.fromkeys(g for sec, g, m, v in stats if sec == "length"):
    md.append(f"| {g} | {S[('length', g, 'input_n')]} | " + " | ".join(
        fmt(S[("length", g, f"{k}_{m}")]) for k in ("input", "output")
        for m in ("median", "p90", "p99", "max")) + " |")
md += ["", "## 2. Over-reservation under assumed max_tokens policies", "",
       "reserved = input + max_tokens; actual = input + min(output, max_tokens).", "",
       "| policy | max_tokens | aggregate unused share | median per-request unused fraction "
       "| requests truncated |", "|---|---|---|---|---|"]
for name in policies:
    r = lambda m: S[("reservation", name, m)]
    md.append(f"| {name} | {r('max_tokens')} | {pct(r('aggregate_unused_share'))} "
              f"| {pct(r('median_per_request_unused_fraction'))} | {pct(r('truncated_share'))} |")
md += ["", "## 3. Burstiness (1-minute bins, analyzed requests, empty minutes counted as 0)", "",
       f"Minutes in span: {len(per_min)}.", "",
       "| series | mean | P99 | peak | peak / mean |", "|---|---|---|---|---|"]
for s in ("requests_per_minute", "tokens_per_minute"):
    md.append(f"| {s} | " + " | ".join(fmt(S[("burstiness", s, m)])
                                       for m in ("mean", "p99", "peak", "peak_to_mean")) + " |")
md += ["", "## 4. Concurrent in-flight requests (modeled)", "",
       f"**Assumes our single-model mock-worker latency, not the original Azure service's:** "
       f"duration = ({TTFT_A_MS} ms + {TTFT_B_MS} ms × input_tokens) + output_tokens / {DECODE_TPS} tok/s. "
       "Median and P99 are over one sample per second across the span; peak is exact (checked at every arrival).", "",
       "| metric | median | P99 | peak |", "|---|---|---|---|",
       f"| modeled request duration (s) | {fmt(S[('concurrency', 'mock_duration_s', 'median')])} "
       f"| {fmt(S[('concurrency', 'mock_duration_s', 'p99')])} | |",
       f"| in-flight requests | {fmt(S[('concurrency', 'in_flight_1s_samples', 'median')])} "
       f"| {fmt(S[('concurrency', 'in_flight_1s_samples', 'p99')])} "
       f"| {S[('concurrency', 'in_flight', 'peak')]} |", "",
       "## 5. Plots", "",
       "![CDF of input tokens](cdf_input_tokens.png)", "",
       "![CDF of output tokens](cdf_output_tokens.png)", "",
       "![Tokens per minute](tokens_per_minute.png)", ""]
if os.path.exists("notes.md"):  # hand-written assumptions and observations
    md.append(open("notes.md").read())

# Proposal paragraph, filled from the computed values so nothing is retyped by hand.
L = lambda g, m: fmt(S[("length", g, m)])
R = lambda m: pct(S[("reservation", "fixed 1024", m)])
B = lambda s, m: fmt(S[("burstiness", s, m)])
md += ["## Paragraph for the proposal", "",
       f"In the public BurstGPT trace (BurstGPT_1.csv: {len(ok)} successful requests over "
       f"{fmt(span_s / 86400)} days), the median request has {L('all', 'input_median')} input and "
       f"{L('all', 'output_median')} output tokens, and the P99 output length is {L('all', 'output_p99')} tokens. "
       f"If a gateway reserved input + a fixed max_tokens of 1024 at admission, {R('aggregate_unused_share')} "
       f"of reserved tokens would go unused in aggregate (median per request {R('median_per_request_unused_fraction')}), "
       f"while {R('truncated_share')} of requests would exceed the cap. "
       f"Load is bursty: requests per minute peak at {B('requests_per_minute', 'peak')} against a mean of "
       f"{B('requests_per_minute', 'mean')} (peak-to-mean {B('requests_per_minute', 'peak_to_mean')}), and tokens "
       f"per minute peak at {B('tokens_per_minute', 'peak')} against a mean of {B('tokens_per_minute', 'mean')}.", ""]
open("summary.md", "w").write("\n".join(md))
print("\n".join(md))
