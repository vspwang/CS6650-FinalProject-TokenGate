"""Per-phase analysis for the single-tenant spike experiment (#33): before, during and after
the spike, per tenant.

    python3 experiments/spike/phases.py <raw run dir>... [--results experiments/results]
        [--edges 200,300] [--tenant tenant-medium] [--tenants config/tenants.yaml]

For each raw run dir (experiments/raw/<run>), reads gw-*.jsonl, loadgen.csv and the run's
meta.json (in <results>/<run>/), and writes <results>/<run>/phases.csv. Each row is one
(phase, tenant), for every tenant, plus OTHERS (all tenants except the spiking one) and ALL.

- Phases are wall seconds from the start of the replay, the clock the scenario's transform
  uses: the spike scenario's tenant-medium spike runs at trace seconds 1200-1800 at speed 6,
  so from 200 to 300 s. (analyze.py's timeseries counts from the first admission instead,
  10 s into the replay for this window, so there it shows up at 190-290 s.)
- The edges come from --edges, or else from the spike transform recorded in meta.json
  (--at / speed, (--at + --for) / speed). A run without a spike (#32's normal runs, the
  control group) needs --edges. The spiking tenant likewise: --tenant or the transform's.
- A request belongs to the phase of its gateway admit_ts (client columns: its send_ts).
- Overshoot and false rejections use analyze.score over the whole run, since the bucket
  carries over from one phase to the next, so every phase's counts add up to analysis.csv's.
- refill_tokens = tpm x phase length / 60: what the tenant's quota refills during the phase,
  for scale (a full bucket at the start adds up to burst on top).
- run_t0_s (the same in every row): the first admission, in seconds from the replay start.
  analyze.py's t_s = 0 there, so add it to a timeseries.csv t_s to get replay seconds.

Standard library only.
"""

import argparse
import glob
import json
import os
import shlex
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import analyze  # noqa: E402
from analyze import CLIENT_ERRORS, REJECTED, SERVED, fmt, pct  # noqa: E402

OTHERS = "OTHERS"
NAMES = ("before", "spike", "after")

FIELDS = [
    "phase", "start_s", "end_s", "tenant",
    "requests", "served", "rejected",
    "overshoot_requests", "overshoot_tokens", "false_rejections", "false_rejection_tokens",
    "used_tokens", "refill_tokens",
    "gw_ttft_p50_ms", "gw_ttft_p99_ms", "gw_total_p50_ms", "gw_total_p99_ms",
    "client_sent", "client_ok", "client_429", "client_errors",
    "client_ttft_p50_ms", "client_ttft_p99_ms",
    "run_t0_s",
]


def spike_args(transform):
    """(edges, tenant) of a recorded `transform.py spike ...` command, or (None, None)."""
    argv = shlex.split(transform or "")
    if "spike" not in argv:
        return None, None
    opts = {}
    for i, a in enumerate(argv[:-1]):
        if a.startswith("--"):
            opts[a[2:]] = argv[i + 1]
    try:
        at, length, speed = float(opts["at"]), float(opts["for"]), float(opts["speed"])
    except (KeyError, ValueError):
        return None, opts.get("tenant")
    return [at / speed, (at + length) / speed], opts.get("tenant")


def replay_start_ns(client, replay_rows, speed):
    """When loadgen's replay started (Unix ns): it sends entry i at start + timestamp_s / speed,
    and seq is the entry's index in the replay file."""
    offs = []
    for r in client:
        i = int(r["seq"])
        if r.get("sched_ts") and i < len(replay_rows):
            offs.append(int(r["sched_ts"]) - float(replay_rows[i]["timestamp_s"]) / speed * 1e9)
    if not offs:
        raise ValueError("no loadgen rows to find the replay start from")
    offs.sort()
    if offs[-1] - offs[0] > 1e6:  # every row gives the same start, up to rounding
        raise ValueError(f"loadgen rows disagree on the replay start by {(offs[-1] - offs[0]) / 1e6:.1f} ms:"
                         " wrong replay file or speed?")
    return int(offs[len(offs) // 2])


def phase_of(t_s, edges):
    """Index of the phase that wall second t_s falls in; an edge belongs to the later phase."""
    for i, e in enumerate(edges):
        if t_s < e:
            return i
    return len(edges)


def phases(logs, client, tenants, start_ns, edges, names, spike_tenant=None, slack_ms=50):
    """Rows of phases.csv. Sets analyze.score's flags on logs."""
    if len(names) != len(edges) + 1:
        raise ValueError(f"{len(edges)} edges need {len(edges) + 1} phase names, got {len(names)}")
    if list(edges) != sorted(edges):
        raise ValueError(f"edges must be increasing: {edges}")
    analyze.score(logs, tenants, slack_ms, client)

    def sec(ns):
        return (ns - start_ns) / 1e9

    end_s = max(sec(max(e["end_ts"], e["admit_ts"])) for e in logs)
    t0_s = round(sec(min(e["admit_ts"] for e in logs)), 3)
    bounds = [0.0] + list(edges) + [end_s]

    groups = sorted(tenants)
    if spike_tenant:
        if spike_tenant not in tenants:
            raise ValueError(f"unknown spiking tenant {spike_tenant!r}")
        groups.append(OTHERS)
    groups.append(analyze.ALL)

    def members(g):
        if g == analyze.ALL:
            return set(tenants)
        if g == OTHERS:
            return set(tenants) - {spike_tenant}
        return {g}

    by_phase = [[] for _ in names]
    for e in logs:
        by_phase[phase_of(sec(e["admit_ts"]), edges)].append(e)
    lg_phase = [[] for _ in names]
    for r in client:
        ts = r.get("send_ts") or r.get("sched_ts")
        if ts:
            lg_phase[phase_of(sec(int(ts)), edges)].append(r)

    rows = []
    for p, name in enumerate(names):
        length = max(bounds[p + 1] - bounds[p], 0.0)
        for g in groups:
            m = members(g)
            es = [e for e in by_phase[p] if e["tenant"] in m]
            served = [e for e in es if e["result"] in SERVED]
            over = [e for e in es if e["_overshoot"]]
            fr = [e for e in es if e["_false_rej"]]
            adm = [e for e in es if e["result"] == "admitted"]
            g_ttft = [e["ttft_ms"] for e in adm if e.get("ttft_ms", 0) > 0]
            g_total = [e["total_ms"] for e in adm]
            lg = [r for r in lg_phase[p] if r["tenant"] in m]
            ok = [r for r in lg if r["outcome"] == "ok"]
            c_ttft = [float(r["ttft_ms"]) for r in ok]
            rows.append({
                "phase": name, "start_s": round(bounds[p], 3), "end_s": round(bounds[p + 1], 3),
                "tenant": g,
                "requests": len(es), "served": len(served),
                "rejected": sum(1 for e in es if e["result"] in REJECTED),
                "overshoot_requests": len(over),
                "overshoot_tokens": sum(e["actual_input"] + e["actual_output"] for e in over),
                "false_rejections": len(fr),
                "false_rejection_tokens": sum(e["_fr_tokens"] for e in fr),
                "used_tokens": sum(e["actual_input"] + e["actual_output"] for e in served),
                "refill_tokens": round(sum(tenants[t][0] for t in m) * length / 60),
                "gw_ttft_p50_ms": fmt(pct(g_ttft, .50)), "gw_ttft_p99_ms": fmt(pct(g_ttft, .99)),
                "gw_total_p50_ms": fmt(pct(g_total, .50)),
                "gw_total_p99_ms": fmt(pct(g_total, .99)),
                "client_sent": sum(1 for r in lg if r.get("send_ts")),
                "client_ok": len(ok),
                "client_429": sum(1 for r in lg if r["outcome"] == "rejected_429"),
                "client_errors": sum(1 for r in lg if r["outcome"] in CLIENT_ERRORS),
                "client_ttft_p50_ms": fmt(pct(c_ttft, .50)),
                "client_ttft_p99_ms": fmt(pct(c_ttft, .99)),
                "run_t0_s": t0_s,
            })
    return rows


def replay_file(raw, meta):
    """The replay the run used: its own (transformed) copy, else the cached base window."""
    own = os.path.join(raw, "replay.csv")
    if os.path.exists(own):
        return own
    return os.path.join(os.path.dirname(os.path.abspath(raw)),
                        f"replay-{meta['trace_start_s']}-{meta['trace_duration_s']}-seed{meta['seed']}.csv")


def run(raw, results, tenants, edges=None, tenant=None, slack_ms=50):
    run_id = os.path.basename(os.path.normpath(raw))
    out = os.path.join(results, run_id)
    meta = json.loads(analyze.read_text(os.path.join(out, "meta.json")))
    m_edges, m_tenant = spike_args(meta.get("transform"))
    edges = edges or m_edges
    if not edges:
        raise SystemExit(f"phases: {run_id} has no spike in meta.json; pass --edges")
    tenant = tenant or m_tenant

    logs = analyze.read_jsonl(sorted(glob.glob(os.path.join(raw, "gw-*.jsonl"))))
    if not logs:
        raise SystemExit(f"phases: no gateway log lines in {raw}/gw-*.jsonl")
    client = analyze.read_csv(os.path.join(raw, "loadgen.csv"))
    replay = analyze.read_csv(replay_file(raw, meta))
    start = replay_start_ns(client, replay, float(meta["speed"]))

    rows = phases(logs, client, tenants, start, edges, NAMES, tenant, slack_ms)
    analyze.write_csv(os.path.join(out, "phases.csv"), FIELDS, rows)
    return run_id, rows


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("raw", nargs="+", help="raw run dirs (experiments/raw/<run>)")
    p.add_argument("--results", default="experiments/results",
                   help="results root: reads <run>/meta.json, writes <run>/phases.csv")
    p.add_argument("--edges", help="phase edges in wall seconds from the replay start, e.g. 200,300")
    p.add_argument("--tenant", help="the spiking tenant, for the OTHERS row")
    p.add_argument("--tenants", default="config/tenants.yaml")
    p.add_argument("--slack-ms", type=float, default=50)
    a = p.parse_args(argv)

    edges = [float(x) for x in a.edges.split(",")] if a.edges else None
    if edges and len(edges) != len(NAMES) - 1:
        p.error(f"--edges needs {len(NAMES) - 1} values ({', '.join(NAMES)})")
    tenants = analyze.load_tenants(a.tenants)
    for raw in a.raw:
        run_id, rows = run(raw, a.results, tenants, edges, a.tenant, a.slack_ms)
        spike = {r["tenant"]: r for r in rows if r["phase"] == "spike"}
        parts = [f"{t} {r['served']}/{r['requests']} served, {r['overshoot_tokens']} overshoot, "
                 f"{r['false_rejections']} FR, ttft P99 {r['gw_ttft_p99_ms']} ms"
                 for t, r in spike.items() if t != analyze.ALL]
        print(f"{run_id} spike: " + "; ".join(parts), file=sys.stderr)


if __name__ == "__main__":
    main()
