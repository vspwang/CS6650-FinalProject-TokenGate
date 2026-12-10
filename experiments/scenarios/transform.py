"""Replay-file transforms for experiment scenarios (#31). run.sh calls them as
`<TRANSFORM> <in.csv> <out.csv>`; the output is deterministic for the same arguments.

    transform.py spike --tenant T --at S --for L --factor F --speed X [--input I --output O]
        Adds evenly spaced requests for tenant T from trace second S for L trace seconds, sized
        so T sends F times its quota (tokens per minute of *wall* time at -speed X) on top of
        its normal traffic. Requests are I input + O output tokens (default 500 + 200).
    transform.py prompt --input I
        Sets every request's prompt to I tokens (output unchanged): the short-prompt worst case.

Replay format (loadgen/README.md): timestamp_s,tenant,input_tokens,output_tokens, sorted by time.
"""

import argparse
import csv
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import analyze  # noqa: E402  (tenant config parser)

HEADER = ["timestamp_s", "tenant", "input_tokens", "output_tokens"]


def read(path):
    with open(path, newline="") as f:
        return [(float(r["timestamp_s"]), r["tenant"], int(r["input_tokens"]), int(r["output_tokens"]))
                for r in csv.DictReader(f)]


def write(path, rows):
    rows = sorted(rows, key=lambda r: r[0])  # stable: original order kept within a timestamp
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        for ts, tenant, inp, out in rows:
            w.writerow([f"{ts:.6f}".rstrip("0").rstrip("."), tenant, inp, out])


def spike(rows, tenant, at, length, factor, speed, inp, out, tpm):
    per_req = inp + out
    wall_rps = factor * tpm / 60 / per_req
    gap = speed / wall_rps  # trace seconds between added requests
    added, ts = [], float(at)
    while ts < at + length:
        added.append((ts, tenant, inp, out))
        ts += gap
    return rows + added, len(added)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("spike")
    s.add_argument("--tenant", required=True)
    s.add_argument("--at", type=float, required=True, help="start, trace seconds")
    s.add_argument("--for", dest="length", type=float, required=True, help="length, trace seconds")
    s.add_argument("--factor", type=float, required=True, help="multiple of the tenant's TPM")
    s.add_argument("--speed", type=float, required=True, help="loadgen -speed of the run")
    s.add_argument("--input", type=int, default=500)
    s.add_argument("--output", type=int, default=200)
    s.add_argument("--tenants", default="config/tenants.yaml")
    pr = sub.add_parser("prompt")
    pr.add_argument("--input", type=int, required=True)
    for sp in (s, pr):
        sp.add_argument("src")
        sp.add_argument("dst")
    a = p.parse_args(argv)

    rows = read(a.src)
    if a.cmd == "spike":
        tenants = analyze.load_tenants(a.tenants)
        if a.tenant not in tenants:
            raise SystemExit(f"transform: unknown tenant {a.tenant!r}")
        rows, n = spike(rows, a.tenant, a.at, a.length, a.factor, a.speed, a.input, a.output,
                        tenants[a.tenant][0])
        print(f"transform: added {n} requests for {a.tenant}", file=sys.stderr)
    else:
        rows = [(ts, t, a.input, out) for ts, t, _, out in rows]
    write(a.dst, rows)


if __name__ == "__main__":
    main()
