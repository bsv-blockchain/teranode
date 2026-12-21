#!/usr/bin/env python3
"""Roll a Go coverage profile up per teranode service.

    coverage_report.py CHAOS_PROFILE [--unit UNIT_PROFILE] [--base BASE_PROFILE]
                       [--area services/blockassembly] [--files OUT.csv]

CHAOS_PROFILE is `go tool covdata textfmt` output from a chaos-stack run.
UNIT_PROFILE (optional) is a `go test -coverprofile` profile, e.g. the merged
coverage.out from `make test` or the CI `coverage` artifact.

The statement universe is the chaos profile: every block compiled into
teranode.run. Unit-profile blocks outside it (tests, tools) are ignored, so the
columns compare the same code. Generated protobuf files are excluded.

Prints a markdown table grouped by services/<name>, stores/<name>, pkg/<name>
and other top-level directories.

BASE_PROFILE (optional) is an earlier chaos profile, e.g. the one taken before a
scenario: a "Gained" column counts statements this profile reaches and it did not.
--area adds a per-file table for one directory, the files with most unreached
statements first, to see what a scenario still leaves dark.
"""

import argparse
import csv
import sys
from collections import defaultdict

MODULE = "github.com/bsv-blockchain/teranode/"


def load(path):
    """Return {(file, range): (stmts, hit)} with duplicate blocks merged."""
    blocks = {}
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("mode:"):
                continue
            loc, stmts, count = line.rsplit(" ", 2)
            file, rng = loc.rsplit(":", 1)
            if file.endswith(".pb.go"):
                continue
            key = (file, rng)
            hit = int(count) > 0
            prev = blocks.get(key)
            blocks[key] = (int(stmts), hit or (prev[1] if prev else False))
    return blocks


def group_of(file):
    rel = file[len(MODULE):] if file.startswith(MODULE) else file
    parts = rel.split("/")
    if parts[0] in ("services", "stores", "pkg") and len(parts) > 2:
        return parts[0] + "/" + parts[1]
    if len(parts) == 1:
        return "(root)"
    return parts[0]


def pct(n, d):
    return f"{100.0 * n / d:.1f}" if d else "-"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("chaos")
    ap.add_argument("--unit")
    ap.add_argument("--base", help="an earlier chaos profile: count statements gained over it")
    ap.add_argument("--area", help="also print a per-file table for this directory, e.g. services/blockassembly")
    ap.add_argument("--files", help="write per-file statement counts as CSV")
    args = ap.parse_args()

    chaos = load(args.chaos)
    unit = load(args.unit) if args.unit else None
    base = load(args.base) if args.base else None

    groups = defaultdict(lambda: defaultdict(int))
    files = defaultdict(lambda: defaultdict(int))
    for key, (stmts, chit) in chaos.items():
        uhit = bool(unit and unit.get(key, (0, False))[1])
        bhit = bool(base and base.get(key, (0, False))[1])
        for agg in (groups[group_of(key[0])], files[key[0]]):
            agg["total"] += stmts
            agg["chaos"] += stmts if chit else 0
            agg["gained"] += stmts if chit and not bhit else 0
            if unit is not None:
                agg["unit"] += stmts if uhit else 0
                agg["chaos_only"] += stmts if chit and not uhit else 0
                agg["neither"] += stmts if not chit and not uhit else 0

    def order(name):
        top = name.split("/")[0]
        return ({"services": 0, "stores": 1}.get(top, 2), name)

    with_unit, with_base = unit is not None, base is not None
    print_head("Area", with_unit, with_base)
    total = defaultdict(int)
    for name in sorted(groups, key=order):
        g = groups[name]
        for k, v in g.items():
            total[k] += v
        print("| " + " | ".join(row(name, g, with_unit, with_base)) + " |")
    print("| " + " | ".join(row("**all**", total, with_unit, with_base)) + " |")

    if args.area:
        prefix = MODULE + args.area.strip("/") + "/"
        picked = [f for f in files if f.startswith(prefix)]
        print()
        print(f"## {args.area} per file (most unreached first)")
        print()
        print_head("File", with_unit, with_base, dark=True)
        for name in sorted(picked, key=lambda f: (-(files[f]["total"] - files[f]["chaos"]), f)):
            cells = row(name[len(prefix):], files[name], with_unit, with_base)
            print("| " + " | ".join(cells + [str(files[name]["total"] - files[name]["chaos"])]) + " |")

    if args.files:
        with open(args.files, "w", newline="") as f:
            w = csv.writer(f)
            cols = ["total", "chaos", "unit", "chaos_only", "neither"]
            w.writerow(["file", "group"] + cols)
            for name in sorted(files):
                w.writerow([name, group_of(name)] + [files[name][c] for c in cols])
    return 0


def print_head(first, with_unit, with_base, dark=False):
    head = [first, "Stmts", "Chaos %"]
    if with_unit:
        head += ["Unit %", "Either %", "Chaos-only stmts", "Neither stmts"]
    if with_base:
        head += ["Gained stmts"]
    if dark:
        head += ["Unreached stmts"]
    print("| " + " | ".join(head) + " |")
    print("|" + "---|" * len(head))


def row(name, g, with_unit, with_base=False):
    cells = [name, str(g["total"]), pct(g["chaos"], g["total"])]
    if with_unit:
        either = g["total"] - g["neither"]
        cells += [pct(g["unit"], g["total"]), pct(either, g["total"]),
                  str(g["chaos_only"]), str(g["neither"])]
    if with_base:
        cells += [str(g["gained"])]
    return cells


if __name__ == "__main__":
    sys.exit(main())
