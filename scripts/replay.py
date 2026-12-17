#!/usr/bin/env python3
"""Show individual outcomes from the saved workload without starting any services."""

import argparse
import csv
import gzip
import json
from pathlib import Path


def rows(folder, name):
    with gzip.open(folder / (name + ".csv.gz"), "rt", encoding="utf-8", newline="") as f:
        yield from csv.DictReader(f)


def read(folder, name="metrics"):
    return json.loads((folder / (name + ".json")).read_text(encoding="utf-8"))


def dollars(value):
    return f"${int(value) // 100:,}.{int(value) % 100:02d}"


def catalog(folder, ident):
    timing = read(folder, "timing")
    stop, resume = timing["exit_observed_us"], timing["relaunch_us"]
    # Default to a listing that arrived during the outage.
    if ident is None:
        ident = next(
            int(r["id"]) for r in rows(folder, "events") if stop <= int(r["commit_us"]) <= resume
        )
    updates = [r for r in rows(folder, "events") if int(r["id"]) == ident]
    if not updates:
        raise ValueError("Unknown listing number")
    final = next(r for r in rows(folder, "comparison") if int(r["id"]) == ident)
    print(f"Listing {ident}   /   Times in seconds relative to consumer exit")
    print(f"Relaunch at {(resume - stop) / 1e6:+.3f} s")
    print("  Change  Version   Kafka part/offset      Commit   Search ack         Lag")
    for r in updates:
        commit, ack = int(r["commit_us"]), int(r["ack_us"])
        position = r["partition"] + "/" + r["offset"]
        print(
            f"{r['seq']:>8} {r['item_version']:>8} {position:>19} "
            f"{(commit - stop) / 1e6:>+11.3f} {(ack - stop) / 1e6:>+12.3f} {(ack - commit) / 1000:>10.3f} ms"
        )
    for name, prefix in [("PostgreSQL", "pg_"), ("Elasticsearch", "es_")]:
        print(
            f"{name:14}  {dollars(final[prefix + 'price']):>10}  stock {final[prefix + 'inventory']}  "
            f"version {final[prefix + 'version']}  last change {final[prefix + 'change']}"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="run directory printed by the benchmark")
    parser.add_argument(
        "--id", type=int, help="listing ID, defaults to one updated during the outage"
    )
    args = parser.parse_args()
    if args.id is not None and args.id < 1:
        parser.error("use a positive ID")
    try:
        catalog(args.root / "catalog", args.id)
    except (OSError, ValueError, StopIteration, KeyError) as exc:
        parser.error(f"Cannot replay that record. {exc}")


if __name__ == "__main__":
    main()
