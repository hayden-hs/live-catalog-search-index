#!/usr/bin/env python3
"""Render an audited run summary as the Markdown table used in the README."""

import argparse
import json
from pathlib import Path


def table(runs):
    lines = ["| Changes | Count | Median | p95 | p99 | Maximum |", "|---|---:|---:|---:|---:|---:|"]
    metrics = runs["catalog"]["metrics"]
    for name, key in [
        ("All updates", "lag"),
        ("Acknowledged before exit", "pre_exit_lag"),
        ("Committed during downtime", "while_stopped_lag"),
    ]:
        row = metrics[key]
        values = " | ".join(f"{row[k]:,.3f} ms" for k in ("p50_ms", "p95_ms", "p99_ms", "max_ms"))
        lines.append(f"| {name} | {row['observations']:,} | {values} |")
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path, help="JSON produced by audit.py --json")
    args = parser.parse_args()
    print(table(json.loads(args.summary.read_text(encoding="utf-8"))))
