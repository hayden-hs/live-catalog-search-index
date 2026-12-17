#!/usr/bin/env python3
"""Audit a local catalog benchmark using Python alone.

Python 3.9+. Reads the gzip CSVs as evidence, then checks the JSON summaries.
Each validation is explicit so running with python -O cannot disable a check.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import math
import sys
from array import array
from collections import Counter, defaultdict
from pathlib import Path


class InvalidRun(ValueError):
    """A data row, run setting, or reported metric is inconsistent."""


def check(ok, *message):
    if not ok:
        raise InvalidRun(" ".join(map(str, message)))


def read(folder, name):
    return json.loads((folder / (name + ".json")).read_text(encoding="utf-8"))


def rows(folder, name, header):
    with gzip.open(folder / (name + ".csv.gz"), "rt", newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh, strict=True)
        columns = next(reader, [])
        check(columns == header.split(), name, "unexpected header", columns)
        for row in reader:
            check(len(row) == len(columns), name, reader.line_num, "invalid column count")
            yield row


def compare(got, expected):
    check(
        got.keys() == expected.keys(), "unexpected or missing metrics", got.keys() ^ expected.keys()
    )
    for k, value in expected.items():
        actual = got[k]
        if isinstance(value, float):
            ok = isinstance(actual, (int, float)) and math.isclose(
                value, actual, rel_tol=1e-12, abs_tol=1e-9
            )
        else:
            ok = actual == value
        check(ok, k, "reported", actual, "recomputed", value)


def distribution(samples):
    x = sorted(samples)
    n = len(x)
    check(n and x[0] >= 0, "missing or negative latency")
    out = {"observations": n, "max_ms": x[-1] / 1000}
    for pct in (50, 95, 99):
        out[f"p{pct}_ms"] = x[math.ceil(n * pct / 100) - 1] / 1000
    return out


def final_state(folder, size, changes):
    """Invert the permutation instead of trusting agreement between two stores."""
    inverse = pow(104729, -1, size)
    header = (
        "id pg_price pg_inventory pg_version pg_change "
        "es_price es_inventory es_version es_change external_version"
    )
    count = 0
    for count, r in enumerate(rows(folder, "comparison", header), 1):
        item, *actual = map(int, r)
        check(item == count, "duplicate or missing listing", count, item)
        first = ((item - 1 - 7919) * inverse) % size + 1
        price, stock, version, last = 499 + item * 37 % 300000, item * 17 % 101, 1, 0
        for seq in range(first, changes + 1, size):
            price += 17 + seq * 19 % 181
            stock = (stock + 1 + seq % 47) % 101
            version += 1
            last = seq
        expected = [price, stock, version, last]
        check(last > 0 and actual == expected * 2 + [version], "listing mismatch", r, expected)
    check(count == size, "listing count", count)
    return count


def catalog_batches(folder, times, changes):
    old, new = times["old_pid"], times["new_pid"]
    check(old != new, "consumer process did not change")
    acknowledgments = Counter()
    prior = writes = interrupted = rejected = stale = 0
    fields = "id pid ack_us writes redeliveries stale crash"
    for i, r in enumerate(rows(folder, "batches", fields), 1):
        seq, pid, ack, n, dups, replays = map(int, r[:6])
        check(
            seq == i and ack >= prior and min(n, dups, replays) >= 0 and r[6] in ("true", "false"),
            "bad bulk metadata",
            r,
        )
        if interrupted:
            check(
                pid == new and ack >= times["relaunch_us"], "unexpected indexer during recovery", r
            )
        else:
            check(
                pid == old and ack <= times["exit_observed_us"] and dups + replays == 0,
                "unexpected pre-failure batch",
                r,
            )
        if r[6] == "true":
            check(not interrupted and writes < changes // 2 <= writes + n, "bad crash boundary", r)
            interrupted = n
        if replays:
            check(writes == changes, "stale probe before live indexing finished", r)
        if n:
            acknowledgments[ack] += n
        prior = ack
        writes += n
        rejected += dups
        stale += replays
    check(
        interrupted == rejected > 0 and stale == times["stale_sent"] == 1000 and writes == changes,
        "redelivery, stale probe, or bulk count",
    )
    return acknowledgments, rejected, stale


def catalog(folder):
    p, t = read(folder, "plan"), read(folder, "timing")
    size, changes = p["Size"], p["Changes"]
    begin, end = t["start_us"], t["last_commit_us"]
    stop, start = t["exit_observed_us"], t["relaunch_us"]
    check(
        begin < stop < start < end and changes >= size and changes % 10 == 0,
        "invalid test timing or size",
    )
    expected_acks, rejected, stale = catalog_batches(folder, t, changes)
    seen_acks = Counter()
    offsets = defaultdict(lambda: array("q"))
    prior_partition = bytearray(size + 1)
    prior_offset = array("q", [-1]) * (size + 1)
    lag, pre, down = [], [], []
    commit = begin
    longest_gap = caught = last_ack = 0
    fields = "seq id item_version partition offset commit_us ack_us"
    for i, r in enumerate(rows(folder, "events", fields), 1):
        seq, item, version, part, offset, source, ack = map(int, r)
        check(
            i == seq
            and item == (7919 + 104729 * (i - 1)) % size + 1
            and version == 2 + (seq - 1) // size,
            "wrong update identity",
            r,
        )
        check(
            0 <= part < 6
            and offset > prior_offset[item]
            and (prior_partition[item] in (0, part + 1)),
            "item order or partition drift",
            r,
        )
        prior_partition[item] = part + 1
        prior_offset[item] = offset
        offsets[part].append(offset)
        if (seq - 1) % 10 == 0:
            check(source >= commit, "clock moved backwards", seq)
            longest_gap = max(longest_gap, source - commit)
            commit = source
        check(source == commit <= ack, "transaction or visibility time", r)
        seen_acks[ack] += 1
        delay = ack - source
        lag.append(delay)
        if ack < stop:
            pre.append(delay)
        if stop <= source <= start:
            down.append(delay)
        if source <= start:
            caught = max(caught, ack)
        last_ack = max(last_ack, ack)
    check(
        len(lag) == changes and commit == end and caught >= start and seen_acks == expected_acks,
        "missing or inconsistent change receipts",
    )
    # SQL can emit different rows in one commit in a different order. Check
    # contiguous offsets by partition, then the repeated updates per item above.
    for part, values in offsets.items():
        first = min(values)
        check(all(x == first + i for i, x in enumerate(sorted(values))), "Kafka offset gap", part)
    check((folder / "kafka-check.json").is_file(), "missing kafka-check.json, run logcheck first")
    log = read(folder, "kafka-check")
    check(
        log["run"] == p["Name"] and log["topic"] == "cat_{0}.cat_{0}.items".format(p["Name"]),
        "different Kafka run",
    )
    total = Counter()
    check(len(log["end_offsets"]) == len(log["by_partition"]) == 6, "wrong partition count")
    for part, end_offset in enumerate(log["end_offsets"]):
        stats = log["by_partition"][str(part)]
        values = offsets[part]
        check(
            sum(stats.values()) == end_offset
            and len(values) == stats["updates"]
            and (not values or min(values) == stats["snapshots"]),
            "Kafka trace",
            part,
        )
        total.update(stats)
    check(
        total
        == log["total"]
        == {"snapshots": size, "updates": changes, "identical_stale_replays": stale},
        "Kafka trace totals",
    )
    matched = final_state(folder, size, changes)
    rate = changes * 1_000_000 / (end - begin)
    timing = distribution(lag)
    compare(
        read(folder, "metrics"),
        {
            "run": p["Name"],
            "snapshot_listings": size,
            "updated_listings": size,
            "changes": changes,
            "target_updates_per_second": p["Rate"],
            "submitted_per_second": rate,
            "load_seconds": (end - begin) / 1e6,
            "through_last_ack_per_second": changes * 1_000_000 / (last_ack - begin),
            "lag": timing,
            "pre_exit_lag": distribution(pre),
            "while_stopped_lag": distribution(down),
            "consumer_restarts": 1,
            "exit_to_relaunch_ms": (start - stop) / 1000,
            "relaunch_to_preexisting_backlog_drained_ms": (caught - start) / 1000,
            "total_recovery_ms": (caught - stop) / 1000,
            "crash_batch_uncommitted": rejected,
            "redeliveries_rejected": rejected,
            "stale_replays_rejected": stale,
            "all_fields_matched": matched,
            "price_mismatches": 0,
            "inventory_mismatches": 0,
            "version_mismatches": 0,
            "refresh_interval_ms": 200,
        },
    )
    return {
        "listings": matched,
        "changes": changes,
        "submitted_per_second": round(rate, 5),
        "p95_ms": timing["p95_ms"],
        "max_commit_gap_ms": longest_gap / 1000,
        "changes_while_stopped": len(down),
        "recovery_ms": (caught - stop) / 1000,
        "stale_rejected": stale,
        "redeliveries_rejected": rejected,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="run directory printed by the benchmark")
    parser.add_argument(
        "--json", action="store_true", help="emit plans, metrics and verified summaries"
    )
    args = parser.parse_args()
    outputs = {}
    path = args.root / "catalog"
    outputs["catalog"] = {
        "plan": read(path, "plan"),
        "metrics": read(path, "metrics"),
        "timing": read(path, "timing"),
        "kafka_check": read(path, "kafka-check"),
        "audit": catalog(path),
    }
    if args.json:
        print(json.dumps(outputs, indent=2))
    else:
        for name, record in outputs.items():
            print("PASS", name, json.dumps(record["audit"]))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, OSError, EOFError, csv.Error, ArithmeticError) as exc:
        sys.exit(f"FAIL — {exc}")
