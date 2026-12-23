#!/usr/bin/env python3
"""Summarize the eight Vernier CN logs from a single run."""

import csv
import gzip
import math
import sys
from collections import Counter
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def parse(path, samples, replica):
    phases, io, init, done = {}, {}, [], []
    current = None
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt") as lines:
        for line in lines:
            tag, _, rest = line.partition(" ")
            if tag not in {"phase_timing", "rdma_delta", "distributed_init", "art_ra_dpu_base_read",
                           "art_ra_dpu_ordered_delta", "art_ra_dpu_base_learning",
                           "operation_latency_sample", "art_ycsbe_complete", "tree_extent_failure"}:
                continue
            v = dict(item.split("=", 1) for item in rest.split() if "=" in item)
            if tag == "tree_extent_failure":
                raise ValueError(line.strip())
            if tag == "distributed_init":
                init.append(v)
            elif tag == "art_ycsbe_complete":
                done.append(v)
            elif tag == "phase_timing":
                current = v["phase"]
                require(current not in phases, f"{path}: repeated phase {current}")
                phases[current] = v
            elif tag == "rdma_delta" and current == "ycsbe":
                purpose = int(v["purpose"])
                require(purpose not in io, f"{path}: duplicate IO counters")
                io[purpose] = v
            elif tag == "operation_latency_sample" and v["phase"] == "ycsbe" and v["kind"] == "2":
                samples.append(int(v["e2e_ns"]))
            elif tag == "art_ra_dpu_base_learning" and v["phase"] == "ycsbe":
                replica["directory_reads"] += int(v["directory_reads"])
                replica["directory_B"] += int(v["directory_B"])
            elif tag in ("art_ra_dpu_base_read", "art_ra_dpu_ordered_delta"):
                if v["phase"] == "ycsbe" and v["timed"] == "1":
                    replica["reads"] += int(v["reads"])
                    replica["read_bytes"] += int(v["read_B"])

    require(len(init) == len(done) == 1 and done[0]["status"] == "PASS", f"{path}: incomplete run")
    require(init[0]["cn_id"] == done[0]["cn"], f"{path}: mismatched CN")
    require(set(io) == set(range(7)), f"{path}: incomplete IO counters")
    for name in ("verify_all", "e_verify_final"):
        require(phases[name]["exact_errors"] == "0", f"{path}: {name} failed")
    for name in ("load", "ycsbe"):
        require(phases[name]["timed"] == "1", f"{path}: missing timed phase {name}")
    ops = sum(int(done[0][k]) for k in ("scans", "gets", "updates", "inserts"))
    require(ops == int(phases["ycsbe"]["ops"]), f"{path}: inconsistent operation count")
    return init[0], done[0], phases, io


def summarize(paths):
    samples, counts, rows, replica = [], Counter(), [], Counter()
    for path in paths:
        row = parse(path, samples, replica)
        rows.append(row)
        counts.update({k: int(row[1][k]) for k in ("scans", "gets", "updates", "inserts")})
    require(len(rows) == 8 and {int(r[0]["cn_id"]) for r in rows} == set(range(8)),
            "Expected one log per CN, numbered 0 through 7")
    for field in ("epoch", "global_sources", "num_cn"):
        require(len({r[0][field] for r in rows}) == 1, f"Inconsistent {field}")
    require(rows[0][0]["num_cn"] == "8", "Expected an eight-CN run")
    final = 100_000_000 + counts["inserts"]
    require(all(int(r[1]["final_records"]) == final for r in rows), "Final key count mismatch")
    ops = sum(counts.values())
    require(ops in (95_004_371, 100_000_000), "Unexpected workload size")
    if counts["scans"]:
        require(counts["scans"] == 95_004_371 and counts["scans"] + counts["inserts"] == ops,
                "Unexpected scan mix")
        require(samples, "Scan latency samples missing")
    else:
        require(ops == 100_000_000 and not samples, "Unexpected point workload")
    for name, expected in (("load", 100_000_000), ("verify_all", 100_000_000),
                           ("ycsbe", ops), ("e_verify_final", final)):
        require(sum(int(r[2][name]["ops"]) for r in rows) == expected, f"Incomplete {name}")

    def rate(name, n):
        seconds = [float(r[2][name]["phase_operation_wall_s"]) for r in rows]
        require(all(math.isfinite(t) and t > 0 for t in seconds), f"Invalid {name} duration")
        return round(n / max(seconds) / 1e6, 6)

    def total(field):
        return sum(int(p[field]) for r in rows for p in r[3].values()) + replica[field]

    samples.sort()
    p99 = samples[math.ceil(0.99 * len(samples)) - 1] / 1000 if samples else None
    return dict(epoch=rows[0][0]["epoch"], **counts, load_Mops=rate("load", 100_000_000),
                run_Mops=rate("ycsbe", ops), scan_samples=len(samples), scan_p99_us=p99,
                READ_WQE_op=round(total("reads") / ops, 6),
                directory_READ_op=round(replica["directory_reads"] / ops, 6),
                total_READ_B_op=round((total("read_bytes") + replica["directory_B"]) / ops, 4))


if __name__ == "__main__":
    try:
        result = summarize(map(Path, sys.argv[1:]))
    except (OSError, ValueError, KeyError) as exc:
        sys.exit(f"Cannot summarize logs: {exc}")
    output = csv.DictWriter(sys.stdout, fieldnames=result)
    output.writeheader()
    output.writerow(result)
