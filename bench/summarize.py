#!/usr/bin/env python3
"""Summarize the eight Vernier CN logs from a single run."""

import csv
import gzip
import math
import sys
from collections import Counter, defaultdict
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


LOAD_OPS = 100_000_000
SCAN_OPS = 95_004_371
# Keep the order of Purpose in include/storage/tree_group_io.h.
PURPOSES = ("upper", "header", "meta", "base", "delta", "publication", "coalesced")
COUNTERS = ("reads", "writes", "atomics", "read_bytes", "write_bytes", "stages")


def parse(path, samples, replica, append):
    phases, init, done = {}, [], []
    io = {"load": {}, "ycsbe": {}}
    current = None
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt") as lines:
        for line in lines:
            tag, _, rest = line.partition(" ")
            if tag not in {"phase_timing", "rdma_delta", "distributed_init", "art_ra_bi_side_append",
                           "art_ra_dpu_base_read",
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
            elif tag == "rdma_delta" and current in io:
                purpose = int(v["purpose"])
                require(purpose not in io[current], f"{path}: duplicate {current} IO counters")
                counters = {key: int(v[key]) for key in COUNTERS}
                require(min(counters.values()) >= 0, f"{path}: negative {current} counter")
                io[current][purpose] = counters
            elif tag == "art_ra_bi_side_append" and v["phase"] == "load":
                # Count successful publications separately from attempts that needed a retry.
                published, paired = int(v["published"]), int(v["paired_published"])
                require(0 <= paired <= published, f"{path}: inconsistent LOAD publications")
                append.update(published=published, paired=paired)
            elif tag == "operation_latency_sample" and v["phase"] == "ycsbe":
                # Native kind 0 covers both INSERT and UPDATE.
                kind = {"0": "write", "1": "get", "2": "scan"}[v["kind"]]
                samples[kind].append(int(v["e2e_ns"]))
            elif tag == "art_ra_dpu_base_learning" and v["phase"] == "ycsbe":
                replica["directory_reads"] += int(v["directory_reads"])
                replica["directory_B"] += int(v["directory_B"])
            elif tag in ("art_ra_dpu_base_read", "art_ra_dpu_ordered_delta"):
                if v["phase"] == "ycsbe" and v["timed"] == "1":
                    replica["reads"] += int(v["reads"])
                    area = "base" if tag == "art_ra_dpu_base_read" else "delta"
                    replica[area] += int(v["read_B"])

    require(len(init) == len(done) == 1 and done[0]["status"] == "PASS", f"{path}: incomplete run")
    require(init[0]["cn_id"] == done[0]["cn"], f"{path}: mismatched CN")
    for name in ("verify_all", "e_verify_final"):
        require(phases[name]["exact_errors"] == "0", f"{path}: {name} failed")
    for name in io:
        require(phases[name]["timed"] == "1", f"{path}: missing timed phase {name}")
        require(set(io[name]) == set(range(len(PURPOSES))), f"{path}: incomplete {name} IO counters")
    ops = sum(int(done[0][k]) for k in ("scans", "gets", "updates", "inserts"))
    require(ops == int(phases["ycsbe"]["ops"]), f"{path}: inconsistent operation count")
    return init[0], done[0], phases, io


def p99(values):
    if not values:
        return None
    values.sort()
    return values[math.ceil(0.99 * len(values)) - 1] / 1000


def summarize(paths):
    samples, counts, rows = defaultdict(list), Counter(), []
    replica, append = Counter(), Counter()
    for path in paths:
        row = parse(path, samples, replica, append)
        rows.append(row)
        counts.update({k: int(row[1][k]) for k in ("scans", "gets", "updates", "inserts")})
    require(len(rows) == 8 and {int(r[0]["cn_id"]) for r in rows} == set(range(8)),
            "Expected one log per CN, numbered 0 through 7")
    for field in ("epoch", "global_sources", "num_cn"):
        require(len({r[0][field] for r in rows}) == 1, f"Inconsistent {field}")
    require(rows[0][0]["num_cn"] == "8", "Expected an eight-CN run")
    final = LOAD_OPS + counts["inserts"]
    require(all(int(r[1]["final_records"]) == final for r in rows), "Final key count mismatch")
    ops = sum(counts.values())
    require(ops in (SCAN_OPS, LOAD_OPS), "Unexpected workload size")
    if counts["scans"]:
        require(counts["scans"] == SCAN_OPS and counts["scans"] + counts["inserts"] == ops,
                "Unexpected scan mix")
    else:
        require(ops == LOAD_OPS, "Unexpected point workload")
    for kind, count in (("scan", counts["scans"]), ("get", counts["gets"]),
                        ("write", counts["updates"] + counts["inserts"])):
        require(bool(samples[kind]) == bool(count), f"Inconsistent {kind} latency samples")
    for name, expected in (("load", LOAD_OPS), ("verify_all", LOAD_OPS),
                           ("ycsbe", ops), ("e_verify_final", final)):
        require(sum(int(r[2][name]["ops"]) for r in rows) == expected, f"Incomplete {name}")

    def rate(name, n):
        seconds = [float(r[2][name]["phase_operation_wall_s"]) for r in rows]
        require(all(math.isfinite(t) and t > 0 for t in seconds), f"Invalid {name} duration")
        return round(n / max(seconds) / 1e6, 6)

    def totals(phase):
        counters, by_area = Counter(), Counter()
        for _, _, _, io in rows:
            for i, values in io[phase].items():
                counters.update(values)
                by_area[PURPOSES[i]] += values["read_bytes"]
        return counters, by_area

    load, load_bytes = totals("load")
    run, run_bytes = totals("ycsbe")
    for area in ("base", "delta"):
        run_bytes[area] += replica[area]
    data_reads = run["reads"] + replica["reads"]
    all_bytes = sum(run_bytes.values()) + replica["directory_B"]
    load_wqes = load["reads"] + load["writes"] + load["atomics"]
    result = dict(epoch=rows[0][0]["epoch"], **counts, load_Mops=rate("load", LOAD_OPS),
                  run_Mops=rate("ycsbe", ops), scan_samples=len(samples["scan"]),
                  scan_p99_us=p99(samples["scan"]), READ_WQE_op=round(data_reads / ops, 6),
                  directory_READ_op=round(replica["directory_reads"] / ops, 6),
                  total_READ_B_op=round(all_bytes / ops, 4),
                  get_p99_us=p99(samples["get"]), write_p99_us=p99(samples["write"]),
                  load_READ_B_op=round(load["read_bytes"] / LOAD_OPS, 4),
                  load_WRITE_B_op=round(load["write_bytes"] / LOAD_OPS, 4),
                  load_WQE_op=round(load_wqes / LOAD_OPS, 6),
                  load_MN_wait_batches_op=round(load["stages"] / LOAD_OPS, 6),
                  load_published=append.get("published"),
                  load_paired_published=append.get("paired"),
                  MN_wait_batches_op=round(run["stages"] / ops, 6),
                  directory_B_op=round(replica["directory_B"] / ops, 4))
    for area in PURPOSES:
        result[f"load_{area}_B_op"] = round(load_bytes[area] / LOAD_OPS, 4)
        result[f"{area}_B_op"] = round(run_bytes[area] / ops, 4)
    return result


if __name__ == "__main__":
    try:
        result = summarize(map(Path, sys.argv[1:]))
    except (OSError, ValueError, KeyError) as exc:
        sys.exit(f"Cannot summarize logs: {exc}")
    output = csv.DictWriter(sys.stdout, fieldnames=result)
    output.writeheader()
    output.writerow(result)
