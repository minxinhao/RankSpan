"""Check phase attribution with deterministic log fragments, without an RDMA cluster."""

import gzip
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench"))
from summarize import LOAD_OPS, SCAN_OPS, summarize


def local(n, cn):
    return n // 8 + int(cn < n % 8)


def client(cn):
    inserts = LOAD_OPS - SCAN_OPS
    final = LOAD_OPS + inserts
    yield f"distributed_init cn_id={cn} num_cn=8 epoch=7 global_sources=512"
    for name, count in (("load", LOAD_OPS), ("verify_all", LOAD_OPS),
                        ("ycsbe", LOAD_OPS), ("e_verify_final", final)):
        timed = int(name in ("load", "ycsbe"))
        n = local(count, cn)
        yield (f"phase_timing phase={name} ops={n} timed={timed} exact_errors=0 "
               f"phase_operation_wall_s={3 if cn else 4}")
        for i in range(7):
            reads = n if i == 3 else 0
            size = 40 if name == "load" else 80
            yield (f"rdma_delta purpose={i} reads={reads} writes={reads} atomics={reads} "
                   f"read_bytes={size * reads} write_bytes={24 * reads} stages={2 * reads}")
    yield f"art_ra_bi_side_append phase=load published={local(LOAD_OPS, cn)} paired_published=10"
    yield "operation_latency_sample phase=ycsbe kind=2 e2e_ns=7000"
    yield "operation_latency_sample phase=ycsbe kind=0 e2e_ns=9000"
    yield "art_ra_dpu_base_learning phase=ycsbe directory_reads=125000 directory_B=1000000"
    yield "art_ra_dpu_ordered_delta phase=ycsbe timed=1 reads=1250000 read_B=25000000"
    yield (f"art_ycsbe_complete status=PASS cn={cn} scans={local(SCAN_OPS, cn)} "
           f"inserts={local(LOAD_OPS, cn) - local(SCAN_OPS, cn)} gets=0 updates=0 final_records={final}")


class SummaryTest(unittest.TestCase):
    def test_mixed(self):
        with tempfile.TemporaryDirectory() as directory:
            logs = [Path(directory) / f"cn{i}.log.gz" for i in range(8)]
            for i, path in enumerate(logs):
                with gzip.open(path, "wt") as f:
                    f.write("\n".join(client(i)))
            row = summarize(logs)
            expected = dict(load_Mops=25, run_Mops=25, load_WQE_op=3,
                            load_MN_wait_batches_op=2, load_base_B_op=40,
                            load_published=LOAD_OPS, load_paired_published=80,
                            scan_p99_us=7, get_p99_us=None, write_p99_us=9,
                            base_B_op=80, delta_B_op=2, total_READ_B_op=82.08,
                            READ_WQE_op=1.1, directory_READ_op=0.01)
            self.assertEqual(expected, {k: row[k] for k in expected})
            with self.assertRaisesRegex(ValueError, "one log per CN"):
                summarize(logs[:-1] + logs[:1])


if __name__ == "__main__":
    unittest.main()
